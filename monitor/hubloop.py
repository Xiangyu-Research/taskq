#!/usr/bin/env python3
"""The hub loop, inside taskq hub run (polled once a second): scheduling passes, one at a time, and the hub's timers
(queue/README.md "The hub loop").

    taskq hub poke [--wait]    ask for a pass now (--wait: until it has run, then print how it ended)
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for _d in ("queue", "sites", "sync"):
    sys.path.insert(0, os.path.join(CORE, _d))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto as P  # noqa: E402
import hubstate as HS  # noqa: E402
import push as PU  # noqa: E402

TIMERS = ("progress", "git", "housekeep", "heartbeat")
HOUR = 3600
WHY = {"cmd": "taskq {}", "poke": "taskq hub poke", "job": "hub job {} ended"}


def mark_live():
    """Publish the active mode before the file server starts and after each pass. A null repo clears an old project."""
    import common
    import project
    root = None if cfg.standalone() else os.path.realpath(cfg.project_dir())
    origin = project.origin(root) if root and os.path.exists(os.path.join(root, ".git")) else None
    path = P.site_file(P.LIVE)
    try:
        common.atomic_write(path, json.dumps(dict(repo=root, origin=origin, t=int(time.time()))))
    except OSError as e:
        print(f"{path} not written: {e}", file=sys.stderr)


def taskq(*args):
    mode = ["--no-project"] if cfg.standalone() else ["--project", cfg.project_dir()]
    return [os.path.join(CORE, "bin", "taskq"), *mode, *args]


def env():
    return dict(os.environ, TASKQ_PASS="1")


def kill(p, grace=5):
    try:
        os.killpg(p.pid, signal.SIGTERM)
    except OSError:
        return
    try:
        p.wait(grace)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
        p.wait()


def remote_head(d):
    """origin's main in git checkout d -> (its commit, HEAD's commit); raises RuntimeError."""
    r = subprocess.run(["git", "-C", d, "ls-remote", "origin", "refs/heads/main"], capture_output=True, text=True, timeout=120)
    if r.returncode or not r.stdout.split():
        raise RuntimeError(f"git ls-remote in {d}: {(r.stderr or r.stdout).strip()[-200:] or 'no main'}")
    h = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True, timeout=60)
    return r.stdout.split()[0], h.stdout.strip()


def run_git(d, *args):
    """git -C d <args> -> its output; raises RuntimeError."""
    r = subprocess.run(["git", "-C", d, *args], capture_output=True, text=True, timeout=600)
    if r.returncode:
        raise RuntimeError(f"git {args[0]} in {d}: {(r.stderr or r.stdout).strip()[-200:]}")
    return r.stdout.strip()


def git_sync(repo=None):
    """T:git: the core's origin moved -> taskq self update and skills/link.sh; the optional project clone, fetched, behind its
    origin/main -> fast-forward to it -> dict(core=moved, project=moved), raises RuntimeError."""
    out = dict(core=False, project=False)
    far, here = remote_head(CORE)
    if far != here:
        r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "self", "update"], capture_output=True, text=True, timeout=600, env=env())
        if r.returncode:
            raise RuntimeError(f"taskq self update: {(r.stderr or r.stdout).strip()[-200:]}")
        subprocess.run(["bash", os.path.join(CORE, "skills", "link.sh")], capture_output=True, timeout=120)
        out["core"] = True
    if not repo or not os.path.exists(os.path.join(repo, ".git")):
        return out
    run_git(repo, "fetch", "-q", "origin")
    if run_git(repo, "rev-parse", "origin/main") != run_git(repo, "rev-parse", "HEAD"):
        if run_git(repo, "status", "--porcelain"):
            raise RuntimeError(f"{repo} has local changes, refusing to update")
        if run_git(repo, "merge-base", "HEAD", "origin/main") != run_git(repo, "rev-parse", "HEAD"):
            raise RuntimeError(f"{repo} has local commits, refusing to update")
        run_git(repo, "merge", "-q", "--ff-only", "origin/main")
        out["project"] = True
    return out


def reach(at, root):
    """TASKQ_AT on the hub ("<origin> <commit>" of the checkout a command was typed in): return once root, the hub's clone, has
    the commit, asking the loop for its git step when it does not yet; raises RuntimeError for another project's checkout, when
    taskq hub run is not up, when the git step asked for failed or ended without the commit, or after GIT_WAIT."""
    import project
    origin, _, commit = at.rpartition(" ")
    mine = project.origin(root)
    if origin and mine and origin != mine:
        raise RuntimeError(f"typed in a checkout of {origin}; the hub runs {mine}")

    def has():
        return subprocess.run(["git", "-C", root, "merge-base", "--is-ancestor", commit, "HEAD"], capture_output=True, timeout=60).returncode == 0

    if has():
        return
    if cfg.hub_run() is None:
        raise RuntimeError(f"the hub's clone does not have {commit[:12]}, and taskq hub run, which syncs it, is not up")
    asked = time.time()
    HS.poke("git")
    lo = cfg.hub_run_state().get("loop") or {}
    busy = lo.get("state") == "pass" and lo.get("since")
    when = f"once the pass running since {datetime.fromtimestamp(lo['since']):%H:%M} ends" if busy else "now"
    print(f"taskq: waiting for the hub's clone to reach {commit[:12]} (taskq hub run syncs it {when}; at most {P.GIT_WAIT // 60} min)",
          file=sys.stderr)
    end = asked + P.GIT_WAIT
    while time.time() < end:
        time.sleep(2)
        if has():
            return
        g = cfg.hub_run_state().get("git") or {}
        if (g.get("start") or 0) >= asked and g.get("end"):
            if g.get("error"):
                raise RuntimeError(f"the hub's clone does not have {commit[:12]}: syncing it failed: {g['error']}")
            if not has():
                raise RuntimeError(f"the hub's clone, synced with its origin's main, does not have {commit[:12]}")
            return
    raise RuntimeError(f"the hub's clone did not reach {commit[:12]} within {P.GIT_WAIT // 60} min (taskq hub run --check; its log says why)")


def heartbeat():
    url = os.environ.get("TASKQ_HEARTBEAT")
    if url:
        urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "taskq"}), timeout=10).read()


class Loop:
    """beat: hub-run.json's dict (loop, last_pass and timers are this loop's); save(): write it; prev: the file as the last hub
    run left it (its timers carry on)."""

    def __init__(self, beat, save, log, now, prev=None, timers=TIMERS):
        self.beat, self.save, self.log, self.enabled = beat, save, log, set(timers)
        self.started, self.busy = now, 0.0
        self.pass_cmd = taskq("internal", "pass")
        self.dirty, self.wakes = {"start of taskq hub run": now}, {}
        self.proc = self.git = None
        self.last_start = self.last_end = self.retry_at = 0.0
        self.fails, self.running = 0, 0
        self.git_fail = self.git_result = None
        self.git_start, self.carried = 0.0, []
        self.alerts, self.restart = {}, False
        self.timers = {k: v for k, v in ((prev or {}).get("timers") or {}).items() if k in TIMERS}
        beat.update(timers=self.timers, last_pass=(prev or {}).get("last_pass"), git=(prev or {}).get("git"))
        self.publish(now)

    def children(self):
        # Git owns subprocesses in another thread. Defer all reaping until it joins.
        if self.git is not None:
            return None
        return {self.proc["p"].pid} if self.proc else set()

    def publish(self, now):
        self.beat["loop"] = dict(state="pass" if self.proc else "idle", since=int(self.proc["start"]) if self.proc else int(self.last_end),
                                 dirty=sorted(self.dirty, key=self.dirty.get), next=int(self.last_start + P.PASS_EVERY),
                                 fails=self.fails, retry_at=int(self.retry_at) or None,
                                 busy=round(self.busy / max(now - self.started, 1), 3), alerts=dict(self.alerts))
        self.save()

    def alert(self, pid, text, now):
        if self.alerts.get(pid) != text:
            self.alerts[pid] = text
            self.dirty.setdefault(f"loop alert {pid}", now)

    def clear(self, pid, now):
        if self.alerts.pop(pid, None) is not None:
            self.dirty.setdefault(f"loop alert {pid} cleared", now)

    def read_wakes(self, now):
        try:
            names = os.listdir(cfg.state(P.WAKE))
        except OSError:
            return
        for n in names:
            if n in self.wakes:
                continue
            kind, _, rest = n.partition(".")
            words = rest.rpartition(".")[0]
            if kind == "git":
                self.timers["git"] = 0
                try:
                    os.unlink(os.path.join(cfg.state(P.WAKE), n))
                except OSError:
                    pass
                continue
            self.wakes[n] = kind
            self.dirty.setdefault(WHY[kind].format(words.replace("-", " ")) if kind in WHY else n, now)

    def due_timer(self, name, every, now):
        return name in self.enabled and now - self.timers.get(name, 0) >= every

    def start(self, mode, now):
        reasons, names, why = {}, [], {"progress": "progress timer", "housekeep": "daily upkeep"}.get(mode)
        if mode == "schedule":
            reasons, names, self.carried = self.dirty, sorted(self.wakes) + self.carried, []
            for n in names:
                try:
                    os.unlink(os.path.join(cfg.state(P.WAKE), n))
                except OSError:
                    pass
            self.wakes, self.dirty, self.last_start = {}, {}, now
            why = ", ".join(sorted(reasons, key=reasons.get))[:600] or f"{P.PASS_EVERY // 60} min since the last pass"
        args = self.pass_cmd + ["--why", why] + ([f"--{mode}"] if mode != "schedule" else [])
        self.log(f"pass ({mode}): {why}")
        p = subprocess.Popen(args, stdin=subprocess.DEVNULL, start_new_session=True, env=env())
        self.proc = dict(p=p, start=now, why=why, mode=mode, names=names, reasons=reasons)
        self.publish(now)

    def check_pass(self, now):
        pr = self.proc
        rc = pr["p"].poll()
        took = now - pr["start"]
        if rc is None:
            if took <= P.PASS_MAX:
                return
            kill(pr["p"])
            rc = "killed"
            msg = f"A scheduling pass ran longer than {P.PASS_MAX // 60} min and was stopped (it ran for: {pr['why'][:200]})"
            self.log(msg)
            err = PU.once("pass_killed", msg, datetime.fromtimestamp(now))
            if err:
                self.log(err)
        self.proc, self.last_end = None, now
        self.busy += took
        if rc == 0:
            self.fails, self.retry_at = 0, 0.0
            if pr["mode"] == "schedule":
                self.read_meta()
            else:
                self.timers[pr["mode"]] = pr["start"]
        else:
            if pr["mode"] == "schedule":
                self.last_start = 0  # also retry periodic passes with no wake files
            for r, t in pr["reasons"].items():
                self.dirty.setdefault(r, t)
            if rc == P.EXIT["pass_busy"]:
                self.carried += pr["names"]
                self.log("another pass holds the lock (taskq self migrate?): trying again shortly")
            else:
                self.fails += 1
                wait = min(P.CRASH_BACKOFF[0] * 2 ** (self.fails - 1), P.CRASH_BACKOFF[1])
                self.retry_at = now + wait
                self.log(f"pass ({pr['mode']}) ended with {rc} after {took:.0f} s: again in {wait // 60} min")
        self.beat["last_pass"] = dict(mode=pr["mode"], why=pr["why"], names=pr["names"], start=int(pr["start"]), took=round(took),
                                      rc=rc)
        self.log(f"pass ({pr['mode']}) done in {took:.0f} s" + ("" if rc == 0 else f", exit {rc}"))
        self.publish(now)

    def read_meta(self):
        import db as D
        running = 0
        try:
            db = D.connect(ro=True)
            if db is not None:
                try:
                    running = D.get_meta(db, "pass_running", 0)
                finally:
                    db.close()
        except Exception as e:  # noqa: BLE001
            self.log(f"the running tasks' count not read: {e}")
        self.running = running or 0

    def maybe_start(self, now):
        if self.git is not None or now - self.last_end < P.PASS_GAP:
            return
        if now < self.retry_at and "poke" not in self.wakes.values():
            return
        if self.dirty and now - min(self.dirty.values()) >= P.DEBOUNCE or now - self.last_start >= P.PASS_EVERY:
            self.start("schedule", now)
        elif self.due_timer("housekeep", P.HOUSEKEEP_EVERY, now):
            self.start("housekeep", now)
        elif self.running and self.due_timer("progress", P.PROGRESS_EVERY, now):
            self.start("progress", now)

    def timers_due(self, now):
        healthy = self.fails == 0 and not (self.proc and now - self.proc["start"] > P.PASS_SLOW)
        if healthy and self.due_timer("heartbeat", P.HEARTBEAT_EVERY, now):
            self.timers["heartbeat"] = now
            threading.Thread(target=self._heartbeat, daemon=True).start()
        if self.git is not None and not self.git.is_alive():
            self.git = None
            self.git_done(now)
        if self.git is None and self.proc is None and self.due_timer("git", P.GIT_EVERY, now):
            self.timers["git"] = self.git_start = now
            self.git_result = None
            self.git = threading.Thread(target=self._git, daemon=True)
            self.git.start()

    def _heartbeat(self):
        try:
            heartbeat()
        except Exception as e:  # noqa: BLE001
            self.log(f"heartbeat failed: {e}")

    def _git(self):
        try:
            self.git_result = git_sync(None if cfg.standalone() else cfg.project_dir())
        except Exception as e:  # noqa: BLE001
            self.git_result = e

    def git_done(self, now):
        r, pid = self.git_result, P.alert_id("health", "git")
        failed = isinstance(r, Exception) or r is None
        self.beat["git"] = dict(start=round(self.git_start, 3), end=round(now, 3), error=str(r)[-300:] if failed else None)
        if failed:
            self.log(f"syncing the hub's clones failed: {r}")
            self.git_fail = self.git_fail or now
            if now - self.git_fail > P.GIT_ALERT:
                self.alert(pid, f"The hub cannot sync its code for {(now - self.git_fail) / HOUR:.0f} h: {r}", now)
            self.save()
            return
        self.git_fail = None
        self.clear(pid, now)
        if r["core"]:
            self.log("taskq updated from its origin")
        if r["project"]:
            self.log(f"{cfg.project_dir()} fast-forwarded to its origin: starting again in place")
            self.restart = True
        self.save()

    def poll(self, now):
        """One tick at time now."""
        self.read_wakes(now)
        if self.proc is not None:
            self.check_pass(now)
        if self.proc is None and not self.restart:
            self.maybe_start(now)
        self.timers_due(now)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq hub poke", description="ask taskq hub run on this hub for a scheduling pass now")
    ap.add_argument("--wait", action="store_true", help="wait until that pass has run (also while another pass holds the lock), then "
                                                        "print how it ended (exit 1 when it failed)")
    a = ap.parse_args(argv)
    up = cfg.hub_run()
    if up is None and a.wait:
        print("taskq hub poke: taskq hub run is not up here", file=sys.stderr)
        return 1
    name = HS.poke("poke")
    if not a.wait:
        print("asked taskq hub run for a pass" if up else "taskq hub run is not up here: the pass runs when it starts")
        return 0
    end, held = time.time() + 2 * P.PASS_MAX + 120, False
    while time.time() < end:
        lp = cfg.hub_run_state().get("last_pass") or {}
        if name in (lp.get("names") or []) and lp.get("rc") == P.EXIT["pass_busy"]:
            if not held:
                print("taskq hub poke: another pass holds the lock; waiting for it", file=sys.stderr)
            held = True
        elif name in (lp.get("names") or []):
            print(f"pass ({lp['mode']}) for {lp['why']}: {'done' if lp['rc'] == 0 else 'ended with ' + str(lp['rc'])} in {lp['took']} s")
            return 0 if lp["rc"] == 0 else 1
        if cfg.hub_run() is None:
            print("taskq hub poke: taskq hub run stopped before the pass ran", file=sys.stderr)
            return 1
        time.sleep(1)
    print("taskq hub poke: no pass ran in time", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

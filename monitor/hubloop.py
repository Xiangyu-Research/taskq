#!/usr/bin/env python3
"""The hub loop, inside taskq hub run (polled once a second): a scheduling pass (taskq internal pass, a subprocess in its own
process group) when something woke it and every PASS_EVERY, and the hub's few timers.

    taskq hub poke [--wait]    ask for a pass now (--wait: until it has run, then print how it ended)

A pass starts for a wake file in <state>/wake (each a reason, logged and given to the pass as --why):
  cmd      a command that changed the queue ran on the hub (bin/taskq writes cmd.<command>.<nonce>)
  poke     taskq hub poke (poke.<nonce>)
  job      a hub job ended (queue/jobs.py writes job.<id>.<nonce>)
and PASS_EVERY after the last scheduling pass started, whether or not anything woke it; and at the start of hub run. A wake
git.<nonce> makes no pass: it makes the git timer due now (a command waiting for the hub's clone to have a commit, reach).
Wakes gather for DEBOUNCE s, and a pass starts at least PASS_GAP s after the last one ended; one pass at a time, and what
arrives during a pass makes the next one. A pass running longer than PASS_MAX is killed and pushed; after a crash or a kill
the reasons are kept and tried again after CRASH_BACKOFF (doubling), sooner for taskq hub poke.

Timers (last runs kept in hub-run.json): progress (a --progress pass every PROGRESS_EVERY while tasks run), git (every
GIT_EVERY, between passes: taskq self update and skills/link.sh when the core's origin moved, the hub's project clone reset to
its origin when that moved, then hub run starts again in place; pushed after GIT_ALERT of failures), housekeep (a --housekeep
pass every HOUSEKEEP_EVERY), heartbeat (TASKQ_HEARTBEAT fetched every HEARTBEAT_EVERY while passes succeed). What the loop
notices but only a pass can report (failing git checks) goes into hub-run.json loop.alerts, which the pass raises.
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

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for _d in ("queue", "sites", "sync"):
    sys.path.insert(0, os.path.join(CORE, _d))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto as P  # noqa: E402
import hubstate as HS  # noqa: E402

TIMERS = ("progress", "git", "housekeep", "heartbeat")
HOUR = 3600
WHY = {"cmd": "taskq {}", "poke": "taskq hub poke", "job": "hub job {} ended"}


def state_file():
    return cfg.state(P.HUB_RUN + ".json")


def read_state():
    try:
        with open(state_file()) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def taskq(*args):
    return [os.path.join(CORE, "bin", "taskq"), "--project", cfg.REPO, *args]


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


def git_sync(repo):
    """T:git: the core's origin moved -> taskq self update and skills/link.sh; the hub's project clone's origin moved -> fetch and
    reset it to origin/main -> dict(core=moved, project=moved), raises RuntimeError."""
    out = dict(core=False, project=False)
    far, here = remote_head(CORE)
    if far != here:
        r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "self", "update"], capture_output=True, text=True, timeout=600, env=env())
        if r.returncode:
            raise RuntimeError(f"taskq self update: {(r.stderr or r.stdout).strip()[-200:]}")
        subprocess.run(["bash", os.path.join(CORE, "skills", "link.sh")], capture_output=True, timeout=120)
        out["core"] = True
    far, here = remote_head(repo)
    if far != here:
        for c in (["fetch", "-q", "origin"], ["reset", "-q", "--hard", "origin/main"]):
            r = subprocess.run(["git", "-C", repo, *c], capture_output=True, text=True, timeout=600)
            if r.returncode:
                raise RuntimeError(f"git {c[0]} in {repo}: {(r.stderr or r.stdout).strip()[-200:]}")
        out["project"] = True
    return out


def reach(at, root):
    """TASKQ_AT on the hub ("<origin> <commit>" of the checkout a command was typed in): return once root, the hub's clone, has
    the commit, asking the loop for its git step when it does not yet; raises RuntimeError for another project's checkout, when
    taskq hub run is not up, or after GIT_WAIT."""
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
    HS.poke("git")
    print(f"taskq: waiting for the hub's clone to reach {commit[:12]} (taskq hub run syncs it between passes; at most "
          f"{P.GIT_WAIT // 60} min)", file=sys.stderr)
    end = time.time() + P.GIT_WAIT
    while time.time() < end:
        time.sleep(2)
        if has():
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
        self.alerts, self.pushed, self.restart = {}, None, False
        self.timers = {k: v for k, v in ((prev or {}).get("timers") or {}).items() if k in TIMERS}
        beat.update(timers=self.timers, last_pass=(prev or {}).get("last_pass"))
        self.publish(now)

    def children(self):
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
            reasons, names = self.dirty, sorted(self.wakes)
            for n in names:
                try:
                    os.unlink(os.path.join(cfg.state(P.WAKE), n))
                except OSError:
                    pass
            self.wakes, self.dirty, self.last_start = {}, {}, now
            why = ", ".join(sorted(reasons, key=reasons.get))[:600] or f"{P.PASS_EVERY // 60} min since the last pass"
        else:
            self.timers[mode] = now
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
            self.push(msg, now)
        self.proc, self.last_end = None, now
        self.busy += took
        if rc == 0:
            self.fails, self.retry_at = 0, 0.0
            if pr["mode"] == "schedule":
                self.read_meta()
        else:
            for r, t in pr["reasons"].items():
                self.dirty.setdefault(r, t)
            if rc == P.EXIT["pass_busy"]:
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

    def push(self, msg, now):
        """Push msg once (not again while it stays the same; in quiet hours not at all, the next pass reports what is left)."""
        from datetime import datetime
        import push as PU
        if msg == self.pushed or PU.quiet(datetime.fromtimestamp(now)):
            return
        try:
            PU.push(msg, priority="high", tags="warning")
            self.pushed = msg
        except Exception as e:  # noqa: BLE001
            self.log(f"push failed: {e}")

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
            self.timers["git"] = now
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
            self.git_result = git_sync(cfg.REPO)
        except Exception as e:  # noqa: BLE001
            self.git_result = e

    def git_done(self, now):
        r, pid = self.git_result, P.alert_id("health", "git")
        if isinstance(r, Exception) or r is None:
            self.log(f"syncing the hub's clones failed: {r}")
            self.git_fail = self.git_fail or now
            if now - self.git_fail > P.GIT_ALERT:
                self.alert(pid, f"The hub cannot sync its taskq and project clones for {(now - self.git_fail) / HOUR:.0f} h: {r}", now)
            return
        self.git_fail = None
        self.clear(pid, now)
        if r["core"]:
            self.log("taskq updated from its origin")
        if r["project"]:
            self.log(f"{cfg.REPO} reset to its origin: starting again in place")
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
    ap.add_argument("--wait", action="store_true", help="wait until that pass has run, then print how it ended (exit 1 when it failed)")
    a = ap.parse_args(argv)
    up = cfg.hub_run()
    if up is None and a.wait:
        print("taskq hub poke: taskq hub run is not up here", file=sys.stderr)
        return 1
    name = HS.poke("poke")
    if not a.wait:
        print("asked taskq hub run for a pass" if up else "taskq hub run is not up here: the pass runs when it starts")
        return 0
    end = time.time() + 2 * P.PASS_MAX + 120
    while time.time() < end:
        lp = read_state().get("last_pass") or {}
        if name in (lp.get("names") or []):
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

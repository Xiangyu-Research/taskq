#!/usr/bin/env python3
"""The hub loop, inside taskq hub run (polled once a second): a scheduling pass (taskq internal pass, a subprocess in its own
process group) when something changed, and the hub's few timers.

    taskq hub poke [--full] [--wait]    ask for a pass now (--full: a reconcile; --wait: until it has run, then print how it ended)

What makes a pass (each a reason, logged and given to the pass as --why):
  cmd      a command that changed the queue ran on the hub (bin/taskq writes <state>/wake/cmd.<command>.<nonce>)
  poke     taskq hub poke (poke.<nonce>, full.<nonce>); a progress pass found a change no pass acted on (missed.<machine>.<nonce>)
A wake git.<nonce> makes no pass: it makes the git timer due now (a command waiting for the hub's clone to have a commit, reach).
  watch    an executor's watch output changed: its agent reports a hash per watched command (info.json; what it watches is
           relay.watch_spec, recorded by every pass), and for a machine without an agent this loop runs those commands
           itself; a new agent process (reconnect)
  hub      a hub job started or ended (the mtime of the hub's jobs dir, every loop step)
  silence  an agent stopped calling (AGENT_REVIVE: the pass starts it again; AGENT_DOWN: it raises the problem), or its watch
           stopped reporting (WATCH_STALL runs late)
  due      the time the last pass recorded (meta pass_due: retry waits, switch ends, quiet hours ending, ...)
Reasons gather for DEBOUNCE s, and a pass starts at least PASS_GAP s after the last one ended; one pass at a time, and what
arrives during a pass makes the next one. A pass running longer than PASS_MAX is killed and pushed; after a crash or a kill
the reasons are kept and tried again after CRASH_BACKOFF (doubling). A machine whose watch wakes the hub more than FLOOD_MAX
times an hour counts only every few minutes (at most FLOOD_BACKOFF apart). Command pokes are never held back. The start of hub
run is a full pass.

Timers (last runs kept in hub-run.json): progress (a --progress pass every PROGRESS_EVERY while tasks run), git (every
GIT_EVERY, between passes: taskq self update and skills/link.sh when the core's origin moved, the hub's project clone reset to
its origin when that moved, then hub run starts again in place; pushed after GIT_ALERT of failures), eta (taskq site eta
--record every ETA_EVERY, only with Slurm executors), housekeep (a --housekeep pass every HOUSEKEEP_EVERY), heartbeat
(TASKQ_HEARTBEAT fetched every HEARTBEAT_EVERY while passes succeed). What the loop notices but only a pass can report
(two agents, a stopped watch, a flood, failing git checks) goes into hub-run.json loop.alerts, which the pass raises.
"""
import argparse
import hashlib
import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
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

TIMERS = ("progress", "git", "eta", "housekeep", "heartbeat")
HOUR = 3600


def sha(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()[:16]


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
        self.dirty, self.full = {"start of taskq hub run": now}, True
        self.wakes = {}
        self.proc = self.side = self.git = None
        self.last_end = self.retry_at = 0.0
        self.fails, self.due, self.running = 0, None, 0
        self.agents, self.local, self.flood, self.held = {}, {}, {}, {}
        self.jobs_dir = cfg.state(P.JOBS)
        self.jobs_t = self.jobs_mtime()
        self.git_fail = self.git_result = None
        self.alerts, self.pushed, self.restart = {}, None, False
        self.timers = {k: v for k, v in ((prev or {}).get("timers") or {}).items() if k in TIMERS}
        self.watch = HS.watches()
        self.agent_names = self._agents()
        self.eta = self._eta()
        beat.update(timers=self.timers, last_pass=(prev or {}).get("last_pass"))
        self.publish(now)

    # ---------------- what this loop knows ----------------
    def _agents(self):
        try:
            import agent_box
            return sorted(agent_box.agent_machines()[1])
        except Exception as e:  # noqa: BLE001
            self.log(f"agent machines unknown ({e}): no agent is watched")
            return []

    def _eta(self):
        try:
            import slurm_eta
            return bool(slurm_eta.clusters())
        except Exception:  # noqa: BLE001
            return False

    def children(self):
        ps = [self.proc and self.proc["p"], self.side and self.side["p"]] + [x.get("p") for x in self.local.values()]
        return {p.pid for p in ps if p}

    def publish(self, now):
        self.beat["loop"] = dict(state="pass" if self.proc else "idle", since=int(self.proc["start"]) if self.proc else int(self.last_end),
                                 dirty=sorted(self.dirty, key=self.dirty.get), due=self.due, fails=self.fails,
                                 retry_at=int(self.retry_at) or None, busy=round(self.busy / max(now - self.started, 1), 3),
                                 alerts=dict(self.alerts))
        self.save()

    def alert(self, pid, text, now):
        if self.alerts.get(pid) != text:
            self.alerts[pid] = text
            self.mark(f"loop alert {pid}", now)

    def clear(self, pid, now):
        if self.alerts.pop(pid, None) is not None:
            self.mark(f"loop alert {pid} cleared", now)

    def mark(self, reason, now, src=None):
        if src is not None and self.flooded(src, now):
            self.held.setdefault(src, reason)
            return
        self.dirty.setdefault(reason, now)

    def flooded(self, src, now):
        f = self.flood.setdefault(src, dict(times=[], n=0, next=0.0))
        f["times"] = [t for t in f["times"] if now - t < HOUR] + [now]
        if len(f["times"]) <= P.FLOOD_MAX:
            f["n"] = 0
            self.clear(P.alert_id("health", "flood", src), now)
            return False
        if now < f["next"]:
            return True
        f["n"] += 1
        wait = min(60 * 2 ** (f["n"] - 1), P.FLOOD_BACKOFF)
        f["next"] = now + wait
        self.alert(P.alert_id("health", "flood", src), f"{src} woke the hub {len(f['times'])} times in the last hour: its changes now "
                   f"count at most every {wait // 60} min", now)
        return False

    # ---------------- wake sources ----------------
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
            if kind == "full":
                self.full = True
            self.mark({"cmd": f"taskq {words.replace('-', ' ')}", "poke": "taskq hub poke", "full": "taskq hub poke --full",
                       "missed": f"a change on {words} no pass acted on"}.get(kind, n), now)

    def read_agents(self, now):
        import agent_box
        for m in self.agent_names:
            st = agent_box.watch_state(m)
            if st is None:
                continue
            a, pair = self.agents.get(m), (st["pid"], st["host"])
            if a is None:
                self.agents[m] = dict(mtime=st["mtime"], pair=pair, pairs=[(pair, now)], shas={i: v[0] for i, v in st["watch"].items()},
                                      level=0, stalled=set())
                continue
            if st["mtime"] != a["mtime"]:
                a["mtime"] = st["mtime"]
                if a["level"]:
                    a["level"] = 0
                    self.mark(f"agent on {m} calls again", now)
                if pair != a["pair"]:
                    self.reconnect(m, a, pair, now)
                shas = {i: v[0] for i, v in st["watch"].items()}
                if any(a["shas"].get(i) not in (None, s) for i, s in shas.items()):
                    self.mark(f"watch on {m}", now, src=m)
                a["shas"].update(shas)
                self.stall(m, a, st["watch"], now)
            age = now - a["mtime"]
            level = 2 if age > P.AGENT_DOWN else 1 if age > P.AGENT_REVIVE else 0
            if level > a["level"]:
                self.mark(f"agent on {m} silent for {int(age // 60)} min", now)
            a["level"] = level
            two = P.alert_id("agent", m)
            if two in self.alerts and now - a["pairs"][-1][1] > P.AGENT_DOWN:
                self.clear(two, now)

    def reconnect(self, m, a, pair, now):
        """A new agent process on m: a pass reads it. Back to a process seen shortly before: two agents take turns (a shared home
        on several login nodes, where the agent's lock does not hold): raise it, no wake for each turn."""
        back = next((p for p, t in a["pairs"][:-1] if p == pair and now - t < P.AGENT_DOWN), None)
        a["pairs"] = (a["pairs"] + [(pair, now)])[-4:]
        a["pair"] = pair
        if back is None:
            self.mark(f"new agent process on {m}", now, src=m)
            return
        ps = ", ".join(sorted({f"{h} pid {p}" for (p, h), _ in a["pairs"]}))
        self.alert(P.alert_id("agent", m), f"Two agents on {m} take turns calling the hub ({ps}): stop one (taskq site agent status {m})", now)

    def stall(self, m, a, watch, now):
        every = {e[0]: e[1] for e in (self.watch.get(m) or {}).get("entries") or []}
        late = {i for i, v in watch.items() if i in every and now - v[1] > P.WATCH_STALL * every[i]}
        pid = P.alert_id("health", "watch", m)
        if late - a["stalled"]:
            self.mark(f"watch on {m} stopped", now)
            self.alert(pid, f"The watch on {m} stopped reporting ({', '.join(sorted(late))}): changes there wait for other events", now)
        elif not late:
            self.clear(pid, now)
        a["stalled"] = late

    def run_local(self, now):
        """The watch of executors without an agent, run from here (C.argv_on: over ssh, or here for the hub's own machine)."""
        import common as C
        want = {(m, e[0]): e for m, w in self.watch.items() if w.get("run") for e in w.get("entries") or []}
        for k in [k for k in self.local if k not in want]:
            x = self.local.pop(k)
            if x.get("p"):
                kill(x["p"], 0)
        for (m, i), (_, every, cmd) in want.items():
            x = self.local.setdefault((m, i), dict(next=now, sha=None, p=None, cmd=cmd))
            if x["cmd"] != cmd:
                x.update(cmd=cmd, sha=None)
            if x["p"] is not None:
                rc = x["p"].poll()
                if rc is None and now - x["t0"] > every * P.WATCH_STALL:
                    kill(x["p"], 0)
                    rc = 124
                if rc is None:
                    continue
                x["out"].seek(0)
                h = sha(rc, x["out"].read().decode(errors="replace"))
                x["out"].close()
                if x["sha"] not in (None, h):
                    self.mark(f"watch on {m}", now, src=m)
                x.update(sha=h, p=None, next=x["t0"] + every)
            if now >= x["next"]:
                try:
                    argv = C.argv_on(m, f"nice -n 19 bash -c {shlex.quote(cmd)}", timeout=int(every * P.WATCH_STALL))
                except LookupError:
                    x["next"] = now + every
                    continue
                x["out"] = tempfile.TemporaryFile()
                x.update(t0=now, p=subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=x["out"], stderr=subprocess.DEVNULL,
                                                    start_new_session=True))

    def jobs_mtime(self):
        try:
            return os.stat(self.jobs_dir).st_mtime_ns
        except OSError:
            return None

    def hub_jobs(self, now):
        """A hub job started or ended: a start or end renames a file into the hub's jobs dir, which changes its mtime."""
        t = self.jobs_mtime()
        if t != self.jobs_t:
            self.mark("the hub's jobs", now)
        self.jobs_t = t

    # ---------------- passes ----------------
    def due_timer(self, name, every, now):
        return name in self.enabled and now - self.timers.get(name, 0) >= every

    def start(self, mode, now):
        reasons = dict(self.dirty) if mode in ("normal", "full") else {}
        names = []
        if reasons:
            for n in self.wakes:
                try:
                    os.unlink(os.path.join(cfg.state(P.WAKE), n))
                except OSError:
                    pass
                names.append(n)
            self.wakes, self.dirty, self.full = {}, {}, False
        else:
            self.timers[mode] = now
        why = ", ".join(sorted(reasons, key=reasons.get))[:600] or {"progress": "progress timer", "housekeep": "daily upkeep"}[mode]
        args = self.pass_cmd + ["--why", why] + ([f"--{mode}"] if mode != "normal" else [])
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
            if pr["mode"] in ("normal", "full"):
                self.read_meta(now)
            self.watch = HS.watches()
        else:
            for r, t in pr["reasons"].items():
                self.dirty.setdefault(r, t)
            if pr["mode"] == "full":
                self.full = True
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

    def read_meta(self, now):
        import db as D
        due, running = None, 0
        try:
            db = D.connect(ro=True)
            if db is not None:
                try:
                    due, running = D.get_meta(db, "pass_due"), D.get_meta(db, "pass_running", 0)
                finally:
                    db.close()
        except Exception as e:  # noqa: BLE001
            self.log(f"the last pass's due time not read: {e}")
        self.due = [max(float(due[0]), now + 60), due[1]] if due else None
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
        asked = any(k in ("poke", "full") for k in self.wakes.values())
        if now < self.retry_at and not asked:
            return
        if self.due and now >= self.due[0]:
            self.dirty.setdefault(f"due: {self.due[1]}", now)
            self.due = None
        if self.dirty and now - min(self.dirty.values()) >= P.DEBOUNCE:
            self.start("full" if self.full else "normal", now)
        elif self.due_timer("housekeep", P.HOUSEKEEP_EVERY, now):
            self.start("housekeep", now)
        elif self.running and self.due_timer("progress", P.PROGRESS_EVERY, now):
            self.start("progress", now)

    # ---------------- timers that are not passes ----------------
    def side_jobs(self, now):
        if self.side is not None:
            rc = self.side["p"].poll()
            if rc is None and now - self.side["start"] > P.ETA_EVERY:
                kill(self.side["p"])
                rc = "killed"
            if rc is not None:
                if rc:
                    self.log(f"taskq site eta --record: exit {rc}")
                self.side = None
        if self.eta and self.side is None and self.due_timer("eta", P.ETA_EVERY, now):
            self.timers["eta"] = now
            self.side = dict(start=now, p=subprocess.Popen(taskq("site", "eta", "--record"), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                                           start_new_session=True, env=env()))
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
        for src in [s for s in self.held if now >= self.flood[s]["next"]]:
            self.mark(self.held.pop(src), now, src)
        if self.agent_names:
            self.read_agents(now)
        if self.watch:
            self.run_local(now)
        self.hub_jobs(now)
        if self.proc is not None:
            self.check_pass(now)
        if self.proc is None and not self.restart:
            self.maybe_start(now)
        self.side_jobs(now)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq hub poke", description="ask taskq hub run on this hub for a scheduling pass now")
    ap.add_argument("--full", action="store_true", help="a full pass (reconcile), as at the start of taskq hub run")
    ap.add_argument("--wait", action="store_true", help="wait until that pass has run, then print how it ended (exit 1 when it failed)")
    a = ap.parse_args(argv)
    up = cfg.hub_run()
    if up is None and a.wait:
        print("taskq hub poke: taskq hub run is not up here", file=sys.stderr)
        return 1
    name = HS.poke("full" if a.full else "poke")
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

#!/usr/bin/env python3
"""Tests for hubrun.py (taskq hub run) with the fixture config under a temp HOME; setup, the pueue daemon, the file server and
re-starting in place are stand-ins, so nothing is started and no machine is contacted.
  1. refusals: not the hub, a project that is not the hub's repo, one already up (the lock);
  2. step: setup at the first step, after a failure and when the daemon is gone; the clock with @reboot once per daemon start;
     the file server; the heartbeat; --check on it;
  3. the main loop (the hub loop a stand-in, polled every second; a step once a minute): code that changed but does not load is
     not started, code that loads is (in place), as is a loop asking for it (the project clone changed); SIGTERM stops the
     daemon and the file server and exits 0. The hub loop itself: test_hubloop.py.
    python3 monitor/test_hubrun.py
"""
import contextlib
import fcntl
import io
import json
import os
import signal
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
HOME = fixture.tmpdir()
os.environ.update(HOME=HOME, TASKQ_MACHINE="hub")
os.environ.pop("TASKQ_AGENT_HOME", None)
sys.path.insert(0, HERE)
import hubrun as HR  # noqa: E402
import mtab  # noqa: E402
import proto as P  # noqa: E402

A = HR.A
fails = 0


def ok(what, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


def quiet(fn, *a):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = fn(*a)
    return rc, out.getvalue(), err.getvalue()


# ---- 1 ----
os.environ["TASKQ_MACHINE"] = "site-pueue"
rc, _, err = quiet(HR.main, [])
os.environ["TASKQ_MACHINE"] = "hub"
ok("off the hub: refused with no_queue", rc == P.EXIT["no_queue"] and "runs on the hub" in err, (rc, err))
mtab.MACHINES["hub"]["repo"] = os.path.join(HOME, "another-clone")
rc, _, err = quiet(HR.main, [])
mtab.MACHINES["hub"]["repo"] = HR.cfg.REPO
ok("a project that is not the hub's repo in the machine table: refused, naming both (from here on its repo is the project)",
   rc == 1 and "another-clone" in err and HR.cfg.REPO in err, (rc, err))
lock = HR.paths()[1]
os.makedirs(os.path.dirname(lock), exist_ok=True)
held = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(held, fcntl.LOCK_EX)
os.write(held, b"4242\n")
rc, _, err = quiet(HR.main, [])
os.close(held)
ok("one already up here (its lock): refused, naming its pid", rc == 1 and "another one is up here (pid 4242)" in err, (rc, err))

# ---- 2 ----
daemon, ran, setups, started, served = [None], [], [], [], []


def fake_setup():
    setups.append(1)
    rc = setups_rc.pop(0)
    daemon[0] = after_setup.pop(0)
    return rc


HR.setup, HR.pueued = fake_setup, lambda: daemon[0]
HR.server = lambda bind: served.append(bind) or "up"
A.clock_start = lambda m, w, c: started.append(c)
A.set_clock("hub", [["@reboot", "echo boot"], ["* * * * *", "echo tick"]])
beat = dict.fromkeys(HR.HEARTBEAT, None)
beat.update(pid=os.getpid(), started=0)
t0 = (time.time() // 60) * 60
setups_rc, after_setup = [0], [(100, 5)]
quiet(HR.step, "hub", beat, "127.0.0.1:1", t0)
ok("first step: setup, then the clock (the first record of a boot runs no @reboot) and the file server",
   setups == [1] and started == ["echo tick"] and served == ["127.0.0.1:1"], (setups, started, served))
b = json.load(open(HR.paths()[0]))
ok("the heartbeat: every HEARTBEAT field, the daemon's pid, setup's exit code, when it stepped",
   tuple(b) == HR.HEARTBEAT and (b["pueued"], b["setup"], b["step"], b["server"]) == (100, 0, int(t0), "up"), b)
started.clear()
quiet(HR.step, "hub", beat, "127.0.0.1:1", t0 + 60)
ok("the daemon still up and setup done: no setup, the clock's minute entry only", setups == [1] and started == ["echo tick"],
   (setups, started))
daemon[0], started[:] = None, []
setups_rc, after_setup = [3], [(200, 9)]
quiet(HR.step, "hub", beat, "127.0.0.1:1", t0 + 120)
ok("the daemon gone: setup again; it came back, a new boot, so @reboot runs once", setups == [1, 1] and started == ["echo boot", "echo tick"]
   and beat["setup"] == 3, (setups, started, beat))
started.clear()
setups_rc, after_setup = [0], [(200, 9)]
quiet(HR.step, "hub", beat, None, t0 + 180)
ok("after a setup that failed: setup again although the daemon is up; the same daemon is no new boot; no bind, no file server",
   setups == [1, 1, 1] and started == ["echo tick"] and served == ["127.0.0.1:1"] * 3, (setups, started, served))
rc, out, _ = quiet(HR.main, ["--check"])
ok("--check: up, stepped just now, the daemon running → 0", rc == 0 and "pueue daemon 200" in out, (rc, out))
b = json.load(open(HR.paths()[0]))
for what, change in (("stepped too long ago", dict(step=int(time.time()) - HR.P.HUB_LATE - 5)), ("no daemon", dict(pueued=None)),
                     ("its pid gone", dict(pid=2 ** 22 + 7))):
    A.write_json(HR.paths()[0], dict(b, **change))
    rc, _, err = quiet(HR.main, ["--check"])
    ok(f"--check: {what} → 1", rc == 1, (rc, err))
os.unlink(HR.paths()[0])
ok("--check: no hub run here → 1", quiet(HR.main, ["--check"])[0] == 1)

kid = os.posix_spawnp("true", ["true"], dict(os.environ))
HR.time.sleep(0.5)
had = open(f"/proc/{kid}/stat").read().rsplit(")", 1)[1].split()[0]
HR.reap()
ok("reap: a child that ended and nobody waits for is collected", had == "Z" and not os.path.exists(f"/proc/{kid}"), had)
kid = os.posix_spawnp("true", ["true"], dict(os.environ))
HR.time.sleep(0.5)
HR.reap(keep={kid})
ok("reap: a child the loop waits for itself is left to it", os.waitpid(kid, os.WNOHANG)[0] == kid)

# ---- 3 ----
codes, execs, shut, polls = [], [], [], []
real_execv, real_run, real_time = os.execv, HR.subprocess.run, HR.time
HR.code = lambda: codes.pop(0) if codes else "same"
HR.stop_server = lambda bind: shut.append(("server", bind))


class FakeLoop:
    restart_at = None

    def __init__(self, beat, save, log, now, prev=None):
        self.restart, self.n = False, 0

    def children(self):
        return set()

    def poll(self, now):
        polls.append(now)
        self.n += 1
        self.restart = self.n == FakeLoop.restart_at


class Clock:
    """time for hubrun: each sleep moves it on by at least a second; after n sleeps, SIGTERM."""
    strftime = staticmethod(time.strftime)

    def __init__(self, n):
        self.t, self.n = (real_time.time() // 60) * 60, n

    def time(self):
        return self.t

    def sleep(self, s):
        self.t += max(s, 1)
        self.n -= 1
        if self.n <= 0:
            os.kill(os.getpid(), signal.SIGTERM)
            real_time.sleep(5)


def fake_run(argv, **kw):
    shut.append(("run", argv[-1]))


def fake_execv(exe, argv):
    execs.append(argv)
    os.kill(os.getpid(), signal.SIGTERM)
    real_time.sleep(5)


HR.Loop, HR.subprocess.run, HR.time = FakeLoop, fake_run, Clock(130)
HR.loads = lambda: False
codes[:] = ["a", "a", "b"]
setups_rc, after_setup = [0], [(300, 1)]
try:
    rc, out, _ = quiet(HR.main, [])
finally:
    HR.time = real_time
ok("the hub loop polled every second, a step once a minute (two in 130 s)", len(polls) == 130 and out.count("taskq site setup") == 1
   and len(codes) == 0, (len(polls), codes))
ok("code that changed but does not load: stays on the old one, logged; SIGTERM: pueue shutdown, the file server stopped, exit 0",
   rc == 0 and "does not load" in out and shut == [("run", "shutdown"), ("server", "172.18.0.1:18090")], (rc, out, shut))
HR.loads, HR.os.execv, HR.time, shut[:] = (lambda: True), fake_execv, Clock(5), []
codes[:] = ["a", "b"]
setups_rc, after_setup = [0], [(300, 1)]
was_argv, sys.argv = sys.argv, ["taskq hub run"]
try:
    rc, out, _ = quiet(HR.main, [])
    ok("code that changed and loads: this process's command line again in place (the same interpreter and arguments, although "
       "bin/taskq replaced sys.argv while it ran)", rc == 0 and execs == [[sys.executable, *sys.orig_argv[1:]]]
       and "starting again in place" in out, (rc, execs, out))
    execs[:], FakeLoop.restart_at, HR.time = [], 3, Clock(10)
    setups_rc, after_setup = [0], [(300, 1)]
    rc, out, _ = quiet(HR.main, [])
    ok("the hub loop asks to start again (its project clone changed) and the code loads: in place", rc == 0 and len(execs) == 1
       and "the project clone changed: starting again in place" in out, (rc, execs, out))
finally:
    sys.argv = was_argv
    HR.os.execv, HR.time, HR.subprocess.run = real_execv, real_time, real_run
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)

print(f"\n{fails} failures" if fails else "\nAll passed")
sys.exit(1 if fails else 0)

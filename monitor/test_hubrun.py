#!/usr/bin/env python3
"""Tests for hubrun.py (taskq hub run) with the fixture config under a temp HOME; setup, the file server and re-starting in
place are stand-ins, so nothing is started and no machine is contacted.
  1. refusals: not the hub, a project that is not the hub's repo, one already up (the lock);
  2. step: setup at the first step and after a failed one; the clock with @reboot once per boot (the kernel's boot and the
     start of pid 1); the file server; the heartbeat; --check on it;
  3. the main loop (the hub loop a stand-in, polled every second; a step once a minute): code that changed but does not load is
     not started, code that loads is (in place), as is a loop asking for it (verified checkout update), both once no pass
     runs; SIGTERM stops the file server, leaves the hub's jobs running and exits 0. The hub loop itself: test_hubloop.py.
    python3 monitor/test_hubrun.py
"""
import fcntl
import json
import os
import re
import signal
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
HOME = fixture.tmpdir()
os.environ.update(HOME=HOME, TASKQ_MACHINE="hub")
os.environ.pop("TASKQ_AGENT_HOME", None)
sys.path.insert(0, HERE)
import hubrun as HR  # noqa: E402
import db as D  # noqa: E402
import jobs as JB  # noqa: E402
import mtab  # noqa: E402
import proto as P  # noqa: E402

A = HR.A


ok = fixture.ok


quiet = fixture.capture


# ---- 1 ----
os.environ["TASKQ_MACHINE"] = "site-res"
rc, _, err = quiet(HR.main, [])
os.environ["TASKQ_MACHINE"] = "hub"
ok("off the hub: refused with no_queue", rc == P.EXIT["no_queue"] and "runs on the hub" in err, (rc, err))
mtab.MACHINES["hub"]["repo"] = os.path.join(HOME, "another-clone")
rc, _, err = quiet(HR.main, [])
mtab.MACHINES["hub"]["repo"] = HR.cfg.REPO
ok("a project that is not the hub's repo in the machine table: refused, naming both (from here on its repo is the project)",
   rc == 1 and "another-clone" in err and HR.cfg.REPO in err, (rc, err))
lock = HR.cfg.hub_lock_path()
os.makedirs(os.path.dirname(lock), exist_ok=True)
held = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(held, fcntl.LOCK_EX)
os.write(held, b"4242\n")
rc, _, err = quiet(HR.main, [])
os.close(held)
ok("one already up here (its lock): refused, naming its pid", rc == 1 and "another one is up here (pid 4242)" in err, (rc, err))

# Even distinct writable state directories contend before publishing or starting.
account = HR._run_lock(HR.cfg.account_lock_path())
fcntl.flock(account, fcntl.LOCK_EX)
os.write(account, b"4247\n")
other_state = fixture.tmpdir()
with patch.dict(os.environ, TASKQ_STATE=other_state), patch.object(HR, "locked") as entered:
    rc, _, err = quiet(HR.main, [])
    ok("distinct state directories still share one account lock before side effects", rc == 1 and "pid 4247" in err
       and not entered.called and not os.path.exists(HR.cfg.hub_lock_path()), (rc, err))
os.close(account)
with patch.dict(os.environ, TASKQ_STATE=other_state), patch.object(HR, "locked", return_value=0) as entered:
    ok("a different state can take over after the account holder leaves", HR.run() == 0 and entered.call_count == 1)

# An upgrade can leave an empty new state directory beside the live database and lock.
with patch.dict(os.environ, HOME=fixture.tmpdir(), TASKQ_STANDALONE="1", TASKQ_STATE="", TASKQ_DB=""), \
        patch.dict(HR.cfg._SETTINGS, clear=True):
    old = os.path.expanduser(P.LEGACY_DIRS["state"])
    os.makedirs(os.path.expanduser(P.HUB_STATE_DIR))
    db = D.connect_write(os.path.join(old, P.DB))
    D.set_meta(db, "pass_running", 7)
    db.close()
    db = D.connect(ro=True)
    ok("standalone startup reopens the legacy hub database", D.get_meta(db, "pass_running") == 7)
    db.close()
    with open(os.path.join(old, P.HUB_RUN + ".lock"), "w") as held_file, \
            patch.object(HR, "transfer", side_effect=AssertionError("a second hub must not start")):
        fcntl.flock(held_file, fcntl.LOCK_EX)
        held_file.write("4243\n")
        held_file.flush()
        rc, _, err = quiet(HR.main, [])
        ok("standalone startup honors the legacy hub lock", rc == 1 and "pid 4243" in err, err)

# A lingering repo in the table cannot turn the standalone hub back into a project hub.
with patch.dict(os.environ, TASKQ_STANDALONE="1", SETUP_GPU_LOG="1"), patch.dict(mtab.MACHINES["hub"], repo="/previous/project"):
    with patch.object(HR, "locked", return_value=0):
        ok("standalone startup ignores a previous repo", HR.run() == 0)
    A.set_clock("hub", [["* * * * *", "echo previous"]])
    rc = HR.start_setup().wait(timeout=30)
    clock = json.load(open(A.path("clock", "hub")))
    ok("standalone setup replaces old project commands with a GPU clock independent of the project",
       rc == 0 and len(clock) == 1 and clock[0][0] == "@reboot" and "TASKQ_STANDALONE=1" in clock[0][1]
       and "TASKQ_PROJECT" not in clock[0][1] and "gpu_log.sh" in clock[0][1], (rc, clock))

# ---- 2 ----
ok("boot: the kernel's boot id and the start of pid 1 in clock ticks", HR.boot() == f"{A.boot_id()}/{JB.ticks(1)}", HR.boot())
setups, setups_rc, started, served, boots = [], [], [], [], ["b1/100"]


def fake_setup():
    setups.append(1)
    return setups_rc.pop(0) if setups_rc else 0


def new_beat():
    b = dict.fromkeys(HR.HEARTBEAT)
    b.update(pid=os.getpid(), identity=HR.cfg.process_identity(os.getpid()), started=0)
    return b


HR.boot = lambda: boots[0]
HR.server = lambda bind: served.append(bind) or "up"
A.clock_start = lambda m, w, c: started.append(c)
A.set_clock("hub", [["@reboot", "echo boot"], ["* * * * *", "echo tick"]])
HR.remember_clock("hub")  # same project has an already successful installation
beat = new_beat()
t0 = (time.time() // 60) * 60
with patch.dict(os.environ, TASKQ_STANDALONE="1"):
    stalled = new_beat()
    quiet(HR.setup_result, "hub", stalled, 3)
    quiet(HR.step, "hub", stalled, t0)
    ok("standalone startup cannot run old clock commands if setup fails", not started, started)
quiet(HR.setup_result, "hub", beat, 3)
quiet(HR.step, "hub", beat, t0)
ok("first step: setup (its exit code kept), then the clock (the first record of a boot runs no @reboot)",
   beat["setup"] == 3 and started == ["echo tick"], (setups, beat, started, served))
b = beat.copy()
ok("the heartbeat: every HEARTBEAT field, setup's exit code, the boot, when it stepped, the file server",
   tuple(b) == HR.HEARTBEAT and (b["setup"], b["boot"], b["server"]) == (3, "b1/100", None), b)
started.clear()
HR.setup_result("hub", beat, 0)
quiet(HR.step, "hub", beat, t0 + 60)
ok("after a setup that failed: setup again; the clock's minute entry only", beat["setup"] == 0
   and started == ["echo tick"], (setups, beat, started))
started.clear()
boots[0] = "b1/200"
quiet(HR.step, "hub", beat, t0 + 120)
ok("setup done: no setup; the boot is read once per hub run (no @reboot within one); no bind, no file server",
   beat["boot"] == "b1/100" and started == ["echo tick"],
   (setups, beat, started, served))
started.clear()
beat, boots[0] = new_beat(), "b1/100"
quiet(HR.step, "hub", beat, t0 + 180)
ok("a new hub run on the same boot (started again in place): setup at its first step, no @reboot", started == ["echo tick"], (setups, started))
started.clear()
beat, boots[0] = new_beat(), "b1/300"
quiet(HR.step, "hub", beat, t0 + 240)
ok("a hub run after its container started again (pid 1 started anew): @reboot once", started == ["echo boot", "echo tick"], started)
started.clear()
quiet(HR.step, "hub", beat, t0 + 300)
ok("not again at its next step", started == ["echo tick"], started)
b = beat.copy()
b["step"] = int(time.time())
fd = os.open(HR.cfg.hub_lock_path(), os.O_RDWR)
fcntl.flock(fd, fcntl.LOCK_EX)
os.ftruncate(fd, 0)
os.write(fd, f"{os.getpid()}\n".encode())
account = HR._run_lock(HR.cfg.account_lock_path())
try:
    A.write_json(HR.cfg.hub_run_path(), b)
    ok("a per-state owner alone cannot claim the account", HR.cfg.hub_run() is None and quiet(HR.main, ["--check"])[0] == 1)
    fcntl.flock(account, fcntl.LOCK_EX)
    os.ftruncate(account, 0)
    os.write(account, f"{os.getpid()}\n".encode())
    rc, out, _ = quiet(HR.main, ["--check"])
    ok("--check: just stepped and holding the local lock → 0", rc == 0 and f"taskq hub run up (pid {os.getpid()})" in out, (rc, out))
    for what, change in (("stepped too long ago", dict(step=int(time.time()) - HR.P.HUB_LATE - 5)),
                         ("its pid gone", dict(pid=2 ** 22 + 7)), ("before first step", dict(step=None)),
                         ("nonfinite step", dict(step=float("nan"))), ("future step", dict(step=int(time.time()) + 600)),
                         ("PID reused", dict(identity="another-process")), ("cleanly stopped", dict(stopped=b["step"]))):
        A.write_json(HR.cfg.hub_run_path(), dict(b, **change))
        rc, _, err = quiet(HR.main, ["--check"])
        ok(f"--check: {what} → 1 without traceback", rc == 1 and "Traceback" not in err, (rc, err))
finally:
    os.close(fd)
    os.close(account)
A.write_json(HR.cfg.hub_run_path(), b)
ok("--check: a still-live PID without the lock is not a live Hub", quiet(HR.main, ["--check"])[0] == 1)
os.unlink(HR.cfg.hub_run_path())
ok("--check: no hub run here → 1", quiet(HR.main, ["--check"])[0] == 1)

# A failed setup on a different project must not tick the previous project's clock or consume its minute.
started.clear()
old_clock_owner = HR.clock_owner()
different_project = fixture.tmpdir()
with open(os.path.join(different_project, ".taskq.toml"), "w") as f:
    f.write('name = "clock fixture project"\n')
b_switch = new_beat()
with patch.object(HR.cfg, "project_dir", return_value=different_project):
    quiet(HR.setup_result, "hub", b_switch, 3)
    _, output, _ = quiet(HR.step, "hub", b_switch, t0 + 360)
    ok("a project switch with failed setup does not start even one command from the old project",
       not started and b_switch["clock_paused"] and "no checked clock" in output and HR.clock_owner() != old_clock_owner)

with patch.object(HR.cfg, "project_dir", return_value=different_project):
    A.set_clock("hub", [["* * * * *", "echo new-project"]])
    HR.setup_result("hub", b_switch, 0)
    quiet(HR.step, "hub", b_switch, t0 + 360)
    quiet(HR.step, "hub", b_switch, t0 + 360)
    ok("recovery runs only the new project's expected command once", started == ["echo new-project"] and not b_switch["clock_paused"], started)
    A.set_clock("hub", [["* * * * *", "echo unchecked-replacement"]])
    quiet(HR.step, "hub", b_switch, t0 + 420)
    ok("rewritten clock bytes cannot borrow a prior valid ownership record", started == ["echo new-project"] and b_switch["clock_paused"], started)

# The same nonblocking timeout policy applies to setup and pass sessions.
fixture_child = SimpleNamespace(pid=2 ** 22 + 19, poll=lambda: None)
sb = new_beat()
with (patch.object(HR.cfg, "cron", return_value=[]), patch.dict(mtab.MACHINES["hub"], gpu_log=False),
      patch.object(HR, "start_setup") as spawn, patch.object(A, "clock_tick") as tick):
    HR.prepare_clock("hub", sb, 0)
    HR.step("hub", sb, t0)
    ok("empty clock replaces prior commands and never ticks", HR.checked_clock("hub") == [] and not spawn.called and not tick.called)
with (patch.dict(mtab.MACHINES["hub"], gpu_log=True), patch.object(HR, "start_setup", return_value=fixture_child),
      patch.object(HR.os, "killpg") as send):
    child = HR.prepare_clock("hub", sb, 0)
    ok("a pending setup invalidates old clock ownership", HR.checked_clock("hub") is None)
    for at in (1, HR.SETUP_TIMEOUT + 1, HR.SETUP_TIMEOUT + 5):
        assert HR.HL.child_exit(child, at, HR.SETUP_TIMEOUT, lambda msg: None) is None
    ok("slow setup receives TERM and KILL without a blocking wait", [c.args[1] for c in send.call_args_list] == [signal.SIGTERM, signal.SIGKILL])
    fixture_child.poll = lambda: 1
    ok("setup releases the slot only on reap", HR.HL.child_exit(child, at + 1, HR.SETUP_TIMEOUT, print) == "killed")

kid = os.posix_spawnp("true", ["true"], dict(os.environ))
HR.time.sleep(0.5)
had = open(f"/proc/{kid}/stat").read().rsplit(")", 1)[1].split()[0]
HR.reap()
ok("reap: a child that ended and nobody waits for is collected", had == "Z" and not os.path.exists(f"/proc/{kid}"), had)
kid = os.posix_spawnp("true", ["true"], dict(os.environ))
HR.time.sleep(0.5)
loop = HR.Loop({}, lambda: None, lambda msg: None, time.time())
loop.git = object()
HR.reap(loop.children())
ok("defer reaping while the git thread owns children", os.path.exists(f"/proc/{kid}"))
HR.reap(keep={kid})
ok("reap: a child the loop waits for itself is left to it", os.waitpid(kid, os.WNOHANG)[0] == kid)

# ---- 3 ----
codes, execs, shut, polls, at_exec, setup_gates = [], [], [], [], [], []
real_execv, real_time = os.execv, HR.time
HR.code = lambda: codes.pop(0) if codes else "same"
HR.stop_server = lambda bind: shut.append(("server", bind))


class FakeLoop(HR.HL.Loop):
    restart_at, busy, pending = None, 0, False
    loads = staticmethod(lambda: True)

    def __init__(self, beat, save, log, now, prev=None):
        super().__init__(beat, save, log, now, timers=())
        self.sync_pending, self.n = self.pending, 0

    def children(self):
        return set()

    def stop_pass(self):
        shut.append(("pass", self.proc))
        self.proc = None

    def publish(self, now):
        self.save()

    def poll(self, now, *, local_busy=False):
        polls.append(now)
        setup_gates.append(local_busy)
        self.n += 1
        self.proc = "pass" if self.n <= FakeLoop.busy else None
        if self.n == FakeLoop.restart_at:
            self.sync_pending = True
        if self.sync_pending and not self.proc and not local_busy and not self.pending:
            self.restart = FakeLoop.loads()
            if not self.restart:
                HR.log("updated checkout does not load")


class Clock:
    """time for hubrun: each sleep moves it on by at least a second; after n sleeps, SIGTERM."""
    strftime = staticmethod(time.strftime)

    def __init__(self, n):
        self.t, self.n = (real_time.time() // 60) * 60, n

    def time(self):
        return self.t

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += max(s, 1)
        self.n -= 1
        if self.n <= 0:
            os.kill(os.getpid(), signal.SIGTERM)
            real_time.sleep(5)


def fake_execv(exe, argv):
    execs.append(argv)
    at_exec.append(len(polls))
    os.kill(os.getpid(), signal.SIGTERM)
    real_time.sleep(5)


jd = HR.cfg.state(P.JOBS)
jid = JB.start(jd, "relay_fetch:k1", "sleep 60", step="relay_fetch", key="k1", to="site-res", label="fetch k1")
real_start_setup = HR.start_setup
HR.start_setup = lambda: SimpleNamespace(pid=2 ** 22 + 19, poll=fake_setup, wait=lambda timeout: 0)
HR.Loop, HR.time = FakeLoop, Clock(130)
old_gpu_log = mtab.machine("hub")["gpu_log"]
mtab.MACHINES["hub"]["gpu_log"] = True
FakeLoop.loads = lambda: False
codes[:] = ["a", "a", "b"]
try:
    rc, out, _ = quiet(HR.main, [])
finally:
    HR.time = real_time
ok("the hub loop polled every second, a step once a minute (two in 130 s)", len(polls) == 130 and out.count("taskq site setup") == 1
   and len(codes) == 0, (len(polls), codes))
ok("code that changed but does not load: stays on the old one, logged; SIGTERM: the file server stopped, nothing else run, "
   "the hub's jobs still running, exit 0", rc == 0 and "does not load" in out and served and shut == [("server", "172.18.0.1:18090")]
   and JB.get(jd, jid)["state"] == "running", (rc, out, shut, JB.get(jd, jid)))
FakeLoop.busy, HR.time = 2, Clock(1)
try:
    rc, _, _ = quiet(HR.main, [])
finally:
    FakeLoop.busy, HR.time = 0, real_time
ok("a signal while a scheduling pass is active stops that pass, not an independent hub job",
   rc == 0 and ("pass", "pass") in shut and JB.get(jd, jid)["state"] == "running")
JB.stop(jd, jid)
end = time.time() + 10
while JB.get(jd, jid)["state"] == "running" and time.time() < end:
    time.sleep(0.05)
FakeLoop.loads, HR.os.execv, HR.time, shut[:] = (lambda: True), fake_execv, Clock(5), []
codes[:] = ["a", "b"]
was_argv, sys.argv = sys.argv, ["taskq hub run"]
try:
    rc, out, _ = quiet(HR.main, [])
    ok("code that changed and loads: this process's command line again in place (the same interpreter and arguments, although "
       "bin/taskq replaced sys.argv while it ran)", rc == 0 and execs == [[sys.executable, *sys.orig_argv[1:]]]
       and "starting again in place" in out, (rc, execs, out))
    execs[:], HR.time = [], Clock(5)
    with patch.object(HR, "configuration", side_effect=[["old"], ["new"]]):
        rc, out, _ = quiet(HR.main, [])
    ok("a configuration replacement suspends the old clock before setup or ticks and reloads verified inputs",
       rc == 0 and len(execs) == 1 and "Hub configuration changed" in out and "taskq site setup" not in out, out)
    execs[:], FakeLoop.restart_at, HR.time = [], 3, Clock(10)
    rc, out, _ = quiet(HR.main, [])
    ok("the hub loop asks to start again (its project clone changed) and the code loads: in place", rc == 0 and len(execs) == 1
       and "verified checkout update: starting again in place" in out, (rc, execs, out))
    execs[:], polls[:], at_exec[:], FakeLoop.restart_at, FakeLoop.busy, HR.time = [], [], [], None, 4, Clock(10)
    codes[:] = ["a", "b"]
    rc, out, _ = quiet(HR.main, [])
    ok("code that changed while a pass runs: in place once the pass has ended, not before", rc == 0 and at_exec == [5]
       and "scheduler code changed (a -> b)" in out, (rc, at_exec, out))
    execs[:], polls[:], at_exec[:], HR.time = [], [], [], Clock(10)
    codes[:] = ["a", "b"]
    FakeLoop.loads = lambda: len(polls) < 5
    rc, out, _ = quiet(HR.main, [])
    ok("candidate becoming unreadable while a pass drains is rechecked and not executed",
       rc == 0 and not execs and "updated checkout does not load" in out, (rc, execs, out))
    FakeLoop.loads = lambda: True
    execs[:], polls[:], at_exec[:], FakeLoop.restart_at, HR.time = [], [], [], 2, Clock(10)
    rc, out, _ = quiet(HR.main, [])
    ok("verified checkout update while a pass runs: in place once it has ended", rc == 0 and at_exec == [5]
       and "verified checkout update" in out, (rc, at_exec, out))
    execs[:], codes[:], FakeLoop.pending, FakeLoop.busy, HR.time = [], ["a", "b"], True, 0, Clock(5)
    rc, out, _ = quiet(HR.main, [])
    ok("a changed core cannot trigger a restart, setup, or clock work during an incomplete project update",
       rc == 0 and not execs and "taskq site setup" not in out and HR.cfg.hub_run_state()["clock_paused"], (rc, execs, out))
    FakeLoop.restart_at, FakeLoop.busy, FakeLoop.pending = None, 0, False
    codes.clear()
    polls[:], setup_gates[:], HR.time = [], [], Clock(125)
    HR.start_setup = lambda: SimpleNamespace(pid=2 ** 22 + 19, poll=lambda: None, wait=lambda timeout: 0)
    rc, out, _ = quiet(HR.main, [])
    ok("an in-flight setup only marks local checkout use and keeps the supervisor polling",
       rc == 0 and len(polls) == 125 and all(setup_gates)
       and HR.time.time() - HR.cfg.hub_run_state()["step"] < P.HUB_STEP + 2, (rc, len(polls), setup_gates))
finally:
    sys.argv = was_argv
    HR.os.execv, HR.time, HR.Loop = real_execv, real_time, HR.HL.Loop
    mtab.MACHINES["hub"]["gpu_log"] = old_gpu_log
    HR.start_setup = real_start_setup
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)

# --help itself doesn't prove either actual entry point exists.
candidate = fixture.tmpdir()
for rel, body in {**fixture.hub_sources(), "bin/taskq": "", "monitor/hubrun.py": ""}.items():
    full = os.path.join(candidate, rel)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w") as f:
        f.write(body)
def refusal(text):
    try:
        HR.HL.project.preflight(candidate, hub=True)
    except RuntimeError as e:
        return text in str(e)
    return False

ok("successful fake help cannot mask a missing actual Hub entry", refusal("missing entry point: hubrun"))
with open(os.path.join(candidate, "monitor/hubrun.py"), "w") as f:
    f.write("def main(argv): raise AssertionError('must not start a service')\n")
HR.HL.project.preflight(candidate, hub=True)
ok("strict preflight validates imports and role without calling either entry point", True)
with open(os.path.join(candidate, "queue/relay.py"), "w") as f:
    f.write("raise RuntimeError('cannot load executor reader')\n")
ok("a broken deferred module blocks publication", refusal("cannot load executor reader"))
with open(os.path.join(candidate, "queue/relay.py"), "w") as f:
    f.write(fixture.hub_sources()["queue/relay.py"])
fake_db = os.path.join(candidate, "queue/dummy.db")
with open(fake_db, "wb") as f:
    f.write(b"existing")
ok("unreadable existing database blocks publication through a read-only check",
   refusal("cannot read the Hub database") and open(fake_db, "rb").read() == b"existing")
with open(os.path.join(candidate, "sites/mtab.py"), "w") as f:
    f.write("def whoami(): return 'executor'\ndef hub(): return 'hub'\n")
ok("strict preflight rejects a candidate configured as an executor", refusal("does not identify this machine as the hub"))

os.environ["TUNNEL_BIND"] = "127.0.0.1:1"
try:
    ok("the file server's bind: TUNNEL_BIND wins over the machine table, as for health and xssh",
       HR.transfer("hub") == "127.0.0.1:1", HR.transfer("hub"))
finally:
    del os.environ["TUNNEL_BIND"]
ok("without it, the hub's transfer bind", HR.transfer("hub") == mtab.machine("hub")["transfer"][1], HR.transfer("hub"))

DEPLOY = os.path.join(os.path.dirname(HERE), "deploy", "hub")
used = set(re.findall(r"\$\{(HUB_[A-Z_]+)", open(os.path.join(DEPLOY, "docker-compose.yml")).read()))
example = set(re.findall(r"^#?\s*(HUB_[A-Z_]+)=", open(os.path.join(DEPLOY, ".env.example")).read(), re.M))
table = {v for ln in open(os.path.join(DEPLOY, "README.md")) if ln.startswith("| `") for v in re.findall(r"`(HUB_[A-Z_]+)`", ln.split("|")[1])}
ok("deploy/hub: every ${HUB_*} docker-compose.yml reads is in .env.example and in the README's .env table",
   used and not used - example and not used - table, (sorted(used - example), sorted(used - table)))

fixture.finish()

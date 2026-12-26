#!/usr/bin/env python3
"""Tests for hubloop.py (the hub loop inside taskq hub run) with the fixture config under a temp HOME. The pass is a stand-in
script that records its arguments and ends as told; timings are shortened. Nothing is contacted.
  1. the start is a pass; ten commands before the next poll make one immediate pass;
     commands during a pass make exactly one more after it; taskq hub poke writes its wake file;
  2. nothing but a wake file or PASS_EVERY starts a pass (a hub job starting does not; its end, through its wake file, does);
     PASS_EVERY after the last pass started, a pass with no wake;
  3. a crash keeps the reasons and backs off; the lock held elsewhere is retried without backing off; a hang is killed at
     PASS_MAX and pushed once;
  4. timers: housekeep and progress passes (progress only while tasks run), their last runs survive a restart;
  5. a git wake makes the git step due, no pass; reach waits for the hub's clone to have a command's commit (TASKQ_AT), and
     stops early when the git step it asked for failed or ended without it; the git step fetches and fast-forwards the clone;
  6. taskq hub poke --wait waits while another pass holds the lock.
    python3 monitor/test_hubloop.py
"""
import json
import os
import sys
import shlex
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
HOME = fixture.tmpdir()
os.environ.update(HOME=HOME, TASKQ_MACHINE="hub")
os.environ.pop("TASKQ_AGENT_HOME", None)
sys.path.insert(0, HERE)
import hubloop as HL  # noqa: E402
import hubstate as HS  # noqa: E402
import jobs as JB  # noqa: E402

P = HL.P
P.DEBOUNCE, P.PASS_GAP, P.PASS_MAX, P.PASS_EVERY = 0.3, 0.6, 3, 3600
REC = os.path.join(HOME, "passes.jsonl")
CTL = os.path.join(HOME, "ctl.json")
FAKE = os.path.join(HOME, "fake_pass.py")
with open(FAKE, "w") as f:
    f.write(f"""import json, os, sys, time
c = json.load(open({CTL!r})) if os.path.exists({CTL!r}) else {{}}
open({REC!r}, "a").write(json.dumps(dict(argv=sys.argv[1:], pass_env=os.environ.get("TASKQ_PASS"))) + "\\n")
time.sleep(c.get("sleep", 0))
with os.fdopen(int(sys.argv[sys.argv.index("--result-fd")+1]), "w") as f:
    json.dump(dict(id=sys.argv[sys.argv.index("--round")+1], complete=True, observed=time.time(), seconds=0), f)
sys.exit(c.get("rc", 0))
""")


ok = fixture.ok


def ctl(**kw):
    with open(CTL, "w") as f:
        json.dump(kw, f)


def passes():
    try:
        return [json.loads(x) for x in open(REC)]
    except OSError:
        return []


def new_loop(prev=None, timers=()):
    beat, logs = {}, []
    lp = HL.Loop(beat, lambda: None, logs.append, time.time(), prev=prev, timers=timers)
    lp.pass_cmd = [sys.executable, FAKE]
    return lp, beat, logs


def run(lp, secs, step=0.05):
    end = time.time() + secs
    while time.time() < end:
        lp.poll(time.time())
        time.sleep(step)


def attempt(lp, now):
    action = lp.select(now)
    if action:
        lp.start(action, now)


def settle(lp, limit=10):
    """Poll until the loop is idle with nothing waiting (or limit s)."""
    end = time.time() + limit
    while time.time() < end:
        lp.poll(time.time())
        if lp.proc is None and not lp.wakes and not lp.retry_reasons:
            return True
        time.sleep(0.05)
    return False


def finish_pass(lp, now=None):
    """Start the due pass, wait for its local child, then publish that exact exit."""
    lp.poll(time.time() if now is None else now)
    assert lp.proc is not None, "the expected pass did not start"
    lp.proc["p"].wait(20)
    lp.check_pass(max(time.time(), lp.proc["start"] + 0.01))



def whys():
    return [p["argv"][p["argv"].index("--why") + 1] for p in passes()]


# ---- 1 ----
ctl()
lp, beat, logs = new_loop()
settle(lp)
ps = passes()
ok("the start: one pass, --why says so, TASKQ_PASS set for it", len(ps) == 1 and "start of taskq hub run" in whys()[0]
   and ps[0]["pass_env"] == "1" and not any(a.startswith("--full") for a in ps[0]["argv"]), ps)
ok("hub-run.json fields: last_pass (exit 0) and loop (idle, the next periodic pass)", beat["last_pass"]["rc"] == 0
   and beat["loop"]["state"] == "idle" and beat["loop"]["next"] == int(lp.last_start + P.PASS_EVERY), beat)
names = [HS.poke("cmd", "submit") for _ in range(10)]
lp.poll(lp.last_end + 0.01)
ok("a submission starts scheduling on the first poll even just after another pass", lp.proc is not None)
settle(lp)
ps = passes()
ok("ten commands in one tick: one pass naming the command", len(ps) == 2 and whys()[1] == "taskq submit", whys())
ok("their wake files are consumed and listed in last_pass", not os.listdir(HL.cfg.state(P.WAKE)) and sorted(beat["last_pass"]["names"]) == sorted(names),
   (os.listdir(HL.cfg.state(P.WAKE)), beat["last_pass"]))
ctl(sleep=1)
time.sleep(P.PASS_GAP)
HS.poke("cmd", "retry")
run(lp, 0.6)
ok("a pass is running", lp.proc is not None)
HS.poke("cmd", "add")
HS.poke("cmd", "rm")
ctl()
settle(lp)
ok("pokes during a pass: exactly one more pass after it, with both reasons", len(passes()) == 4 and whys()[2] == "taskq retry"
   and set(whys()[3].split(", ")) == {"taskq add", "taskq rm"}, whys())
rc = HL.main([])
ok("taskq hub poke without a hub run: the wake file is written anyway (the pass runs when it starts)", rc == 0
   and any(n.startswith("poke.") for n in os.listdir(HL.cfg.state(P.WAKE))))
ok("taskq hub poke --wait without a hub run: exit 1", HL.main(["--wait"]) == 1)
settle(lp)
ok("the poke: a pass for taskq hub poke", whys()[-1] == "taskq hub poke", whys())
for n in os.listdir(HL.cfg.state(P.WAKE)):
    os.unlink(os.path.join(HL.cfg.state(P.WAKE), n))

# Measure the scheduling gates with a fixed clock. No subprocess or live git calls here.
gate, state, _ = new_loop(timers=("git",))
gate.retry_reasons.clear()
t = gate.last_start = gate.last_end = time.time()
with patch.object(gate, "start") as start:
    gate.wakes = {"job.1.n": t}
    attempt(gate, t + P.DEBOUNCE)
    ok("a job completion still waits out the gap", not start.called)
    gate.wakes = {"job.2.n": t + P.PASS_GAP}
    attempt(gate, t + P.PASS_GAP)
    ok("a job completion still waits for debounce", not start.called)
    gate.wakes["cmd.submit.n"] = t
    gate.retry_at = t + 60
    attempt(gate, t)
    ok("a submission cannot bypass crash backoff", not start.called)
    gate.retry_at = 0
    state["last_pass"] = {"rc": P.EXIT["pass_busy"]}
    attempt(gate, t)
    ok("another submission cannot spin on a busy pass lock", not start.called)
    state["last_pass"] = {"rc": 0}
    gate.git = type("Delayed", (), {"is_alive": lambda self: True})()
    gate.poll(t)
    ok("a queued command runs during a remote check", start.call_args.args == ("schedule", t) and not gate.blocked())
    gate.poll(t + 240)
    ok("a 240s remote check never fences local services or scheduling", start.call_count == 2 and not gate.blocked())
    gate.ready.set()
    gate.poll(t + 241, local_busy=True)
    ok("a ready candidate waits for setup or service replacement while commands run",
       start.call_count == 3 and not gate.commit.is_set())
    gate.poll(t + 242)
    ok("only actual publication occupies the writer slot", start.call_count == 3 and gate.commit.is_set() and gate.blocked())


# A filesystem cleanup issue does not create a second manual intent or lose the first one.
from types import SimpleNamespace  # noqa: E402
wake_dir = HL.cfg.state(P.WAKE)
os.makedirs(wake_dir, exist_ok=True)
poke, git_wake, fresh = "poke.after-cleanup", "git.after-cleanup", "poke.next-nonce"
for name in (poke, git_wake):
    open(os.path.join(wake_dir, name), "w").close()
logs = []
failed_loop = HL.Loop({}, lambda: None, logs.append, t, timers=("git",))
remove = os.unlink
def refused_wake_remove(path):
    if os.path.basename(path) in (poke, git_wake):
        raise PermissionError("fixture wake directory remove denied")
    return remove(path)

with patch.object(HL.os, "unlink", refused_wake_remove), patch.object(HL.subprocess, "Popen", return_value=SimpleNamespace(poll=lambda: 1)):
    failed_loop.read_wakes(t)
    failed_loop.start("schedule", t)
    failed_loop.check_pass(t + 1)
    failed_loop.timers["git"] = t + 1
    failed_loop.read_wakes(t + 2)
    failed_loop.read_wakes(t + 3)
    ok("unable to remove a consumed poke or git file does not create new work",
       not failed_loop.wakes and failed_loop.timers["git"] == t + 1 and failed_loop.retry_at > t + 3 and
       failed_loop.wake_cleanup == {poke, git_wake})
    open(os.path.join(wake_dir, fresh), "w").close()
    failed_loop.read_wakes(t + 4)
    ok("a genuinely new manual nonce can still wake a Hub during a saved crash delay", list(failed_loop.wakes) == [fresh])
for name in (poke, git_wake, fresh):
    os.unlink(os.path.join(wake_dir, name))

# No real process for the first-launch failure; process creation alone is injected.
spawned, sb, spawn_logs = new_loop()
nonce = HS.poke("poke")
wakefile = os.path.join(HL.cfg.state(P.WAKE), nonce)
fake_child = SimpleNamespace(poll=lambda: 0)
with (patch.object(HL.subprocess, "Popen", side_effect=[OSError(24, "fixture descriptor limit"), fake_child]) as pop,
      patch.object(HL.PU, "once", return_value=None) as send, patch.object(HL.PU, "recovered") as recovered):
    spawned.read_wakes(t)
    attempt(spawned, t)
    ok("failed process creation leaves the original nonce and dirty reasons pending without a false pass receipt",
       spawned.proc is None and os.path.isfile(wakefile) and nonce in spawned.wakes
       and "fixture descriptor limit" in sb["loop"]["alerts"]["health:pass-start"] and sb["last_pass"] is None)
    for seconds in (.2, .5, 1):
        spawned.poll(t + seconds)
    ok("the original poke cannot keep bypassing spawn backoff", pop.call_count == 1)
    again = spawned.spawn_after
    spawned.poll(again)
    ok("nonce is consumed only once a process exists", spawned.proc is not None and not os.path.exists(wakefile))
    spawned.poll(again + 1)
    ok("successful retry produces one terminal receipt and clears the launch alert",
       pop.call_count == 2 and sb["last_pass"]["names"] == [nonce] and sb["last_pass"]["rc"] == 0
       and "health:pass-start" not in sb["loop"]["alerts"] and spawned.spawn_failures == 0)

    spawned.delivery.join(5)
    ok("a launch failure is reported and recovered without depending on a pass",
       send.call_args.args[0] == "health:pass-start" and any(c.args == ("health:pass-start",) for c in recovered.call_args_list))

busy_loop = HL.Loop({}, lambda: None, logs.append, t, timers=())
busy_loop.wakes[poke] = t
with patch.object(HL.subprocess, "Popen", return_value=SimpleNamespace(poll=lambda: P.EXIT["pass_busy"])):
    busy_loop.start("schedule", t)
    busy_loop.check_pass(t + 1)
    saved = json.loads(json.dumps(busy_loop.beat))
restored = HL.Loop({}, lambda: None, logs.append, t + 2, prev=saved, timers=())
with patch.object(HL.subprocess, "Popen", return_value=SimpleNamespace(poll=lambda: 0)):
    restored.start("schedule", t + 3)
    restored.check_pass(t + 4)
ok("busy then restart preserves the original manual waiter and publishes its satisfactory terminal pass once",
   saved["loop"]["pending_wakes"] == [poke] and restored.beat["last_pass"]["names"] == [poke] and
   restored.beat["last_pass"]["rc"] == 0 and not restored.beat["loop"]["pending_wakes"])

# Timeout longer than GIT_EVERY: finishing an update always leaves a scheduling turn.
slow, _, _ = new_loop(timers=("git",))
slow.timers["git"] = slow.git_start = t
slow.git_result = RuntimeError("network timeout")
slow.git = type("Finished", (), {"is_alive": lambda self: False})()
slow.wakes["poke.test"] = t
end = t + P.GIT_EVERY + 50
with patch.object(HL.threading.Thread, "start") as sync, patch.object(slow, "start") as start:
    slow.poll(end)
    ok("a slow Git retry cannot jump ahead of scheduling", not sync.called and slow.timers["git"] == end
       and start.call_args.args == ("schedule", end))

fair, fb, _ = new_loop(timers=("progress", "housekeep"))
fair.running, fair.last_start = 1, t
fair.wakes["cmd.test"] = t
fb["last_pass"] = dict(mode="schedule", rc=0)
with patch.object(fair, "start") as start:
    attempt(fair, t)
    attempt(fair, t + P.PASS_EVERY)
    fair.timers["housekeep"] = t + P.PASS_EVERY
    attempt(fair, t + P.PASS_EVERY + 1)
    ok("continuous commands eventually yield to both due maintenance passes",
       [a.args[0] for a in start.call_args_list] == ["schedule", "housekeep", "progress"])

# Agent hints never become schedule wakes or postpone the all-site timer.
observing, ob, _ = new_loop(timers=("progress",))
observing.running, observing.last_start = 2, t
observing.retry_reasons.clear()
observing.timers["progress"] = t
observing.hints = {"one": "a", "two": "b"}
with patch("agent_box.change_hints", return_value={"one": "new", "two": "b"}) as hints, patch.object(HL.subprocess, "Popen") as spawn:
    spawn.return_value.poll.return_value = 0
    attempt(observing, t + 1)
    ok("an Agent change reads only that site", spawn.call_args.args[0][-2:] == ["--progress", "one"] and not observing.wakes)
    observing.check_pass(t + 2)
    attempt(observing, t + 5)
    ok("unchanged hints are coalesced", spawn.call_count == 1 and observing.timers["progress"] == t)
    hints.return_value = {}
    attempt(observing, t + P.PROGRESS_EVERY)
    ok("missing hints still allow all-site refresh", spawn.call_args.args[0][-1] == "--progress" and spawn.call_count == 2)
    observing.check_pass(t + P.PROGRESS_EVERY + 1)
    observing.wakes["cmd.now"] = t
    attempt(observing, t + P.PROGRESS_EVERY + 1.1)
    ok("refresh does not delay an operator wake", observing.proc["mode"] == "schedule")

independent, ib, _ = new_loop(timers=("progress", "housekeep", "heartbeat"))
child_rc = iter([1, 0, 0, 2, 0])
independent.running = 1
with (patch.object(HL.subprocess, "Popen") as spawn, patch.object(HL, "result_of", return_value=dict(complete=True)),
      patch.object(HL.threading.Thread, "start") as ping):
    # Bind each fake exit code for its process; no actual child is launched.
    spawn.side_effect = lambda *a, **k: SimpleNamespace(poll=(lambda outcome: lambda: outcome)(next(child_rc)))
    independent.start("housekeep", t)
    independent.check_pass(t + 1)
    failed_maintenance = independent.maintenance_retry["housekeep"]
    attempt(independent, t + 2)
    assert independent.proc["mode"] == "schedule"
    independent.check_pass(t + 3)
    attempt(independent, t + 4)
    assert independent.proc["mode"] == "progress"
    independent.check_pass(t + 5)
    ok("a failing upkeep pass backs off separately while scheduling and progress continue", independent.fails == 0
       and independent.maintenance_retry["housekeep"] == failed_maintenance and ib["last_pass"]["mode"] == "progress")
    independent.start("schedule", t + 6)
    independent.check_pass(t + 7)
    independent.timers["progress"] = 0
    attempt(independent, t + 8)
    assert independent.proc["mode"] == "progress"
    independent.check_pass(t + 9)
    independent.timers_due(t + 10)
    ok("a successful maintenance pass never clears a scheduling failure or restores heartbeats",
       independent.fails == 1 and independent.retry_at > t + 10 and not ping.called)

healthy, _, _ = new_loop(timers=("heartbeat",))
with patch.object(HL.threading.Thread, "start") as ping, patch.dict(os.environ, TASKQ_HEARTBEAT=""):
    healthy.last_success = t
    healthy.timers_due(t)
    ok("unset heartbeat never starts a thread or advances the timer", not ping.called and "heartbeat" not in healthy.timers)
    os.environ["TASKQ_HEARTBEAT"] = "fixture"
    healthy.last_success = None
    healthy.timers_due(t)
    healthy.last_success, healthy.lock_since = t, t
    healthy.timers_due(t + P.PASS_SLOW)
    healthy.lock_since = None
    healthy.timers_due(t + P.PASS_EVERY + P.PASS_SLOW + 1)
    ok("no heartbeat before a successful schedule, on prolonged lock wait or after scheduling goes stale", not ping.called)
    healthy.timers_due(t + 1)
    ok("only a recent successful schedule resumes heartbeats", ping.call_count == 1)

settled, _, _ = new_loop(timers=("heartbeat", "git"))
settled.restart, settled.last_success = True, t
with patch.object(HL.threading.Thread, "start") as spawn, patch.object(settled, "start") as start:
    settled.poll(t + 1)
    ok("a pending restart prevents a heartbeat, Git retry or new pass", not spawn.called and not start.called)

# ---- 2 ----
n0 = len(passes())
jobs_dir = HL.cfg.state(P.JOBS)
wake_root = HL.cfg.state(P.WAKE)
gate = os.path.join(HOME, "allow-fixture-job-end")
local = "import os,time,sys; end=time.monotonic()+25\nwhile not os.path.exists(sys.argv[1]) and time.monotonic()<end: time.sleep(.04)"
cmd = " ".join(map(shlex.quote, (sys.executable, "-c", local, gate)))
jid = JB.start(jobs_dir, "relay_fetch:k1", cmd, step="relay_fetch", key="k1", to="site-res", label="fetch k1", wake=wake_root)
run(lp, 0.5)
ok("nothing woke it (a hub job started, files changed elsewhere): no pass", len(passes()) == n0 and not lp.wakes and not lp.retry_reasons, (whys()[n0:], lp.beat["loop"]["dirty"]))
open(gate, "w").close()
end = time.monotonic() + 20
while time.monotonic() < end:
    if os.path.isdir(wake_root) and any(n.startswith(f"job.{jid}.") for n in os.listdir(wake_root)):
        break
    time.sleep(0.04)
else:
    raise AssertionError("the local Hub job never wrote its wake record")
settle(lp, limit=20)
ok("the hub job ended: its wake file makes one pass naming it", len(passes()) == n0 + 1 and whys()[-1] == f"hub job {jid} ended",
   whys()[n0:])
run(lp, 1)
ok("then nothing more", len(passes()) == n0 + 1, whys()[n0:])
P.PASS_EVERY = 2
lp.last_start = time.time() - P.PASS_EVERY - 1
finish_pass(lp)
ok("PASS_EVERY after the last pass started: one pass with no wake, saying why", len(passes()) == n0 + 2
   and whys()[-1] == f"{P.PASS_EVERY // 60} min since the last pass", whys()[n0:])
P.PASS_EVERY = 3600

# ---- 3 ----
n0 = len(passes())
ctl(rc=1)
HS.poke("cmd", "set")
finish_pass(lp)
ok("a crash: the reasons are kept, one failure counted, the next try waits CRASH_BACKOFF",
   "taskq set" in lp.beat["loop"]["dirty"] and lp.fails == 1 and lp.retry_at - time.time() > P.CRASH_BACKOFF[0] - 5 and len(passes()) == n0 + 1,
   (lp.beat["loop"]["dirty"], lp.fails, lp.retry_at - time.time()))
lp.poll((lp.last_end + lp.retry_at) / 2)
ok("no new pass while backing off", lp.proc is None and len(passes()) == n0 + 1)
ctl(rc=P.EXIT["pass_busy"])
pk = HS.poke("poke")
finish_pass(lp, lp.last_end + P.PASS_GAP + 0.01)
ok("taskq hub poke goes through the backoff; the lock held elsewhere (exit pass_busy): no failure counted, the reasons kept",
   len(passes()) == n0 + 2 and lp.fails == 1 and "taskq set" in lp.beat["loop"]["dirty"] and "taskq hub poke" in lp.beat["loop"]["dirty"], (lp.fails, lp.beat["loop"]["dirty"]))
ctl()
lp.retry_at = 0
finish_pass(lp, lp.last_end + P.PASS_GAP + 0.01)
ok("after the backoff: the kept reasons run, the failures reset", lp.fails == 0 and "taskq set" in whys()[-1], (lp.fails, whys()[-1]))
ok("the wake files of a pass that found the lock held are listed by the pass that runs", pk in beat["last_pass"]["names"], beat["last_pass"])
pushed = []
HL.PU.once = lambda key, msg, now=None: pushed.append(msg)
ctl(sleep=60)
HS.poke("cmd", "drain")
lp.poll(lp.last_end + P.PASS_GAP + 0.01)
assert lp.proc is not None, "the hang test must run a real child"
lp.poll(lp.proc["start"] + P.PASS_MAX + 0.01)
lp.proc["p"].wait(5)
lp.delivery.join(5)
lp.poll(lp.proc["start"] + P.PASS_MAX + 1)
ok("a hang: killed at PASS_MAX, pushed once, counted as a failure with the reasons kept", lp.proc is None and len(pushed) == 1
   and "stopped" in pushed[0] and lp.fails == 1 and "taskq drain" in lp.beat["loop"]["dirty"] and beat["last_pass"]["rc"] == "killed", (pushed, lp.fails, lp.beat["loop"]["dirty"]))
ctl()
lp.retry_at, lp.fails = 0, 0
settle(lp)

# ---- 4 ----
lp.enabled = {"housekeep", "progress"}
lp.timers.pop("housekeep", None)
lp.timers.pop("progress", None)
lp.running = 0
n0 = len(passes())
for count, flags, description in (
    (0, ["--housekeep"], "housekeep due: a --housekeep pass; no tasks running: no progress pass"),
    (2, ["--housekeep", "--progress"], "tasks running: a --progress pass, then neither again before its time"),
):
    lp.running = count
    finish_pass(lp, lp.last_end + P.PASS_GAP + 0.01)
    lp.poll(lp.last_end + P.PASS_GAP + 0.01)
    ps = passes()[n0:]
    ok(description, lp.proc is None and [p["argv"][-1] for p in ps] == flags, ps)
lp2, beat2, _ = new_loop(prev=dict(timers=beat["timers"], last_pass=beat["last_pass"]), timers=("housekeep", "progress"))
lp2.running = 2
n0 = len(passes())
finish_pass(lp2, max(time.time(), lp2.last_end + P.PASS_GAP + 0.01))
lp2.poll(lp2.last_end + P.PASS_GAP + 0.01)
ps = passes()[n0:]
ok("a restart: a pass again, the timers' last runs carried over (no housekeep or progress again)",
   lp2.proc is None and len(ps) == 1 and "start of taskq hub run" in whys()[-1], ps)

# Failed periodic passes carry no wake file. Only success consumes a timer.
for mode, rc in (("housekeep", P.EXIT["pass_busy"]), ("progress", 1), ("schedule", P.EXIT["pass_busy"])):
    loop, _, _ = new_loop(timers=(mode,))
    loop.retry_reasons.clear()
    loop.running = 1
    now = time.time()
    if mode != "schedule":
        loop.last_start = now
    ctl(rc=rc)
    attempt(loop, now)
    loop.proc["p"].wait(5)
    loop.check_pass(now + 1)
    ctl()
    attempt(loop, now + 1 + P.PASS_GAP + 0.1)
    if rc == 1:
        after = loop.retry_at if mode == "schedule" else loop.maintenance_retry[mode][1]
        ok("failed mode respects its own backoff", loop.proc is None and after > now)
        attempt(loop, after)
    ok(f"{mode} is retried without a wake after {rc}", loop.proc and loop.proc["mode"] == mode)
    loop.proc["p"].wait(5)
    loop.check_pass(loop.proc["start"] + 1)

# A child in uninterruptible I/O can outlast KILL. Keep supervising its PID without any blocking wait or second pass.
stuck_loop, _, _ = new_loop(timers=())
with (patch.object(HL.subprocess, "Popen") as spawn, patch.object(HL.os, "killpg") as send,
      patch.object(HL.PU, "once", return_value=None) as notify):
    child = spawn.return_value
    child.pid = 2 ** 22 + 19
    child.wait.side_effect = HL.subprocess.TimeoutExpired("hung", 1)
    child.poll.return_value = None
    stuck_loop.start("schedule", t)
    stuck_loop.poll(t + P.PASS_MAX + 1)
    stuck_loop.poll(t + P.PASS_MAX + 12)
    stuck_loop.delivery.join(5)
    ok("KILL still pending: bounded waits, one alert, one child",
       not child.wait.called and send.call_count == 2
       and spawn.call_count == notify.call_count == 1 and stuck_loop.proc is not None)
    child.poll.return_value = -9
    stuck_loop.poll(t + P.PASS_MAX + 13)
    ok("the delayed reap closes the timed-out pass exactly once",
       stuck_loop.proc is None and stuck_loop.beat["last_pass"]["rc"] == "killed" and notify.call_count == 1)

ctl(sleep=60)
stop_loop, _, _ = new_loop()
stop_loop.start("schedule", time.time())
child = stop_loop.proc["p"]
stop_loop.stop_pass()
ok("loop shutdown reaps the current scheduling session", child.poll() is not None and stop_loop.proc is None)
ctl()

# ---- 5 ----
import subprocess  # noqa: E402
import threading  # noqa: E402
lp.retry_reasons.clear()
lp.timers["git"] = time.time()
HS.poke("git")
lp.read_wakes(time.time())
ok("a git wake: no reason for a pass, the git step due now, the file consumed",
   not lp.wakes and not lp.retry_reasons and lp.timers["git"] == 0 and not os.listdir(HL.cfg.state(P.WAKE)), (lp.beat["loop"]["dirty"], lp.wakes))
CLONE = os.path.join(HOME, "clone")
G = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")


def git(*a):
    return subprocess.run(["git", "-C", CLONE, *a], env=G, capture_output=True, text=True, check=True).stdout.strip()


os.makedirs(CLONE)
git("init", "-q")
git("remote", "add", "origin", "git@example.com:Lab/Demo.git")
os.makedirs(os.path.join(CLONE, "bin"))
with open(os.path.join(CLONE, "bin", "taskq"), "w") as f:
    f.write("import os, sys\nif '--project' in sys.argv and os.path.exists(os.path.join(sys.argv[sys.argv.index('--project')+1], 'INVALID')): sys.exit(1)\n")
# A minimal valid pair for actual import-and-role preflight without a real service.
sources = fixture.hub_sources()
sources["queue/cfg.py"] += f"def hub_storage(root): return {HL.cfg.hub_storage()!r}\n"
for rel, body in {**sources, ".taskq.toml": 'name = "fixture-project"\n'}.items():
    dest = os.path.join(CLONE, rel)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w") as f:
        f.write(body)
git("add", ".")
git("commit", "-q", "--allow-empty", "-m", "a")
A = git("rev-parse", "HEAD")
git("commit", "-q", "--allow-empty", "-m", "b")
B = git("rev-parse", "HEAD")
git("reset", "-q", "--hard", A)


def reach(commit, origin="example.com/lab/demo"):
    try:
        HL.reach(json.dumps(dict(origin=origin, commit=commit, project=".")), CLONE)
        return None
    except RuntimeError as e:
        return str(e)


ok("reach: the clone has the commit: at once", reach(A) is None)
ok("reach: a checkout of another repo is refused", "the hub runs example.com/lab/demo" in (reach(A, "example.com/lab/other") or ""))
same_name = os.path.join(CLONE, "project-a")
other_name = os.path.join(CLONE, "project-b")
os.makedirs(same_name)
os.makedirs(other_name)
identity = json.dumps(dict(origin="example.com/lab/demo", commit=A, project="project-a"))
HL.reach(identity, same_name)
try:
    HL.reach(identity, other_name)
except RuntimeError as e:
    ok("same Git commit and origin do not authorize a write for a different subproject", "project-a" in str(e) and "project-b" in str(e))
else:
    ok("same Git commit and origin do not authorize a write for a different subproject", False)
mapped_clone = os.path.join(HOME, "mapped-clone")
subprocess.run(["git", "clone", "-q", CLONE, mapped_clone], env=G, check=True)
subprocess.run(["git", "-C", mapped_clone, "remote", "set-url", "origin", git("remote", "get-url", "origin")], env=G, check=True)
mapped_project = os.path.join(mapped_clone, "project-a")
os.mkdir(mapped_project)
HL.reach(identity, mapped_project)
ok("the same subproject identity works across different absolute paths of local Git clones", True)
real_up = HL.cfg.hub_run
HL.cfg.hub_run = lambda: None
ok("reach: a commit the clone lacks, taskq hub run not up: refused", "not up" in (reach(B) or ""))
HL.cfg.hub_run = lambda: 1
P.GIT_WAIT = 30
threading.Timer(1, git, ("reset", "-q", "--hard", B)).start()
t0 = time.time()
ok("reach: waits until the git step brings the commit, after asking for it with a git wake",
   reach(B) is None and time.time() - t0 < 10 and any(n.startswith("git.") for n in os.listdir(HL.cfg.state(P.WAKE))))
git("reset", "-q", "--hard", A)
P.GIT_WAIT = 3


def stepped(after, error=None):
    t = time.time() + after
    with open(HL.cfg.hub_run_path(), "w") as f:
        json.dump(dict(git=dict(start=t, end=t + 0.1, error=error)), f)


stepped(-10)
ok("reach: not within GIT_WAIT: refused, naming the commit; a git step from before it asked does not count",
   "did not reach " + B[:12] in (reach(B) or ""))
P.GIT_WAIT = 30
for err, want in (("boom", "syncing it failed: boom"), (None, "synced with its origin's main, does not have")):
    t0 = time.time()
    with patch.object(HL.HS, "poke", side_effect=lambda kind: stepped(0, err)):
        got = reach(B) or ""
    ok(f"reach: the git step it asked for ended {'failing' if err else 'without the commit'}: refused at once, saying so",
       want in got and time.time() - t0 < 8, got)
os.remove(HL.cfg.hub_run_path())
lp.git_start, lp.git_result = 100.0, dict(core=False, project=False)
lp.git_done(105.0)
g1 = dict(beat["git"])
lp.git_result = RuntimeError("no network")
lp.git_done(106.0)
ok("each git step's start, end and error go into hub-run.json (reach reads them)",
   g1 == dict(start=100.0, end=105.0, error=None) and beat["git"]["error"] == "no network", (g1, beat["git"]))
with patch.object(HL.PU, "once", return_value=None) as report:
    lp.git_done(107.0 + P.GIT_ALERT)
    lp.delivery.join(5)
    ok("a blocked Git sync immediately publishes the supervisor alert", "health:git" in beat["loop"]["alerts"] and report.called)
    lp.git_result = dict(core=False, project=False)
    lp.git_done(108.0 + P.GIT_ALERT)
    ok("Git recovery is published before another pass", "health:git" not in beat["loop"]["alerts"])

ORIGIN, OTHER = os.path.join(HOME, "origin.git"), os.path.join(HOME, "other")
subprocess.run(["git", "init", "-q", "--bare", ORIGIN], check=True)
subprocess.run(["git", "-C", ORIGIN, "symbolic-ref", "HEAD", "refs/heads/main"], check=True)
git("remote", "set-url", "origin", ORIGIN)
git("push", "-q", "origin", "HEAD:main")
subprocess.run(["git", "clone", "-q", ORIGIN, OTHER], check=True, capture_output=True)
subprocess.run(["git", "-C", OTHER, "commit", "-q", "--allow-empty", "-m", "c"], env=G, check=True)
subprocess.run(["git", "-C", OTHER, "push", "-q", "origin", "HEAD:main"], env=G, check=True, capture_output=True)
C = subprocess.run(["git", "-C", OTHER, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
real_core = HL.CORE
with patch.dict(os.environ, TASKQ_STANDALONE="1"), patch.object(HL, "CORE", OTHER):
    solo = HL.Loop({}, lambda: None, lambda _: None, time.time())
    solo.commit.set()
    solo._git()
    ok("standalone hub starts passes without a project and updates only taskq",
       solo.pass_cmd[1:] == ["--no-project", "internal", "pass"] and solo.git_result == dict(core=False, project=False), solo.git_result)
    ok("a project without a git checkout is left alone", HL.git_sync(HOME) == dict(core=False, project=False))
HL.CORE = OTHER  # core and project both use a local origin
with HL.project.prepare(CLONE) as change:
    tracking = git("rev-parse", "refs/remotes/origin/main")
    git("update-ref", "refs/remotes/origin/main", B)
    try:
        change.publish()
        raise AssertionError("expected a concurrent fetch to cancel publication")
    except RuntimeError as e:
        ok("an independent fetch cannot be overwritten by an older candidate",
           "changed during update" in str(e) and git("rev-parse", "HEAD") == A and git("rev-parse", "origin/main") == B)
    git("update-ref", "refs/remotes/origin/main", tracking)
moved = HL.git_sync(CLONE)
ok("git step: the project clone fetched and fast-forwarded to its origin's main when behind, left alone when not",
   moved == dict(core=False, project=True) and git("rev-parse", "HEAD") == C and HL.git_sync(CLONE)["project"] is False, moved)
assert not HL.pending_publication()


def refuses_sync(why):
    before = git("rev-parse", "HEAD")
    try:
        HL.git_sync(CLONE)
    except RuntimeError as e:
        ok(f"git step preserves {why}", why in str(e) and git("rev-parse", "HEAD") == before, e)
    else:
        raise AssertionError(why)


git("commit", "-q", "--allow-empty", "-m", "local")
refuses_sync("local commits")
git("reset", "-q", "--hard", B)  # sibling of the new origin/main
refuses_sync("local commits")
git("reset", "-q", "--hard", A)
with open(os.path.join(CLONE, "pending"), "w") as f:
    f.write("unsaved")
git("add", "pending")
refuses_sync("local changes")
ok("git step leaves pending edits intact", git("show", ":pending") == "unsaved")
new_app, publisher = os.path.join(HOME, "app"), os.path.join(HOME, "publisher")
for d in (new_app, publisher):
    subprocess.run(["git", "clone", "-q", ORIGIN, d], check=True)
with open(os.path.join(publisher, "INVALID"), "w") as f:
    f.write("bad configuration")
for args in (["add", "INVALID"], ["commit", "-qm", "invalid project"], ["push", "-q", "origin", "HEAD:main"]):
    subprocess.run(["git", "-C", publisher, *args], env=G, check=True)
try:
    HL.git_sync(new_app)
    raise AssertionError("expected failed project preflight")
except RuntimeError as e:
    ok("invalid project fails the joint hub preflight", "preflight" in str(e), e)
for d in (new_app, OTHER):
    heads = subprocess.check_output(["git", "-C", d, "rev-parse", "HEAD", "refs/remotes/origin/main"], text=True)
    ok("failed preflight leaves each live checkout and its bundle source at the last working pair", heads.splitlines() == [C, C])
# Simulate a disk error between the two fast-forwards. No pass may see a half-published pair.
for args in (["rm", "-q", "INVALID"], ["commit", "-qm", "valid project"], ["push", "-q", "origin", "HEAD:main"]):
    subprocess.run(["git", "-C", publisher, *args], env=G, check=True)
normal_publish = HL.project.Update.publish


def interrupted(change):
    if change.root == new_app:
        raise OSError("interrupted publication")
    return normal_publish(change)


pending, pending_beat, _ = new_loop(timers=())
with patch.object(HL.cfg, "project_dir", return_value=new_app), patch.object(HL.cfg, "standalone", return_value=False):
    old_pair = [subprocess.check_output(["git", "-C", d, "rev-parse", "HEAD"], text=True) for d in (OTHER, new_app)]
    pending.commit.set()
    with patch.object(HL, "write_publication", side_effect=OSError("fixture journal write refused")):
        pending._git()
    ok("no durable journal means neither real fixture revision is moved",
       isinstance(pending.git_result, OSError) and not HL.pending_publication()
       and [subprocess.check_output(["git", "-C", d, "rev-parse", "HEAD"], text=True) for d in (OTHER, new_app)] == old_pair)
    with patch.object(HL.project.Update, "publish", interrupted):
        pending._git()
    early = HL.Loop({}, lambda: None, lambda _: None, t0, prev={}, timers=("heartbeat",))
    early.last_success = t0
    with patch.object(early, "start") as start, patch.object(HL.threading.Thread, "start") as thread:
        early.poll(t0 + 1)
    ok("crash before a heartbeat records partial publication: durable pair blocks scheduling and success heartbeat",
       early.sync_pending and HL.pending_publication() and early.timers["git"] == 0
       and not start.called and not thread.called)
    pending.git_done(t0)
    ok("a partial update is distinguished from a network or preflight error",
       isinstance(pending.git_result, HL.project.PublicationError) and pending.sync_pending and pending_beat["git"]["incomplete"], pending.git_result)
    again = HL.Loop({}, lambda: None, lambda _: None, t0, prev=pending_beat, timers=())
    again.git_result = RuntimeError("offline")
    again.git_done(t0 + 1)
    with patch.object(again, "read_wakes"), patch.object(again, "start") as start:
        again.poll(t0 + 2)
        ok("an interrupted update pauses scheduling through a restart and an ordinary fetch failure",
           again.sync_pending and not start.called)
    with patch.object(HL.project, "preflight", wraps=HL.project.preflight) as checks:
        again.commit.set()
        with patch.object(HL, "clear_publication", side_effect=OSError("crash before journal cleanup")):
            again._git()
        after_both = HL.Loop({}, lambda: None, lambda _: None, t0 + 3, prev={}, timers=("heartbeat",))
        after_both.last_success = t0
        with patch.object(after_both, "start") as start, patch.object(HL.threading.Thread, "start") as thread:
            after_both.poll(t0 + 4)
        ok("crash after both moves but before the supervisor accepts them still preserves the journal",
           after_both.sync_pending and HL.pending_publication() and not start.called and not thread.called)
        again._git()
        again.git_done(t0 + 5)
        ok("recovery verifies both live checkouts before allowing restart and clearing the durable pair",
           not again.sync_pending and again.restart and not HL.pending_publication()
           and checks.call_args.args == (OTHER, new_app), again.git_result)
HL.CORE = real_core

# Kill the publisher at each durable boundary. Recovery must require no network.
import signal  # noqa: E402
for boundary in ("journal", "core", "project", "standalone"):
    pair = []
    for label in ("core", "project"):
        path = os.path.join(HOME, boundary + "-" + label)
        subprocess.run(["git", "clone", "-q", ORIGIN, path], check=True)
        subprocess.run(["git", "-C", path, "reset", "-q", "--hard", C], check=True)
        pair.append(path)
    HL.CORE, repo = pair
    if boundary == "standalone":
        repo = None
    crash = """
import os, signal, sys
sys.path.insert(0, sys.argv[1])
import hubloop as L
L.CORE, repo, boundary = sys.argv[2:]
publish = L.project.Update.publish
def interrupt(c):
    if boundary == "journal":
        os.kill(os.getpid(), signal.SIGKILL)
    result = publish(c)
    if c.root == (repo if boundary == "project" else L.CORE):
        os.kill(os.getpid(), signal.SIGKILL)
    return result
L.project.Update.publish = interrupt
L.git_sync(repo or None)
"""
    rc = subprocess.run([sys.executable, "-B", "-c", crash, HERE, HL.CORE, repo or "", boundary], timeout=30).returncode
    assert rc == -signal.SIGKILL and HL.pending_publication(), (rc, boundary)
    recorded = HL.read_publication(repo)
    with patch.dict(os.environ, TASKQ_STATE=os.path.join(HOME, "different-state")):
        try:
            HL.git_sync(repo)
            raise AssertionError("recovery accepted a different state directory")
        except HL.project.PublicationError as error:
            ok("recovery retains the journal when storage changes", "database changed" in str(error) and HL.pending_publication())
    with patch.object(HL.project, "_git", wraps=HL.project._git) as commands:
        HL.git_sync(repo)
    ok(f"offline recovery after SIGKILL at {boundary} verifies the recorded targets",
       not HL.pending_publication() and all(HL.project._git(row["root"], "rev-parse", "HEAD") == row["target"]
                                            for row in recorded.values())
       and not any(c.args[1] == "fetch" for c in commands.call_args_list))
HL.CORE = real_core

# ---- 6 ----
beat3 = {}


def save3():
    with open(HL.cfg.hub_run_path(), "w") as f:
        json.dump(beat3, f)


ctl()
lp3, logs3 = HL.Loop(beat3, save3, [].append, time.time(), timers=()), []
lp3.log, lp3.pass_cmd = logs3.append, [sys.executable, FAKE]
settle(lp3)
time.sleep(P.PASS_GAP)
ctl(rc=P.EXIT["pass_busy"])
res = []
th = threading.Thread(target=lambda: res.append(HL.main(["--wait"])))
th.start()
run(lp3, 2.5)
ctl()
run(lp3, 3)
th.join(10)
ok("taskq hub poke --wait while another pass holds the lock: waits for it, then reports the pass that ran",
   res == [0] and any("holds the lock" in x for x in logs3), (res, logs3))
HL.cfg.hub_run = real_up

t = time.time()
predictor, _, plogs = new_loop(timers=("eta",))
predictor.last_success = t
with patch.object(HL.subprocess, "run") as run, patch.object(HL, "predicting", return_value=True):
    run.return_value = HL.subprocess.CompletedProcess([], 1, "", "ssh: unreachable\n")
    predictor.timers_due(t + 1)
    predictor.eta.join(5)
    predictor.timers_due(t + 2)
    ok("a healthy hub predicts Slurm starts once per ETA_EVERY in the background and logs a failure",
       run.call_count == 1 and run.call_args.args[0][-2:] == ["site", "eta"] and plogs[-1].endswith("ssh: unreachable"), plogs[-1:])
    predictor.timers_due(t + 2 + P.ETA_EVERY)
    predictor.eta.join(5)
    ok("the next prediction runs after ETA_EVERY", run.call_count == 2)

fixture.finish()

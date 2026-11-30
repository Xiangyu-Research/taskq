#!/usr/bin/env python3
"""Tests for hubloop.py (the hub loop inside taskq hub run) with the fixture config under a temp HOME. The pass is a stand-in
script that records its arguments and ends as told; the hub's pueue is a stand-in binary; timings are shortened. Nothing is
contacted.
  1. the start is a full pass; ten pokes within the debounce make one pass, which consumes their wake files and lists them;
     a poke during a pass makes exactly one more after the gap; taskq hub poke writes its wake file;
  2. the due time a pass records wakes the loop; a crash keeps the reasons and backs off; the lock held elsewhere is retried
     without backing off; a hang is killed at PASS_MAX and pushed once;
  3. agents: a changed watch hash wakes it, an empty watch after a restart does not, a new agent process does, two taking turns
     raise one alert and stop waking it; silence wakes it once per threshold; a stalled watch is raised;
  4. a machine without an agent: its watch runs from here and a changed output wakes it; the hub's pueue changing wakes it;
  5. a source waking it too often is held back and raised; command pokes never are;
  6. timers: housekeep and progress passes (progress only while tasks run), their last runs survive a restart.
    python3 monitor/test_hubloop.py
"""
import json
import os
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
import hubloop as HL  # noqa: E402
import hubstate as HS  # noqa: E402
import mtab  # noqa: E402
import db as D  # noqa: E402

P = HL.P
P.DEBOUNCE, P.PASS_GAP, P.PASS_MAX, P.HUB_WATCH = 0.3, 0.6, 3, 0.2
fails = 0
REC = os.path.join(HOME, "passes.jsonl")
CTL = os.path.join(HOME, "ctl.json")
FAKE = os.path.join(HOME, "fake_pass.py")
with open(FAKE, "w") as f:
    f.write(f"""import json, os, sys, time
c = json.load(open({CTL!r})) if os.path.exists({CTL!r}) else {{}}
open({REC!r}, "a").write(json.dumps(dict(argv=sys.argv[1:], pass_env=os.environ.get("TASKQ_PASS"))) + "\\n")
time.sleep(c.get("sleep", 0))
sys.exit(c.get("rc", 0))
""")
PUEUE = os.path.join(HOME, "fake_pueue")
PSTATE = os.path.join(HOME, "pueue_state.json")
with open(PUEUE, "w") as f:
    f.write(f"#!/bin/sh\ncat {PSTATE}\n")
os.chmod(PUEUE, 0o755)
with open(PSTATE, "w") as f:
    json.dump({"tasks": {"1": {"status": "Running", "envs": {"A": "1"}}}, "groups": {}}, f)
mtab.MACHINES["hub"]["pueue"] = PUEUE


def ok(what, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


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
    lp.agent_names, lp.eta = [], False
    return lp, beat, logs


def run(lp, secs, step=0.05):
    end = time.time() + secs
    while time.time() < end:
        lp.poll(time.time())
        time.sleep(step)


def settle(lp, limit=10):
    """Poll until the loop is idle with nothing waiting (or limit s)."""
    end = time.time() + limit
    while time.time() < end:
        lp.poll(time.time())
        if lp.proc is None and not lp.dirty:
            return True
        time.sleep(0.05)
    return False


def whys():
    return [p["argv"][p["argv"].index("--why") + 1] for p in passes()]


# ---- 1 ----
ctl()
lp, beat, logs = new_loop()
settle(lp)
ps = passes()
ok("the start: one full pass, --why says so, TASKQ_PASS set for it", len(ps) == 1 and "--full" in ps[0]["argv"]
   and "start of taskq hub run" in whys()[0] and ps[0]["pass_env"] == "1", ps)
ok("hub-run.json fields: last_pass (exit 0) and loop (idle)", beat["last_pass"]["rc"] == 0 and beat["loop"]["state"] == "idle", beat)
names = [HS.poke("cmd", "nice") for _ in range(10)]
time.sleep(P.PASS_GAP)
settle(lp)
ps = passes()
ok("ten pokes within the debounce: one normal pass (no --full) naming the command", len(ps) == 2 and "--full" not in ps[1]["argv"]
   and whys()[1] == "taskq nice", whys())
ok("their wake files are consumed and listed in last_pass", not os.listdir(HL.cfg.state(P.WAKE)) and sorted(beat["last_pass"]["names"]) == sorted(names),
   (os.listdir(HL.cfg.state(P.WAKE)), beat["last_pass"]))
ctl(sleep=1)
time.sleep(P.PASS_GAP)
HS.poke("cmd", "smoke retry")
run(lp, 0.6)
ok("a pass is running", lp.proc is not None)
HS.poke("cmd", "add")
HS.poke("cmd", "rm")
ctl()
settle(lp)
ok("pokes during a pass: exactly one more pass after it, with both reasons", len(passes()) == 4 and whys()[2] == "taskq smoke retry"
   and set(whys()[3].split(", ")) == {"taskq add", "taskq rm"}, whys())
t_end = beat["last_pass"]["start"] + beat["last_pass"]["took"]
rc = HL.main([])
ok("taskq hub poke without a hub run: the wake file is written anyway (the pass runs when it starts)", rc == 0
   and any(n.startswith("poke.") for n in os.listdir(HL.cfg.state(P.WAKE))))
ok("taskq hub poke --wait without a hub run: exit 1", HL.main(["--wait"]) == 1)
settle(lp)
ok("the poke: a pass for taskq hub poke", whys()[-1] == "taskq hub poke", whys())
for n in os.listdir(HL.cfg.state(P.WAKE)):
    os.unlink(os.path.join(HL.cfg.state(P.WAKE), n))

# ---- 2 ----
db = D.connect(create=True)
with D.tx(db):
    D.set_meta(db, "pass_due", [time.time() + 61.5, "retry of k1"])
    D.set_meta(db, "pass_running", 0)
db.close()
time.sleep(P.PASS_GAP)
HS.poke("poke")
settle(lp)
ok("the due time the pass recorded is read after it", lp.due and lp.due[1] == "retry of k1", lp.due)
n0 = len(passes())
lp.due[0] = time.time()
time.sleep(P.PASS_GAP)
settle(lp)
ok("a due time reached: a pass for it", len(passes()) == n0 + 1 and whys()[-1] == "due: retry of k1", whys()[-3:])
ctl(rc=1)
time.sleep(P.PASS_GAP)
HS.poke("cmd", "set")
run(lp, 1.5)
ok("a crash: the reasons are kept, one failure counted, the next try waits CRASH_BACKOFF",
   lp.dirty.get("taskq set") and lp.fails == 1 and lp.retry_at - time.time() > P.CRASH_BACKOFF[0] - 5 and len(passes()) == n0 + 2,
   (lp.dirty, lp.fails, lp.retry_at - time.time()))
run(lp, 1)
ok("no new pass while backing off", len(passes()) == n0 + 2)
ctl(rc=P.EXIT["pass_busy"])
HS.poke("poke")
run(lp, 1.5)
ok("taskq hub poke goes through the backoff; the lock held elsewhere (exit pass_busy): no failure counted, the reasons kept",
   len(passes()) == n0 + 3 and lp.fails == 1 and "taskq set" in lp.dirty and "taskq hub poke" in lp.dirty, (lp.fails, lp.dirty))
ctl()
lp.retry_at = 0
settle(lp)
ok("after the backoff: the kept reasons run, the failures reset", lp.fails == 0 and "taskq set" in whys()[-1], (lp.fails, whys()[-1]))
pushed = []
HL.Loop.push = lambda self, msg, now: pushed.append(msg)
ctl(sleep=60)
time.sleep(P.PASS_GAP)
HS.poke("cmd", "hold")
run(lp, P.PASS_MAX + 2)
pid = passes()[-1]
ok("a hang: killed at PASS_MAX, pushed once, counted as a failure with the reasons kept", lp.proc is None and len(pushed) == 1
   and "stopped" in pushed[0] and lp.fails == 1 and "taskq hold" in lp.dirty and beat["last_pass"]["rc"] == "killed", (pushed, lp.fails, lp.dirty))
ctl()
lp.retry_at, lp.fails = 0, 0
settle(lp)

# ---- 3 ----
import agent_box  # noqa: E402
box = agent_box.mailbox(agent_box.tunnel().srv_dir(), "site-pueue", "info.json")
os.makedirs(os.path.dirname(box), exist_ok=True)


def info(watch, pid=11, host="gpu1", mtime=None):
    with open(box, "w") as f:
        json.dump(dict(watch=watch, watch_set="x", pid=pid, host=host), f)
    t = mtime or time.time()
    os.utime(box, (t, t))


HS.put_watches({"site-pueue": dict(agent=True, run=False, entries=[["queue", 30, "q"], ["sched", 30, "s"]])})
lp.watch = HS.watches()
lp.agent_names = ["site-pueue"]
now = time.time()
info({"queue": ["a", now], "sched": ["b", now]})
lp.read_agents(now)
lp.dirty.clear()
info({"queue": ["a2", now + 1], "sched": ["b", now + 1]}, mtime=now + 1)
lp.read_agents(now + 1)
ok("a changed watch hash: a reason for that machine", "watch on site-pueue" in lp.dirty, lp.dirty)
lp.dirty.clear()
info({}, pid=11, mtime=now + 2)
lp.read_agents(now + 2)
ok("an empty watch (the agent restarted, no run yet): no reason", not lp.dirty, lp.dirty)
info({"queue": ["a2", now + 3], "sched": ["b", now + 3]}, pid=12, host="gpu1", mtime=now + 3)
lp.read_agents(now + 3)
ok("a new agent process: a reconnect reason; its first runs match what was known, no watch reason",
   "new agent process on site-pueue" in lp.dirty and "watch on site-pueue" not in lp.dirty, lp.dirty)
lp.dirty.clear()
info({"queue": ["a2", now + 4], "sched": ["b", now + 4]}, pid=11, host="gpu1", mtime=now + 4)
lp.read_agents(now + 4)
ok("back to the earlier process shortly after: two agents take turns, raised (agent alert, both named) and no reconnect reason",
   "agent:site-pueue" in lp.alerts and "pid 11" in lp.alerts["agent:site-pueue"] and "pid 12" in lp.alerts["agent:site-pueue"]
   and "new agent process on site-pueue" not in lp.dirty, (lp.alerts, lp.dirty))
lp.dirty.clear()
lp.alerts.clear()
lp.read_agents(now + 4 + P.AGENT_REVIVE + 1)
ok("silent past AGENT_REVIVE: one reason", any(r.startswith("agent on site-pueue silent") for r in lp.dirty), lp.dirty)
lp.dirty.clear()
lp.read_agents(now + 4 + P.AGENT_REVIVE + 2)
ok("still silent, same threshold: no new reason", not lp.dirty, lp.dirty)
lp.read_agents(now + 4 + P.AGENT_DOWN + 1)
ok("silent past AGENT_DOWN: one more reason", any(r.startswith("agent on site-pueue silent") for r in lp.dirty), lp.dirty)
lp.dirty.clear()
t = now + 4 + P.AGENT_DOWN + 2
info({"queue": ["a2", t - 200], "sched": ["b", t]}, pid=11, host="gpu1", mtime=t)
lp.read_agents(t)
ok("calling again: a reason; its queue watch ran last WATCH_STALL runs ago: raised as stopped",
   "agent on site-pueue calls again" in lp.dirty and "health:watch:site-pueue" in lp.alerts and "queue" in lp.alerts["health:watch:site-pueue"],
   (lp.dirty, lp.alerts))
info({"queue": ["a2", t + 1], "sched": ["b", t + 1]}, pid=11, host="gpu1", mtime=t + 1)
lp.read_agents(t + 1)
ok("its watch reports again: the alert is cleared", "health:watch:site-pueue" not in lp.alerts, lp.alerts)
lp.agent_names, lp.agents = [], {}
lp.dirty.clear()

# ---- 4 ----
OUT = os.path.join(HOME, "watched.txt")
with open(OUT, "w") as f:
    f.write("one\n")
HS.put_watches({"hub": dict(agent=False, run=True, entries=[["queue", 0.3, f"cat {OUT}"]])})
lp.watch = HS.watches()
run(lp, 1)
ok("a machine without an agent: its watch runs from here, an unchanged output is no reason", not lp.dirty and lp.local[("hub", "queue")]["sha"],
   (lp.dirty, lp.local))
with open(OUT, "w") as f:
    f.write("two\n")
end = time.time() + 3
while time.time() < end and "watch on hub" not in lp.dirty:
    lp.run_local(time.time())
    time.sleep(0.05)
ok("its output changed: a reason for it", "watch on hub" in lp.dirty, lp.dirty)
lp.watch = {}
lp.run_local(time.time())
ok("no longer in the watch: its runs stop", not lp.local, lp.local)
lp.dirty.clear()
lp.hub_next = 0
lp.hub_pueue(time.time())
with open(PSTATE, "w") as f:
    json.dump({"tasks": {"1": {"status": "Running", "envs": {"B": "2", "A": "1"}}}, "groups": {}}, f)
lp.hub_next = 0
lp.hub_pueue(time.time())
ok("the hub's pueue: only the task envs differ (pueue writes them in a new order each time): no reason", not lp.dirty, lp.dirty)
with open(PSTATE, "w") as f:
    json.dump({"tasks": {"1": {"status": "Done", "envs": {}}}, "groups": {}}, f)
lp.hub_next = 0
lp.hub_pueue(time.time())
ok("a task's status changed: a reason", "the hub's pueue" in lp.dirty, lp.dirty)
lp.dirty.clear()

# ---- 5 ----
t = time.time()
for i in range(P.FLOOD_MAX + 1):
    lp.mark("watch on site-slurm", t + i)
lp.dirty.clear()
for i in range(P.FLOOD_MAX + 1):
    lp.mark("watch on site-slurm", t + i, src="site-slurm")
ok("a source past FLOOD_MAX wakes in an hour: raised; that wake still counts once", "health:flood:site-slurm" in lp.alerts
   and "watch on site-slurm" in lp.dirty, (lp.alerts, lp.dirty))
lp.dirty.clear()
lp.mark("watch on site-slurm", t + P.FLOOD_MAX + 2, src="site-slurm")
ok("the next one soon after is held", not lp.dirty and lp.held.get("site-slurm"), (lp.dirty, lp.held))
lp.mark("taskq nice", t + P.FLOOD_MAX + 2)
ok("a command poke meanwhile is not", "taskq nice" in lp.dirty)
lp.dirty.clear()
later = lp.flood["site-slurm"]["next"] + 1
for src in [s for s in lp.held if later >= lp.flood[s]["next"]]:
    lp.mark(lp.held.pop(src), later, src)
ok("held until its backoff ends, then it counts", "watch on site-slurm" in lp.dirty and not lp.held, (lp.dirty, lp.held))
lp.dirty.clear()
lp.alerts.clear()
lp.flood.clear()

# ---- 6 ----
lp.enabled = {"housekeep", "progress"}
lp.timers.pop("housekeep", None)
lp.timers.pop("progress", None)
lp.running = 0
time.sleep(P.PASS_GAP)
n0 = len(passes())
settle(lp)
run(lp, P.PASS_GAP + 0.5)
ps = passes()[n0:]
ok("housekeep due: a --housekeep pass; no tasks running: no progress pass", [p["argv"][-1] for p in ps] == ["--housekeep"], ps)
lp.running = 2
run(lp, P.PASS_GAP + 0.8)
ps = passes()[n0:]
ok("tasks running: a --progress pass, then neither again before its time", [p["argv"][-1] for p in ps] == ["--housekeep", "--progress"], ps)
lp2, beat2, _ = new_loop(prev=dict(timers=beat["timers"], last_pass=beat["last_pass"]), timers=("housekeep", "progress"))
lp2.running = 2
n0 = len(passes())
settle(lp2)
run(lp2, P.PASS_GAP + 0.5)
ps = passes()[n0:]
ok("a restart: a full pass again (reconcile), the timers' last runs carried over (no housekeep or progress again)",
   len(ps) == 1 and "--full" in ps[0]["argv"], ps)

print(f"\n{fails} failures" if fails else "\nAll passed")
sys.exit(1 if fails else 0)

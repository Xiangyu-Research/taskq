#!/usr/bin/env python3
"""Tests for show.py (taskq show) on a temp hub database with the fixture config; no machine contacted.
  1. unknown key: exit 4; a task in the queue with no assignment recorded yet says so;
  2. the last pass's reasons per executor; all full: one sentence, a lower nice only when it would change the outcome; an old decision gives only its time; --json carries the same;
  3. stopped: the stop and taskq resume, or waiting for its executor when the hub's own resume was refused; claimed: who holds it; an intent on it and a drain of a machine it can go to are listed;
  4. stop ownership for moves and removals, replaced tasks and unavailable metadata;
  5. --spec: the spec and state in the queue (--json: the resolved spec); --log: the task's history (--json); --data only with --log.
    python3 monitor/test_show.py
"""
import json
import os
import sys
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
Q = os.path.join(os.path.dirname(HERE), "queue")
sys.path.insert(0, os.path.join(Q, "testdata"))
import fixture  # noqa: E402

fixture.use()
os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=fixture.tmpdir())
sys.path.insert(0, Q)
sys.path.insert(0, HERE)
import db as D  # noqa: E402

D.connect(create=True)
import hubstate as HS  # noqa: E402
import intents as I  # noqa: E402
import proto  # noqa: E402
import refill  # noqa: E402
import switches  # noqa: E402
import taskq  # noqa: E402
import show as W  # noqa: E402
import wait  # noqa: E402

ok = fixture.ok


def why(*a):
    rc, out, err = fixture.capture(W.main, list(a))
    return rc, out + err


import sample  # noqa: E402
sample.submit(steps=2)
K = [t["key"] for t in taskq.read_tasks()]
k0, k1, k2 = K[0], K[1], K[2]

# ---- 1 ----
rc, out = why("nope/x/0")
ok("unknown key: exit 4", rc == taskq.GONE and "not in the hub queue" in out, out)
rc, out = why(k0)
ok("the default is a status summary without diagnostic sections", rc == 0 and "pending" in out and "configured matches" not in out)
rc, out = why(k0, "--details")
ok("in the queue, no pass recorded yet: pending, where it can go, says nothing is recorded",
   rc == 0 and "pending" in out and "configured matches: " in out and "not recorded" in out, out)

# ---- 2 ----
added = taskq.read_tasks(keys={k0})[0]["added"]
FULL = dict(code="full", device="gpu", occupied=2, limit=2, yields=None)
decision = dict(added=added, op="wait", kind="full", why=None, targets=["site-res", "site-slurm"],
                by_site=[[n, FULL] for n in ("site-res", "site-slurm")])
HS.put_placement(dict(t=1.8e9, tasks={k0: dict(decision, why="site-res: full", by_site=[["site-res", "full"]])}))
ok("obsolete text snapshots expire without inheriting advice", "placement" not in W.gather(k0))
HS.put_placement(dict(t=1.8e9, tasks={k0: decision}, sites={"site-slurm2": "unreachable"}))
rc, out = why(k0, "--details")
ok("show only this task's reasons, once per executor",
   out.count("site-res: full") == 1 and "    site-slurm: full" in out and "unreachable" not in out, out)
ok("every executor full and nothing ahead or displaceable: one sentence, no priority advice",
   "all 2 executors it can go to are at 2/2" in why(k0)[1] and "taskq nice" not in out, out)
HS.put_placement(dict(t=1.8e9, tasks={k0: dict(decision, by_site=[[n, dict(FULL, yields=60)] for n in ("site-res", "site-slurm")])}))
rc, out = why(k0)
ok("a less urgent copy holds a slot: a nice below it changes the outcome", f"next: taskq nice <N> {k0} with N below 60" in out, out)
rc, out = why(k0, "--json")
d = json.loads(out)["why"]
ok("show reports the Hub API version and epoch seconds for display times",
   json.loads(out)["version"] == proto.API_VERSION and d["placement"]["time"] == 1.8e9)
ok("--json: word, placement, brief and next", d["word"] == "pending" and d["placement"]["by_site"][0][1]["code"] == "full"
   and d["brief"] == dict(code="full_all", device="gpu", sites=[["site-res", 2, 2], ["site-slurm", 2, 2]], ahead=0, yields=60)
   and d["action"] == "nice", d)
HS.put_placement(dict(t=1.8e9, tasks={k0: decision, k1: dict(decision, added=taskq.read_tasks(keys={k1})[0]["added"])}))
first, second = W.gather(k0), W.gather(k1)
ok("another copy waiting ahead for the same slots: a lower nice puts it first",
   first["brief"]["ahead"] == 0 and not first["action"] and second["brief"]["ahead"] == 1 and second["action"] == "nice"
   and "before the 1 waiting ahead" in second["next"], (first["brief"], second["brief"], second["next"]))
HS.put_placement(dict(t=1000.0, tasks={k0: decision}))
rc, out = why(k0)
ok("an old decision gives only its time, never a reason or advice", "no current assignment decision" in out
   and "2/2" not in out and "taskq nice" not in out, out)
rc, out = why(k0, "--details")
ok("--details with an old decision: only its time, no per-executor reasons", "last assignment: no current assignment decision" in out
   and "site-res: full" not in out, out)
HS.put_placement(dict(t=1000.0, tasks={k0: dict(decision, kind="skipped")}))
d = W.gather(k0)
ok("an old decision drives no advice (no skip check from it)", d["brief"]["code"] == "stale_plan" and not d["action"] and not d["next"], d)
ok("a decision without a time prints no time", proto.PLAN_FRESH == proto.PASS_MAX + proto.PASS_EVERY
   and __import__("reasons").text(dict(code="stale_plan", at=None)) == "no current assignment decision")
HS.put_placement(dict(t=1.8e9, tasks={k0: dict(decision, claim=dict(site="site-res", since=1.0))}))
ok("a decision about a claim the task no longer has is not attached", "placement" not in W.gather(k0))
HS.put_placement(dict(t=1.8e9, tasks={k0: decision}))

ok("configured matches are independent of the last assignment",
   "site-slurm2" in d["places"] and "sites" not in d["placement"] and d["placement"]["op"] == "wait", d)
for previous in (added - 1, None):
    HS.put_placement(dict(t=1.8e9, tasks={k0: dict(decision, added=previous)}))
    current = W.gather(k0)
    ok("a recycled key never inherits placement or advice", "placement" not in current and not current["next"])
HS.put_placement(dict(t=1.8e9, tasks={k0: dict(added=added, op="take", kind="take", site="site-res", why=dict(code="planned", site="site-res"), by_site=[])}))
current = W.gather(k0)
ok("a chosen executor the task was not claimed on never reads as planned or done",
   "has not started there" in W.show(current) and "planned" not in W.show(current) and not current["claim"] and not current["next"])

# ---- 3 ----
taskq.run(["stop", "--why", "testing", "--", k1])
rc, out = why(k1)
ok("stopped: the stop and taskq resume", "stopped" in out and "testing" in out and f"next: taskq resume {k1}" in out, out)
taskq.run(["take", "--worker", "site-res", k2])
I.main(["move", k2, "--to", "site-slurm"])
switches.put("drain", "site-slurm", "on", why_="maintenance")
rc, out = why(k2, "--details")
ok("claimed: who holds it; the move under way; the drain of a machine it can go to",
   "claimed by site-res" in out and "under way: move" in out and "switch drain site-slurm" in out and "maintenance" in out, out)
ok("stopping while a move is in progress does not suggest resuming the task",
   "stopping" in out and "next: taskq resume" not in out, out)
ok("its events are listed", "recent events:" in out and "move" in out, out)

# ---- 4 ----
taskq.run(["release", "--worker", "site-res", "--token", taskq.claim_info(k2)["token"], k2])
with patch.object(I, "_hub", side_effect=AssertionError("second queue read")):
    current = W.gather(k2)
    ok("after release only the move may resume its stop", current["word"] == "stopped" and not current["next"] and k2 in wait.snapshot({k2})[1])
    replacement = dict(next(t for t in W.queue_view(k2) if t["key"] == k2), added=0)
    ok("an intent from another instance is excluded", not W.gather(k2, [replacement])["intents"])
taskq.run(["stop", "--why", "manual", "--", k2])
current = W.gather(k2)
ok("a new manual stop supersedes the move's ownership", current["next"] == f"taskq resume {k2}" and not current["intents"]
   and k2 not in wait.snapshot({k2})[1], current)
I.main(["intents", "--drop", str(I.rows(key=k2)[0]["id"])])
taskq.run(["resume", k2])
taskq.run(["take", "--worker", "site-res", k2])
I.main(["rm", k2])
taskq.run(["release", "--worker", "site-res", "--token", taskq.claim_info(k2)["token"], k2])
current = W.gather(k2)
ok("pending removal never invites a manual resume or promises automatic resumption",
   current["word"] == "stopped" and not current["next"] and k2 not in wait.snapshot({k2})[1])
I.run()
rc, out = why(k2)
ok("a removed key is absent from the queue", rc == taskq.GONE, out)


with patch.object(taskq, "display_status", side_effect=taskq.DiskError("unreadable fixture storage")):
    for key in (k0, "nope/x/0"):
        for flags in ([], ["--json"]):
            rc, out = why(key, *flags)
            ok("a disk read error returns a safe distinct exit, even for an otherwise known task",
               rc == proto.EXIT["api_read"] and "cannot read the local Hub queue" in out
               and "Traceback" not in out and proto.JSON_MARK not in out, out)

_maintenance = dict(key=k0, queued=True, switches=[dict(name="queue")])
_words = {word: W.suggest(dict(_maintenance, word=word))[1] or "" for word in ("done", "running", "overdue", "failed", "stopped", "pending")}
ok("a global pause concerns pending dispatch only; task diagnosis never suggests clearing it globally",
   _words["done"] == "" and "--log" in _words["running"] and "--log" in _words["overdue"]
   and "retry " in _words["failed"] and "resume " in _words["stopped"] and "not dispatching" in _words["pending"]
   and all("--clear" not in v for v in _words.values()))
ok("check skip reasons before retry clears their history",
   "--spec" in W.suggest(dict(key=k0, queued=True, word="pending", switches=[], placement=dict(kind="skipped")))[1])
refused = dict(op="wait", kind="drained", why=None, by_site=[["site-res", dict(code="drained", device="gpu", detail="maintenance")]],
               claim=dict(site="site-res", since=1.7e9), time=1.8e9)
for word in ("stopped", "failed"):
    o = dict(key=k0, queued=True, word=word, switches=[], intents=[], placement=refused, claim=dict(assigned="site-res"))
    op, text = W.suggest(o)
    shown = W.show(dict(o, text=word, next=text, stopped=None, fail_tail=None, brief=W.brief(o, None, (), {}, 1.8e9)), detail=False)
    ok("a resume or retry the hub planned and the executor refused (drained) waits for that executor instead of a manual resume",
       op == "wait_site" and "resume" not in text and "by itself" in text and "site-res" in text and "maintenance" in shown, (op, text, shown))
    old = dict(o, placement=dict(refused, time=1000.0))
    old["brief"] = W.brief(old, None, (), {}, 1.8e9)
    ok("a refused plan from an old decision gives no wait_site advice", old["brief"]["code"] == "stale_plan" and W.suggest(old) == (None, None))
    for other in (dict(refused, op="admit"), dict(refused, kind="place"), None):
        ok("only a refused plan for this claim replaces the manual action",
           W.suggest(dict(o, placement=other))[0] == ("resume" if word == "stopped" else "retry"))
HS.put_placement(dict(t=1.8e9, tasks={}, sites={"site-res": "fixture placement unavailable"}))
rc, out = why(k0)
ok("missing per-task scheduling evidence is not treated as already sending",
   rc == 0 and "not recorded for this task" in out and "placement unavailable" not in out and "sent now" not in out)
with patch("refill.static_options", side_effect=ValueError("invalid fixture")):
    ok("unable to resolve the spec's targets is not made up as a worker-kind mismatch",
       "configured targets could not be resolved" in why(k0)[1])
with patch("refill.static_options", return_value=({}, {"site-res": refill.Why("worker", dict(code="no_worker", device="gpu")),
                                                      "site-slurm": refill.Why("env", dict(code="env_absent", env="demo"))})) as options:
    out = why(k0)[1]
    ok("one static check reports the exact constraint per site",
       options.call_count == 1 and "site-res: no gpu worker" in out and "site-slurm: env demo not configured" in out)

long_key = "/".join(["research-data"] * 25)
event = dict(at=1, source="relay", kind="failed", key=long_key, site="site-res",
             message=long_key + ": transfer failed because the file is unavailable\nextra details " * 20)
preview = W.event_preview(event, long_key)
ok("a long task path cannot crowd out the human reason or event category",
   len(preview) == 240 and preview.endswith("…") and "relay/failed" in preview and
   "transfer failed because the file is unavailable" in preview and long_key not in preview)
sample = W.gather(k0)
sample["key"] = long_key
sample["timeline"] = [event]
ok("a truncated event preview points to the full history command", "full events: taskq events --key" in W.show(sample, detail=True))

# ---- 5 ----
rc, out = why(k0, "--spec")
ok("--spec: the run_task.sh line and the spec's fields", rc == 0 and out.startswith(f"{k0}: nice") and "run_task.sh" in out and "  cmd " in out, out)
rc, out = why(k0, "--spec", "--json")
ok("--spec --json: the resolved spec", rc == 0 and json.loads(out)["key"] == k0, out[:300])
rc, out = why("nope/x/0", "--spec")
ok("--spec for an unknown key: exit 4", rc == taskq.GONE, out)
data = fixture.tmpdir()
rc, out = why(k0, "--log", "--data", data, "--json")
d = json.loads(out)
ok("--log --json: the task's history for that data dir", rc == 0 and d["key"] == k0 and d["data"] == data and d["attempts"] == [], out[:300])
rc, out = why(k0, "--log", "--data", os.path.join(data, "nope"))
ok("--log with a data dir that is not there: exit 2", rc == 2 and "no data dir" in out, out)
try:
    why(k0, "--data", data)
    ok("--data without --log: refused", False)
except SystemExit as e:
    ok("--data without --log: refused", e.code == 2)

fixture.finish()

#!/usr/bin/env python3
"""Day-to-day switches (queue/switches.py) and what reads them:
  1. no hub database: no switches; set / clear / expiry each write one event; bad names, values, machines
     and workers are refused; prune removes what has ended;
  2. readers: pause (mtab.paused), queue off (qstore.DbStore.enabled, expiry honoured);
  3. drain: site_doc per worker id, relay.topup starts nothing on a drained machine, resident.plan skips a drained worker,
     relay.push_switches writes the executor's copy once, stops running hard-drained resident workers; consumers/drain.py reads
     that copy (admit, tick, expiry);
  4. the command line: drain / pause / queue, each with --clear (no executor contacted: the next pass pushes), and switches.
  5. worker windows: the field's form, inside / outside (across midnight, at start and end), the pass's drain until the next
     start (dry: none), never over a drain set by hand, ending on time on the hub and on the executor.
    python3 queue/test_switches.py"""
import io
import json
import os
import sys
import time
import types
from contextlib import redirect_stderr
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir(prefix="tqswitch")
os.environ["HOME"] = os.path.join(T, "home")
os.makedirs(os.environ["HOME"])
os.environ.update(TASKQ_MACHINE="hub", TASKQ_DB=os.path.join(T, "taskq.db"))
for k in ("TASKQ_DIR", "TASKQ_ROOT", "TASKQ_QSTORE"):
    os.environ.pop(k, None)
sys.path.insert(0, HERE)
import proto  # noqa: E402
import db as D  # noqa: E402
import switches as SW  # noqa: E402
import refill  # noqa: E402
import cfg  # noqa: E402
M = cfg.mtab()

ok = fixture.ok
drained = fixture.worker_drain


def evs():
    c = D.connect()
    try:
        return [dict(kind=k, msg=m, site=s) for k, m, s in c.execute("SELECT kind, msg, site FROM log WHERE source='switch' ORDER BY id")]
    finally:
        c.close()


def cli(*a):
    rc, out, err = fixture.capture(SW.main, list(a))
    return rc, out + err


# 1. no database, then set / clear / expiry
ok("no database: no switches", SW.rows() == [] and SW.Controls.read().drains() == {})
D.connect(create=True).close()
now = time.time()
r = SW.put("drain", "site-res", "soft", why_="testing")
ok("set: stored and read back", drained("site-res")["value"] == "soft" and SW.get("drain", "site-res")["why"] == "testing")
e = evs()
ok("set: one event", len(e) == 1 and e[0]["kind"] == "set" and "drain site-res soft" in e[0]["msg"], e)
SW.put("drain", "site-res", "on")
ok("set again: replaced, not added", len([x for x in SW.rows() if x["name"] == "drain"]) == 1 and drained("site-res")["value"] == "on")
ok("clear: removed with an event", SW.drop("drain", "site-res") and SW.get("drain", "site-res") is None and evs()[-1]["kind"] == "cleared")
ok("clear what is not set: None, no event", SW.drop("drain", "site-res") is None and len(evs()) == 3)
# When recording the control event fails, nothing is committed on either path.
for removing in (False, True):
    if removing:
        SW.put("drain", "site-res", "on")
    before = SW.get("drain", "site-res"), evs()
    with patch.object(SW.events, "_insert", side_effect=OSError("fixture write failure")):
        try:
            if removing:
                SW.drop("drain", "site-res")
            else:
                SW.put("drain", "site-res", "on")
            raise AssertionError("must report the failed control event")
        except OSError:
            pass
    ok("switch update and its control event roll back together",
       (SW.get("drain", "site-res"), evs()) == before and not os.path.exists(SW.events.spool_path()))
SW.drop("drain", "site-res")
for bad, args in (("unknown name", ("nope", "", "on")), ("bad value", ("drain", "site-res", "maybe")),
                  ("unknown machine", ("drain", "nowhere", "on")), ("unknown worker", ("drain", "site-res/gpu9", "on")),
                  ("worker on a machine-only switch", ("pause", "site-res/gpu0", "on")), ("a removed switch", ("hold", "lprob/*", "on")),
                  ("a kind that is config, not a switch", ("ready", "site-res", "2")),
                  ("target on the queue switch", ("queue", "hub", "off")), ("no target", ("drain", "", "on")),
                  ("incomplete drain target", ("drain", "site-res/", "on")), ("incomplete pause target", ("pause", "site-res/", "on"))):
    try:
        SW.put(*args)
        ok(f"refused: {bad}", False, "accepted")
    except ValueError:
        ok(f"refused: {bad}", True)
c = SW.D.connect(create=True)
try:
    c.execute("INSERT INTO switch(name,target,value,t,until,why,by) VALUES('drain','site-res/','on',?,NULL,'old typo','fixture')", (now,))
finally:
    c.close()
ok("a previously stored incomplete target is listed as invalid and never sent to the whole executor",
   SW.site_doc("site-res", {}) == {} and "invalid target" in SW.show([SW.get("drain", "site-res/")])[0])
ok("an old incomplete target can still be cleared by its exact text", bool(SW.drop("drain", "site-res/")))
try:
    SW.put("pause", "site-slurm", "on", until=now - 5)
    ok("refused: an end time in the past", False, "accepted")
except ValueError:
    ok("refused: an end time in the past", True)
SW.put("pause", "site-slurm", "on", until=now + 60, why_="maintenance")
ok("pausing: mtab.pause_set says why and until; the hub still contacts it (mtab.paused is None) to wind it down",
   "maintenance" in (M.pause_set("site-slurm") or "") and "until" in M.pause_set("site-slurm") and M.paused("site-slurm") is None)
ok("ended switch: not in force", SW.get("pause", "site-slurm", now + 120) is None)
msgs = SW.prune(now + 120)
ok("prune: removes what ended, with an event", len(msgs) == 1 and evs()[-1]["kind"] == "expired" and SW.fresh_rows() == [],
   (msgs, SW.fresh_rows()))

stale = SW.put("pause", "site-slurm", "on", until=now + 20, now=now)
replacement = SW.put("pause", "site-slurm", "on", until=now + 600, now=now + 10)
n = len(evs())
with patch.object(SW, "fresh_rows", return_value=[stale]):
    ok("prune: the same switch renewed after the snapshot survives", SW.prune(now + 25) == [])
ok("no expiry event for a renewed switch", len(evs()) == n and SW.get("pause", "site-slurm", now + 25) == replacement)
SW.drop("pause", "site-slurm")

def stop_pause(m, request=None):
    c = SW.D.connect(create=True)
    try:
        with SW.D.tx(c):
            return SW.settle_pause(c, m, SW.get("pause", m)["request"] if request is None else request, "fixture")
    finally:
        c.close()


first = SW.put("pause", "site-slurm", "on", why_="first")
ok("pause: a new request is pausing, nothing new starts and the whole machine is hard-drained with no local end",
   SW.pause("site-slurm")["state"] == "pausing" and SW.site_doc("site-slurm", {})["drain"]["*"] == dict(
       value="on", until=None, why="paused (first)", by=proto.PAUSE_BY), SW.site_doc("site-slurm", {}))
again = SW.put("pause", "site-slurm", "on", why_="second")
ok("pause again while pausing: the same request (its t kept), so earlier evidence still counts", again["request"] == first["request"] and again["t"] == first["t"], (first, again))
ok("a confirmation for another request changes nothing", not stop_pause("site-slurm", "other") and SW.pause("site-slurm")["state"] == "pausing")
ok("the confirmation for this request completes it: paused, an event, no contact", stop_pause("site-slurm") and SW.pause("site-slurm")["state"] == "paused"
   and evs()[-1]["kind"] == "paused" and SW.Controls.read().contact("site-slurm") and M.paused("site-slurm"))
ok("a second confirmation changes nothing", not stop_pause("site-slurm"))
ok("pause while paused: stays paused", SW.put("pause", "site-slurm", "on")["value"] == "stopped" and SW.pause("site-slurm")["state"] == "paused")
SW.drop("pause", "site-slurm")
newer = SW.put("pause", "site-slurm", "on", now=time.time() + 1)
ok("cleared and paused again: a late confirmation of the old request does not end the new one",
   not stop_pause("site-slurm", first["request"]) and SW.pause("site-slurm")["state"] == "pausing" and newer["t"] != first["t"])
with patch.object(SW, "rows", side_effect=OSError("fixture db")):
    ok("controls unreadable: the pause state is unknown and the site counts as paused for new work",
       SW.pause("site-slurm")["state"] == proto.PAUSE_UNKNOWN and M.pause_set("site-slurm"))
SW.put("drain", "site-slurm/gpu", "soft", why_="one card")
ok("a worker's soft drain does not hide the pause's whole-machine hard drain, on the worker and on the hub",
   drained("site-slurm", "gpu")["value"] == "on"
   and refill.worker_drains("site-slurm", SW.Controls.read().drains())["gpu"].startswith("paused"))
SW.drop("pause", "site-slurm")
ok("clearing the pause keeps that worker's own soft drain", drained("site-slurm", "gpu")["value"] == "soft"
   and SW.Controls.read().contact("site-slurm") is None)
SW.drop("drain", "site-slurm/gpu")
SW.put("pause", "site-slurm", "on", why_="old", now=now - 50)
c = SW.D.connect(create=True)
for bad in ("kept", "future"):
    for until in (None, now - 1):
        c.execute("UPDATE switch SET value=?, until=? WHERE name='pause'", (bad, until))
        controls = SW.Controls.read()
        ok("unsupported raw pause blocks contact even when expired",
           controls.pause("site-slurm")["state"] == proto.PAUSE_UNKNOWN and "site-slurm" in controls.error
           and controls.contact("site-slurm") and M.pause_set("site-slurm"))
        for edit in (lambda: SW.put("pause", "site-slurm", "on"), SW.prune, lambda: SW.drop("pause", "site-slurm")):
            try:
                edit()
                raise AssertionError("invalid pause was overwritten")
            except ValueError:
                pass
c.execute("UPDATE switch SET value='on', until=NULL WHERE name='pause'")
c.close()
SW.drop("pause", "site-slurm")
store = M.store()
c = SW.D.connect(create=True)
SW.put("pause", store, "on", why_="disk")
try:
    why = SW.assignment_block(c, "site-res", dict(device="gpu"), fit=None)
    ok("a pausing Store refuses every assignment, saying the tasks reach the executor through it",
       store in (why or "") and "through it" in why, why)
finally:
    SW.drop("pause", store)
    c.close()

# 2. other readers
import qstore  # noqa: E402
st = qstore.DbStore()
ok("queue: on by default", st.enabled())
with patch.object(time, "time", return_value=now) as clock:
    SW.put("queue", "", "off", until=now + 1, why_="pausing for a move")
    ok("queue off: DbStore.enabled is False", not st.enabled() and "pausing for a move" in SW.why(SW.queue_off()))
    clock.return_value += 1
    ok("queue off ended: on again before any prune", st.enabled() and SW.queue_off() is None)
    SW.prune()

# 3. drain
ws = {w["name"]: w for w in M.workers("site-res")}
g0 = ws["gpu0"]
SW.put("drain", "site-res/gpu0", "on", why_="someone needs the card")
doc = SW.site_doc("site-res", {n: w["id"] for n, w in ws.items()})
ok("site_doc: keyed by worker id", list(doc.get("drain", {})) == [g0["id"]] and doc["drain"][g0["id"]]["value"] == "on", doc)
ok("site_doc: says who set it", doc["drain"][g0["id"]]["by"] == SW.get("drain", "site-res/gpu0")["by"] != "", doc)
blocked = lambda workers: refill.blocked("site-res", workers, SW.Controls.read().drains())  # noqa: E731
ok("one worker drained: machine not drained", not blocked(list(ws)))
ok("blocked: one gpu worker of two drained leaves the kind usable; that worker alone is not",
   blocked(["gpu0", "gpu1"]) == [] and [r["target"] for r in blocked(["gpu0"])] == ["site-res/gpu0"])
SW.put("drain", "site-res/gpu1", "soft", until=time.time() + 3600)
ok("blocked: every worker of the kind drained -> the strictest row on each, with their end times",
   [(r["target"], bool(r["until"])) for r in blocked(["gpu0", "gpu1"])] == [("site-res/gpu0", False), ("site-res/gpu1", True)])
SW.put("drain", "site-res", "soft")
ok("blocked: the whole machine drained (soft) -> each worker's strictest row, its own first at the same level, and the"
   " machine's row with no workers given",
   [r["target"] for r in blocked(["gpu0", "gpu1"])] == ["site-res/gpu0", "site-res/gpu1"] and [r["target"] for r in blocked([])] == ["site-res"])
SW.drop("drain", "site-res")
SW.drop("drain", "site-res/gpu1")
import resident  # noqa: E402
rs = dict(jobs=[], taskq=dict(tasks=[dict(key="k1", state=proto.S_FREE, spec=dict(device="gpu"))]))
subs, why, _ = resident.plan("site-res", rs, None, demand=refill.demand("site-res", rs, drains=SW.Controls.read().drains()))
ok("resident.plan: only the undrained GPU worker is started", [w["id"] for w in subs] == [ws["gpu1"]["id"]] and "drained" in why, (subs, why))
import relay  # noqa: E402
RM = relay.RM
with patch.object(RM.M, "store", return_value="site-res"), patch.object(RM.M, "data", return_value="/fixture/data"), patch.object(RM, "op", return_value={}) as store_calls:
    SW.put("pause", "site-res", "on", why_="fixture maintenance")
    RM.store_op("facts", {"items": []})
    ok("a pausing remote store still receives operations: winding down needs it", store_calls.call_count == 1)
    stop_pause("site-res")
    try:
        RM.store_op("facts", {"items": []})
    except RuntimeError as e:
        ok("paused remote store never receives the operation, including queue facts", "fixture maintenance" in str(e) and store_calls.call_count == 1)
    else:
        ok("paused remote store never receives the operation", False)
    SW.drop("pause", "site-res")
    RM.store_op("facts", {"items": []})
    ok("once remote store maintenance ends, the same operation can proceed", store_calls.call_count == 2)

import taskq as TQ  # noqa: E402
from testdata import sample  # noqa: E402

key = sample.enqueue("control/take")

SW.put("drain", "site-res/gpu1", "soft")
ok("final assignment refuses when the last matching worker was drained after planning",
   fixture.take("site-res", key, "fixture")[0] == TQ.PAUSED and TQ.claim_info(key) is None)
SW.drop("drain", "site-res/gpu1")
ok("one matching undrained worker still allows assignment", fixture.take("site-res", key, "fixture")[0] == 0)
SW.put("drain", "site-res", "soft")
with patch.object(relay.RT, "meta_op", side_effect=AssertionError("unexpected transfer")):
    ok("a drain committed after assignment blocks staging while preserving the claim",
       relay.RT.stage("site-res", key, token="fixture") is None and TQ.claim_info(key)["token"] == "fixture")
SW.drop("drain", "site-res")
fixture.lease(["release", "--worker", "site-res", key], "fixture")

with (patch.object(RM.M, "store", return_value="site-res"), patch.object(RM.M, "data", return_value="/fixture/data"),
      patch.object(RM, "op", return_value={"pending": {}}) as store_calls, patch.object(TQ.cfg, "data_dir", return_value=None)):
    task, specs = {"key": "pending"}, {"pending": {"key": "pending"}}
    SW.put("pause", "site-res", "on")
    stop_pause("site-res")
    try:
        TQ.facts([task], full=set(), specs=specs)
    except TQ.DiskError:
        ok("pending split-Store queue receives no facts while in maintenance", not store_calls.called)
    else:
        ok("pending split-Store queue receives no facts while in maintenance", False)
    SW.drop("pause", "site-res")
    result = TQ.facts([task], full=set(), specs=specs)
    ok("pending split-Store queue can resume with refreshed facts",
       "at" in result["pending"] and store_calls.call_count == 1 and len(store_calls.call_args.args[2]["items"]) == 1)


SW.put("drain", "site-res", "soft")
subs, why, _ = relay.topup("site-res", rs, drains=SW.Controls.read().drains())
ok("topup: a drained machine starts nothing", subs == [] and why.startswith("drained"), why)
SW.drop("drain", "site-res")

sent = []


def run(c, i=None):
    sent.append((c, i))
    return 0, "", ""


wj = dict(id=7, name=g0["id"], state="running", rc=None)
rs = dict(jobs=[wj])
msgs, stuck = relay.push_switches("site-res", rs, dry=True)
ok("push dry: says what, sends nothing", msgs and "would push" in msgs[0] and not sent, msgs)
msgs, stuck = relay.push_switches("site-res", rs, dry=False, run=run)
wrote = [x for x in sent if x[1] is not None]
kills = [x for x in sent if " stop " in x[0]]
ok("push: writes the executor's copy", len(wrote) == 1 and json.loads(wrote[0][1]) == doc and proto.ROOT["overrides"] in wrote[0][0], sent)
ok("push: stops the running drained worker's job", len(kills) == 1 and "jobs.py stop " in kills[0][0]
   and kills[0][0].endswith(f"/{proto.ROOT['jobs']} {g0['id']}"), sent)
sent.clear()
msgs, stuck = relay.push_switches("site-res", dict(jobs=[dict(wj, state="stopped", rc=0)], overrides_digest=relay.C.controls_digest(doc)), dry=False, run=run)
ok("push again, nothing changed and the worker stopped: nothing sent", sent == [] and msgs == [], sent)

with patch.object(RM, "unreachable", return_value=None):
    msgs, stuck = relay.push_switches("site-res", None, dry=False, run=run)
    ok("unknown executor state reapplies the drain even after acknowledgment and targets only this worker",
       not stuck and len(sent) == 2 and json.loads(sent[0][1]) == doc and sent[1][0].endswith(" " + g0["id"]), sent)
    sent.clear()
    with patch.object(SW, "site_doc", return_value={}):
        ok("an unread executor never gets a blind clear",
           relay.push_switches("site-res", None, dry=False, run=run) == ([], {}) and not sent)
    with patch.object(RM, "unreachable", return_value="its agent has not called lately"):
        _, stuck = relay.push_switches("site-res", None, dry=False, run=run)
        ok("a blocked stop is urgent and never bypasses connectivity checks",
           not sent and stuck["site:site-res:switches"]["level"] == "urgent", stuck)
    _, stuck = relay.push_switches("site-res", None, dry=False,
                                   run=lambda c, i=None: (1, "", "fixture") if i else run(c))
    ok("a failed control write still requests the worker stop and alerts",
       len(sent) == 1 and " stop " in sent[0][0] and stuck["site:site-res:switches"]["level"] == "urgent")
    sent.clear()


_until = 1_900_000_000
with patch.object(RM, "unreachable", return_value=None), \
        patch.object(SW, "site_doc", return_value={"drain": {"*": dict(value="on", until=_until, why="", by="")}}):
    ok("an unread executor whose only hard drain has expired by the pass clock is not stopped or rewritten",
       relay.push_switches("site-res", None, dry=False, run=run, at=_until + 1) == ([], {}) and not sent, sent)
    relay.push_switches("site-res", None, dry=False, run=run, at=_until - 1)
    ok("the same drain before its end, by the pass clock, still stops the worker", any(" stop " in c for c, _ in sent), sent)
    sent.clear()


# A failed switch read never authorizes connections, launches or removal of previous controls.
with patch.object(D, "connect", return_value=None):
    rc, out = cli("switches", "--json")
    ok("unavailable DB is reported, not shown as empty", rc != 0 and "cannot read Hub switches" in out)
    ok("unavailable controls block remote connections", bool(M.paused("site-res")))
    _, stuck = relay.push_switches("site-res", rs, dry=False, run=run)
    ok("no DB connection never clears the executor's existing controls", stuck and not sent)
with patch.object(SW, "fresh_rows", side_effect=OSError("fixture unavailable")):
    ok("unreadable Hub switches do not report the Hub queue enabled", not st.enabled())
    fixture_rs = dict(jobs=[wj], overrides_digest=relay.C.controls_digest(doc))
    msgs, stuck = relay.push_switches("site-res", fixture_rs, dry=False, run=run)
    ok("unreadable Hub switches preserve the currently applied controls and send nothing", not msgs and stuck and not sent)
rs = dict(jobs=[], overrides_digest=relay.C.controls_digest({}))
msgs, stuck = relay.push_switches("site-res", rs, dry=False, run=run)
ok("lost remote controls are resent even if the previous write was acknowledged", bool(sent and msgs and not stuck), (sent, msgs, stuck))
sent.clear()
SW.drop("drain", "site-res/gpu0")
rs["overrides_digest"] = relay.C.controls_digest(doc)
msgs, stuck = relay.push_switches("site-res", rs, dry=False, run=run)
ok("a restored older remote override is cleared using the observed digest",
   bool(sent and json.loads(sent[-1][1]) == {} and msgs and not stuck), (sent, msgs, stuck))
sent.clear()
rs["overrides_digest"] = relay.C.controls_digest({})
ok("once observed controls agree, the relay does not write them again",
   relay.push_switches("site-res", rs, dry=False, run=run) == ([], {}) and not sent)
SW.put("drain", "site-res/gpu0", "on", why_="someone needs the card")


def fail(c, i=None):
    return 1, "", "Permission denied"


SW.put("drain", "site-slurm", "on")
msgs, stuck = relay.push_switches("site-slurm", dict(), dry=False, run=fail)
ok("push fails: one alert", list(stuck) == [proto.alert_id("site", "site-slurm", "switches")], stuck)
SW.drop("drain", "site-slurm")

root = os.path.join(T, "root")
os.makedirs(os.path.join(root, "state"))
os.environ["TASKQ_ROOT"] = root
import importlib.util  # noqa: E402
spec_ = importlib.util.spec_from_file_location("drain_plugin", os.path.join(HERE, "consumers", "drain.py"))
DP = importlib.util.module_from_spec(spec_)
spec_.loader.exec_module(DP)
calls = []
w = types.SimpleNamespace(W=g0["id"], qdir=os.path.join(root, "queue"), runs={}, settling=[], shutdown=lambda m, rc: calls.append((m, rc)))
w.occupancy = lambda: types.SimpleNamespace(held=list(w.runs), cleaning=[], settling=w.settling)
ok("plugin: no file → claims", DP.admit(w) is None)
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(doc, f)
ok("plugin: drained → no claim, says why", "someone needs the card" in (DP.admit(w) or ""))
w.runs = {1: object()}
DP.tick(w)
ok("plugin on: running → stop, release, exit 0", calls and calls[-1][1] == 0 and "releasing" in calls[-1][0], calls)
calls.clear()
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump({"drain": {"*": dict(value="soft", until=None, why="")}}, f)
DP.tick(w)
ok("plugin soft: running → keeps going", calls == [] and DP.admit(w) == "drained")
w.runs, w.settling = {}, ["a/done"]
DP.tick(w)
ok("plugin soft: nothing running but a result still being delivered → waits for it", calls == [], calls)
w.settling = []
DP.tick(w)
ok("plugin soft: idle → exit 0", calls and calls[-1][1] == 0)
calls.clear()
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump({"drain": {"*": dict(value="soft", until=None, why="3 failed", by=proto.DRAIN_BY)}}, f)
DP.tick(w)
ok("plugin automatic soft: idle → stays, claims nothing (its idle rule decides)", calls == [] and "3 failed" in (DP.admit(w) or ""), calls)
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump({"drain": {"*": dict(value="on", until=time.time() - 1, why="")}}, f)
ok("plugin: ended entry no longer counts", DP.admit(w) is None)
_ws = RM.M.workers("site-res")
_mixed = {"drain": {"*": dict(value="soft", until=None, why="machine", by=""),
                    _ws[0]["id"]: dict(value="on", until=time.time() - 60, why="ended", by=""),
                    _ws[1]["id"]: dict(value="on", until=time.time() + 3600, why="timed", by=""),
                    _ws[2]["id"]: dict(value="soft", until=None, why="worker soft", by="")}}
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(_mixed, f)
with patch.object(SW, "site_doc", return_value=_mixed):
    _push = relay.push_switches("site-res", dict(jobs=[dict(wj, name=x["id"]) for x in _ws],
                                                 overrides_digest=relay.C.controls_digest(_mixed)), dry=True)[0]
_hub = {x["id"] for x in _ws if any(m.endswith(f"stop {x['id']}") or f"stop {x['id']}," in m for m in _push)}
_worker = {x["id"]: DP.entry(types.SimpleNamespace(W=x["id"], qdir=w.qdir)) for x in _ws}
ok("hub and worker pick the same drain from a mixed set (machine soft, worker hard ended, hard with an end, soft): the hub stops "
   "exactly the workers that read a hard drain",
   _hub == {k for k, e in _worker.items() if e["value"] == "on"} == {_ws[1]["id"]}
   and [_worker[x["id"]]["why"] for x in _ws] == ["machine", "timed", "worker soft"], (_push, _worker))
from consumers import slurm as slurm_worker  # noqa: E402

j = types.SimpleNamespace(qdir=w.qdir, ncpu=1, device="gpu", runs={1: object()},
                          table_worker=lambda match: next(r for r in RM.M.workers("site-slurm") if match(r)),
                          shutdown=lambda m, rc: calls.append((m, rc)))
j.occupancy = lambda: types.SimpleNamespace(held=list(j.runs), cleaning=[], settling=[])
with patch.dict(os.environ, {"SLURM_JOB_ID": "1234"}):
    slurm_worker.setup(j)
SW.put("drain", "site-slurm/gpu", "on", why_="maintenance")
slurm_doc = SW.site_doc("site-slurm", {x["name"]: x["id"] for x in RM.M.workers("site-slurm")})
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(slurm_doc, f)
calls.clear()
DP.tick(j)
ok("worker-scoped Slurm hard drain releases an existing job, but preserves its concrete identity",
   j.W == "1234" and calls and calls[-1][1] == 0 and "releasing" in calls[-1][0])
SW.put("drain", "site-slurm/gpu", "soft")
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(SW.site_doc("site-slurm", {x["name"]: x["id"] for x in RM.M.workers("site-slurm")}), f)
calls.clear()
DP.tick(j)
ok("worker-scoped Slurm soft drain preserves current work but admits no next task", not calls and DP.admit(j) is not None)
with patch.dict(os.environ, {"SLURM_JOB_ID": "5678"}):
    slurm_worker.setup(j)
j.runs = {}
ok("a subsequently started Slurm job inherits the same drain policy", j.W == "5678" and DP.admit(j) is not None)
slurm_doc["drain"][j.control_worker_id]["until"] = 100
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(slurm_doc, f)
ok("logical Slurm drain expires without another Hub write", DP.entry(j, now=99) is not None and DP.entry(j, now=100) is None)
SW.drop("drain", "site-slurm/gpu")
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(SW.site_doc("site-slurm", {x["name"]: x["id"] for x in RM.M.workers("site-slurm")}), f)
ok("clearing a Slurm worker drain restores admissions", DP.admit(j) is None)
SW.put("drain", "site-slurm/gpu", "soft", until=time.time() + 60)
SW.put("pause", "site-slurm", "on", why_="move out")
pdoc = SW.site_doc("site-slurm", {x["name"]: x["id"] for x in RM.M.workers("site-slurm")})
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(pdoc, f)
j.runs, calls[:] = {1: object()}, []
DP.tick(j)
ok("pausing: the worker's own soft drain does not hide the whole-machine hard drain; a running job is stopped and released",
   pdoc["drain"]["*"]["by"] == proto.PAUSE_BY and calls and calls[-1][1] == 0 and "releasing" in calls[-1][0], (pdoc, calls))
ok("the pause's executor drain never expires locally (only the hub lifts it)", DP.entry(j, now=time.time() + 10 ** 7)["value"] == "on")
SW.drop("pause", "site-slurm")
SW.drop("drain", "site-slurm/gpu")
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(SW.site_doc("site-slurm", {x["name"]: x["id"] for x in RM.M.workers("site-slurm")}), f)
j.runs = {}

w2 = types.SimpleNamespace(W="other-worker", qdir=w.qdir)
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(doc, f)
ok("plugin: another worker's entry does not count", DP.admit(w2) is None)
control_file = os.path.join(root, proto.ROOT["overrides"])
calls.clear()
w.runs = {"running": True}
for invalid in ("{", "[]", '{"drain": 1}', '{"drain":{"*":{"value":"invalid"}}}', '{"drain":{"*":{"value":"on","until":"bad"}}}'):
    with open(control_file, "w") as f:
        f.write(invalid)
    DP.tick(w)
    ok("unknown controls block admission while preserving current work", DP.admit(w) and not calls, invalid)
os.unlink(control_file)
ok("no executor control file allows work", DP.admit(w) is None)
os.environ.pop("TASKQ_ROOT")
SW.drop("drain", "site-res/gpu0")

# 4. command line (an executor is never contacted: the hub's next pass pushes the change)
pushed = []
relay.push_switches = lambda name, rs, dry, now=False, run=None: (pushed.append(name) or [f"pushed {name}"], {})
with patch.dict(M.MACHINES["site-res"], {"label": "Fixture Site"}):
    ok("drain accepts the label but stores the machine key", cli("drain", "Fixture Site/gpu1")[0] == 0
       and SW.get("drain", "site-res/gpu1") and cli("drain", "key:site-res/gpu1", "--clear")[0] == 0)
rc, out = cli("drain", "site-res/gpu1", "--for", "2h", "--why", "card swap")
r = SW.get("drain", "site-res/gpu1")
ok("drain: set with an end about 2h away, left to the next pass", rc == 0 and r and abs(r["until"] - time.time() - 7200) < 60 and not pushed
   and "the hub pushes this to site-res at its next pass" in out, out)
rc, out = cli("switches", "--json")
j = json.loads(out)
ok("switches --json: the switch, with the fields", rc == 0 and [x["target"] for x in j["switches"]] == ["site-res/gpu1"]
   and set(j) == set(proto.SWITCH_TOP) and set(j["switches"][0]) == set(proto.SWITCH_JSON), out)
rc, out = cli("switches")
ok("switches: one line per switch, with its reason", rc == 0 and "site-res/gpu1" in out and "card swap" in out, out)
rc, out = cli("drain", "site-res/gpu1", "--clear")
ok("drain --clear: removed, left to the next pass", rc == 0 and SW.get("drain", "site-res/gpu1") is None and not pushed
   and "the hub pushes this to site-res at its next pass" in out, out)
rc, out = cli("drain", "site-res/gpu1", "--clear")
ok("drain --clear what is not drained: exit 1", rc == 1, out)
try:
    with redirect_stderr(io.StringIO()):
        SW.main(["drain", "site-res", "--clear", "--for", "2h"])
    ok("--clear with --for: refused", False, "accepted")
except SystemExit as e:
    ok("--clear with --for: refused", e.code == 2)
rc, out = cli("drain", "nowhere")
ok("drain an unknown machine: exit 2 with the machines", rc == 2 and "site-res" in out, out)
rc, out = cli("pause", "site-slurm2", "--until", "23:59")
ok("pause --until HH:MM: in force, ends within a day", rc == 0 and 0 < SW.get("pause", "site-slurm2")["until"] - time.time() <= 86400, out)
rc, out = cli("pause", "site-slurm2", "--clear")
ok("pause --clear", rc == 0 and SW.get("pause", "site-slurm2") is None, out)
rc, out = cli("queue", "off", "--why", "moving disks")
ok("queue off", rc == 0 and not qstore.DbStore().enabled(), out)
rc, out = cli("queue", "--clear")
ok("queue --clear", rc == 0 and qstore.DbStore().enabled(), out)
try:
    with redirect_stderr(io.StringIO()):
        SW.main(["queue"])
    ok("queue with neither off nor --clear: refused", False, "accepted")
except SystemExit as e:
    ok("queue with neither off nor --clear: refused", e.code == 2)
ok("every change wrote one event", all(x["msg"] for x in evs()) and len([x for x in evs() if x["kind"] == "set"]) >= 10)

# 5. worker windows (WORKER_FIELDS window)
os.environ["TZ"] = "HUB-8"
time.tzset()
day = time.localtime(time.time() + 86400)


def at(h, m=0, s=0, d=0):
    return time.mktime((day.tm_year, day.tm_mon, day.tm_mday + d, h, m, s, 0, 0, -1))


ok("window: hub local time, not UTC", time.gmtime(at(23)).tm_hour == 15)
ok("window_ok: two HH:MM times that differ, or None", all(map(SW.window_ok, (None, ("23:00", "09:00"), ["09:00", "17:30"])))
   and not any(map(SW.window_ok, (("23:00",), ("24:00", "09:00"), ("9:00", "17:00"), ("23:00", "23:00"), "23:00-09:00",
                                  (2300, 900), ("23:00", "09:60"), ("23:00", "09:00", "10:00")))))
NIGHT, DAY = ("23:00", "09:00"), ("09:00", "17:00")
for bad_time in ("25:00", "10:90"):
    rc, out = cli("pause", "site-slurm2", "--until", bad_time)
    ok("out of range wall-clock times are not normalized", rc == 2 and "invalid local time" in out)
try:
    with patch.dict(os.environ, TZ="EST5EDT,M3.2.0/2,M11.1.0/2"):
        time.tzset()
        before_spring = time.mktime((2026, 3, 8, 1, 15, 0, 0, 0, -1))
        after_spring = time.localtime(SW.next_at("02:30", before_spring))
        early_fall = time.mktime((2026, 11, 1, 1, 30, 0, 0, 0, 1))
        ok("short switch times skip a nonexistent local time and choose the next repeated occurrence",
           after_spring[:5] == (2026, 3, 9, 2, 30) and SW.next_at("01:30", early_fall + 20 * 60) == early_fall + 3600)
finally:
    time.tzset()
ok("in_window across midnight: from the start, up to but not at the end",
   [SW.in_window(NIGHT, at(*x)) for x in ((22, 59, 59), (23,), (3,), (8, 59, 59), (9,), (12,))] == [False, True, True, True, False, False])
ok("in_window within a day; None = always",
   [SW.in_window(DAY, at(*x)) for x in ((8, 59), (9,), (16, 59, 59), (17,))] == [False, True, True, False] and SW.in_window(None, at(12)))
ok("next_at: the next start after now, tomorrow once today's has come",
   SW.next_at("23:00", at(9)) == at(23) and SW.next_at("23:00", at(23)) == at(23, d=1) and SW.next_at("23:00", at(23, 30)) == at(23, d=1))

wl = M.MACHINES["site-res"]["workers"]
wl[1]["window"] = NIGHT
n0 = len(evs())
def window(now, dry=False):
    controls = SW.Controls.read(now=now)
    return SW.window_drains(dry, now, controls), controls.drains()


out, preview = window(at(12), dry=True)
ok("window_drains dry: says what it would do, sets nothing", len(out) == 1 and out[0].startswith("would drain site-res/gpu0 (outside its window 23:00-09:00)")
   and drained("site-res", "gpu0", at(12)) is None and len(evs()) == n0, out)
ok("window_drains inside the window: nothing", window(at(23, 30))[0] == [] and window(at(8, 59))[0] == [] and len(evs()) == n0)
out, actual = window(at(9))
ok("window_drains plans the same worker exclusion for real and dry runs", actual.keys() == preview.keys() and "site-res/gpu0" in actual)
r = drained("site-res", "gpu0", at(9))
ok("window_drains outside: drains that worker on, by WINDOW_BY, until the window starts, with one event",
   len(out) == 1 and r and SW.get("drain", "site-res/gpu0", at(9)) and r["value"] == "on" and r["until"] == at(23) and r["by"] == proto.WINDOW_BY
   and "23:00-09:00" in r["why"] and len(evs()) == n0 + 1 and evs()[-1]["kind"] == "set" and evs()[-1]["site"] == "site-res", (out, r))
ok("window_drains: the other workers are left alone", drained("site-res", "gpu1", at(9)) is None and drained("site-res", "cpu", at(9)) is None)
ok("window_drains again: its own drain stands, nothing new", window(at(12))[0] == [] and len(evs()) == n0 + 1
   and drained("site-res", "gpu0", at(12))["until"] == at(23))
ok("the drain ends at the window's start on the hub", drained("site-res", "gpu0", at(23)) is None
   and drained("site-res", "gpu0", at(22, 59))["value"] == "on")
manual = SW.put("drain", "site-res", "on", why_="operator chose to hold it", who="fixture operator", now=at(9))
events_before = len(evs())
ok("automatic failure drain cannot replace a manual whole-site drain committed first",
   SW.put("drain", "site-res", "soft", why_="automatic", who=proto.DRAIN_BY, now=at(12), automatic=True) is None)
stale = SW.Controls([], now=at(12))
ok("a manual site drain wins over a stale automatic window plan, with no additional switch event",
   SW.window_drains(False, at(12), stale) == [] and stale.drains().get("site-res", {}).get("why") == manual["why"]
   and len(evs()) == events_before)
SW.drop("drain", "site-res")
doc = SW.site_doc("site-res", {n: w["id"] for n, w in ws.items()}, now=at(12))
os.environ["TASKQ_ROOT"] = root
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(doc, f)
ok("the executor's copy carries the end time and stops counting at it", doc["drain"][g0["id"]]["until"] == at(23)
   and DP.entry(w, at(22, 59)) and DP.entry(w, at(23)) is None and DP.entry(w, at(23, 30)) is None, doc)
os.environ.pop("TASKQ_ROOT")
SW.prune(at(23))
ok("prune at the start: removed with an event", SW.get("drain", "site-res/gpu0", at(9)) is None and evs()[-1]["kind"] == "expired")
for target, value in (("site-res/gpu0", "soft"), ("site-res", "on")):
    SW.put("drain", target, value, why_="by hand", now=at(12))
    n0 = len(evs())
    ok(f"window_drains: a drain set by hand on {target} is not touched", window(at(12, 5))[0] == []
       and SW.get("drain", target, at(12, 5))["why"] == "by hand" and SW.get("drain", target, at(12, 5))["until"] is None
       and SW.get("drain", "site-res/gpu0" if target == "site-res" else "site-res", at(12, 5)) is None and len(evs()) == n0)
    SW.drop("drain", target)
wl[1]["window"] = ("23:00", "23:00")
try:
    window(at(12))
    ok("window_drains: a bad window raises, naming the worker", False, "accepted")
except ValueError as e:
    ok("window_drains: a bad window raises, naming the worker", "site-res/gpu0" in str(e), str(e))
wl[1].pop("window")

target = "site-res/gpu0"
wl[1]["window"] = NIGHT
import relay_bundle as bundle  # noqa: E402
before = bundle.bundle_id(bundle.contents(None))
other = SW.site_doc("site-slurm", {}, now=at(12))
with patch.object(time, "time", return_value=at(12)):
    rc, out = cli("queue", "window", target, "18:00-08:00")
    ok("regular hours immediately set only this worker's timed drain",
       rc == 0 and drained("site-res", "gpu0")["until"] == at(18) and not drained("site-res", "gpu1"), out)
    stale = SW.Controls.read()
    rc, out = cli("queue", "window", target, "always", "--for", "2h", "--why", "extra time")
    ok("temporary access lifts the automatic stop only, including on the executor",
       rc == 0 and not drained("site-res", "gpu0") and "18:00-08:00" in out and "extra time" in cli("switches")[1], out)
    old = SW.Controls([stale.get("window", target)], now=at(12))
    ok("a racing pass cannot bring back a superseded drain",
       not SW.window_drains(False, at(12), old) and not drained("site-res", "gpu0"))
    snap = SW.Controls.read()
    SW.window_drains(True, at(12), snap)
    ok("override expiry wakes the Hub even when open all day", snap.next_window == at(14))
    ok("updating regular hours preserves temporary access",
       cli("queue", "window", target, "19:00-06:00")[0] == 0 and not drained("site-res", "gpu0"))
    rc, out = cli("switches", "--windows", "--json")
    info = next(row for row in json.loads(out) if row["target"] == target)
    ok("read back both layers with a deadline", info["regular"] == "19:00-06:00" and info["effective"] == "always"
       and info["until"] == at(14), info)
    ok("expired access falls back without waiting for prune", not window(at(13, 59))[1] and
       window(at(14), dry=True)[1][target]["until"] == at(19))
    ok("temporary access can be revoked early", cli("queue", "window", target, "--clear")[0] == 0 and
       drained("site-res", "gpu0")["until"] == at(19))
    ok("a short restrictive override never opens before the regular start",
       cli("queue", "window", target, "15:00-16:00", "--until", "13:00")[0] == 0 and
       drained("site-res", "gpu0")["until"] == at(19))
    ok("reset keeps the override, recomputes the next opening with table hours",
       cli("queue", "window", target, "--reset")[0] == 0 and drained("site-res", "gpu0")["until"] == at(23))
    ok("today ends at local midnight", cli("queue", "window", target, "always", "--today")[0] == 0 and
       SW.get("window-override", target)["until"] == at(0, d=1))
    ok("an override never edits bundle inputs, other sites or worker defaults",
       bundle.bundle_id(bundle.contents(None)) == before and wl[1]["window"] == NIGHT and
       SW.site_doc("site-slurm", {}) == other and not drained("site-res", "gpu1"))
    with patch.object(SW.events, "record", side_effect=OSError("unavailable")):
        ok("failed changes preserve the old override", cli("queue", "window", target, "--clear")[0] == 2)
    ok("control and generated drain roll back together", not drained("site-res", "gpu0") and SW.get("window-override", target))
    SW.put("drain", target, "soft")
    cli("queue", "window", target, "--clear")
    cli("queue", "window", target, "always", "--today")
    ok("manual worker drain survives both opening and closing", drained("site-res", "gpu0")["value"] == "soft")
    SW.drop("drain", target)
    SW.put("pause", "site-res", "on")
    cli("queue", "window", target, "always", "--for", "1h")
    ok("a pause cannot be bypassed", drained("site-res", "gpu0")["by"] == proto.PAUSE_BY)
    SW.drop("pause", "site-res")
    for args in (("site-res", "always"), ("site-res/gpu9", "always"), ("site-slurm/gpu", "always"),
                 (target, "09:00-09:00"), (target, "20:60-09:00"), (target, "always", "--for", "0h")):
        ok(f"reject invalid hours or target {args}", cli("queue", "window", *args)[0] == 2)
    SW.prune(at(13))
    ok("expiry restores the underlying schedule and records one end event",
       not SW.get("window-override", target) and evs()[-1]["kind"] == "expired"
       and window(at(13))[1][target]["until"] == at(23))
wl[1].pop("window")

fixture.finish()

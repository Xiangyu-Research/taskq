#!/usr/bin/env python3
"""Test summary.py (what taskq status reads and builds on the hub) and views.py (the text, drawn from the hub API's documents):
fixed config, a fake hub queue, what relay read and database; no machines."""
import os
import sys
import time
from unittest.mock import patch
from contextlib import nullcontext
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()  # hub database (cfg.state) live under the temp HOME
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import summary as SU  # noqa: E402
import hubapi as HA  # noqa: E402
import views as V  # noqa: E402
import taskstate as TS  # noqa: E402
import events  # noqa: E402
import db as D  # noqa: E402

NOW = datetime(2026, 10, 16, 12, 0)


ok = fixture.ok
OPEN = {n: {w["name"]: [0] for w in SU.M.workers(n)} for n in SU.M.executors() if SU.M.resident(n)}


def ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def train(epochs, total=1000, last=NOW, per_10=600, final=False):
    """A training record as relay keeps it (hubstate.sites): one run with 10-epoch points every per_10 seconds up to last."""
    tl = [[ts(last - timedelta(seconds=per_10 * i)), epochs - 10 * i] for i in range(10, -1, -1)]
    return dict(state="claimed", worker="w", runs=[dict(start=tl[0][0], end=ts(last), epochs_done=epochs, total=total, tl=tl)],
                final=final, ran=True, debug={}, since=(last - timedelta(hours=3)).timestamp())


keys = [f"demo/run-{i}@1" for i in range(25)]
RUN, LATE, WAIT, SEND, HELD, BACK, FAIL, FREE, DONE = keys[:9]


def q(key, state, assigned=None):
    return dict(key=key, recipe="toy", spec=dict(recipe="toy", device="gpu"), state=state, assigned=assigned, claim_token=key if assigned else None, nice=0, note="",
                worker=None, host=None)


queue = dict(enabled=True, tasks=[q(RUN, "claimed", "site-res"), q(LATE, "claimed", "site-slurm"), q(WAIT, "claimed", "site-res"),
                                  q(SEND, "claimed", "site-res"), q(HELD, "claimed", "site-slurm"), q(BACK, "claimed", "site-slurm"),
                                  q(FAIL, "failed"), q(FREE, "free"), q(DONE, "done")])
relay = {"site-res": dict(time=NOW.timestamp() - 600, label="res", tasks={RUN: train(500), WAIT: dict(state="free", runs=[])}, squeue=None, held={},
                         worker_jobs=[], idle=dict(gpu0=[], gpu1=[None], cpu=[None])),
         "site-slurm": dict(time=NOW.timestamp() - 600, label="Slurm",
                            tasks={LATE: train(500, last=NOW - timedelta(hours=10)), BACK: dict(state="done", runs=[])},
                            squeue=[["1", "a", "RUNNING", "1:00", "q", "n1"], ["2", "b", "PENDING", "0:00", "q", "(Priority)"]],
                            bundle="b2", held={HELD: dict(bundle="b2", err="the spec is missing fields res", since=(NOW - timedelta(hours=3)).timestamp())}),
         "site-slurm2": dict(time=NOW.timestamp() - 5 * 3600, label="Slurm2", tasks={}, squeue=[], held={})}
for rec in relay.values():
    for key, observed in rec["tasks"].items():
        observed["claim_token"] = key
probs = [dict(id="site:x", msg="m", plain="something broke", level="normal", kind="site", first=1, active=True, notified=None),
         dict(id="posted:board", msg="n", plain="a note", level="normal", kind="state", first=1, active=True, notified=None)]  # taskq problems post
d = dict(queue=queue, relay=relay, problems=probs, checked="2026-10-16 11:35",
         changes=[dict(t=NOW.timestamp() - 1, key=DONE, added=None, state="done")],
         failed=[dict(t=0, key=FAIL, site=None), dict(t=1, key=FAIL, site="site-slurm")])
o = SU.build(d, NOW)
boot = dict(id="boot:hub:fixture", kind="event", type="boot", plain="Hub reboot", notified=True)
ok("a delivered boot event leaves the attention list without hiding a current problem",
   SU.build(dict(d, problems=[boot, *d["problems"]]), NOW)["attention"] == o["attention"]
   and SU.build(dict(d, problems=[dict(boot, notified=False)]), NOW)["attention"][0]["id"] == boot["id"])
T = o["tasks"]
AT = [a["text"] for a in o["attention"]]
ok("words: running / being sent / ready / done, coming back / failed / pending / done",
   [T[k]["word"] for k in (RUN, SEND, WAIT, BACK, FAIL, FREE, DONE)]
   == [TS.RUNNING, TS.SENDING, TS.READY, TS.BACK, TS.FAILED, TS.PENDING, TS.DONE])
ok("main states come from the backend projection: running, waiting (sent, ready, coming back, pending), failed, done",
   [T[k]["main"] for k in (RUN, LATE, SEND, WAIT, BACK, FAIL, FREE, DONE)]
   == ["running", "running", "waiting", "waiting", "waiting", "failed", "waiting", "done"]
   and all(T[k]["control"] is None and T[k]["transfer"] is None for k in T))
ok("every word has one main except stopping and unobserved, and the dictionary lists each word at most once",
   set(TS.P.TASK_WORDS) - set(TS.P.TASK_MAIN) == {TS.STOPPING, TS.UNOBSERVED}
   and sum(len(w) for _, w in TS.P.TASK_MAINS.values()) == len(TS.P.TASK_MAIN)
   and set(TS.P.TASK_BLOCKED) <= {w for w, m in TS.P.TASK_MAIN.items() if m == "failed"})


def _job(key, step="relay_stage", **kw):
    return dict(dict(step=step, key=key, claim_token=key, to="site-res", state="running", started=NOW.timestamp() - 60), **kw)


def _main(task, jobs, sites=None, **kw):
    sites = {"site-res": {"time": NOW.timestamp(), "tasks": {}}} if sites is None else sites
    r = TS.compute([task], sites, NOW, hub_jobs=jobs, **kw)[task["key"]]
    return r["word"], r["main"], r["control"], r["transfer"]


_sent = dict(q(SEND, "claimed", "site-res"), added=NOW.timestamp() - 3600)
ok("assigned but not yet received: waiting, never transferring without a running send job of that claim",
   _main(_sent, []) == (TS.SENDING, "waiting", None, None)
   and _main(_sent, [_job(SEND, claim_token="older")])[1] == "waiting"
   and _main(_sent, [_job(SEND, to="site-slurm")])[1] == "waiting"
   and _main(_sent, [_job(SEND, state="done")])[1] == "waiting"
   and _main(_sent, [_job(SEND, added=_sent["added"] - 1)])[1] == "waiting"
   and _main(_sent, [dict(_job(SEND), key=RUN)])[1] == "waiting")
ok("a running send job of the same claim, even with clock rollback: transferring, direction send",
   _main(_sent, [_job(SEND, added=_sent["added"], started=NOW.timestamp() - 7200)]) == (TS.SENDING, "transferring", None, "send"))
_back = dict(q(BACK, "claimed", "site-res"), added=NOW.timestamp() - 3600)
_done_there = {"site-res": {"time": NOW.timestamp(), "tasks": {BACK: dict(state="done", claim_token=BACK, runs=[])}}}
ok("done on the executor: waiting to come back, transferring only while the fetch job runs",
   _main(_back, [], _done_there) == (TS.BACK, "waiting", None, None)
   and _main(_back, [_job(BACK, "relay_fetch")], _done_there) == (TS.BACK, "transferring", None, "fetch"))
_unpub = dict(q(BACK, "done", "site-res"), added=NOW.timestamp() - 3600)
ok("Hub done with results not yet published: no main (cause publication), transferring while the fetch runs",
   _main(_unpub, [], _done_there, pending={BACK}) == (TS.UNOBSERVED, None, None, None)
   and _main(_unpub, [_job(BACK, "relay_fetch")], _done_there, pending={BACK}) == (TS.UNOBSERVED, "transferring", None, "fetch"))
_running_there = {"site-res": {"time": NOW.timestamp(), "tasks": {RUN: dict(train(500), claim_token=RUN)}}}
_stopping = dict(q(RUN, "stopped", "site-res"), added=1)
ok("a stop not yet in effect is an overlay on the last evidence: running there, stopping",
   _main(_stopping, [], _running_there) == (TS.STOPPING, "running", "stopping", None))
ok("a stopping task whose executor list is stale has no main",
   _main(_stopping, [], {"site-res": dict(_running_there["site-res"], time=NOW.timestamp() - 7200)})[1:3] == (None, "stopping"))
ok("a move keeps its overlay while stopping or fetching the source, then shows the wait reason",
   _main(_stopping, [], _running_there, control={RUN: ("cancelling", None)}) == (TS.STOPPING, "running", "cancelling", None)
   and _main(_stopping, [], _running_there, control={RUN: ("moving", "site-slurm")}) == (TS.STOPPING, "running", "moving", None)
   and _main(_back, [_job(BACK, "relay_fetch")], _done_there, control={BACK: ("moving", "site-slurm")})
   == (TS.BACK, "transferring", "moving", "fetch")
   and _main(q(FREE, "free"), [], control={FREE: ("moving", "site-slurm")}) == (TS.PENDING, "waiting", None, None))
ok("a stopped task is stopped, missing inputs and an unreadable spec are failed (blocked), unobserved has no main",
   [_main(q(FREE, s), [])[1] for s in ("stopped", "input", "bad")] == ["stopped", "failed", "failed"]
   and _main(dict(q(WAIT, "claimed"), claim_confirmed=False), [])[1] is None)
for raw, expected in [("busy", TS.RUNNING), ("input", TS.MISSING), ("bad", TS.BAD), ("stopped", TS.STOPPED)]:
    rows = TS.compute([q(WAIT, "claimed", "site-res")], {"site-res": {"time": NOW.timestamp(), "tasks": {WAIT: dict(state=raw, claim_token=WAIT)}}}, NOW)
    ok(f"an executor reporting {raw} is not shown as ready", rows[WAIT]["word"] == expected)
held = dict(state="stopped", claim_token=WAIT, ready_hold=True)
rows = TS.compute([q(WAIT, "claimed", "site-res")], {"site-res": {"time": NOW.timestamp(), "tasks": {WAIT: held}}}, NOW)
ok("a capacity hold returns results before releasing the assignment", rows[WAIT]["word"] == TS.BACK and rows[WAIT]["where"] == "site-res")
ok("only submitted steps are counted", keys[20] not in T and keys[21] not in T)
_q2 = dict(queue, tasks=queue["tasks"] + [dict(q(keys[22], "claimed"), host="hubhost"), q(keys[23], "busy")])
_T2 = SU.build(dict(d, queue=_q2), NOW)["tasks"]
ok("claimed by a worker on the hub itself, or unclaimed with its log still changing (busy): running",
   (_T2[keys[22]]["word"], _T2[keys[22]]["where"], _T2[keys[23]]["word"]) == (TS.RUNNING, "hubhost", TS.RUNNING))
for task, sites in [(dict(q(WAIT, "claimed"), claim_confirmed=False), {}),
                    (q(WAIT, "claimed", "site-res"), {"site-res": {"time": NOW.timestamp(), "tasks": {WAIT: dict(state="claimed", claim_token=WAIT, claim_confirmed=False)}}})]:
    ok("a protected claim without running evidence stays unobserved",
       TS.compute([task], sites, NOW)[WAIT]["word"] == TS.UNOBSERVED)
ok("a running training has progress and an estimated finish", abs(T[RUN]["frac"] - 0.5) < 1e-9 and T[RUN]["eta"] > NOW.timestamp())
ok("a training past its estimated finish by over an hour is overdue and listed under Needs you",
   T[LATE]["word"] == TS.OVERDUE and any(LATE in a and "past its estimated finish" in a for a in AT))
ok("Needs you: active problems, posted ones too; an executor with no news for over 2 hours",
   "something broke" in AT and "a note" in AT and any("no news from Slurm2" in a for a in AT))
ok("each item under Needs you has an id: the problem's, overdue:<key>, stale:<machine>",
   [a["id"] for a in o["attention"]] == ["site:x", "posted:board", f"overdue:{LATE}", "stale:site-slurm2"] and o["attention"][0]["since"] == 1)
import switches as _SW  # noqa: E402
_r = _SW.put("pause", "site-slurm2", "on", why_="test")
_b = SU.build(d, NOW)
ok("a pausing machine is still read: no news from it is listed, and its machine row says pausing",
   any(a["id"] == "stale:site-slurm2" for a in _b["attention"])
   and next(m for m in _b["machines"] if m["name"] == "site-slurm2")["pause"] == "pausing"
   and next(m for m in _b["machines"] if m["name"] == "site-slurm2")["state"] == "paused"
   and next(m for m in _b["machines"] if m["name"] == "site-slurm2")["gpu"] is None)
_c = _SW.D.connect(create=True)
with _SW.D.tx(_c):
    _SW.settle_pause(_c, "site-slurm2", _r["request"], "fixture")
_c.close()
_b = SU.build(d, NOW)
ok("a paused machine (taskq pause, complete) is not read, so no news from it is not listed; its row says paused",
   not any(a["id"] == "stale:site-slurm2" for a in _b["attention"])
   and next(m for m in _b["machines"] if m["name"] == "site-slurm2")["pause"] == "paused")
_SW.drop("pause", "site-slurm2")
for target, mode in (("site-res/gpu0", "soft"), ("site-res", "on")):
    _SW.put("drain", target, mode, why_="maintenance")
    draining = HA.summary(NOW, d)
    machine = next(m for m in draining["machines"] if m["name"] == "site-res")
    ok("a drained worker's slots leave the free count, a drained machine has none known, without hiding running work",
       machine["free_slots"] == (2 if target.endswith("gpu0") else None) and len(machine["running"]) == 1 and machine["drains"][0]["value"] == mode
       and f"drain {target} (maintenance)" in V.summary(draining))
    ok("machine state: a drain on one worker leaves it partly open, a whole-machine drain stops it taking work",
       machine["state"] == ("partial" if target.endswith("gpu0") else "drained"), machine["state"])
    _SW.drop("drain", target)
_each = [w["name"] for w in SU.M.workers("site-res")]
for _w in _each:
    _SW.put("drain", f"site-res/{_w}", "on", why_="maintenance")
ok("machine state: every worker of a resident machine drained one by one stops it taking work",
   len(_each) > 1 and next(m for m in HA.summary(NOW, d)["machines"] if m["name"] == "site-res")["state"] == "drained", _each)
for _w in _each:
    _SW.drop("drain", f"site-res/{_w}")
_SW.put("drain", "site-res/gpu0", "on", why_="maintenance")
try:
    partial = dict(relay["site-res"], resources=dict(gpus=[
        dict(index="0", util=100, used=32000, total=32768), dict(index="1", util=0, used=4096, total=32768)]),
        worker_usage=[dict(worker="site-res-gpu1", gpu_util=92, gpu_used=6000, gpu_total=32768, sampled=relay["site-res"]["time"])])
    for card, free in (("0", 2), ("1", 1)):
        partial["tasks"] = {**relay["site-res"]["tasks"], RUN:dict(relay["site-res"]["tasks"][RUN], worker="site-res-gpu"+card)}
        partial["idle"] = {w: [] if w == "gpu" + card else [None] for w in ("gpu0", "gpu1", "cpu")}
        doc = HA.summary(NOW, dict(d, relay={**relay,"site-res":partial}), machine="site-res")
        m = next(m for m in doc["machines"] if m["name"] == "site-res")
        ok("only enabled workers supply capacity and GPU totals, even with work on card " + card,
           (m["open_slots"], m["free_slots"], m["slots"]) == (2, free, 3)
           and m["gpu"] == dict(util=92 if card == "1" else None, used=6000, total=32768)
           and [g["enabled"] for g in m["resources"]["gpus"]] == [False, True]
           and [g["state"] for g in m["resources"]["gpus"]] == ["drained", "ok"])
finally:
    _SW.drop("drain", "site-res/gpu0")


def _row(site, **kw):
    doc = HA.summary(NOW, dict(d, relay={**relay, "site-res": dict(relay["site-res"], **site)}), **kw)
    return next(m for m in doc["machines"] if m["name"] == "site-res"), doc


_m0, _ = _row(dict(idle=dict(gpu0=[], gpu1=[], cpu=[None])))
ok("machine row: the free slots the last pass found (refill.idle), not a count of its own",
   (_m0["open_slots"], _m0["free_slots"]) == (3, 1), _m0)
_m2, _ = _row(dict(idle=None))
ok("machine row: free slots the pass could not read give no free count (capacity unknown), not zero",
   _m2["free_slots"] is None and _m2["open_slots"] == 3 and _m2["refusing"] is None, _m2)
_m3, _doc3 = _row(dict(refusing=dict(code="claims_refused")))
ok("machine row: a queue refusing claims shows the refusal instead of a free count, in the status text too",
   _m3["free_slots"] is None and _m3["refusing"] == dict(code="claims_refused")
   and "claims refused: its queue refuses claims" in V.summary(_doc3), _m3)
_slurm2 = next(m for m in _doc3["machines"] if m["name"] == "site-slurm2")
_held = _row(dict(held={WAIT: dict(why="spec", since=1)}))[0]
_lost = next(m for m in HA.summary(NOW, dict(d, queue=None))["machines"] if m["name"] == "site-res")
ok("machine columns: the hub gives the running and ready counts, the capacity and whether to check the machine; unknown is null",
   (_m0["running_count"], _m0["ready_count"], _m0["capacity"], _m0["needs_check"]) == (1, 1, dict(open=3, slots=3, free=1), False)
   and (_m3["capacity"], _held["needs_check"]) == (None, True)
   and (_slurm2["running_count"], _slurm2["ready_count"], _slurm2["capacity"], _slurm2["needs_check"]) == (None, None, None, True)
   and (_lost["running_count"], _lost["ready_count"], _lost["capacity"]) == (None, None, None), (_m0, _slurm2, _lost))
_sl = next(m for m in _doc3["machines"] if m["name"] == "site-slurm")
ok("machine columns: a read Slurm machine's capacity is its running and queued worker jobs",
   _sl["capacity"] == dict(running=1, queued=1), _sl)
ok("machine state: the refusal, a stale report, a pause, an unknown queue and an open machine each give their one word",
   (_m3["state"], _m0["state"], next(m for m in _doc3["machines"] if m["name"] == "site-slurm2")["state"],
    _row(dict(held={WAIT: dict(why="spec", since=1)}))[0]["state"],
    next(m for m in HA.summary(NOW, dict(d, queue=None))["machines"] if m["name"] == "site-res")["state"])
   == ("refusing", "ok", "stale", "unobserved", "unknown"), _m0)
S = HA.summary(NOW, d)
_ids = V.attention_lines(S, ids=True)
ok("attention_lines: the same items for taskq status and taskq problems; with ids",
   V.attention_lines(S)[:3] == ["", "Needs you", "  ! something broke"] and _ids[3] == f"      site:x (since {V.when(1, S['now'])})"
   and len(_ids) == 2 + 2 * len(AT) and V.attention_lines(dict(S, attention=[])) == [])
_same = [dict(probs[0], id=f"tqroom:k{i}", plain=f"k{i}: no room", cause="tqroom:a") for i in range(5)]
_og = SU.build(dict(d, problems=_same), NOW)
_gl = V.attention_lines(HA.summary(NOW, dict(d, problems=_same)), ids=True)
ok("problems with one cause: one item under Needs you, with how many more and their ids",
   [a["text"] for a in _og["attention"] if a["id"].startswith("tqroom")] == ["k0: no room (+4 more with the same cause)"]
   and any("tqroom:k0 and 4 more (tqroom:k1, tqroom:k2, tqroom:k3, ...)" in x for x in _gl))
Mx = {m["name"]: m for m in o["machines"]}
ok("resident machine: free slots = worker slots - running", Mx["site-res"]["slots"] == 3 and Mx["site-res"]["count"][TS.RUNNING] == 1)
ok("Slurm machine: jobs running / queued from squeue, no slots", Mx["site-slurm"]["jobs"] == (1, 1) and Mx["site-slurm"]["slots"] is None)
ok("due in the next 24 hours: only running tasks with a future estimate", [t["key"] for t in o["soon"]] == [RUN])
ok("last 24 hours: done changes and failed tasks (hub queue or released by an executor, once per task)",
   (o["done"], o["failed"]) == (1, 1))
steps = o["steps"]["toy"]
ok("progress per step (recipe when there is no step): totals add up", sum(steps.values()) == sum(t["step"] == "toy" for t in o["tasks"].values()) and steps[TS.DONE] == 1)
txt = V.summary(S)
ok("summary text: head counts what needs you, machines, due list, progress, pointers",
   txt.splitlines()[0].endswith("4 things need you") and txt.splitlines()[1] == "as of the pass at 2026-10-16 11:35"
   and "Machines" in txt and "Due in the next 24 hours (1)" in txt and "Progress (done / all)" in txt
   and "Notes" not in txt and "taskq status --all" in txt, txt)
ok("machine heads: free slots on a resident executor, jobs on Slurm, tasks its queue refused listed, a running task with its share and finish",
   "free 2/3" in txt and "jobs 1 running, 1 queued" in txt
   and f"held: {HELD} (its bundle b2 cannot read the spec (the spec is missing fields res); waits for its next bundle, since" in txt
   and any(RUN in x and "running  50%  done ~" in x for x in txt.splitlines()))
_mh = dict(next(m for m in S["machines"] if m["name"] == "site-res"), free_slots=99, open_slots=99, slots=99, refusing=None, jobs=None,
           state="drained", running_count=None, capacity=dict(open=2, slots=3, free=1),
           worker_stats=[dict(job="site-res-gpu0", claiming=False, claiming_why="all 1 slot held"), dict(job="site-res-gpu1", claiming=True)])
_mt = V.machine_head(S, _mh)
ok("machine head: the hub's state, running count, capacity and claiming, nothing decided from the raw counts",
   "not taking work" in _mt and "running unknown" in _mt and "open 2/3, free 1" in _mt and "99" not in _mt
   and "not claiming: site-res-gpu0 (all 1 slot held)" in _mt and "site-res-gpu1" not in _mt
   and "jobs 4 running, 5 queued" in V.machine_head(S, dict(_mh, state="ok", capacity=dict(running=4, queued=5)))
   and "free 1/3" in V.machine_head(S, dict(_mh, capacity=dict(open=3, slots=3, free=1)))
   and "capacity" not in V.machine_head(S, dict(_mh, capacity=None)), _mt)
from collections import Counter as _Counter  # noqa: E402
_fig = dict(paused=False, stale=False, queue_ok=True, jobs=None, open_slots=3, slots=3, free_slots=1, refusing=None,
            running=[{}], held={}, resources=None)
ok("running count: a lower bound while some tasks are unobserved or stopping, exact otherwise, unknown with it",
   [SU.machine_figures(**_fig, count=_Counter(c))["running_partial"] for c in ({}, {TS.UNOBSERVED: 1}, {TS.STOPPING: 1})] == [False, True, True]
   and SU.machine_figures(**dict(_fig, queue_ok=False), count=_Counter())["running_partial"] is None)
ok("machine head: a lower-bound running count is shown as one",
   "running ≥2" in V.machine_head(S, dict(_mh, running_count=2, running_partial=True))
   and "running 2" in V.machine_head(S, dict(_mh, running_count=2, running_partial=False)))
with patch.object(SU.switches, "rows", side_effect=OSError("fixture")):
    _nosw = HA.summary(NOW, d)
_nosw_txt = V.summary(_nosw)
ok("switches unreadable: every machine's state is unknown, not paused, and the status text says so",
   {m["state"] for m in _nosw["machines"]} == {"unknown"} and "paused" not in _nosw_txt
   and all("state unknown" in V.machine_head(_nosw, m) for m in _nosw["machines"]), _nosw_txt)
ok("progress lines: done / all and the words of the rest", any(x.startswith("  toy ") and " 1 / " in x and all(w in x for w in ("1 running", "1 overdue", "1 failed", "1 done, coming back"))
                                                             for x in txt.splitlines()), txt)
_one = [dict(step=n, total=1, count=c) for n, c in (("a1", {"done": 1}), ("a2", {"done": 1}), ("a3", {"done": 1}),
                                                     ("a4", {"failed": 1}), ("a5", {"running": 1}), ("ws/", {"done": 1}))]
_pl = V.summary(dict(S, steps=S["steps"] + _one)).splitlines()
_pl = _pl[_pl.index("Progress (done / all)") + 1:]
ok("progress: steps of one task that is done share an \"other steps\" row at the end; one failed or running, "
   "or a workspace dir, keeps its own", _pl[0].startswith("  toy ") and not any(x.startswith(("  a1 ", "  a2 ", "  a3 ")) for x in _pl)
   and any(x.startswith("  a4 ") and "1 failed" in x for x in _pl) and any(x.startswith("  a5 ") for x in _pl)
   and any(x.startswith("  ws/ ") for x in _pl)
   and [x for x in _pl if "other steps" in x][0].split() == ["other", "steps", "(3)", "3", "/", "3"]
   and _pl.index([x for x in _pl if "other steps" in x][0]) == len([x for x in _pl if x.startswith("  ")]) - 1, _pl)
ok("progress: a single step of one task keeps its own row", V.lone_steps([("b", {"done": 1}, 1)]) == [("b", {"done": 1}, 1)])
TD = HA.tasks(NOW, d)
lst = V.listing(TD, TD["tasks"], "every task")
ok("listing: grouped by state in screen order, overdue first, with each task's machine",
   lst.index("overdue (1)") < lst.index("running (1)") < lst.index("done (1)") and any(x.startswith("    res    " + RUN) for x in lst.splitlines()), lst)
ok("listing of nothing says so", V.listing(TD, [], "x").endswith("no such task"))
unknown = dict(TD, queue_ok=False)
view, rc = V.status(lambda _: unknown, words=("not-in-the-observed-table",))
ok("unreadable queue listing stays incomplete even when there is no matching record",
   rc == 1 and "may be incomplete" in view and "no such task" not in view)
o2 = dict(d, problems=[], relay={n: dict(r, time=NOW.timestamp()) for n, r in relay.items()},
          queue=dict(queue, tasks=[t for t in queue["tasks"] if t["key"] != LATE]))
H = 3600
DAY = 86400
t0 = NOW.timestamp()


TARGETS = ["site-res", "site-slurm"]


def task(step, word, eta=None, frac=None):
    row = dict(step=step, word=word, eta=eta, frac=frac)
    return dict(row, placement=dict(op="wait", kind="full", targets=TARGETS, time=t0)) if word == TS.PENDING else row


def run(key, start, end, done=True, cut=False):
    return dict(key=key, start=t0 + start, end=None if end is None else t0 + end, done=done and end is not None, cut=cut)


_tk = dict(a1=task("a", TS.DONE), a2=task("a", TS.DONE), a3=task("a", TS.DONE), b1=task("b", TS.DONE),
           r=dict(task("a", TS.RUNNING, eta=t0 + 5 * H, frac=0.5), where="site-res"), o=dict(task("a", TS.OVERDUE, frac=0.75), where="site-res"),
           p=task("a", TS.PENDING), s=dict(task("b", TS.SENDING), where="site-res"), y=dict(task("a", TS.READY), where="site-res"), q=task("a", TS.STOPPING),
           n=task("c", TS.PENDING), f=task("a", TS.FAILED), m=task("b", TS.MISSING), x=task("a", TS.STOPPED), k=task("b", TS.BACK))
_rn = [run("a1", -10 * DAY, -10 * DAY + 10 * H), run("a2", -9 * DAY, -9 * DAY + 20 * H), run("a3", -3 * DAY, -3 * DAY + 12 * H),
       run("b1", -2 * DAY, -2 * DAY + 4 * H), run("f", -2 * DAY, -2 * DAY + 50 * H, done=False), run("a1", -40 * DAY, -DAY, cut=True),
       run("r", -6 * H, None), run("gone", -DAY, None), run("o", -8 * DAY, None, cut=True)]
_queue = [dict(key=k, spec=dict(device="gpu")) for k in _tk]
ONE_JOB = {**OPEN, "site-slurm": {w["name"]: [0] for w in SU.M.workers("site-slurm")}}
F = SU.finish(_tk, _rn, NOW, _queue, [], capacity=ONE_JOB)
from random import Random  # noqa: E402
rng = Random(101)
calendar, intervals = SU.TransferCalendar(), []
for _ in range(400):
    start, seconds = rng.randrange(2000), rng.randrange(16)
    planned = calendar.gap(start, seconds)
    if seconds:
        for a, b in sorted(intervals):
            if start + seconds <= a:
                break
            start = max(start, b)
        intervals.append((start, start + seconds))
    assert planned == (start, start + seconds) and calendar.reserve(planned) == start + seconds
ok("transfer calendar: random gaps, touching windows and zero-duration transfers match a full scan", bool(intervals))
# Independent slots can overlap, but transfers share the machine link.
sim = {"a": task("a", TS.PENDING), "b": task("a", TS.PENDING)}
rows = [dict(key=k, spec=dict(device="gpu")) for k in sim]
delay, known, work = SU.forecast(sim, rows, {}, [("a","site-res",TS.BACK,60,None)], {"a":100,"b":100}, capacity=OPEN)
ok("forecast: concurrent slots, serialized returns", (delay, known, work) == (220, 2, 200), (delay, known, work))
child = {"end": dict(task("b", TS.PENDING), placement=dict(op="wait", kind="env", targets=[]))}
active = {"end": dict(child["end"], word=TS.RUNNING, where="site-res")}
removed = [dict(key="end", spec=dict(device="gpu", env="removed"))]
ok("forecast: a running job still occupies its slot after its environment was removed",
   SU.forecast(active, removed, {}, [], {"end":40}, capacity=OPEN) == (40, 1, 40)
   and SU.forecast(child, removed, {}, [], {"end":40}, capacity=OPEN) == (0, 0, 0))
ok("forecast work uses the duration of the selected machine",
   SU.forecast(sim, rows, {("a", "site-res"): 50}, [], {"a":100, "b":100}, capacity=OPEN) == (50, 2, 100))
reused = {"a": dict(sim["a"], added=20)}
result = SU.finish(reused, [dict(run("a", -DAY, -H), added=10)], NOW, rows[:1], [], capacity=OPEN)
ok("completion from another submission cannot supply a duration for this key", result["eta"] is None and result["unknown"] == 1)
result = SU.finish({"a": dict(reused["a"], word=TS.RUNNING)}, [dict(run("a", -H, None), added=10)], NOW, rows[:1], [], capacity=OPEN)
ok("unfinished runs from another submission do not add to today's pace", result["pace"] == 0)
# The UI can regroup workspaces after a mass cancellation. Stable stage and device keys survive this.
def queued_step(key, leaf, device="gpu", **extra):
    params = dict(ws=f"/test/{key}/{leaf}", step="1", n=1)
    return dict(key=key, spec=dict(params=params, device=device, **extra))


mixed = {k: task("jobs/", TS.DONE if k in ("long", "short", "cpu") else TS.PENDING)
         for k in ("long","short","cpu","pending")}
samples = [run("long", -DAY, -DAY + 8*H), run("short", -DAY, -DAY + 120), run("cpu", -DAY, -DAY + 30)]
grouped = [queued_step("long","fit-1"),queued_step("short","check-1"),queued_step("cpu","fit-1","cpu"),
           queued_step("pending","fit-2")]
for group in ("jobs/", "suite/other/"):
    mixed["pending"]["step"] = group
    estimate = SU.finish(mixed, samples, NOW, grouped, [], capacity=OPEN)
    ok("forecast: the same step keeps its own duration when the display group changes " + group,
       estimate["work"] == 8*H and estimate["tasks"] == 1,estimate)
restored = dict(mixed, pending=task("jobs/", TS.STOPPED))
ok("forecast: a stopped submission is excluded until restored",
   SU.finish(restored, samples, NOW, grouped, [], capacity=OPEN)["stuck"] == 1)
ok("finish state: the hub says whether the rest is estimated, blocked or done (estimated in part: the full finish check below)",
   [(f["state"], f["partial"]) for f in (SU.finish(mixed, samples, NOW, grouped, [], capacity=OPEN), SU.finish(restored, samples, NOW, grouped, [], capacity=OPEN),
                                         SU.finish({}, [], NOW, [], [], capacity=OPEN), SU.finish({}, [], NOW, [], [], capacity=OPEN, queue_ok=False))]
   == [("unknown", False), ("stuck", False), ("done", False), ("unknown", False)])
ok("finish state: an unreadable hub queue is unknown, not done", HA.summary(NOW, dict(d, queue=None))["finish"]["state"] == "unknown")
historical = dict(samples[0], family=SU.workload.family(grouped[0]["spec"],"old"))
estimate = SU.finish({"pending":mixed["pending"]}, [historical], NOW, grouped[-1:], [], capacity=OPEN)
ok("forecast: a retired workspace can still supply a measured duration", estimate["work"] == 8*H)
interrupted = [run("long",-DAY,-DAY+3*H,done=False),run("long",-6*H,-H)]
ok("forecast: add resumed running intervals without the stopped time",
   SU.finish(mixed,interrupted,NOW,grouped,[], capacity=OPEN)["work"] == 8*H)
ok("forecast: a failed attempt does not become part of the successful duration",
   SU.finish(mixed,[dict(interrupted[0],failed=True),interrupted[1]],NOW,grouped,[], capacity=OPEN)["work"] == 5*H)
ok("forecast: time outside the worker window does not consume work",
   SU.slot_end(("10:00","14:00"), t0, 0, 3*H) == 23*H)
temporary = SU.switches.Hours(("10:00", "14:00"), dict(value="always", until=t0+3*H))
ok("forecast: work can cross the temporary opening and resume in regular hours",
   SU.slot_end(temporary, t0, 0, 3*H) == 3*H and SU.slot_end(temporary, t0, 0, 4*H) == 23*H)
live = {"pending": dict(task("jobs/", TS.RUNNING, frac=.25), where="site-res", since=t0-H, last=t0-5*H)}
pending = [queued_step("pending","fit-2")]
live["pending"].update(eta=t0+300)
ok("measured rate takes precedence over historical estimates",
   SU.finish(live, [historical], NOW, pending, [], capacity=OPEN)["work"] == 300)
live["pending"].update(eta=None, frac=1)
ok("a completed phase does not restart an estimated duration",
   SU.finish(live, [historical], NOW, pending, [], capacity=OPEN)["unknown"] == 1)
slurm_rows = [dict(key=k,spec=dict(device="gpu")) for k in sim]
ok("forecast: parallel worker jobs expand the pool, queued jobs do not",
   SU.forecast(sim, slurm_rows, {}, [], {"a":100,"b":100},capacity={"site-slurm":{w["name"]: [0, 0, 500] for w in SU.M.workers("site-slurm")}}) == (100,2,200))
import refill as RF  # noqa: E402
import ws as WSK  # noqa: E402
skip_row = dict(key="skip", spec=dict(device="gpu", env="base"), skipped_by=list(RF.static_options(dict(device="gpu", env="base"))[0]))
allowed, skipped = RF.targets(skip_row, *RF.static_options(skip_row["spec"]))
fine = dict(op="wait", kind="full", targets=["site-res"], time=0)
d_case = {"skip": dict(task("s", TS.PENDING), placement=dict(skipped, targets=allowed, time=0)), "fine": dict(task("s", TS.PENDING), placement=fine)}
ok("forecast D: a task every target skipped needs someone and is not counted as finishable; one with targets is",
   skipped["kind"] == "skipped" and not allowed
   and SU.forecast(d_case, [skip_row, dict(skip_row, key="fine")], {}, [], {"skip": 600, "fine": 600}, capacity=OPEN) == (600, 1, 600))
parent, child = WSK.step_key("/w/parent", 1), WSK.step_key("/w/child", 1)
after = dict(op="wait", kind="workspace", targets=["site-res"], time=0,
             why=dict(code="dependencies", items=[dict(code="waiting", path="/w/parent", done=0, total=1)]))
e_case = {parent: dict(task("p", TS.RUNNING), where="site-res"), child: dict(task("c", TS.DEPENDENCIES), placement=after)}
e_rows = [dict(key=k, spec=dict(device="gpu", env="base")) for k in (parent, child)]
e_got = SU.forecast(e_case, e_rows, {}, [], {parent: 600, child: 600}, capacity=OPEN)
ok("forecast E: a step waiting for another starts after its upstream finishes, two free slots notwithstanding",
   e_got == (1200, 2, 1200), e_got)
unqueued = dict(after, why=dict(code="dependencies", items=[dict(code="unqueued", path="/w/gone", done=0, total=1)]))
failed_up = dict(after, why=dict(code="dependencies", items=[dict(code="failed_step", path="/w/parent", step=1, key=parent, done=0, total=1)]))
ok("forecast E: an upstream with no queued step or a failed one gives no finish; the rest is still covered",
   all(SU.forecast({**e_case, child: dict(e_case[child], placement=p)}, e_rows, {}, [], {parent: 600, child: 600}, capacity=OPEN) == (600, 1, 600)
       for p in (unqueued, failed_up)))
publishing = dict(after, why=dict(code="dependencies", items=[dict(code="publishing", path="/w/parent", done=1, total=1)]))
p_case = {parent: dict(task("p", TS.BACK), where="site-res", added=1.0), child: dict(task("c", TS.DEPENDENCIES), placement=publishing)}
p_got = SU.forecast(p_case, e_rows, {}, [(parent, "site-res", TS.BACK, 1800, 1.0)], {child: 600}, capacity=OPEN)
ok("forecast E: a step waiting for its upstream's results starts once they are back (30 min), not before",
   p_got == (2400, 2, 600), p_got)
done_case = {parent: dict(task("p", TS.DONE)), child: e_case[child]}
ok("forecast E: once every upstream step is done a step still marked waiting is free to start",
   SU.forecast(done_case, e_rows, {}, [], {child: 600}, capacity=OPEN) == (600, 1, 600))
old_plan = {**e_case, child: dict(e_case[child], placement=dict(after, time=-TS.P.PLAN_FRESH))}
ok("forecast: a decision older than PLAN_FRESH gives no targets or dependencies (only the running upstream is covered)",
   SU.forecast(old_plan, e_rows, {}, [], {parent: 600, child: 600}, capacity=OPEN) == (600, 1, 600)
   and SU.forecast({child: dict(e_case[child], placement=dict(after, time=None))}, e_rows[1:], {}, [], {child: 600}, capacity=OPEN) == (0, 0, 0))
k_row = dict(key="slurm", spec=dict(device="gpu", env="base"))
k_case = {"slurm": dict(task("k", TS.PENDING), placement=dict(op="wait", kind="full", targets=["site-slurm"], time=0))}
templates = [w["name"] for w in SU.M.workers("site-slurm")]
ok("forecast K: a Slurm executor with no report, or known zero workers, gives no finish; a predicted worker start does",
   SU.forecast(k_case, [k_row], {}, [], {"slurm": 600}, capacity=OPEN) == (0, 0, 0)
   and SU.forecast(k_case, [k_row], {}, [], {"slurm": 600}, capacity={"site-slurm": {w: [] for w in templates}}) == (0, 0, 0)
   and SU.forecast(k_case, [k_row], {}, [], {"slurm": 600}, capacity={"site-slurm": {w: [3000] for w in templates}}) == (3600, 1, 600))
_m = [dict(name="site-res", stale=False, paused=None, scheduler="resident", running=[], squeue=None),
      dict(name="site-slurm", stale=True, paused=None, scheduler="slurm", running=[], squeue=None)]
_w = [w["name"] for w in SU.M.workers("site-res")]


def _sw(name, target, until=None, by="x", value="on"):
    return dict(name=name, target=target, value=value, t=t0 - 10, until=until, why="", by=by)


_jobs = {"site-res": dict(time=t0, worker_jobs=[])}
_ctl = [_sw("drain", "site-res/" + _w[0], t0 + 100), _sw("drain", "site-res/" + _w[1]),
        _sw("drain", "site-res/" + _w[2], t0 + 100, TS.P.WINDOW_BY)]
_cap = SU.credible_capacity(_m, _jobs, _ctl, t0)
ok("credible capacity: a drain with an end opens its worker then, one without removes it, a window's own drain is left to the "
   "schedule, a stale executor proves nothing", _cap == {"site-res": {_w[0]: [100], **{w: [0] for w in _w[2:]}}}
   and SU.credible_capacity(_m, _jobs, None, t0) == {}, _cap)
ok("credible capacity: a resident executor whose worker jobs were not read proves nothing",
   SU.credible_capacity(_m[:1], {"site-res": dict(time=t0, worker_jobs=None)}, [], t0) == {})
_gone = {"site-res": dict(time=t0, worker_jobs=[dict(id="9", name=f"site-res-{_w[1]}", state="failed", rc=1)])}
with patch.object(SU.events, "retries", lambda *a: [0] * len(SU.P.WORKER_WAITS)):
    _fcap = SU.credible_capacity(_m[:1], _gone, [], t0)
ok("credible capacity: a resident worker out of restarts has no slot, the others one each (the same jobs as plan and idle)",
   _fcap == {"site-res": {w: ([] if w == _w[1] else [0]) for w in _w}}, _fcap)
for _st in ("on", "stopped", "kept"):
    _pcap = SU.credible_capacity(_m[:1], _jobs, [_sw("pause", "site-res", t0 + 300, value=_st), _ctl[0]], t0)
    ok(f"credible capacity: a pause ({_st}) never opens by the clock, even with an end", _pcap == {"site-res": {}}, _pcap)
_tcap = SU.credible_capacity(_m[:1], _jobs, [_sw("drain", "site-res", t0 + 300, value="soft"), _ctl[0]], t0)
ok("credible capacity: a timed machine drain over a shorter worker drain opens every worker at the later end",
   _tcap == {"site-res": {w: [300] for w in _w}}, _tcap)
_slurm = [dict(name="site-slurm", stale=False, paused=None, scheduler="slurm", running=[],
               squeue=[["11", "x", "RUNNING", "1:00", "q", "n1"], ["12", "x", "PENDING", "0:00", "q", "Priority"]])]
_kinds = {w["kind"]: w["name"] for w in SU.M.workers("site-slurm")}
_reports = {"site-slurm": dict(time=t0, worker_usage=[dict(worker="11", gpus=["0"], sampled=t0)])}
with patch("slurm.worker_job", return_value=True), patch("slurm_eta.latest", return_value={"12": t0 + 900}):
    _scap = SU.credible_capacity(_slurm, _reports, [], t0)
ok("credible capacity: a Slurm executor's observed GPU worker and pending worker job go to its gpu template only",
   _scap["site-slurm"][_kinds["gpu"]] == [0, 900] and all(v == [] for k, v in _scap["site-slurm"].items() if k != _kinds["gpu"]), _scap)
_one = [dict(w, kind="gpu") for w in SU.M.workers("site-slurm") if w["kind"] == "gpu"]
_blank = {"site-slurm": dict(time=t0, worker_usage=[dict(worker="11", gpus=[], sampled=t0)])}
with patch.object(SU.M, "workers", return_value=_one), patch("slurm.worker_job", return_value=True), \
        patch("slurm_eta.latest", return_value={"12": t0 + 900}):
    _ocap = SU.credible_capacity(_slurm, _blank, [], t0)
ok("credible capacity: on a Slurm executor with one device kind a reported worker counts for it even without visible GPUs",
   _ocap["site-slurm"][_one[0]["name"]] == [0, 900], _ocap)
busy_runs = [dict(run(str(i),-i*DAY,-i*DAY+18*H),site="site-slurm") for i in range(1,5)]
ok("forecast: a sustained backlog includes measured allocation gaps, unlike an isolated short run",
   SU.allocated_slots(busy_runs, {}, t0, {"site-slurm":1}) == {"site-slurm":.75}
   and not SU.allocated_slots(busy_runs[:1], {}, t0, {"site-slurm":1}))

_work = 5 * H + 12 * H * 0.25 + 12 * H * 2 + 4 * H
_busy = 12 * H + 4 * H + 48 * H + 6 * DAY + 6 * H + 7 * DAY
ok("finish: a step's typical run is the median of its runs that ended done and were not cut; a running task needs the time to "
   "its estimate, one past it or not started its step's typical time (less what it has done); the pace counts running time within "
   "SUMMARY_PACE, a run with no end only while its task still runs; failed, missing and stopped are left out, as is a step with no run",
   F == dict(eta=t0 + 15 * H, work=round(_work), pace=round(_busy / 7), over=7 * DAY, tasks=5,
             unknown=3, stuck=3, state="unknown", partial=True), (F, _work, _busy))
ok("finish: no matching durations -> no estimate; nothing left -> none counted",
   SU.finish({"n": _tk["n"]}, _rn, NOW, [{"key":"n"}], [], capacity=OPEN)["eta"] is None
   and SU.finish(dict(a1=_tk["a1"], f=_tk["f"]), _rn, NOW, [_queue[0], {"key":"f"}], [], capacity=OPEN) == dict(eta=None, work=0, pace=round((64 * H + 6 * DAY) / 7), over=7 * DAY,
                                                                     tasks=0, unknown=0, stuck=1, state="stuck", partial=False))
_S = HA.summary(NOW, dict(d, runs=[run(RUN, -DAY, -DAY + 10 * H), run(FREE, -DAY, None)]))
ok("summary: the finish estimate with its eta in seconds, and a line under the last hours",
   tuple(_S["finish"]) == TS.P.API_FINISH and isinstance(_S["finish"]["eta"], int)
   and "Finish: " in V.summary(_S) and "Finish: nothing left to run" in V.finish_line(dict(_S, finish=dict(_S["finish"], tasks=0, unknown=0, stuck=0, state="done"))), _S["finish"])
ok("finish line: the hub's finish state alone says whether anything is left",
   "nothing left" not in V.finish_line(dict(_S, finish=dict(_S["finish"], tasks=0, unknown=0, stuck=0, state="unknown")))
   and "nothing left" in V.finish_line(dict(_S, finish=dict(_S["finish"], state="done"))))
_f = dict(eta=int(t0 + 13 * DAY), work=0, pace=160 * H, over=7 * DAY, tasks=117, unknown=2, stuck=3)
_line = V.finish_line(dict(now=t0, finish=_f))
ok("finish forecast distinguishes covered, not estimated, blocked, and observed throughput",
   all(x in _line for x in ("117 covered", "2 not estimated", "3 blocked", "covered work estimated", "160 running task-hours/day"))
   and "all done" not in _line, _line)
for changes, words in [(dict(tasks=0, unknown=8, stuck=0, eta=None, pace=0), ("8 not estimated", "no finish time")),
                       (dict(tasks=0, unknown=0, stuck=2, eta=None, pace=0), ("2 blocked", "no finish time")),
                       (dict(eta=int(t0+20*60), pace=0), ("estimated in 20 min", "117 covered"))]:
    line = V.finish_line(dict(now=t0, finish=dict(_f, **changes)))
    ok("forecast text preserves scope and sub-hour precision", all(w in line for w in words) and "nothing left" not in line, line)
ok("nothing wrong -> running normally", V.summary(HA.summary(NOW, o2)).splitlines()[0].endswith("running normally"))
ok("unreadable hub queue is said at the top", V.summary(HA.summary(NOW, dict(d, queue=None))).splitlines()[0].endswith("hub queue unreadable"))


def status(dd, every=False, words=()):
    asked = []

    def get(name):
        asked.append(name)
        return dict(summary=HA.summary, tasks=HA.tasks)[name](NOW, dd)
    text, rc = V.status(get, every, words)
    return text, rc, asked


_st = status(d)
ok("status: the summary alone, exit 0", _st[0] == txt and _st[1:] == (0, ["summary"]))
_st = status(d, words=("res",))
ok("status <word> that is a machine label: matched against keys like any word, no machine form", "tasks matching res" in _st[0]
   and "tasks on" not in _st[0] and _st[2] == ["tasks"], _st[0])
_st = status(d, words=(RUN.split("/")[-1], RUN.split("/")[0]))
ok("status <words>: the tasks whose key or label holds every word", "tasks matching" in _st[0] and RUN in _st[0] and _st[2] == ["tasks"], _st[0])
ok("--all does not swallow search terms", RUN in status(d, True, (RUN.upper(),))[0] and LATE not in status(d, True, (RUN.upper(),))[0])
lost = status(dict(d, queue=None))[0]
ok("unreadable does not imply idle or finished", "running 0" not in lost and "free " not in lost and "nothing left" not in lost)
ok("a real zero progress is displayed", "0%" in V.task_line(S, dict(S["running"][0], frac=0)))
_st = status(d, every=True)
ok("status --all: every task", _st[0] == lst and _st[2] == ["tasks"])
ok("status of an unreadable hub queue: exit 1", status(dict(d, queue=None))[1] == 1 and status(dict(d, queue=None), every=True)[1] == 1)
_lim = TS.P.SUMMARY_DIRS
TS.P.SUMMARY_DIRS = 3
_F = TS.dir_rows(["/r/b1/m1/f0", "/r/b1/m1/f1", "/r/b1/m1/f2", "/r/b1/m2/f0", "/r/b2/x", "/t/demo"])
ok("dir_rows: rows below the common parent, the biggest split while they fit; group: the parent, or the row when deeper",
   [_F[x] for x in ("/r/b1/m1/f0", "/r/b1/m2/f0", "/r/b2/x", "/t/demo")]
   == [("r/b1/", "r/b1/m1/"), ("r/b1/", "r/b1/m2/"), ("r/b2/", "r/b2/"), ("t/", "t/")] and TS.dir_rows([]) == {}, _F)
ok("dir_rows: a single workspace is its own row; a workspace inside another one ends", TS.dir_rows(["/a/b"]) == {"/a/b": ("b/", "b/")}
   and TS.dir_rows(["/r/a", "/r/a/b", "/r/c"])["/r/a/b"] == ("a/b/", "a/b/"))
TS.P.SUMMARY_DIRS = 2


def wsq(path, state, label):
    k = path.lstrip("/") + TS.P.WS_SEP + "1"
    return dict(q(k, state), spec=dict(key=k, recipe=TS.P.WS_RECIPE, params=dict(ws=path, step=1, n=1, label=label)))


_W = [wsq("/ws/b1/m1/f0", "done", "L-alpha"), wsq("/ws/b1/m1/f1", "failed", "L-beta"), wsq("/ws/b1/m2/f0", "free", "L-gamma"),
      wsq("/ws/b2/x", "done", "L-delta")]
_dw = dict(d, queue=dict(queue, tasks=queue["tasks"] + _W))
_sw = HA.summary(NOW, _dw)
_rows = {s["step"]: s["total"] for s in _sw["steps"]}
_tw = {t["key"]: t for t in HA.tasks(NOW, _dw)["tasks"]}
ok("summary: workspace steps grouped into rows of dirs, not one row per label; other steps as before",
   _rows.get("b1/") == 3 and _rows.get("b2/") == 1 and "toy" in _rows and not {"L-alpha", "L-beta"} & set(_rows), _rows)
ok("API task: group of a workspace step, null for other tasks",
   _tw[_W[0]["key"]]["group"] == "b1/m1/" and _tw[_W[3]["key"]]["group"] == "b2/" and _tw[RUN]["group"] is None)
_st = status(_dw, words=("b1",))[0].splitlines()
ok("status <words>: a total line, then a row per group, then the tasks by state",
   _st[2] == "3 tasks: 1 done, 0 running, 1 failed, 1 pending" and _st[3].startswith("  b1/m1/ ") and " 1 / 2 " in _st[3]
   and "1 failed" in _st[3] and _st[4].startswith("  b1/m2/ ") and "1 pending" in _st[4] and "failed (1)" in _st, _st)
_st = status(_dw, words=("L-gamma",))[0]
ok("status <words>: matched against the label too; one group: no group rows", "1 task: 0 done, 0 running, 0 failed, 1 pending\n\n" in _st
   and _W[2]["key"] in _st and _W[0]["key"] not in _st, _st)
TS.P.SUMMARY_DIRS = _lim
_pr = V.problems(S)
ok("problems: as of the pass, what needs you with ids",
   _pr[0] == "as of the pass at 2026-10-16 11:35" and _pr[1:4] == ["", "Needs you", "  ! something broke"] and "      posted:board (since " in "\n".join(_pr), _pr)
ok("problems with nothing to do say so", V.problems(dict(S, attention=[])) == ["as of the pass at 2026-10-16 11:35", "", "Nothing needs you"])

for attention in ([], S["attention"]):
    from unittest.mock import patch
    import hubapi as HA
    import problems as PR
    with patch.object(HA, "summary", return_value=dict(S, queue_ok=False, attention=attention)):
        for flags in ([], ["--all"]):
            rc, text, err = fixture.capture(PR.cmd_problems, flags)
            ok("text problems retain known alerts but do not claim an unreadable queue is healthy",
               rc == 1 and "list may be incomplete" in text and "Nothing needs you" not in text
               and (not attention or "something broke" in text))

# Local Hub and unidentified jobs still appear in the normal running listing.
visible = next(t for m in S["machines"] for t in m["running"])
local_task = dict(visible, key="hub-only-running", where="hub")
unknown_task = dict(visible, key="unidentified-running", where=None)
summary_doc = dict(S, running=[visible, local_task, unknown_task])
section = V.summary(summary_doc).split("Progress (done / all)", 1)[0]
ok("summary lists each globally running task once, including Hub and unknown owners",
   section.count(local_task["key"]) == section.count(unknown_task["key"]) == 1
   and "Running outside the listed executors" in section
   and "Running outside the listed executors" not in V.summary({k: v for k, v in S.items() if k != "running"}))

broken_sites = {
    "site-res": dict(tasks=relay["site-res"]["tasks"]),  # historical record missing its timestamp
    "site-slurm": dict(time=NOW.timestamp(), tasks={}, squeue=[["broken"]]),
}
health = SU.build(dict(d, relay=broken_sites), NOW)
probes = {m["name"]: m for m in health["machines"]}
site_alerts = {a["id"]: a["text"] for a in health["attention"]}
ok("a missing site timestamp and a malformed scheduler row are separate unknowns, never an all-clear or zero jobs",
   probes["site-res"]["read"] is None and probes["site-res"]["stale"] and probes["site-slurm"]["jobs"] is None
   and health["tasks"][RUN]["word"] == TS.UNOBSERVED
   and "time is missing" in site_alerts["siteview:site-res"]
   and "job counts are unavailable" in site_alerts["siteview:site-slurm"])
with patch.object(SU.HS, "_db", return_value=nullcontext(type("DisplayDB", (), {"execute": lambda self, query: [
        ("site-res", '{"time":123,"tasks":{}}'), ("site-slurm", "{not a snapshot") ]})())):
    decoded, rejected = SU.HS.view_sites()
ok("a corrupt stored row is identified without discarding valid rows from other sites",
   "site-res" in decoded and "site-slurm" not in decoded and "cannot be decoded" in rejected["site-slurm"])

isolated = SU.build(dict(d, relay=dict(broken_sites, **{"site-res": relay["site-res"]})), NOW)
ok("an unreadable scheduler row does not hide valid task activity from a healthy site",
   any(t["key"] == RUN for m in isolated["machines"] if m["name"] == "site-res" for t in m["running"]))

for amount in (1, 4, 5, 20):
    population = [dict(probs[0], id=f"same:{i:02}", cause="fixture-same", level="urgent" if i == amount-1 else "normal",
                       plain=f"failure notice {i}") for i in range(amount)]
    built = HA.summary(NOW, dict(d, problems=population + [probs[1]]))
    reversed_built = HA.summary(NOW, dict(d, problems=list(reversed(population)) + [probs[1]]))
    rep = next(x for x in built["attention"] if x["id"].startswith("same:"))
    rev = next(x for x in reversed_built["attention"] if x["id"].startswith("same:"))
    all_lines = V.problems(built, details={x["id"]: x for x in population})
    ok(f"{amount} grouped items retain representative ordering and full IDs without duplicates",
       rep == rev and rep["id"] == f"same:{amount-1:02}" and len(rep["more"]) == amount - 1
       and all(sum(x["id"] in line for line in all_lines) == 1 for x in population)
       and (amount <= 4 or "lists the remaining IDs" in "\n".join(V.problems(built))))

nonfinal = {w: 1 for w in V.P.TASK_WORDS if w != "done"}
all_words = V.progress(S, [("fixture all statuses", dict(done=1, **nonfinal), len(nonfinal) + 1)])[0]
ok("progress emits every nonzero unfinished category exactly once",
   all(f"1 {V.word(S,w)}" in all_words for w in nonfinal) and "1 /  " not in all_words)
big = [(f"step-{i}", {"done": 1}, 1) for i in range(5000)]
tail = [("dir/", {"done": 1}, 1), ("error", {"failed": 1}, 1)]
ok("single task steps aggregate in one pass while preserving ordered non-eligible rows",
   V.lone_steps(big[:2500] + tail[:1] + big[2500:] + tail[1:]) == tail + [("other steps (5000)", {"done": 5000}, 5000)])

for machine_label in ("short", "seven77", "long-label-10", "中文机器测试名字"):
    doc = dict(S, labels={"fixture-machine": machine_label})
    task = dict(visible, key="fixture-task", where="fixture-machine")
    listing = V.task_line(doc, task, where=True)
    machine = dict(S["machines"][0], label=machine_label)
    ok("always leave whitespace after machine label " + machine_label,
       machine_label in listing and listing.split(machine_label, 1)[1].startswith(" ")
       and V.machine_head(doc, machine).split(machine_label, 1)[1].startswith(" "))

# events.outcomes: changes into done / failed within the window, first records are not changes
db = D.connect(create=True)
for age in (SU.P.SITE_FRESH - 1, SU.P.SITE_FRESH, SU.P.SITE_FRESH + 1, 0):
    sample = dict(d, relay={**relay, "site-res": dict(relay["site-res"], time=NOW.timestamp() - age)})
    result = SU.build(sample, NOW)
    task = result["tasks"][RUN]
    stale = age >= SU.P.SITE_FRESH
    machine = next(m for m in result["machines"] if m["name"] == "site-res")
    ok(f"summary distinguishes ownership and unknown liveness at every freshness boundary ({age})",
       task["where"] == "site-res" and machine["stale"] == stale
       and (task["word"] == TS.UNOBSERVED) == stale
       and (not stale or (task["frac"] is None and task["eta"] is None
                          and all(t["key"] != RUN for t in result["soon"] + machine["running"]))))


t0 = time.time()
fixture.submitted(db, *((k, 1.0) for k in "abcd"))


def seen(key, state, word, **kw):
    return dict(key=key, added=1.0, state=state, data=dict(word=word), **kw)


events.snapshot(db, [seen("a", "claimed", "running"), seen("b", "done", "done"), seen("c", "free", "pending")], t=t0 - 3 * 86400)
events.snapshot(db, [seen("a", "done", "done"), seen("b", "done", "done", progress=1.0), seen("c", "failed", "failed"),
                     seen("d", "done", "done")], t=t0 - 60)
done, failed = events.outcomes(db, t0 - 86400)
got = [(c["key"], c["state"]) for c in done] + [(c["key"], "failed") for c in failed]
ok("transitions: a claimed->done, c free->failed; b stays done, d's first record is not a change", got == [("a", "done"), ("c", "failed")])

now = NOW.timestamp()
gpu1 = SU.M.workers("site-res")[0]
alone = {"a": dict(key="a", word=TS.RUNNING, worker=gpu1["id"], where="site-res", step="s"),
         "b": dict(key="b", word=TS.PENDING, where=None, step="s", placement=dict(time=now, targets=["site-res"], kind="full"))}


rows = [dict(key=k, state="claimed", assigned="site-slurm2", nice=5, order=1, since=1000.0, spec=dict(env="base", device="gpu"))
        for k in "ab"]
ok("case 6: with no worker able to take work, only the running task is estimated (no slot is borrowed from it)",
   SU.forecast(alone, rows, {}, [], {"a": 600, "b": 600}, capacity={"site-res": {}}, now=now)[:2] == (600, 1))
open_one = {"site-res": {gpu1["name"]: [0]}}
ok("a running task's slot that capacity shows open serves the next task after it",
   SU.forecast(alone, rows, {}, [], {"a": 600, "b": 600}, capacity=open_one, now=now)[:2] == (1200, 2))
ok("a running task on a paused (or pausing, or unknown) executor gets no finish there",
   SU.forecast(alone, rows, {}, [], {"a": 600, "b": 600}, capacity={"site-res": {}}, now=now, paused={"site-res"})[:2] == (0, 0))
partial = {"site-res": {w["name"]: [0] for w in SU.M.workers("site-res") if w["name"] != gpu1["name"]}}
ok("partial drain: with gpu1 drained the running task is estimated alone and the waiting one goes to the open GPU worker",
   SU.forecast(alone, rows, {}, [], {"a": 600, "b": 600}, capacity=partial, now=now)[:2] == (600, 2))
timed = {"site-res": {gpu1["name"]: [900]}}
ok("timed opening: a worker drained until a known time takes the waiting task then, after the running one ends on it",
   SU.forecast(alone, rows, {}, [], {"a": 600, "b": 600}, capacity=timed, now=now)[:2] == (1500, 2)
   and SU.forecast(alone, rows, {}, [], {"a": 1200, "b": 600}, capacity=timed, now=now)[:2] == (1800, 2))

def forecast_fit():
    from unittest.mock import patch
    site = "site-slurm2"
    spec = dict(device="gpu", res=dict(mem="32G"), env="base")
    queue = [dict(key="a", spec=spec)]
    templates = [dict(name=name, id=name, mem=mem, slots=1, kind="gpu") for name, mem in (("small","8G"), ("large","64G"))]
    with patch.object(SU.M, "workers", lambda n, kind=None: templates), patch.object(SU.M, "executors", return_value=[site]):
        for word in (TS.PENDING, TS.READY):
            rows = {"a":dict(word=word, where=None if word == TS.PENDING else site, placement=dict(time=NOW.timestamp(), targets=[site]), step="train")}
            def result(**capacity):
                return SU.forecast(rows, queue, {}, [], {"a":600}, now=NOW.timestamp(), capacity={site:capacity})
            assert result(small=[0], large=[3600]) == result(large=[3600]) == (4200, 1, 600)
            assert result(small=[0]) == (0, 0, 0)
            assert result(large=[0]) == (600, 1, 600)
    ok("only eligible free workers advance pending and ready forecasts", True)


forecast_fit()
fixture.finish()

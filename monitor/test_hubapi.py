#!/usr/bin/env python3
"""Tests for hubapi.py (taskq hub get) with the fixture config; no machine contacted.
  1. the document table: every document has a maker, index lists them;
  2. summary and tasks from a fake hub queue, relay record and problems: the fields of proto's tables, times in seconds, words by name;
  3. the command on a temp hub database: one line of JSON, task = taskq show; refusals print an error
     object and exit 2 / 4;
  4. transfers from a jobs dir: running jobs, progress, retained history and logs.
    python3 monitor/test_hubapi.py
"""
import io
import json
import os
import shlex
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
Q = os.path.join(os.path.dirname(HERE), "queue")
sys.path.insert(0, os.path.join(Q, "testdata"))
import fixture  # noqa: E402

D = fixture.use_hub()
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sync"))
sys.path.insert(0, Q)
sys.path.insert(0, HERE)
import events  # noqa: E402
import hubapi as HA  # noqa: E402
import proto as P  # noqa: E402
import show as W  # noqa: E402
import taskq  # noqa: E402
import backup  # noqa: E402
import summary as SU  # noqa: E402
import tunnel  # noqa: E402
from relay_flow import FETCH  # noqa: E402

NOW = datetime(2026, 10, 16, 12, 0)


ok = fixture.ok


def ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def train(epochs, total=1000, last=NOW, per_10=600):
    tl = [[ts(last - timedelta(seconds=per_10 * i)), epochs - 10 * i] for i in range(10, -1, -1)]
    return dict(state="claimed", claim_token="claim", worker="w", runs=[dict(start=tl[0][0], end=ts(last), epochs_done=epochs, total=total, tl=tl)],
                final=False, resumable=True, ran=True, debug={}, since=(last - timedelta(hours=3)).timestamp())


def hub(*a):
    return fixture.capture(HA.main, list(a), encoding="ascii")  # the document goes out as UTF-8 whatever the locale


# ---- 1 ----
ok("every document in proto.API_DOCS has a maker and the other way round", set(HA.DOCS) == set(P.API_DOCS))
ix = HA.get("index")
ok("index: the fields of API_INDEX, one API_DOC per document with the parameters it needs",
   tuple(ix) == P.API_INDEX and [tuple(d) for d in ix["documents"]] == [P.API_DOC] * len(P.API_DOCS)
   and {d["name"]: d["needs"] for d in ix["documents"]}["task"] == ["key"], ix)
ok("every error kind taskq hub get can print has an exit code and an HTTP status", set(HA.CODES) <= set(P.API_ERRORS)
   and HA.CODES == dict(bad_request=2, not_found=4, failed=5))
ok("epoch: datetime, seconds and the core's time text become whole seconds; nothing readable becomes null",
   HA.epoch(NOW) == int(NOW.timestamp()) and HA.epoch(12.7) == 12 and HA.epoch(ts(NOW)) == int(NOW.timestamp())
   and HA.epoch("2026-10-16 12:00") == int(NOW.timestamp()) and HA.epoch(None) is None and HA.epoch("soon") is None)

# ---- 2 ----
keys = [f"demo/run-{i}@1" for i in range(25)]
RUN, LATE, WAIT, HELD, FAIL, FREE, DONE = keys[:7]


def q(key, state, assigned=None, nice=0, note=""):
    return dict(key=key, added=10, recipe="toy", state=state, assigned=assigned, claim_token="claim" if assigned else None,
                nice=nice, note=note, worker=None, host=None)


queue = dict(enabled=True, tasks=[q(DONE, "done"), q(RUN, "claimed", "site-res", 5, "assigned to site-res"), q(LATE, "claimed", "site-slurm"),
                                  q(WAIT, "claimed", "site-res"), q(HELD, "claimed", "site-slurm"), q(FAIL, "failed", note="failed 10-16 11:00 on site-res"), q(FREE, "free", nice=9)])
since = (NOW - timedelta(hours=3)).timestamp()
relay = {"site-res": dict(time=NOW.timestamp() - 600, label="res", tasks={RUN: train(500), WAIT: dict(state="free", claim_token="claim", runs=[])}, squeue=None, held={},
                         worker_jobs=[], idle=dict(gpu0=[], gpu1=[None], cpu=[None])),
         "site-slurm": dict(time=NOW.timestamp() - 600, label="Slurm", tasks={LATE: train(500, last=NOW - timedelta(hours=10))},
                            squeue=[["1", "a", "RUNNING", "1:00", "q", "n1"], ["2", "b", "PENDING", "0:00", "q", "(Priority)"]],
                            bundle="b2", held={HELD: dict(bundle="b2", err="the spec is missing fields res", since=since)}),
         "site-slurm2": dict(time=NOW.timestamp() - 5 * 3600, label="Slurm2", tasks={}, squeue=[], held={})}
probs = [dict(id="site:x", msg="m", plain="something broke", level="normal", kind="site", first="2026-10-16 09:00:00", active=True, notified=None,
              cause="c"),
         dict(id="site:y", msg="m", plain="the same again", level="normal", kind="site", first="2026-10-16 09:30:00", active=True, notified=None,
              cause="c")]
d = dict(queue=queue, relay=relay, problems=probs, checked="2026-10-16 11:35:00",
         changes=[dict(t=since, key=DONE, added=10, state="done")], failed=[dict(t=since, key=FAIL, site=None)])
s = HA.summary(NOW, d)
ok("summary: exactly the fields of API_SUMMARY, and plain JSON (no time objects left)", tuple(s) == P.API_SUMMARY and json.loads(json.dumps(s)) == s)
ok("summary: version, when it was made and the last pass in seconds, the hub, every machine's label, the window",
   s["version"] == P.API_VERSION and s["now"] == int(NOW.timestamp()) and s["checked"] == HA.epoch("2026-10-16 11:35:00")
   and s["hub"] == "hub" and s["labels"]["site-slurm"] == "Slurm" and s["window"] == P.SUMMARY_WINDOW and s["queue_ok"] is True, s)
ok("summary: the words in display order, each with its text", s["words"] == [list(x) for x in P.TASK_WORDS.items()])
ok("every document carries the main-state dictionary: mains in order with their words, blocked words, controls and causes",
   s["states"] == HA.states() and [m for m, _, _ in s["states"]["mains"]] == list(P.TASK_MAINS)
   and s["states"]["mains"][-1][:2] == ["cancelled", "cancelled"] and s["states"]["blocked"] == ["missing", "bad"]
   and dict(s["states"]["causes"])["unmatched"] and [c for c, _ in s["states"]["controls"]] == ["stopping", "cancelling", "moving"])
ok("summary: tasks counted by main state, unobserved apart", sum(s["mains"].values()) == len(SU.display_rows(d, NOW))
   and s["mains"]["running"] == 2 and set(s["mains"]) <= {*P.TASK_MAINS, "unobserved"}, s["mains"])
order = [w for w, _ in s["words"]]
ok("pending work and dependencies stay above stopped history",
   order.index("ready") < order.index("pending") < order.index("dependencies") < order.index("stopped"))
A = {a["id"]: a for a in s["attention"]}
ok("attention: a problem with since in seconds and the ids sharing its cause, an overdue task, an executor without news",
   [tuple(a) for a in s["attention"]] == [P.API_ATTENTION] * len(A) and A["site:x"]["since"] == HA.epoch("2026-10-16 09:00:00")
   and A["site:x"]["more"] == ["site:y"] and "site:y" not in A and f"overdue:{LATE}" in A and A[f"overdue:{LATE}"]["since"] is None
   and "stale:site-slurm2" in A, s["attention"])
M = {m["name"]: m for m in s["machines"]}
pu, sl = M["site-res"], M["site-slurm"]
ok("machines: every executor with the fields of API_MACHINE", all(tuple(m) == P.API_MACHINE for m in s["machines"]) and "site-slurm2" in M)
ok("a machine's counts are by word name and leave out zeros", pu["count"] == dict(running=1, ready=1) and sl["count"] == dict(overdue=1, sending=1), (pu, sl))
ok("resident workers: slots; a scheduler: jobs running and queued, no slots; when relay last read it",
   pu["slots"] == 3 and pu["jobs"] is None and sl["slots"] is None
   and sl["jobs"] == dict(running=1, queued=1) and pu["read"] == int(NOW.timestamp()) - 600 and pu["stale"] is False, (pu, sl))
ok("a machine not read for long is stale; one never read has no read time and is stale too",
   M["site-slurm2"]["read"] == int(NOW.timestamp()) - 5 * 3600 and M["site-slurm2"]["stale"] is True
   and [(m["read"], m["stale"]) for m in HA.summary(NOW, dict(d, relay={}))["machines"]] == [(None, True)] * len(M))
detail_machines = {m["name"]: m for m in HA.summary(NOW, d, machine="site-slurm")["machines"]}
ok("only expanded machine details include nodes and workers",
   sl["squeue"] is None and detail_machines["site-slurm"]["squeue"] == relay["site-slurm"]["squeue"]
   and detail_machines["site-res"]["workers"] is None and pu["free_slots"] == 2)
usage = dict(worker="1", host="n1", gpus="0", tasks=[LATE], sampled=int(NOW.timestamp()) - 30, ends=int(NOW.timestamp()) + 7200,
             gpu_util=90, gpu_used=1000, gpu_total=8000, cpu=50.0, cpus=8, mem_used=2048, mem_limit=4096)
with patch("slurm_eta.latest", return_value={"2": int(NOW.timestamp()) + 3600}):
    stats = HA.worker_stats("site-slurm", dict(relay["site-slurm"], worker_usage=[usage]), NOW)
ok("Slurm jobs: squeue rows joined with their worker's usage report, the time left from its end, a queued job's predicted start",
   [tuple(x) for x in stats] == [P.API_WORKER_STATS] * 2
   and {k: stats[0][k] for k in ("job", "state", "node", "elapsed", "left", "tasks", "gpu_util", "mem_used")}
   == dict(job="1", state="RUNNING", node="n1", elapsed=660, left=7200, tasks=[LATE], gpu_util=90, mem_used=2048)
   and {k: stats[1][k] for k in ("job", "state", "reason", "start_eta", "tasks", "cpu")}
   == dict(job="2", state="PENDING", reason="(Priority)", start_eta=int(NOW.timestamp()) + 3600, tasks=[], cpu=None), stats)
older = dict(relay["site-slurm"], tasks={LATE: dict(state="claimed", worker="1")},
             job_usage={"1": dict(left=3000, cpus=8, mem_limit=4096, cpu_time=100, mem_used=1024, cpu=25.0)})
with patch("slurm_eta.latest", return_value={}):
    fallback = HA.worker_stats("site-slurm", older, NOW)[0]
ok("a job whose worker does not report (an older bundle): the executor's reading of the job and the tasks its claims name",
   {k: fallback[k] for k in ("left", "cpu", "cpus", "mem_used", "mem_limit", "tasks", "gpu_util")}
   == dict(left=2400, cpu=25.0, cpus=8, mem_used=1024, mem_limit=4096, tasks=[LATE], gpu_util=None), fallback)
resident_stats = HA.worker_stats("site-res", dict(time=NOW.timestamp(), worker_usage=[dict(usage, worker="site-res/gpu0", ends=None)]), NOW)
claimed = HA.worker_stats("site-res", dict(tasks={RUN: dict(state="claimed", worker="site-res-gpu0"),
                                                 WAIT: dict(state="free", worker="site-res-gpu1")}), NOW)
held_too = HA.worker_stats("site-res", dict(tasks={RUN: dict(state="busy", worker="site-res-gpu0"),
                                                  DONE: dict(state="done", worker="site-res-gpu1", worker_held=True),
                                                  FAIL: dict(state="failed", worker="site-res-gpu1")}), NOW)
ok("resident workers list the tasks they hold as plan and the machine row count them: busy rows and finished ones still held",
   [(x["job"], x["tasks"]) for x in held_too] == [("site-res-gpu0", [RUN]), ("site-res-gpu1", [DONE])], held_too)
ok("a resident claim without a report still names the configured GPU, excluding free tasks",
   [(x["job"], x["gpu"], x["tasks"], x["left"]) for x in claimed] == [("site-res-gpu0", "0", [RUN], None)], claimed)
with patch("slurm_eta.latest", return_value={}):
    mixed = HA.worker_stats("site-slurm", dict(older, worker_usage=[dict(usage, cpu=0, mem_used=None, tasks=[WAIT])]), NOW)[0]
ok("current claims supersede old task lists, reported zero is real and only missing fields use scheduler data",
   (mixed["tasks"], mixed["cpu"], mixed["mem_used"], mixed["left"]) == ([LATE], 0, 1024, 7200), mixed)
ok("resident workers: one row per usage report, with its GPUs and tasks; nothing read gives none",
   [(x["job"], x["gpu"], x["tasks"], x["left"]) for x in resident_stats] == [("site-res/gpu0", "0", [LATE], None)]
   and HA.worker_stats("site-res", dict(time=NOW.timestamp()), NOW) is None)
fresh = HA.worker_stats("site-res", dict(time=NOW.timestamp(), worker_usage=[
    dict(usage, worker="site-res-gpu0", ends=None, tasks=[RUN], cleaning=[RUN], gate="all 1 slot held (1 still cleaning up)", scanned=100, held_since=90)]), NOW)
ok("a worker's held, cleaning, gate, hold start and scan time pass through; an older report without those fields shows them unknown (null)",
   {k: fresh[0][k] for k in ("tasks", "cleaning", "gate", "scanned", "held_since")}
   == dict(tasks=[RUN], cleaning=[RUN], gate="all 1 slot held (1 still cleaning up)", scanned=100, held_since=90)
   and all(stats[0][k] is None for k in ("cleaning", "gate", "scanned", "held_since")), (fresh, stats))
_gate = "all 1 slot held (1 still cleaning up)"
_claims = [HA.worker_stats("site-res", dict(time=NOW.timestamp(), worker_usage=[dict(usage, worker="site-res-gpu0", ends=None, **kw)]), NOW)[0]
           for kw in (dict(tasks=[RUN], gate=_gate, held_since=90, claiming=True), dict(tasks=[], gate=_gate, claiming=False, claiming_why=_gate),
                      dict(tasks=[], gate=_gate))]
ok("claiming: the worker's own claiming flag and reason pass through, never inferred from its gate or hold; an older worker "
   "without the field, or a worker with no report, is unknown",
   [(x["claiming"], x["claiming_why"]) for x in _claims + claimed] == [(True, None), (False, _gate), (None, None), (None, None)],
   _claims)
_idle = dict(usage, worker="site-res-gpu0", ends=None, tasks=[], idle_since=int(NOW.timestamp()) - 600)
_held = {RUN: dict(state="busy", worker="site-res-gpu0")}
_old = [HA.worker_stats("site-res", dict(snap, tasks=_held), NOW)[0]["idle_state"] for snap in (
    dict(time=NOW.timestamp(), worker_usage=[dict(_idle, sampled=int(NOW.timestamp()) - P.WORKER_USAGE_FRESH - 60)]),
    dict(time=NOW.timestamp(), worker_usage=[{k: v for k, v in _idle.items() if k != "sampled"}]),
    dict(worker_usage=[_idle]))]
_new = HA.worker_stats("site-res", dict(time=NOW.timestamp(), worker_usage=[_idle]), NOW)[0]["idle_state"]
ok("idle state: an idle report that is old, has no sample time or comes with no observation time does not hide the tasks the"
   " hub's snapshot shows the worker holding; a fresh one is read", _old == ["busy"] * 3 and _new == "idle", (_old, _new))
ok("an unreadable queue cannot advertise free slots",
   all(m["free_slots"] is None for m in HA.summary(NOW, dict(d, queue=None))["machines"]))
env_snap = dict(environments={"ws-fixture": dict(state="ok", variant="cu128"), "legacy": "ok"})
for stale in (False, True):
    envs = {e["name"]: e for e in HA.machine_info("site-res", env_snap, stale)["environments"]}
    ok("display inherited variants from the observation and never infer readiness from stale or incomplete evidence",
       envs["ws-fixture"] == dict(name="ws-fixture", variant="cu128", state=P.ENV_STATE["unobserved"] if stale else "ok")
       and envs["legacy"]["state"] == P.ENV_STATE["unobserved"] and envs["base"]["state"] == P.ENV_STATE["not_spec"])
ok("held (tasks its queue refused): the task, why in words and since", [tuple(h) for h in sl["held"]] == [P.API_HELD]
   and sl["held"][0]["key"] == HELD and "bundle b2 cannot read the spec" in sl["held"][0]["why"] and sl["held"][0]["since"] == int(since), sl["held"])
r = pu["running"][0]
ok("a running task: the fields of API_TASK, word by name, progress, times in seconds, its nice and rank from the hub queue, no note (it would say where)",
   tuple(r) == P.API_TASK and r["key"] == RUN and r["word"] == "running" and r["where"] == "site-res" and r["frac"] == 0.5
   and r["eta"] > s["now"] and r["since"] == int(since) and r["last"] == s["now"] and (r["epochs"], r["total"]) == (500, 1000)
   and (r["nice"], r["rank"], r["note"]) == (5, 1, None), r)
no_rate = dict(relay["site-res"], tasks={RUN: dict(train(0), runs=[]), WAIT: relay["site-res"]["tasks"][WAIT]})
observed = dict(d, relay={**relay, "site-res":no_rate}, runs=[
    dict(key=DONE, added=10, start=since-18000, end=since, done=True, site="site-res", cut=False)])
listing = HA.tasks(NOW, observed)
summary = HA.summary(NOW, observed)
page = HA.task(NOW, RUN, observed)
estimates = [next(t for t in rows if t["key"] == RUN) for rows in (listing["tasks"], summary["running"],
             next(m["running"] for m in summary["machines"] if m["name"] == "site-res"), [page["task"]])]
ok("history fills missing estimates consistently without inventing measured progress",
   all(t["eta"] == since+18000 and t["eta_source"] == "history" and t["frac"] is None for t in estimates)
   and page["why"]["eta"] == since+18000 and r["eta_source"] == "progress")
expired = HA.summary(NOW, dict(observed, runs=[dict(observed["runs"][0], start=since-60)]))
ok("an expired fallback never raises a measured overdue warning",
   next(t for t in expired["running"] if t["key"] == RUN)["word"] == "running"
   and not any(a["id"] == "overdue:" + RUN for a in expired["attention"]))
ok("overdue tasks are listed with the running ones of their machine", [t["word"] for t in sl["running"]] == ["overdue"])
ok("running tasks include jobs on the hub outside executor lists", RUN in {
    t["key"] for t in HA.summary(NOW, dict(d, queue=dict(tasks=[q(RUN, "busy")])))["running"]})
ok("soon: running tasks expected within the window", [t["key"] for t in s["soon"]] == [RUN] and tuple(s["soon"][0]) == P.API_TASK)
st = s["steps"]
ok("steps: most tasks first, counts by word name without zeros that add up to the total",
   [tuple(x) for x in st] == [P.API_STEP] * len(st) and [x["total"] for x in st] == sorted((x["total"] for x in st), reverse=True)
   and all(sum(x["count"].values()) == x["total"] and 0 not in x["count"].values() and set(x["count"]) <= set(P.TASK_WORDS) for x in st), st)
ok("done and failed in the window", (s["done"], s["failed"]) == (1, 1))
ends = [dict(t=NOW.timestamp() - dt, key=DONE, added=10, state="done") for dt in (500, 360)]
again = HA.summary(NOW, dict(d, changes=ends))
ok("multiple transitions of one submission agree on the last completion across count, chart and list",
   sum(again["completions"]) == again["done"] == len(again["recent"]) == 1 and again["recent"][0]["finished"] == int(ends[-1]["t"]))
expires = NOW.timestamp() + 3
boundary = HA.summary(NOW, dict(d, changes=[dict(ends[-1], t=expires-P.SUMMARY_WINDOW)]))
ok("a 24-hour cutoff expires the summary even without a queue change", boundary["expires"] == expires)
old = HA.summary(NOW, dict(d, changes=[dict(t=since, key=DONE, added=9, state="done")]))
ok("only current completed submissions count",
   old["done"] == 0 and not old["recent"] and s["recent"][0]["finished"] == int(since))
ok("an unreadable hub queue: queue_ok false, the documents are still made",
   HA.summary(NOW, dict(d, queue=None))["queue_ok"] is False and HA.tasks(NOW, dict(d, queue=None))["queue_ok"] is False)
_ls = taskq.local_status
taskq.local_status = lambda *a, **k: (_ for _ in ()).throw(taskq.DiskError("unreadable"))
try:
    for status, kind in [(None, "failed"), ({}, "failed"), ({"tasks": []}, "not_found")]:
        try:
            HA.task(NOW, "workspace/not-in-table", dict(d, queue=status))
            raise AssertionError("expected queue observation refusal")
        except HA.Refused as e:
            ok(f"missing standalone task: {status} gives {kind}", e.kind == kind)
finally:
    taskq.local_status = _ls
t = HA.tasks(NOW, d)
T = {x["key"]: x for x in t["tasks"]}
ok("tasks: the fields of API_TASKS, plain JSON, every submitted key once",
   tuple(t) == P.API_TASKS and json.loads(json.dumps(t)) == t and sorted(x["key"] for x in t["tasks"]) == keys[:7] and t["queue_ok"] is True
   and all(tuple(x) == P.API_TASK for x in t["tasks"]))
ok("tasks: main, control and transfer of each task as the backend derived them",
   [(T[k]["main"], T[k]["control"], T[k]["transfer"]) for k in (RUN, LATE, WAIT, FAIL, DONE)]
   == [("running", None, None)] * 2 + [("waiting", None, None), ("failed", None, None), ("done", None, None)])
ok("tasks: words by name", [T[k]["word"] for k in (RUN, LATE, WAIT, HELD, FAIL, FREE, DONE)]
   == ["running", "overdue", "ready", "sending", "failed", "pending", "done"], [T[k]["word"] for k in keys[:7]])
ok("rank counts the unfinished tasks of the hub queue in its order; a task not in the queue has no nice, rank or note",
   [T[k]["rank"] for k in (DONE, RUN, LATE, FREE)] == [None, 1, 2, 6] and T[FREE]["nice"] == 9 and T[FREE]["note"] is None
   and keys[21] not in T, [T[k]["rank"] for k in keys[:7]])
ok("a failed task keeps the hub queue's note", T[FAIL]["note"] == "failed 10-16 11:00 on site-res", T[FAIL])
ok("tasks: no project table required", all(not x["exp"] for x in t["tasks"]), t["tasks"][0])
publishing = dict(d, queue=dict(queue, tasks=[dict(queue["tasks"][0], assigned="site-res", claim_token="claim"), queue["tasks"][1]]),
                  hub_jobs=[dict(step=FETCH.step, key=DONE, claim_token="claim", to="site-res", state="running", started=since)])
pending, running = HA.tasks(NOW, publishing)["tasks"]
ok("a pending publication stays ranked and absent from recent completions; its running fetch makes it transferring",
   pending["word"] == "unobserved" and (pending["rank"], running["rank"]) == (1, 2)
   and (pending["main"], pending["transfer"], pending["cause"]) == ("transferring", "fetch", "publication")
   and not HA.summary(NOW, publishing)["recent"], pending)

with patch("cfg.config_dir", return_value=fixture.tmpdir()) as config:
    path = os.path.join(config.return_value, P.TASK_TITLES)
    with open(path, "w") as f:
        f.write("{")
    ok("incomplete display config is ignored", HA.task_titles() == {})
    with open(path, "w") as f:
        json.dump({RUN: dict(added=10, title="验证"), LATE: dict(added=9, title="old"), WAIT: []}, f)
    names = {x["key"]: x["stage_title"] for x in HA.tasks(NOW, d)["tasks"]}
    ok("only the specified queue generation is renamed", names[RUN] == "验证" and not names[LATE])
    override = dict(queue, tasks=[dict(queue["tasks"][1], added=10.25)])
    same_second = HA.tasks(NOW, dict(d, queue=override))["tasks"][0]
    ok("a replacement in the same second does not inherit the title",
       same_second["added"] == 10.25 and same_second["stage_title"] != "验证")
    ok("overview uses the same display names", any(x["stage_title"] == "验证" for x in HA.summary(NOW, d)["running"]))

# ---- 3 ----
import sample  # noqa: E402
sample.submit(steps=2)
K = [x["key"] for x in taskq.read_tasks()]
rc, out, err = hub("tasks")
o = json.loads(out)
ok("taskq hub get tasks: exit 0 and one line of JSON", rc == 0 and out.count("\n") == 1 and tuple(o) == P.API_TASKS, (rc, err))
ok("multi-step workspaces show progress in their short names", o["tasks"][0]["stage_title"].endswith(" · 1/2"))
ok("the added tasks are pending, at the nice they were added with", {x["key"]: (x["word"], x["nice"]) for x in o["tasks"]}[K[0]] == ("pending", 50))
rc, out, err = hub("summary")
ok("taskq hub get summary on a hub without a pass yet: checked is null", rc == 0 and json.loads(out)["checked"] is None, (rc, err))
submitted = taskq.read_tasks()[0]["added"]
dependency = dict(op="wait", added=submitted, kind="workspace",
                  why=dict(code="dependencies", items=[dict(code="waiting", path="/upstream", done=0, total=1)]))
fresh = time.time()
move = dict(id=1, kind="move", key=K[0], note="sent only to site-res", args=dict(added=submitted, to="site-res"))
for wait, expected in [({}, "pending"), ({K[0]: dependency}, "dependencies")]:
    with (patch.object(taskq.qstore, "intent_rows", return_value=[move]),
          patch("hubstate.placement", return_value=dict(t=fresh, tasks=wait))):
        page = HA.task(NOW, K[0])
        node = next(n for n in page["pipeline"]["nodes"] if n["key"] == K[0])
        ok(f"a requested destination leaves {expected} visible without an assignment in list, details and pipeline",
           all((x["word"], x["control"], x["where"], x["target"]) == (expected, None, None, "site-res")
               for x in (HA.tasks(NOW)["tasks"][0], page["task"], node)))
with patch.object(taskq.qstore, "intent_rows", return_value=[dict(move, args=dict(move["args"], added=submitted-1))]):
    ok("an older submission's destination is ignored", HA.tasks(NOW)["tasks"][0]["target"] is None)
with patch("hubstate.placement", return_value=dict(t=fresh, tasks={K[0]: dependency})) as placement:
    page = HA.task(NOW, K[0])
    ok("task details explain the dependency using the same decision as the status",
       placement.call_count == 1 and page["task"]["word"] == page["why"]["word"] == "dependencies"
       and page["why"]["state"] == "free" and page["why"]["placement"] == dict(dependency, time=fresh)
       and "/upstream" in W.show(page["why"]) and "/upstream" in W.show(page["why"], detail=True))
    ok("the listing and overview count dependencies separately",
       HA.tasks(NOW)["tasks"][0]["word"] == "dependencies"
       and sum(step["count"].get("dependencies", 0) for step in HA.summary(NOW)["steps"]) == 1)
for other in (dict(dependency, added=submitted-1), dict(dependency, why=dict(code="mount", owner="other", path="/shared"))):
    with patch("hubstate.placement", return_value=dict(t=124, tasks={K[0]: other})):
        ok("other submissions and mount conflicts do not count as dependency waits", HA.task(NOW, K[0])["task"]["word"] == "pending")
events.add("relay", "previous submission", key=K[0], site="site-res", t=submitted - 1)
events.add("relay", "example task event\nsecond line", key=K[0], site="site-res", t=submitted + 1)
with patch("task_detail.execution", side_effect=AssertionError("unexpected log read")):
    basic = HA.task(NOW, K[0])
ok("task overview omits logs, execution and history", basic["execution"] is None and basic["jobs"] is None
   and not basic["why"]["timeline"] and "page" not in basic and "events" not in basic["why"])
rc, out, err = hub("task", f"key={K[0]}", "detail=1")
o = json.loads(out)
g = W.gather(K[0])
ok("the current submission's scheduling events preserve line breaks, origin and time",
   any(e["at"] == int(submitted + 1) and e["source"] == "relay" and e["site"] == "site-res"
       and e["message"] == "example task event\nsecond line" for e in o["why"]["timeline"])
   and all(e["message"] != "previous submission" for e in o["why"]["timeline"]))
ok("taskq hub get task key=<key>: the task row, the object of taskq show --json and its execution details",
   rc == 0 and tuple(o) == P.API_TASK_PAGE and o["key"] == K[0] and o["task"]["word"] == "pending" and o["why"] == json.loads(json.dumps(g))
   and o["execution"]["added"] == submitted, (rc, err))
reads, real_ls = [], taskq.local_status
taskq.local_status = lambda full=None: (reads.append(full), real_ls(full))[1]
try:
    rc1 = hub("task", f"key={K[0]}")[0]
    rc2 = hub("tasks")[0]
    rc3 = hub("summary")[0]
finally:
    taskq.local_status = real_ls
ok("the hub queue is read once per document, every field only for the task document's key",
   (rc1, rc2, rc3) == (0, 0, 0) and reads == [(K[0],), (), ()], reads)
ok("the task document carries the same legends as summary and tasks (hub, labels, words)",
   all(o[k] == json.loads(hub("tasks")[1])[k] for k in ("hub", "labels", "words")))
rc, out, err = hub("index")
ok("taskq hub get index", rc == 0 and tuple(json.loads(out)) == P.API_INDEX)


def refused(*a):
    rc, out, err = hub(*a)
    try:
        o = json.loads(out)
    except ValueError:
        return rc, None, out + err
    return rc, o["error"]["kind"] if tuple(o) == P.API_ERROR and o["version"] == P.API_VERSION and o["error"]["text"] else None, out + err


for what, args, want in (("bad cursor", ("activity", "cursor=oops"), (2, "bad_request")),
                         ("bad detail", ("task", "key=demo", "detail=2"), (2, "bad_request")),
                         ("obsolete transfer log route", ("transfer_log", "job=1"), (4, "not_found")),
                         ("non-printable query", ("task", "key=demo\n"), (2, "bad_request")),
                         ("no such document", ("nope",), (4, "not_found")),
                         ("no task under that key", ("task", "key=nope/x/0"), (4, "not_found")),
                         ("a parameter it needs is missing", ("task",), (2, "bad_request")),
                         ("a parameter it needs is empty", ("task", "key="), (2, "bad_request")),
                         ("a parameter it does not take", ("tasks", "key=x"), (2, "bad_request")),
                         ("a parameter given twice", ("task", f"key={K[0]}", f"key={K[1]}"), (2, "bad_request")),
                         ("an argument that is not parameter=value", ("task", K[0]), (2, "bad_request")),
                         ("a parameter name that is no name", ("task", f"--key={K[0]}"), (2, "bad_request"))):
    rc, kind, text = refused(*args)
    ok(f"refused, {what}: exit {want[0]} and an error object of kind {want[1]}", (rc, kind) == want, text)
rc, out, err = hub("task", "key=模型/x/0")
ok("text that is not ASCII goes out as UTF-8 even when the locale cannot encode it", rc == 4 and "模型/x/0" in json.loads(out)["error"]["text"], (rc, out, err))
rc, out, err = hub()
ok("without a document: usage on stderr, exit 2", rc == 2 and not out and "usage: taskq hub get" in err and "summary" in err)
rc, out, err = hub("--help")
ok("--help lists every document", rc == 0 and all(n in out for n in P.API_DOCS))
_machines = taskq.cfg.mtab()
_here = _machines.whoami
_machines.whoami = lambda: "site-res"
try:
    rc, out, err = hub("summary")
finally:
    _machines.whoami = _here
ok("not on the hub: nothing on stdout, says where it runs and that its host's taskq runs it in the hub's container, exit 2",
   rc == 2 and not out and "runs on the hub (" in err and "hub's container" in err, err)

# ---- 4 ----
import jobs as J  # noqa: E402

JD = fixture.tmpdir(prefix="tqjobs")
me = [os.getpid(), J.ticks(os.getpid())]
_backup_fixture = patch.dict(_machines.MACHINES["site-slurm"], backup_paths=("hub:/fixture-data",))
_backup_fixture.start()


def fake_job(jid, step, key, log=None, pid=me, rc=None):
    J.write_json(J.path(JD, jid, "meta"), dict(id=jid, name=f"{step}:{key}", step=step, key=key, to=key, label=f"{step} of {key}",
                                               cmd="true", cwd="/", added=10, started=1_800_000_000.0))
    J.write_json(J.path(JD, jid, "pid"), dict(main=pid, wrapper=pid))
    if rc is not None:
        J.write_json(J.path(JD, jid, "rc"), dict(rc=rc, ended=1_800_000_100.0))
    if log is not None:
        with open(J.path(JD, jid, "log"), "w") as f:
            f.write(log)


def update(jid, row, at=None):
    at = row.get("last", 1_800_000_000) if at is None else at
    with patch.dict(os.environ, TASKQ_XFER=json.dumps([J.path(JD, jid, "xfer"), 1_800_000_000.0])), \
            patch.object(J.time, "time", return_value=at), patch.object(J.time, "monotonic", return_value=at - 1_700_000_000):
        J.transfer_update(row)


def view(jid):
    return HA.progress(J.sample_for(JD, dict(id=jid, started=1_800_000_000.0)))


def frame(channel, began, receiving=False, total=2_000_000_000, **changes):
    row = dict(channel=channel, phase="copying", receiving=receiving, round=0, total=total, moved=0, speed=None,
               traffic=0, average=None, last=began, stream_started=began, waiting=None)
    return dict(row, **changes)


def files(jid, op, at, **counts):
    phase = dict(scan="scanning", verify="finalizing").get(op, "checking")
    update(jid, dict(phase=phase, op=op, channel="site-slurm", last=at, **counts))
    return view(jid)["files"]


update(14, dict(phase="waiting", channel="site-slurm", last=1_800_000_001, waiting="allocation"))
for start, n, seconds in [(600, 1000, 2), (1300, 4000, 3)]:
    for phase in ("copying", "verifying", "finished", "finished"):
        update(14, frame("site-slurm", 1_800_000_000 + start, phase=phase, traffic=n, moved=n, active_seconds=seconds))
update(14, dict(phase="finalizing", op="verify", channel="site-slurm", last=1_800_002_000, verified=2, verify_total=2))
timed = J.read_json(J.path(JD, 14, "xfer"))
ok("publication preserves the traffic-weighted rate across streams without queue and verification time",
   (timed["sent"], timed["active_seconds"], timed["average"]) == (5000, 5, 1000), timed)
update(14, dict(outcome="shipped"))
update(14, dict(outcome="published"))
ok("only a known business result is recorded", view(14)["outcome"] == "published", view(14))

update(13, dict(phase="waiting", channel="site-slurm", last=1_800_000_001, waiting="foreground"))
ok("a wait reason without a producer is not accepted", view(13) is None or not view(13)["wait"])
update(13, dict(phase="waiting", channel="site-slurm", last=1_800_000_001, waiting="allocation"))
files(13, "scan", 1_800_000_010, scanned=800)
held = view(13)
ok("a scan during a wait updates the count and keeps the wait reason",
   held["wait"] == dict(why="allocation", at=1_800_000_001) and held["files"]["n"] == 800 and "total" not in held["files"])
update(13, frame("site-slurm", 1_800_000_012, speed=100, traffic=100, moved=100))
resumed = view(13)
ok("bytes end the wait and keep the file reading", not resumed["wait"] and resumed["bytes"]["moved"] == 100
   and resumed["files"]["n"] == 800, resumed)

grow = [files(20, "check", 1_800_000_000 + i, checked=10, scanned=n) for i, n in enumerate((10, 20, 50))]
ok("backup: an open enumeration has no denominator while it grows, only the counts",
   all("total" not in f and f["n"] == 10 for f in grow) and grow[-1]["scanned"] == 50, grow)
listed = files(20, "check", 1_800_000_004, checked=50, scanned=50, check_total=50)
ok("backup: the denominator appears once the listing is complete", (listed["n"], listed["total"]) == (50, 50), listed)
files(20, "check", 1_800_000_005, checked=40, scanned=50, check_total=50)
files(20, "check", 1_800_000_006, checked=60, check_total=50)
ok("file counts never go back within one operation and never exceed their total", view(20)["files"]["at"] == 1_800_000_004)
update(21, dict(phase="checking", channel="site-slurm", last=1_800_000_000, scanned=10, checked=10, check_total=10))
ok("a check with no operation never advances files", view(21) is None)

update(22, frame("site-slurm", 1_800_000_000, total=None, moved=20, traffic=20, speed=5))
seen = files(22, "scan", 1_800_000_001, scanned=30)
both = view(22)
ok("scanning while copying: both counts, no byte total", seen["n"] == 30 and both["bytes"]["moved"] == 20
   and "total" not in both["bytes"], both)
for later in (9, 61):
    files(22, "scan", 1_800_000_000 + later, scanned=30 + later)
late = view(22)
ok("file events never renew the byte reading or turn its speed into zero",
   (late["bytes"]["at"], late["bytes"]["speed"], late["files"]["at"], late["files"]["n"]) == (1_800_000_000, 5, 1_800_000_061, 91), late)

update(23, frame("site-slurm", 1_800_000_000, total=None, moved=0, traffic=0, phase="preparing"))
ok("a stream without bytes has no rate yet", view(23)["bytes"]["speed"] is None)

for ack in (0, 4, 4, 0):
    update(12, frame("site-slurm", 1_800_000_002, total=None, moved=8, traffic=8, confirmed=ack))
update(12, frame("site-slurm", 1_800_000_002, total=10, round=1, moved=8, traffic=18, confirmed=8, speed=1))
update(12, frame("site-slurm", 1_800_000_002, total=10, round=0, moved=9, traffic=19, confirmed=9))
sample, retry = J.read_json(J.path(JD, 12, "xfer")), view(12)["bytes"]
ok("acknowledgments count once, retries add traffic but not useful bytes, older rounds are ignored",
   (sample["sent"], sample["confirmed"], retry["round"], retry["moved"], retry["traffic"], retry["total"]) == (18, 8, 1, 8, 18, 10), sample)

files(24, "scan", 1_800_000_000, scanned=60)
update(24, frame("site-slurm", 1_800_000_001, receiving=True, total=1 << 30, moved=1 << 30, traffic=1 << 30, phase="finished"))
files(24, "compare", 1_800_000_002, checked=58, check_total=58)
final = files(24, "verify", 1_800_000_003, verified=42, verify_total=58)
end = view(24)
ok("results: the final check is the one live denominator, the copy stays closed and nothing claims publication",
   (final["op"], final["n"], final["total"]) == ("verify", 42, 58) and end["bytes"]["closed"] and not end["outcome"], end)

update(25, frame("site-res", 1_800_000_000, receiving=True, total=None, moved=500, traffic=500))
update(25, frame("site-slurm", 1_800_000_001, total=None, moved=200, traffic=200))
update(25, frame("site-res", 1_800_000_000, receiving=True, total=None, moved=900, traffic=900, last=1_800_000_062))
relay = J.read_json(J.path(JD, 25, "xfer"))
ok("relayed backup: the newer leg is the current reading, both legs count in their own direction",
   (relay["bytes"]["channel"], relay["bytes"]["moved"], relay["sent"]) == ("site-slurm", 200, 1100)
   and [b[1:] for b in relay["traffic_bins"]] == [["site-res", True, 500], ["site-slurm", False, 200], ["site-res", True, 400]], relay)

ok("relayed backup: the route belongs to the reading's own stream, not to the last event's", HA.route(relay, dict(step="backup", to="x"))
   == ("site-slurm", False) and view(25)["lanes"] == 2 and view(12)["lanes"] == 1)
update(25, frame("site-slurm", 1_800_000_001, phase="finished", total=None, moved=300, traffic=300, confirmed=300, last=1_800_000_063))
update(25, frame("site-res", 1_800_000_000, receiving=True, total=None, moved=950, traffic=950, last=1_800_000_064))
late = J.read_json(J.path(JD, 25, "xfer"))
ok("a late event of a still open stream after the current one closed reads with its own direction",
   (late["bytes"]["moved"], HA.route(late, dict(step="backup", to="x"))) == (950, ("site-res", True)), late)

update(26, dict(body="none"))
update(26, dict(body="nothing"))
ok("nothing to send is recorded as such, not as zero bytes", view(26)["body"] == "none" and view(26)["bytes"] is None)

def batch_files(jid, op, at, batch, **counts):
    phase = dict(scan="scanning", verify="finalizing").get(op, "checking")
    update(jid, dict(phase=phase, op=op, channel="site-slurm", last=at, batch=batch, **counts))
    return view(jid)["files"]

batch_files(28, "check", 1_800_000_001, 1.0, checked=30, check_total=50)
held = batch_files(28, "check", 1_800_000_002, 1.0, checked=40)
restart = batch_files(28, "check", 1_800_000_003, 2.0, checked=3)
stale = batch_files(28, "check", 1_800_000_004, 1.0, checked=45, check_total=50)
ok("file counts: a fixed total holds within its batch, a new batch may start from zero, an older batch is ignored",
   (held["n"], held["total"], restart["n"], "total" in restart, stale["n"]) == (40, 50, 3, False, 3), (held, restart, stale))
batch_files(29, "verify", 1_800_000_001, 1.0, verified=42, verify_total=58)
late = batch_files(29, "compare", 1_800_000_002, 1.0, checked=58, check_total=58)
ok("a late earlier step of the same batch does not replace the final check", (late["op"], late["n"]) == ("verify", 42), late)

update(30, dict(phase="waiting", channel="site-slurm", waiting="transfer", last=1_800_000_001))
files(30, "check", 1_800_000_002, checked=5)
update(30, frame("site-res", 1_800_000_003, total=None, moved=5, traffic=5))
kept = view(30)["wait"]
update(30, dict(channel="site-res", waited="transfer", last=1_800_000_004))
update(30, dict(channel="site-slurm", waited="transfer", last=1_800_000_005))
ok("a wait ends where it is released, not with file events or another channel's bytes",
   kept and kept["why"] == "transfer" and view(30)["wait"] is None, kept)

J.write_json(J.path(JD, 27, "xfer"), dict(started=1_800_000_000.0, phase="finished", channel="site-slurm", receiving=False,
                                         stream_started=1_799_999_990, moved=1000, total=None, traffic=1000, round=0,
                                         speed=None, last=1_800_000_020, sent=1000, checked=40, check_total=40, scanned=40,
                                         reused=0, verified=None, verify_total=None))
ok("old traffic and file fields have no progress reading", view(27) is None)
for invalid in (dict(started=2), dict(model=3), dict(model=True), dict(sent=True), dict(traffic_bins=[]),
                dict(files={"op": "unknown"}), dict(wait=[]), dict(bytes=None), dict(confirmed=-1), dict(average=False)):
    J.write_json(J.path(JD, 27, "xfer"), dict(timed, **invalid))
    assert view(27) is None, invalid
ok("wrong generation, malformed fields and future progress are unknown", True)

before_rollback = datetime(2026, 11, 1, 5, 45, tzinfo=timezone.utc).timestamp()
with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream, patch.object(
        tunnel.time, "time", side_effect=[before_rollback - 600, before_rollback - 600, before_rollback - 400,
                                         before_rollback, before_rollback + 1800]), patch.object(
        tunnel.time, "monotonic", side_effect=[0, 0, 200, 600, 2400]):
    progress = tunnel.Progress("site-res", False, 2_000_000_000)
    progress.sample(8)
    progress.sample(200_000_008)
    progress.sample(500_000_008)
lines = [json.loads(line[len(P.XFER_MARK):]) for line in stream.getvalue().splitlines()]
for row in lines:
    update(11, row)
q = J.read_json(J.path(JD, 11, "xfer"))
ok("absolute time and monotonic speed survive DST rollback and include earlier traffic",
   (q["bytes"]["stream"], q["bytes"]["at"], q["bytes"]["speed"], q["sent"]) ==
   (before_rollback - 600, before_rollback + 1800, 166666, 500000008) and lines[0]["speed"] is None, q)

LOG = "backup of /srv/a to site-slurm:/st/a\nremote at login01: download\n"
fake_job(1, P.BACKUP, "site-slurm", LOG)
first = frame("site-slurm", 1_800_000_010, phase="finished", moved=20_000_000_000, traffic=20_000_000_000)
update(1, first)
update(1, first)
update(1, frame("site-slurm", 1_800_000_510, total=12_500_000_000, moved=4_200_000_000, traffic=4_200_000_000,
                speed=50_000_000, average=35_000_000, last=1_800_000_630))
update(1, frame("site-slurm", 1_800_000_510, moved=1, traffic=1))
update(1, frame("site-slurm", 1_800_000_510, speed="invalid"))
fake_job(2, P.ENV_BUILD, "site-res", "building\n")
fake_job(3, "relay_fetch", "e1/train/0", "copying results\n")
update(3, frame("site-res", 1_800_000_005, receiving=True, phase="preparing", total=1_500_000_000))
fake_job(4, "relay_fetch", "e1/train/1", "", rc=0)
fake_job(5, "relay_stage", "e1/train/2", None)
with patch.object(taskq, "read_tasks", return_value=[dict(key="e1/train/0", added=10), dict(key="e1/train/2", added=1_800_000_000.25)]), \
        patch.object(HA, "task_titles", return_value={("e1/train/0",10):"训练 · 折 3", ("e1/train/2",1_800_000_000.25):"新版"}):
    labels = {r["id"]: r["stage_title"] for r in HA.transfers(NOW,JD)["transfers"]}
    ok("only jobs from the displayed queue generation inherit the task title",
       labels=={1:None,3:"训练 · 折 3",5:None} and
       HA.job_page(NOW,"3",HA.displayed_job(JD,3)[1],JD)["job"]["stage_title"] == labels[3])
x = HA.transfers(NOW, JD)
X = {r["id"]: r for r in x["transfers"]}
ok("transfers: the fields of API_TRANSFERS and API_TRANSFER, plain JSON", tuple(x) == P.API_TRANSFERS
   and all(tuple(r) == P.API_TRANSFER for r in x["transfers"]) and json.loads(json.dumps(x)) == x, x)
ok("transfers: the running hub jobs that move data, oldest first; env builds and ended jobs left out", list(X) == [1, 3, 5], list(X))
b = X[1]
ok("task transfers show actual direction, task key and physical store host",
   X[3]["key"] == "e1/train/0" and X[3]["source"] == "site-res" and X[3]["destination"] == X[5]["source"] == _machines.backup_host()
   and b["key"] is None and b["destination"] == "site-slurm")
ok("a transfer: its job's id, name, step, machine, label and start", (b["name"], b["step"], b["to"], b["label"], b["started"])
   == (f"{P.BACKUP}:site-slurm", P.BACKUP, "site-slurm", f"{P.BACKUP} of site-slurm", 1_800_000_000), b)
ok("the latest complete sample survives delayed or malformed events",
   (b["moved"], b["total"], b["last"]) == (4_200_000_000, 12_500_000_000, 1_800_000_630), b)
ok("rolling speed, and no job average without measured body time", (b["speed"], b["average"]) == (50_000_000, None), b)
ok("duplicate and delayed receipts do not inflate job traffic", b["sent"] == 24_200_000_000, b)
ok("a transfer with no progress line yet: nothing moved, its size, no speed",
   (X[3]["moved"], X[3]["total"], X[3]["speed"], X[3]["average"], X[3]["sent"]) == (0, 1_500_000_000, None, None, 0)
   and X[3]["progress"]["bytes"]["speed"] is None, X[3])
ok("a job with no log yet: nothing known", all(X[5][k] is None for k in ("moved", "total", "speed", "average", "last", "progress"))
   and X[5]["sent"] is None, X[5])
ok("transfer polling never includes logs or past transfers", "history" not in x and "log" not in b
   and HA.job_page(NOW, "1", b["record"], JD)["log"] == LOG.rstrip()
   and HA.job_page(NOW, "5", X[5]["record"], JD)["log"] == "")
fake_job(6, "relay_stage", "site-slurm", "another tunnel transfer to site-slurm is running, waiting for it")
ok("old logs remain readable but cannot invent a wait state or transfer data",
   HA.transfers(NOW, JD)["transfers"][-1]["waiting"] is None)
update(6, dict(phase="waiting", channel="site-slurm", waiting="transfer", last=1_800_000_100))
waiting = HA.transfers(NOW, JD)
ok("show a task waiting for a backup on the same machine", waiting["transfers"][-1]["waiting"] == "transfer"
   and waiting["transfers"][-1]["channel"] == "site-slurm" and waiting["backups"][0]["state"] == "running")
ok("progress state: the hub says whether a transfer waits or has reported; one with no report has no progress",
   [r["progress"] and (r["progress"]["state"], r["progress"]["exempt"]) for r in waiting["transfers"]]
   == [("reported", None), ("reported", None), None, ("waiting", None)], waiting["transfers"])
update(61, dict(body="links"), at=1_800_000_001)
update(62, dict(body="links"), at=1_800_000_001)
update(62, frame("site-res", 1_800_000_002, total=3))
update(63, dict(body="links"), at=1_800_000_001)
update(63, dict(phase="waiting", channel="site-res", waiting="transfer"), at=1_800_000_002)
ok("exempt requires an explicit no-body outcome without a sized byte stream",
   [(view(i)["state"], view(i)["exempt"]) for i in (61, 62, 63)] ==
   [("reported", "links"), ("reported", None), ("waiting", "links")])
fake_job(7, "relay_stage", "site-res", "failed <file>\n", rc=1)
fake_job(8, P.ENV_BUILD, "site-res", "building\n", rc=0)
fake_job(9, P.BACKUP, "site-res", "stopped\n", rc=143)
J.write_json(J.path(JD, 9, "stop"), dict(t=1_800_000_090))
J.write_json(J.path(JD, 4, "rc"), dict(rc=0, ended=1_800_000_200))
def retained():
    return sorted((j for j in HA.jobs_page(NOW, JD)["jobs"] if j["step"] != P.ENV_BUILD and j["state"] != "running"),
                  key=lambda j: (j["ended"] or j["started"], j["id"]), reverse=True)


history = retained()
ok("retained jobs supply transfer history without log bodies",
   all("log" not in r for r in history) and [(r["id"], r["state"], r["rc"]) for r in history]
   == [(4, "done", 0), (9, "stopped", 143), (7, "failed", 1)], history)
done = HA.ended(NOW, JD)
ok("ended: the ended jobs that move data, newest end first, with state, end, exit code and their last sample",
   tuple(done) == P.API_ENDED and all(tuple(r) == P.API_ENDED_TRANSFER for r in done["ended"])
   and [(r["id"], r["state"], r["ended"], r["rc"]) for r in done["ended"]]
   == [(4, "done", 1_800_000_200, 0), (9, "stopped", 1_800_000_100, 143), (7, "failed", 1_800_000_100, 1)]
   and json.loads(json.dumps(done)) == done, done)
with patch.object(P, "XFER_ENDED", 1):
    ok("ended: at most XFER_ENDED jobs", [r["id"] for r in HA.ended(NOW, JD)["ended"]] == [4])
for i in (2090, 2095, 2102):
    fake_job(i, P.TRANSFER_STEPS["stage"], "synthetic/failed", rc=1)
    J.write_json(J.path(JD, i, "xfer"), dict(started=1_800_000_000.0, phase="scanning", scanned=123))
before = [j["id"] for j in J.jobs(JD) if j["id"] >= 2000]
legacy = [j for j in HA.ended(NOW, JD)["ended"] if j["id"] >= 2000]
ok("old scans without sent keep failure status and retry order, never a progress reading",
   before == [2090, 2095, 2102] and len(legacy) == 3 and all(j["state"] == "failed" and j["progress"] is None for j in legacy))
valid_id = next(r["record"] for r in history if r["id"] == 7)
log = HA.job_page(NOW, "7", valid_id, JD)
ok("the selected job's recent log", tuple(log) == P.API_JOB_PAGE and log["job"]["id"] == 7 and log["log"] == "failed <file>")
ok("log previews are bounded and exclude partial lines", HA.recent_log(b"abc\n" * 100) == "\n".join(["abc"] * 50)
   and HA.recent_log(b"password=" + b"x" * 100000 + b"\nsafe") == "safe")
empty = HA.transfers(NOW, os.path.join(JD, "nope"))
ok("no jobs dir: no transfers", empty["transfers"] == [])
ok("history and log carry the same opaque generation and an actually empty log succeeds",
   log["job"]["record"] == valid_id and len(valid_id) == 24 and HA.job_page(NOW, "4", history[0]["record"], JD)["log"] == "")


def refused(call, kind, clue):
    try:
        call()
    except HA.Refused as error:
        return error.kind == kind and clue in error.text and "/fixture" not in error.text
    return False


with patch.object(J, "ids", side_effect=PermissionError("/fixture/hidden-directory")):
    ok("a temporarily unreadable job directory is not an empty successful history",
       refused(lambda:HA.transfers(NOW,JD), "failed", "could not list"))
with open(J.path(JD, 17, "meta"), "w") as f:
    f.write("{incomplete fixture")
ok("an unreadable single job record cannot become a successful shorter list",
   refused(lambda:HA.transfers(NOW,JD), "failed", "could not read"))
os.unlink(J.path(JD, 17, "meta"))
real_open = open
def blocked_log(p,*a,**kw):
    if p == J.path(JD,7,"log"):
        raise OSError("fixture log read error /fixture/private")
    return real_open(p,*a,**kw)
with patch("builtins.open", blocked_log):
    ok("a temporary log read error is retryable and does not become a fake empty log",
       refused(lambda:HA.job_page(NOW,"7",valid_id,JD), "failed", "could not read"))
ok("the same retained record can read the log successfully after storage recovers",
   HA.job_page(NOW,"7",valid_id,JD)["log"] == "failed <file>")
fake_job(7, "relay_stage", "replacement-fixture", "other log", rc=1)
ok("reused numeric IDs cannot return another generation's log",
   refused(lambda:HA.job_page(NOW,"7",valid_id,JD), "not_found", "no longer retained")
   and HA.displayed_job(JD, 7)[1] != valid_id)
os.unlink(J.path(JD,7,"log"))
ok("a pruned log differs from both missing history and an empty captured log",
   HA.job_page(NOW, "7", HA.displayed_job(JD, 7)[1], JD)["log"] is None)

old_backup = next(row for row in HA.transfers(NOW,JD)["backups"] if row["machine"] == "site-slurm")
fake_job(11, P.BACKUP, "site-slurm", "former incomplete run", pid=[me[0],me[1]+1])
new = J.read_json(J.path(JD,11,"meta"))
new["started"] += 30000
J.write_json(J.path(JD,11,"meta"),new)
ok("a lost backup remains visible in history but does not establish the next backup due date",
   next(row for row in HA.transfers(NOW,JD)["backups"] if row["machine"] == "site-slurm") == old_backup
   and any(r["id"] == 11 and r["state"] == "lost" for r in retained()))
with patch.object(backup, "targets", return_value=[]):
    now_archived = HA.transfers(NOW, JD)
    ok("a removed backup target may appear in retained history but has no scheduled card",
       not now_archived["backups"] and any(row["step"] == P.BACKUP for row in retained()))

# Actual Hub launcher + unbuffered interpreter: the first line must be visible
# while a separate local gate still keeps the process running.
stream_dir = fixture.tmpdir()
stream_script, gate = [os.path.join(stream_dir, n) for n in ("fixture.py","release")]
with open(stream_script, "w") as f:
    f.write(f"""import sys
sys.path.insert(0, {Q!r})
import relay_remote as R
from unittest.mock import patch

emitter = '''import sys,time,os
sys.path[:0] = [{Q!r}, {str(Path(HERE).parent / "sync")!r}]
import tunnel, proto
tunnel.XFER_STREAM = sys.stderr
progress = tunnel.Progress("site-slurm", False, 1000)
progress.sample(123, "verifying")
print("first live fixture line", file=sys.stderr, flush=True)
end = time.monotonic() + 15
while not os.path.isfile(sys.argv[1]) and time.monotonic() < end:
    time.sleep(.05)
print(proto.JSON_MARK + "true")
'''
with patch.object(R, "code_dir", return_value="/fixture"), patch.object(R, "prefix", return_value=""), \
     patch.object(R.C, "argv_on", return_value=[sys.executable, "-c", emitter, sys.argv[1]]):
    R.op("site-slurm", "backup", say=print)
""")
cmd = " ".join(map(shlex.quote,(sys.executable,"-u",stream_script,gate)))
try:
    with patch.dict(os.environ, PYTHONUNBUFFERED=""):
        live = J.start(stream_dir,"fixture-display",cmd,step=P.BACKUP,to="site-slurm")
    end = time.monotonic()+12
    seen = False
    while time.monotonic() < end:
        running = HA.transfers(NOW,stream_dir)["transfers"]
        if any(x["id"] == live and HA.job_page(NOW, str(live), x["record"], stream_dir)["log"] == "first live fixture line" and x["sent"] == 123
               and x["progress"]["bytes"]["total"] == 1000 and not x["progress"]["bytes"]["closed"] and x["total"] == 1000 for x in running):
            seen = True
            break
        time.sleep(.04)
    ok("a live Hub job publishes a store sample and human output before the remote process exits", seen)
finally:
    open(gate,"w").close()
    _backup_fixture.stop()



for exc in (sqlite3.OperationalError("fixture private path plus lock"), OSError("fixture private path"), taskq.DiskError("fixture data")):
    with patch.object(SU, "read_local", side_effect=exc):
        rc, stdout, stderr = hub("tasks")
    doc = json.loads(stdout)
    ok("CLI turns a read failure into one JSON line with exit 5 and no raw filesystem detail",
       rc == P.EXIT["api_read"] and len(stdout.splitlines()) == 1 and not stderr
       and doc["version"] == P.API_VERSION and doc["error"]["kind"] == "failed"
       and "fixture" not in stdout, (rc, stdout, stderr))
with patch.object(SU, "read_local", side_effect=AssertionError("fixture programming bug")):
    try:
        HA.get("tasks")
    except AssertionError as e:
        ok("programming errors are not masked as storage failures", "programming bug" in str(e))
    else:
        raise AssertionError("masked programming error")

# A split hub renders from local queue rows and the most recent successful store check.
import relay_remote as RM  # noqa: E402
import wait as W  # noqa: E402
q = taskq.local_status()
q["tasks"][0]["state"] = "done"
saved = taskq.store_status(q, NOW.timestamp() - P.SITE_FRESH)
c = D.connect(create=True)
with patch.object(taskq.cfg, "data_dir", return_value=""), patch.object(RM, "store_op", side_effect=AssertionError("remote read")):
    with patch("events.outcomes", side_effect=AssertionError("unexpected history scan")):
        ok("task list and detail avoid summary history", HA.tasks(NOW)["queue_ok"] and HA.task(NOW, K[0])["key"] == K[0])
    D.set_meta(c, "store_status", saved)
    sm = HA.summary(NOW)
    ok("split hub reports old store data", sm["queue_ok"] and any(a["id"] == "stale:store" for a in sm["attention"]))
    ok("split hub uses saved completion for the same task", HA.task(NOW, K[0])["task"]["word"] == "done")
    ok("split hub wait uses the saved completion without reading the store", W.snapshot()[0][K[0]][0] == "done")
    saved["tasks"][K[0]]["added"] = "old"
    D.set_meta(c, "store_status", saved)
    ok("an older instance does not mark a new task done", HA.task(NOW, K[0])["task"]["word"] == "pending")
    ok("split hub wait does not reach completion from an earlier generation", W.snapshot()[0][K[0]][0] == "pending")
c.close()

# Console documents. These use the same fixture and queue transaction as the CLI.
import task_detail as WF  # noqa: E402

page = HA.task(NOW, K[0], detail="1")
group = page["pipeline"]
origin = next(n for n in group["nodes"] if n["key"] == K[0])
ok("the task recovers its submitter from this queue generation", origin["origin"] == "submitted" and origin["actor"])
ok("task includes its next step without creating a queue row",
   [n["word"] for n in group["nodes"] if n["own"]] == ["pending", "planned"], group)
for n in range(13):
    events.add("demo", str(n), key=K[0], site="site-res", t=submitted + 2)
events.add("demo", "old", key=K[0], site="site-res", t=submitted - 0.01)
first = HA.activity(NOW, source="demo", key=K[0])
ok("event links use the same title as the current task", all(e["stage_title"] == origin["title"] for e in first["events"]))
second = HA.activity(NOW, source="demo", key=K[0], cursor=first["next"])
ok("scoped cursor preserves same-time events and excludes previous submissions and global data",
   len(first["events"]) == 10 and not second["next"] and first["automatic"] is None
   and [x["message"] for x in first["events"] + second["events"]] == list(map(str, reversed(range(13)))))
ok("activity events filter on task and source", any(e["key"] == K[0] and e["kind"] == "submitted"
                                                  for e in HA.activity(NOW, source="taskq", key=K[0])["events"]))
history = HA.task(NOW, K[0], detail="1")["pipeline"]["nodes"]
ok("stage history includes all retained events in order, scoped to this submission and step",
   [e["message"] for n in history if n["key"] == K[0] for e in n["schedule"] if e["source"] == "demo"]
   == list(map(str, range(13))) and not any(n.get("schedule") for n in history if n["key"] != K[0]))
c = D.connect(create=True)
with D.tx(c):
    said = dict(claimed="running", done="done", free="ready", failed="failed", stopped="stopped")
    c.executemany("INSERT INTO progress(key,added,t,state,site,data) VALUES(?,?,?,?,?,?)", [
        (*row, json.dumps(dict(word=said[row[3]]))) for row in (
            ("recent", 1, 10, "claimed", "site-res"), ("recent", 1, 15, "done", "hub"), ("recent", 1, 20, "done", "hub"),
            ("recent", 2, 40, "done", "hub"), ("repeat", 1, 1, "claimed", "site-res"), ("repeat", 1, 3, "done", "hub"),
            ("repeat", 1, 10, "free", "hub"), ("repeat", 1, 21, "done", "hub"),
            ("broke", 1, 5, "claimed", "site-res"), ("broke", 1, 8, "failed", "hub"), ("broke", 1, 9, "failed", "hub"),
            ("halted", 1, 5, "claimed", "site-res"), ("halted", 1, 6, "stopped", "hub"))])
    D.set_meta(c, "ws:/work/parent", dict(steps=[dict(key=f"work/parent@{i}", params={}, plan_id="abc") for i in range(1, 4)], needs={}))
    D.set_meta(c, "ws:/work/demo", dict(steps=[dict(key="work/demo@1", params={"name":"Run"}, plan_id="def"),
                                               dict(key="work/demo@2", params={"name":"Report"}, plan_id="def")],
                                        needs={"/work/parent": "abc"}))
times = HA.task_times(c, {k: dict(added=1, word="done") for k in ("recent", "repeat")})
ok("completion time ignores repeated done, first observation and superseded results",
   times == {"recent": (15, "site-res"), "repeat": (21, "site-res")}
   and HA.task_times(c, {"recent": dict(added=2, word="done")})["recent"] == (None, None))
ok("failed and stopped tasks get the time they ended and their last executor; running ones get none",
   HA.task_times(c, dict(broke=dict(added=1, word="failed"), halted=dict(added=1, word="stopped"),
                         recent=dict(added=1, word="running"))) == {"broke": (8, "site-res"), "halted": (6, "site-res")})

fixture.submitted(c, ("executor-fail", 1), ("flicker", 1))
for at, word in ((30, "running"), (40, "failed")):
    events.snapshot(c, [dict(key="executor-fail", added=1, state="claimed", site="site-res", data=dict(word=word))], t=at)
ok("a failure on the executor while the Hub still holds the claim gets the time its word changed",
   HA.task_times(c, {"executor-fail": dict(added=1, word="failed")}) == {"executor-fail": (40, "site-res")})
for at, word in ((30, "running"), (40, "failed"), (45, "unobserved"), (50, "failed")):
    events.snapshot(c, [dict(key="flicker", added=1, state="claimed", site="site-res", data=dict(word=word))], t=at)
ok("a brief unobserved read keeps the end time",
   HA.task_times(c, {"flicker": dict(added=1, word="failed")}) == {"flicker": (40, "site-res")})


def snapshot(at, added, word):
    task = dict(key=DONE, added=added, state="done" if word == "done" else "claimed", site="site-res", data=dict(word=word))
    return events.snapshot(c, [task], t=at)


with D.tx(c):
    c.execute("INSERT INTO progress(key,added,t,state,site,data) VALUES(?,9,49,'claimed','site-res','{\"word\":\"running\"}')", (DONE,))
fixture.submitted(c, (DONE, 10))
written = [snapshot(50, None, "sending"), snapshot(51, 9, "running"), snapshot(52, 10, "running"), snapshot(53, 9, "running"),
           snapshot(54, 10, "done")]
fixture.submitted(c, (DONE, 11))
ok("only the current submission is written: no entry time and an earlier submission are refused",
   written + [snapshot(55, 10, "done"), snapshot(56, 11, "done")] == [0, 0, 1, 0, 1, 0, 1])
runs, moves = events.runs(c, 50)
ok("a new submission cannot complete an earlier run or transfer",
   not moves and [(r["added"], r["start"], r["end"], r["cut"]) for r in runs] == [(10, 52, 54, True)]
   and events.outcomes(c, 50)[0] == [dict(t=54, key=DONE, added=10, state="done")], (runs, moves, events.outcomes(c, 50)[0]))
ok("raw progress retains older submissions while the task page reports only its own",
   [r["added"] for r in events.progress_rows(c, DONE)] == [9, 10, 10, 11]
   and [r["at"] for r in WF.progress(c, DONE, 10)] == [54, 52])
finished = next(row for row in HA.tasks(NOW, d)["tasks"] if row["key"] == DONE)
ok("the task list reads the same submission's finish time and last executor",
   (finished["finished"], finished["last_site"]) == (54, "site-res"))
recent = HA.summary(NOW, d)["recent"][0]
ok("on-demand recent completions include the same executor and the window's transition time",
   recent["key"] == DONE and recent["last_site"] == finished["last_site"] and recent["finished"] == int(since))
with D.tx(c):
    c.executemany("INSERT INTO progress(key,added,t,state,site,data) VALUES(?,?,?,?,?,?)", [
        ("work/demo@1", 7, t, s, site, json.dumps(dict(word=w))) for t, s, site, w in
        [(1, "free", None, "pending"), (2, "claimed", "site-a", "running"), (3, "free", "hub", "pending"),
         (4, "claimed", "site-b", "running"), (5, "done", "hub", "done")]])
staged, _ = WF.detail(c, "work/demo@1", {"work/demo@1": dict(added=7)}, WF.pipeline(WF.plans(c), "work/demo@1", True), lambda k: None, full=True)
ok("each own pipeline step lists its changes oldest first, with a machine only while the task is on it",
   [(x["at"], x["site"], x["word"]) for x in staged["nodes"][3]["changes"]]
   == [(1, None, "pending"), (2, "site-a", "running"), (3, None, "pending"), (4, "site-b", "running"), (5, None, "done")]
   and staged["nodes"][0]["changes"] is None)
with D.tx(c):
    for t, name, site, kind in [(101, "queue", None, "set"), (102, "queue", None, "cleared"),
                               (104, "pause", "site-b", "set"), (105, "pause", "site-a", "set"),
                               (106, "queue", None, "set"), (108, "pause", "site-a", "cleared")]:
        events.add("switch", "control", db=c, kind=kind, t=t, site=site, data=dict(name=name))
controls = WF.schedule(c, "scope@1", 100, [dict(at=100, word="pending", site=None),
                                          dict(at=103, word="running", site="site-a"), dict(at=107, word="done", site=None)])
ok("stage context shows queue controls during the wait and only its own machine's pause during execution",
   [(r["at"], r["control"], r["kind"]) for r in controls] ==
   [(101, "queue", "set"), (102, "queue", "cleared"), (105, "pause", "set")], controls)
ok("a pipeline that only follows another one continues its chain", [(n["key"], n["own"]) for n in staged["nodes"]]
   == [(f"work/parent@{i}", True) for i in (1, 2, 3)] + [(f"work/demo@{i}", True) for i in (1, 2)], staged["nodes"])
back = WF.detail(c, "work/demo@1", {"work/demo@1": dict(added=7)}, WF.pipeline(WF.plans(c), "work/demo@1", True), lambda k: dict(word="back", cause="partial"), full=False)[0]
ok("a pipeline step carries why its results are coming back", {n["cause"] for n in back["nodes"]} == {"partial"}, back)
nodes = {n["key"]: n for n in WF.pipeline(WF.plans(c), "work/demo@1", True)[0]}
ok("workspace dependencies include the required final step and the previous step",
   nodes["work/demo@1"]["deps"] == ["work/parent@3"] and nodes["work/demo@2"]["deps"] == ["work/demo@1"])


def flow(**needs):
    return {p: dict(steps=[dict(key=f"{p}@1", params={}, plan_id="v")], needs={n: "v" for n in after}) for p, after in needs.items()}


found = flow(train="", infer=("train",), score=("train", "infer"), other="", join=("score", "other"), left=("join",), right=("join",))
direct, chains = WF.lineage(found)
ok("a prerequisite of a prerequisite is not direct", direct["score"] == {"infer"} and direct["join"] == {"score", "other"})
ok("a chain ends where pipelines join or fork", {p: chains[p] for p in found} == dict(
    dict.fromkeys(("train", "infer", "score"), ("train", "infer", "score")), **{p: (p,) for p in ("other", "join", "left", "right")}), chains)
ok("each step knows its chain, its stage and how many there are", WF.stages(found, chains)["infer@1"] == ("train", 2, 3, "v"))
ok("a pipeline page has its whole chain and what comes right after it",
   [(n["key"], n["own"]) for n in WF.pipeline({f"/{p}": dict(v, needs={f"/{n}": "v" for n in v["needs"]}) for p, v in found.items()}, "join@1", True)[0]]
   == [("other@1", False), ("score@1", False), ("join@1", True), ("left@1", False), ("right@1", False)])
ok("a prerequisite submitted again since does not join the chain",
   WF.lineage(dict(flow(a="", b=("a",)), a=dict(steps=[dict(key="a@1", plan_id="new")], needs={})))[1] == {"a": ("a",), "b": ("b",)})
c = D.connect(create=True)
fixture.submitted(c, ("spent", 1))
with D.tx(c):
    c.executemany("INSERT INTO progress(key,added,t,state,site,data) VALUES(?,?,?,?,?,?)", [
        ("spent", 1, t, s, site, json.dumps(dict(word=w))) for t, s, site, w in
        [(1, "free", None, "pending"), (100, "claimed", "site-a", "running"), (160, "free", None, "pending"),
         (500, "claimed", "site-b", "running"), (530, "claimed", "site-b", "running")]])
spent = events.runtimes(c, ["spent"])["spent"]
ok("time used counts running only and says since when it still runs", spent[0] + 560 - spent[1] == 120, spent)
with D.tx(c):
    c.executemany("INSERT INTO progress(key,added,t,state,site,data) VALUES('retries',1,?,'claimed','site-a',?)",
                  [(t, json.dumps(dict(word="sending" if t % 2 else "running"))) for t in range(1, 41)])
    c.execute("""INSERT INTO progress(key,added,t,data) VALUES('retries',1,100,'{"word":"done","closed":true}')""")
changes = WF.changes(c, "retries", 1)
ok("many retries retain the first transfer and removal does not extend the final run",
   len(changes) == 41 and changes[0]["at"] == 1 and changes[-2]["until"] == 40
   and WF.changes(c, "spent", 1)[-1]["observed"] == 530)
c.close()

preview = HA.task(NOW, "work/demo@2", d)
ok("a future stage has details without a queue record", preview["task"] is None and preview["why"]["word"] == "planned")
with patch.object(SU.TS, "claim_site", return_value="site-res"):
    part = os.path.basename(P.task_log("a", "123"))
    tails = {part: ["old"], "gpu_pad_123.log": ["heartbeat"]}
    sample = dict(relay={"site-res":dict(time=NOW.timestamp(), tasks={"a":dict(claim_token="old", worker="123")},
                                        tails={"a":tails})})
    ok("a replaced claim cannot display another worker's log",
       not WF.execution(dict(key="a", claim_token="new"), {}, sample, NOW)["logs"])
    current = dict(key="a", claim_token="old")
    tails[part] = ["token=hidden", "step 3"]
    ok("task details show only the task log and redact credentials",
       WF.execution(current, {}, sample, NOW)["logs"] == {part: ["[redacted]", "step 3"]})
    del tails[part]
    ok("a GPU pad alone provides no task output", not WF.execution(current, {}, sample, NOW)["logs"])

secret = "transfer-canary-987"
fake_job(79, P.TRANSFER_STEPS["stage"], "secret/test", f"stage --token {secret}\n{secret}\nready", rc=1)
meta_path = J.path(JD, 79, "meta")
J.write_json(meta_path, dict(J.read_json(meta_path), cmd="stage --token "+secret, claim_token=secret))
page = HA.jobs_page(NOW, JD)
private = HA.job_page(NOW, "79", HA.displayed_job(JD, 79)[1], JD)
ok("historical assignment credentials are absent from both the Web list and job log",
   secret not in json.dumps([page, private]) and private["log"].endswith("ready"))
fake_job(80, P.ENV_BUILD, "site-res", "password=hidden\nready\n", rc=0)
with patch("hubstate.view_sites", side_effect=AssertionError("jobs should not read executor state")):
    ok("the jobs index no longer duplicates machine details", "executors" not in HA.jobs_page(NOW, JD))
build = next(j for j in HA.jobs_page(NOW, JD)["jobs"] if j["id"] == 80)
ok("environment jobs omit commands and are not misidentified as tasks",
   build["step"] == P.ENV_BUILD and "cmd" not in build and build["key"] is None)
ok("job logs honor record identity and redact credentials",
   HA.job_page(NOW, "80", build["record"], JD)["log"] == "[redacted]\nready")
try:
    HA.job_page(NOW, "80", "a"*24, JD)
except HA.Refused as exc:
    ok("replaced job records are refused", exc.kind == "not_found")
else:
    ok("replaced job records are refused", False)

fixture.finish()

#!/usr/bin/env python3
"""Worker demand (refill.demand): one match of an executor's queue against its worker templates for resident and Slurm plans, the
hardware a type proves (capacity), what plan says when no worker matches or none can start, and the refusals workers report."""
import os
import sys
from datetime import datetime, timezone
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from testdata import fixture  # noqa: E402

fixture.use()
import refill  # noqa: E402
import mtab as M  # noqa: E402
import proto  # noqa: E402
import resident as RS  # noqa: E402
import slurm as SL  # noqa: E402
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
import hubapi as HA  # noqa: E402

ok = fixture.ok
RES, SLU = "site-res", "site-slurm"


def row(key, **sp):
    return dict(key=key, state=proto.S_FREE, spec=dict(dict(device="gpu"), **sp))


def rs_of(*tasks, **kw):
    return dict(dict(jobs=[], taskq=dict(tasks=list(tasks))), **kw)


def counts(text):
    return lambda cmd: (0, text) if "sacctmgr" in cmd else (0, "")


def res_plan(rs, capacity=None):
    return RS.plan(RES, rs, counts(""), drains={}, demand=refill.demand(RES, rs, capacity=capacity))


def slurm_plan(rs, text="QOS|long|10|0"):
    return SL.plan(SLU, rs, counts(text), drains={}, demand=refill.demand(SLU, rs))


one = rs_of(row("a/0"))
d = refill.demand(RES, one)
ok("one task keeps one identity and matches every worker of its device", d.waiting == dict(gpu1=["a/0"], gpu0=["a/0"]) and not d.refused, d)
subs, why, _ = res_plan(one)
ok("F resident: one waiting task puts both GPU workers in the plan", sorted(w["name"] for w in subs) == ["gpu0", "gpu1"], (subs, why))
ok("F Slurm: one waiting task fills the QOS up to its limit minus the reserve", slurm_plan(one)[0] == [("long", "3-00:00:00", 6, "gpu")])

big = rs_of(row("b/0", res=dict(gpu_mem=48)))
ok("G: without proven card memory a 48 GB task stays a candidate on both resident workers and Slurm",
   sorted(refill.demand(RES, big).waiting) == ["gpu0", "gpu1"] and slurm_plan(big)[0])
cards = dict(resources=dict(gpus=[dict(index=0, total=24576), dict(index=1, total=24576)]))
cap = RS.capacity(RES, dict(big, **cards))
ok("resident capacity reads fixed card memory from the report", cap == dict(gpu1=dict(gpu_mem=24), gpu0=dict(gpu_mem=24)), cap)
subs, why, _ = res_plan(dict(big, **cards), cap)
ok("G resident: proven 24 GB cards exclude the task early and the reason names it",
   not subs and "1 staged task need more memory than one slot of site-res-gpu1" in why, why)
ok("G: a card without a total proves nothing", RS.capacity(RES, dict(resources=dict(gpus=[dict(index=0, total=None)]))) == {})
site = refill.Site(RES, {"gpu": 2}, capacity=cap)
why = site.check(big["taskq"]["tasks"][0], ["gpu1", "gpu0"], set(), None, None, None)
ok("G: dispatch refuses the same task on that executor for its limits", why and why.reason["code"] == "limits", why)
ok("G Slurm: one node's model is no proof, no capacity", refill.capacity(SLU, dict(big, **cards)) == {})
sp = big["taskq"]["tasks"][0]["spec"]
workers, rejected = refill.static_options(sp, {}, capacity={RES: cap})
ok("G: the pass's eligibility answer with proven capacity rejects that executor and keeps the others",
   RES in rejected and rejected[RES].reason["code"] == "limits" and SLU in workers and RES in refill.static_options(sp, {})[0], rejected)

ws = rs_of(row("c/0", env="missing"))
subs, why, _ = res_plan(ws)
ok("tasks present but no worker started: plan names the most common refusal and its count",
   not subs and "1 staged task need an environment missing on site-res-gpu1" in why, why)
subs, why, _ = slurm_plan(ws)
ok("tasks present on Slurm but none it can claim: no jobs, the reason names it", not subs and "need an environment missing" in why, why)

running = rs_of(dict(row("d/0"), state=proto.S_CLAIMED, worker="7"))
ok("queueing ahead: a running task gives successor demand, so Slurm queues jobs", slurm_plan(running)[0])
ok("queueing ahead: a resident worker is not started for a task already running", not res_plan(running)[0])

subs, why, alerts = SL.plan(SLU, one, lambda cmd: (255, "boom"), drains={}, demand=refill.demand(SLU, one))
ok("a failed count probe submits nothing and raises the problem", not subs and "cannot read" in why and alerts, why)

with patch.dict(M.MACHINES[SLU]["jobs"]["gpu"]):
    del M.MACHINES[SLU]["jobs"]["gpu"]["qos"]
    ok("L: without qos the Slurm worker template still matches", refill.demand(SLU, one).waiting == dict(gpu=["a/0"]))
    subs, why, alerts = slurm_plan(one)
    ok("L: without any worker report read the source is unknown, no problem", not subs and "unknown" in why and not alerts, why)
    subs, why, alerts = slurm_plan(dict(one, worker_usage=[dict(worker="1")]))
    ok("L: a worker started elsewhere is counted, no problem", "1 worker started elsewhere reports here" in why and not alerts, why)
    subs, why, alerts = slurm_plan(dict(one, worker_usage=[]))
    ok("L: tasks wait, no worker reports and none starts automatically: said and raised", "started by hand" in why and alerts, why)
    ok("L: nothing waiting and no worker: said, not raised", not slurm_plan(dict(rs_of(), worker_usage=[]))[2])
    subs, why, alerts = SL.plan(SLU, dict(one, worker_usage=[]), counts(""), drains={SLU: dict(why="maintenance", until=None)},
                                demand=refill.demand(SLU, one))
    ok("L: a drained executor says it is drained, with no hand-start statement and no problem",
       not subs and why.startswith("drained") and "by hand" not in why and not alerts, why)
    refusing = dict(one, worker_usage=[], taskq=dict(tasks=one["taskq"]["tasks"], paused=True))
    subs, why, alerts = slurm_plan(refusing)
    ok("L: a queue refusing claims says so first, with no problem", "refuses claims" in why and not alerts, why)
with patch.dict(M.MACHINES[RES], workers=[dict(gpu="0")]):
    ok("L resident: the same match and the usual start", [w["name"] for w in res_plan(one)[0]] == ["gpu0"])

paused = rs_of(row("a/0"), taskq=dict(tasks=[row("a/0")], paused=True))
d = refill.demand(SLU, paused)
ok("a queue refusing claims gives no demand, and plan says so", d.refusing and not d.waiting and "refuses claims" in slurm_plan(paused)[1])

now = datetime.fromtimestamp(1000, timezone.utc)
old = HA.worker_stats(RES, dict(time=1000, worker_usage=[dict(worker="site-res-gpu0", sampled=1000)]), now)
new = HA.worker_stats(RES, dict(time=1000, worker_usage=[dict(worker="site-res-gpu0", sampled=1000, refused={}, idle_since=900)]), now)
ok("an old report without the fields shows them as unknown; a new one passes them on",
   old and old[0]["refused"] is None and old[0]["idle_since"] is None and new[0]["refused"] == {} and new[0]["idle_since"] == 900,
   (old, new))
fixture.finish()

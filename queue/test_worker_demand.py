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
    cap = refill.capacity(RES, rs) if capacity is None else capacity
    return RS.plan(RES, rs, counts(""), demand=refill.demand(RES, rs, capacity=cap, drains={}))


def slurm_plan(rs, text="QOS|long|10|0"):
    return SL.plan(SLU, rs, counts(text), demand=refill.demand(SLU, rs, drains={}, capacity=refill.capacity(SLU, rs)))


one = rs_of(row("a/0"))
d = refill.demand(RES, one, drains={})
ok("one task keeps one identity and matches every worker of its device", d.waiting == dict(gpu1=["a/0"], gpu0=["a/0"]) and not d.refused, d)
subs, why, _ = res_plan(one)
ok("F resident: one waiting task puts both GPU workers in the plan", sorted(w["name"] for w in subs) == ["gpu0", "gpu1"], (subs, why))
ok("F Slurm: one waiting task fills the QOS up to its limit minus the reserve", slurm_plan(one)[0] == [("long", "3-00:00:00", 6, "gpu")])

big = rs_of(row("b/0", res=dict(gpu_mem=48)))
ok("G: without proven card memory a 48 GB task stays a candidate on both resident workers and Slurm",
   sorted(refill.demand(RES, big, drains={}).waiting) == ["gpu0", "gpu1"] and slurm_plan(big)[0])
cards = dict(cards=[dict(index=0, total=24576), dict(index=1, total=24576)])
cap = RS.capacity(RES, dict(big, **cards))
ok("resident capacity reads fixed card memory from the report", cap == dict(gpu1=dict(gpu_mem=24), gpu0=dict(gpu_mem=24)), cap)
subs, why, _ = res_plan(dict(big, **cards), cap)
ok("G resident: proven 24 GB cards exclude the task early and the reason names it",
   not subs and "1 staged task need more memory than one slot of site-res-gpu1" in why, why)
ok("G: a card without a total proves nothing", RS.capacity(RES, dict(cards=[dict(index=0, total=None)])) == {})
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

subs, why, alerts = SL.plan(SLU, one, lambda cmd: (255, "boom"), demand=refill.demand(SLU, one, drains={}))
ok("a failed count probe submits nothing and raises the problem", not subs and "cannot read" in why and alerts, why)

with patch.dict(M.MACHINES[SLU]["jobs"]["gpu"]):
    del M.MACHINES[SLU]["jobs"]["gpu"]["qos"]
    ok("L: without qos the Slurm worker template still matches", refill.demand(SLU, one, drains={}).waiting == dict(gpu=["a/0"]))
    subs, why, alerts = slurm_plan(one)
    ok("L: without any worker report read the source is unknown, no problem", not subs and "unknown" in why and not alerts, why)
    subs, why, alerts = slurm_plan(dict(one, worker_usage=[dict(worker="1")]))
    ok("L: a worker started elsewhere is counted, no problem", "1 worker started elsewhere reports here" in why and not alerts, why)
    subs, why, alerts = slurm_plan(dict(one, worker_usage=[]))
    ok("L: tasks wait, no worker reports and none starts automatically: said and raised", "started by hand" in why and alerts, why)
    ok("L: nothing waiting and no worker: said, not raised", not slurm_plan(dict(rs_of(), worker_usage=[]))[2])
    subs, why, alerts = SL.plan(SLU, dict(one, worker_usage=[]), counts(""), demand=refill.demand(SLU, one, drains={SLU: dict(why="maintenance", until=None)}))
    ok("L: a drained executor says it is drained, with no hand-start statement and no problem",
       not subs and why.startswith("drained") and "by hand" not in why and not alerts, why)
    refusing = dict(one, worker_usage=[], taskq=dict(tasks=one["taskq"]["tasks"], paused=True))
    subs, why, alerts = slurm_plan(refusing)
    ok("L: a queue refusing claims says so first, with no problem", "refuses claims" in why and not alerts, why)
with patch.dict(M.MACHINES[RES], workers=[dict(gpu="0")]):
    ok("L resident: the same match and the usual start", [w["name"] for w in res_plan(one)[0]] == ["gpu0"])

paused = rs_of(row("a/0"), taskq=dict(tasks=[row("a/0")], paused=True))
d = refill.demand(SLU, paused, drains={})
ok("a queue refusing claims gives no demand, and plan says so", d.refusing and not d.waiting and "refuses claims" in slurm_plan(paused)[1])

T = 10000
needs = rs_of(row("m/0", res=dict(mem="64G")), row("p/0"), now=T)


def refusing_report(worker, sampled=T, since=T - 600, code="unproven", scanned=None, **kw):
    return dict(worker=worker, sampled=sampled, scanned=sampled if scanned is None else scanned, idle_since=since,
                refused=dict(code=code, n=1), **kw)


stuck = dict(needs, worker_usage=[refusing_report("site-res-gpu0")])
d = refill.demand(RES, stuck, drains={}, capacity=refill.capacity(RES, stuck))
ok("unproven feedback: a worker that keeps refusing as unproven gets no demand for tasks needing proof; others still match",
   d.waiting == dict(gpu1=["m/0", "p/0"], gpu0=["p/0"]) and d.refused == dict(gpu0=dict(unproven=1)), d)
m64 = needs["taskq"]["tasks"][0]["spec"]
ok("unproven feedback: one stalled worker of two leaves the executor eligible on the other",
   refill.static_options(m64, {}, capacity={RES: refill.capacity(RES, stuck)})[0].get(RES) == ["gpu1"])
both = dict(needs, worker_usage=[refusing_report("site-res-gpu0"), refusing_report("site-res-gpu1")])
workers, rejected = refill.static_options(m64, {}, capacity={RES: refill.capacity(RES, both)})
ok("unproven feedback: when every worker of its device stalls, placement itself excludes the executor for that task and says it is unproven",
   RES not in workers and rejected[RES].reason["code"] == "limits" and "not proven" in str(rejected[RES])
   and RES in refill.static_options(needs["taskq"]["tasks"][1]["spec"], {}, capacity={RES: refill.capacity(RES, both)})[0], rejected)

vram16, ram64 = dict(device="gpu", res=dict(gpu_mem=16)), dict(device="gpu", res=dict(mem="64G"))
gpu0 = next(w for w in M.workers(RES, "gpu") if w["name"] == "gpu0")
card24 = [dict(index="0", total=24576), dict(index="1", total=24576)]
ram_unknown = dict(needs, cards=card24, worker_usage=[refusing_report("site-res-gpu0", gpus="0", gpu_total=24576)])
cap = refill.capacity(RES, ram_unknown).get("gpu0")
ok("unproven feedback: RAM unknown but card capacity known: a 16 GB VRAM task still fits, a 64G RAM task is unproven",
   refill.worker_fit(gpu0, vram16, cap) == (True, []) and refill.worker_fit(gpu0, ram64, cap) == (False, [("mem", 65536, None)]), cap)
ok("unproven feedback: the hub's own card reading keeps VRAM proven even when the report names no card total",
   refill.worker_fit(gpu0, vram16, refill.capacity(RES, dict(ram_unknown, worker_usage=[refusing_report("site-res-gpu0", gpus="0")])).get("gpu0"))[0])
only_vram = dict(needs, worker_usage=[refusing_report("4711", gpus=["0"], mem_limit=32768)])
slu = next(w for w in M.workers(SLU, "gpu"))
cap = refill.capacity(SLU, only_vram).get(slu["name"])
ok("unproven feedback: a report proving RAM but no card marks only VRAM unknown",
   refill.worker_fit(slu, dict(device="gpu", res=dict(mem="16G")), cap)[0] and not refill.worker_fit(slu, vram16, cap)[0], cap)
stale_scan = dict(ram_unknown, worker_usage=[refusing_report("site-res-gpu0", gpus="0", scanned=T - proto.WORKER_USAGE_FRESH - 60)])
ok("unproven feedback: a fresh report whose claim scan is older than a fresh report proves no stall",
   not refill.unproven_stalls(RES, stale_scan) and refill.worker_fit(gpu0, ram64, refill.capacity(RES, stale_scan).get("gpu0"))[0])
ok("unproven feedback: a report without a scan time proves no stall",
   not refill.unproven_stalls(RES, dict(ram_unknown, worker_usage=[dict(refusing_report("site-res-gpu0"), scanned=None)])))
ok("unproven feedback: refusing for less than a report interval up to the scan proves no stall",
   not refill.unproven_stalls(RES, dict(ram_unknown, worker_usage=[refusing_report("site-res-gpu0", scanned=T - 590)])))
with patch.dict(M.MACHINES[RES], workers=[dict(gpu="1"), dict(gpu="0"), dict(cpus=8)]):
    small = dict(ram_unknown, cards=[dict(index="0", total=12288), dict(index="1", total=24576)])
    cap = refill.capacity(RES, small).get("gpu0")
    ok("unproven feedback: after a card change the new card's reading decides: too small is a shortfall, not unknown",
       refill.worker_fit(gpu0, vram16, cap) == (False, [("gpu_mem", 16, 12)]), cap)
ok("unproven feedback: once the worker exits (its report removed) nothing is unproven any more",
   "unproven" not in refill.capacity(RES, dict(ram_unknown, worker_usage=[])).get("gpu0", {}))


def measured(worker, mem=32768, **kw):
    return dict(dict(worker=worker, sampled=T, scanned=T, idle_since=T - 600, refused=dict(code="limits", n=1), mem_limit=mem), **kw)


short = dict(needs, worker_usage=[measured("site-res-gpu1"), measured("site-res-gpu0")])
cap = refill.capacity(RES, short)
ok("measured memory: a fresh report whose claim scan ran proves each resident worker's RAM",
   cap.get("gpu1", {}).get("mem") == 32768 and cap.get("gpu0", {}).get("mem") == 32768, cap)
workers, rejected = refill.static_options(m64, {}, capacity={RES: cap})
ok("measured memory: a 64G task on a 32 GB executor without mem in the machine table is excluded by placement, naming the measured figure",
   RES not in workers and "mem needs 65536 MB memory, only 32768" in str(rejected[RES]) and SLU in workers, rejected)
ok("measured memory: the same judgement counts no free slot for it (movers) and the worker shows the limits refusal",
   not any(refill.worker_fit(w, m64, cap.get(w["name"]))[0] for w in M.workers(RES, "gpu")))
d = refill.demand(RES, short, drains={}, capacity=cap)
ok("measured memory: no worker demand for it; a small task still matches",
   d.waiting == dict(gpu1=["p/0"], gpu0=["p/0"]) and d.refused == dict(gpu1=dict(limits=1), gpu0=dict(limits=1)), d)
for label, reports in (("a stale report", [measured("site-res-gpu1", sampled=T - proto.WORKER_USAGE_FRESH - 1)]),
                       ("a report whose scan result is unknown", [measured("site-res-gpu1", refused=None)]),
                       ("a future report", [measured("site-res-gpu1", sampled=T+1)]),
                       ("an unscanned sample", [measured("site-res-gpu1", scanned=None)]),
                       ("GPU log alone", [dict(worker="site-res-gpu1", sampled=T, gpu_total=16000)]),
                       ("a report without RAM", [measured("site-res-gpu1", mem=None)])):
    ok(f"measured memory: {label} proves nothing", "mem" not in refill.capacity(RES, dict(needs, worker_usage=reports)).get("gpu1", {}), label)
ok("measured memory: without the executor's clock nothing is inferred",
   refill.capacity(RES, dict(short, now=None)) == {})
one_short = dict(needs, worker_usage=[measured("site-res-gpu1")])
ok("measured memory: a worker whose report proves nothing keeps the executor eligible",
   refill.static_options(m64, {}, capacity={RES: refill.capacity(RES, one_short)})[0].get(RES) == ["gpu0"])
ok("measured memory: Slurm jobs prove no RAM for the next job", "mem" not in str(refill.capacity(SLU, dict(needs, worker_usage=[measured("4711", gpus=["0"])]))))
slurm_stuck = dict(needs, worker_usage=[refusing_report("4711", gpus=["0"])])
only = rs_of(row("m/0", res=dict(mem="64G")), now=T)
subs, why, _ = slurm_plan(dict(only, worker_usage=slurm_stuck["worker_usage"]))
ok("unproven feedback: Slurm submits no worker job for that task shape and plan names the reason",
   not subs and "1 staged task need memory not yet proven on site-slurm-gpu" in why, why)
for label, report in (("an old report", refusing_report("4711", sampled=T - proto.WORKER_USAGE_FRESH - 1, gpus=["0"])),
                      ("one fresh refusal", refusing_report("4711", since=T - 1, gpus=["0"])),
                      ("another refusal", refusing_report("4711", code="env", gpus=["0"]))):
    ok(f"unproven feedback: {label} does not stop worker starts", slurm_plan(dict(only, worker_usage=[report]))[0], label)
known = dict(only, squeue=[["4711", "late-plover", "RUNNING", "1:00", "long", "n1"]], worker_usage=[refusing_report("4711")])
with patch("slurm.worker_job", return_value=True):
    subs, why, _ = slurm_plan(known)
    stalled = refill.unproven_stalls(SLU, known)
ok("unproven feedback: a Slurm report from a worker job the hub reads in squeue counts for the template that job runs, even "
   "without visible GPUs", stalled == {next(w["name"] for w in M.workers(SLU, "gpu")): {"mem", "gpu_mem"}} and not subs, (stalled, why))
ok("unproven feedback: without the executor's clock nothing is inferred",
   refill.demand(SLU, dict(only, now=None, worker_usage=slurm_stuck["worker_usage"]), drains={}).waiting == dict(gpu=["m/0"]))

drains = {f"{RES}/gpu1": dict(why="offline", until=None, value="on")}
d = refill.demand(RES, one, drains=drains)
subs, why, _ = RS.plan(RES, one, counts(""), demand=d)
ok("partial drain: demand closes the drained worker, plan starts the other and says why",
   d.closed == dict(gpu1="offline") and "gpu1" not in d.waiting and [w["name"] for w in subs] == ["gpu0"]
   and "site-res-gpu1 is drained (offline)" in why, (d, why))
live = dict(one, jobs=[dict(name="site-res-gpu1", state="running")])
subs, why, _ = RS.plan(RES, live, counts(""), demand=refill.demand(RES, live, drains=drains))
ok("case 7 in plan: a drained worker whose process still runs is reported drained, not running", "site-res-gpu1 is drained" in why, why)
every = {RES: dict(why="maintenance", until=None, value="on")}
subs, why, _ = RS.plan(RES, one, counts(""), demand=refill.demand(RES, one, drains=every))
ok("all workers drained: nothing starts, plan says drained", not subs and why.startswith("drained (maintenance"), why)
zero = slurm_plan(one, "QOS|long|0|0")
ok("Slurm with zero quota: no worker job, plan says the QOS is full", not zero[0] and "full" in zero[1], zero)

now = datetime.fromtimestamp(1000, timezone.utc)
old = HA.worker_stats(RES, dict(time=1000, worker_usage=[dict(worker="site-res-gpu0", sampled=1000)]), now)
new = HA.worker_stats(RES, dict(time=1000, worker_usage=[dict(worker="site-res-gpu0", sampled=1000, refused={}, idle_since=900)]), now)
ok("an old report without the fields shows them as unknown; a new one passes them on",
   old and old[0]["refused"] is None and old[0]["idle_since"] is None and new[0]["refused"] == {} and new[0]["idle_since"] == 900,
   (old, new))
fixture.finish()

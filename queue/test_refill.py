#!/usr/bin/env python3
"""Tests for refill.py: sending tasks (choose: pick an executor by capacity; holders, progress, mount budgets), using fake
queue state and contacting no machine.

    python3 queue/test_refill.py
"""
import os
import sys
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
os.environ["TASKQ_LAST"] = os.path.join(fixture.tmpdir(), "last")
import refill as R  # noqa: E402
import budget  # noqa: E402
from reasons import summary  # noqa: E402

D = fixture.tmpdir()


ok = fixture.ok


def tq(key, nice, order, state="free", worker=None, skipped_by=()):
    return dict(key=key, nice=nice, order=order, state=state, worker=worker, kind="-", host=worker, skipped_by=list(skipped_by))


# ---------------- sending tasks: choose ----------------
def site(name, room, idle=None, staging=False, **kw):
    """room: free ready slots per kind; idle: copies already waiting there that the executor could hand back."""
    kw.setdefault("envs", ("base", "stats"))
    kw.setdefault("root", ((name, "cap"), 1000.0))
    idle = idle or {}
    slots = {kind: R.Ready(kind, n + len(idle.get(kind, ())), waiting=[x["key"] for x in idle.get(kind, ())],
                           retractable=[dict(x, order=x.get("order", i), hold=x.get("hold", False))
                                        for i, x in enumerate(idle.get(kind, ()))])
             for kind, n in room.items()}
    if staging:
        kw["writers"] = [dict(code="staging", key="other/staging", site=name)]
    return R.Site(name, slots, **kw)


def cand(where, key, op="rresume", inputs=None):
    from relay_flow import Candidate
    return Candidate(where, inputs, op=op, key=key)


def ctq(key, nice=50, order=1, to=None, **sp):
    t = dict(tq(key, nice, order, skipped_by=sp.pop("skipped_by", ())), spec=dict(dict(key=key, env="base", device="gpu"), **sp))
    return dict(t, to=to) if to else t


def pick(tasks, sites, **kw):
    ordered = sorted(tasks, key=lambda t: R.priority(t, kw.get("held", {})))
    moved = {t["key"]: dict(to=t["to"], restart=False) for t in tasks if t.get("to")}
    if moved:
        kw["only"] = {**moved, **kw.get("only", {})}
    if "admissions" in kw:
        kw["candidates"] = {k: cand(n, k) for k, n in kw.pop("admissions").items()}
    res = R.choose(ordered, {s.name: s for s in sites}, **kw)
    assert list(res) == [t["key"] for t in ordered]
    return {k: d["site"] for k, d in res.items() if d["op"] == "take"}, res


def options(sp):
    return list(R.static_options(sp)[0])


ok("places: a step with no entry = executors with this worker kind, in machine-table order", options(dict(device="gpu")) == ["site-res", "site-slurm", "site-slurm2"] and not options({}))
ok("places: CPU-only goes only to executors with CPU workers", options(dict(device="cpu")) == ["site-res"])
ok("places: a table step, or a step not in the tables = any executor with this worker kind",
   options(dict(step="eval", device="gpu")) == options(dict(step="nosuch", device="gpu")) == ["site-res", "site-slurm", "site-slurm2"])
four = [ctq(f"c/{i}", order=i) for i in range(4)]
got, res = pick(four, [site("site-res", dict(gpu=2)), site("site-slurm", dict(gpu=1)), site("site-slurm2", dict(gpu=1))])
ok("two or three can take it: split by free slots (fill the preferred one first, then the next)",
   got == {"c/0": "site-res", "c/1": "site-res", "c/2": "site-slurm", "c/3": "site-slurm2"} and all(d["op"] == "take" for d in res.values()))
got, res = pick([ctq("c/0", order=0), ctq("c/1", order=1, out_gb="big"), ctq("c/2", order=2)], [site("site-res", dict(gpu=3))])
ok("one task's bad spec (out_gb='big') or a raising plugin: only that task is not sent (errors), the others are",
   got == {"c/0": "site-res", "c/2": "site-res"} and res["c/1"]["op"] == "error" and "ValueError" in summary(res["c/1"]))
got, res = pick(four, [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1)), site("site-slurm2", dict(gpu=0))])
ok("all full: report each site's reason", len(got) == 2 and all(res[k]["kind"] == "full" for k in ("c/2", "c/3"))
   and [(n, r["code"]) for n, r in res["c/2"]["by_site"]] == [(n, "full") for n in ("site-res", "site-slurm", "site-slurm2")]
   and dict(res["c/2"]["by_site"])["site-res"] == dict(code="full", device="gpu", occupied=1, limit=1, yields=None)
   and res["c/2"]["targets"] == ["site-res", "site-slurm", "site-slurm2"]
   and "site-res: full: 1/1 gpu ready slots taken" in summary(res["c/2"]))
with patch.object(R, "eligible", wraps=R.eligible) as check:
    pending = [ctq(f"x/{i}", res=dict(mem="1G"), inputs=[f"x/{i}"]) for i in range(12)]
    got, res = pick(pending + [ctq("different", res=dict(mem="1G"), env="missing")], [site("site-res", dict(gpu=0))])
    ok("same requests reuse static eligibility per pass, different requirements are still checked",
       check.call_count == 2 * len(R.M.executors()) and res["different"]["kind"] == "env"
       and all("site-res: full" in summary(res[t["key"]]) for t in pending), (check.call_count, res["different"]))
got, res = pick([ctq("s/1", skipped_by=["site-res"])], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))])
ok("skipped by one: send to another that can take it", got == {"s/1": "site-slurm"})
got, res = pick([ctq("s/2", skipped_by=["site-res", "site-slurm", "site-slurm2"])], [site("site-res", dict(gpu=1))])
ok("every candidate skipped it: not sent, recorded as skipped (relay alerts)", got == {} and res["s/2"]["kind"] == "skipped")
ts = [ctq("h/1", order=2), ctq("h/2", order=1)]
got, res = pick(ts, [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], held={"h/1": ["site-slurm"]})
ok("half-done: only to the executor with progress, first within its nice", got == {"h/1": "site-slurm", "h/2": "site-res"})
got, res = pick([ctq("h/3")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=0))], held={"h/3": ["site-slurm"]})
ok("half-done, that executor full: wait for it, do not start over elsewhere", got == {} and "site-slurm: full" in summary(res["h/3"]))
got, res = pick([ctq("h/4")], [site("site-res", dict(gpu=1))], held={"h/4": ["site-slurm"]})
ok("an offline holder keeps the task", not got and res["h/4"]["kind"] == "unavailable" and "site-slurm" in summary(res["h/4"]))
got, res = pick([ctq("h/5", skipped_by=["site-res"])], [site("site-res", dict(gpu=1))], held={"h/5": ["site-res"]})
ok("the only executor with progress skipped it", not got and res["h/5"]["kind"] == "skipped"
   and res["h/5"]["by_site"] == [("site-res", dict(code="skipped"))])
got, res = pick([ctq("h/6", skipped_by=["site-res"])], [site("site-res", dict(gpu=1))])
ok("an unobserved alternative prevents an all-skipped alert", not got and res["h/6"]["kind"] == "unavailable")
got, _ = pick([ctq("o/1")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], only={"o/1": dict(to="site-slurm", restart=False)})
ok("only (taskq move): sent only to that executor, whatever the preference", got == {"o/1": "site-slurm"})
got, res = pick([ctq("o/2")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=0))], only={"o/2": dict(to="site-slurm", restart=False)})
ok("only, that executor full: waits for it", got == {} and "site-slurm: full" in summary(res["o/2"]))
def three():
    return [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=2)), site("site-slurm2", dict(gpu=1))]


got, res = pick([ctq("o/3", res=dict(mem="100G"))], [site("site-slurm2", dict(gpu=1))], only={"o/3": dict(to="site-slurm2", restart=False)})
ok("only, an executor that cannot fit it: not sent, say so", got == {} and summary(res["o/3"]).startswith("moved to site-slurm2, which cannot take it"))
got, _ = pick([ctq("o/4")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], held={},
              only={"o/4": dict(to="site-res", restart=True)})
ok("only with restart: progress elsewhere does not tie it", got == {"o/4": "site-res"})
got, res = pick([ctq("o/5")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], held={"o/5": ["site-slurm"]},
                only={"o/5": dict(to="site-res", restart=False)})
ok("only without restart, half-done elsewhere: a placement conflict", not got and res["o/5"]["kind"] == "progress")
with patch("mounted.export", side_effect=OSError("absent mount")) as read:
    got, res = pick([ctq("i/2", plan_id="p")], three())
    ok("missing mount blocks all destinations after a single inventory scan",
       not got and read.call_count == 1 and res["i/2"]["kind"] == "input" and "absent mount" in summary(res["i/2"]))
got, res = pick([ctq("m/a", res=dict(mem="100G")), ctq("m/b", res=dict(mem="60G"))], [site("site-slurm2", dict(gpu=1))])
ok("memory limit applies before reserving a ready slot", got == {"m/b": "site-slurm2"} and res["m/a"]["op"] == "wait")
limits = R.eligible("site-slurm2", dict(device="gpu", res=dict(mem="100G")))[1]
ok("per-worker constraints have numeric limits, independent of CLI wording",
   limits.reason == dict(code="limits", workers={"gpu": [("mem", 102400, 61440)]}) and str(limits) == "gpu: mem needs 102400 MB memory, only 61440")
ok("Slurm caps apply per slot", not R.worker_fit(dict(kind="gpu", slots=2, cpus=30, mem="60G"), dict(res=dict(mem="32G")))[0]
   and R.worker_fit(dict(kind="gpu", slots=2, cpus=30, mem="60G"), dict(res=dict(mem="30G")))[0])

# space: after inputs + outputs (out_gb, default proto.OUT_GB) at least keep remains; executors on one disk share the budget
disk = (("fake", "dev1"), 50.0)
with patch("mounted.export", return_value=(20e9, {})):
    got, res = pick([ctq("g/1", plan_id="p"), ctq("g/2", order=2, plan_id="p")],
                    [site(n, dict(gpu=5), root=disk, keep=15) for n in ("site-res", "site-slurm", "site-slurm2")])
    ok("space: the first fits (50-20-10>=15), the second waits on its shared disk",
       got == {"g/1": "site-res"} and "no room" in summary(res["g/2"])
       and "site-slurm: no room" in summary(res["g/2"]) and res["g/2"]["kind"] == "disk")
    got, _ = pick([ctq("g/3", plan_id="p", out_gb=1)], [site("site-res", dict(gpu=1), root=(("a", 1), 30.0), keep=5)])
    ok("space: the spec's out_gb is used when set", got == {"g/3": "site-res"})
    got, res = pick([ctq("g/4", plan_id="p", out_gb=1)], [site("site-res", dict(gpu=1), root=(("a", 1), 25.0), keep=5)])
    ok("space: inputs and outputs are both charged to the root (25-20-1 < 5)", got == {} and "no room" in summary(res["g/4"]))
    got, res = pick([ctq("g/5", plan_id="p", to="site-res")], [site("site-res", dict(gpu=1), root=(("a", 1), 30.0), keep=15, busy=True)])
    ok("space: an executor holding tasks of its own gets the space back when they finish, so too little space is a wait, not noroom",
       got == {} and "no room" in summary(res["g/5"]) and res["g/5"]["kind"] == "disk")
got, res = pick([ctq("z/1", to="site-res")], [site("site-res", dict(gpu=1), root=(("a", 1), 20.0), keep=15)])
ok("a permanent shortage on every possible site reports noroom",
   not got and res["z/1"]["kind"] == "noroom" and summary(res["z/1"]).startswith("site-res: no room (after "))
got, res = pick([ctq("z/2")], [site("site-res", dict(gpu=1), root=(("a", 1), 20.0), keep=15)])
ok("an offline alternative prevents an all-sites disk alarm",
   not got and res["z/2"]["kind"] == "mixed" and "site-slurm: unavailable" in summary(res["z/2"]))
idle = {"gpu": [dict(key="old/1", nice=100, out=10.0), dict(key="old/2", nice=100, out=10.0)]}
got, res = pick([ctq("free")], [site("site-res", dict(gpu=0), idle=idle), site("site-slurm", dict(gpu=1))])
ok("a free slot wins over a full site",
   res["free"] == dict(op="take", site="site-slurm", targets=res["free"]["targets"]) and "site-res" in res["free"]["targets"], res)
sp_ = site("site-res", dict(gpu=0), idle=idle)
got, res = pick([ctq("w/3", nice=80), ctq("w/1", nice=50), ctq("w/2", nice=50, order=2)], [sp_])
ok("more urgent tasks displace less urgent waiting copies, one each, newest first, and wait for the freed slot",
   not got and [(t["key"], t["by"]) for t in sp_.slots["gpu"].excess] == [("old/2", "w/1"), ("old/1", "w/2")]
   and res["w/1"]["kind"] == "displacing" and "displacing old/2 on site-res" in summary(res["w/1"])
   and "site-res: full" in summary(res["w/3"]), res)
sp_ = site("site-res", dict(gpu=0), idle={"gpu": [dict(key="same/1", nice=50)]})
got, res = pick([ctq("same/2", nice=50)], [sp_])
ok("equal nice never displaces", not got and not sp_.slots["gpu"].excess and "site-res: full" in summary(res["same/2"]))
sp_ = site("site-res", dict(gpu=0), idle={"gpu": [dict(key="low/1", nice=90)]})
got, res = pick([ctq("hi/1", nice=10), ctq("hi/2", nice=20, order=2)], [sp_, site("site-slurm", dict(gpu=1))])
ok("a free slot elsewhere is taken before displacing anything", got == {"hi/1": "site-slurm"}
   and [t["by"] for t in sp_.slots["gpu"].excess] == ["hi/2"])
sp_ = site("site-res", dict(gpu=0), idle={"gpu": [dict(key="low/2", nice=90)]})
with patch("mounted.export", return_value=(10e9, {})):
    got, res = pick([ctq("hi/3", nice=10, plan_id="p")], [site("site-res", dict(gpu=0), idle={"gpu": [dict(key="low/2", nice=90)]},
                                                         root=(("a", 1), 20.0), keep=15)])
ok("no displacement when the task could not fit on the disk anyway", res["hi/3"]["kind"] != "displacing", res)
sp_ = site("site-res", dict(gpu=0), idle={"gpu": [dict(key="low/3", nice=90, out=0)]})
disk = budget.disks([sp_])[sp_.root[0]]
before = (sp_.slots["gpu"].used, list(sp_.slots["gpu"].pool), repr(vars(disk)))
offers = [sp_.trial(ctq("hi/4", nice=10), ["gpu0"], set(), disk, lambda: (0, {}), None, displace=True) for _ in range(2)]
ok("a trial is read-only: the same offer twice, no slot, copy or disk charged",
   offers[0] == offers[1] and offers[0][0]["key"] == "low/3" and before == (sp_.slots["gpu"].used, sp_.slots["gpu"].pool, repr(vars(disk))),
   offers)
sp_.slots["gpu"].promise(offers[0][0], "hi/4")
again = sp_.trial(ctq("hi/5", nice=10), ["gpu0"], set(), disk, lambda: (0, {}), None, displace=True)
ok("a promised copy is offered to one task only, and stays until that task displaces it",
   isinstance(again, R.Why) and again.kind == "full" and not sp_.slots["gpu"].excess
   and [x["by"] for x in sp_.slots["gpu"].promised] == ["hi/4"] and sp_.slots["gpu"].free == 0, again)
shared = (("fake", "dev1"), 50.0)
with patch("mounted.export", return_value=(20e9, {})):
    full = site("site-res", dict(gpu=0), idle={"gpu": [dict(key="low/9", nice=90, out=0)]}, root=shared, keep=15)
    free = site("site-slurm", dict(gpu=1), root=shared, keep=15)
    got, res = pick([ctq("d/1", nice=10, plan_id="p", to="site-res"), ctq("d/2", nice=20, order=2, plan_id="p")], [full, free])
    ok("two executors on one disk: a displacing task keeps its share of the disk, so a less urgent one on the other executor"
       " does not take it", not got and res["d/1"]["kind"] == "displacing" and res["d/2"]["op"] == "wait"
       and "no room" in summary(res["d/2"]), res)
    full = site("site-res", dict(gpu=0), idle={"gpu": [dict(key="low/9", nice=90, out=0)]}, root=shared, keep=15, accepts=("first",))
    free = site("site-slurm", dict(gpu=1), root=shared, keep=15)
    frm = site("site-slurm2", dict(gpu=0))
    tasks = [ctq("m/1", nice=10, plan_id="p"), ctq("d/3", nice=20, order=2, plan_id="p")]
    res = R.choose(tasks, {x.name: x for x in (full, free, frm)},
                   movers={"m/1": dict(frm="site-slurm2", ahead={"busy/1"}, free=0, progress=None, entry=None)},
                   starts=lambda n, task, progress: (1, 0) if n == "site-res" else (0, 1))
    ok("two executors on one disk: a directed move promised a copy keeps its share of the disk the same way",
       res["m/1"]["op"] == "direct" and res["m/1"]["victim"] == "low/9" and res["d/3"]["op"] == "wait"
       and [x["by"] for x in full.slots["gpu"].promised] == ["m/1"], res)
for cap in range(5):
    for count in range(5):
        existing = [dict(key=f"old/{i}", nice=v, hold=i % 2, out=0) for i, v in enumerate([60, 25, 80, 39][:count])]
        waiting = [ctq(f"new/{i}", nice=v) for i, v in enumerate([39, 20, 60, 15])]
        gpu = site("site-res", dict(gpu=cap-count), idle={"gpu": existing})
        _, res = pick(waiting, [gpu], admissions={"new/1": "site-res", "new/2": "site-res"})
        evicted = [t["key"] for t in gpu.slots["gpu"].excess]
        kept = [t["nice"] for t in existing if t["key"] not in evicted]
        admitted = [t["nice"] for t in waiting if res[t["key"]]["op"] in ("take", "admit")]
        assert sorted(admitted) == sorted(t["nice"] for t in waiting)[:max(0, cap-count)]
        pool = sorted(sorted(t["nice"] for t in existing)[:cap], reverse=True)
        for w in sorted(t["nice"] for t in waiting)[max(0, cap-count):]:
            if pool and pool[0] > w:
                pool.pop(0)
        assert sorted(kept) == sorted(pool), (cap, count, kept, pool)
        assert len(admitted) + len(gpu.slots["gpu"].waiting) - len(evicted) <= max(cap, count)
ok("across 25 mixtures of idle, returning and new tasks: a shrink keeps the most urgent copies, more urgent waiting tasks displace"
   " the least urgent ones, and free slots are never double counted", True)
_, res = pick([ctq("resume", env="stats")], [site("site-res", dict(gpu=1), envs=("base",)), site("site-slurm", dict(gpu=1))],
              admissions={"resume": "site-res"})
ok("a resume can neither bypass a missing environment nor move an existing copy", res["resume"]["op"] == "wait")
shared = (("fixture", "shared-preemption"), 40.0)
candidate = ctq("swap/new", nice=10, out_gb=5, to="site-res")
for name in ("site-res", "site-slurm"):
    gpu = site("site-res", dict(gpu=0, cpu=1 if name == "site-res" else 0), root=shared, keep=10, reserved=25,
               idle={"gpu": [dict(key="swap/old", nice=100, out=25.0)]})
    sites = [gpu]
    if name != "site-res":
        sites.append(site(name, dict(gpu=1), root=shared, keep=10))
    later = ctq("swap/independent", nice=20, device="cpu" if name == "site-res" else "gpu", out_gb=20, to=name)
    got, res = pick([candidate, later], sites)
    ok("an occupied ready slot keeps its disk reservation on every executor",
       not got and "no room" in summary(res["swap/independent"]), (got, res))
# Pending input bytes are not in free space yet; wait on the whole shared disk, never on a distinct disk.
shared, independent = (("fixture", "staging"), 100.0), (("fixture", "independent"), 100.0)
new = [ctq("swap/shared-wait", to="site-slurm", out_gb=10),
       ctq("swap/independent-go", to="site-slurm2", out_gb=10)]
for pending, free, fits in ((True, 100.0, False), (True, 200.0, False), (False, 50.0, True)):
    root = (shared[0], free)
    group = [site("site-res", dict(gpu=1), root=root, keep=20, reserved=10, staging=pending),
             site("site-slurm", dict(gpu=1), root=root, keep=20), site("site-slurm2", dict(gpu=1), root=independent, keep=20)]
    got, res = pick(new, group)
    ok("zero/partial staging stays reserved on the physical disk without blocking independently budgeted tasks",
       got.get("swap/independent-go") == "site-slurm2" and bool(got.get("swap/shared-wait")) == fits, (got, res))

got, _ = pick([ctq("n/1", nice=-1), ctq("n/2", nice=-1, order=2)], [site("site-res", dict(gpu=0))])
ok("a full queue also blocks negative nice", got == {})
got, _ = pick([ctq("u/a", nice=-1), ctq("n/a", order=2)], [site("site-res", dict(gpu=1))])
ok("priority determines who gets the only slot", got == {"u/a": "site-res"})
got, _ = pick([ctq("u/1", nice=-1)], [site("site-res", dict(gpu=0)), site("site-slurm", dict(gpu=1))])
ok("nice < 0: an executor with a free slot before a full preferred one", got == {"u/1": "site-slurm"})
got, _ = pick([ctq(f"u/{i}", nice=-1, order=i) for i in range(7)],
              [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=2))])
ok("negative priorities respect total capacity", got == {"u/0": "site-res", "u/1": "site-slurm", "u/2": "site-slurm"})
got, _ = pick([ctq("d/1"), ctq("d/2", nice=-1, order=2)], [site("site-res", dict(gpu=1), drained=dict(gpu0="away", gpu1="away")), site("site-slurm", dict(gpu=1))])
ok("drained kind: never sent there, whatever the nice; the next executor takes it", got == {"d/2": "site-slurm"})
got, res = pick([ctq("d/3"), ctq("d/4", device="cpu", order=2)], [site("site-res", dict(gpu=1, cpu=1), drained=dict(gpu0="away", gpu1="away"))])
ok("drained kind: only that kind stops; the reason is in why", got == {"d/4": "site-res"} and "gpu workers drained (away)" in summary(res["d/3"]))
got, res = pick([ctq("e/1", env="stats")], [site("site-res", dict(gpu=1), envs=("base",)), site("site-slurm", dict(gpu=1))])
ok("executor without the env is not used, go to the next", got == {"e/1": "site-slurm"})
got, res = pick([ctq("e/0", env=[])], [site("site-res", dict(gpu=1), envs=())])
ok("a task without env needs no env ready", got == {"e/0": "site-res"})
got, _ = pick([ctq("k/g")], [site("site-res", dict(cpu=1)), site("site-slurm", dict(gpu=1))])
ok("executor without this worker kind is not used", got == {"k/g": "site-slurm"})
got, res = pick([ctq("b/1")], [site("site-res", dict(gpu=1), refused={"b/1": dict(code="refused", bundle="v", detail="bundle cannot read it")}), site("site-slurm", dict(gpu=1))])
ok("blocked executor is not used", got == {"b/1": "site-slurm"})
ok("nice beats half-done", list(pick([ctq("o/1", nice=60), ctq("o/2", nice=50, order=2)], [site("site-res", dict(gpu=1))],
                                     held={"o/1": ["site-res"]})[0]) == ["o/2"])
refusal = R.claim_refusal(dict(taskq=dict(paused=True)))
got, res = pick([ctq("r/1", nice=10)], [site("site-res", dict(gpu=2), refusing=refusal), site("site-slurm", dict(gpu=1))])
ok("an executor whose queue refuses claims is skipped for new work; the next usable one takes it",
   got == {"r/1": "site-slurm"} and refusal == dict(code="claims_refused"))
got, res = pick([ctq("r/2", nice=10)], [site("site-res", dict(gpu=2), refusing=refusal)], admissions={"r/2": "site-res"})
ok("a resume or retry on such an executor waits with its reason",
   not got and res["r/2"]["kind"] == "refusing" and res["r/2"]["by_site"] == [("site-res", refusal)], res)
ok("only a refusal or unreadable rows count", R.claim_refusal(dict(taskq=dict(unreadable_rows=3))) == dict(code="unreadable_rows", rows=3)
   and R.claim_refusal(dict(taskq=dict(tasks=[]))) is None and R.claim_refusal(None) is None)
stored = {"site-res": {"tasks": {"h/e": {"ran": True}}}, "site-slurm": {"tasks": {"h/b": {"runs": [{"epochs_done": 1}]}, "h/d": {"ran": False}}},
          "hub": {"tasks": {"h/f": {"ran": True}}}}
fresh = {"site-res": {"h/c": {"ran": True}}, "site-slurm2": {"h/a": {"runs": [{"epochs_done": 3}]}}}
held = R.holders(fresh, (stored, {}))
ok("holders: executors with progress (a paused one's stored report counts; the hub is not an executor); this pass's views replace the last pass's",
   held == {"h/c": ["site-res"], "h/b": ["site-slurm"], "h/a": ["site-slurm2"]})
try:
    R.holders(fresh, (stored, {"site-slurm": "site snapshot cannot be decoded"}))
    unreadable = False
except ValueError:
    unreadable = True
ok("holders: a stored record that cannot be read stops the judgment, unless this pass read that executor afresh",
   unreadable and R.holders(fresh, ({}, {"site-res": "bad"})) == {"h/c": ["site-res"], "h/a": ["site-slurm2"]})
ok("site_progress: ran counts as progress, empty does not", R.site_progress({"ran": True}) and not R.site_progress({}) and not R.site_progress(None))

ok("missing Store observation and collection failure block a fresh assignment",
   all(R.progress(s, "k/1") for s in ({}, {"src": {}}, {"src": {"hub": {}}},
                                       {"src": {"hub": {"tasks": {}}}, "collect": {"hub": "timeout"}})))
ok("a successful empty Store observation allows a fresh assignment", not R.progress({"src": {"hub": {"tasks": {}}}}, "k/1"))
# files on that side unreadable (spec.collect stuck): count as progress, do not hand out as new
st = {"src": {"site-slurm": {"tasks": {}, "stuck": ["k/1"]}, "hub": {"tasks": {}}}}
ok("progress: an unreadable task counts as progress; other tasks as usual", R.progress(st, "k/1") and not R.progress(st, "k/2"))
st = {"src": {"site-slurm": {"tasks": {}, "errors": {"k/1": "OSError: x"}}, "hub": {"tasks": {}}}}
ok("progress: a task that failed to read (spec.collect errors) also counts as progress", R.progress(st, "k/1") and not R.progress(st, "k/2"))


# an env made from a workspace env file: built on demand on the executor it is sent to
WSE = R.proto.WS_ENV_PREFIX + "a" * R.proto.WS_ENV_HASH
ES = R.proto.ENV_STATE
missing = {WSE: ES["missing"]}
with patch.object(R.EV, "base_of", return_value="base") as lookup:
    sr = site("site-res", dict(gpu=1), ws=missing)
    got, res = pick([ctq("w/1", env=WSE)], [sr])
    ok("a same-name manual venv cannot supply a workspace build's pinned base",
       not got and res["w/1"]["op"] == "wait" and "managed base" in summary(res["w/1"]))
    with patch.dict(R.M.MACHINES["site-res"]["envs"], {"base": "spec"}):
        task = ctq("base", env=WSE, to="site-res")
        got, res = pick([task], [site("site-res", dict(gpu=1), envs=(), ws=missing)])
        ok("a configured but unready base cannot start a workspace build",
           res["base"]["op"] == "wait" and res["base"]["kind"] == "env")
        lookup.reset_mock()
        got, res = pick([task], [site("site-res", dict(gpu=1), ws=missing)])
        ok("static and live checks share one base lookup before requesting a build",
           lookup.call_count == 1 and res["base"]["op"] == "envbuild")
for states in ({}, {WSE: ES["invalid"]}, {WSE: ES["unobserved"]}):
    sr = site("site-res", dict(gpu=1), ws=states)
    got, res = pick([ctq("w/1", env=WSE)], [sr])
    ok("missing observations and invalid locks trigger neither dispatch nor a build", not got and res["w/1"]["op"] == "wait")
sr, ss = site("site-res", dict(gpu=1), ws=missing), site("site-slurm", dict(gpu=1), ws=missing)
got, res = pick([ctq("w/1", env=WSE)], [sr, ss])
ok("workspace env not built on the first that fits: not sent, a build is asked there only, the step says so",
   got == {} and res["w/1"]["site"] == sr.name and res["w/1"]["envs"] == [WSE] and "not built here yet, building it" in summary(res["w/1"]), res)
sr = site("site-res", dict(gpu=1), ws={WSE: ES["building"]})
got, res = pick([ctq("w/1", env=WSE)], [sr])
ok("being built there: waits, no second build", got == {} and not res["w/1"]["envs"] and "being built here" in summary(res["w/1"]), res)
sr = site("site-res", dict(gpu=1), ws={WSE: ES["failed"]})
ss = site("site-slurm", dict(gpu=1), ws=missing)
got, res = pick([ctq("w/1", env=WSE)], [sr, ss])
ok("its build failed on one: the reason is shown and the next executor builds it", got == {} and res["w/1"]["site"] == ss.name and res["w/1"]["envs"] == [WSE]
   and "failed to build here: check failed" in summary(res["w/1"]), res)
sr, ss = site("site-res", dict(gpu=1), ws=missing), site("site-slurm", dict(gpu=1), envs=("base", WSE), ws={WSE: ES["ok"]})
got, res = pick([ctq("w/1", env=WSE)], [sr, ss])
ok("built on one already: sent there, nothing built", got == {"w/1": "site-slurm"} and res["w/1"]["op"] == "take", res)
sr = site("site-res", dict(gpu=0), ws=missing)
got, res = pick([ctq("w/1", env=WSE)], [sr])
ok("no free slot: no build asked", got == {} and res["w/1"]["op"] == "wait" and "full" in summary(res["w/1"]), res)
sr = site("site-res", dict(gpu=1), ws=missing)
got, res = pick([ctq("p/1", env="nosuch")], [sr])
ok("a plain env name not ready: not sent, nothing built (as before)", got == {} and res["p/1"]["op"] == "wait" and "nosuch" in summary(res["p/1"]), res)

import ws  # noqa: E402
import mounted  # noqa: E402

source = os.path.join(D, "big")
with open(source, "wb") as f:
    f.truncate(12 * 10**9)


def copy_task(key, mode):
    mounts = [dict(source=source, target="data", mode=mode)]
    return ctq(key, plan_id="x", to="site-res", ws=os.path.join(D, key), out=ws.mounted_copy(key),
               params=dict(mounted=dict(virtual=True, mounts=mounts)))


def disk(gb):
    return site("site-res", dict(gpu=2), root=("disk", gb))


jobs = [copy_task(k, "rw") for k in ("a", "b")]
got, res = pick(jobs, [disk(21)])
ok("a 12 GB private copy and a 10 GB output do not fit on 21 GB", not got and res["a"]["kind"] == "noroom", res)
got, res = pick(jobs, [disk(32)])
ok("writable copies are charged per task", len(got) == 1, res)
jobs = [copy_task(k, "ro") for k in ("a", "b")]
got, res = pick(jobs, [disk(32)])
ok("the same immutable input is charged once on a site", len(got) == 2, res)
cached = disk(20)
cached.cached.add(mounted.readonly(source)[0])
ok("accepted cached copies cost only the outputs", len(pick(jobs, [cached])[0]) == 2)
rw = copy_task("a", "rw")
got, res = pick([rw], [disk(13)], candidates={"a": cand("site-res", "a", op="stage", inputs="all")})
ok("a never-sent copy is charged its inputs only (its output is already reserved)", res["a"]["op"] == "admit", res)
got, res = pick([rw], [disk(5)], candidates={"a": cand("site-res", "a", op="restage", inputs="missing")})
ok("a copy that only resends missing inputs is not charged the private copy it already has", res["a"]["op"] == "admit", res)
got, res = pick([rw], [site("site-res", dict(gpu=1), root=("disk", 0.0), staging=True)],
                candidates={"a": cand("site-res", "a")})
ok("a resume sends nothing: neither the disk nor a running transfer stops it", res["a"]["op"] == "admit", res)
small = ctq("b", order=2, to="site-res", out_gb=5)
one = site("site-res", dict(gpu=1), root=("disk", 11.0))
got, res = pick([rw, small], [one], candidates={"a": cand("site-res", "a", op="stage", inputs="all")})
ok("a candidate that fails consumes nothing: the next task gets the slot and the disk it did not use",
   res["a"]["op"] == "wait" and got == {"b": "site-res"} and one.slots["gpu"].chosen == ["b"], res)
both = [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))]
got, res = pick([rw], both, candidates={"a": cand("site-res", "a")})
ok("one decision per participant: a competing copy is admitted where it is and takes no slot elsewhere",
   res["a"] == dict(op="admit", site="site-res", action=cand("site-res", "a"), targets=["site-res"]) and both[1].slots["gpu"].chosen == []
   and both[0].slots["gpu"].chosen == ["a"], res)
mix = [ctq("m/1", nice=40), ctq("m/2", nice=40, order=2), ctq("m/3", nice=30, order=3), ctq("m/4", nice=60, order=4)]


def plan_for(order):
    built = {"site-res": lambda: site("site-res", dict(gpu=1), idle={"gpu": [dict(key="low/9", nice=90)]}),
             "site-slurm": lambda: site("site-slurm", dict(gpu=1))}
    sites = {n: built[n]() for n in order}
    res = R.choose(sorted(mix, key=lambda t: R.priority(t, {})), sites)
    return {k: (d["op"], d.get("site"), d.get("kind")) for k, d in res.items()}, sorted(t["key"] for s in sites.values() for t in s.slots["gpu"].excess)


ok("decisions do not depend on the order executors reported in", plan_for(("site-res", "site-slurm")) == plan_for(("site-slurm", "site-res")))
os.remove(source)
got, res = pick(jobs, [disk(100)])
ok("a missing input blocks dispatch until a fresh inventory succeeds", not got and res["a"]["kind"] == "input", res)
with patch.object(mounted, "export", side_effect=AssertionError) as read:
    pick(jobs, [site("site-res", dict(gpu=0))])
    ok("no inventory until dispatch has capacity", not read.called)

fixture.finish()

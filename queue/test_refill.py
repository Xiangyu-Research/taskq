#!/usr/bin/env python3
"""Tests for refill.py: sending tasks (choose: pick an executor by capacity; places, holders, progress, mount budgets), using fake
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
from reasons import summary  # noqa: E402

D = fixture.tmpdir()


ok = fixture.ok


def tq(key, nice, order, state="free", worker=None, skipped_by=()):
    return dict(key=key, nice=nice, order=order, state=state, worker=worker, kind="-", host=worker, skipped_by=list(skipped_by))


# ---------------- sending tasks: choose ----------------
def site(name, room, **kw):
    kw.setdefault("envs", ("base", "stats"))
    kw.setdefault("root", ((name, "cap"), 1000.0))
    return R.Site(name, room, **kw)


def ctq(key, nice=50, order=1, **sp):
    return dict(tq(key, nice, order, skipped_by=sp.pop("skipped_by", ())), spec=dict(dict(key=key, env="base"), **sp))


def pick(tasks, sites, **kw):
    ordered = sorted(tasks, key=lambda t: R.priority(t, kw.get("held", {})))
    res = R.choose(tasks, {s.name: s for s in sites}, **kw)
    assert list(res) == [t["key"] for t in ordered]
    return {k: d["site"] for k, d in res.items() if d["op"] == "take"}, res


def options(sp):
    return list(R.static_options(sp)[0])


ok("places: a step with no entry = executors with this worker kind, in machine-table order", options({}) == ["site-res", "site-slurm", "site-slurm2"])
ok("places: CPU-only goes only to executors with CPU workers", options(dict(device="cpu")) == ["site-res"])
ok("place filters in machine order and an empty allowlist cannot run",
   options(dict(place=["site-slurm", "site-res"])) == ["site-res", "site-slurm"] and not options(dict(place=[])))
cmd = dict(cmd="true", key="cmd/test", env="base", out="cmd/test", done="done")
for place in ("site-slurm2", ["site-slurm2"]):
    from testdata.sample import step
    sp = step(dict(cmd, place=place))
    ok(f"places: {place!r} does not also allow site-slurm", options(sp) == ["site-slurm2"])
ok("places: a table step without place, or a step not in the tables = any executor with this worker kind",
   options(dict(step="eval")) == options(dict(step="nosuch")) == ["site-res", "site-slurm", "site-slurm2"])
four = [ctq(f"c/{i}", order=i) for i in range(4)]
got, res = pick(four, [site("site-res", dict(gpu=2)), site("site-slurm", dict(gpu=1)), site("site-slurm2", dict(gpu=1))])
ok("two or three can take it: split by free slots (fill the preferred one first, then the next)",
   got == {"c/0": "site-res", "c/1": "site-res", "c/2": "site-slurm", "c/3": "site-slurm2"} and all(d["op"] == "take" for d in res.values()))
got, res = pick([ctq("c/0", order=0), ctq("c/1", order=1, out_gb="big"), ctq("c/2", order=2)], [site("site-res", dict(gpu=3))])
ok("one task's bad spec (out_gb='big') or a raising plugin: only that task is not sent (errors), the others are",
   got == {"c/0": "site-res", "c/2": "site-res"} and res["c/1"]["op"] == "error" and "ValueError" in summary(res["c/1"]))
got, res = pick(four, [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1)), site("site-slurm2", dict(gpu=0))])
ok("all full: report each site's reason", len(got) == 2 and all(res[k]["kind"] == "full" for k in ("c/2", "c/3"))
   and res["c/2"]["by_site"] == [(n, dict(code="full")) for n in ("site-res", "site-slurm", "site-slurm2")])
with patch.object(R, "eligible", wraps=R.eligible) as check:
    pending = [ctq(f"x/{i}", res=dict(cpus=2), inputs=[f"x/{i}"]) for i in range(12)]
    got, res = pick(pending + [ctq("different", res=dict(cpus=2), env="missing")], [site("site-res", dict(gpu=0))])
    ok("same requests reuse static eligibility per pass, different requirements are still checked",
       check.call_count == 2 * len(R.M.executors()) and res["different"]["kind"] == "env"
       and all("site-res: full" in summary(res[t["key"]]) for t in pending), (check.call_count, res["different"]))
got, res = pick([ctq("s/1", skipped_by=["site-res"])], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))])
ok("skipped by one: send to another that can take it", got == {"s/1": "site-slurm"})
got, res = pick([ctq("s/2", skipped_by=["site-res", "site-slurm", "site-slurm2"])], [site("site-res", dict(gpu=1))])
ok("every candidate skipped it: not sent, recorded as skipped (relay alerts)", got == {} and res["s/2"]["kind"] == "skipped")
got, res = pick([ctq("s/3", place=["site-slurm"], skipped_by=["site-slurm"])], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))])
ok("its step's place allows one only and it skipped: also skipped, do not go elsewhere", got == {} and res["s/3"]["kind"] == "skipped")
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
ok("job_hours: a Slurm executor's longest qos time limit, a resident one has none",
   (R.job_hours("site-slurm"), R.job_hours("site-res"), R.job_hours("nosuch")) == (72, None, None))


def three():
    return [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=2)), site("site-slurm2", dict(gpu=1))]


got, res = pick([ctq("l/1", hours=80, place=["site-slurm", "site-res"])], three())
ok("hours above an executor's job time limit: sent where it fits (resident) instead", got == {"l/1": "site-res"})
ok("static placement applies the job limit including startup, except when continuation is possible",
   options(dict(hours=72, place=["site-slurm", "site-res"])) == ["site-res"]
   and options(dict(hours=71, place=["site-slurm"])) == ["site-slurm"]
   and options(dict(hours=80, resume=["ckpt"], place=["site-slurm"])) == ["site-slurm"])
got, res = pick([ctq("l/2", hours="80", place=["site-slurm", "site-slurm2"])], three())
ok("hours above every allowed executor's job time limit: not sent, why names the limits",
   got == {} and "needs about 80 h" in summary(res["l/2"]) and "site-slurm (72 h)" in summary(res["l/2"])
   and res["l/2"]["kind"] == "time")
got, _ = pick([ctq("l/3", hours=80, resumable=True, place=["site-slurm"]), ctq("l/4", hours=80, resume=["ckpt*"], place=["site-slurm2"]),
               ctq("l/5", hours=70, place=["site-slurm"])], three())
ok("resumable (or resume set), or hours within the limit: sent as usual", got == {"l/3": "site-slurm", "l/4": "site-slurm2", "l/5": "site-slurm"})
got, res = pick([ctq("o/3", place=["site-slurm"])], [site("site-res", dict(gpu=1))], only={"o/3": dict(to="site-res", restart=False)})
ok("only, an executor its step's place does not allow: not sent, say so", got == {} and summary(res["o/3"]).startswith("moved to site-res, which cannot take it"))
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
got, res = pick([ctq("cpu/a", device="cpu", res=dict(cpus=10)), ctq("cpu/b", device="cpu", res=dict(cpus=8))],
                [site("site-res", dict(cpu=1))])
ok("CPU limit applies before reserving a ready slot", got == {"cpu/b": "site-res"} and "only 8" in summary(res["cpu/a"]))
limits = dict(res["cpu/a"]["by_site"])["site-res"]
ok("per-worker constraints have numeric limits, independent of CLI wording",
   limits["code"] == "limits" and [("cpus", 10, 8)] in limits["workers"].values())
workers = R.M.MACHINES["site-res"]["workers"]
try:
    R.M.MACHINES["site-res"]["workers"] = [dict(cpus=12, gpu="0", slots=2), dict(cpus=10, gpu="1"), dict(gpu="2")]
    ok("each GPU worker offers its CPUs per slot, unknown capacity stays eligible",
       R.eligible("site-res", dict(res=dict(cpus=10))) == (["gpu1", "gpu2"], None))
    got, res = pick([ctq("g/1", res=dict(cpus=10))], [site("site-res", dict(gpu=1), drained=dict(gpu1="away", gpu2="away"))])
    ok("all large enough workers are drained", not got and "drained" in summary(res["g/1"]))
finally:
    R.M.MACHINES["site-res"]["workers"] = workers
ok("Slurm caps apply per slot", not R.worker_fit(dict(kind="gpu", slots=2, cpus=30, mem="60G"), dict(res=dict(mem="32G")))[0]
   and R.worker_fit(dict(kind="gpu", slots=2, cpus=30, mem="60G"), dict(res=dict(cpus=15, mem="30G")))[0])

# space: after inputs + outputs (out_gb, default proto.OUT_GB) at least keep remains; executors on one disk share the budget
disk = (("fake", "dev1"), 50.0)
with patch("mounted.export", return_value=(20e9, {})):
    got, res = pick([ctq("g/1", plan_id="p"), ctq("g/2", order=2, plan_id="p", place=["site-res", "site-slurm"])],
                    [site("site-res", dict(gpu=5), root=disk, keep=15), site("site-slurm", dict(gpu=5), root=disk, keep=15)])
    ok("space: the first fits (50-20-10>=15), the second waits on its shared disk",
       got == {"g/1": "site-res"} and "no room" in summary(res["g/2"])
       and "site-slurm: no room" in summary(res["g/2"]) and res["g/2"]["kind"] == "disk")
    got, _ = pick([ctq("g/3", plan_id="p", out_gb=1)], [site("site-res", dict(gpu=1), root=(("a", 1), 30.0), keep=5)])
    ok("space: the spec's out_gb is used when set", got == {"g/3": "site-res"})
    got, res = pick([ctq("g/4", plan_id="p", out_gb=1)], [site("site-res", dict(gpu=1), root=(("a", 1), 25.0), keep=5)])
    ok("space: inputs and outputs are both charged to the root (25-20-1 < 5)", got == {} and "no room" in summary(res["g/4"]))
    got, res = pick([ctq("g/5", plan_id="p", place=["site-res"])], [site("site-res", dict(gpu=1), root=(("a", 1), 30.0), keep=15, busy=True)])
    ok("space: an executor holding tasks of its own gets the space back when they finish, so too little space is a wait, not noroom",
       got == {} and "no room" in summary(res["g/5"]) and res["g/5"]["kind"] == "disk")
got, res = pick([ctq("z/1", place=["site-res"])], [site("site-res", dict(gpu=1), root=(("a", 1), 20.0), keep=15)])
ok("a permanent shortage on every possible site reports noroom",
   not got and res["z/1"]["kind"] == "noroom" and summary(res["z/1"]).startswith("site-res: no room (after "))
got, res = pick([ctq("z/2")], [site("site-res", dict(gpu=1), root=(("a", 1), 20.0), keep=15)])
ok("an offline alternative prevents an all-sites disk alarm",
   not got and res["z/2"]["kind"] == "mixed" and "site-slurm: unavailable" in summary(res["z/2"]))
idle = {"gpu": [dict(key="old/1", nice=100, out=10.0), dict(key="old/2", nice=100, out=10.0)]}
got, res = pick([ctq("free")], [site("site-res", dict(gpu=0), idle=idle), site("site-slurm", dict(gpu=1))])
ok("a free slot wins over swapping out an idle task on an earlier site",
   res["free"] == dict(op="take", site="site-slurm"))
sp_ = site("site-res", dict(gpu=0), idle=idle)
got, res = pick([ctq("w/3", nice=80), ctq("w/1", nice=50), ctq("w/2", nice=50, order=2)], [sp_])
ok("two urgent jobs take distinct idle slots and a third waits",
   got == {"w/1": "site-res", "w/2": "site-res"} and res["w/1"]["swap"] == "old/1"
   and res["w/2"]["swap"] == "old/2" and "full" in summary(res["w/3"]))
got, res = pick([ctq("urgent", nice=10)], [site("site-res", dict(gpu=0), idle=idle),
                site("site-slurm", dict(gpu=0), idle={"gpu": [dict(key="last", nice=120, out=0, hold=True)]})])
ok("among full sites the lowest priority yields first", res["urgent"]["swap"] == "last" and res["urgent"]["hold"])
for cap in range(5):
    for count in range(5):
        existing = [dict(key=f"old/{i}", nice=v, hold=i % 2, out=0) for i, v in enumerate([60, 25, 80, 39][:count])]
        waiting = [ctq(f"new/{i}", nice=v) for i, v in enumerate([39, 20, 60, 15])]
        gpu = site("site-res", dict(gpu=cap-count), idle={"gpu": existing})
        _, res = pick(waiting, [gpu], admissions={"new/1": "site-res", "new/2": "site-res"})
        evicted = [t["key"] for t in gpu.queues["gpu"].excess] + [d["swap"] for d in res.values() if d.get("swap")]
        winners = [t for t in existing if t["key"] not in evicted] + [t for t in waiting if res[t["key"]]["op"] in ("take", "admit")]
        assert len(set(evicted)) == len(evicted)
        assert sorted(t["nice"] for t in winners) == sorted(t["nice"] for t in existing + waiting)[:cap], (cap, count, res)
ok("the best eligible priorities fill the limit across 25 mixtures of idle, returning and new tasks", True)
_, res = pick([ctq("resume", place=["site-slurm"])], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))],
              admissions={"resume": "site-res"})
ok("a resume can neither bypass placement restrictions nor move an existing copy", res["resume"]["op"] == "wait")
shared = (("fixture", "shared-preemption"), 40.0)
candidate = ctq("swap/new", nice=10, out_gb=5, place=["site-res"])
for name in ("site-res", "site-slurm"):
    gpu = site("site-res", dict(gpu=0, cpu=1 if name == "site-res" else 0), root=shared, keep=10, reserved=25,
               idle={"gpu": [dict(key="swap/old", nice=100, out=25.0)]})
    sites = [gpu]
    if name != "site-res":
        sites.append(site(name, dict(gpu=1), root=shared, keep=10))
    later = ctq("swap/independent", nice=20, device="cpu" if name == "site-res" else "gpu", out_gb=20, place=[name])
    got, res = pick([candidate, later], sites)
    ok("planned replacement does not spend an unconfirmed disk release on its own or another executor",
       got == {"swap/new": "site-res"} and "no room" in summary(res["swap/independent"]), (got, res))
# A lower-priority larger idle job may be the first one that can actually finance an urgent replacement.
shared = (("fixture", "swap-choice"), 40.0)
for first in (1, 20):
    candidates = {"gpu": [dict(key="swap/first", nice=100, out=first), dict(key="swap/next", nice=90, out=20)]}
    gpu = site("site-res", dict(gpu=0), root=shared, keep=10, reserved=30, idle=candidates)
    got, res = pick([ctq("swap/urgent", nice=0, out_gb=10), ctq("swap/later", nice=5, out_gb=1)], [gpu])
    ok("urgent GPU job searches ordered idle candidates for the first feasible swap", got == {"swap/urgent": "site-res", "swap/later": "site-res"}
       and res["swap/later"]["swap"] != res["swap/urgent"]["swap"]
       and res["swap/urgent"]["swap"] == ("swap/first" if first == 20 else "swap/next"), (got, res))

# Pending input bytes are not in free space yet; wait on the whole shared disk, never on a distinct disk.
shared, independent = (("fixture", "staging"), 100.0), (("fixture", "independent"), 100.0)
new = [ctq("swap/shared-wait", place=["site-slurm"], out_gb=10),
       ctq("swap/independent-go", place=["site-slurm2"], out_gb=10)]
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
import hubstate as HS  # noqa: E402
_sites, _paused = HS.sites, R.M.paused
HS.sites = lambda: {"site-res": {"tasks": {"h/e": {"ran": True}}}, "site-slurm": {"tasks": {"h/b": {"resumable": True}, "h/d": {"ran": False}}},
                    "hub": {"tasks": {"h/f": {"ran": True}}}}
R.M.paused = lambda n, t=None: "test" if n == "site-slurm2" else None
try:
    held = R.holders({"site-res": {"h/c": {"ran": True}}, "site-slurm2": {"h/a": {"runs": [{"epochs_done": 3}]}}})
finally:
    HS.sites, R.M.paused = _sites, _paused
ok("holders: executors with progress that are usable now (not paused, not the hub); this pass's views replace the last pass's",
   held == {"h/c": ["site-res"], "h/b": ["site-slurm"]})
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
        task = ctq("base", env=WSE, place=["site-res"])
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
    return ctq(key, plan_id="x", place=["site-res"], ws=os.path.join(D, key), out=ws.mounted_copy(key),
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
cached.ready.add(mounted.readonly(source)[0])
ok("accepted cached copies cost only the outputs", len(pick(jobs, [cached])[0]) == 2)
os.remove(source)
got, res = pick(jobs, [disk(100)])
ok("a missing input blocks dispatch until a fresh inventory succeeds", not got and res["a"]["kind"] == "input", res)
with patch.object(mounted, "export", side_effect=AssertionError) as read:
    pick(jobs, [site("site-res", dict(gpu=0))])
    ok("no inventory until dispatch has capacity", not read.called)

fixture.finish()

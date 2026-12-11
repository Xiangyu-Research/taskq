#!/usr/bin/env python3
"""Tests for refill.py: sending tasks (choose: pick an executor by capacity; places, holders, progress, data_sizes) and the
Slurm top-up rules (topup_plan, slurm_plan), using fake queue state and contacting no machine.

    python3 queue/test_refill.py
"""
import copy
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
os.environ["TASKQ_LAST"] = os.path.join(fixture.tmpdir(), "last")
import refill as R  # noqa: E402

D = fixture.tmpdir()
NN, UM = "V_save", "V_m"
DS = {101: "D101_alpha", 103: "D103_alpha_one", 111: "D111_beta"}
PP = "prepared/"


ok = fixture.ok


def tq(key, nice, order, state="free", worker=None, skipped_by=()):
    return dict(key=key, nice=nice, order=order, state=state, worker=worker, kind="-", host=worker, skipped_by=list(skipped_by))


K_T14 = f"D121_alphagamma/{NN}/0"   # ① but 62 GB of data does not fit
K_T1C = [f"D103_alpha_one/{NN}/{f}" for f in range(3)]
K_UM = f"D101_alpha/{UM}/1"
QUEUE = [tq(K_T14, 0, 1), tq(K_UM, 50, 2), tq(K_T1C[0], 50, 3), tq(K_T1C[1], 50, 4), tq(K_T1C[2], 100, 5)]


def snap(queue=QUEUE):
    return dict(ok={"hub": True, "site-slurm": True}, src={"hub": {"tasks": {}}, "site-slurm": {"tasks": {}}},
                taskq={"hub": dict(enabled=True, tasks=copy.deepcopy(list(queue)), recent_skips={})}, jobs={"hub": []})


# ---------------- Slurm top-up ----------------
QOS = {"long": "1-12:00:00", "normal": "08:00:00"}
p, why = R.topup_plan(snap()["taskq"]["hub"], {"long": (10, 216, 0), "normal": (10, 138, 0)}, QOS)
ok("now: old jobs far over the cap, add none", p == [] and "full" in why)
p, _ = R.topup_plan(snap()["taskq"]["hub"], {"long": (10, 9, 0), "normal": (10, 3, 0)}, QOS)
ok("long has 1 free, normal 7: fill the quotas with long 1, normal 7", p == [("long", "1-12:00:00", 1, "gpu"), ("normal", "08:00:00", 7, "gpu")])
p, _ = R.topup_plan(snap()["taskq"]["hub"], {"long": (None, 4, 0), "normal": (10, 10, 0)}, QOS)
ok("QOS has no queue cap: use SUBMIT_CAP", p == [("long", "1-12:00:00", R.SL.SUBMIT_CAP - 4, "gpu")])
p, _ = R.topup_plan(snap()["taskq"]["hub"], {"long": (10, 6, 0)}, {"long": ("3-00:00:00", 2)})
ok("reserve 2 slots: cap 10, 6 present, add 2", p == [("long", "3-00:00:00", 2, "gpu")])
p, why = R.topup_plan(snap()["taskq"]["hub"], {"long": (10, 8, 0)}, {"long": ("3-00:00:00", 2)})
ok("reserve 2 slots: 8 present, add none", p == [] and "full" in why)
done_q = [tq(K_T14, 0, 1, "done"), tq(K_UM, 50, 2, "claimed", "486191")]
ok("nothing unclaimed but some running: still fill (accumulate queue time)", R.topup_plan(snap(queue=done_q)["taskq"]["hub"], {"long": (10, 2, 0), "normal": (10, 0, 0)}, QOS)[0]
   == [("long", "1-12:00:00", 8, "gpu"), ("normal", "08:00:00", 10, "gpu")])
ok("no unclaimed and none running: add none", R.topup_plan(snap(queue=[tq(K_T14, 0, 1, "done")])["taskq"]["hub"], {"long": (10, 0, 0), "normal": (10, 0, 0)}, QOS)[0] == [])
ok("stale claims count as unclaimed", R.topup_plan(snap(queue=[tq(K_T14, 0, 1, "stale")])["taskq"]["hub"], {"long": (10, 0, 0), "normal": (10, 10, 0)}, QOS)[0] != [])
paused = snap()["taskq"]["hub"] | {"paused": True}
ok("queue paused: add none", R.topup_plan(paused, {"long": (10, 0, 0), "normal": (10, 0, 0)}, QOS)[0] == [])
ok("cannot read one QOS's job count: add none", R.topup_plan(snap()["taskq"]["hub"], {"long": (10, 0, 0)}, QOS)[0] == [])
# fill the quota
two = [tq(K_T14, 0, 1), tq(K_UM, 50, 2), tq(K_T1C[0], 50, 3, "claimed", "486191")]
p, _ = R.topup_plan(snap(queue=two)["taskq"]["hub"], {"long": (10, 0, 0)}, {"long": ("3-00:00:00", 0)})
ok("2 prepared, 10 free slots: add 10", p == [("long", "3-00:00:00", 10, "gpu")])
p, why = R.topup_plan(snap(queue=two)["taskq"]["hub"], {"long": (10, 4, 2)}, {"long": ("3-00:00:00", 1)})
ok("reserve 1, 4 present (2 queued): add 5", p == [("long", "3-00:00:00", 5, "gpu")])
p, why = R.topup_plan(snap(queue=[tq(K_T14, 0, 1, "done")])["taskq"]["hub"], {"long": (10, 0, 0)}, {"long": ("3-00:00:00", 0)})
ok("no GPU tasks: add none", p == [] and "no GPU tasks" in why)
ok("slurm.parse: needs 5 fields, one short counts as unreadable", R.SL.parse("QOS|long|10|3|1\nQOS|normal|10|2\n")["counts"] == {"long": (10, 3, 1)})
ok("duplicates of sites/slurm.py removed from refill", not any(hasattr(R, f) for f in ("topup_probe", "parse_qos")))

# CPU-only tasks (device=cpu): GPU workers are not topped up for them
K_EV = "eval/D101_alpha/x/frag_0"
ev_spec = dict(key=K_EV, env="base", place=["site-slurm"], device="cpu")
cpu_q = [tq(K_T14, 0, 1, "done"), dict(tq(K_EV, -100, 2), spec=ev_spec), dict(tq(K_EV + "b", -100, 3), spec=dict(ev_spec, key=K_EV + "b"))]
cq = snap(queue=cpu_q)["taskq"]["hub"]
p, why = R.topup_plan(cq, {"long": (10, 0, 0)}, {"long": ("3-00:00:00", 2)})
ok("only unclaimed CPU-only tasks: no GPU worker top-up", p == [] and "GPU tasks" in why)

CONF = dict(gpu={"long": ("3-00:00:00", 2)})
ST0 = dict(counts={"long": (10, 0, 0)})
for q_ in (cq, snap()["taskq"]["hub"]):
    ok(f"slurm_plan = topup_plan of the gpu qos ({q_ is cq})", R.slurm_plan(q_, ST0, CONF) == R.topup_plan(q_, ST0["counts"], CONF["gpu"]))


# ---------------- sending tasks: choose ----------------
def site(name, room, **kw):
    kw.setdefault("envs", ("base", "stats"))
    kw.setdefault("root", ((name, "cap"), 1000.0))
    return R.Site(name, room, **kw)


def ctq(key, nice=50, order=1, **sp):
    return dict(tq(key, nice, order, skipped_by=sp.pop("skipped_by", ())), spec=dict(dict(key=key, env="base"), **sp))


def pick(tasks, sites, **kw):
    specs = {t["key"]: ("demo", t["spec"]) for t in tasks}
    res = R.choose(tasks, {s_.name: s_ for s_ in sites}, specs, **kw)
    got = {t["key"]: s_.name for s_ in sites for t in s_.take}
    return got, res


ok("places: a step with no entry = executors with this worker kind, in machine-table order", R.places({}) == ["site-res", "site-slurm", "site-slurm2"])
ok("places: CPU-only goes only to executors with CPU workers", R.places(dict(device="cpu")) == ["site-res"])
ok("places: the step's place in the experiment table is followed (infer: slurm first)", R.places(dict(step="infer")) == ["site-slurm", "site-res"])
ok("places: then intersected with the spec's place", R.places(dict(step="infer", place=["site-res"])) == ["site-res"])
ok("places: a table step without place, or a step not in the tables = any executor with this worker kind",
   R.places(dict(step="eval")) == R.places(dict(step="nosuch")) == ["site-res", "site-slurm", "site-slurm2"])
four = [ctq(f"c/{i}", order=i) for i in range(4)]
got, res = pick(four, [site("site-res", dict(gpu=2)), site("site-slurm", dict(gpu=1)), site("site-slurm2", dict(gpu=1))])
ok("two or three can take it: split by free slots (fill the preferred one first, then the next)",
   got == {"c/0": "site-res", "c/1": "site-res", "c/2": "site-slurm", "c/3": "site-slurm2"} and res == dict(why={}, by_site={}, nowhere=[], noroom=[], errors={}))
got, res = pick([ctq("c/0", order=0), ctq("c/1", order=1, out_gb="big"), ctq("c/2", order=2)], [site("site-res", dict(gpu=3))])
ok("one task's bad spec (out_gb='big') or a raising plugin: only that task is not sent (errors), the others are",
   got == {"c/0": "site-res", "c/2": "site-res"} and list(res["errors"]) == ["c/1"] and "ValueError" in res["errors"]["c/1"])
got, res = pick(four, [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))])
ok("not enough slots: the rest are not sent this pass, say why for each", len(got) == 2 and set(res["why"]) == {"c/2", "c/3"}
   and "site-res: full" in res["why"]["c/2"] and "site-slurm: full" in res["why"]["c/2"] and res["noroom"] == []
   and res["by_site"]["c/2"] == [("site-res", "full"), ("site-slurm", "full")])
got, res = pick([ctq("s/1", skipped_by=["site-res"])], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))])
ok("skipped by one: send to another that can take it", got == {"s/1": "site-slurm"})
got, res = pick([ctq("s/2", skipped_by=["site-res", "site-slurm", "site-slurm2"])], [site("site-res", dict(gpu=1))])
ok("every candidate skipped it: not sent, recorded in nowhere (relay alerts)", got == {} and res["nowhere"] == ["s/2"])
got, res = pick([ctq("s/3", step="p1", skipped_by=["site-slurm"])], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))])
ok("its step's place allows one only and it skipped: also nowhere, do not go elsewhere", got == {} and res["nowhere"] == ["s/3"])
ts = [ctq("h/1", order=2), ctq("h/2", order=1)]
got, res = pick(ts, [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], held={"h/1": ["site-slurm"]})
ok("half-done: only to the executor with progress, first within its nice", got == {"h/1": "site-slurm", "h/2": "site-res"})
got, res = pick([ctq("h/3")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=0))], held={"h/3": ["site-slurm"]})
ok("half-done, that executor full: wait for it, do not start over elsewhere", got == {} and "site-slurm: full" in res["why"]["h/3"])
got, res = pick([ctq("h/4")], [site("site-res", dict(gpu=1))], held={"h/4": ["site-slurm"]})
ok("half-done, that executor unreachable this pass: not sent, name it", got == {} and "site-slurm" in res["why"]["h/4"])
got, _ = pick([ctq("o/1")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], only={"o/1": dict(to="site-slurm", restart=False)})
ok("only (taskq move): sent only to that executor, whatever the preference", got == {"o/1": "site-slurm"})
got, res = pick([ctq("o/2")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=0))], only={"o/2": dict(to="site-slurm", restart=False)})
ok("only, that executor full: waits for it", got == {} and "site-slurm: full" in res["why"]["o/2"])
ok("job_hours: a Slurm executor's longest qos time limit, a resident one has none",
   (R.job_hours("site-slurm"), R.job_hours("site-res"), R.job_hours("nosuch")) == (72, None, None))
def three():
    return [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=2)), site("site-slurm2", dict(gpu=1))]


got, res = pick([ctq("l/1", hours=80, place=["site-slurm", "site-res"])], three())
ok("hours above an executor's job time limit: sent where it fits (resident) instead", got == {"l/1": "site-res"})
got, res = pick([ctq("l/2", hours="80", place=["site-slurm", "site-slurm2"])], three())
ok("hours above every allowed executor's job time limit: not sent, why names the limits and resumable",
   got == {} and "needs about 80 h" in res["why"]["l/2"] and "site-slurm (72 h)" in res["why"]["l/2"]
   and "resumable" in res["why"]["l/2"] and res["noroom"] == [])
got, _ = pick([ctq("l/3", hours=80, resumable=True, place=["site-slurm"]), ctq("l/4", hours=80, resume=["ckpt*"], place=["site-slurm2"]),
               ctq("l/5", hours=70, place=["site-slurm"])], three())
ok("resumable (or resume set), or hours within the limit: sent as usual", got == {"l/3": "site-slurm", "l/4": "site-slurm2", "l/5": "site-slurm"})
got, res = pick([ctq("o/3", step="p1")], [site("site-res", dict(gpu=1))], only={"o/3": dict(to="site-res", restart=False)})
ok("only, an executor its step's place does not allow: not sent, say so", got == {} and res["why"]["o/3"].startswith("moved to site-res, which cannot take it"))
got, _ = pick([ctq("o/4")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], held={"o/4": ["site-slurm"]},
              only={"o/4": dict(to="site-res", restart=True)})
ok("only with restart: progress elsewhere does not tie it", got == {"o/4": "site-res"})
got, res = pick([ctq("o/5")], [site("site-res", dict(gpu=1)), site("site-slurm", dict(gpu=1))], held={"o/5": ["site-slurm"]},
                only={"o/5": dict(to="site-res", restart=False)})
ok("only without restart, half-done elsewhere: not sent there", got == {})
got, _ = pick([ctq("i/1", inputs=["in/a"])], [site("site-res", dict(gpu=1)), site("site-slurm2", dict(gpu=1), ready=["in/a"])],
              sizes={"in/a": 5.0})
ok("inputs already there first (whatever the preference)", got == {"i/1": "site-slurm2"})
got, res = pick([ctq("i/2", inputs=["in/b"])], [site("site-res", dict(gpu=1))], sizes={"in/b": None})
ok("input not on the store: not sent, say which is missing", got == {} and "input not on the store: in/b" in res["why"]["i/2"])
# space: after inputs + outputs (out_gb, default proto.OUT_GB) at least keep remains; executors on one disk share the budget
disk = (("fake", "dev1"), 50.0)
got, res = pick([ctq("g/1", inputs=["in/c"]), ctq("g/2", order=2, inputs=["in/d"])],
                [site("site-res", dict(gpu=5), root=disk, keep=15), site("site-slurm", dict(gpu=5), root=disk, keep=15)],
                sizes={"in/c": 20.0, "in/d": 20.0})
ok("space: the first fits (50-20-10>=15), the second on the same disk fits nowhere (recorded in noroom: relay reports tqroom; merely full is not recorded)",
   got == {"g/1": "site-res"} and "no room" in res["why"]["g/2"]
   and "site-slurm: no room" in res["why"]["g/2"] and res["noroom"] == ["g/2"])
got, _ = pick([ctq("g/3", inputs=["in/c"], out_gb=1)], [site("site-res", dict(gpu=1), root=(("a", 1), 30.0), keep=5)],
              sizes={"in/c": 20.0})
ok("space: the spec's out_gb is used when set", got == {"g/3": "site-res"})
got, res = pick([ctq("g/4", inputs=["in/c"], out_gb=1)], [site("site-res", dict(gpu=1), root=(("a", 1), 25.0), keep=5)],
                sizes={"in/c": 20.0})
ok("space: inputs and outputs are both charged to the root (25-20-1 < 5)", got == {} and "no room" in res["why"]["g/4"])
got, res = pick([ctq("g/5", inputs=["in/c"])], [site("site-res", dict(gpu=1), root=(("a", 1), 30.0), keep=15, busy=True)],
                sizes={"in/c": 20.0})
ok("space: an executor holding tasks of its own gets the space back when they finish, so too little space is a wait, not noroom",
   got == {} and "no room" in res["why"]["g/5"] and res["noroom"] == [])
w = site("site-res", dict(gpu=1), root=(("a", 1), 20.0), keep=15).fit(ctq("z/1"), dict(device="gpu", env="base"), {}, {})
ok("space: fit returns a structured reason (kind noroom, the text unchanged for display)", w is not None and w.kind == "noroom"
   and str(w).startswith("no room (after "))
idle = {"gpu": [dict(key="old/1", nice=100, out=10.0), dict(key="old/2", nice=100, out=10.0)]}
sp_ = site("site-res", dict(gpu=0), idle=idle)
got, res = pick([ctq("w/1", nice=50), ctq("w/2", nice=50, order=2)], [sp_])
ok("when full: a more important task swaps in for a prepared unclaimed one (one per kind per pass)", got == {"w/1": "site-res"}
   and [(a["key"], b["key"]) for a, b in sp_.swaps] == [("old/1", "w/1")] and "full" in res["why"]["w/2"])
got, _ = pick([ctq("n/1", nice=-1), ctq("n/2", nice=-1, order=2)], [site("site-res", dict(gpu=0))])
ok("nice < 0 does not take a slot", got == {"n/1": "site-res", "n/2": "site-res"})
got, _ = pick([ctq("u/a", nice=-1), ctq("n/a", order=2)], [site("site-res", dict(gpu=1))])
ok("nice < 0 leaves the free slots of nice >= 0 tasks unchanged", got == {"u/a": "site-res", "n/a": "site-res"})
got, _ = pick([ctq("u/1", nice=-1)], [site("site-res", dict(gpu=0)), site("site-slurm", dict(gpu=1))])
ok("nice < 0: an executor with a free slot before a full preferred one", got == {"u/1": "site-slurm"})
got, _ = pick([ctq(f"u/{i}", nice=-1, order=i) for i in range(7)],
              [site("site-res", dict(gpu=1), cap=dict(gpu=1)), site("site-slurm", dict(gpu=2), cap=dict(gpu=2))])
ok("nice < 0 batch: free slots in preference order, then the least loaded per ready slot, so it spreads instead of piling onto the first",
   [got[f"u/{i}"] for i in range(7)] == ["site-res", "site-slurm", "site-slurm", "site-res", "site-slurm", "site-slurm", "site-res"])
got, _ = pick([ctq("d/1"), ctq("d/2", nice=-1, order=2)], [site("site-res", dict(gpu=1), drained=dict(gpu="away")), site("site-slurm", dict(gpu=1))])
ok("drained kind: never sent there, whatever the nice; the next executor takes it", got == {"d/1": "site-slurm", "d/2": "site-slurm"})
got, res = pick([ctq("d/3"), ctq("d/4", device="cpu", order=2)], [site("site-res", dict(gpu=1, cpu=1), drained=dict(gpu="away"))])
ok("drained kind: only that kind stops; the reason is in why", got == {"d/4": "site-res"} and "gpu workers drained (away)" in res["why"]["d/3"])
got, res = pick([ctq("e/1", env="stats")], [site("site-res", dict(gpu=1), envs=("base",)), site("site-slurm", dict(gpu=1))])
ok("executor without the env is not used, go to the next", got == {"e/1": "site-slurm"})
got, res = pick([ctq("e/0", env=[])], [site("site-res", dict(gpu=1), envs=())])
ok("a task without env needs no env ready", got == {"e/0": "site-res"})
got, _ = pick([ctq("k/g")], [site("site-res", dict(cpu=1)), site("site-slurm", dict(gpu=1))])
ok("executor without this worker kind is not used", got == {"k/g": "site-slurm"})
got, res = pick([ctq("b/1")], [site("site-res", dict(gpu=1), block=lambda k, sp: "bundle cannot read it"), site("site-slurm", dict(gpu=1))])
ok("blocked executor is not used", got == {"b/1": "site-slurm"})
ok("nice beats half-done", list(pick([ctq("o/1", nice=60), ctq("o/2", nice=50, order=2)], [site("site-res", dict(gpu=1))],
                                     held={"o/1": ["site-res"]})[0]) == ["o/2"])
ok("data_sizes: bytes measured on the store -> GB; missing or no match -> None",
   R.data_sizes(["a", "b", "c", "a"], lambda ps: {"a": dict(n=2, size=3e9), "b": dict(n=0, size=0)}) == {"a": 3.0, "b": None, "c": None})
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
probe = R.SL.probe("site-slurm")
ok("job-count probe uses the jobs gpu qos and reads no squeue command column", "for q in long;" in probe and "%o" not in probe)

# files on that side unreadable (spec.collect stuck): count as progress, do not hand out as new
st = {"src": {"site-slurm": {"tasks": {}, "stuck": ["k/1"]}, "hub": {"tasks": {}}}}
ok("progress: an unreadable task counts as progress; other tasks as usual", R.progress(st, "k/1") and not R.progress(st, "k/2"))
st = {"src": {"site-slurm": {"tasks": {}, "errors": {"k/1": "OSError: x"}}, "hub": {"tasks": {}}}}
ok("progress: a task that failed to read (spec.collect errors) also counts as progress", R.progress(st, "k/1") and not R.progress(st, "k/2"))


# an env made from a workspace env file: built on demand on the executor it is sent to
WSE = R.proto.WS_ENV_PREFIX + "a" * R.proto.WS_ENV_HASH
sr, ss = site("site-res", dict(gpu=1), ws={}), site("site-slurm", dict(gpu=1), ws={})
got, res = pick([ctq("w/1", env=WSE)], [sr, ss])
ok("workspace env not built on the first that fits: not sent, a build is asked there only, the step says so",
   got == {} and sr.builds == {WSE} and ss.builds == set() and "not built here yet, building it" in res["why"]["w/1"], (res, sr.builds, ss.builds))
sr = site("site-res", dict(gpu=1), ws={WSE: dict(state=R.proto.ENV_STATE["building"])})
got, res = pick([ctq("w/1", env=WSE)], [sr])
ok("being built there: waits, no second build", got == {} and sr.builds == set() and "being built here" in res["why"]["w/1"], res)
sr = site("site-res", dict(gpu=1), ws={WSE: dict(state=R.proto.ENV_STATE["failed"], why="No matching distribution for six==99")})
ss = site("site-slurm", dict(gpu=1), ws={})
got, res = pick([ctq("w/1", env=WSE)], [sr, ss])
ok("its build failed on one: the reason is shown and the next executor builds it", got == {} and sr.builds == set() and ss.builds == {WSE}
   and "failed to build here: No matching distribution" in res["why"]["w/1"], res)
sr, ss = site("site-res", dict(gpu=1), ws={}), site("site-slurm", dict(gpu=1), envs=("base", WSE), ws={})
got, res = pick([ctq("w/1", env=WSE)], [sr, ss])
ok("built on one already: sent there, nothing built", got == {"w/1": "site-slurm"} and sr.builds == ss.builds == set(), res)
sr = site("site-res", dict(gpu=0), ws={})
got, res = pick([ctq("w/1", env=WSE)], [sr])
ok("no free slot: no build asked", got == {} and sr.builds == set() and "full" in res["why"]["w/1"], res)
sr = site("site-res", dict(gpu=1), ws={})
got, res = pick([ctq("p/1", env="nosuch")], [sr])
ok("a plain env name not ready: not sent, nothing built (as before)", got == {} and sr.builds == set() and "env nosuch not ready" in res["why"]["p/1"], res)

fixture.finish()

#!/usr/bin/env python3
"""Test spec resolving (config and experiment tables from testdata/): queue/spec.py, recipes.py, experiments.py. No machine connection.

    python3 queue/test_spec.py
"""
import itertools
import json
import os
import shlex
import subprocess
import sys
import time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from testdata import fixture  # noqa: E402
fixture.use()
import experiments as E  # noqa: E402
import spec as S  # noqa: E402
import proto  # noqa: E402
import cfg  # noqa: E402
QR = cfg.rel("queue")  # queue/ under the repo root (scripts/taskq/queue when embedded, queue in a standalone checkout)

ok = fixture.ok


def raises(fn):
    try:
        fn()
    except S.SpecError:
        return True
    return False


# ---------------- recipe toy (a plugin recipe) ----------------
s = S.resolve("toy", {"ds": "D111_beta", "variant": "V_save_n470", "frag": "1"})
ok("toy: key, out and env defaults", s["key"] == "D111_beta/V_save_n470/1"
   and s["out"] == "results/D111_beta/V_save_n470__PlanM__full/frag_1"
   and s["env"] == "base" and s["inputs"] == ["prepared/D111_beta"])
ok("toy: command filled from params", s["cmd"] == f"bash {QR}/testdata/bin/toy_train.sh D111_beta full 1 PlanM V_save_n470")
ok("toy: {data}, {repo} left for run time", "{data}" in s["vars"]["DEMO_RESULTS"] and "{repo}" in s["vars"]["DEMO_CODE"])
ok("missing required param (frag): error", raises(lambda: S.resolve("toy", {"ds": "D101_alpha"})))
ok("misspelled param name: error", raises(lambda: S.resolve("toy", {"ds": "D101_alpha", "frag": "0", "variantt": "x"})))
ok("no such recipe: error", raises(lambda: S.resolve("nope", {})))
s2 = S.resolve("toy", {"ds": "D101_alpha", "frag": "0", "env": "alt2", "vars": {"SPLITS_DIR": "x"}})
ok("a param overrides a same-named field: env replaced, vars merged", s2["env"] == "alt2" and s2["vars"]["SPLITS_DIR"] == "x" and "DEMO_RESULTS" in s2["vars"])
ok("a plan param goes into the model dir", S.resolve("toy", {"ds": "D101_alpha", "frag": "0", "plan": "PlanP"})["out"]
   == "results/D101_alpha/V_save__PlanP__full/frag_0")

# ---------------- a task param named after a field sets it ----------------
import recipes as RCP  # noqa: E402
RCP.RECIPES["fixed"] = dict(params=dict(name=RCP.REQUIRED, seed=RCP.REQUIRED, n="100"),
                            key="fixed/{name}/{seed}", env="base", cmd="bash bin/count.sh {n} {data}/fixed/{name}/seed_{seed}",
                            out="fixed/{name}/seed_{seed}", done=["DONE"], resume=["ckpt.json"])
CL = dict(name="a", seed="0")
_cl = S.resolve("fixed", dict(CL, key="fixed/b/0", place=["site-res"], res={"cpus": 2}, device="cpu", cmd="echo hi; true",
                              vars={"X": "1"}, done=["x"]))
ok("any recipe: a task param named after a field sets that field (key, place, res, device, cmd, vars, done)",
   (_cl["key"], _cl["place"], _cl["res"], _cl["device"], _cl["cmd"], _cl["vars"], _cl["done"])
   == ("fixed/b/0", ["site-res"], {"cpus": 2}, "cpu", "echo hi; true", {"X": "1"}, ["x"]))
try:
    S.resolve("fixed", dict(CL, nn="3"))
    _why = ""
except S.SpecError as e:
    _why = str(e)
ok("a param the recipe does not list and that names no field -> error naming it and the recipe's params", "nn" in _why and "seed" in _why)
del RCP.RECIPES["fixed"]
ok("command recipe: a task sets any field, its command included", S.resolve("command", dict(
    key="o/a", cmd="echo hi; true", env="base", out="o/a", done="DONE", resume="c*", inputs_cmd="echo x"))["inputs_cmd"] == "echo x")

# ---------------- command recipe ----------------
c = S.resolve("command", {"key": "misc/a", "cmd": "python x.py --out {data}/misc/a", "env": "base", "out": "misc/a",
                          "done": ["model.pt"], "inputs": ["other/stuff"]})
ok("command: task supplies key, cmd, out and done", c["key"] == "misc/a" and c["done"] == ["model.pt"]
   and c["inputs"] == ["other/stuff"] and "{data}" in c["cmd"] and "archive" not in c)
ok("command: a param that names no field -> error", raises(lambda: S.resolve("command", {"key": "misc/a", "cmd": "true", "env": "base",
                                                                                         "out": "misc/a", "done": "D", "extra": "1"})))
ok("command: missing cmd is an error", raises(lambda: S.resolve("command", {"key": "a", "env": "x", "out": "a", "done": "x"})))

# ---------------- common spec fields ----------------
G = dict(key="guest/x", cmd="python3 t.py", env="base", out="guest/x", done="DONE")
g = S.resolve("command", dict(G, inputs="guest/in", res={"gpus": "1", "mem": "16G"}, resume="ckpt_*.pt", progress="progress_json"))
ok("spec: inputs and resume become lists, device alone selects GPU", g["inputs"] == ["guest/in"]
   and g["device"] == "gpu" and g["res"] == {"mem": "16G"} and g["resume"] == ["ckpt_*.pt"])
g0 = S.resolve("command", G)
ok("a new task cannot request an individual backup", raises(lambda: S.resolve("command", dict(G, archive=True))))
RCP.RECIPES["legacy"] = dict(RCP.RECIPES["command"], archive=True)
ok("a pre-upgrade plugin can load without carrying its old backup flag into new tasks", "archive" not in S.resolve("legacy", G))
del RCP.RECIPES["legacy"]
ok("spec: command sends its inputs whole and checks only done markers (no pick, no verify), needs a GPU, empty res, no checkpoint, no archive, any machine",
   g0["pick"] is None and g0["verify"] is None and g0["trained"] == [] and g0["device"] == "gpu" and g0["res"] == {} and g0["resume"] is None and "archive" not in g0
   and g0["place"] is None and g0["inputs"] == [])
p = S.parse_kv(["env=base, alt"])
sent = S.sendable(S.resolve("command", {**G, **p}))
ok("comma-separated env names reach the worker in order",
   sent["env"] == ["base", "alt"] and S.envs_of(S.from_sent({**sent, **p})) == ["base", "alt"])
ok("legacy backup flags stay out of worker specs and output inventories",
   "archive" not in S.sendable(dict(sent, archive=True)) and "archive" not in S.outputs(dict(sent, archive=True)))
invalid = {
    "key": ("..", "a/../b", "--help", "-x/y", "a\nb", "a b", "a//b", "/a", "a/", "./a"),
    "res": [dict(gpus=n) for n in (2, "2", -1, 1.5)] + [dict(gpu=1), dict(cpus="many"), dict(mem="lots"),
                                                       dict(gpu_mem="nan"), dict(cpus=2.5)],
    "device": ["gup"],
    "inputs": [["../etc"], [f"guest/in/{i:06d}.dat" for i in range(8000)]],
    "out": ("/abs/x", "../x", "a/../../x", "a/./b", "a\nb", "/etc"),
    "done": ([], ["../DONE"], ["/DONE"], ["ok|../x"]),
    "env": (["base", 7], [" "], "base,,alt"),
    "fetch": (dict(extra=["sub/*.json"]), dict(also=["../x"]), dict(exclude="x")),
    "out_gb": ("big", -1, "inf"),
    "hours": ("nan", "inf", "0", -1, "long"),
    "quiet_min": ("0", -5, "1.5", 2.5, "x", True),
    "resumable": ["maybe"],
}
for field, cases in invalid.items():
    for value in cases:
        override = {field: value}
        ok(f"invalid {field}={str(value)[:50]!r} is rejected both on submit and receipt",
           raises(lambda: S.resolve("command", {**G, **override})) and raises(lambda: S.from_sent({**S.sendable(g), **override})))
ok("fits: unstated items are not checked; CPU, memory or GPU memory over the limit -> not claimed", S.fits({"cpus": 64, "mem": "200G", "gpu_mem": 90})[0]
   and not S.fits({"cpus": 64}, cpus=16)[0] and not S.fits({"mem": "200G"}, mem_mb_=64 * 1024)[0]
   and not S.fits({"gpu_mem": 40}, gpu_mem=32)[0] and S.fits({"cpus": 8, "mem": "32G", "gpu_mem": 20}, 16, 64 * 1024, 80)[0]
   and S.mem_mb("2T") == 2 * 1024 ** 2)
legacy = {"wait_gpu": "120", "gpus": 1, "cpus": "2"}
w = S.resolve("command", dict(G, device="cpu", res=legacy))
ok("legacy GPU hints are kept in submitted params only, preserving device and other requirements",
   w["res"] == {"cpus": 2} and w["device"] == "cpu" and w["params"]["res"] == legacy
   and "WAIT_GPU" not in S.shell_lines(w, "/d") and S.from_sent(dict(S.sendable(w), res=legacy)) == S.sendable(w))
valid = S.resolve("command", dict(G, key="D101_alpha/V-save.n4+x/0", out="guest/x/", done=["sub/DONE|ALT"],
                                  fetch={"extra": ["*.json"], "also": ["guest/y"]}, out_gb="5"))
ok("valid key, relative paths and numeric text survive the round trip", S.from_sent(S.sendable(valid)) == S.sendable(valid)
   and valid["key"] == "D101_alpha/V-save.n4+x/0" and valid["out"] == "guest/x/" and valid["out_gb"] == "5")
_q = S.resolve("command", dict(G, quiet_min="120", hours="80.5", resumable="true"))
ok("quiet_min, hours and resumable: strings from k=v params become numbers and true / false; unset: none, none, false",
   (_q["quiet_min"], _q["hours"], _q["resumable"]) == (120, 80.5, True)
   and S.resolve("command", dict(G, resumable=False))["resumable"] is False
   and [S.resolve("command", G)[k] for k in ("quiet_min", "hours", "resumable")] == [None, None, False])
ok("shell: TASK_QUIET is the spec's quiet_min (empty when unset), also from a spec sent to an executor",
   "TASK_QUIET=120" in S.shell_lines(S.from_sent(S.sendable(_q)), "/d").splitlines()
   and "TASK_QUIET=''" in S.shell_lines(S.resolve("command", G), "/d").splitlines()
   and "TASK_QUIET=''" in S.shell_lines({k: v for k, v in S.sendable(g).items() if k != "quiet_min"}, "/d").splitlines())
ok("a received spec keeps the task name", S.from_sent(S.sendable(g))["key"] == "guest/x")
ok("params named data or repo (expanded at run time) -> error", raises(lambda: S.resolve("command", dict(G, data=["x"])))
   and raises(lambda: S.resolve("command", dict(G, repo="r"))))
ok("spec: unknown progress -> error", raises(lambda: S.resolve("command", dict(G, progress="tqdm"))))
ok("toy: also resume, one GPU, inputs copied locally, progress read by the plugin's reader", s["resume"]
   and s["res"] == {"local_inputs": 1} and s["device"] == "gpu" and s["progress"] == "toy_log"
   and s["pick"] == s["verify"] == "toy" and s["trained"] == [": Epoch time:"])
sl = S.shell_lines(s, "/d").splitlines()
ok("shell: TASK_INPUTS holds absolute input paths (array), TASK_LOCAL follows res.local_inputs", f"TASK_INPUTS=(/d/prepared/{s['params']['ds'] if 'params' in s else s['inputs'][0].split('/')[-1]})" in sl
   and "TASK_LOCAL=1" in sl and "TASK_LOCAL=0" in S.shell_lines(S.resolve("command", G), "/d").splitlines())
raw = dict(S.resolve("command", G), params=dict(G, note="{model}_frag{frag}_"))
ok("shell: {names} left as-is in params are not expanded and do not error", "TASK_LOCAL=0" in S.shell_lines(raw, "/d").splitlines())
gr = fixture.tmpdir()
gs = {k: g.get(k) for k in S.COLLECT_FIELDS}
gd = os.path.join(gr, "guest/x")
os.makedirs(gd)
open(os.path.join(gd, "train.log"), "w").write("starting\n")
f0 = S.collect([gs], gr)["tasks"]["guest/x"]
ok("collect: no PROGRESS.json, no checkpoint -> no progress", not f0["resumable"] and all(r["epochs_done"] == 0 for r in f0["runs"]))
open(os.path.join(gd, "PROGRESS.json"), "w").write('{"done": 3, "total": 10}')
f1 = S.collect([gs], gr)["tasks"]["guest/x"]
ok("collect: PROGRESS.json -> 3 of 10 epochs done", max(r["epochs_done"] for r in f1["runs"]) == 3
   and any(r.get("total") == 10 for r in f1["runs"]))
open(os.path.join(gd, "PROGRESS.json"), "w").write("{broken")
ok("collect: broken PROGRESS.json -> no error, no progress", max(r["epochs_done"] for r in S.collect([gs], gr)["tasks"]["guest/x"]["runs"]) == 0)
open(os.path.join(gd, "ckpt_0003.pt"), "w").close()
ok("collect: a checkpoint in resume -> resumable", S.collect([gs], gr)["tasks"]["guest/x"]["resumable"])
# A command without its own progress reader: the progress file it writes (TASKQ_PROGRESS) gives done/total, and the points seen
# across collects (PROGRESS_CACHE) give the rate for an estimated finish
cs = {k: S.resolve("command", dict(G, key="guest/c", out="guest/c")).get(k) for k in S.COLLECT_FIELDS}
cd = os.path.join(gr, "guest/c")
os.makedirs(cd)
open(os.path.join(cd, "run.log"), "w").write("x\n")
cs["log"] = "*.log"
pf, pc = os.path.join(cd, proto.PROGRESS_FILE), os.path.join(gr, proto.PROGRESS_CACHE)
c0 = S.collect([cs], gr)["tasks"]["guest/c"]
ok("collect: command without a progress file -> its log runs as before, no progress, no cache entry",
   len(c0["runs"]) == 1 and c0["runs"][0]["epochs_done"] == 0 and "guest/c" not in S.progress_cache(gr))
t1 = time.time() - 1200
open(pf, "w").write('{"done": 2, "total": 10}')
os.utime(pf, (t1, t1))
c1 = S.collect([cs], gr)["tasks"]["guest/c"]
p1 = S.progress_of(c1)
ok("collect: progress file -> one run (2 of 10, end = the newer of it and the log), 20%, no finish time from one point",
   len(c1["runs"]) == 1 and c1["runs"][0]["epochs_done"] == 2 and c1["runs"][0]["total"] == 10
   and c1["runs"][0]["end"] == c0["runs"][0]["end"] and p1["frac"] == 0.2 and p1["eta"] is None)
open(pf, "w").write('{"done": 4, "total": 10}')
os.utime(pf, (t1 + 600, t1 + 600))
c2 = S.collect([cs], gr)["tasks"]["guest/c"]
p2 = S.progress_of(c2)
want = datetime.fromtimestamp(int(t1) + 600 + 1800)
ok("collect: a second point -> finish estimated from the rate (2 per 10 min, 6 left -> 30 min after the last write)",
   p2["frac"] == 0.4 and p2["eta"] is not None and abs((p2["eta"] - want).total_seconds()) <= 2
   and [n for _, n in S.progress_cache(gr)["guest/c"]["points"]] == [2, 4])
c2b = S.collect([cs], gr)["tasks"]["guest/c"]
ok("collect: unchanged progress file -> same points", c2b["runs"][0]["tl"] == c2["runs"][0]["tl"])
open(pf, "w").write('{"done": 1, "total": 10}')
os.utime(pf, (t1 + 900, t1 + 900))
ok("collect: progress file went back (rewritten from the start) -> points start over",
   [n for _, n in S.collect([cs], gr)["tasks"]["guest/c"]["runs"][0]["tl"]] == [1])
open(pf, "w").write('{"done": 5, "total": 10, "phase": "Prediction"}')
now_stage = S.collect([cs], gr)["tasks"]["guest/c"]
ok("a new phase never inherits its predecessor's rate", S.progress_of(now_stage)["eta"] is None)
open(pf, "w").write(json.dumps(dict(done=60, total=100, phase="Prediction", started=int(t1), initial=40)))
os.utime(pf, (t1 + 300, t1 + 300))
resume = S.collect([cs], gr)["tasks"]["guest/c"]
ok("resume at 40%, gain 20% in 300 sec, remaining 600 sec", abs(S.progress_of(resume)["eta"].timestamp() - t1 - 900) < 2)
ok("progress predating the current claim gives no ETA", S.progress_of(dict(resume, since=t1+301))["eta"] is None)
old_tz = os.environ.get("TZ")
before_rollback = datetime(2026, 11, 1, 5, 45, tzinfo=timezone.utc).timestamp()
try:
    os.environ["TZ"] = "EST5EDT,M3.2.0/2,M11.1.0/2"
    time.tzset()
    absolute = [[before_rollback, 10], [before_rollback + 1800, 20], [before_rollback + 3600, 30]]
    wall = [[time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(at)), e] for at, e in absolute]
    series = dict(end=wall[-1][0], tl=wall, tl_epoch=absolute, epochs_done=30, total=50)
    outcomes = []
    for zone in ("UTC0", "Etc/GMT-8", "EST5EDT,M3.2.0/2,M11.1.0/2"):
        os.environ["TZ"] = zone
        time.tzset()
        p = S.progress_of(dict(runs=[series], since=before_rollback+90))
        outcomes.append((p["eta"].timestamp(), p["last"].timestamp()))
        ok("resume cutoff compares absolute point times in " + zone,
           S.progress_of(dict(runs=[series], since=before_rollback+1900))["eta"] is None)
    ok("new progress carries absolute sample time and keeps the legacy human timeline; DST and Hub zone do not change ETA",
       outcomes == [(before_rollback+7200, before_rollback+3600)] * 3 and series["tl"][1][0] < series["tl"][0][0]
       and resume["runs"][-1]["tl_epoch"][-1][0] >= t1 + 299)
finally:
    if old_tz is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = old_tz
    time.tzset()

for _d in ("gone/a", "other/b"):
    os.makedirs(os.path.join(gr, _d))
    open(os.path.join(gr, _d, proto.PROGRESS_FILE), "w").write('{"done": 1, "total": 5}')
old_pts = dict(S.progress_cache(gr), **{"gone/a": [[time.time() - proto.PROGRESS_KEEP - 60, 1]], "other/b": [[time.time(), 3]],
                                        "other/d": [[time.time(), 3]]})
open(pc, "w").write(json.dumps(old_pts))
open(pf, "w").write('{"done": 2, "total": 10}')
S.collect([cs], gr)
_pc = S.progress_cache(gr)
ok("cache: entries of other callers kept while recent and their file is there; old ones, or whose file is gone, dropped",
   {"guest/c", "other/b"} <= set(_pc) and not {"gone/a", "other/d"} & set(_pc))
open(pc, "w").write("{broken")
ok("cache: broken -> no error, rebuilt", S.collect([cs], gr)["tasks"]["guest/c"]["runs"][0]["epochs_done"] == 2
   and set(S.progress_cache(gr)) == {"guest/c"})
open(pc, "w").write(json.dumps({"guest/c": [["x", None]], "bad": 5}))
ok("cache: damaged entries -> ignored, no error", S.collect([cs], gr)["tasks"]["guest/c"]["runs"][0]["epochs_done"] == 2)
os.remove(pf)
open(pc, "w").write(json.dumps({"gone/a": [[time.time() - proto.PROGRESS_KEEP - 60, 1]]}))
S.collect([cs], gr)
ok("cache: nothing recent left -> file removed", not os.path.exists(pc))
# Storage hangs: one task's file cannot be read -> that task goes to stuck and is skipped; others read normally; total wait is bounded
import threading  # noqa: E402
hang = threading.Event()
S.PROGRESS["hang"] = lambda p: hang.wait(30) or {}
hs = dict(gs, key="guest/hang", out="guest/hang", progress="hang")
os.makedirs(os.path.join(gr, "guest/hang"), exist_ok=True)
open(os.path.join(gr, "guest/hang", "train.log"), "w").write("x\n")
t0 = time.time()
rh = S.collect([hs, gs], gr, wait=0.5)
ok("collect: one task cannot be read -> stuck, not waited for, other tasks fine", rh.get("stuck") == ["guest/hang"] and "guest/x" in rh["tasks"]
   and "guest/hang" not in rh["tasks"] and time.time() - t0 < 5)
ok("collect: all readable -> no stuck", "stuck" not in S.collect([gs], gr, wait=5))
hang.set()
del S.PROGRESS["hang"]

from unittest.mock import patch  # noqa: E402
blocked = threading.Event()
started = []
start_thread = threading.Thread.start

def count_start(thread):
    started.append(thread)
    return start_thread(thread)

def blocked_probe(*args):
    blocked.wait(30)

with patch.object(S, "one_task", blocked_probe), patch.object(S, "seg_logs", return_value=[]), patch.object(threading.Thread, "start", count_start):
    batch = [dict(gs, key=f"task/{n}") for n in range(500)]
    t0 = time.monotonic()
    bounded = S.collect(batch, gr, wait=0.2)
    # A saturated executor may not run a worker before the deadline. Count actual thread starts
    # rather than scheduling order. The blocked probe still takes 30 seconds if awaited by mistake.
    ok("collect: fixed concurrency, one deadline, unscheduled jobs also stuck",
       1 < len(started) <= S.COLLECT_READERS + 1 and len(bounded["stuck"]) == 500 and time.monotonic() - t0 < 5)
blocked.set()
for mode in ("read", "write"):
    gate = threading.Event()
    reached = threading.Event()
    def slow_cache(root, seen=None, now=None, **kwargs):
        if (now is None) == (mode == "read"):
            reached.set()
            gate.wait(5)
        return {}
    with patch.object(S, "progress_cache", slow_cache):
        t0 = time.monotonic()
        reading = S.collect([gs], gr, wait=0.3)
        ok(f"collect: cache {mode} fits the same time budget without losing readable tasks",
           reached.is_set() and time.monotonic() - t0 < 2 and "guest/x" in reading["tasks"])
    gate.set()
# Read error: recorded in errors (with reason), not stuck; without wait the whole collect does not fail either
S.INFO["boom"] = lambda fd: 1 / 0
bs = dict(gs, key="guest/boom", out="guest/x", info="boom")
for w in (None, 5):
    rb = S.collect([bs, gs], gr, wait=w)
    ok(f"collect (wait={w}): one task fails to read -> errors with reason, not stuck, others fine",
       "ZeroDivisionError" in rb.get("errors", {}).get("guest/boom", "") and "stuck" not in rb and "guest/x" in rb["tasks"]
       and "guest/boom" not in rb["tasks"])
del S.INFO["boom"]
# spec.py command-line errors: a bad spec -> one line, exit 2; done cannot read the data dir -> exit 5
SP = [sys.executable, os.path.join(HERE, "spec.py")]
bad = dict(S.sendable(S.resolve("command", G)), cmd="run {nope}")
r = subprocess.run(SP + ["shell", "--spec", __import__("json").dumps(bad)], capture_output=True, text=True)
ok("spec.py shell: unknown {name} in the spec -> one line, exit 2", r.returncode == 2 and "nope" in r.stderr and "Traceback" not in r.stderr)
r = subprocess.run(SP + ["shell"], capture_output=True, text=True)
ok("spec.py shell without args -> exit 2, no traceback", r.returncode == 2 and "Traceback" not in r.stderr)
gone = os.path.join(gr, "not_mounted")
r = subprocess.run(SP + ["done", "--spec", __import__("json").dumps(S.sendable(S.resolve("command", G)))], capture_output=True, text=True,
                   env=dict(os.environ, TASKQ_DATA=gone))
ok("spec.py done: data dir unreadable -> one line, exit 5 (check again later)", r.returncode == 5 and "Traceback" not in r.stderr and r.stderr.strip())
import refill as RF  # noqa: E402
ok("refill.site_progress: a checkpoint alone (no epochs) counts as progress", RF.site_progress(dict(final=False, runs=[dict(epochs_done=0)], resumable=True))
   and not RF.site_progress(dict(final=False, runs=[dict(epochs_done=0)], resumable=False)))
src = {"src": {"res-host": {"tasks": {"guest/x": dict(final=False, runs=[dict(epochs_done=0, end=None)], resumable=True)}},
               "slurm-login": {"tasks": {}}}}
ok("refill.progress: a checkpoint alone counts as progress", RF.progress(src, "guest/x") and not RF.progress(src, "guest/y"))

# ---------------- template values in commands, env var names ----------------
ok("fill: {name} as is, {name:q} shell-quoted (one word); ${X} left to the shell; a plain word is not quoted",
   S.fill("echo {x:q} {x} ${x} {y:q}", {"x": "a b; c", "y": "plain"}) == "echo 'a b; c' a b; c ${x} plain"
   and S.fill("{d:q}", {"d": ["a", "b"]}) == shlex.quote(str(["a", "b"])) and S.fill("{d}", {"d": ["a", "b"]}) == ["a", "b"])
ok("fill: {data:q} is kept at resolve and expanded quoted on the executor",
   S.fill("ls {data:q}", {}) == "ls {data:q}" and S.expand("ls {data:q} {data}", "/d d") == "ls '/d d' /d d")
ok("fill: an unknown {name:q} is an error like {name}", raises(lambda: S.fill("x {nope:q}", {"a": "1"})))
_pw = os.path.join(fixture.tmpdir(), "pwned")
RCP.RECIPES["quoted"] = dict(params=dict(x=RCP.REQUIRED, y="", model="{x}/m", qm="{x:q}"), key="quoted/k", env="base",
                             cmd="printf '%s|' {y:q} {model}", out="quoted/k", done=["DONE"])
_cq = S.resolve("quoted", dict(x="D1/a", y=f"it's $(touch {_pw}); `id` \"q\""))
_out = subprocess.run(["bash", "-c", _cq["cmd"]], capture_output=True, text=True).stdout
ok("{y:q} takes any value as one word, the shell runs none of it; {model} through a default goes in as is",
   _out == f"it's $(touch {_pw}); `id` \"q\"|D1/a/m|" and not os.path.exists(_pw))
RCP.RECIPES["quoted"]["cmd"] = "printf '%s|' {qm}"
_cq = S.resolve("quoted", dict(x=f"a; touch {_pw}"))
ok("a default that quotes ({x:q}) passes any value as one word",
   subprocess.run(["bash", "-c", _cq["cmd"]], capture_output=True, text=True).stdout == f"a; touch {_pw}|" and not os.path.exists(_pw))
_cq = S.resolve("quoted", dict(x="{y}", y=f"'; touch {_pw}; '"))
ok("params are filled once: a value given as {y} takes y's value, and text filled in is not read as a template again (quoting holds)",
   _cq["names"]["x"] == f"'; touch {_pw}; '" and subprocess.run(["bash", "-c", _cq["cmd"]], capture_output=True, text=True).stdout
   == f"'; touch {_pw}; '|" and not os.path.exists(_pw))
ok("params that refer to each other in a loop -> error", raises(lambda: S.resolve("quoted", dict(x="{qm}"))))
del RCP.RECIPES["quoted"]
ok("command recipe: the task's own command is taken as is", S.resolve("command", dict(G, cmd="echo a; echo b | cat"))["cmd"]
   == "echo a; echo b | cat")
_bv = {"A; touch " + _pw + "; B": "1"}
ok("vars names must be shell variable names: at resolve, in a sent spec, in shell lines",
   raises(lambda: S.resolve("command", dict(G, vars=_bv))) and raises(lambda: S.resolve("command", dict(G, vars={"1A": "x"})))
   and raises(lambda: S.from_sent(dict(S.sendable(g), vars=_bv))) and raises(lambda: S.shell_lines(dict(g, vars=_bv), "/d"))
   and S.resolve("command", dict(G, vars={"_A1": "x", "b": "y"}))["vars"] == {"_A1": "x", "b": "y"})
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", json.dumps(dict(S.sendable(g), vars=_bv))],
                    capture_output=True, text=True)
ok("spec.py shell --spec: a bad vars name -> exit 2, no shell lines", _r.returncode == 2 and not _r.stdout and not os.path.exists(_pw))
_sv = dict(g, vars={"V": f"$(touch {_pw}) `id` ; x'y\"z"})
_out = subprocess.run(["bash", "-c", S.shell_lines(_sv, "/d") + "\n" + S.env_function(_sv, "/d", machine="none") + '\ntask_env; printf "%s" "$V"'],
                      capture_output=True, text=True).stdout
ok("shell lines: vars values stay literal when run_task.sh evaluates them", _out == f"$(touch {_pw}) `id` ; x'y\"z" and not os.path.exists(_pw))
_rv = dict(g, vars={"TASK_OUT": "/elsewhere", "TASK_SAFE": "../x", "TASK_CMD": "false", "PATH": "/nope", "DATA": "/d2"})
_out = subprocess.run(["bash", "-c", S.shell_lines(_rv, "/d") + "\n" + S.env_function(_rv, "/d", machine="none")
                       + '\nprintf "%s|%s|%s|" "$TASK_OUT" "$TASK_SAFE" "${DATA:-}"; command -v python3 > /dev/null && echo ok\n'
                       + '(task_env; printf "%s|%s|%s" "$TASK_OUT" "$PATH" "$DATA")'], capture_output=True, text=True).stdout
ok("vars named like run_task.sh's own variables (TASK_*, PATH, DATA) reach only the command's env, not run_task.sh's",
   _out.splitlines() == [f"/d/{g['out']}|{S.safe(g['key'])}||ok", "/elsewhere|/nope|/d2"])
_ps = {"task_vars": {"m": {"OK": "a b", "A;B": "1"}, "o": {"O": "1"}}, "task_unset": {"m": ["Z", "X Y"], "o": "W"}}
ok(".taskq.toml task_vars / task_unset: only the named machine's; names that are not shell variable names are left out; a workspace step gets neither",
   S.machine_vars("m", settings=_ps) == ["unset Z", "[[ -n ${OK:-} ]] || export OK='a b'"]
   and S.machine_vars("o", settings=_ps) == ["unset W", "[[ -n ${O:-} ]] || export O=1"]
   and S.machine_vars("x", settings=_ps) == [] and S.machine_vars("m", ws=True, settings=_ps) == [])
ok(".taskq.toml task_vars / task_unset: read from the project file for the machine named",
   S.machine_vars("site-res") == ["unset DEMO_UNSET", "[[ -n ${DEMO_FAST:-} ]] || export DEMO_FAST=1",
                                  "[[ -n ${DEMO_FAST_LOADER:-} ]] || export DEMO_FAST_LOADER=1"] and S.machine_vars("hub") == [])

# ---------------- done check ----------------
root = fixture.tmpdir()
out = os.path.join(root, s["out"])
os.makedirs(os.path.join(out, "check"))
ok("nothing there: not done", not S.is_done(s, root))
open(os.path.join(out, "check", "summary.json"), "w").write("{}")
ok("only summary.json: not done", not S.is_done(s, root))
open(os.path.join(out, "final.ckpt"), "w").close()
ok("summary.json + final.ckpt: done", S.is_done(s, root))
def oserr(fn):
    try:
        fn()
    except OSError:
        return True
    return False


ok("data dir missing (disk not mounted): error, not treated as not done", oserr(lambda: S.is_done(s, os.path.join(root, "nope"))))
real_stat = os.stat


def broken_stat(p, *a, **k):
    if str(p).startswith(out):
        raise OSError(70, "Communication error on send")
    return real_stat(p, *a, **k)


os.stat = broken_stat
ok("result dir unreadable (BeeGFS down, errno 70): error", oserr(lambda: S.is_done(s, root)))
os.stat = real_stat

# ---------------- command-line args round-trip ----------------
args = S.kv_args("command", {"key": "a", "done": ["x", "y|z"]})
ok("kv_args -> parse_kv round-trips (lists as JSON)", S.parse_kv(args[1:]) == {"key": "a", "done": ["x", "y|z"]})
args = S.kv_args("command", {"key": "{ds}_r25", "tag": "[draft", "e": ""})
ok("a value starting with { or [ that is not JSON stays text", S.parse_kv(args[1:]) == {"key": "{ds}_r25", "tag": "[draft", "e": ""})

# ---------------- outputs (out, done, fetch are interpreted only here) ----------------
o = S.outputs(dict(key="a/b/0", out="/res/a//b/", done="x|y", fetch=dict(also=["pred/a/"], exclude=["big.pth"], extra=["*.json"]),
                   archive=dict(drop=["*"])))
ok("outputs: out and also normalised to relative paths, string done becomes one item, | splits alternatives, part log prefix",
   o == dict(outs=["res/a/b", "pred/a"], done=[["x", "y"]], exclude=["big.pth"], extra=["*.json"],
             logs="logs/tasks/a__b__0__"))
o2 = S.outputs(dict(out="r", done=[], archive=None))
ok("outputs: no fetch, empty done, no archive, no key", o2 == dict(outs=["r"], done=[], exclude=[], extra=[], logs=None))
o3 = S.outputs(dict(out="r", done=["a", "b|c"]))
ok("done_with: every item required, one alternative in an item suffices", S.done_with(o3, {"a", "c"}.__contains__) and not S.done_with(o3, {"b", "c"}.__contains__))
ok("done_missing: lists missing items (original form)", S.done_missing(o3, {"a"}.__contains__) == ["b|c"])
ok("done_with: empty done -> caller's empty", S.done_with(o2, lambda a: False) and not S.done_with(o2, lambda a: False, empty=False))
import site_ops as SO  # noqa: E402
ok("done rule: proto.done_items takes a string or a list, None is empty", proto.done_items("x|y") == [["x", "y"]]
   and proto.done_items(["a", "b|c"]) == [["a"], ["b", "c"]] and proto.done_items(None) == [])
_dd = fixture.tmpdir()
os.makedirs(os.path.join(_dd, "r"))
open(os.path.join(_dd, "r", "c"), "w").close()
ok("done rule: spec (on outputs) and site_ops (on files) give the same answer as proto.done_missing",
   S.done_missing(o3, lambda a: os.path.exists(os.path.join(_dd, "r", a))) == SO.done_missing(_dd, "r", o3["done"])
   == proto.done_missing(o3["done"], {"c"}.__contains__) == ["a"])
_now = 10 ** 9
ok("worker_holds: a worker with a fresh beat or a fresh task log holds the task; no worker or both stale does not",
   proto.worker_holds(dict(worker="w", beat=_now - 10), _now)
   and proto.worker_holds(dict(worker="w", beat=0, task_log_age=1), _now)
   and not proto.worker_holds(dict(worker="w", beat=0, task_log_age=proto.FRESH_LOG + 1), _now)
   and not proto.worker_holds(dict(beat=_now), _now))
ok("hours: durations for people", proto.hours(3 * 3600) == "3 hours" and proto.hours(3600) == "1 hour" and proto.hours(5400) == "1.5 hours")
_tl = [["2026-01-01 00:00:00", 10], ["2026-01-01 01:00:00", 20]]
_pg = S.progress_of(dict(final=False, runs=[dict(epochs_done=20, total=40, end="x", tl=_tl)]))
ok("progress_of: fraction from epochs / total, ETA from the latest run's speed, last point",
   _pg["frac"] == 0.5 and _pg["epochs"] == 20 and _pg["total"] == 40 and str(_pg["eta"]) == "2026-01-01 03:00:00"
   and str(_pg["last"]) == "2026-01-01 01:00:00")
_p0 = S.progress_of(dict(final=False, runs=[dict(epochs_done=0, total=40, end=None)]))
ok("progress_of: before the first epoch 0.0 (total known); done -> 1.0 and no ETA; no total -> None; no record -> empty",
   _p0["frac"] == 0.0 and S.progress_of(dict(final=True, runs=[dict(epochs_done=40, total=40, end="x", tl=_tl)]))["frac"] == 1.0
   and S.progress_of(dict(final=True, runs=[dict(epochs_done=40, total=40, end="x", tl=_tl)]))["eta"] is None
   and S.progress_of(dict(final=False, runs=[dict(epochs_done=3, end=None)]))["frac"] is None
   and S.progress_of(None) == dict(frac=None, eta=None, last=None, epochs=0, total=None))
_os = dict(S.sendable(S.resolve("command", dict(G, fetch=dict(extra=["*.json"])))))
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "outputs", "--spec", json.dumps(_os), "--sh"], capture_output=True, text=True)
_sh = _r.stdout.splitlines()
ok("spec.py outputs --spec <JSON> --sh: KEY, OUTS, EXTRA, TEST",
   _r.returncode == 0 and "KEY=guest/x" in _sh and "OUTS=(guest/x)" in _sh and "EXTRA=('*.json')" in _sh
   and not any(x.startswith("ARCHIVE=") for x in _sh) and any(x.startswith("TEST=") and "DONE" in x for x in _sh))
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "outputs", "--spec", json.dumps(_os)], capture_output=True, text=True)
ok("spec.py outputs --spec <JSON>: JSON same as outputs()", _r.returncode == 0 and json.loads(_r.stdout) == S.outputs(_os))
# --stdin: the arguments (a JSON list) or the spec (a JSON object) on stdin instead of the command line
_ss = dict(S.sendable(S.resolve("command", dict(G, vars={"TOKEN": "s3cr3t"}))))
_sp = [sys.executable, os.path.join(HERE, "spec.py")]


def _sp_run(*a, inp=None, **kw):
    return subprocess.run(_sp + list(a), input=inp, capture_output=True, text=True, **kw)


_want = _sp_run("shell", "--spec", json.dumps(_ss))
_got = [_sp_run("shell", "--stdin", inp=json.dumps(["--spec", json.dumps(_ss)])), _sp_run("shell", "--stdin", inp=json.dumps(_ss)),
        _sp_run("shell", "--stdin", inp=json.dumps(S.kv_args("command", dict(G, vars={"TOKEN": "s3cr3t"}))))]
ok("spec.py shell --stdin: a JSON list of the arguments (either form) or a spec object on stdin, same shell lines as on the command line",
   _want.returncode == 0 and "s3cr3t" in _want.stdout and all((x.returncode, x.stdout) == (0, _want.stdout) for x in _got))
_gd = fixture.tmpdir()
_dn = [_sp_run("done", "--stdin", inp=json.dumps(["--spec", json.dumps(_ss)]), env=dict(os.environ, TASKQ_DATA=_gd))]
os.makedirs(os.path.join(_gd, "guest/x"))
open(os.path.join(_gd, "guest/x/DONE"), "w").close()
_dn.append(_sp_run("done", "--stdin", inp=json.dumps(_ss), env=dict(os.environ, TASKQ_DATA=_gd)))
_o = _sp_run("outputs", "--stdin", "--sh", inp=json.dumps(_os))
ok("spec.py done / outputs --sh --stdin: same answers as with --spec", [x.returncode for x in _dn] == [1, 0]
   and _o.returncode == 0 and _o.stdout.splitlines() == _sh)
ok("spec.py shell --stdin: not JSON, an empty list or a list of non-strings -> exit 2, no traceback",
   all(r.returncode == 2 and "Traceback" not in r.stderr and not r.stdout
       for r in (_sp_run("shell", "--stdin", inp="nope"), _sp_run("shell", "--stdin", inp="[]"), _sp_run("shell", "--stdin", inp="[1]"))))


# ---------------- experiment table ----------------
ts = E.tasks()
exps = E.load()[0]
ok(f"experiment table expands to {len(ts)} tasks (= sum of each combinations), keys unique",
   len(ts) == sum(len(list(itertools.product(*(e.get("each") or {}).values()))) for e in exps) and len(set(ts)) == len(ts))
_rt = E.resolve_task
E.resolve_task = lambda recipe, params, exp=None: dict(key="/".join(f"{k}={v}" for k, v in sorted(params.items())),  # noqa: E731
                                                     names={k: str(v) for k, v in params.items()})
_ex = dict(id="gx", exp="GX", recipe="command", params=dict(p="1"), each=dict(seed=["1", "2"], frag=["0", "1", "2"]))
_t = E.expand(_ex)
ok("each: one task per combination (2 x 3), params hold the values, each records them",
   len(_t) == 6 and _t[0]["params"] == dict(p="1", seed="1", frag="0") and _t[-1]["each"] == dict(seed="2", frag="2"))
ok("each: only expands the given values; a param in only not in each -> error",
   [t["each"] for t in E.expand(_ex, dict(frag=["2"]))] == [dict(seed="1", frag="2"), dict(seed="2", frag="2")]
   and raises(lambda: E.expand(_ex, dict(lr=["1"]))))
ok("each: label = id + _<first letter><value> per param; no each -> id only",
   E.label(_ex, _t[1]) == "gx_s1_f1" and E.label(dict(id="gy"), E.expand(dict(id="gy", exp="GY", recipe="command", params={}))[0]) == "gy")
_g = E.group_names(_ex)
ok("each: experiment-wide names have <param>_list; {<param>_list:q} quotes it",
   _g["frag_list"] == "0 1 2" and S.fill("x {frag_list:q}", _g) == "x '0 1 2'" and _g["seed_list"] == "1 2" and "frag" not in _g
   and _g["p"] == "1")
E.resolve_task = _rt
_lab = {E.label(E.experiment(t["exp"]), t) for t in ts.values()}
ok("experiment table labels = <id>_f<part>",
   _lab == {f"{t['exp']}_f{t['params']['frag']}" if "frag" in t["params"] else t["exp"] for t in ts.values()})
ok("every task resolves and has env and output", all(t["spec"].get("env") and t["spec"].get("out") for t in ts.values()))
um = ts["D101_alpha/V_m/1"]["spec"]
sw = ts["D101_alpha/V_s/0"]["spec"]
ok("arch_m and arch_s state their own env", um["env"] == "alt2" and sw["env"] == "alt")
ok("toy task key = ds/variant/frag, out is results/<model>/frag_<part>",
   all(t["spec"]["out"] == "results/{0}/{1}__{p}__full/frag_{2}".format(*k.split("/"), p=t["params"].get("plan", "PlanM"))
       for k, t in ts.items() if t["recipe"] == "toy"))
ok("experiment metrics enter the spec (read by the ledger)", set(um.get("metrics", {})) == {"val_A", "val_B"})
ok("env_of: find a model's env from the experiment table",
   E.env_of("/x/D101_alpha/V_s__PlanM__full") == "alt")
try:
    E.env_of("/x/D999_x/foo")
    ok("env_of: a model not in the tables is an error (does not default to base)", False)
except S.SpecError as err:
    ok("env_of: a model not in the tables is an error (does not default to base), suggests MODEL_ENV", "MODEL_ENV" in str(err))
r = subprocess.run([sys.executable, os.path.join(HERE, "experiments.py"), "env-of", "/x/D999_x/foo"], capture_output=True, text=True)
ok("experiments.py env-of: not in the tables -> non-zero exit, message on stderr (predict.sh stops)", r.returncode != 0 and "MODEL_ENV" in r.stderr and not r.stdout)


# ---------------- experiment declarations: other scripts look them up by model dir, never guess by name ----------------
M = "/x/{}/V_save__PlanM__full"
ok("names_of: t24cov skips the four external sets G and uses t24_splits.json",
   E.names_of(M.format("D155_gamma_ecov"), "skip_ext", "splits") == ["G-A G-B G-C G-D", "t24_splits.json"])
ok("names_of: t22a only tests held-out G-A", E.names_of(M.format("D151_gamma_loA"), "only_ext") == ["G-A"])
ok("names_of: the t0 model skips nothing and has no split", E.names_of(M.format("D101_alpha"), "skip_ext", "only_ext", "splits") == ["", "", ""])
ok("names_of: a model not in the tables is an error (no guessing)", raises(lambda: E.names_of("/x/D999_x/foo", "skip_ext")))
ok("every experiment has a nice", all(isinstance(e.get("nice"), int) for e in exps if e["rq"] == "demo"))
ok("every experiment with an oof step has a split file", all(e["names"]["splits"] for e in exps if e["rq"] == "demo"
                                     and any(s["name"] == "oof" for s in e["group_after"])))
import importlib.util  # noqa: E402
spec_ = importlib.util.spec_from_file_location("demo_exps", os.path.join(fixture.EXPS, "demo", "experiments.py"))
R = importlib.util.module_from_spec(spec_)
spec_.loader.exec_module(R)
x = R._x("toy", "T99", "Toy", "base", "D999_x", 0, steps=R.OOF5 + ["ens"] + R.PROBE, splits="s.json", probe="p")


# field checks on experiment tables: unknown fields are errors naming the experiment, field and allowed ones
class _Mod:
    def __init__(self, exps, final=()):
        self.EXPERIMENTS, self.FINAL = exps, list(final)


def _field_err(mod):
    try:
        for st in mod.FINAL:
            E.check_step(f"step {st.get('name')} in x/experiments.py FINAL", st)
        for e in mod.EXPERIMENTS:
            E.check_experiment("x/experiments.py", e)
    except S.SpecError as err:
        return str(err)
    return None


_e = R._x("toy", "T99", "Toy", "base", "D999_x", 0)
ok("field check: demo table experiments are known", _field_err(_Mod(R.EXPERIMENTS, R.FINAL)) is None and _field_err(_Mod([_e])) is None)
_bad = dict(_e, nicee=1)
_m = _field_err(_Mod([_bad]))
ok("field check: misspelled field in an experiment -> error naming file, experiment, field, allowed", bool(_m) and "x/experiments.py" in _m and "toy" in _m
   and "nicee" in _m and "group_after" in _m)
_m = _field_err(_Mod([dict(_e, after=[dict(R.INFER, out_bg=75)])]))
ok("field check: misspelled out_bg in a step -> error naming step, allowed (out_gb)",
   bool(_m) and "out_bg" in _m and "infer" in _m and "out_gb" in _m)
ok("field check: a step with quiet_min, hours and resumable is fine",
   _field_err(_Mod([dict(_e, after=[dict(R.INFER, quiet_min=90, hours=80, resumable=True)])])) is None)
_m = _field_err(_Mod([dict(_e, group_after=[[R.OOF, R.PAIRED]])]))
ok("field check: a list of lists in group_after -> error (order follows inputs)", bool(_m) and "group_after" in _m)
_m = _field_err(_Mod([dict(_e, group_after=[dict(R.OOF, only=dict(frag=["0"]))])]))
ok("field check: only on an experiment-wide step -> error", bool(_m) and "only" in _m)
_m = _field_err(_Mod([dict(_e, after=[dict(R.INFER, only=dict(seed=["0"]))])]))
ok("field check: a param in only not in each -> error", bool(_m) and "only" in _m and "frag" in _m)
_m = _field_err(_Mod([dict(_e, after=[dict(R.EVAL, device="tpu")])]))
ok("field check: device not gpu / cpu -> error", bool(_m) and "device" in _m)
_m = _field_err(_Mod([dict(_e, after=[{k: v for k, v in R.INFER.items() if k != "done"}])]))
ok("field check: missing required done in a step -> error", bool(_m) and "done" in _m)
_m = _field_err(_Mod([_e], [dict(R.FINAL[0], rerun_if_newr=["x"])]))
ok("field check: misspelled field in a FINAL step -> error", bool(_m) and "rerun_if_newr" in _m)
ok("field check: res, device, verify, out_gb, temp, rerun may be written directly in a step",
   _field_err(_Mod([dict(_e, after=[dict(R.INFER, res={}, device="gpu", verify="toy_infer", out_gb=1, temp=["x"], rerun=True)])])) is None)
ok("field check: a step's verify that is not in recipes.py VERIFY -> error naming it",
   "verify nope is not in recipes.py VERIFY" in (_field_err(_Mod([dict(_e, after=[dict(R.INFER, verify="nope")])])) or ""))

ok("_x: steps expand into per-part and experiment-level steps (flat list, order from inputs)",
   [s["name"] for s in x["after"]] == ["infer", "eval"]
   and [s["name"] for s in x["group_after"]] == ["oof", "paired", "ens", "p1", "p2", "p2cmp"])


def bad(**kw):
    try:
        R._x("toy", "T99", "Toy", "base", "D999_x", 0, **kw)
    except ValueError:
        return True
    return False


ok("_x: unknown step name, oof without splits, P1 without probe all error",
   bad(steps=["infer", "evl"]) and bad(steps=["oof"]) and bad(steps=["p1"]))

# Model-specific readers live in the plugin's readers/: present in the tables after load
ok("readers: toy_log, toy_debug loaded into PROGRESS, INFO", "toy_log" in S.PROGRESS and "toy_debug" in S.INFO)
ok("readers: duplicate names -> error", raises(lambda: S.load_readers({"a.py": "PROGRESS={'toy_log': None}"})))
_dup = fixture.tmpdir()
os.makedirs(os.path.join(_dup, "readers"))
open(os.path.join(_dup, "readers", "toy.py"), "w").write("PROGRESS = {}\n")
_pl = os.environ.get("TASKQ_PLUGINS")
os.environ["TASKQ_PLUGINS"] = os.pathsep.join(filter(None, [_pl, _dup]))
try:
    ok("readers: two plugin dirs with the same readers/toy.py -> error, later does not replace earlier", raises(S.reader_sources))
finally:
    os.environ.pop("TASKQ_PLUGINS")
    if _pl is not None:
        os.environ["TASKQ_PLUGINS"] = _pl
rr = fixture.tmpdir()
ns = S.resolve("toy", {"ds": "D1_x", "variant": "tr", "frag": "0"})
od = os.path.join(rr, ns["out"])
os.makedirs(od)
open(os.path.join(od, "train_log_1.txt"), "w").write(
    "2026-10-01 10:00:00.1: Epoch 0\n2026-10-01 10:05:00.1: Epoch time: 300 s\n2026-10-01 10:05:01.1: Epoch 1\n")
_lg = os.path.join(rr, "logs", "tasks", S.safe(ns["key"]) + proto.SAFE + "123_" + proto.LOG_PART + "1.log")
os.makedirs(os.path.dirname(_lg))
open(_lg, "w").write("job 123_1\nx: Epoch time: 300 s\n")
rc = S.collect([{k: ns.get(k) for k in S.COLLECT_FIELDS}], rr)
ok("collect: toy_log reads 1 epoch done; a part log under logs/tasks counts as one epoch done",
   rc and rc["tasks"][ns["key"]]["runs"][0]["epochs_done"] == 1
   and [x["trained"] for x in rc["seglogs"] if x["name"] == os.path.basename(_lg)] == [True])
open(os.path.join(od, proto.PROGRESS_FILE), "w").write('{"done": 7, "total": 9}')
ok("collect: a task with its own progress reader ignores a progress file in its out dir (training progress unchanged)",
   S.collect([{k: ns.get(k) for k in S.COLLECT_FIELDS}], rr)["tasks"][ns["key"]]["runs"] == rc["tasks"][ns["key"]]["runs"]
   and not os.path.exists(os.path.join(rr, proto.PROGRESS_CACHE)))
os.remove(os.path.join(od, proto.PROGRESS_FILE))

old_log = "job__run__gpu__7_part1.log"
ok("part logs use the deepest known task even when the old worker name includes separators",
   S.part_key(old_log, {"job", "job__run"}) == "job__run" and not S.part_key(old_log, {"other"}))
_cache = os.path.join(rr, proto.SEGLOG_CACHE)
_cl = json.load(open(_cache))["logs"]
ok("seg_logs: what was read from each part log is kept in SEGLOG_CACHE", _cl.get(os.path.basename(_lg), [0] * 5)[2:4] == ["job 123_1", True])
_un = os.path.join(os.path.dirname(_lg), S.safe(ns["key"]) + proto.SAFE + "124_" + proto.LOG_PART + "1.log")
open(_un, "w").write("job 124_1\n")
_seg = lambda: {x["name"]: (x["first"], x["trained"]) for x in S.seg_logs(rr)}  # noqa: E731
ok("seg_logs: a new untrained log is read", _seg()[os.path.basename(_un)] == ("job 124_1", False))
_st = os.stat(_lg)
open(_lg, "w").write("JOB 999_9\nx: Epoch time: 300 s\n")
os.utime(_lg, ns=(_st.st_atime_ns, _st.st_mtime_ns))
ok("seg_logs: same size and mtime -> not reread", _seg()[os.path.basename(_lg)] == ("job 123_1", True))
open(_lg, "a").write("more\n")
ok("seg_logs: a trained log that grew -> not reread (stays trained, first line kept)", _seg()[os.path.basename(_lg)] == ("job 123_1", True))
open(_lg, "w").write("job 125_1\n")
ok("seg_logs: a trained log that shrank -> reread", _seg()[os.path.basename(_lg)] == ("job 125_1", False))
open(_un, "a").write("DONE\n")
ok("seg_logs: an untrained log that changed -> reread", _seg()[os.path.basename(_un)] == ("job 124_1", True))
os.remove(_un)
ok("seg_logs: a removed log leaves the output and the cache",
   os.path.basename(_un) not in _seg() and os.path.basename(_un) not in json.load(open(_cache))["logs"])
open(_lg, "w").write("job 126_1\nstep ok\n")
ok("seg_logs: a log of no given task counts only DONE_LINE", _seg()[os.path.basename(_lg)] == ("job 126_1", False))
_mk = lambda m: {x["name"]: x["trained"] for x in S.seg_logs(rr, [dict(key=ns["key"], trained=m)])}[os.path.basename(_lg)]  # noqa: E731
ok("seg_logs: the same log read with its task's trained marks -> reread, a line holding one counts", _mk(["step ok"]) is True)
ok("seg_logs: a trained log stays trained when listed again without its task or with other marks",
   _seg()[os.path.basename(_lg)] == ("job 126_1", True) and _mk(["other"]) is True)
open(_lg, "w").write("job 125_1\n")
open(_cache, "w").write("{broken")
ok("seg_logs: broken cache -> read everything, no error", _seg()[os.path.basename(_lg)] == ("job 125_1", False)
   and json.load(open(_cache))["logs"])
_mv = _lg + ".away"
os.rename(_lg, _mv)
ok("seg_logs: no part log left -> cache removed", S.seg_logs(rr) == [] and not os.path.exists(_cache))
os.symlink(_mv, _lg)
os.mkfifo(_un)
ok("seg_logs skips pipes and links", not _seg())
os.unlink(_lg)
os.unlink(_un)
open(_lg, "w").write("API_KEY=private\n")
ok("only job headers enter the status cache", _seg()[os.path.basename(_lg)] == ("", False))
os.replace(_mv, _lg)
open(_lg, "w").write("job 123_1\nx: Epoch time: 300 s\n")
rc = S.collect([{k: ns.get(k) for k in S.COLLECT_FIELDS}], rr)

# spec.py collect --json: site_ops on the store and executors read progress through it
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "collect", "--json"], capture_output=True, text=True,
                    input=json.dumps({"specs": [{k: ns.get(k) for k in S.COLLECT_FIELDS}], "root": rr, "wait": 30}))
_cj = S.json_in(_r.stdout)
ok("spec.py collect --json: stdin spec and data dir -> one @@JSON line with version, otherwise same as collect()",
   _r.returncode == 0 and len(_r.stdout.strip().splitlines()) == 1 and _cj["version"] == S.P.VERSION
   and {k: v for k, v in _cj.items() if k != "version"} == rc)
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "collect"], capture_output=True, text=True, input="{}")
_r2 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "collect", "--json"], capture_output=True, text=True, input="[1]")
ok("spec.py collect: without --json, bad input -> exit 2", _r.returncode == 2 and _r2.returncode == 2)

# inputs_cmd can use core commands (bin/taskq) and lib like a task command: works when cron's PATH has no taskq
_path = os.environ["PATH"]
os.environ["PATH"] = "/usr/bin:/bin"
try:
    _li = S.listed_inputs("command -v taskq; echo $TASKQ_LIB", "/nonexistent")
finally:
    os.environ["PATH"] = _path
ok("inputs_cmd: core bin/ first on PATH, TASKQ_LIB is the core queue/ (like run_task.sh gives a task command)",
   _li == [os.path.join(os.path.dirname(HERE), "bin", "taskq"), HERE])

data_for_env = fixture.tmpdir()
vars_for_env = dict(PATH="/custom-fixture-bin", TASKQ_DATA="ignored-data", TASKQ_LIB="ignored-lib", TASKQ_EXTRA="custom-value")
listed = S.listed_inputs("printf '%s\\n' \"$PATH\" \"$TASKQ_DATA\" \"$TASKQ_LIB\" \"$TASKQ_EXTRA\"", data_for_env, vars_for_env)
ok("inputs command reserves the real data/core, preserves additional env, and prepends the core to a declared PATH",
   listed == [os.path.join(S.CORE, "bin") + os.pathsep + "/custom-fixture-bin", data_for_env, S.HERE, "custom-value"], listed)

fixture.finish()

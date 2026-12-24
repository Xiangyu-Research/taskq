#!/usr/bin/env python3
"""Test frozen step validation and progress readers. No machine connection.

    python3 queue/test_spec.py
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from testdata import fixture  # noqa: E402
fixture.use()
import common as C  # noqa: E402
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


from testdata.sample import step  # noqa: E402
# ---------------- command recipe ----------------
c = step({"key": "misc/a", "cmd": "python x.py --out {data}/misc/a", "env": "base", "out": "misc/a",
                          "done": ["model.pt"]})
ok("command: task supplies key, cmd, out and done", c["key"] == "misc/a" and c["done"] == ["model.pt"]
   and c["inputs"] == [] and "{data}" in c["cmd"] and "archive" not in c)
ok("command: a param that names no field -> error", raises(lambda: step({"key": "misc/a", "cmd": "true", "env": "base",
                                                                                         "out": "misc/a", "done": "D", "extra": "1"})))
ok("command: missing cmd is an error", raises(lambda: step({"key": "a", "env": "x", "out": "a", "done": "x"})))

# ---------------- common spec fields ----------------
G = dict(key="guest/x", cmd="python3 t.py", env="base", out="guest/x", done="DONE", log="train.log")
g = step(dict(G, res={"mem": "16G"}, progress="progress_json"))
ok("spec: device alone selects GPU", g["inputs"] == [] and g["device"] == "gpu" and g["res"] == {"mem": "16G"})
g0 = step(G)
ok("a new task cannot request an individual backup", raises(lambda: step(dict(G, archive=True))))
ok("spec: command sends its inputs whole and checks only done markers (no pick, no verify), needs a GPU, empty res, no archive",
   "pick" not in g0 and "verify" not in g0 and g0["trained"] == [] and g0["device"] == "gpu" and g0["res"] == {} and "archive" not in g0
   and g0["inputs"] == [] and not {"place", "hours", "resume", "resumable"} & set(g0))
for retired in ({"place": ["site-res"]}, {"hours": 3}, {"resume": ["*.ckpt"]}, {"resumable": True}):
    ok(f"retired field {next(iter(retired))} is rejected on submission", raises(lambda: step(dict(G, **retired))))
p = {"env": "base, alt"}
sent = S.sendable(step({**G, **p}))
ok("comma-separated env names reach the worker in order",
   sent["env"] == ["base", "alt"] and S.envs_of(S.from_sent({**sent, **p})) == ["base", "alt"])
ok("legacy backup flags stay out of worker specs and output inventories",
   "archive" not in S.sendable(dict(sent, archive=True)))
invalid = {
    "key": ("..", "a/../b", "--help", "-x/y", "a\nb", "a b", "a//b", "/a", "a/", "./a"),
    "res": [dict(gpus=n) for n in (2, "2", -1, 1.5)] + [dict(gpu=1), dict(cpus=2), dict(mem="lots"),
                                                       dict(gpu_mem="nan")],
    "device": ["gup"],
    "inputs": [["../etc"], [f"guest/in/{i:06d}.dat" for i in range(8000)]],
    "out": ("/abs/x", "../x", "a/../../x", "a/./b", "a\nb", "/etc"),
    "done": ([], ["../DONE"], ["/DONE"], ["ok|../x"]),
    "env": (["base", 7], [" "], "base,,alt"),
    "fetch": (dict(extra=["sub/*.json"]), dict(also=["../x"]), dict(exclude="x")),
    "out_gb": ("big", -1, "inf"),
    "quiet_min": ("0", -5, "1.5", 2.5, "x", True),
}
for field, cases in invalid.items():
    for value in cases:
        override = {field: value}
        ok(f"invalid {field}={str(value)[:50]!r} is rejected both on submit and receipt",
           raises(lambda: step({**G, **override})) and raises(lambda: S.from_sent({**S.sendable(g), **override})))
ok("compare: a requirement against unproven capacity is unproven, one above it a shortfall, one within it neither",
   S.compare({"mem": "200G", "gpu_mem": 90}) == ([], ["mem", "gpu_mem"]) and S.compare({}) == ([], [])
   and S.compare({"mem": "200G"}, mem_mb=64 * 1024) == ([("mem", 200 * 1024, 64 * 1024)], [])
   and S.compare({"gpu_mem": 40}, gpu_mem=32)[0] and S.compare({"mem": "32G", "gpu_mem": 20}, 64 * 1024, 80) == ([], [])
   and S.compare({"gpu_mem": 40}, mem_mb=1) == ([], ["gpu_mem"])
   and C.memory_mb("2T") == 2 * 1024 ** 2)
_cpu_gpu = dict(S.sendable(g), device="cpu", res={"gpu_mem": 8})
try:
    S.from_sent(_cpu_gpu)
    _why = ""
except S.SpecError as e:
    _why = str(e)
ok("a cpu task that requires GPU memory, which no cpu worker ever proves, is refused at admission with the reason; a stored"
   " one is still read, and the same rule is the pipeline's", "never proves GPU memory" in _why
   and S.from_sent(_cpu_gpu, stored=True)["res"] == {"gpu_mem": 8.0}
   and S.from_sent(dict(_cpu_gpu, device="gpu"))["device"] == "gpu"
   and S.unprovable("cpu", {"gpu_mem": None}) is None and S.unprovable(None, {"gpu_mem": 1}))
for removed in ("wait_gpu", "gpus"):
    bad = {removed: 1}
    ok(f"reject removed {removed} on submission and receipt",
       raises(lambda: step(dict(G, res=bad))) and raises(lambda: S.from_sent(dict(S.sendable(g), res=bad))))
valid = step(dict(G, key="D101_alpha/V-save.n4+x/0", out="guest/x/", done=["sub/DONE|ALT"],
                                  out_gb="5"))
ok("valid key, relative paths and numeric text survive the round trip", S.from_sent(S.sendable(valid)) == S.sendable(valid)
   and valid["key"] == "D101_alpha/V-save.n4+x/0" and valid["out"] == "guest/x/" and valid["out_gb"] == "5")
_q = step(dict(G, quiet_min="120"))
ok("quiet_min: a string from k=v params becomes a number; unset: none", _q["quiet_min"] == 120 and step(G)["quiet_min"] is None)
ok("the worker receives quiet_min directly with its frozen task", S.from_sent(S.sendable(_q))["quiet_min"] == 120)
ok("a received spec keeps the task name", S.from_sent(S.sendable(g))["key"] == "guest/x")
ok("params named data or repo (expanded at run time) -> error", raises(lambda: step(dict(G, data=["x"])))
   and raises(lambda: step(dict(G, repo="r"))))
ok("a frozen step needs no local progress plugin to execute", S.from_sent(dict(g, progress="remote_reader"))["progress"] == "remote_reader")
s = step(dict(G, out="s", done=["check/summary.json", "final.ckpt"], trained=[": Epoch time:"],
              progress="toy_log"))
ok("toy: one GPU, progress read by the plugin's reader", s["res"] == {} and s["device"] == "gpu" and s["progress"] == "toy_log"
   and s["trained"] == [": Epoch time:"])
ok("removed input options rejected on receipt", all(raises(lambda: S.from_sent(dict(g, **bad))) for bad in
   [dict(res={"local_inputs": 1}), dict(inputs_cmd="ls"), dict(input_manifest="path"), dict(inputs=["dir"])]))
raw = dict(step(G), params=dict(G, note="{model}_frag{frag}_"))
ok("shell: {names} left as-is in params are not expanded and do not error", "TASK_WS=1" in S.shell_lines(raw, "/d").splitlines())
gr = fixture.tmpdir()
gs = {k: g.get(k) for k in S.COLLECT_FIELDS}
gd = os.path.join(gr, "guest/x")
os.makedirs(gd)
open(os.path.join(gd, "train.log"), "w").write("starting\n")
f0 = S.collect([gs], gr)["tasks"]["guest/x"]
ok("collect: no PROGRESS.json -> no progress", "resumable" not in f0 and all(r["epochs_done"] == 0 for r in f0["runs"]))
open(os.path.join(gd, "PROGRESS.json"), "w").write('{"done": 3, "total": 10}')
f1 = S.collect([gs], gr)["tasks"]["guest/x"]
ok("collect: PROGRESS.json -> 3 of 10 epochs done", max(r["epochs_done"] for r in f1["runs"]) == 3
   and any(r.get("total") == 10 for r in f1["runs"]))
open(os.path.join(gd, "PROGRESS.json"), "w").write("{broken")
ok("collect: broken PROGRESS.json -> no error, no progress", max(r["epochs_done"] for r in S.collect([gs], gr)["tasks"]["guest/x"]["runs"]) == 0)
# A command without its own progress reader: the progress file it writes (TASKQ_PROGRESS) gives done/total, and the points seen
# across collects (PROGRESS_CACHE) give the rate for an estimated finish
cs = {k: step(dict(G, key="guest/c", out="guest/c")).get(k) for k in S.COLLECT_FIELDS}
cd = os.path.join(gr, "guest/c")
os.makedirs(cd)
open(os.path.join(cd, "run.log"), "w").write("x\n")
cs["log"] = "*.log"
pf, pc = os.path.join(cd, proto.PROGRESS_FILE), os.path.join(gr, proto.PROGRESS_CACHE)
c0 = S.collect([cs], gr)["tasks"]["guest/c"]
ok("collect: command without a progress file -> its log runs as before, no progress, no cache entry",
   len(c0["runs"]) == 1 and c0["runs"][0]["epochs_done"] == 0 and "guest/c" not in S.progress_cache(gr))
ws = dict(cs, ws="/workspace", log=None)
S.load_readers({"sample": """
def workspace_progress(directory, part_logs):
    return dict(done=4, total=10, at=1200, initial=2, started=1000, phase="evaluation")
"""})
S.WORKSPACE_PROGRESS[:0] = [lambda *_: 1 / 0, lambda *_: dict(done=11, total=10, at=1200)]
sample = S.collect([ws], gr)["tasks"]["guest/c"]
ok("workspace reader supplies progress and ETA after failed and invalid readers",
   sample["runs"][0]["phase"] == "evaluation" and S.progress_of(sample)["frac"] == 0.4
   and S.progress_of(sample)["eta"] == 1800)
ok("only workspace commands without explicit readers or logs use the fallback",
   all(not S.task_runs(x, gr, cd, {}) for x in (dict(ws, ws=None), dict(ws, progress="progress_json"), dict(ws, log="absent"))))
open(pf, "w").write('{"done": 0, "total": 9}')
ok("an explicit progress file wins even at zero", S.task_runs(ws, gr, cd, {})[0]["total"] == 9)
open(pf, "w").write('{"total": 8}')
ok("an incomplete progress file cannot mask a valid workspace reader", S.task_runs(ws, gr, cd, {})[0]["total"] == 10)
S.WORKSPACE_PROGRESS.clear()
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
want = int(t1) + 600 + 1800
ok("collect: a second point -> finish estimated from the rate (2 per 10 min, 6 left -> 30 min after the last write)",
   p2["frac"] == 0.4 and p2["eta"] is not None and abs(p2["eta"] - want) <= 2
   and [n for _, n in S.progress_cache(gr)["guest/c"]["points"]] == [2, 4])
wire = subprocess.run([sys.executable, S.__file__, "collect", "--json"], text=True, capture_output=True, check=True,
                      input=json.dumps(dict(specs=[cs], root=gr)))
report = C.json_frame(wire.stdout)["tasks"]["guest/c"]["runs"][0]
ok("the frozen collect protocol still exposes local samples", [v for _, v in report["tl"]] == [2, 4]
   and report["tl_epoch"] == c2["runs"][0]["tl_epoch"])
c2b = S.collect([cs], gr)["tasks"]["guest/c"]
ok("collect: unchanged progress file -> same points", "tl" not in c2b["runs"][0] and c2b["runs"][0]["tl_epoch"] == c2["runs"][0]["tl_epoch"])
open(pf, "w").write('{"done": 1, "total": 10}')
os.utime(pf, (t1 + 900, t1 + 900))
ok("collect: progress file went back (rewritten from the start) -> points start over",
   [n for _, n in S.collect([cs], gr)["tasks"]["guest/c"]["runs"][0]["tl_epoch"]] == [1])
open(pf, "w").write('{"done": 5, "total": 10, "phase": "Prediction"}')
now_stage = S.collect([cs], gr)["tasks"]["guest/c"]
ok("a new phase never inherits its predecessor's rate", S.progress_of(now_stage)["eta"] is None)
open(pf, "w").write(json.dumps(dict(done=60, total=100, phase="Prediction", started=int(t1), initial=40)))
os.utime(pf, (t1 + 300, t1 + 300))
resume = S.collect([cs], gr)["tasks"]["guest/c"]
ok("resume at 40%, gain 20% in 300 sec, remaining 600 sec", abs(S.progress_of(resume)["eta"] - t1 - 900) < 2)
ok("progress predating the current claim gives no ETA", S.progress_of(dict(resume, since=t1+301))["eta"] is None)
open(pf, "w").write(json.dumps(dict(done=70, total=100, phase="Prediction", started=int(t1), initial=40)))
os.utime(pf, (t1 + 400, t1 + 400))
after_restart = S.collect([cs], gr)["tasks"]["guest/c"]
ok("a command keeping its previous start across a restart regains a current-claim rate",
   abs(S.progress_of(dict(after_restart, since=t1+250))["eta"] - (t1+700)) < 2)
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
        outcomes.append((p["eta"], p["last"]))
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
old_pts["workspace"] = dict(workspace=True, points=[[time.time(), 1]])
open(pc, "w").write(json.dumps(old_pts))
open(pf, "w").write('{"done": 2, "total": 10}')
S.collect([cs], gr)
_pc = S.progress_cache(gr)
ok("cache: workspace observations need no progress file to survive unrelated scans", "workspace" in _pc)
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
bad = dict(S.sendable(step(G)), cmd="run {nope}")
r = subprocess.run(SP + ["shell", "--spec", __import__("json").dumps(bad)], capture_output=True, text=True)
ok("spec.py shell: unknown {name} in the spec -> one line, exit 2", r.returncode == 2 and "nope" in r.stderr and "Traceback" not in r.stderr)
r = subprocess.run(SP + ["shell"], capture_output=True, text=True)
ok("spec.py shell without args -> exit 2, no traceback", r.returncode == 2 and "Traceback" not in r.stderr)
gone = os.path.join(gr, "not_mounted")
r = subprocess.run(SP + ["done", "--spec", __import__("json").dumps(S.sendable(step(G)))], capture_output=True, text=True,
                   env=dict(os.environ, TASKQ_DATA=gone))
ok("spec.py done: data dir unreadable -> one line, exit 5 (check again later)", r.returncode == 5 and "Traceback" not in r.stderr and r.stderr.strip())
import refill as RF  # noqa: E402
ok("refill.site_progress: done epochs count as progress, none do not", RF.site_progress(dict(final=False, runs=[dict(epochs_done=2)]))
   and not RF.site_progress(dict(final=False, runs=[dict(epochs_done=0)])))
src = {"src": {"res-host": {"tasks": {"guest/x": dict(final=False, runs=[dict(epochs_done=1, end=None)])}},
               "slurm-login": {"tasks": {}}}}
ok("refill.store_progress: progress on the store's copy counts", RF.store_progress(src, "guest/x") is True and RF.store_progress(src, "guest/y") is False)

# ---------------- template values in commands, env var names ----------------
ok("executor expands only data and repo, quotes paths on request and leaves shell variables alone",
   S.expand({"cmd": ["echo {data:q} {data} ${x} {repo:q}", 1]}, "a b; c", "plain")
   == {"cmd": ["echo 'a b; c' a b; c ${x} plain", 1]})
ok("unknown path placeholders are errors", raises(lambda: S.expand("x {nope:q}", "/data")))
_pw = os.path.join(fixture.tmpdir(), "pwned")
ok("command recipe: the task's own command is taken as is", step(dict(G, cmd="echo a; echo b | cat"))["cmd"]
   == "echo a; echo b | cat")
_bv = {"A; touch " + _pw + "; B": "1"}
ok("vars names must be shell variable names: at resolve, in a sent spec, in shell lines",
   raises(lambda: step(dict(G, vars=_bv))) and raises(lambda: step(dict(G, vars={"1A": "x"})))
   and raises(lambda: S.from_sent(dict(S.sendable(g), vars=_bv))) and raises(lambda: S.shell_lines(dict(g, vars=_bv), "/d"))
   and step(dict(G, vars={"_A1": "x", "b": "y"}))["vars"] == {"_A1": "x", "b": "y"})
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", json.dumps(dict(S.sendable(g), vars=_bv))],
                    capture_output=True, text=True)
ok("spec.py shell --spec: a bad vars name -> exit 2, no shell lines", _r.returncode == 2 and not _r.stdout and not os.path.exists(_pw))
_sv = dict(g, vars={"V": f"$(touch {_pw}) `id` ; x'y\"z"})
_out = subprocess.run(["bash", "-c", S.shell_lines(_sv, "/d") + "\n" + S.env_function(_sv, "/d") + '\ntask_env; printf "%s" "$V"'],
                      capture_output=True, text=True).stdout
ok("shell lines: vars values stay literal when run_task.sh evaluates them", _out == f"$(touch {_pw}) `id` ; x'y\"z" and not os.path.exists(_pw))
_rv = dict(g, vars={"TASK_OUT": "/elsewhere", "TASK_SAFE": "../x", "TASK_CMD": "false", "PATH": "/nope", "DATA": "/d2"})
_out = subprocess.run(["bash", "-c", S.shell_lines(_rv, "/d") + "\n" + S.env_function(_rv, "/d")
                       + '\nprintf "%s|%s|%s|" "$TASK_OUT" "$TASK_SAFE" "${DATA:-}"; command -v python3 > /dev/null && echo ok\n'
                       + '(task_env; printf "%s|%s|%s" "$TASK_OUT" "$PATH" "$DATA")'], capture_output=True, text=True).stdout
ok("vars named like run_task.sh's own variables (TASK_*, PATH, DATA) reach only the command's env, not run_task.sh's",
   _out.splitlines() == [f"/d/{g['out']}|{S.safe(g['key'])}||ok", "/elsewhere|/nope|/d2"])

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

ok("done rule: proto.done_items takes a string or a list, None is empty", proto.done_items("x|y") == [["x", "y"]]
   and proto.done_items(["a", "b|c"]) == [["a"], ["b", "c"]] and proto.done_items(None) == [])
_dd = fixture.tmpdir()
os.makedirs(os.path.join(_dd, "r"))
open(os.path.join(_dd, "r", "c"), "w").close()
ok("done rule: both alternatives and actual files matter",
   not S.is_done(dict(out="r", done=["a", "b|c"]), _dd) and S.is_done(dict(out="r", done=["b|c"]), _dd))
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
   _pg["frac"] == 0.5 and _pg["epochs"] == 20 and _pg["total"] == 40 and _pg["eta"] == datetime(2026, 1, 1, 3).timestamp()
   and _pg["last"] == datetime(2026, 1, 1, 1).timestamp())
_p0 = S.progress_of(dict(final=False, runs=[dict(epochs_done=0, total=40, end=None)]))
ok("progress_of: before the first epoch 0.0 (total known); done -> 1.0 and no ETA; no total -> None; no record -> empty",
   _p0["frac"] == 0.0 and S.progress_of(dict(final=True, runs=[dict(epochs_done=40, total=40, end="x", tl=_tl)]))["frac"] == 1.0
   and S.progress_of(dict(final=True, runs=[dict(epochs_done=40, total=40, end="x", tl=_tl)]))["eta"] is None
   and S.progress_of(dict(final=False, runs=[dict(epochs_done=3, end=None)]))["frac"] is None
   and S.progress_of(None) == dict(frac=None, eta=None, last=None, epochs=0, total=None))
# --stdin: the arguments (a JSON list) or the spec (a JSON object) on stdin instead of the command line
_ss = dict(S.sendable(step(dict(G, vars={"TOKEN": "s3cr3t"}))))
_sp = [sys.executable, os.path.join(HERE, "spec.py")]


def _sp_run(*a, inp=None, **kw):
    return subprocess.run(_sp + list(a), input=inp, capture_output=True, text=True, **kw)


_want = _sp_run("shell", "--spec", json.dumps(_ss))
_got = [_sp_run("shell", "--stdin", inp=json.dumps(_ss))]
ok("spec.py shell --stdin: the spec object on stdin, same shell lines as on the command line",
   _want.returncode == 0 and "s3cr3t" in _want.stdout and all((x.returncode, x.stdout) == (0, _want.stdout) for x in _got))
_gd = fixture.tmpdir()
_dn = [_sp_run("done", "--stdin", inp=json.dumps(_ss), env=dict(os.environ, TASKQ_DATA=_gd))]
os.makedirs(os.path.join(_gd, "guest/x"))
open(os.path.join(_gd, "guest/x/DONE"), "w").close()
_dn.append(_sp_run("done", "--stdin", inp=json.dumps(_ss), env=dict(os.environ, TASKQ_DATA=_gd)))
ok("spec.py done --stdin: same answers as with --spec", [x.returncode for x in _dn] == [1, 0])
ok("spec.py shell --stdin: not JSON, or an argument list instead of the spec -> exit 2, no traceback",
   all(r.returncode == 2 and "Traceback" not in r.stderr and not r.stdout
       for r in (_sp_run("shell", "--stdin", inp="nope"), _sp_run("shell", "--stdin", inp="[]"),
                 _sp_run("shell", "--stdin", inp=json.dumps(["--spec", json.dumps(_ss)])))))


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
ns = step(dict(key="D1_x/tr/0", out="train", cmd="true", env="base", done="finished", progress="toy_log", log="train_log_*.txt", trained=[": Epoch time:"]))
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
_cj = C.json_frame(_r.stdout)
ok("spec.py collect --json: stdin spec and data dir -> one @@JSON line with version, otherwise same as collect()",
   _r.returncode == 0 and len(_r.stdout.strip().splitlines()) == 1 and _cj["version"] == S.P.VERSION
   and {k: v for k, v in _cj.items() if k != "version"} == rc)
_r = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "collect"], capture_output=True, text=True, input="{}")
_r2 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "collect", "--json"], capture_output=True, text=True, input="[1]")
ok("spec.py collect: without --json, bad input -> exit 2", _r.returncode == 2 and _r2.returncode == 2)

_odd = dict(key="ü/x'y", cmd="echo 'a b' \"$HOME\" `id` $(id); printf '%s\\n' \\ \n done", out="ü/x'y", vars={"TOKEN": "s3cr3t ünï"})
_reply = S.claim_reply(_odd["key"], _odd, "f00d")
_one = _reply.endswith("\n") and _reply.count("\n") == 1 and _reply.isascii()
try:
    _obj = json.loads(_reply)
except ValueError:
    _obj = None
ok("claim reply: one ASCII line holding one JSON object with exactly the fields of proto.CLAIM_REPLY",
   _one and isinstance(_obj, dict) and sorted(_obj) == sorted(proto.CLAIM_REPLY), _reply[:200])
ok("claim reply: quotes, $, backticks, backslashes, newlines and non-ASCII come back as the same object",
   S.read_claim(_reply) == (_odd["key"], "f00d", _odd))


def _rep(**kw):
    return json.dumps(dict(dict(key=_odd["key"], token="f00d", spec=_odd), **kw)) + "\n"


_bad = {"truncated (no final newline)": _reply[:-1], "cut inside the object": _reply[:len(_reply) // 2] + "\n",
        "the old three-line shape": "\n".join((_odd["key"], "--spec " + json.dumps(json.dumps(_odd)), "f00d")) + "\n",
        "a key starting with a dash": _rep(key="-x/y", spec=dict(_odd, key="-x/y")), "no token": _rep(token=""),
        "a token with a space": _rep(token="a b"), "a token that is not text": _rep(token=7), "an extra line": _reply + "more\n",
        "an unknown field": _rep(extra=1), "a missing field": json.dumps(dict(key=_odd["key"], token="f00d")) + "\n",
        "not an object": json.dumps([_odd["key"], "f00d", _odd]) + "\n", "empty": "", "a timeout's empty output": "\n"}
_errs = {}
for _what, _text in _bad.items():
    try:
        S.read_claim(_text)
    except S.SpecError as e:
        _errs[_what] = str(e)
ok("claim reply: a truncated or malformed reply is refused as a whole, and the error quotes nothing from it",
   set(_errs) == set(_bad) and not any("s3cr3t" in e or "f00d" in e or "ü" in e for e in _errs.values()), sorted(set(_bad) - set(_errs)))
ok("claim reply: an unusable spec (not an object, or naming another key) keeps the key and token (to settle) without a task",
   S.read_claim(_rep(spec="not json")) == (_odd["key"], "f00d", None)
   and S.read_claim(_rep(spec=dict(_odd, key="other/key"))) == (_odd["key"], "f00d", None))

fixture.finish()

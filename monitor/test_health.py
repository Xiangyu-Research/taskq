#!/usr/bin/env python3
"""Test health.py's check and push rules: fake queue, logs and clock; no machines, no real pushes.

    python3 monitor/test_health.py
"""
import json
import os
import time
import sys
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402
fixture.use()
os.environ["TASKQ_LAST"] = os.path.join(fixture.tmpdir(), "last")
os.environ["TASKQ_STATE"] = fixture.tmpdir()
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "queue"))
import health as H  # noqa: E402
import cfg  # noqa: E402
import switches as SW  # noqa: E402
import jobs as JB  # noqa: E402


def pause(machine, on=True):
    SW.put("pause", machine, "on", why_="maintenance") if on else SW.drop("pause", machine)


def auto(name, on):
    cfg.settings()["auto"][name] = on

NOW = datetime(2026, 10, 16, 12, 0)
MET2 = "D116_gamma/V_save/2"
MEN0 = "D111_beta/V_save_n470/0"
PH = "site-res"  # the resident executor in the test config (ssh fake-res-host, label res); hub is also the store
fails = 0


def ok(what, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


def ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def prog(final=False, epochs=100, end=NOW):
    return dict(final=final, runs=[dict(start=ts(end - timedelta(hours=5)), end=ts(end), epochs_done=epochs, tl=[])], metrics={}, debug={})


def wait_end(d, jid):
    end = datetime.now() + timedelta(seconds=10)
    while JB.get(d, jid)["state"] == "running" and datetime.now() < end:
        time.sleep(0.05)
    return JB.get(d, jid)


def snap(**kw):
    """Shape of gather(): the resident executor (site-res) and the hub probed; job status collected on the store (hub)."""
    s = dict(now=NOW, ok={PH: True, "hub": True},
             probe={PH: {"DISK": str(int(200e9)), "GPULOG": ts(NOW - timedelta(minutes=1)), "BOOT": "2026-10-01 08:00:00"},
                    "hub": {"BOOT": "2026-10-01 07:00:00"}},
             src={"hub": {"tasks": {}}},
             jobs={"hub": [], PH: []})
    s.update(kw)
    return s


def ids(s):
    return set(H.check(s))


# ---------------- check ----------------
ok("everything fine: no problems", ids(snap()) == set())

ok("the hub's jobs not readable here (None): no problem", ids(snap(jobs={"hub": None, PH: None})) == set())

SD, SID = fixture.tmpdir(), H.alert_id("health", "sweep", H.M.store())


def sweep(cmd):
    return JB.start(SD, f"relay_sweep:{H.M.store()}", cmd, step="relay_sweep", key=H.M.store(), to=H.M.store(),
                    label="the store's orphan sweep")


j1 = wait_end(SD, sweep("exit 3"))["id"]
P = H.check(snap(jobs={"hub": JB.jobs(SD)}))
ok("the newest orphan sweep (a hub job) failed -> reported with its job and exit code, how to read its output; pushed",
   P.get(SID, {}).get("data") == dict(job=j1, rc=3) and f"taskq jobs log {j1}" in P[SID]["msg"] and "exit 3" in P[SID]["msg"]
   and H.proto.alert_push(SID, P[SID]["data"]), P.get(SID))
j2 = sweep("sleep 30")
ok("a sweep running again: the older failure is not reported", SID not in H.check(snap(jobs={"hub": JB.jobs(SD)})))
JB.stop(SD, j2)
wait_end(SD, j2)
P = H.check(snap(jobs={"hub": JB.jobs(SD)}))
ok("the newest sweep stopped -> reported as stopped by hand", P.get(SID, {}).get("data", {}).get("job") == j2 and "stopped by hand" in P[SID]["msg"],
   P.get(SID))
wait_end(SD, sweep("true"))
ok("the newest sweep succeeded -> nothing reported", SID not in H.check(snap(jobs={"hub": JB.jobs(SD)})))

s = snap(src={"hub": {"tasks": {}, "errors": {MEN0: "OSError: [Errno 5] Input/output error"}}})
ok("reading task status on the store failed (collect errors) -> reported separately, not as unreadable", "readerr:hub" in ids(s) and "unread:hub" not in ids(s))


# ---------------- hub queue to executors ----------------
def tqrow(key, state, worker=None, since=None, log_age=None, kind="toy", task_log_age=None, out_age=None):
    return dict(key=key, state=state, worker=worker, host=worker, since=since, beat=None, note="", log_age=log_age, failures=0,
                kind=kind, nice=0, order=1, task_log_age=task_log_age, out_age=out_age)


INF = "infer/D103_alpha_one/x/frag_2"

ok("hub queue unreadable -> reported", "taskq:hub" in H.check(snap(taskq={"hub": None})))
ok("hub queue off (queue switch) -> reported after 60 minutes", H.check(snap(taskq={"hub": dict(enabled=False, tasks=[])})).get("tqoff:hub", {}).get("after") == 60)
bq = [dict(tqrow(INF, "blocked", None), note="waiting for x, failed 2 times"), dict(tqrow(MET2, "claimed", PH), assigned=PH)]
P = H.check(snap(taskq={"hub": dict(enabled=True, paused=False, tasks=bq)}))
ok("blocked tasks in the hub queue are not reported by a pass (relay reports tqblocked when all executors skipped it)", f"tqblocked:{INF}" not in P)


import subprocess  # noqa: E402

# ---------------- gather: cards and their processes, local only, job status collected on the store ----------------
fakebin = fixture.tmpdir()
sl = subprocess.Popen(["sleep", "30"])
with open(os.path.join(fakebin, "nvidia-smi"), "w") as f:
    f.write(f'#!/bin/bash\ncase "$*" in *query-gpu=*) echo "0, GPU-a, 37, 1200"; echo "1, GPU-b, 0, 5";;\n'
            f'*query-compute-apps*) echo "GPU-a, {sl.pid}, 1100"; echo "GPU-x, 1, 9";; esac\n')
os.chmod(os.path.join(fakebin, "nvidia-smi"), 0o755)
out = subprocess.run(["bash", "-s"], input=H.GPU_PROBE, capture_output=True, text=True,
                     env=dict(os.environ, PATH=fakebin + ":" + os.environ["PATH"])).stdout
sl.kill()
gp = H.gpus_of(out.splitlines())
ok("GPU probe real run: one item per card, processes carry the command line, processes for unknown cards are dropped",
   [(x["gpu"], x["util"], x["mem"]) for x in gp] == [("0", "37", "1200"), ("1", "0", "5")]
   and [(a["pid"], a["mem"], a["args"]) for a in gp[0]["apps"]] == [(str(sl.pid), "1100", "sleep 30")] and gp[1]["apps"] == [])
ok("the probe script: the GPU lines and GPU usage logs only when observing (a progress pass); machines without gpu_log, disk keep the default",
   H.GPU_PROBE in H.probe_script(H.M.machine("hub"), observe=True) and H.GPU_PROBE not in H.probe_script(H.M.machine("hub"))
   and "GPULOG" not in H.probe_script(H.M.machine("hub"), observe=True) and "GPULOG" in H.probe_script(H.M.machine(PH), observe=True)
   and "GPULOG" not in H.probe_script(H.M.machine(PH)))
calls, scripts = [], {}
saved = (H.run_on, H.RM.store_op, H.taskq.local_status)
H.taskq.local_status = lambda: dict(enabled=True, tasks=[])  # hub queue
RES_JOBS = [dict(id=4, name="gpu1", cmd="w", cwd="/", started=1.0, state="running", rc=None, ended=None, pid=42, stop=None)]
RES_LINE = ["JOBS|" + json.dumps(RES_JOBS)]


def fake_run_on(name, script, timeout=120):
    calls.append(("run_on", H.M.MACHINES[name]["label"]))
    scripts[name] = script
    jl = RES_LINE if "JOBS|" in script else []
    return 0, "\n".join(["BOOT|2026-10-01 08:00:00", "DISK|123", "GPU|0, GPU-a, 37, 1200", "APP|GPU-a| 42| 1100|python x|y"] + jl) + "\n"


COLLECTED = {"tasks": {MEN0: prog()}, "seglogs": []}


def fake_store_op(what, data, timeout=600, say=None):
    calls.append(("store_op", what, sorted(data)))
    return COLLECTED


HJ = H.cfg.state(H.proto.JOBS)
hj = wait_end(HJ, JB.start(HJ, f"relay_fetch:{MEN0}", "true", step="relay_fetch", key=MEN0, to=PH, label="fetch"))["id"]
H.run_on, H.RM.store_op = fake_run_on, fake_store_op
g = H.gather()
ok("gather: GPU and APP lines go to gpus, not probe; a | inside the command line is kept",
   g["probe"][PH] == {"BOOT": "2026-10-01 08:00:00", "DISK": "123"}
   and g["gpus"][PH] == [dict(gpu="0", uuid="GPU-a", util="37", mem="1200", apps=[dict(pid="42", mem="1100", args="python x|y")])])
ok("gather: the probed machines (resident executor, hub and store) are probed; other machines are not connected",
   set(H.M.probed()) == {"hub", PH} and set(g["ok"]) == {"hub", PH}
   and sorted(c[1] for c in calls if c[0] == "run_on") == sorted(H.M.MACHINES[n]["label"] for n in ("hub", PH)))
ok("gather: s['jobs'] holds the hub's jobs read from its jobs dir and the resident executor's worker jobs from its probe's JOBS line",
   set(g["jobs"]) == {"hub", PH} and [(j["id"], j["name"], j["state"]) for j in g["jobs"]["hub"]] == [(hj, f"relay_fetch:{MEN0}", "done")]
   and g["jobs"][PH] == RES_JOBS, g["jobs"])
ok("gather: only a resident executor's probe asks for its worker jobs (jobs.py list --json on its jobs dir)",
   "JOBS|" not in scripts["hub"] and H.EX.of(PH).jobs_cmd(PH, "list", "--json") in scripts[PH]
   and f"{H.M.machine(PH)['root']}/{H.proto.ROOT['jobs']}" in scripts[PH], scripts)
RES_LINE[:] = ["JOBS|"]
_rh, H.runs_here = H.runs_here, lambda n: False
try:
    g = H.gather()
finally:
    H.runs_here = _rh
    RES_LINE[:] = ["JOBS|" + json.dumps(RES_JOBS)]
ok("gather: a JOBS line that does not read -> that executor's jobs None; the hub's jobs where the hub's files are not -> None",
   g["jobs"] == {"hub": None, PH: None} and g["ok"][PH] is True, g["jobs"])
ok("gather: job status is collected on the store (site_ops collect), filed under the store's name",
   {repr(c) for c in calls if c[0] == "store_op"} == {repr(("store_op", "collect", ["specs", "wait"]))} and g["src"] == {"hub": COLLECTED})


def broken_store_op(what, data, timeout=600, say=None):
    raise RuntimeError("collect on the hub failed (124): timeout")


H.RM.store_op = broken_store_op
g = H.gather()
ok("gather: collection on the store failed -> record the reason, report collect (not machine down: relay still swaps its bundle), no error",
   g["ok"]["hub"] is not False and "timeout" in g["collect"]["hub"] and g["src"] == {}
   and "collect:hub" in H.check(dict(g, now=NOW)) and "down:hub" not in H.check(dict(g, now=NOW)))
H.RM.store_op = fake_store_op
calls.clear()
pause(PH)
g = H.gather()
P_off = H.check(dict(g, now=NOW))
ok("gather: a paused machine is not connected (not probed), counts as unreachable, but down is not reported; its jobs are not listed",
   not [c for c in calls if c[0] == "run_on" and c[1] == H.M.MACHINES[PH]["label"]] and g["ok"][PH] is False
   and "paused: maintenance" in g["why"][PH] and f"down:{PH}" not in P_off and PH not in g["jobs"])
pause(PH, False)
calls.clear()
g = H.gather(remote=False)
ok("gather(remote=False): only machines whose commands run here are probed (hub); the hub's jobs are read; the local store is still collected",
   [c for c in calls if c[0] == "run_on"] == [("run_on", "hub")] and set(g["jobs"]) == {"hub"} and len(g["jobs"]["hub"]) == 1
   and set(g["taskq"]) == {"hub"} and g["src"] == {"hub": COLLECTED})
H.M.MACHINES["loc"] = dict(label="loc", hostname=r"\A\Z", ssh=None, agent=True, scheduler="resident", root="/tmp/loc_root", workers=[dict(cpus=2)])
calls.clear()
g = H.gather(remote=False)
ok("gather(remote=False): a resident executor on the hub's machine (ssh=None) is not probed: its agent is reached over the network",
   "loc" in H.M.probed() and [c for c in calls if c[0] == "run_on"] == [("run_on", "hub")] and set(g["jobs"]) == {"hub"})
del H.M.MACHINES["loc"]
H.run_on, H.RM.store_op = saved[:2]

# Really run collect on the store: code/current under the store root (~/demo_root in the temp HOME) is a hand-built bundle
# (fixture.store_bundle) and python3 is the one running the test; the store's data dir is temporary, a task just finished,
# its part log has been fetched to the store, outputs are still on the executor (not on the store)
_home, _data = fixture.tmpdir(), fixture.tmpdir()
_py = os.path.join(fixture.store_bundle(os.path.join(_home, "demo_root")), "bin")
_seg = H.proto.task_log(MEN0, "77")
os.makedirs(os.path.dirname(os.path.join(_data, _seg)))
open(os.path.join(_data, _seg), "w").write("job h_1 @ hub, task=k, part 1, env base, code abc1234, 2026-11-01 10:00:00\n")
_env, _mdata, _rpy = os.environ["HOME"], H.M.MACHINES["hub"]["data"], H.RM.py
os.environ["HOME"], H.M.MACHINES["hub"]["data"], H.RM.py = _home, _data, lambda name: os.path.join(_py, "python3")
try:
    H.run_on = fake_run_on
    g = H.gather()
finally:
    os.environ["HOME"], H.M.MACHINES["hub"]["data"], H.RM.py = _env, _mdata, _rpy
    H.run_on = saved[0]
ok("gather really runs collect on the store: a task whose outputs are still on the executor has no progress, its part log on the store is seen",
   g["ok"].get("hub") is not False and MEN0 not in (g["src"].get("hub") or {}).get("tasks", {"x": 1})
   and [x["name"] for x in g["src"]["hub"]["seglogs"]] == [os.path.basename(_seg)])
if g["ok"].get("hub") is False:
    print(g["why"]["hub"])
H.taskq.local_status = saved[2]

# ---------------- notices and problems: the hub database (monitor/notice.py) ----------------
import notice as NT  # noqa: E402
_nh = fixture.tmpdir()
_nenv = dict(os.environ, HOME=_nh)
TQ = os.path.join(os.path.dirname(HERE), "bin", "taskq")


def tqn(*a, inp=None):
    return subprocess.run([sys.executable, TQ, "notice", *a], capture_output=True, text=True, env=_nenv, input=inp, timeout=60)


r1 = tqn("set", "board", "board has new results", "waiting for confirmation")
r2 = tqn("set", "b-2_x", inp="from stdin\n")
r3 = subprocess.run([sys.executable, TQ, "problems", "--all", "--json"], capture_output=True, text=True, env=_nenv, timeout=60)
_nl = json.loads(r3.stdout)
_db = NT.open_db(write=False)
ok("notice set: text from arguments or stdin goes into the database; problems --all --json lists them by name",
   r1.returncode == r2.returncode == r3.returncode == 0 and NT.notices(_db)["board"]["text"] == "board has new results waiting for confirmation"
   and [x["name"] for x in _nl["notices"]] == ["b-2_x", "board"] and _nl["notices"][0]["text"] == "from stdin"
   and all(tuple(x) == H.proto.NOTICE_FIELDS and x["push"] is False for x in _nl["notices"]))
r4 = tqn("set", "a/b", "x")
r5 = tqn("set", "x y", "x")
r6 = tqn("set", "empty", inp="")
ok("notice set: bad name or no text -> usage error, nothing written", r4.returncode == r5.returncode == r6.returncode == 2
   and sorted(NT.notices(_db)) == ["b-2_x", "board"])
r7 = tqn("clear", "b-2_x", "nope")
ok("notice clear: missing ones are not an error", r7.returncode == 0 and "No such notice: nope" in r7.stdout and sorted(NT.notices(_db)) == ["board"])
ok("notice --help: set and clear", tqn("--help").returncode == 0 and [ln.split()[0] for ln in tqn("--help").stdout.split("commands:")[1].splitlines()[1:3]] == ["set", "clear"])
r9 = tqn("set", "later", "--at", "3d", "--push", "do it later")
_pa = subprocess.run([sys.executable, TQ, "problems", "--all"], capture_output=True, text=True, env=_nenv, timeout=60)
_pd = json.loads(subprocess.run([sys.executable, TQ, "problems", "--json"], capture_output=True, text=True, env=_nenv, timeout=60).stdout)
ok("notice set --at --push: kept with its time and push, not reported before then; problems --all lists it, problems --json only due ones",
   r9.returncode == 0 and NT.notices(_db, due_only=False)["later"]["at"] > NT.time.strftime(NT.TF) and "later" not in NT.notices(_db)
   and NT.notices(_db, due_only=False)["later"]["push"] is True and "All notices (2)" in _pa.stdout and "later (set " in _pa.stdout
   and ", pushed): do it later" in _pa.stdout and [x["name"] for x in _pd["notices"]] == ["board"])
tqn("clear", "later")
saved = H.run_on, H.RM.store_op
H.run_on, H.RM.store_op = fake_run_on, fake_store_op
g = H.gather(remote=False)
ok("gather: notices -> s['notices']", g["notices"] == {"board": dict(text="board has new results waiting for confirmation", push=False)})
tqn("clear", "board")
ok("gather: gone once cleared", H.gather(remote=False)["notices"] == {})
H.run_on, H.RM.store_op = saved

_wdb = NT.open_db()
NT.save_problems(_wdb, {"disk:hub": H.problem("y")}, "2026-11-05 13:00")

rp = subprocess.run([sys.executable, TQ, "problems", "--json", "--all"], capture_output=True, text=True, env=_nenv, timeout=60)
_pj = json.loads(rp.stdout)
ok("taskq problems --json: proto.PROBLEMS_TOP, each problem proto.OVERVIEW_PROBLEM",
   tuple(_pj) == H.proto.PROBLEMS_TOP and [p["id"] for p in _pj["problems"]] == ["disk:hub"] and _pj["notices"] == []
   and all(tuple(p) == H.proto.OVERVIEW_PROBLEM for p in _pj["problems"]))
NT.save_problems(_wdb, {"disk:hub": dict(H.problem("y"), active=True, first="2026-11-05 13:00"), "gone:hub": H.problem("z"),
                        "notice:board2": dict(H.check(snap(notices={"board2": dict(text="a note for the user", push=False)}))["notice:board2"], active=True, first="x")},
                "2026-11-05 14:00")  # the notice's problem as health.check makes it
tqn("set", "board2", "a note for the user")
_rt = subprocess.run([sys.executable, TQ, "problems"], capture_output=True, text=True, env=_nenv, timeout=60)
_ra = subprocess.run([sys.executable, TQ, "problems", "--all"], capture_output=True, text=True, env=_nenv, timeout=60)
ok("taskq problems: the Needs you list of taskq status, each item with its id; due notices under Notes, not under Needs you",
   _rt.returncode == 0 and "Needs you\n  ! y\n      disk:hub (since " in _rt.stdout and "! a note" not in _rt.stdout and "Notes (1)\n  board2: a note for the user" in _rt.stdout
   and "Info and not reported yet" not in _rt.stdout and _ra.returncode == 0 and "Info and not reported yet (1)" in _ra.stdout
   and "gone:hub" in _ra.stdout and "gone:hub" not in _rt.stdout)
tqn("clear", "board2")
NT.save_problems(_wdb, {}, None)

s = snap()
s["probe"][PH]["DISK"] = str(int(10e9))
P = H.check(s)
ok("site-res disk under 15 GB -> urgent", P[f"disk:{PH}"]["level"] == "urgent")
s["probe"][PH]["DISK"] = str(int(30e9))
ok("site-res disk under 40 GB -> notice", H.check(s)[f"disk:{PH}"]["level"] == "normal")
s["gpulog"] = {PH: dict(last=ts(NOW - timedelta(minutes=30)), at=int(NOW.timestamp()))}
P = H.check(s)
ok("GPU records stopped (as the last progress pass saw them) -> reported", f"gpulog:{PH}" in P)

s = snap(notices={"board": dict(text="board has new results, confirm before publishing", push=False),
                  "ring": dict(text="look now", push=True)})
s["probe"][PH]["BOOT"] = ts(NOW - timedelta(hours=2))
s["probe"]["hub"]["BOOT"] = ts(NOW - timedelta(hours=3))
P = H.check(s)
ok("rebooted -> an event per machine with its boot time; a resident executor's says its workers start again when there is work",
   sorted((k, p["msg"], p["kind"]) for k, p in P.items() if k.startswith("boot:")) == [
       (f"boot:hub:{ts(NOW - timedelta(hours=3))}", "hub rebooted at 10-16 09:00", "event"),
       (f"boot:{PH}:{ts(NOW - timedelta(hours=2))}", "res rebooted at 10-16 10:00; its workers start again when there is work for them", "event")]
   and P[f"boot:{PH}:{ts(NOW - timedelta(hours=2))}"]["data"] == dict(time=ts(NOW - timedelta(hours=2))))
s["probe"][PH]["BOOT"] = s["probe"]["hub"]["BOOT"] = "2026-10-01 08:00:00"
ok("a reboot long ago is not reported", not [k for k in H.check(s) if k.startswith("boot:")])
ok("active notices -> one notice:<name> each, with the notice text",
   P.get("notice:board", {}).get("msg") == "board has new results, confirm before publishing" and P["notice:board"]["data"] == dict(name="board")
   and "board" not in P and P["notice:ring"]["data"] == dict(name="ring", push=True))


# ---------------- fifth machine: only add an entry to the table (missing fields use defaults) ----------------
H.M.MACHINES["fake"] = dict(label="fake", hostname=r"fake-host", ssh="fake", scheduler="resident", root="~/q", conda=("~/c", "e"),
                            workers=[dict(gpu="0")], disk=("/data", 50, 10))
s = snap(src={"hub": {"tasks": {}}, "fake": {"tasks": {}}, PH: {"tasks": {MEN0: prog(end=NOW - timedelta(minutes=5))}}})
s["ok"]["fake"] = True
s["probe"]["fake"] = {"DISK": str(int(5e9)), "BOOT": "2026-10-01 08:00:00"}
P = H.check(s)
ok("fifth machine: disk checked per table fields; no gpu_log means no GPU records checked", P["disk:fake"]["level"] == "urgent" and "gpulog:fake" not in P)
s["ok"]["fake"] = False
ok("fifth machine unreachable: reported", "down:fake" in ids(s))
del H.M.MACHINES["fake"]

# ---------------- push rules: plain wording, one message, no pushes for recovery or summaries ----------------
_wdb = NT.open_db()
sent = []
H.push = lambda msg, **kw: sent.append((kw.get("title", ""), msg))


def run(P, now):
    sent.clear()
    H.update({k: dict(v) for k, v in P.items()}, now, _wdb)
    return list(sent)


A = {f"disk:{PH}": dict(msg="res disk", level="normal", kind="state", after=0, data=dict(path="/data", free_gb=12.0))}
U = {"db:hub": dict(msg="cannot write the hub database", level="urgent", kind="state", after=0)}
day1 = datetime(2026, 10, 16, 12, 0)
out = run(A, day1)
ok("a new daytime problem: one push in plain words", len(out) == 1 and out[0][0] == f"{H.NAME}: needs attention" and "disk fills" in out[0][1])
ok("the same problem is not pushed twice", run(A, day1 + timedelta(minutes=30)) == [])
ok("no push after recovery", run({}, day1 + timedelta(hours=1)) == [])
ok("a normal problem at night is not pushed", run(A, datetime(2026, 10, 16, 23, 0)) == [])
out = run({**A, **U}, datetime(2026, 10, 17, 1, 0))
ok("an urgent problem at night is pushed at once", len(out) == 1 and out[0][0] == f"{H.NAME}: urgent" and "cannot write" in out[0][1])
out = run({**A, **U}, datetime(2026, 10, 17, 8, 5))
ok("the first morning check pushes what was held at night", len(out) == 1 and "disk fills" in out[0][1] and "cannot write" not in out[0][1])
ok("no push after it was pushed", run(A, datetime(2026, 10, 17, 8, 35)) == [])
D = {"down:site-slurm": dict(msg="Slurm unreachable", level="normal", kind="state", after=60)}
ok("a problem that must last a while is not pushed when it first appears", run({**A, **D}, datetime(2026, 10, 17, 9, 0)) == [])
out = run({**A, **D}, datetime(2026, 10, 17, 10, 0))
ok("pushed once it lasted long enough", len(out) == 1 and "Cannot read the status of Slurm" in out[0][1])
B = {f"code:{PH}": dict(msg="g", level="normal", kind="state", after=0), f"gpulog:{PH}": dict(msg="l", level="normal", kind="state", after=0)}
out = run(B, datetime(2026, 10, 17, 10, 30))
ok("several in one pass: one message", len(out) == 1 and " (2 items)" in out[0][0] and out[0][1].count("\n- ") == 1)
INFOS = {f"idle:{PH}:gpu1": dict(msg="only running jobs left", level="info", kind="state", after=0)}
ok("info level is not pushed", run(INFOS, datetime(2026, 10, 17, 11, 0)) == [])
F = {"down:site-slurm": dict(msg="Slurm unreachable", level="normal", kind="state", after=0)}
d3 = datetime(2026, 10, 18, 12, 0)
out = run(F, d3)
ok("flapping: gone for a pass and back within PROBLEM_KEEP -> not pushed again (keeps when it started)",
   len(out) == 1 and run({}, d3 + timedelta(minutes=30)) == [] and run(F, d3 + timedelta(hours=1)) == []
   and NT.problems(_wdb)[0]["down:site-slurm"]["first"] == "2026-10-18 12:00")
ok("back after PROBLEM_KEEP: a new problem, pushed again", run({}, d3 + timedelta(hours=2)) == []
   and len(run(F, d3 + timedelta(hours=2, seconds=H.proto.PROBLEM_KEEP + 60))) == 1)
d4 = datetime(2026, 10, 19, 12, 0)
out1 = run(A, d4)
out2 = run({k: dict(v, level="urgent") for k, v in A.items()}, d4 + timedelta(minutes=30))
out3 = run({k: dict(v, level="urgent") for k, v in A.items()}, d4 + timedelta(hours=1))
ok("a pushed problem that gets worse (disk normal -> urgent) is pushed again, once", len(out1) == 1 and len(out2) == 1
   and out2[0][0] == f"{H.NAME}: urgent" and out3 == [])
EV = {f"boot:{PH}:2026-10-19 13:00:00": dict(msg="res rebooted", level="normal", kind="event", after=0)}
ok("an event (happened once) that comes back after going away is pushed again", len(run(EV, d4 + timedelta(hours=2))) == 1
   and run({}, d4 + timedelta(hours=2, minutes=30)) == [] and len(run(EV, d4 + timedelta(hours=3))) == 1)
ROOM = {f"tqroom:k{i}": dict(msg=f"k{i}: no room", level="normal", kind="state", after=0, data=dict(key=f"k{i}", places=["b", "a"]))
        for i in range(192)}
d5 = datetime(2026, 10, 20, 12, 0)
out = run({**ROOM, **F}, d5)
ok("192 problems with one cause: one line in one push, with how many share it", len(out) == 1 and " (2 items)" in out[0][0]
   and out[0][1].count("+191 more with the same cause") == 1 and out[0][1].count("\n- ") == 1)
_rows = {r["id"]: r for r in NT.problem_rows(NT.problems(_wdb)[0])}
ok("problem rows carry cause, push and members", _rows["tqroom:k5"]["cause"] == "tqroom:a,b" and _rows["tqroom:k5"]["members"] == 192
   and _rows["tqroom:k5"]["push"] is True and _rows["down:site-slurm"]["members"] == 1)
MORE = {f"tqroom:m{i}": dict(ROOM["tqroom:k0"], data=dict(key=f"m{i}", places=["a", "b"])) for i in range(150)}
ok("more problems with a cause already pushed: not pushed until they double", run({**ROOM, **MORE}, d5 + timedelta(minutes=30)) == [])
MORE2 = {f"tqroom:n{i}": dict(ROOM["tqroom:k0"], data=dict(key=f"n{i}", places=["a", "b"])) for i in range(50)}
out = run({**ROOM, **MORE, **MORE2}, d5 + timedelta(hours=1))
ok("pushed again once they double (192 -> 392)", len(out) == 1 and "+391 more" in out[0][1])
ok("a pass without the cause ends it: the next one is pushed", run({}, d5 + timedelta(hours=2)) == []
   and len(run({"tqroom:z": ROOM["tqroom:k0"]}, d5 + timedelta(hours=3))) == 1)
N = {"notice:board": dict(msg="board waiting for confirmation", level="normal", kind="state", after=0)}
ok("notices are not pushed, only listed under problems", run(N, datetime(2026, 10, 17, 11, 30)) == []
   and "notice:board" in NT.problems(_wdb)[0])
N["notice:ring"] = dict(msg="look now", level="normal", kind="state", after=0, data=dict(name="ring", push=True))
_out = run(N, datetime(2026, 10, 17, 12, 0))
ok("a notice set with --push is pushed (its data's push overrides the rule for notices); the others still not",
   len(_out) == 1 and "look now" in _out[0][1] and "board waiting" not in _out[0][1])

# ---------------- feed / advance errors do not stop the pass ----------------
import types  # noqa: E402
got = {}
feed_calls = []
H.gather, H.update = (lambda: (feed_calls.append("gather"), snap())[1]), (lambda P, now, db, dry=False: got.update(P))
fd = types.ModuleType("feed")
fd.update_code = lambda: (feed_calls.append("code"), {"c:d": "e"})[1]
fd.run_all = lambda s, dry=False, times=None: (feed_calls.append(dry), ([], {"x:y": "z"}))[1]
sys.modules["feed"] = fd
sys.modules["relay"] = None  # health.py does not call relay.py directly (sending only enters through feed.run_all)
adv = types.ModuleType("advance")
adv.run = lambda s, dry=False, say=None: 1 / 0
sys.modules["advance"] = adv
sys.argv = ["health.py"]
H.main()
ok("advance.py failed: reported, the pass still finishes",
   "advance:error" in got and "ZeroDivisionError" in got["advance:error"]["msg"])
ok("sending has one entry point: feed.run_all called once, its problems arrive, health does not import relay directly",
   feed_calls[-1:] == [False] and got.get("x:y", {}).get("msg") == "z" and "relay:error" not in got)
ok("the store's bundle is updated first (feed.update_code, before gather), its problems arrive",
   feed_calls == ["code", "gather", False] and got.get("c:d", {}).get("msg") == "e")
feed_calls.clear()
H.main(["-n"])
ok("a dry run (taskq plan) pushes no bundle", "code" not in feed_calls and "gather" in feed_calls)
sys.modules["feed"] = None  # import fails
got.clear()
H.main()
ok("feed.py import failed: feed:error reported, the pass still finishes", "feed:error" in got and "advance:error" in got)

# ---------------- one pass at a time (pass lock), slow passes, the hub loop's alerts, due times, modes ----------------
import fcntl  # noqa: E402
import time  # noqa: E402
import hubstate as HSt  # noqa: E402
gathered, pushed = [], []
H.gather = lambda observe=False: gathered.append(observe) or snap()
_real_push, H.push = H.push, lambda msg, **kw: pushed.append(msg)
_real_dt = H.datetime


class _Noon(_real_dt):
    @classmethod
    def now(cls, tz=None):
        return _real_dt(2026, 11, 3, 12, 0)


H.datetime = _Noon
_lk = open(os.path.join(H.HDIR, H.proto.PASS + ".lock"), "a+")
fcntl.flock(_lk, fcntl.LOCK_EX)
_lk.seek(0)
_lk.truncate()
_lk.write(f"4242 {int(time.time()) - 600}\n")
_lk.flush()
got.clear()
rc = H.main([])
ok("another pass holds the lock: this one exits pass_busy (hub run tries again), nothing gathered, nothing pushed",
   rc == H.proto.EXIT["pass_busy"] and not gathered and not got and not pushed)
H.main(["-n"])
ok("taskq plan (dry run) does not need the pass lock", gathered == [False])
fcntl.flock(_lk, fcntl.LOCK_UN)
_lk.close()
H.gather = lambda observe=False: gathered.append(observe) or HSt.later(time.time() + 3600, "retry of a/b/0") or snap()
H.main([])
H.gather = lambda observe=False: gathered.append(observe) or snap()
_db = NT.open_db(write=False)
_due = NT.D.get_meta(_db, "pass_due")
ok("lock free: the pass runs, takes the lock (its pid in the lock file), records how long it took, its parts, the next due time and how many tasks run",
   len(gathered) == 2 and isinstance(NT.D.get_meta(_db, "pass_took"), int)
   and {"gather", "advance", "feed", "push"} <= set(NT.D.get_meta(_db, "pass_steps") or {})
   and open(os.path.join(H.HDIR, H.proto.PASS + ".lock")).read().split()[0] == str(os.getpid())
   and _due and _due[1] == "retry of a/b/0" and NT.D.get_meta(_db, "pass_running") == 0)
_wdb = NT.open_db()
with NT.D.tx(_wdb):
    NT.D.set_meta(_wdb, "pass_took", H.proto.PASS_SLOW + 300)
    NT.D.set_meta(_wdb, "pass_steps", {"gather": 30, "feed": 1500, "relay prepare:lab": 900, "relay finish:lab": 400, "relay assign": 5, "push": 2})
got.clear()
H.main([])
ok("the last pass took longer than PASS_SLOW: reported as a problem", "health:slow" in got and "took" in got["health:slow"]["msg"])
ok("the slow pass names its three slowest parts", "slowest parts: relay prepare:lab 15 min, relay finish:lab 7 min, gather 30 s"
   in got["health:slow"]["msg"])
_hr = H.cfg.state(H.proto.HUB_RUN + ".json")
with open(_hr, "w") as f:
    json.dump(dict(pid=1, loop=dict(alerts={"health:git": "the hub cannot reach the project's origin for 3 h"})), f)
got.clear()
H.main([])
ok("what the hub loop noticed (hub-run.json loop alerts) is reported by the pass", got.get("health:git", {}).get("msg", "").startswith("the hub cannot reach"))
os.unlink(_hr)
gathered.clear()
got.clear()
_obs, _rl = [], types.ModuleType("relay")
_rl.observe = lambda s_: _obs.append(s_) or ["site-res: a task ended that no pass acted on (woke the hub)"]
sys.modules["relay"] = _rl
rc = H.main(["--progress"])
_db = NT.open_db(write=False)
ok("--progress: observation only: gathers with the GPU probe, hands what it read to relay.observe, records GPU logs; pushes and reports nothing",
   rc == 0 and gathered == [True] and len(_obs) == 1 and not got and not pushed and NT.D.get_meta(_db, "gpulog") == {})
sys.modules["relay"] = None
_real_gather, H.gather = H.gather, lambda observe=False: 1 / 0
pushed.clear()
rc_a, rc_b = H.main([]), H.main([])
ok("a crash inside a pass: exit 1, pushed once (the same error is not pushed again)",
   (rc_a, rc_b) == (1, 1) and len(pushed) == 1 and "crashed" in pushed[0] and "ZeroDivisionError" in pushed[0])
H.gather = _real_gather
H.main([])
ok("the next good pass clears the crash mark (a new crash is pushed again)", NT.D.get_meta(NT.open_db(write=False), "crash_error") is None)
H.push, H.datetime = _real_push, _real_dt

# ---------------- plain wording (plain.py): labels, task key -> experiment name + task short name ----------------
import plain as PL  # noqa: E402
import experiments as EX  # noqa: E402
_k, _t = next(iter(EX.tasks().items()))
_e = EX.experiment(_t["exp"])
_n = PL.exp_name(_e)
ok("plain: task key -> experiment name + short name (e.g. f0)", PL.key_name(_k) == f"{_n} {EX.short(_t)}" and EX.short(_t))
ok("plain: a per-task step label -> (experiment name, step, short name); an experiment-level one -> short name None",
   PL.label(f"eval:{EX.label(_e, _t)}") == (_n, PL.step_name("eval"), EX.short(_t)) and PL.label(f"eval:{_e['id']}") == (_n, PL.step_name("eval"), None))
ok("plain: an unrecognized label -> Other", PL.label("eval:nope_f1") == ("Other", "eval:nope_f1", None))

# plain wording from structured data: the push text of each problem kind
_ki = "infer/" + _k
s = snap(src={"hub": {"tasks": {}, "stuck": ["a/b/0", "c/d/1"]}, PH: {"tasks": {MEN0: prog(end=NOW - timedelta(hours=2))}}},
         notices={"board": dict(text="board has new results, confirm before publishing (3 files).", push=False)})
s["probe"][PH]["DISK"] = str(int(10e9))
P = H.check(s)
_rl = {f"site:{PH}:fail:{MEN0}": dict(msg="...failed (oom) after 3 automatic retries...", data=dict(state="failed", progress=True, failures=1,
                                                                                                 why="CUDA out of memory", cls="oom", retries=3)),
       f"site:{PH}:fail:{_ki}": dict(msg="...is bad...", data=dict(state="bad", progress=False)),
       f"site:{PH}:drained": dict(msg="...drained automatically...", data=dict(why="3 different tasks failed here within 1 h: a, b, c")),
       f"site:{PH}:orphan:zz": dict(msg="...unrecognized...", data=dict(unknown=True)),
       f"site:{PH}:orphan:{MEN0}": dict(msg="...not claimed there...", data=dict(unknown=False)),
       f"tqblocked:{_ki}": dict(msg="...all skipped...", data=dict(key=_ki))}  # reported by relay
P.update({k: H.from_step(v) for k, v in _rl.items()})
_f, _l1 = PL.key_name(MEN0), H.M.machine(PH)["label"]
_lh = H.M.machine("hub")["label"]
want = {"unread:hub": f"2 tasks on {_lh} have unreadable files (its storage is probably stuck); they are not sent out for now, the rest continue",
        f"tqblocked:{_ki}": f"{PL.key_name(_ki)}: every executor it can go to was tried and could not run it (skipped), so it will not start on its own",
        f"disk:{PH}": f"{_l1} /mnt/disk1 has only 10 GB left; if the disk fills, jobs and archiving fail",
        "notice:board": "board has new results, confirm before publishing (3 files).",
        f"site:{PH}:fail:{MEN0}": f"{_f} failed on {_l1} (CUDA out of memory) after 3 automatic retries; fix the cause, then retry or move it",
        f"site:{PH}:drained": f"{_l1} was drained automatically after several different tasks failed there; check it, then taskq drain {PH} --clear",
        f"site:{PH}:fail:{_ki}": f"No training started for {PL.key_name(_ki)} on {_l1}",
        f"site:{PH}:orphan:zz": f"There is an unrecognized task in the {_l1} queue",
        f"site:{PH}:orphan:{MEN0}": f"{_l1} is running {_f}, but the hub queue has not assigned it there; it may be training twice"}
got_ = {k: PL.problem(k, P[k]) for k in want if k in P}
ok("plain: each problem kind is worded from data", got_ == want and all("data" in P[k] for k in want))
if got_ != want:
    print("\n".join(f"  {k}\n    want {want[k]}\n    got {got_.get(k)}" for k in want if got_.get(k) != want[k]))
ok("plain: without data it falls back to the message",
   PL.problem("unread:hub", dict(msg="original message")) == "original message" and PL.problem(f"site:{PH}:fail:{MEN0}", dict(msg="m")) == "m")
ok("a stuck report from an executor may be a message or dict(msg, data)", H.from_step("m") == dict(msg="m", level="normal", kind="state", after=0)
   and H.from_step(dict(msg="m", data=dict(n=1)))["data"] == dict(n=1))
ok("an executor report that is only waiting (level=info) is recorded, not pushed; notices are not pushed",
   H.from_step(dict(msg="m", data=dict(n=1), level="info"))["level"] == "info" and not H.proto.alert_push("notice:x"))
ok("plain: every step in the experiment table has a display name (its label)",
   all(PL.step_name(n) != n for n in PL.table_steps()) and PL.step_name("nope") == "nope")

# Step names and quiet steps come from the experiment table's step fields label and quiet, analysis titles from plugin labels.py;
# experiment names omit the most common model
ok("plain: step names come from core STEPS, else the table step's label, else the step name itself",
   PL.step_name("lprob") == PL.table_steps()["lprob"]["label"] != "lprob" and PL.step_name("relay_fetch") == "fetch results"
   and PL.step_name(H.proto.ENV_BUILD) == "build env")
ok("plain: core QUIET plus table steps with quiet are not listed (-> None)",
   PL.QUIET == ["train", "archive"] and PL.quiet("infer") and not PL.quiet("eval") and PL.label(f"infer:{_e['id']}") is None)
ok("plain: a final experiment-table step (no second half) -> All experiments; other no-second-half labels -> Other",
   PL.label("compare_all") == ("All experiments", PL.step_name("compare_all"), None) and PL.label("nope") == ("Other", "nope", None))
ok("plain: analysis titles come from plugin PLAN_TITLES: <id> or <id>_... only",
   PL.label("sens:X1") == ("Analysis", f"X1 {PL.plan_items()['X1']}", None) and PL.label("sens:X12_b") == ("Analysis", f"X12 {PL.plan_items()['X12']}", None)
   and PL.label("sens:X1b") == ("Other", "sens:X1b", None) and PL.label("sens:X3_a") == ("Other", "sens:X3_a", None))
_t0, _as = EX.experiment("t0"), EX.experiment("arch_s")
ok("plain: experiment names omit the most common model, other models are kept", PL.usual_model() == "base"
   and PL.exp_name(_t0) == f"{_t0['exp']} {_t0['label']}" and PL.exp_name(_as) == f"{_as['exp']} {_as['label']} s")
_ke = "eval/" + _k
ok("plain: all possible executors skipped (tqblocked) is worded by key; without data the key comes from the id",
   PL.problem(f"tqblocked:{_ke}", dict(msg="m", data=dict(key=_ke))) == f"{PL.key_name(_ke)}: every executor it can go to was tried and could not run it (skipped), so it will not start on its own"
   and PL.problem(f"tqblocked:{_k}", dict(msg="m")).startswith(f"{PL.key_name(_k)}: every executor"))
_np = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import plain as PL; "
                      "print(PL.plan_items(), PL.label('sens:X1'))", HERE],
                     capture_output=True, text=True, env=dict(os.environ, TASKQ_PLUGINS=""), timeout=60)
ok("plain: without plugins no analysis titles", _np.returncode == 0 and _np.stdout.split() == ["{}", "('Other',", "'sens:X1',", "None)"])
if _np.returncode:
    print(_np.stderr[-2000:])

# Loading the plugins or experiment table failed: health stops at import, must push once (the same error is not pushed again, not at night),
# and the mark is cleared after the fix
import shutil  # noqa: E402
_lt = fixture.tmpdir()
_bad = os.path.join(_lt, "bad")
shutil.copytree(os.environ["TASKQ_PLUGINS"].split(os.pathsep)[0], _bad, ignore=shutil.ignore_patterns("__pycache__"))
open(os.path.join(_bad, "readers", "zz_broken.py"), "w").write("PROGRESS = {\n")
_wrap = os.path.join(_lt, "wrap.py")
open(_wrap, "w").write("""import datetime, runpy, sys, urllib.request
H, LOG, HOUR = sys.argv[1], sys.argv[2], int(sys.argv[3])
class _D(datetime.datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime.datetime(2026, 11, 3, HOUR, 0)
datetime.datetime = _D
class _R:
    def read(self):
        return b""
def _open(req, timeout=0):
    open(LOG, "a").write(req.full_url + " " + req.data.decode().replace(chr(10), " ") + chr(10))
    return _R()
urllib.request.urlopen = _open
sys.argv = [H] + sys.argv[4:]
sys.path.insert(0, H.rsplit("/", 1)[0])
runpy.run_path(H, run_name="__main__")
""")


def _health(plugins, hour, *args, config=None):
    home = os.path.join(_lt, "home")
    os.makedirs(os.path.join(home, ".config", "taskq"), exist_ok=True)
    open(os.path.join(home, ".config", "taskq", "ntfy_topic"), "w").write("t0\n")
    env = dict(os.environ, HOME=home, TASKQ_PLUGINS=plugins, TASKQ_STATE=os.path.join(_lt, "st"),
               TASKQ_DIR=os.path.join(_lt, "q"), **({"TASKQ_CONFIG": config} if config else {}))
    log = os.path.join(_lt, "pushed.log")
    r = subprocess.run([sys.executable, _wrap, os.path.join(HERE, "health.py"), log, str(hour), *args],
                       env=env, capture_output=True, text=True, timeout=60)
    _health.err = r.stderr
    return r.returncode, (open(log).read().splitlines() if os.path.exists(log) else [])


rc1, p1 = _health(_bad, 12)
rc2, p2 = _health(_bad, 12)
ok("a broken plugin: health exits non-zero, pushes once (with the bad file), the same error is not pushed again",
   rc1 != 0 and len(p1) == 1 and "zz_broken" in p1[0] and rc2 != 0 and len(p2) == 1)
rc3, _ = _health(os.environ["TASKQ_PLUGINS"], 12, "--housekeep")  # the lightest real pass
ok("plugins fixed: imports again, the load error mark is cleared",
   rc3 == 0 and NT.D.get_meta(NT.open_db(write=False), "load_error") is None)
shutil.rmtree(os.path.join(_lt, "home"))
if os.path.exists(os.path.join(_lt, "pushed.log")):
    os.remove(os.path.join(_lt, "pushed.log"))
rc4, p4 = _health(_bad, 23)
ok("a broken plugin at night: no push (it waits for the first morning check)", rc4 != 0 and p4 == [])
_bcfg = os.path.join(_lt, "badcfg")
shutil.copytree(os.environ["TASKQ_CONFIG"], _bcfg)
with open(os.path.join(_bcfg, "machines.py"), "a") as f:
    f.write("\nTHIS IS ( BROKEN\n")
rc5, p5 = _health(os.environ["TASKQ_PLUGINS"], 12, config=_bcfg)
ok(f"machines.py with a syntax error: health still starts, exits non-zero and pushes why (to the default channel file) ({p5} {_health.err[-600:]})",
   rc5 != 0 and len(p5) == 1 and "machines.py" in p5[0] and "SyntaxError" in p5[0] and "/t0?" in p5[0])

# the hub's file server: only probed (taskq hub run keeps it running), never started by the pass
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sync"))
import tunnel as _TU  # noqa: E402
_lock0, _bind0 = _TU.LOCK, os.environ.get("TUNNEL_BIND")
_TU.LOCK = os.path.join(fixture.tmpdir(), "lock")
_fport = fixture.free_port(33000, 33500)
os.environ["TUNNEL_BIND"] = f"127.0.0.1:{_fport}"
try:
    _why = H.server_down()
    ok("file server not running: reported, nothing started", _why == f"nothing answers on 127.0.0.1:{_fport}"
       and not os.path.exists(os.path.join(_TU.srv_dir(), "serve.pid")))
    _fp = H.check(snap(agents_err=_why)).get("agent:hub") or {}
    ok("file server not answering: the problem names taskq hub run and waits a few minutes", "taskq hub run starts it again" in _fp.get("msg", "")
       and _fp.get("after") == 5)
finally:
    _TU.LOCK = _lock0
    os.environ.pop("TUNNEL_BIND") if _bind0 is None else os.environ.update(TUNNEL_BIND=_bind0)

# revive_agents: an agent that stopped calling is started again over the real ssh, only when that is safe
import types  # noqa: E402
_fab = types.ModuleType("agent_box")
_fab_state = dict(started=[], ages={}, rc=0, comes_back=True)


def _fab_start(name):
    _fab_state["started"].append(name)
    if _fab_state["comes_back"]:
        _fab_state["ages"][name] = 0.0
    return _fab_state["rc"]


_real_ab = sys.modules.get("agent_box")
sys.path.insert(0, os.path.join(H.CORE, "sync"))
import agent_box as _ab  # noqa: E402
_fab.start, _fab.ages, _fab.no_bootstrap = _fab_start, lambda: dict(_fab_state["ages"]), _ab.no_bootstrap
sys.modules["agent_box"] = _fab
_fake_ssh = os.path.join(fixture.tmpdir(), "ssh")
import events as _EV  # noqa: E402
_EV_add, _ev_added = _EV.add, []
with open(_fake_ssh, "w") as f:
    f.write('#!/bin/bash\n[[ $1 == -O && -f "$0.up" ]]\n')
os.chmod(_fake_ssh, 0o755)
_env_ssh = os.environ.get("TASKQ_REAL_SSH")
os.environ["TASKQ_REAL_SSH"] = _fake_ssh
_EV.add = lambda source, msg, db=None, **kw: _ev_added.append((source, msg, kw))
try:
    _sa = dict(agents={PH: 3600.0, "site-slurm": 3600.0, "hub": 10.0, "site-slurm2": None})
    auto("revive", False)
    ok("revive_agents: switch off does nothing", H.revive_agents(_sa) == ([], {}) and not _fab_state["started"])
    auto("revive", True)
    ev, still = H.revive_agents(_sa, dry=True)
    ok("revive_agents: dry only says what it would do", not _fab_state["started"] and len(ev) == 1 and "will be started again" in ev[0])
    ev, still = H.revive_agents(_sa)
    ok("revive_agents: a silent agent is started again and logged (health/revive); a recent one and one never installed are left alone; "
       "ssh_master with its master down is not touched and says why",
       _fab_state["started"] == [PH] and len(ev) == 1 and "started again automatically" in ev[0]
       and _ev_added[-1][2] == dict(kind="revive", site=PH) and "persistent ssh connection" in still.get("site-slurm", ""))
    open(_fake_ssh + ".up", "w").close()
    _fab_state.update(started=[], ages={}, rc=1)
    ev, still = H.revive_agents(dict(agents={"site-slurm": 3600.0}))
    ok("revive_agents: ssh_master with its master up is started; a failed start returns the reason",
       _fab_state["started"] == ["site-slurm"] and ev == [] and "failed (exit 1)" in still.get("site-slurm", ""))
    pause(PH)
    _fab_state.update(started=[], rc=0)
    H.revive_agents(dict(agents={PH: 3600.0}))
    ok("revive_agents: paused machines are left alone", not _fab_state["started"])
finally:
    auto("revive", True)
    pause(PH, False)
    _EV.add = _EV_add
    if _real_ab is not None:
        sys.modules["agent_box"] = _real_ab
    else:
        sys.modules.pop("agent_box", None)
    if _env_ssh is None:
        os.environ.pop("TASKQ_REAL_SSH", None)
    else:
        os.environ["TASKQ_REAL_SSH"] = _env_ssh

# ---------------- push channel: server, access token, detail ----------------
import push as PU  # noqa: E402
_reqs = []
_real_uo, _real_topic, _real_token = PU.urllib.request.urlopen, PU.proto.PUSH_TOPIC, PU.proto.PUSH_TOKEN


class _R2:
    def read(self):
        return b""


PU.urllib.request.urlopen = lambda req, timeout=0: _reqs.append(req) or _R2()
_tdir = fixture.tmpdir()
open(os.path.join(_tdir, "topic"), "w").write("tp\n")
PU.proto.PUSH_TOPIC, PU.proto.PUSH_TOKEN = os.path.join(_tdir, "topic"), os.path.join(_tdir, "token")
try:
    PU.push("a/b failed\nc/d stuck", title="t")
    r0 = _reqs[-1]
    open(os.path.join(_tdir, "token"), "w").write("tk_secret\n")
    os.environ.update(TASKQ_PUSH_URL="https://push.example.org/", TASKQ_PUSH_DETAIL="0")
    PU.push("a/b failed\nc/d stuck", title="t")
    r1 = _reqs[-1]
    os.environ["TASKQ_PUSH_URL"] = "http://push.example.org"
    try:
        PU.push("x")
        plain_ok = False
    except OSError:
        plain_ok = True
    os.environ["TASKQ_PUSH_URL"] = "http://127.0.0.1:8090"
    PU.push("x")
    ok("push: default server ntfy.sh, no token header without the token file, the text as given",
       r0.full_url.startswith("https://ntfy.sh/tp?") and "Authorization" not in r0.headers and r0.data == b"a/b failed\nc/d stuck")
    ok("push: own server and access token (Authorization: Bearer); TASKQ_PUSH_DETAIL=0 sends only how many items, no names",
       r1.full_url.startswith("https://push.example.org/tp?") and r1.headers.get("Authorization") == "Bearer tk_secret"
       and b"a/b" not in r1.data and r1.data.startswith(b"2 items"))
    ok("push: a plain http server is refused (except on this machine)", plain_ok and _reqs[-1].full_url.startswith("http://127.0.0.1:8090/tp?"))
finally:
    PU.urllib.request.urlopen, PU.proto.PUSH_TOPIC, PU.proto.PUSH_TOKEN = _real_uo, _real_topic, _real_token
    for _v in ("TASKQ_PUSH_URL", "TASKQ_PUSH_DETAIL"):
        os.environ.pop(_v, None)

# web_front: each real pass hands the hub's ui_proxy to the file service (serve.front in its dir); a failure is the problem web:<hub>
_hubm = H.M.MACHINES["hub"]
try:
    _hubm["ui_proxy"] = ("172.18.255.10", "fd00::1")
    _err = H.web_front()
    import tunnel as _TU  # noqa: E402
    import web as _WEB  # noqa: E402
    _front = os.path.join(_TU.srv_dir(), H.proto.UI_FRONT)
    ok("web_front: writes the hub's front proxies for the file service, readable only by this account",
       _err is None and _WEB.read_front(_TU.srv_dir()) == ["172.18.255.10", "fd00::1"] and os.stat(_front).st_mode & 0o077 == 0)
    _hubm["ui_proxy"] = "172.18.255.10"
    ok("web_front: one address given as a string is one address", H.web_front() is None and _WEB.read_front(_TU.srv_dir()) == ["172.18.255.10"])
    _hubm.pop("ui_proxy")
    ok("web_front: no ui_proxy takes the record away (the web side is off)", H.web_front() is None and not os.path.lexists(_front))
    _real_srv = _TU.srv_dir
    _TU.srv_dir = lambda: (_ for _ in ()).throw(RuntimeError("not a private dir"))
    try:
        _hubm["ui_proxy"] = ("172.18.255.10",)
        _err = H.web_front()
    finally:
        _TU.srv_dir = _real_srv
    ok("web_front: a failure comes back as text", _err == "RuntimeError: not a private dir")
    _pw = H.check(snap(front_err=_err))
    ok("web_front failed -> problem web:hub, saying the console keeps the proxies it had", "web:hub" in _pw and "still answer" in _pw["web:hub"]["msg"])
    ok("web_front fine -> no web problem", not any(k.startswith("web:") for k in H.check(snap())))
finally:
    _hubm.pop("ui_proxy", None)

_pq = H.check(snap(quick_err="the temporary tunnel (metrics at http://127.0.0.1:20999) is not ready after 0 s: no connection to Cloudflare yet"))
_qk = f"quick:{H.M.store()}"
ok("quick tunnel not ready -> problem quick:<store> naming the executors that use it and why", _qk in _pq
   and "no connection to Cloudflare" in _pq[_qk]["msg"] and all(H.L(n) in _pq[_qk]["msg"] for n in H.M.MACHINES if H.M.MACHINES[n].get("quick_tunnel")))
ok("quick tunnel fine -> no quick problem", not any(k.startswith("quick:") for k in H.check(snap())))

print("All passed" if fails == 0 else f"{fails} failed")
sys.exit(1 if fails else 0)

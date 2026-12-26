#!/usr/bin/env python3
"""Test health.py's check and push rules: fake queue, logs and clock; no machines, no real pushes.

    python3 monitor/test_health.py
"""
import io
import json
import os
import time
import sys
from datetime import datetime, timedelta
from threading import Barrier
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
os.environ["TASKQ_LAST"] = os.path.join(fixture.tmpdir(), "last")
os.environ["TASKQ_STATE"] = fixture.tmpdir()
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "queue"))
import health as H  # noqa: E402
_observe_health = H.gather
import cfg  # noqa: E402
import switches as SW  # noqa: E402
import jobs as JB  # noqa: E402


def pause(machine, on=True):
    """machine paused (the request complete: no regular contact), or not."""
    if not on:
        return SW.drop("pause", machine)
    r = SW.put("pause", machine, "on", why_="maintenance")
    c = SW.D.connect(create=True)
    try:
        with SW.D.tx(c):
            SW.settle_pause(c, machine, r["request"], "fixture")
    finally:
        c.close()


def auto(name, on):
    cfg.settings()["auto"][name] = on

NOW = datetime(2026, 10, 16, 12, 0)
MET2 = "D116_gamma/V_save/2"
MEN0 = "D111_beta/V_save_n470/0"
PH = "site-res"  # the resident executor in the test config (ssh fake-res-host, label res); hub is also the store


ok = fixture.ok

with patch.dict(os.environ, HOME=fixture.tmpdir()):
    H.mark_live()
    live = H.proto.site_file(H.proto.LIVE)
    ok("a project pass records its active directory", json.load(open(live))["repo"] == os.path.realpath(fixture.FIX))
    with patch.dict(os.environ, TASKQ_STANDALONE="1"), patch("project.origin", side_effect=AssertionError("project git")):
        H.mark_live()
        record = json.load(open(live))
        ok("a standalone pass supersedes an old live project without consulting git",
           record["repo"] is None and record["origin"] is None and record["t"] > 0, record)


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

unknown_jobs = snap(jobs={"hub": None, PH: None})
ok("unreadable jobs pause scheduling and retain any prior observations",
   ids(unknown_jobs) == {"health:jobs"} and H.unknown_source("backup:failed:site", {}, H.coverage(unknown_jobs))
   and H.unknown_source(f"site:{PH}:jobs", {}, H.coverage(unknown_jobs)) and not H.unknown_source(f"disk:{PH}", {}, H.coverage(unknown_jobs)))
with patch.object(JB, "jobs", side_effect=PermissionError("unreadable")):
    ok("an inaccessible jobs directory is distinct from an empty one", H.hub_jobs() is None)
ok("a fresh installation has no Hub jobs", H.hub_jobs() == [])

s = snap(src={"hub": {"tasks": {}, "errors": {MEN0: "OSError: [Errno 5] Input/output error"}}})
ok("reading task status on the store failed (collect errors) -> reported separately, not as unreadable", "readerr:hub" in ids(s) and "unread:hub" not in ids(s))


# ---------------- hub queue to executors ----------------
INF = "infer/D103_alpha_one/x/frag_2"

ok("hub queue unreadable -> reported", "taskq:hub" in H.check(snap(taskq={"hub": None})))
ok("hub queue off (queue switch) -> reported after 60 minutes", H.check(snap(taskq={"hub": dict(enabled=False, tasks=[])})).get("tqoff:hub", {}).get("after") == 60)
with patch.object(SW, "queue_off", side_effect=OSError("controls unavailable")):
    report = H.check(snap(taskq={"hub": dict(enabled=False, tasks=[])}))
    ok("unreadable Hub switches preserve the pass and report an unknown queue",
       "tqoff:hub" not in report and "controls unavailable" in report["taskq:hub"]["msg"])
bq = [dict(key=INF, state="blocked", note="waiting for x, failed 2 times"), dict(key=MET2, state="claimed", assigned=PH)]
P = H.check(snap(taskq={"hub": dict(enabled=True, paused=False, tasks=bq)}))
ok("blocked tasks in the hub queue are not reported by a pass (relay reports tqblocked when all executors skipped it)", f"tqblocked:{INF}" not in P)


import subprocess  # noqa: E402

# ---------------- gather: GPU overview and scheduling probes ----------------
fakebin = fixture.tmpdir()
with open(os.path.join(fakebin, "nvidia-smi"), "w") as f:
    f.write('#!/bin/bash\necho "0, GPU-a, 37, 1200"; echo "1, GPU-b, 0, 5"\n')
os.chmod(os.path.join(fakebin, "nvidia-smi"), 0o755)
summary = H.probe_script(H.M.machine("hub"))
out = subprocess.run(["bash", "-s"], input=summary, capture_output=True, text=True,
                     env=dict(os.environ, PATH=fakebin + ":" + os.environ["PATH"])).stdout
gp = H.gpus_of(out.splitlines())
ok("GPU overview lists cards without collecting command lines",
   [(x["gpu"], x["util"], x["mem"], x["apps"]) for x in gp] == [("0", "37", "1200", []), ("1", "0", "5", [])]
   and "query-compute-apps" not in summary and "ps -o args" not in summary)
ok("scheduling checks configured GPU logs without polling graphics devices",
   H.GPU_SUMMARY not in H.probe_script(H.M.machine(PH), observe=True)
   and "GPULOG" not in H.probe_script(H.M.machine("hub"), observe=True) and "GPULOG" in H.probe_script(H.M.machine(PH), observe=True)
   and "GPULOG" not in H.probe_script(H.M.machine(PH)))
with open(os.path.join(fakebin, "df"), "w") as f:
    f.write('#!/bin/sh\n[ "$#" -eq 4 ] && [ "$4" = "/fixture/one path" ] || exit 3\nprintf "Avail\\n0\\n"\n')
os.chmod(os.path.join(fakebin, "df"), 0o700)
disk_probe = H.probe_script(dict(H.M.machine("hub"), disk=("/fixture/one path", 40, 15)))
disk_result = subprocess.run(["bash", "-s"], input=disk_probe, capture_output=True, text=True,
                             env=dict(os.environ, PATH=fakebin + ":" + os.environ["PATH"]))
ok("disk probe passes a space-containing path as a single argument and records a valid zero",
   disk_result.returncode == 0 and "DISK|0" in disk_result.stdout)
calls, scripts = [], {}
saved = (H.run_on, H.RM.store_op, H.taskq.local_status)
H.taskq.local_status = lambda full=None: dict(enabled=True, tasks=[])  # hub queue
RES_JOBS = [dict(id=4, name="gpu1", cmd="w", cwd="/", started=1.0, state="running", rc=None, ended=None, pid=42, stop=None)]
RES_LINE = ["JOBS|" + json.dumps(RES_JOBS)]


def fake_run_on(name, script, timeout=120):
    calls.append(("run_on", H.M.MACHINES[name]["label"]))
    scripts[name] = script
    jl = RES_LINE if "JOBS|" in script else []
    return 0, "\n".join(["BOOT|2026-10-01 08:00:00", "DISK|123", "GPU|0, GPU-a, 37, 1200"] + jl) + "\n"


COLLECTED = {"tasks": {MEN0: prog()}, "seglogs": []}


def fake_store_op(what, data, timeout=600, say=None):
    calls.append(("store_op", what, sorted(data)))
    return COLLECTED


HJ = H.cfg.state(H.proto.JOBS)
hj = wait_end(HJ, JB.start(HJ, f"relay_fetch:{MEN0}", "true", step="relay_fetch", key=MEN0, to=PH, label="fetch"))["id"]
H.run_on, H.RM.store_op = fake_run_on, fake_store_op
started = Barrier(2, timeout=5)


def parallel_probe(name, script):
    started.wait()
    return fake_run_on(name, script)


with patch.object(H, "run_on", parallel_probe):
    g = H.gather()
ok("gather: independent probes overlap and results keep machine order", list(g["ok"]) == H.M.probed())
ok("gather: GPU lines are parsed separately from health fields",
   g["probe"][PH] == {"BOOT": "2026-10-01 08:00:00", "DISK": "123"}
   and g["gpus"][PH] == [dict(gpu="0", uuid="GPU-a", util="37", mem="1200", apps=[])])
ok("gather: the probed machines (resident executor, hub and store) are probed; other machines are not connected",
   set(H.M.probed()) == {"hub", PH} and set(g["ok"]) == {"hub", PH}
   and sorted(c[1] for c in calls if c[0] == "run_on") == sorted(H.M.MACHINES[n]["label"] for n in ("hub", PH)))
ok("gather: s['jobs'] holds the hub's jobs read from its jobs dir and the resident executor's worker jobs from its probe's JOBS line",
   set(g["jobs"]) == {"hub", PH} and [(j["id"], j["name"], j["state"]) for j in g["jobs"]["hub"]] == [(hj, f"relay_fetch:{MEN0}", "done")]
   and g["jobs"][PH] == RES_JOBS, g["jobs"])
ok("gather: only a resident executor's probe asks for its worker jobs (jobs.py list --json on its jobs dir)",
   "JOBS|" not in scripts["hub"] and H.EX.of(PH).jobs_cmd(PH, "list", "--json") in scripts[PH]
   and f"{H.M.machine(PH)['root']}/{H.proto.ROOT['jobs']}" in scripts[PH], scripts)
RES_LINE = ["JOBS|"]
with patch.object(H, "probe_script", wraps=H.probe_script) as build:
    g = H.gather(observe=True)
    ok("scheduling requests no live GPU scan or resident history",
       not g["worker_jobs"] and all(call.args[2] is None and call.args[1]
                                    for call in build.call_args_list))

with patch.object(H, "runs_here", return_value=False):
    g = H.gather()
RES_LINE = ["JOBS|" + json.dumps(RES_JOBS)]
ok("gather: a JOBS line that does not read -> that executor's jobs None; the hub's jobs where the hub's files are not -> None",
   g["jobs"] == {"hub": None, PH: None} and g["ok"][PH] is True, g["jobs"])
ok("gather: job status is collected on the store (site_ops collect), filed under the store's name",
   {repr(c) for c in calls if c[0] == "store_op"} == {repr(("store_op", "collect", ["specs", "wait"]))} and g["src"] == {"hub": COLLECTED})


with patch.dict(H.M.MACHINES["hub"], {"scheduler": "resident", "root": os.path.join(HJ, "resident-fixture")}):
    for advertised, expected in (("JOBS|" + json.dumps(RES_JOBS), RES_JOBS), ("JOBS|[]", []), ("JOBS|", None)):
        with patch.object(H, "run_on", return_value=(0, "BOOT|2026-10-01 08:00:00\n" + advertised + "\n")):
            g = H.gather()
        ok("co-located worker history remains independent of the Hub background job history",
           g["worker_jobs"]["hub"] == expected
           and any(j["id"] == hj and j["name"] == f"relay_fetch:{MEN0}" and j["state"] == "done" for j in g["jobs"]["hub"]),
           (g["jobs"], g["worker_jobs"]))

with patch.object(H.taskq, "local_status", return_value=None), patch.object(H.RM, "store_op") as collect:
    g = H.gather()
    ok("an unreadable queue cannot replace Store observations with an empty success",
       not collect.called and not g["src"] and ("readerr", H.M.store()) in H.coverage(g))
with patch.object(H.RM, "store_op", return_value={}):
    g = H.gather()
    ok("an incomplete Store response is unknown", not g["src"] and H.M.store() in g["collect"])
with patch.object(H.RM, "store_op", side_effect=RuntimeError("timeout")):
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
with patch.object(H, "run_on", side_effect=lambda name, script: (0, "BOOT|2026-10-01 08:00:00")
                  if name == H.M.hub() else (124, "private fixture detail")):
    _failed = H.gather()
    ok("gather's health alert carries the timeout classification but not raw output",
       _failed["why"][PH] == "health probe timed out" and "private fixture detail" not in H.check(_failed)[f"down:{PH}"]["msg"])
    import plain
    notice = plain.problem(f"down:{PH}", H.check(_failed)[f"down:{PH}"])
    ok("a timeout push makes no claim about network or storage failure",
       "timed out" in notice and "network" not in notice and "private fixture detail" not in notice, notice)
with patch.object(H, "run_on", side_effect=lambda name, script: (0, "BOOT|2026-10-01 08:00:00")
                  if name == H.M.hub() else (0, "banner containing BOOT| but not the marker")):
    _failed = H.gather()
    ok("health outcomes distinguish successful marker and missing protocol fragment",
       _failed["ok"][H.M.hub()] and _failed["why"][PH] == "no health probe response marker")
with patch.dict(H.M.MACHINES[PH], ssh=None, agent=True), patch.object(H, "run_on",
        side_effect=lambda name, script: (0, "BOOT|2026-10-01 08:00:00") if name == H.M.hub() else (255, "private fixture connection")):
    _failed = H.gather()
    ok("failed agent-only probe retains a generic connection reason, not ssh None",
       _failed["why"][PH] == "health probe connection unavailable" and "ssh None" not in H.check(_failed)[f"down:{PH}"]["msg"])
H.run_on, H.RM.store_op = saved[:2]

# Really run collect on the store: code/current under the store root (~/demo_root in the temp HOME) is a hand-built bundle
# (fixture.store_bundle) and python3 is the one running the test; the store's data dir is temporary, a task just finished,
# its part log has been fetched to the store, outputs are still on the executor (not on the store)
_home, _data = fixture.tmpdir(), fixture.tmpdir()
fixture.store_bundle(os.path.join(_home, "demo_root"))
_seg = H.proto.task_log(MEN0, "77")
os.makedirs(os.path.dirname(os.path.join(_data, _seg)))
open(os.path.join(_data, _seg), "w").write("job h_1 @ hub, task=k, part 1, env base, code abc1234, 2026-11-01 10:00:00\n")
with patch.dict(os.environ, HOME=_home), patch.dict(H.M.MACHINES["hub"], data=_data), patch.object(H, "run_on", fake_run_on):
    g = H.gather()
ok("gather really runs collect on the store: a task whose outputs are still on the executor has no progress, its part log on the store is seen",
   g["ok"].get("hub") is not False and MEN0 not in (g["src"].get("hub") or {}).get("tasks", {"x": 1})
   and [x["name"] for x in g["src"]["hub"]["seglogs"]] == [os.path.basename(_seg)])
if g["ok"].get("hub") is False:
    print(g["why"]["hub"])
H.taskq.local_status = saved[2]

# ---------------- problems, and problems posted by hand: the hub database (monitor/problems.py) ----------------
import problems as PR  # noqa: E402
report = H.check(snap(src={PH: dict(stuck=["@seglogs", "task-a"], errors={"@seglogs": "fixture index", "task-b": "fixture task"})}))
ok("a separate log index failure never inflates the unreadable task count",
   report[f"unread:{PH}"]["data"]["keys"] == ["task-a"] and report[f"readerr:{PH}"]["data"]["n"] == 1
   and f"logindex:{PH}" in report)
report = H.check(snap(src={PH: dict(stuck=["@seglogs"])}))
ok("only the failed log index is reported when every task is readable",
   f"logindex:{PH}" in report and f"unread:{PH}" not in report and f"readerr:{PH}" not in report)
obs = snap(taskq={H.M.hub(): dict(enabled=True, tasks=[dict(state="claimed")])})
report = H.check(obs)
assert H.running(obs) == 1
with patch.object(H.taskq, "local_status", side_effect=H.taskq.DiskError("fixture second read timed out")):
    H.refresh_queue(obs)
H.queue_problems(obs, report)
ok("a failed later refresh replaces the initially healthy queue observation and retains unknown running count",
   H.running(obs) is None and "fixture second read timed out" in report[f"taskq:{H.M.hub()}"]["msg"])
with patch.object(H.taskq, "local_status", return_value=dict(enabled=True, tasks=[])):
    H.refresh_queue(obs)
H.queue_problems(obs, report)
ok("a later known-empty observation clears the read error and is distinguished from unknown",
   H.running(obs) == 0 and f"taskq:{H.M.hub()}" not in report and not obs.get("why", {}).get("taskq"))
_wdb = PR.open_db()


def tqp(*args, inp="", expected=0):
    with patch.object(sys, "stdin", io.StringIO(inp)):
        rc, text, err = fixture.capture(PR.main, list(args))
    assert rc == expected, (args, rc, err)
    return text


def current():
    return PR.problems(_wdb)[0]


board = ("post", "board", "board has new results", "waiting for confirmation")
tqp(*board)
tqp("post", "b-2_x", inp="from stdin\n")
posted_rows = json.loads(tqp("--all", "--json"))["problems"]
ok("post joins arguments or reads stdin and lists both without pushing",
   [x["msg"] for x in posted_rows] == ["from stdin", " ".join(board[2:])]
   and all(x["active"] and not x["push"] and x["type"] == "posted" for x in posted_rows))
for args in (("a/b", "x"), ("x y", "x"), ("empty",)):
    tqp("post", *args, expected=2)
    ok(f"invalid post {args} leaves the board intact", sorted(current()) == ["posted:b-2_x", "posted:board"])
ok("clear ignores missing names", "No posted problem nope" in tqp("clear", "b-2_x", "nope") and list(current()) == ["posted:board"])
help_text = subprocess.check_output([os.path.join(HERE, "../bin/taskq"), "problems", "post", "--help"], text=True)
ok("post help", "--at" in help_text and "--push" in help_text)
tqp("post", "later", "--at", "3d", "--push", "do it later")
later = current()["posted:later"]
all_text = tqp("--all")
ok("future notification is visible only under --all",
   later["after"] >= 3 * 24 * 60 and not later["active"] and later["data"] == dict(name="later", push=True)
   and H.proto.alert_push("posted:later", later["data"]) and "do it later" in all_text and "posted:later" in all_text
   and [x["id"] for x in json.loads(tqp("--json"))["problems"]] == ["posted:board"])
tqp("clear", "later")
before = dict(current()["posted:board"], first="2026-10-01 09:00", notified=True)
_wdb.execute("UPDATE problem SET body=? WHERE id='posted:board'", (json.dumps(before),))
tqp(*board)
after = current()["posted:board"]
ok("repeated post keeps first time and notification", after["first"] == before["first"] and after["notified"])

sent = []
H.push = lambda msg, **k: sent.append((k.get("title"), msg))
H.update({"disk:hub": H.problem("y")}, datetime.now(), _wdb)
ok("a pass retains posts", sorted(current()) == ["disk:hub", "posted:board"])
_old = current()
tqp("post", "board", "changed meanwhile")
tqp("post", "new", "posted meanwhile")
PR.save_problems(_wdb, _old, "x")
ok("concurrent edits and new posts win", current()["posted:board"]["msg"] == "changed meanwhile" and "posted:new" in current())
_old = current()
tqp("clear", "new")
PR.save_problems(_wdb, _old, "x")
ok("concurrent clear wins", "posted:new" not in current())
doc = json.loads(tqp("--json", "--all"))
ok("problems document schema and order", tuple(doc) == H.proto.PROBLEMS_TOP
   and [p["id"] for p in doc["problems"]] == ["disk:hub", "posted:board"] and all(tuple(p) == H.proto.PROBLEM_FIELDS for p in doc["problems"]))
tqp("clear", "board")
PR.save_problems(_wdb, {"disk:hub": dict(H.problem("y"), active=True, first="2026-11-05 13:00"), "gone:hub": H.problem("z")}, "2026-11-05 14:00")
tqp("post", "board2", "a note for the user")
active, everything = tqp(), tqp("--all")
ok("posted problems appear with IDs under Needs you and only --all lists inactive ones",
   "Needs you\n" in active and "  ! y\n      disk:hub (since " in active and "a note for the user\n      posted:board2" in active
   and "Info and not reported yet" not in active and "Info and not reported yet (1)" in everything and "gone:hub" in everything and "gone:hub" not in active)
tqp("clear", "board2")
PR.save_problems(_wdb, {}, None)
sent.clear()
with patch.object(H, "quiet", return_value=False):
    for n in (1, 2):
        text = tqp("post", "again", "--push", f"reminder {n}")
        assert "push requested" in text and not current()["posted:again"]["notified"]
        H.update({}, datetime.now(), _wdb)
        tqp("post", "again", "--push", f"repeated reminder {n}")
        H.update({}, datetime.now(), _wdb)
        assert len(sent) == n and current()["posted:again"]["notified"]
        tqp("clear", "again")
ok("clear and immediately repost: one push per generation, not per edit", len(sent) == 2)
sent.clear()

s = snap()
s["probe"][PH]["DISK"] = str(int(10e9))
P = H.check(s)
ok("site-res disk under 15 GB -> urgent", P[f"disk:{PH}"]["level"] == "urgent")
s["probe"][PH]["DISK"] = str(int(30e9))
ok("site-res disk under 40 GB -> notice", H.check(s)[f"disk:{PH}"]["level"] == "normal")
s["probe"][PH]["DISK"] = "-1"
ok("negative free space still raises the urgent disk warning", H.check(s)[f"disk:{PH}"]["level"] == "urgent")
s["probe"][PH]["DISK"] = ""
missing = H.coverage(s)
ok("a failed disk reading preserves only the prior disk problem",
   ("disk", PH) in missing and H.unknown_source(f"disk:{PH}", {}, missing)
   and not H.unknown_source(f"site:{PH}:fail:fixture", {}, missing))
s["probe"][PH]["DISK"] = "40000000000"
ok("a valid reading ends disk uncertainty", ("disk", PH) not in H.coverage(s))
s["probe"][PH].update(GPULOG="local time", GPULOGAGE="601")
ok("GPU logging age computed on its own host does not depend on the Hub timezone", f"gpulog:{PH}" in H.check(s))
s["probe"][PH]["GPULOGAGE"] = "90"
ok("an idle host with a fresh GPU log needs no warning", f"gpulog:{PH}" not in H.check(s))
s["probe"][PH]["GPULOGAGE"] = "missing"
ok("a confirmed missing log is reported", f"gpulog:{PH}" in H.check(s))
s["probe"][PH]["GPULOGAGE"] = "bogus"
ok("an unreadable GPU probe preserves the previous log warning", ("gpulog", PH) in H.coverage(s))

s = snap()
boot_id = "adb179fe-a1b4-4084-862c-befd49ca6aef"
s["probe"][PH]["BOOT"] = f"{boot_id}|7200.12|{ts(NOW - timedelta(hours=2))}"
s["probe"]["hub"]["BOOT"] = f"{boot_id}|10800|{ts(NOW - timedelta(hours=3))}"
P = H.check(s)
ok("a boot event belongs to one host and boot, even when the Hub shares that boot",
   sorted((k, p["msg"], p["kind"]) for k, p in P.items() if k.startswith("boot:")) == [
       (f"boot:hub:{boot_id}", "hub rebooted at 10-16 09:00", "event"),
       (f"boot:{PH}:{boot_id}", "res rebooted at 10-16 10:00" + H.proto.REBOOT_RESIDENT, "event")])
prev = f"boot:{PH}:{ts(NOW - timedelta(hours=2, seconds=1))}"
prior, causes = {prev: dict(notified=True, cause=prev)}, {prev: {"n": 1}}
H.migrate_boot_keys(P, prior, causes)
new_id = f"boot:{PH}:{boot_id}"
ok("the first boot-ID reading inherits the same host's earlier notification",
   set(prior) == set(causes) == {new_id} and prior[new_id]["notified"] and prior[new_id]["cause"] == new_id)
s["probe"][PH]["BOOT"] = f"{boot_id}|7201|2026-10-15 01:00:00"
ok("time zone changes do not alter the notification identity", new_id in H.check(s))
s["probe"][PH]["BOOT"] = "unavailable"
ok("incomplete boot information cannot retire the previous event", ("boot", PH) in H.coverage(s))
s["probe"][PH]["BOOT"] = s["probe"]["hub"]["BOOT"] = f"{boot_id}|86400|2026-10-16 11:59:59"
ok("a reboot long ago is not reported", not [k for k in H.check(s) if k.startswith("boot:")])


# ---------------- fifth machine: only add an entry to the table (missing fields use defaults) ----------------
H.M.MACHINES["fake"] = dict(label="fake", hostname=r"fake-host", ssh="fake", scheduler="resident", root="~/q",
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
_wdb = PR.open_db()
sent = []
H.push = lambda msg, **kw: sent.append((kw.get("title", ""), msg))


def run(P, now):
    sent.clear()
    H.update({k: dict(v) for k, v in P.items()}, now, _wdb)
    return list(sent)


A = {f"disk:{PH}": dict(msg="res disk", level="normal", kind="state", after=0, data=dict(path="/data", free_gb=12.0))}
U = {"db:hub": dict(msg="cannot write the hub database", level="urgent", kind="state", after=0)}
day1 = datetime(2026, 10, 16, 12, 0)
import events as _EVP  # noqa: E402
import relay  # noqa: E402
requested = day1.timestamp() - 2 * 3600 + 37
SW.put("pause", PH, "on", now=requested)
try:
    blocked = relay.wind_down(dict(controls=SW.Controls.read()), PH, None, {}, dry=True)[1]
    pause_problem = {k: H.from_step(v) for k, v in blocked.items()}
    for seconds in (3599, 3600, 3601):
        output = run(pause_problem, datetime.fromtimestamp(requested + seconds))
        ok(f"pause delay at {seconds}s uses the request including seconds", bool(output) == (seconds == 3600))
finally:
    SW.drop("pause", PH)

backup_id = H.alert_id("backup", "failed", PH)
run({backup_id: H.problem("failed backup")}, day1)
for i in range(2):
    unknown, stuck = set(), {}
    with H.pass_step(stuck, unknown, "backup"):
        raise OSError("fixture")
    H.update({}, day1, _wdb, unseen=unknown)
ok("two failed backup checks cannot retire the original evidence", not current()[backup_id].get("absent"))
run({}, day1)
run({}, day1)
ok("two successful checks retire the old backup fault", backup_id not in current())

_pev = lambda: _EVP.query(_wdb, source="notify", kind=H.proto.EV_PUSH)  # noqa: E731
_before = len(_pev())
out = run(A, day1)
ok("a new daytime problem: one push in plain words", len(out) == 1 and out[0][0] == f"{H.NAME}: needs attention" and "disk fills" in out[0][1])
_pe = _pev()[_before:]
ok("each push is one event (source notify, kind push): the problem names and the text's first line",
   len(_pe) == 1 and json.loads(_pe[0]["data"])["problems"] == [f"disk:{PH}"] and _pe[0]["msg"].startswith(f"pushed disk:{PH}: ")
   and out[0][1].splitlines()[0] in _pe[0]["msg"] and json.loads(_pe[0]["data"])["title"] == out[0][0], _pe)
ok("the same problem is not pushed twice", run(A, day1 + timedelta(minutes=30)) == [] and len(_pev()) == _before + 1)
ok("no push after recovery", run({}, day1 + timedelta(hours=1)) == [])
N = {"disk:hub": dict(A[f"disk:{PH}"])}
ok("a normal problem at night is not pushed", run(N, datetime(2026, 10, 16, 23, 0)) == [])
out = run({**N, **U}, datetime(2026, 10, 17, 1, 0))
ok("an urgent problem at night is pushed at once", len(out) == 1 and out[0][0] == f"{H.NAME}: urgent" and "cannot write" in out[0][1])
out = run({**N, **U}, datetime(2026, 10, 17, 8, 5))
ok("the first morning check pushes what was held at night", len(out) == 1 and "disk fills" in out[0][1] and "cannot write" not in out[0][1])
ok("no push after it was pushed", run(N, datetime(2026, 10, 17, 8, 35)) == [])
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
ok("missed by one pass: still listed as it was, and back it is the same problem (not pushed again, keeps when it started)",
   len(out) == 1 and run({}, d3 + timedelta(minutes=30)) == [] and current()["down:site-slurm"].get("absent") == 1
   and run(F, d3 + timedelta(hours=1)) == [] and current()["down:site-slurm"]["first"] == "2026-10-18 12:00"
   and "absent" not in current()["down:site-slurm"])
ok("missed by PROBLEM_GONE_PASSES passes in a row: gone", H.proto.PROBLEM_GONE_PASSES == 2 and run({}, d3 + timedelta(hours=2)) == []
   and run({}, d3 + timedelta(hours=2, minutes=5)) == [] and "down:site-slurm" not in current())
_back = run(F, d3 + timedelta(hours=3))
ok("gone and back within PROBLEM_KEEP: listed again, not pushed again; when it started counts anew", _back == []
   and current()["down:site-slurm"]["first"] == "2026-10-18 15:00" and current()["down:site-slurm"]["active"])
D9 = {"down:site-slurm": dict(F["down:site-slurm"], after=60)}
run({}, d3 + timedelta(hours=4)), run({}, d3 + timedelta(hours=4, minutes=5))
run(D9, d3 + timedelta(hours=5))
ok("a problem with a delay (after) that comes back waits that delay again before it is listed",
   not current()["down:site-slurm"]["active"])
run({}, d3 + timedelta(hours=6)), run({}, d3 + timedelta(hours=6, minutes=5))
ok("back after PROBLEM_KEEP: a new problem, pushed again", H.proto.PROBLEM_KEEP >= 24 * 3600
   and len(run(F, d3 + timedelta(hours=6, seconds=H.proto.PROBLEM_KEEP + 600))) == 1)
d4 = datetime(2026, 10, 20, 12, 0)
out1 = run(A, d4)
out2 = run({k: dict(v, level="urgent") for k, v in A.items()}, d4 + timedelta(minutes=30))
out3 = run({k: dict(v, level="urgent") for k, v in A.items()}, d4 + timedelta(hours=1))
ok("a pushed problem that gets worse (disk normal -> urgent) is pushed again, once", len(out1) == 1 and len(out2) == 1
   and out2[0][0] == f"{H.NAME}: urgent" and out3 == [])
EV = {f"boot:{PH}:2026-10-19 13:00:00": dict(msg="res rebooted", level="normal", kind="event", after=0)}
ok("an event (happened once) that comes back within PROBLEM_KEEP after going away is listed but not pushed again",
   len(run(EV, d4 + timedelta(hours=2))) == 1 and run({}, d4 + timedelta(hours=2, minutes=30)) == []
   and run({}, d4 + timedelta(hours=2, minutes=35)) == [] and run(EV, d4 + timedelta(hours=3)) == [] and f"boot:{PH}:2026-10-19 13:00:00" in current())
SF = {f"site:{PH}:fail:a@1": dict(msg="a@1 failed", level="normal", kind="state", after=0, data=dict(key="a@1")),
      "relayfetch:b": dict(msg="fetch b failed", level="normal", kind="state", after=0, data=dict(machine=PH)),
      f"disk:{PH}": dict(A[f"disk:{PH}"]), f"site:{PH}:down": dict(msg="cannot read", level="normal", kind="state", after=0)}
dU = d4 + timedelta(hours=4)
_o = run(SF, dU)
sent.clear()
for i in range(1, 4):
    H.update({}, dU + timedelta(minutes=5 * i), _wdb, unseen={("relay", PH), ("disk", PH)})
_kept = current()
ok("while a machine cannot be read (probe or status), the problems read from it stand as they were for any number of passes,"
   " not pushed again; the one saying it cannot be read goes as usual",
   len(_o) == 1 and sent == [] and all(k in _kept and not _kept[k].get("absent") for k in SF if k != f"site:{PH}:down")
   and f"site:{PH}:down" not in _kept and _kept[f"site:{PH}:fail:a@1"]["first"] == dU.strftime("%Y-%m-%d %H:%M"))
run({}, dU + timedelta(minutes=30)), run({}, dU + timedelta(minutes=35))
ok("read again and not found for PROBLEM_GONE_PASSES passes: gone", not [k for k in current() if k in SF])
_s = dict(ok={"hub": True, PH: False}, unread=["site-slurm"])
ok("machines a pass could not read: its probe failed or the relay could not read its status; paused ones left out",
   {("boot", PH), ("relay", "site-slurm")} <= H.coverage(_s)
   and (pause(PH), ("boot", PH) not in H.coverage(_s))[1])
pause(PH, False)
_store = H.M.store()
_lost = H.coverage(snap(src={}, collect={_store: "collection timed out"}))
_read = f"readerr:{_store}"
_pending = f"site:{PH}:switches"
_freeze_start = dU + timedelta(minutes=40)
_flash = dict(msg="status read failed", level="normal", kind="state", after=0)
_pending_body = dict(msg="unconfirmed switch error", level="normal", kind="state", after=60)
run({_read: _flash, _pending: _pending_body}, _freeze_start)
run({_pending: _pending_body}, _freeze_start + timedelta(minutes=4))
_freeze_pre = current()[_read]["absent"]
sent.clear()
for minutes in (80, 85):
    H.update({}, _freeze_start + timedelta(minutes=minutes), _wdb, unseen=_lost | {("relay", PH)})
ok("unknown collection freezes a previous absence and does not activate a delayed stale warning",
   current()[_read]["absent"] == _freeze_pre == 1 and not current()[_pending]["active"] and not sent)
run({}, _freeze_start + timedelta(minutes=90))
ok("the next authoritative negative scan can retire previously absent alerts and counts as the first miss for previously seen alerts",
   _read not in current() and current()[_pending]["absent"] == 1)
run({}, _freeze_start + timedelta(minutes=95))
ok("two authoritative misses retire a previously frozen alert", _pending not in current())
with patch.object(H.M, "paused", side_effect=lambda n: "paused" if n == _store else None):
    ok("a deliberately paused Store does not retain an unreadable observation",
       not H.unknown_source(_read, {}, H.coverage(snap(src={}, collect={_store: "maintenance"}))))

def _group_task(label):
    pid = f"site:{PH}:fail:{label}"
    return {pid: dict(msg=f"{label} failed", level="normal", kind="state", after=0,
                      data=dict(key=label))}
_group_start = _freeze_start + timedelta(hours=5)
g1, g2, g3 = (_group_task(label) for label in ("replace-a", "replace-b", "replace-c"))
ok("one newly confirmed task failure establishes a one-item notification baseline", len(run(g1, _group_start)) == 1)
ok("one failure replacing another does not double concurrently confirmed failures",
   run(g2, _group_start + timedelta(minutes=5)) == [] and current()[next(iter(g1))]["absent"] == 1)
_dup_report = run(g1 | g2, _group_start + timedelta(minutes=10))
ok("A then B then A+B doubles even though both were covered individually",
   len(_dup_report) == 1 and "replace-a" in _dup_report[0][1] and "same cause" in _dup_report[0][1])
ok("a second observation of the doubled group does not page again", not run(g1 | g2, _group_start + timedelta(minutes=15)))
ROOM = {f"tqroom:k{i}": dict(msg=f"k{i}: no room", level="normal", kind="state", after=0, data=dict(key=f"k{i}", places=["b", "a"]))
        for i in range(192)}
d5 = datetime(2026, 10, 21, 14, 0)
out = run({**ROOM, **F}, d5)
ok("192 problems with one cause: one line in one push, with how many share it", len(out) == 1 and " (2 items)" in out[0][0]
   and out[0][1].count("+191 more with the same cause") == 1 and out[0][1].count("\n- ") == 1)
_rows = {r["id"]: r for r in PR.problem_rows(current())}
ok("problem rows carry cause, push and members", _rows["tqroom:k5"]["cause"] == "tqroom:a,b" and _rows["tqroom:k5"]["members"] == 192
   and _rows["tqroom:k5"]["push"] is True and _rows["down:site-slurm"]["members"] == 1)
MORE = {f"tqroom:m{i}": dict(ROOM["tqroom:k0"], data=dict(key=f"m{i}", places=["a", "b"])) for i in range(150)}
ok("more problems with a cause already pushed: not pushed until they double", run({**ROOM, **MORE}, d5 + timedelta(minutes=30)) == [])
MORE2 = {f"tqroom:n{i}": dict(ROOM["tqroom:k0"], data=dict(key=f"n{i}", places=["a", "b"])) for i in range(50)}
out = run({**ROOM, **MORE, **MORE2}, d5 + timedelta(hours=1))
ok("pushed again once they double (192 -> 392)", len(out) == 1 and "+391 more" in out[0][1])
ok("passes without the cause end it: the next one is pushed", run({}, d5 + timedelta(hours=2)) == []
   and run({}, d5 + timedelta(hours=2, minutes=5)) == [] and len(run({"tqroom:z": ROOM["tqroom:k0"]}, d5 + timedelta(hours=3))) == 1)


def posted(name, text, push=False):
    pid, body = PR.posted_problem(name, text, "2026-10-17 11:00", push=push)
    with PR.D.tx(_wdb):
        _wdb.execute("INSERT OR REPLACE INTO problem(id, body) VALUES(?, ?)", (pid, json.dumps(body)))


posted("board", "board waiting for confirmation")
ok("posted problems are not pushed, only listed under problems", run({}, datetime(2026, 10, 17, 11, 30)) == []
   and "posted:board" in current())
posted("ring", "look now", push=True)
_out = run({}, datetime(2026, 10, 17, 12, 0))
ok("one posted with --push is pushed (its data's push overrides the rule for posted problems); the others still not",
   len(_out) == 1 and "look now" in _out[0][1] and "board waiting" not in _out[0][1])
PR.clear(_wdb, "board"), PR.clear(_wdb, "ring")

# A delivery decision may cross a quiet-hours boundary after observation.
def _clock_alert(pid, level="normal"):
    return {pid: H.problem("clock fixture", level=level)}

_cross, _cross2, _urgent = "fixture:clock1", "fixture:clock2", "fixture:clock3"
_begin = datetime(2026, 12, 17, 22, 59)
_sleep = datetime(2026, 12, 17, 23, 5)
_wake = datetime(2026, 12, 18, 8, 5)
sent.clear()
H.update(_clock_alert(_cross), _begin, _wdb, notify_clock=lambda: _sleep)
ok("a pass that reaches quiet hours before delivery defers a normal notification and keeps observation time",
   not sent and current()[_cross]["first"] == "2026-12-17 22:59")
H.update(_clock_alert(_cross) | _clock_alert(_cross2), _sleep, _wdb, notify_clock=lambda: _wake)
ok("a pass that reaches daylight before delivery sends deferred notices without changing first seen",
   len(sent) == 1 and current()[_cross]["first"] == "2026-12-17 22:59" and current()[_cross2]["notified"])
sent.clear()
H.update(_clock_alert(_urgent, "urgent"), _sleep, _wdb, notify_clock=lambda: _sleep)
ok("an urgent alert can still be sent across the quiet boundary", len(sent) == 1 and "urgent" in sent[0][0])


def _blocked_at(place):
    return {"tqroom:move": H.problem("no capacity", data=dict(places=[place]))}


ok("an unchanged alert id with a different cause is independently eligible",
   len(run(_blocked_at("first"), _wake)) == 1 and len(run(_blocked_at("second"), _wake)) == 1
   and not run(_blocked_at("second"), _wake))


# The observation commits before delivery. Edits in the same generation retain their text,
# while a cleared and re-posted reminder must independently request a notification.
import push as _notify  # noqa: E402
other = PR.open_db()
_delivery = datetime.now().replace(hour=12, minute=0) + timedelta(days=1)
for label in ("edit", "replace", "remove"):
    PR.post(other, label, "original", push=True)


def concurrent_post(text, **kw):
    assert not _wdb.in_transaction and "original" in text
    assert PR.problems(other)[1] == _delivery.strftime("%Y-%m-%d %H:%M")
    PR.post(other, "edit", "updated", push=True)
    PR.clear(other, "remove")
    PR.clear(other, "replace")
    PR.post(other, "replace", "replacement", push=True)


with patch.object(H, "push", concurrent_post):
    _, confirmed = H.update({}, _delivery, _wdb)
    after_delivery = current()
    ok("in-flight notification cannot replace edits, resurrect a clear, or acknowledge a new generation",
       confirmed and after_delivery["posted:edit"]["msg"] == "updated" and after_delivery["posted:edit"]["notified"]
       and "posted:remove" not in after_delivery and not after_delivery["posted:replace"]["notified"])
replacement = run({}, _delivery)
ok("only the replacement requests another push", len(replacement) == 1 and replacement[0][1] == "replacement")
PR.clear(other, "edit"), PR.clear(other, "replace")
other.close()

with patch.object(H, "push", side_effect=OSError("offline")):
    _, confirmed = H.update(_clock_alert("fixture:network"), _wake, _wdb)
    ok("delivery failure leaves an active unacknowledged alert", not confirmed and not current()["fixture:network"]["notified"])
with patch.object(H, "logged", side_effect=OSError("logging unavailable")):
    retry = run(_clock_alert("fixture:network"), _wake)
    ok("a log failure after confirmed delivery never retries the push", len(retry) == 1
       and current()["fixture:network"]["notified"] and not run(_clock_alert("fixture:network"), _wake))
with patch.object(PR, "acknowledge", side_effect=OSError("disk unavailable")):
    _, confirmed = H.update(_clock_alert("fixture:ack"), _wake, _wdb)
    ok("missing local acknowledgement is distinguished from transport failure",
       confirmed and not current()["fixture:ack"]["notified"])

with patch.object(_notify, "push") as notify, patch.object(_notify, "logged"):
    H.update({}, _sleep, None, can_write=False)
    H.update({}, _sleep, None, can_write=False)
    ok("database outage reports immediately without a writable database and deduplicates during quiet hours", notify.call_count == 1)
    H.update({}, _sleep, _wdb)
    H.update({}, _sleep, None, can_write=False)
    ok("a recovered database permits a future outage alert", notify.call_count == 2)
    _notify.recovered("db-unwritable")
    _notify.once("fixture-start", "retry one", _sleep)
    _notify.once("fixture-start", "retry two", _wake)
    _notify.once("fixture-start", "retry three", _wake)
    ok("independent alerts wait for daylight and deduplicate by fault across attempts", notify.call_count == 3)
    _notify.recovered("fixture-start")
    with patch.object(_notify, "push", side_effect=OSError("failed")):
        assert "failed" in _notify.once("fixture-start", "offline", _wake)
    _notify.once("fixture-start", "online", _wake)
    ok("a failed independent alert retries", notify.call_count == 4)
    _notify.recovered("fixture-start")


# ---------------- relay / advance errors do not stop the pass ----------------
import types  # noqa: E402
got = {}
relay_calls = []
H.gather, H.update = (lambda **kwargs: (relay_calls.append("gather"), snap())[1]), (lambda P, now, db, dry=False, unseen=(), can_write=None, **kwargs: got.update(P))
rl = types.ModuleType("relay")
rl.wanted_bundle = object
rl.update_code = lambda stuck, wanted: (relay_calls.append("code"), stuck.update({"c:d": "e"}))
rl.run_all = lambda s, dry=False, times=None: (relay_calls.append(dry), ([], {"x:y": "z"}))[1]
sys.modules["relay"] = rl
adv = types.ModuleType("advance")
adv.run = lambda s, dry=False, say=None, invalidated=None: 1 / 0
sys.modules["advance"] = adv
sys.argv = ["health.py"]
H.main()
ok("advance.py failed: reported, the pass still finishes",
   "advance:error" in got and "ZeroDivisionError" in got["advance:error"]["msg"])
ok("sending has one entry point: relay.run_all called once, its problems arrive",
   relay_calls[-1:] == [False] and got.get("x:y", {}).get("msg") == "z" and "relay:error" not in got)
ok("the store's bundle is updated first (relay.update_code, before gather), its problems arrive",
   relay_calls == ["code", "gather", False] and got.get("c:d", {}).get("msg") == "e")
relay_calls.clear()
H.main(["-n"])
ok("a dry run (taskq plan) pushes no bundle", "code" not in relay_calls and "gather" in relay_calls)
with patch.object(cfg, "standalone", return_value=True), patch.object(adv, "run", return_value=([], {})) as advance:
    for i, path in enumerate((None, "settings.json"), 1):
        with patch.object(cfg, "settings_file", return_value=path):
            H.main(["-n"])
            ok(f"standalone runtime {path} advances once", advance.call_count == i)
# Unknown job state and a database without a writer must never become permission to start work.
with (patch.object(rl, "enforce_drains", create=True, return_value=([], {})) as drains,
      patch.object(rl, "run_all") as feed, patch.object(adv, "run") as advance,
      patch.object(H, "gather", return_value=snap(jobs={H.M.hub(): None})) as gather,
      patch.object(H, "update") as notify):
    ok("an unreadable Hub job list prevents dispatch while existing drains are still enforced",
       H.main([]) == 0 and drains.call_count == 1 and not feed.called and not advance.called)
    gather.reset_mock()
    notify.reset_mock()
    with patch.object(PR, "open_db", return_value=None), patch.object(rl, "update_code") as deploy:
        ok("an unavailable database blocks dispatch, deployment and upkeep before mutation",
           H.main([]) == 1 and drains.call_count == 2 and not deploy.called and not gather.called
           and notify.call_count == 1 and notify.call_args.kwargs["can_write"] is False)
        with patch.object(H, "housekeep") as maintenance:
            ok("background progress never pushes and upkeep requires a writer",
               H.main(["--progress"]) == 1 and notify.call_count == 1 and H.main(["--housekeep"]) == 1
               and not maintenance.called and drains.call_count == 2)
with patch.object(H, "hub_jobs", return_value=None), patch.object(H.taskq, "local_status", return_value={"tasks": []}):
    ok("an incomplete job inventory never publishes a new empty view", H.current_view({}) is None)
sys.modules["relay"] = None  # import fails
got.clear()
H.main()
ok("relay.py import failed: relay:code and relay:error reported, the pass still finishes",
   "relay:code" in got and "relay:error" in got and "advance:error" in got)

# ---------------- one pass at a time (pass lock), slow passes, the hub loop's alerts, due times, modes ----------------
import fcntl  # noqa: E402
gathered, pushed = [], []
H.gather = lambda observe=False, **kwargs: gathered.append(observe) or snap(taskq={H.M.hub(): dict(enabled=True, tasks=[])})
_real_push, H.push = H.push, lambda msg, **kw: pushed.append(msg)
import push as _PU  # noqa: E402
_real_pu_push, _PU.push = _PU.push, lambda msg, **kw: pushed.append(msg)
_before = len(_pev())
_PU.once("pass_killed", "A scheduling pass ran too long\nmore", datetime(2026, 11, 3, 12, 0))
_pe = _pev()
ok("push.once (the hub loop's own pushes) is logged as one push event too", len(_pe) == _before + 1 and pushed[-1].startswith("A scheduling")
   and _pe[-1]["msg"] == "pushed pass_killed: A scheduling pass ran too long" and json.loads(_pe[-1]["data"])["problems"] == ["pass_killed"], _pe[-1:])
pushed.clear()
_real_dt = H.datetime


class _Noon(_real_dt):
    @classmethod
    def now(cls, tz=None):
        return _real_dt(2026, 11, 3, 12, 0)


H.datetime = _Noon
_lk = open(H.C.pass_lock_path(), "a+")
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
ok("taskq plan (dry run) observes lightweight log timestamps without the pass lock", gathered == [True])
fcntl.flock(_lk, fcntl.LOCK_UN)
_lk.close()
def result():
    import tempfile
    with tempfile.TemporaryFile() as f:
        assert H.main(["--round", "test", "--result-fd", str(os.dup(f.fileno()))]) == 0
        f.seek(0)
        return json.load(f)


first_result = result()
_db = PR.open_db(write=False)
ok("lock free: the pass runs, takes the lock (its pid in the lock file), records how long it took, its parts and how many tasks run",
   len(gathered) == 2 and isinstance(PR.D.get_meta(_db, "pass_took"), int)
   and {"gather", "advance", "feed", "push"} <= set(PR.D.get_meta(_db, "pass_steps") or {})
   and open(H.C.pass_lock_path()).read().split()[0] == str(os.getpid())
   and first_result["running"] == 0)
# Both follow-up reads happen after an initially good scan; health and progress
# must reflect the last available authoritative view rather than the first scan.
def queue_edit(s, dry=False, say=None):
    return ["edited"], {}


_queue_alert = "taskq:" + H.M.hub()
seen_after_invalidation = []


def capture_queue_for_relay(s, dry=False, times=None):
    seen_after_invalidation.append(s["taskq"][H.M.hub()])
    if seen_after_invalidation[-1]:
        s["decision"] = dict(reason=None, observed=time.time())
    return [], {}


def stale_queue_fixture(**kw):
    return snap(taskq={H.M.hub(): dict(enabled=True, tasks=[], observed="before Store mutation")})


with (patch.dict(sys.modules, {"relay": rl}), patch.object(rl, "run_all", capture_queue_for_relay),
      patch.object(adv, "run", queue_edit), patch.object(H, "gather", stale_queue_fixture)):
    with patch.object(H.taskq, "local_status", side_effect=OSError("temporary read failure")):
        got.clear()
        failed = result()
    ok("pass reports the late queue failure without guessing how many tasks run",
       _queue_alert in got and failed["running"] is None and not failed["complete"])
    ok("relay after store invalidation receives unknown, never the old completed view",
       seen_after_invalidation == [None])
    fresh_queue = dict(enabled=True, tasks=[])
    with patch.object(H.taskq, "local_status", return_value=fresh_queue):
        got.clear()
        refreshed = result()
    ok("a passing late queue refresh clears the alert and records a genuinely empty queue",
       _queue_alert not in got and refreshed["running"] == 0)
    ok("relay after store invalidation receives only the new authoritative queue",
       seen_after_invalidation == [None, fresh_queue])
_wdb = PR.open_db()
with PR.D.tx(_wdb):
    PR.D.set_meta(_wdb, "pass_took", H.proto.PASS_SLOW + 300)
    PR.D.set_meta(_wdb, "pass_steps", {"gather": 30, "feed": 1500, "relay prepare:lab": 900, "relay finish:lab": 400, "relay assign": 5, "push": 2})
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
_rl.observe = lambda s_, names=None: _obs.append(names) or ["site-res"]
sys.modules["relay"] = _rl
rc = H.main(["--progress"])
_db = PR.open_db(write=False)
ok("--progress: skips the full machine probes, scheduling and notifications",
   rc == 0 and not gathered and _obs == [None] and not got and not pushed)
with patch.object(H.taskq, "facts", side_effect=AssertionError("repeated store scan")):
    ok("an early read targets only the named site, without another Store scan",
       H.main(["--progress", PH]) == 0 and _obs == [None, [PH]] and not gathered and not pushed)
sys.modules["relay"] = None
_real_gather, H.gather = H.gather, lambda observe=False, **kwargs: 1 / 0
pushed.clear()
ok("observation exceptions are nonzero and never push", H.main(["--progress"]) == 1 and not pushed)
with patch.object(H.C, "format_problem", return_value="test incompatible format"):
    ok("observation refusing an incompatible format never pushes", H.main(["--progress"]) == 1 and not pushed)
with patch.object(H, "LOAD_ERROR", ValueError("local fixture")):
    ok("observation unable to load configuration never pushes", H.main(["--progress"]) == 1 and not pushed)
rc_a, rc_b = H.main([]), H.main([])
ok("a crash inside a pass: exit 1, pushed once (the same error is not pushed again)",
   (rc_a, rc_b) == (1, 1) and len(pushed) == 1 and "crashed" in pushed[0] and "ZeroDivisionError" in pushed[0])
H.gather = _real_gather
H.main([])
H.gather = lambda observe=False, **kwargs: 1 / 0
H.main([])
ok("the next good pass clears the crash mark (a new crash is pushed again)", len(pushed) == 2, pushed)
H.gather = _real_gather
with patch.object(H, "update", side_effect=RuntimeError("late fixture")):
    ok("a late scheduling failure warns that effects might already have occurred",
       H.main([]) == 1 and "some work may have completed" in pushed[-1] and "nothing was checked" not in pushed[-1])

H.push, _PU.push, H.datetime = _real_push, _real_pu_push, _real_dt

# ---------------- plain wording (plain.py): labels, task key -> experiment name + task short name ----------------
with patch("plain._plan", {"A": "general", "A_B": "specific", "AB": "not a match"}):
    import plain as _PL_MATCH
    ok("analysis titles prefer an exact or longest underscore-delimited ID",
       _PL_MATCH.plan_of("A_B") == "A_B specific" and _PL_MATCH.plan_of("A_B_run") == "A_B specific"
       and _PL_MATCH.plan_of("A_BB") == "A general" and _PL_MATCH.plan_of("ABX") is None)
with patch("plain._plan", {"A_B": "specific", "A": "general"}):
    ok("reversing plugin declaration order cannot change the analysis label",
       _PL_MATCH.plan_of("A_B_run") == "A_B specific")

import plain as PL  # noqa: E402
_k = "fixture/run@1"
ok("plain: task identity survives without a table", PL.key_name(_k) == _k)

# plain wording from structured data: the push text of each problem kind
_ki = "infer/" + _k
s = snap(src={"hub": {"tasks": {}, "stuck": ["a/b/0", "c/d/1"]}, PH: {"tasks": {MEN0: prog(end=NOW - timedelta(hours=2))}}},
)
s["probe"][PH]["DISK"] = str(int(10e9))
P = H.check(s)
_rl = {f"site:{PH}:fail:{MEN0}": dict(msg="...failed (oom) after 3 automatic retries...", data=dict(state="failed", progress=True, failures=1,
                                                                                                 why="CUDA out of memory", cls="oom", retries=3)),
       f"site:{PH}:fail:{_ki}": dict(msg="...is bad...", data=dict(state="bad", progress=False)),
       f"site:{PH}:drained": dict(msg="...drained automatically...", data=dict(why="3 different tasks failed here within 1 h: a, b, c")),
       f"site:{PH}:orphan:zz": dict(msg="...unrecognized...", data=dict(unknown=True)),
       f"site:{PH}:orphan:{MEN0}": dict(msg="...not claimed there...", data=dict(unknown=False)),
       f"site:{PH}:stagelock": dict(msg="...staging lock...", data=dict(machine=PH, key=MEN0, pid=7, hours=2.5)),
       f"site:{PH}:jobs": dict(msg="...cancelled before start...", data=dict(machine=PH, n=3, why="was cancelled by user 1234 before it started")),
       f"site:{PH}:cut:{MEN0}": dict(msg="...stopped...", data=dict(machine=PH, key=MEN0, n=3, why="was preempted after 2.0 h", limit=False)),
       f"site:{PH}:cut:{_ki}": dict(msg="...stopped...", data=dict(machine=PH, key=_ki, n=1, why="hit its time limit after 72.0 h", limit=True)),
       f"tqblocked:{_ki}": dict(msg="...all skipped...", data=dict(key=_ki))}  # reported by relay
P.update({k: H.from_step(v) for k, v in _rl.items()})
_f, _l1 = PL.key_name(MEN0), H.M.machine(PH)["label"]
_lh = H.M.machine("hub")["label"]
want = {"unread:hub": f"2 tasks on {_lh} have unreadable files (its storage is probably stuck); they are not sent out for now, the rest continue",
        f"tqblocked:{_ki}": f"{PL.key_name(_ki)}: every eligible executor skipped it",
        f"disk:{PH}": f"{_l1} /mnt/disk1 has only 10 GB left; if the disk fills, jobs and backups fail",
        f"site:{PH}:fail:{MEN0}": f"{_f} failed on {_l1} (CUDA out of memory) after 3 automatic retries; fix the cause, then retry or move it",
        f"site:{PH}:drained": f"{_l1} was drained automatically after several different tasks failed there; check it, then taskq drain {PH} --clear",
        f"site:{PH}:fail:{_ki}": f"No training started for {PL.key_name(_ki)} on {_l1}",
        f"site:{PH}:orphan:zz": f"There is an unrecognized task in the {_l1} queue",
        f"site:{PH}:stagelock": f"One transfer to {_l1} has held its staging lock for 2.5 h. Other input transfers wait. See Transfers for channel activity.",
        f"site:{PH}:jobs": f"Worker jobs on {_l1} keep being cancelled before they start (the last one was cancelled by user 1234 before it started)",
        f"site:{PH}:cut:{MEN0}": f"{_f} was stopped after its runs on {_l1} were cut 3 times by their worker job ending; find out why, then taskq resume {MEN0}",
        f"site:{PH}:cut:{_ki}": (f"{PL.key_name(_ki)} was stopped: its run on {_l1} cannot finish within the job time limit and has no checkpoint, "
                                 f"so it would restart from zero; make it fit, then taskq resume {_ki}"),
        f"site:{PH}:orphan:{MEN0}": f"{_l1} is running {_f}, but the hub queue has not assigned it there; it may be training twice"}
got_ = {k: PL.problem(k, P[k]) for k in want if k in P}
ok("plain: each problem kind is worded from data", got_ == want and all("data" in P[k] for k in want))
if got_ != want:
    print("\n".join(f"  {k}\n    want {want[k]}\n    got {got_.get(k)}" for k in want if got_.get(k) != want[k]))
ok("plain: without data it falls back to the message",
   PL.problem("unread:hub", dict(msg="original message")) == "original message" and PL.problem(f"site:{PH}:fail:{MEN0}", dict(msg="m")) == "m")
ok("a stuck report from an executor may be a message or dict(msg, data)", H.from_step("m") == dict(msg="m", level="normal", kind="state", after=0)
   and H.from_step(dict(msg="m", data=dict(n=1)))["data"] == dict(n=1))
ok("an executor report that is only waiting (level=info) is recorded, not pushed; posted problems are not pushed",
   H.from_step(dict(msg="m", data=dict(n=1), level="info"))["level"] == "info" and not H.proto.alert_push("posted:x"))
ok("plain: transfer labels", PL.step_name("relay_fetch") == "fetch results")
ok("plain: analysis titles come from plugin PLAN_TITLES: <id> or <id>_... only",
   PL.label("sens:X1") == ("Analysis", f"X1 {PL.plan_items()['X1']}", None) and PL.label("sens:X12_b") == ("Analysis", f"X12 {PL.plan_items()['X12']}", None)
   and PL.label("sens:X1b") == ("Other", "sens:X1b", None) and PL.label("sens:X3_a") == ("Other", "sens:X3_a", None))
_ke = "eval/" + _k
ok("plain: all possible executors skipped (tqblocked) is worded by key; without data the key comes from the id",
   PL.problem(f"tqblocked:{_ke}", dict(msg="m", data=dict(key=_ke))) == f"{PL.key_name(_ke)}: every eligible executor skipped it"
   and PL.problem(f"tqblocked:{_k}", dict(msg="m")).startswith(f"{PL.key_name(_k)}: every eligible executor"))
ok("plain: report disk availability without predicting future dispatch",
   PL.problem(f"tqroom:{_ke}", dict(msg="m")) == f"{PL.key_name(_ke)}: no eligible executor has enough disk space")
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
_rc3b, p3 = _health(_bad, 12)
ok("plugins fixed: imports again, the load error mark is cleared (the same error is pushed again)", rc3 == 0 and len(p3) == 2, _health.err[-600:])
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
_fport = fixture.free_port(11000, 12000)
with patch.object(_TU, "LOCK", os.path.join(fixture.tmpdir(), "lock")), patch.dict(os.environ, TUNNEL_BIND=f"127.0.0.1:{_fport}"):
    _dir = os.path.join(os.path.dirname(_TU.LOCK), "tunnel_srv")
    with patch.dict(os.environ, TASKQ_DRY="1"):
        ok("plan probe leaves an uninitialized server alone", "not initialized" in H.server_down() and not os.path.lexists(_dir))
        os.mkdir(_dir, 0o700)
        ok("plan probe never creates a service key", "not initialized" in H.server_down() and not os.listdir(_dir))
        os.chmod(_dir, 0o750)
        ok("plan probe does not adjust directory permissions", "private dir" in H.server_down() and os.stat(_dir).st_mode & 0o777 == 0o750)
    _TU.server_key(_TU.srv_dir())
    _why = H.server_down()
    ok("file server not running: reported, nothing started", _why == f"nothing answers on 127.0.0.1:{_fport}"
       and not os.path.exists(os.path.join(_TU.srv_dir(), "serve.pid")))
    _fp = H.check(snap(agents_err=_why)).get("agent:hub") or {}
    ok("file server not answering: the problem names taskq hub run and waits a few minutes", "taskq hub run starts it again" in _fp.get("msg", "")
       and _fp.get("after") == 5)
    _tp = H.check(snap(agent_turns={PH: "gpu1 pid 11, gpu2 pid 12"})).get(f"agent:{PH}") or {}
    ok("two agents of one machine taking turns (the file server's info.json): the agent problem names both", "Two agents" in _tp.get("msg", "")
       and "gpu1 pid 11, gpu2 pid 12" in _tp["msg"])

# revive_agents: an agent that stopped calling is started again over the real ssh, only when that is safe
import agent_box as _ab  # noqa: E402
_fake_ssh = os.path.join(fixture.tmpdir(), "ssh")
with open(_fake_ssh, "w") as f:
    f.write('#!/bin/bash\n[[ $1 == -O && -f "$0.up" ]]\n')
os.chmod(_fake_ssh, 0o755)
with (patch.dict(os.environ, TASKQ_SSH=_fake_ssh), patch.object(_ab, "start", return_value=0) as start,
      patch.object(_ab, "observations", return_value={PH: dict(seen=3600.0), "site-slurm": dict(seen=3600.0)}) as ages, patch("events.add") as logged):
    agents = dict(agents={PH: 3600.0, "site-slurm": 3600.0, "hub": 10.0, "site-slurm2": None})
    auto("revive", False)
    ok("revive_agents: switch off does nothing", H.revive_agents(agents) == ({}, {}) and not start.called)
    auto("revive", True)
    ev, still = H.revive_agents(agents, dry=True)
    ok("dry only announces the restart", not start.called and list(ev) == [PH] and "will be started again" in ev[PH])
    def refreshed(names):
        return {n: dict(seen=0.0 if n == PH and start.called else 3600.0) for n in names}
    ages.side_effect = refreshed
    ev, still = H.revive_agents(agents)
    ok("only the silent agent is restarted and logged; a down SSH master is left alone",
       start.call_count == 1 and start.call_args.args == (PH,) and list(ev) == [PH] and "started again automatically" in ev[PH]
       and logged.call_args.kwargs == dict(kind="revive", site=PH) and "persistent ssh connection" in still.get("site-slurm", ""))
    open(_fake_ssh + ".up", "w").close()
    start.return_value = 1
    ev, still = H.revive_agents(dict(agents={"site-slurm": 3600.0}))
    ok("a failed start through an active SSH master returns the reason",
       start.call_args.args == ("site-slurm",) and not ev and "failed (exit 1)" in still.get("site-slurm", ""))
    with patch.object(H.M, "paused", return_value="maintenance"):
        H.revive_agents(dict(agents={PH: 3600.0}))
    ok("paused machines are left alone", start.call_count == 2)

# Probe decisions are based on configuration, not on having a usable directory listing.
with (patch.dict(H.M.MACHINES[PH], agent=True), patch.dict(H.M.MACHINES[H.M.hub()], ui_proxy=None),
      patch.object(H.M, "probed", return_value=[]), patch.object(JB, "jobs", return_value=[]),
      patch.object(H, "runs_here", return_value=True), patch.object(H.taskq, "local_status", return_value=dict(tasks=[])),
      patch.object(_ab, "observations", return_value={}),
      patch.object(H.RM, "store_op", return_value={}), patch.object(H, "server_down", return_value="fixture service unavailable") as check_server,
      patch.object(_ab, "start") as never):
    s = _observe_health()
    ok("configured agents require service probes even when their observations disappear",
       check_server.called and s["agents_err"] == "fixture service unavailable" and ("agent", PH) in H.coverage(s)
       and H.unknown_source(f"agent:{PH}", {}, H.coverage(s)))
    ok("an explicit callback outage prevents automatic restarts before spending any budget",
       H.revive_agents(dict(agents={PH: 3600}, agents_err=s["agents_err"])) == ({}, {}) and not never.called)

names = [PH, "site-slurm", "site-slurm2"]
pretend = dict(agents=dict.fromkeys(names, 3600))
mono = [100.0]
outcomes = []
ready_names = set()


def attempted(name, *, timeout):
    outcomes.append((name, timeout))
    mono[0] += timeout
    if name == PH:
        raise subprocess.TimeoutExpired("fixture no network", timeout)
    ready_names.add(name)
    return 0


def live_ages(names):
    return {n: dict(seen=0 if n in ready_names else 3600) for n in names}


with (patch.object(H.time, "monotonic", side_effect=lambda: mono[0]),
      patch.object(_ab, "no_bootstrap", return_value=None), patch.object(_ab, "start", side_effect=attempted),
      patch.object(_ab, "observations", side_effect=live_ages), patch.object(H, "REVIVE_BUDGET", 11),
      patch.object(H.cfg, "state", return_value=os.path.join(fixture.tmpdir(), "revive.cursor")), patch("events.add")):
    ev, still = H.revive_agents(pretend)
    ok("a timed-out agent cannot block the second; total bootstrap stays under the shared deadline",
       list(ev) == ["site-slurm"] and "timed out" in still.get(PH, "") and mono[0] == 111
       and [n for n, _ in outcomes] == [PH, "site-slurm"], (ev, still, outcomes))
    ev, _ = H.revive_agents(pretend)
    ok("budget-deferred machines get the next first turn and already recovered agents are not restarted",
       outcomes[2][0] == "site-slurm2" and "site-slurm2" in ev
       and [n for n, _ in outcomes].count("site-slurm") == 1, outcomes)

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
       _err is None and _WEB.read_front_record(_TU.srv_dir())[0] == ["172.18.255.10", "fd00::1"] and os.stat(_front).st_mode & 0o077 == 0)
    _snap_db = H.PR.open_db()
    with patch.object(H.taskq, "facts", side_effect=AssertionError("repeated store scan")):
        H.record_view(snap(taskq={"hub": {"tasks": []}}), _snap_db)
    with open(os.path.join(_TU.srv_dir(), H.proto.UI_SNAPSHOT)) as f:
        _snapshot = json.load(f)
    ok("a pass publishes both documents together without another store scan",
       _snapshot["repo"] == os.path.realpath(fixture.FIX)
       and _snapshot["tasks"]["now"] == _snapshot["summary"]["now"]
       and len(_snapshot["tasks"]["tasks"]) == sum(x["total"] for x in _snapshot["summary"]["steps"]))
    _row = dict(key=MEN0, state="done", assigned=PH, since=10, claim_token="web-test")
    _fetch = dict(id=1, key=MEN0, step="relay_fetch", to=PH, started=11, ended=12, state="failed", claim_token="web-test")
    _queue = dict(tasks=[_row])
    with patch.object(JB, "jobs", side_effect=AssertionError("repeated Hub jobs scan")), \
            patch.object(H.taskq, "local_status", return_value=_queue):
        H.record_view(snap(taskq={"hub": _queue}, jobs={"hub": [_fetch]}), _snap_db)
    with open(os.path.join(_TU.srv_dir(), H.proto.UI_SNAPSHOT)) as f:
        _snapshot = json.load(f)
    ok("a pass reuses Hub jobs to keep an unconfirmed result out of both completion counts",
       [t["word"] for t in _snapshot["tasks"]["tasks"]] == ["unobserved"]
       and _snapshot["summary"]["steps"][0]["count"] == {"unobserved": 1})
    import hubapi
    import hubstate
    import overview
    import taskstate
    _active = dict(key=MET2, state="claimed", assigned=PH, claim_token="current", added=123)
    _sites = {PH: dict(time=NOW.timestamp(), tasks={MET2: dict(state="claimed", worker="w", claim_token="current")})}
    _view = snap(taskq={"hub": dict(tasks=[_active, dict(key="other", state="free")])})
    _view["site_views"] = (_sites, {})
    with patch.object(hubstate, "view_sites", side_effect=AssertionError("reloaded sites")), \
            patch.object(taskstate, "compute", wraps=taskstate.compute) as projections, \
            patch.object(hubapi, "task_titles", return_value={(MET2, 123): "Current run"}) as names, \
            patch.object(overview, "best_copy", side_effect=AssertionError("scanned historical copies")):
        fixture.submitted(_snap_db, (MET2, 123))
        H.record_view(_view, _snap_db, active_only=True)
    with open(os.path.join(_TU.srv_dir(), H.proto.UI_SNAPSHOT)) as f:
        _snapshot = json.load(f)
    _current, _other = _snapshot["tasks"]["tasks"]
    ok("merged executor observations serve history and both Web documents without another site scan",
       projections.call_count == names.call_count == 1
       and _snapshot["summary"]["running"] == [_current] and _current["stage_title"] == "Current run"
       and _current["word"] == "running" and _other["word"] == "pending"
       and _EVP.progress_rows(_snap_db, MET2)[-1]["data"]["word"] == _current["word"]
       and not _EVP.progress_rows(_snap_db, "other"))
    with patch.dict(_hubm, ui_proxy=()), patch.object(taskstate, "observe", wraps=taskstate.observe) as projection:
        H.record_view(_view, _snap_db, active_only=True)
    ok("without a console the progress pass projects only active assignments", projection.call_args.args[0] == [_active])
    _snap_db.close()
    _hubm["ui_proxy"] = "172.18.255.10"
    ok("web_front: one address given as a string is one address", H.web_front() is None and _WEB.read_front_record(_TU.srv_dir())[0] == ["172.18.255.10"])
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
    ok("web_front failed -> problem web:hub, saying unsynchronized policy is not served", "web:hub" in _pw and "unsynchronized" in _pw["web:hub"]["msg"])
    ok("web_front fine -> no web problem", not any(k.startswith("web:") for k in H.check(snap())))
finally:
    _hubm.pop("ui_proxy", None)

fixture.finish()

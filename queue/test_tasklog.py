#!/usr/bin/env python3
"""Test tasklog.py (taskq log): a few part logs, the event log (test database) and hub jobs in a fake data dir.

    python3 queue/test_tasklog.py
"""
import json
import os
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir()
os.environ.pop("TASKQ_DATA", None)
os.environ["TASKQ_STATE"] = os.path.join(T, "state")
sys.path.insert(0, HERE)
import proto  # noqa: E402
import taskq  # noqa: E402
import tasklog as L  # noqa: E402

ok = fixture.ok


KEY = "demo/a/0"
D = os.path.join(T, "data")
LD = os.path.join(D, proto.TASK_LOGS)
os.makedirs(LD)


def head(job, part, key=KEY, t="2026-11-01 10:00:00", env="base", code="abc1234"):
    return proto.LOG_HEAD_FMT % (f"{job}_{part}", "node1", key, part, env, code, t) + "\n"


def write(name, text, age=3600):
    p = os.path.join(LD, name)
    with open(p, "w") as f:
        f.write(text)
    t = time.time() - age
    os.utime(p, (t, t))
    return p


S = proto.safe(KEY)
write(f"{S}__1001_part1.log", head(1001, 1) + "2026-11-01 10:00:05 start\nEpoch 3\n"
      f"{proto.STALL_LINE} 2026-11-01 12:00:00: log and output dir unchanged for 30 minutes, job 1001 stopped it\n")
write(f"{S}__1002_part1.log", head(1002, 1, t="2026-11-02 08:00:00") + "2026-11-02 09:00:00 some output\n")
write(f"{S}__site-res-gpu1-202611030900_part2.log", head("site-res-gpu1-202611030900", 2, t="2026-11-03 09:00:00")
      + "2026-11-03 09:10:00 command ended (exit 1), not done (attempt 1)\n2026-11-03 09:15:00 command ended (exit 0), not done (attempt 2)\n")
write(f"{S}__1004_part1.log", head(1004, 1, t="2026-11-04 08:00:00", env="unknown") + "2026-11-04 08:00:00 not started: this machine has no env x\n")
write(f"{S}__1005_part1.log", head(1005, 1, t="2026-11-05 07:00:00") + f"{proto.DONE_LINE} 2026-11-05 09:30:00\n")
write(f"{S}__1006_part1.log", head(1006, 1, t="2026-11-05 10:00:00") + "2026-11-05 10:01:00 Epoch 0\n", age=10)
write(f"{S}__1007_part1.log", head(1007, 1, t="2026-11-05 11:00:00")
      + "2026-11-05 11:30:00 GPU 1 busy, waited 30 minutes, not running\n")
write(f"{S}__1008_part1.log", head(1008, 1, t="2026-11-05 12:00:00") + "2026-11-05 12:05:00 command ended (exit 1), disk unreadable, cannot tell whether training finished\n")
# not counted: another task with a longer key, a header for another key, another task
write(f"{S}__x__2001_part1.log", head(2001, 1, key=KEY + "/x"))
write(f"{S}__2002_part1.log", head(2002, 1, key="demo/zzz"))
write(f"{proto.safe('demo/b/0')}__2003_part1.log", head(2003, 1, key="demo/b/0"))

import db as DB  # noqa: E402
import events as EV  # noqa: E402
import cfg  # noqa: E402
import jobs  # noqa: E402
DB.connect(create=True).close()
_t = lambda *x: time.mktime(x + (0, 0, -1))  # noqa: E731
EV.add("relay", f"site-res claimed {KEY} for gpu1", t=_t(2026, 11, 1, 9, 0, 0))  # rows without a key match on text
EV.add("relay", f"site-res claimed {KEY}0 (not counted)", t=_t(2026, 11, 1, 9, 0, 1))
EV.add("relay", f"site-res claimed {KEY}/x (not counted)", t=_t(2026, 11, 1, 9, 0, 2))
EV.add("advance", f"queued fetch: {KEY}", key=KEY, t=_t(2026, 10, 31, 8, 0, 0))
EV.add("note", "looked at it", key=KEY, kind="fix", t=_t(2026, 11, 2, 9, 0, 0))
EV.add("note", "other task", key=KEY + "/x")
for q in ("more/" + KEY, "prefix" + KEY, KEY + "-extra", KEY + ".suffix", KEY + ",后缀"):
    EV.add("relay", f"fixture event for {q} (other task)")

JD = cfg.state(proto.JOBS)
private_fixture = "synthetic-internal-history-marker"
J1 = jobs.start(JD, f"relay_fetch:{KEY}", f"exit 3 # {private_fixture}", step="relay_fetch", key=KEY, to="site-res",
                label="fetch from site-res", claim_token=private_fixture)
jobs.start(JD, "relay_fetch:demo/b/0", "true", step="relay_fetch", key="demo/b/0", to="site-res", label="fetch from site-res")
JBackup = jobs.start(JD, "backup:fixture", "exit 1", step="backup", key=KEY)
JEnv = jobs.start(JD, "env_build:fixture", "exit 1", step="env_build", key=KEY)
JLegacy = jobs.start(JD, "key-only:fixture", "exit 1", key=KEY)
t0 = time.time()
while any(j["state"] == "running" for j in jobs.jobs(JD)) and time.time() - t0 < 10:
    time.sleep(0.05)

r = L.collect(KEY, D)
A = r["attempts"]
ok("only this task's parts (8, by start time)", [a["job"] for a in A] ==
   ["1001", "1002", "site-res-gpu1-202611030900", "1004", "1005", "1006", "1007", "1008"], [a["job"] for a in A])
st = {a["job"]: a["state"] for a in A}
ok("states", st == {"1001": "stalled", "1002": "ended", "site-res-gpu1-202611030900": "not_done", "1004": "not_started", "1005": "done",
                    "1006": "running", "1007": "ended", "1008": "unreadable"}, st)
ok("every state has a description", all(a["state"] in proto.TASKLOG_STATES for a in A))
ok("a GPU-busy line from an older run_task.sh is an ordinary line: its time is the last, no end", (A[6]["end"], A[6]["last"]) == (None, "2026-11-05 11:30:00"), A[6])
a = A[2]
ok("job name without part number, part, host, env, code, start", (a["job"], a["part"], a["host"], a["env"], a["code"], a["start"]) ==
   ("site-res-gpu1-202611030900", 2, "node1", "base", "abc1234", "2026-11-03 09:00:00"), a)
ok("several command ends: the last one wins", (a["exit"], a["end"]) == (0, "2026-11-03 09:15:00"), a)
ok("machine label from the job name (plain numbers are the shared prefix of Slurm labels, a resident worker id-time is its machine)", A[0]["machine"] == "Slurm" and a["machine"] == "res", (A[0]["machine"], a["machine"]))
ok("stalled: end time and reason", (A[0]["end"], A[0]["note"]) == ("2026-11-01 12:00:00", "log and output dir unchanged for 30 minutes, job 1001 stopped it"), A[0])
ok("no end: last is the last line with a time", (A[1]["end"], A[1]["last"]) == (None, "2026-11-02 09:00:00"), A[1])
ok("not started: reason", A[3]["note"] == "this machine has no env x" and A[3]["env"] == "unknown", A[3])
ok("done: end time", (A[4]["end"], A[4]["exit"]) == ("2026-11-05 09:30:00", 0), A[4])
ok("fields", all(tuple(x) == proto.TASKLOG_ATTEMPT for x in A), list(A[0]))
ok("path is the full path", os.path.isfile(A[0]["path"]) and A[0]["file"] == os.path.basename(A[0]["path"]))
ev = [(e["log"], e["time"]) for e in r["events"]]
ok("event log rows about it (by key when recorded, else by text; a key followed by more is another task; by time)",
   ev == [("advance", "2026-10-31 08:00:00"), ("relay", "2026-11-01 09:00:00"), ("note", "2026-11-02 09:00:00")], ev)
ok("event fields", all(tuple(e) == proto.TASKLOG_EVENT for e in r["events"]))
ok("event text as stored", r["events"][0]["text"] == f"queued fetch: {KEY}", r["events"][0])
ok("hub jobs only for this key, as jobs.py reads them", [(j["id"], j["state"], j["rc"], j["to"], j["label"]) for j in r["jobs"]]
   == [(J1, "failed", 3, "site-res", "fetch from site-res")], r["jobs"])
ok("top-level fields", tuple(r) == proto.TASKLOG_TOP, list(r))

# command line: taskq log --data (--json, text), taskq show --log
env = dict(os.environ)
tq = os.path.join(os.path.dirname(HERE), "bin", "taskq")
p = subprocess.run([sys.executable, tq, "log", KEY, "--data", D, "--json"], capture_output=True, text=True, env=env)
j = json.loads(p.stdout) if p.returncode == 0 else {}
ok("taskq log --json", p.returncode == 0 and len(j.get("attempts", [])) == 8 and j["data"] == D, p.stderr[-300:])
import hubstate  # noqa: E402
claim_token = "synthetic-current-log-fixture"
with taskq.Lock():
    taskq.ST().put_tasks([dict(key=KEY, order=1, nice=0, added=time.time(), recipe=proto.WS_RECIPE, params={})])
    taskq.ST().claim_new(KEY, dict(assigned="site-res", since=time.time(), token=claim_token))
captured = time.time()
part = os.path.basename(proto.task_log(KEY, "123"))
active = dict(time=captured, tasks={KEY: dict(state=proto.S_CLAIMED, claim_token=claim_token)},
              tails={KEY: {part: ["live step 9"], "gpu_pad_123.log": ["pad heartbeat"]}, "another": {"b": ["private"]}})
old = dict(time=captured, tasks={KEY: dict(state=proto.S_CLAIMED, claim_token="previous-fixture")},
           tails={KEY: {part: ["previous attempt only"]}})
hubstate.put_site("site-res", active)
hubstate.put_site("site-slurm", old)
env["TASKQ_DATA"] = D
env["TASKQ_MACHINE"] = "hub"
p = subprocess.run([sys.executable, tq, "log", KEY], capture_output=True, text=True, env=env)
ok("taskq log without --data: refused (taskq show --log is the everyday form)", p.returncode == 2 and "--data" in p.stderr, p.stderr)
p = subprocess.run([sys.executable, tq, "show", KEY, "--log"], capture_output=True, text=True, env=env)
ok("show --log includes only current task output from a mixed snapshot", "live step 9" in p.stdout and "pad heartbeat" not in p.stdout
   and "private" not in p.stdout and "previous attempt only" not in p.stdout and claim_token not in p.stdout, p.stdout)
stale = dict(active, time=captured - proto.SITE_FRESH - 2)
ok("a matching older snapshot is marked stale", list(L.active_tails(KEY, {"site-res": stale}))[0][-1] == "stale snapshot")
ok("the same executor's earlier token does not become the current tail", not list(L.active_tails(KEY, {"site-res": old})))
ok("an empty replacement snapshot clears previous tails", not list(L.active_tails(KEY, {"site-res": dict(active, tails={})})))
quota = dict(active, tails={}, tail_clipped=[KEY])
ok("verified live ownership distinguishes a trimmed snapshot from a task with no captured output",
   "snapshot budget" in repr(list(L.active_tails(KEY, {"site-res": quota}))))
ok("a tokenless site observation is not trusted for a modern claim", not list(L.active_tails(KEY, {"site-res":
   dict(active, tasks={KEY: dict(state=proto.S_CLAIMED)})})))
with patch.object(taskq, "claim_info", return_value={"assigned": "site-res", "since": captured}):
    ok("two missing tokens cannot establish log ownership", not bool(list(L.active_tails(KEY, {"site-res":
       dict(active, tasks={KEY: dict(state=proto.S_CLAIMED)})}))))
    ok("a modern site observation is not trusted for an old tokenless claim", not list(L.active_tails(KEY, {"site-res": active})))
with patch.object(taskq, "claim_info", return_value=None):
    ok("a released task no longer prints a prior executor tail", not list(L.active_tails(KEY, {"site-res": active})))

local = subprocess.run([sys.executable, tq, "show", KEY, "--log", "--data", D], capture_output=True, text=True, env=env)
ok("show --log --data is local only", local.returncode == 0 and "live step 9" not in local.stdout)
ok("taskq show --log text (data dir from TASKQ_DATA)", p.returncode == 0 and "8 parts" in p.stdout and "part 2  job site-res-gpu1-202611030900 (res)" in p.stdout
   and "stopped by the worker as stalled" in p.stdout and "3 event log rows about it" in p.stdout
   and "1 hub jobs (output: taskq jobs log <id>):" in p.stdout and f"job {J1}  failed 3  relay_fetch:{KEY}  (fetch from site-res)" in p.stdout,
   p.stdout + p.stderr)
p = subprocess.run([sys.executable, tq, "log", "demo/none", "--data", os.path.join(T, "nope")], capture_output=True, text=True, env=env)
ok("--data missing -> exit 2", p.returncode == 2, p.returncode)

running = jobs.start(JD, f"relay_stage:{KEY}", f"sleep 15 # {private_fixture}", step="relay_stage", key=KEY,
                     to="site-res", label="stage to site-res", claim_token=private_fixture)
try:
    for cmd in (["log", KEY, "--data", D, "--json"], ["show", KEY, "--log", "--json"]):
        reply = subprocess.run([sys.executable, tq, *cmd], capture_output=True, text=True, env=env)
        exported = json.loads(reply.stdout)["jobs"] if reply.returncode == 0 else []
        ok("history CLI shows finished and running jobs without raw command or internal claim metadata",
           private_fixture not in reply.stdout + reply.stderr and [j["id"] for j in exported] == [J1, running]
           and [j["state"] for j in exported] == ["failed", "running"] and all(tuple(j) == proto.TASKLOG_JOB for j in exported),
           [(j["id"], j["state"]) for j in exported])
    rc, text, _ = fixture.capture(L.run, KEY, D)
    ok("text log shows the public timeline only while the underlying job metadata stays unchanged",
       rc == 0 and private_fixture not in text and all(jobs.get(JD, jid)["claim_token"] == private_fixture for jid in (J1, running))
       and all(private_fixture in jobs.get(JD, jid)["cmd"] for jid in (J1, running)))
finally:
    jobs.stop(JD, running)

EV.lines("relay", [EV.KeyedLine("fixture event whose text has no duplicate task key", KEY)])
EV.add("relay", f"legacy event for {KEY}, see the original fixture")
EV.add("relay", f"legacy group: ({KEY}) and (other/task/0)")
with DB.connect(ro=True) as c:
    observed = EV.query(c, key=KEY)
    ok("historical events use explicit key or complete legacy tokens without confusing longer keys",
       not any("other task" in x["msg"] for x in observed)
       and any(x["key"] == KEY and "fixture event whose text" in x["msg"] for x in observed)
       and any("legacy event" in x["msg"] for x in observed) and any("legacy group" in x["msg"] for x in observed))


taskq.ST().claim_drop(KEY)
legacy = "node__old_job"
comma = "demo/有,逗号/0"
write(f"{S}__{legacy}_part7.log", head(legacy, 7))
write(f"{S}__child__{legacy}_part7.log", head(legacy, 7, key=KEY + "/child"))
write(f"{proto.safe(comma)}__{legacy}_part9.log", head(legacy, 9, key=comma))
ok("read-only history distinguishes a legacy job tag from a longer task's filename",
   [(a["job"], a["part"]) for a in L.attempts(KEY, D) if a["job"] == legacy] == [(legacy, 7)])
ok("part headers accept a legal comma-bearing task key",
   [(a["job"], a["part"]) for a in L.attempts(comma, D)] == [(legacy, 9)])
p = subprocess.run([sys.executable, tq, "retry", KEY], capture_output=True, text=True, env=dict(env, TASKQ_MACHINE="hub"))
remaining = {j["id"] for j in jobs.jobs(JD)}
ok("retry removes only the named task's transfer failure, not backup, build, or untyped records sharing the key",
   p.returncode == 0 and J1 not in remaining and {JBackup, JEnv, JLegacy} <= remaining, (p.stdout, p.stderr, remaining))

fixture.finish()

#!/usr/bin/env python3
"""Test the worker's OOM evidence (consume.py): the OOM kill count of its cgroup, read when a run starts and when it stalls or
fails, turns the failure reason into one the hub classes as out of memory (automatic retry).

    python3 queue/test_consume_oom.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir()
sys.path.insert(0, HERE)
import consume as C  # noqa: E402
import proto  # noqa: E402

ok = fixture.ok


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


v2 = os.path.join(T, "v2")
write(os.path.join(v2, "proc"), "0::/slurm/job_1/step_batch/task_0\n")
write(os.path.join(v2, "root/slurm/job_1/step_batch/task_0/memory.events"), "low 0\nhigh 0\nmax 9\noom 3\noom_kill 2\n")
ok("cgroup v2: oom_kill of this process's cgroup", C.oom_kills(os.path.join(v2, "proc"), os.path.join(v2, "root")) == 2)

v1 = os.path.join(T, "v1")
write(os.path.join(v1, "proc"), "12:cpu,cpuacct:/job_1\n4:memory:/job_1/step_batch\n0::/\n")
write(os.path.join(v1, "root/memory/job_1/step_batch/memory.oom_control"), "oom_kill_disable 0\nunder_oom 0\noom_kill 5\n")
ok("cgroup v1: oom_kill from the memory controller's oom_control", C.oom_kills(os.path.join(v1, "proc"), os.path.join(v1, "root")) == 5)

ok("unreadable cgroup: None", C.oom_kills(os.path.join(T, "none"), os.path.join(T, "none")) is None)
write(os.path.join(T, "bare", "proc"), "0::/x\n")
ok("cgroup without memory files: None", C.oom_kills(os.path.join(T, "bare", "proc"), os.path.join(T, "bare", "root")) is None)

count = [4]
C.oom_kills = lambda *a: count[0]
w = C.Worker.__new__(C.Worker)
w.pending_missing, w.missing_retry_at = {}, 0
r = C.Run(1, "a/b", sid=2)
ok("a run records the job's OOM kill count when it starts", r.ooms == 4)
ok("no OOM kill since the run started: no note", w.oom_note(r) == "")
stall = {"lines": ["Epoch 849", f"{proto.STALL_LINE} 2026-12-01 01:11:50: stalled: no output for 95 min (limit 30 min), job 7 stopped it",
                   "SIGTERM", "No such file or directory"], "why": "stalled: no output for 95 min (limit 30 min); stalled 2 times within 7 d"}
ok("a stall without OOM evidence is class stall (needs you, not retried by itself, not counted towards an automatic drain), whatever the log's last lines say",
   proto.fail_class(stall) == "stall" and "stall" not in proto.RETRY_CLASSES and "stall" in proto.DRAIN_SKIP)
ok("an older worker's stall reason stays an error", proto.fail_class(dict(stall, why="stalled (2 times within 7 d)", lines=["Epoch 849"])) == "error")
count[0] = 6
note = w.oom_note(r)
ok("two OOM kills since the run started: the note says so", "2 processes" in note and "OOM killer" in note, note)
ok("a stall with OOM evidence is out of memory (retried by itself)",
   proto.fail_class(dict(stall, why=stall["why"] + note)) == "oom" and "oom" in proto.RETRY_CLASSES)
ok("a signal death with OOM evidence is out of memory too",
   proto.fail_class({"lines": [], "why": "killed by SIGKILL (exit code 137), not stopped by the worker" + note}) == "oom")
ok("no run (cannot start run_task.sh): no note", w.oom_note(None) == "")

w.t0 = w.changed = 1
w.excl, w.later, w.fail_at, w.idle_since = [], {}, [], 0
w.runs = {1: r}
h = json.loads(json.dumps(w.handoff()))
ok("the handoff carries each run's OOM kill count", h["tasks"][0]["ooms"] == 4 and set(h["tasks"][0]) == set(proto.HANDOFF_TASK))
t = dict(h["tasks"][0])
del t["ooms"]
count[0] = 9
r2 = C.Run(int(t["pid"]), t["key"], ooms=t.get("ooms"))
ok("a run handed over by an older worker counts OOM kills from the handoff on", r2.ooms == 9 and w.oom_note(r2) == "")

count[0] = 4
w.STALL_MAX, w.STALL_FAILS, w.EARLY_FAIL, w.data, w.W = 1800, 2, 60, T, "7"
r.quiet = 7200
h = json.loads(json.dumps(w.handoff()))
ok("the handoff carries each run's own stall limit; without it the worker's limit applies",
   h["tasks"][0]["quiet"] == 7200 and w.limit(r) == 7200 and w.limit(C.Run(3, "a/c", ooms=0)) == 1800)
from unittest.mock import patch  # noqa: E402

# Renewal failures may recover. Re-exec must not grant a fresh lease window.
w.POLL, w.TERM_WAIT, w.slots = 1, 1, 3
w.plugins = []
w.bundle_cur = lambda: None
stopped = []
w.stop_tree = lambda rr: stopped.append(rr.key)
w.tq = lambda *_a, **_kw: proto.EXIT["refused"]
r.lease_seen = 100
with patch.dict(os.environ, {"TASKQ_STALE_BEAT": "60"}), patch.object(C.time, "monotonic", return_value=112):
    w.beat(112)
    ok("an unconfirmed lease temporarily prevents claiming new work", not w.can_add()[0] and not stopped)
    handoff = w.handoff()
    with patch.dict(os.environ, {"TASKQ_HANDOFF": json.dumps(handoff)}):
        w.adopt()
    r = w.runs[r.pid]
    with patch.dict(os.environ, {"TASKQ_HANDOFF":json.dumps(w.handoff())}):
        w.adopt()
    r = w.runs[r.pid]
    ok("two successive handoffs preserve an existing lease's original deadline and unknown state",
       r.lease_seen == 100 and r.lease_unknown and not w.can_add()[0])
    with patch.object(C.time, "monotonic", return_value=156):
        w.beat(156)
    ok("continued uncertainty stops the task before lease expiry, without releasing it",
       stopped == ["a/b"] and r.why == "lease-unconfirmed")
    r.why, r.stalled = "", None
    w.tq = lambda *_a, **_kw: 0
    w.beat(112)
    ok("a confirmed renewal restores admission and advances the lease observation", w.can_add()[0] and r.lease_seen == 112)

# The scheduler's fast polling does not imply a new process can load the queue that fast.
with patch.dict(os.environ, {"TASKQ_STALE_BEAT": "60"}), patch.object(C.time, "monotonic", return_value=115), \
        patch.object(w, "tq", return_value=0) as legacy_probe:
    r.lease_seen, w.POLL = None, .3
    w.beat(115)
    ok("a legacy lease gets a bounded real process startup budget independent of fast polling",
       .3 < legacy_probe.call_args.kwargs["timeout"] <= 5 and r.lease_seen == 115 and not r.lease_unknown)
    w.POLL = 1

from unittest.mock import Mock
from subprocess import TimeoutExpired
timing = 200
late_task = C.Run(4567, "next/fixture", token="known")
late_task.lease_seen = timing - 52
original = w.tq
prev_seen, prev_unknown = r.lease_seen, r.lease_unknown
w.runs[late_task.pid] = late_task
w.runs[r.pid].lease_seen = timing - 20
with patch.dict(os.environ, {"TASKQ_STALE_BEAT":"60"}), patch.object(C.time,"monotonic",return_value=timing), \
        patch.object(w,"tq",return_value=C.X["timeout"]) as probe:
    w.beat(timing)
    first = probe.call_args_list[0]
    ok("the oldest confirmed lease is checked first, with the short remaining safety margin",
       first.args[1] == late_task.key and 0 < first.kwargs["timeout"] <= 1
       and "known" == first.kwargs["token"] and not w.can_add()[0])
del w.runs[late_task.pid]
child = Mock()
child.wait.side_effect = TimeoutExpired("isolated fixture", .2)
child.poll.side_effect = [None,None,None,73]
expected = C.X["timeout"]
with patch.object(C.subprocess,"Popen",return_value=child) as start:
    rc = C.Worker.tq(w,"beat","a/b",quiet=True,token="exact",timeout=.2)
    again = C.Worker.tq(w,"beat","a/b",quiet=True,token="exact",timeout=.2)
    blocked = not C.Worker.switch(w,"fixture-next-code")
ok("a timed probe is killed once without waiting behind it or starting another while it cannot be reaped",
   rc == again == expected and child.kill.call_count == 1 and child.wait.call_count == 1 and start.call_count == 1
   and child.wait.call_args.kwargs["timeout"] == .2 and blocked)
w._queue_children = []
w.tq = original
r.lease_seen, r.lease_unknown = prev_seen, prev_unknown

w.device = "gpu"
r.pid = 123
r.quiet = 2
with patch.object(C, "procs", return_value=[(123, ("S", 0, 2, 2))]), patch.object(C.C, "proc_stat", return_value=["0"] * 20), patch.object(C, "out_of") as gpu:
    gpu.return_value = "0 999 C 100"
    w.check_activity(r, 10)
    w.check_activity(r, 13)
    ok("unrelated GPU work does not suppress a warning", r.idle_since == 10)
    gpu.return_value = "0 123 C 25"
    w.check_activity(r, 16)
    ok("a GPU active on this task clears the warning", r.idle_since is None)
    gpu.return_value = None
    w.check_activity(r, 20)
    ok("unreadable GPU stats cannot stop a task", r.idle_since == 16 and r.stalled is None)
    write(w.task_log(r), "progress")
    w.check_activity(r, 24)
    ok("progress also clears an inactivity warning", r.idle_since is None)

r.quiet = 120
r.activity = None
r.sampled = 0
with patch.object(C, "procs") as ps, patch.object(C.C, "proc_stat", return_value=["0"] * 20), patch.object(C, "out_of", return_value=""):
    for n in (100, 160, 220):
        ps.return_value = [(123, ("S", 0, 2, 2)), (1000 + n, ("S", r.pid, 99, 99))]
        w.check_activity(r, n)
    ok("changing watchdog children are not activity in the training session", r.idle_since == 100)

# The actual command may have started before the worker sees the wrapper once.
rd, wr = os.pipe()
os.set_blocking(rd, False)
orphan = C.Run(123, "late")
orphan.ended, orphan.sid_fd = True, rd
ok("pending handshake keeps the slot after wrapper exit", w.alive(orphan))
os.write(wr, b"12345\n")
os.close(wr)
with patch.object(C, "session_alive", return_value=True):
    ok("a late training session is still tracked", w.alive(orphan) and orphan.sid == 12345)
orphan.detached = True
w.slots, w.runs = 1, {123: orphan}
ok("a lingering training cannot free its worker slot", not w.can_add()[0])

# A detached process can outlive the lease it once held. Its heartbeat must
# not borrow a newer process's token, including after the worker updates.
fresh = C.Run(456, orphan.key, sid=456, token="candidate")
orphan.token, w.runs[456] = "prior", fresh
orphan.lease_seen = fresh.lease_seen = C.time.monotonic()
with (patch.object(w, "tq", side_effect=[0, C.X["lost"]]) as call, patch.object(w, "exclude") as exclude,
      patch.object(w, "bundle_cur", return_value=None)):
    w.beat(1000)
    ok("the old process loses only its original lease; the current process keeps its own token",
       [c.kwargs["token"] for c in call.call_args_list] == ["candidate", "prior"]
       and orphan.why == "lost" and fresh.why != "lost" and exclude.called)
ok("handoff keeps separate generations while retaining the old detached flag",
   [(r["token"], r["zomb"]) for r in w.handoff()["tasks"]] == [("candidate", False), ("prior", True)])

w.later, w.POLL = {}, 10
with patch.object(w, "hooks", return_value=[("gpu_pad", lambda _: False)]), \
        patch.object(w, "guard", return_value=(True, False)), patch.object(w, "tq") as release, \
        patch.object(C.subprocess, "Popen") as launch:
    w.start("defer\n[]\nworker-token", "one")
    ok("a pad veto returns the claim and delays the next attempt without launching",
       not launch.called and release.call_args.args == ("release", "defer") and release.call_args.kwargs["token"] == "worker-token" and "defer" in w.later)

with patch.object(w, "tq", side_effect=[1, 0, 0]) as calls:
    ok("missing-input settlement retries the same record after confirmed renewal",
       w.record_exit("missing", "fixture/key", "--why", "input needed", token="fixture")
       and [c.args[0] for c in calls.call_args_list] == ["missing", "beat", "missing"])
with patch.object(w, "tq", side_effect=[1, 1, 0, 0]) as calls, patch.object(w, "exclude") as excl:
    w.record_missing("fixture/temporarily-unavailable", "original")
    ok("uncertain missing-input settlement keeps its original token without permanently excluding the key",
       w.pending_missing == {"fixture/temporarily-unavailable": "original"} and not excl.called)
    w.retry_missing()
    ok("deferred missing-input settlement checks the lease and records the mark once restored",
       not w.pending_missing and [c.args[0] for c in calls.call_args_list] == ["missing", "beat", "beat", "missing"]
       and all(c.kwargs["token"] == "original" for c in calls.call_args_list))
w.pending_missing, w.missing_retry_at = {"fixture/replaced-lease": "old"}, 0
with patch.object(w, "tq", return_value=C.X["lost"]) as calls:
    w.retry_missing()
    ok("a deferred mark from a lost lease is discarded without touching its replacement",
       not w.pending_missing and [c.args[0] for c in calls.call_args_list] == ["beat"])
with patch.object(w, "tq", side_effect=[1, C.X["lost"]]) as calls, patch.object(w, "exclude") as excl:
    ok("an unconfirmed failure never becomes an ordinary release",
       not w.record_exit("release", "fixture/key", "--failed", "fixture", token="fixture")
       and [c.args[0] for c in calls.call_args_list] == ["release", "beat"] and excl.called)

pending_session = C.Run(9913, "fixture/scan-unavailable", sid=9913, token="fixture")
w.runs = {pending_session.pid: pending_session}
with (patch.object(C.C, "proc_scan", side_effect=OSError("fixture proc unavailable")),
      patch.object(w, "ended", return_value=True), patch.object(w, "sid_of"),
      patch.object(w, "close_run") as close, patch.object(w, "detach") as detach):
    w.reap(1000)
    ok("unavailable process observation is not proof of exit; keep the slot and lease",
       C.session_state(9913) is None and w.alive(pending_session) and not close.called and not detach.called)
    with patch.object(C.C, "proc_scan", return_value=iter([])):
        w.reap(1000)
        ok("a readable empty process result can settle the exiting wrapper", close.called)

from types import SimpleNamespace  # noqa: E402
del w.tq  # restore the normal subprocess command path
w.FAIL_WINDOW = 3600
w.runs, w.fail_at, w.task_cpus, w.MAX_OWN_FAIL = {}, [], 1, float("inf")
with (patch.object(w, "hooks", return_value=[]), patch.object(C, "out_of", return_value=""),
      patch.object(C.subprocess, "Popen", return_value=SimpleNamespace(pid=42423)),
      patch.object(C.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as issued):
    w.start("fixture/started\n[]\nstarted-token", "fixture")
    live = w.runs[42423]
    os.close(live.sid_fd)
    live.sid_fd = None
    for rc, command, failed in ((C.X["run_done"], "release", False),
                                (C.X["run_not_done"], "release", True),
                                (C.X["run_missing"], "missing", False)):
        issued.reset_mock()
        live.rc = rc
        w.settle(live, live.started + w.EARLY_FAIL + 1)
        argv = issued.call_args.args[0]
        ok(f"actual settlement {command} (failed={failed}) keeps the token parsed at launch",
           issued.call_count == 1 and argv[2] == command and argv[-1] == live.key
           and argv.count("--token") == 1 and argv[argv.index("--token")+1] == "started-token"
           and ("--failed" in argv) == failed)
    live.why = "lost"
    issued.reset_mock()
    w.settle(live, live.started + 1)
    ok("a superseded launch cannot issue any settlement", not issued.called)
with (patch.object(w, "hooks", return_value=[]),
      patch.object(C.subprocess, "Popen", side_effect=OSError("fixture launch failed")),
      patch.object(C.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as issued):
    prior = set(w.runs)
    w.start("fixture/not-started\n[]\nfailed-launch-token", "fixture")
    argv = issued.call_args.args[0]
    ok("failed launch settles only its original token and does not register an execution",
       set(w.runs) == prior and issued.call_count == 1 and argv[2] == "release" and argv[-1] == "fixture/not-started"
       and argv.count("--token") == 1 and argv[argv.index("--token")+1] == "failed-launch-token"
       and "--failed" in argv)

exited = C.Run(421, "fixture/already-failed", token="failed")
active = C.Run(422, "fixture/stop-in-shutdown", token="stop")
old_lease = C.Run(423, "fixture/superseded", token="old")
exited.rc, old_lease.rc, old_lease.why = C.X["run_not_done"], C.X["run_not_done"], "lost"
w.runs = {r.pid: r for r in (exited, active, old_lease)}
with patch.object(w, "alive", side_effect=lambda r: r is active), patch.object(w, "tq", return_value=0) as calls:
    w.settle_finished_before_shutdown()
    ok("shutdown first records a genuine preexisting failure once, does not touch an old lease and leaves live work to stop",
       list(w.runs) == [active.pid] and calls.call_count == 1 and calls.call_args.args[:3] == ("release", exited.key, "--failed")
       and calls.call_args.kwargs.get("token") == "failed")
with patch.object(w, "alive", return_value=False), patch.object(w, "tq", return_value=0) as calls:
    w.let_go()
    ok("an execution stopped by shutdown releases normally after it is confirmed gone",
       calls.call_count == 1 and calls.call_args.args[:3] == ("release", active.key, "--lock-wait")
       and calls.call_args.kwargs.get("token") == "stop")

from types import SimpleNamespace  # noqa: E402
older = SimpleNamespace(key="fake/one", token="stopped-lease", stalled=False, detached=False)
neighbor = SimpleNamespace(key="fake/two", token="live-lease", stalled=False, detached=False)
w.qdir = os.path.join(T, "stopped-fixture")
w.runs = {321: older, 654: neighbor}
w.pending_stopped, w.stopped_retry_at, w.STOP_POLL, w.STOP_WAIT = {}, 0, 1, 1
write(os.path.join(w.qdir, proto.QUEUE["stopped"], proto.safe(older.key)), "operator stopped this run")
with patch.object(w, "terminate", return_value=[]), patch.object(w, "tq", side_effect=[1, 1, 0]) as calls, \
        patch.object(C.time, "monotonic") as clock:
    clock.return_value = 100
    ok("stopped work leaves active tracking without waiting on the queue lock", w.check_stops() and list(w.runs) == [654]
       and calls.call_args.args == ("release", older.key, "--lock-wait", "0"))
    clock.return_value = 101
    w.retry_stopped()
    ok("one delayed release does not renew the exited run's lease or disturb its live neighbor",
       older.key in w.pending_stopped and list(w.runs) == [654] and all(x.args[0] == "release" for x in calls.call_args_list))
    clock.return_value = 102
    w.retry_stopped()
    ok("a recovered scheduler releases only the original stopped lease", not w.pending_stopped
       and calls.call_args.kwargs["token"] == "stopped-lease" and calls.call_args.args[1] == older.key)
    w.pending_stopped[older.key] = (older.token, 103)
    clock.return_value = 104
    w.retry_stopped()
    ok("retry remains bounded after the original stopped lease times out", not w.pending_stopped and calls.call_count == 3)

huge = os.path.join(T, "long.log")
with open(huge, "wb") as f:
    f.seek(1 << 28)
    f.write(b"\nlast line\n")
ok("a sparse quarter-gigabyte log needs only a bounded tail", C.C.tail_lines(huge) == ["last line", ""])
fixture.finish()

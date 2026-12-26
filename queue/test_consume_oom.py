#!/usr/bin/env python3
"""Test the worker's OOM evidence (consume.py): the OOM kill count of its cgroup, read when a run starts and when it stalls or
fails, turns the failure reason into one the hub classes as out of memory (automatic retry).

    python3 queue/test_consume_oom.py
"""
import json
import os
import sys
from subprocess import TimeoutExpired
from unittest.mock import Mock, patch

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
w.pending_exits, w.exit_retry_at, w.STOP_POLL = {}, 0, 1
r = C.Run(23, "a/b", sid=2, token="first")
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
w.runs = {r.pid: r}
h = json.loads(json.dumps(w.handoff()))
ok("the handoff carries each run's OOM kill count", h["tasks"][0]["ooms"] == 4 and set(h["tasks"][0]) == set(proto.HANDOFF_TASK))
t = dict(h["tasks"][0])
del t["ooms"]
count[0] = 9
r2 = C.Run(int(t["pid"]), t["key"], ooms=t.get("ooms"))
ok("a run handed over by an older worker counts OOM kills from the handoff on", r2.ooms == 9 and w.oom_note(r2) == "")

count[0] = 4
w.STALL_MAX, w.EARLY_FAIL, w.data, w.W = 1800, 60, T, "7"
r.quiet = 7200
h = json.loads(json.dumps(w.handoff()))
ok("the handoff carries each run's own stall limit; without it the worker's limit applies",
   h["tasks"][0]["quiet"] == 7200 and w.limit(r) == 7200 and w.limit(C.Run(3, "a/c", ooms=0)) == 1800)

# Renewal failures may recover. Re-exec must not grant a fresh lease window.
w.POLL, w.TERM_WAIT, w.slots, w.STOP_WAIT, w.GIVEUP, w.usage_due = 1, 1, 3, 1, 180, float("inf")
w.setup_error, w.device, w.qdir = None, "cpu", T
w.bundle_cur = lambda: None
stopped = []
w.stop_tree = lambda rr, sig=None: stopped.append(rr.key)
w.tq = lambda *_a, **_kw: proto.EXIT["refused"]
r.lease_seen, r.session_start = 100, "77"
with patch.dict(os.environ, {"TASKQ_STALE_BEAT": "60"}), patch.object(C.time, "monotonic", return_value=112):
    w.beat(112)
    ok("an unconfirmed lease temporarily prevents claiming new work", not w.can_add()[0] and not stopped)
    handoff = w.handoff()
    with patch.dict(os.environ, {"TASKQ_HANDOFF": json.dumps(handoff)}), patch.object(C, "check_identity"):
        w.adopt()
    r = w.runs[r.pid]
    with patch.dict(os.environ, {"TASKQ_HANDOFF":json.dumps(w.handoff())}), patch.object(C, "check_identity"):
        w.adopt()
    adopted = w.runs[r.pid] is not r and w.handoff_error is None
    r = w.runs[r.pid]
    ok("two successive handoffs preserve an existing lease's original deadline and unknown state",
       adopted and r.lease_seen == 100 and r.lease_unknown and not w.can_add()[0])
    with patch.object(C.time, "monotonic", return_value=156):
        w.beat(156)
    ok("continued uncertainty stops the task before lease expiry, without releasing it",
       stopped == ["a/b"] and r.lost == "lease-unconfirmed" and r.stop_mono == 156)
    r.lost, r.why, r.stop_requested_at, r.stop_mono, r.kill_at, r.signalled, r.ended = "", "", None, None, None, None, False
    w.tq = lambda *_a, **_kw: 0
    w.beat(112)
    ok("a confirmed renewal restores admission and advances the lease observation", w.can_add()[0] and r.lease_seen == 112)

# The scheduler's fast polling does not imply a new process can load the queue that fast.
with patch.dict(os.environ, {"TASKQ_STALE_BEAT": "60"}), patch.object(C.time, "monotonic", return_value=115), \
        patch.object(w, "tq", return_value=0) as probe:
    r.lease_seen, w.POLL = 110, .3
    w.beat(115)
    ok("a renewal gets a bounded real process startup budget independent of fast polling",
       .3 < probe.call_args.kwargs["timeout"] <= 5 and r.lease_seen == 115 and not r.lease_unknown)
    w.POLL = 1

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
    w.hold_until = {}
    blocked = not C.Worker.switch(w,"fixture-next-code")
ok("a timed probe is killed once without waiting behind it or starting another while it cannot be reaped",
   rc == again == expected and child.kill.call_count == 1 and child.wait.call_count == 1 and start.call_count == 1
   and child.wait.call_args.kwargs["timeout"] == .2 and blocked)
w._queue_children = {}
stuck, other = Mock(), Mock()
stuck.wait.side_effect = TimeoutExpired("isolated fixture", .2)
stuck.poll.return_value = None
other.wait.return_value = 0
with patch.object(C.subprocess, "Popen", side_effect=[stuck, other]) as start:
    rc_stuck = C.Worker.tq(w, "beat", "a/b", quiet=True, token="exact", timeout=.2)
    rc_other = C.Worker.tq(w, "beat", "a/c", quiet=True, token="other", timeout=.2)
    rc_again = C.Worker.tq(w, "beat", "a/b", quiet=True, token="exact", timeout=.2)
ok("one run's stuck heartbeat child does not stop another run's renewal; the stuck run is not started twice",
   rc_stuck == rc_again == C.X["timeout"] and rc_other == 0 and start.call_count == 2, (rc_stuck, rc_other, rc_again, start.call_count))
w._queue_children = {}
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
    ok("unreadable GPU stats cannot stop a task", r.idle_since == 16 and r.stop_requested_at is None)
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
ok("pending handshake keeps the slot after wrapper exit", w.state(orphan) is None)
os.write(wr, b"12345 2345\n")
os.close(wr)
with patch.object(C, "session_state", return_value=True), patch.object(C.C, "proc_stat", return_value=None):
    ok("a late training session is still tracked", w.state(orphan) is True and orphan.sid == 12345)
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
       and orphan.lost == "lost" and not fresh.lost and exclude.called)
ok("handoff keeps separate generations while retaining the old detached flag",
   [(r["token"], r["zomb"]) for r in w.handoff()["tasks"]] == [("candidate", False), ("prior", True)])


def claim(key, token, jt):
    spec = dict(key=key, cmd="true", out="out", done=["done"], res={}, inputs=[], vars={})
    w.claim_started = C.time.monotonic()
    return w.claimed(0, C.spec.claim_reply(key, spec, token), "", jt)[1]


w.later, w.POLL, w.termination_pending, w.get_end = {}, 10, False, None
with patch.object(w, "make_room", return_value=False), patch.object(w, "tq", return_value=0) as release, patch.object(C.subprocess, "Popen") as launch:
    w.start(claim("defer", "worker-token", "one"))
    ok("a pad veto returns the claim and delays the next attempt without launching",
       not launch.called and release.call_args.args[:2] == ("release", "defer")
       and release.call_args.kwargs["token"] == "worker-token" and "defer" in w.later)

with patch.object(w, "tq", side_effect=[C.X["refused"], 0]) as calls, patch.object(w, "exclude") as excl:
    w.record_exit("missing", "fixture/temporarily-unavailable", token="original")
    ok("uncertain missing-input settlement keeps the original claim without permanently excluding the key",
       w.pending_exits["fixture/temporarily-unavailable"][0] == "original" and not excl.called)
    w.retry_exits()
    ok("missing-input settlement never renews an ended run and retries only its original lease",
       not w.pending_exits and [c.args[0] for c in calls.call_args_list] == ["missing", "missing"]
       and all(c.kwargs["token"] == "original" for c in calls.call_args_list))
w.pending_exits["fixture/replaced-lease"] = ("old", C.time.monotonic() + 30, "missing", ())
with patch.object(w, "tq", return_value=1) as calls:
    w.retry_exits(final=True)
    ok("a deferred missing-input mark is discarded on lease loss",
       not w.pending_exits and calls.call_args.kwargs["token"] == "old" and calls.call_count == 1)
with patch.object(w, "tq", side_effect=[C.X["timeout"], 0]) as calls:
    w.record_exit("release", "fixture/key", "--failed", "fixture", token="old")
    w.retry_exits(final=True)
    ok("a timed out failure retries the same outcome with its token even during shutdown",
       not w.pending_exits and calls.call_count == 2 and all(c.args[:4] == ("release", "fixture/key", "--failed", "fixture")
       and c.kwargs["token"] == "old" for c in calls.call_args_list))

pending_session = C.Run(9913, "fixture/scan-unavailable", sid=9913, token="fixture")
w.runs = {pending_session.pid: pending_session}
with (patch.object(C.C, "proc_scan", side_effect=OSError("fixture proc unavailable")),
      patch.object(w, "ended", return_value=True), patch.object(w, "sid_of"),
      patch.object(w, "close_run") as close, patch.object(w, "detach") as detach):
    w.reap(1000)
    ok("unavailable process observation is not proof of exit; keep the slot and lease",
       C.session_state(9913) is None and w.state(pending_session) is None and not close.called and not detach.called)
    with patch.object(C.C, "proc_scan", return_value=iter([])):
        w.reap(1000)
        ok("a readable empty process result can settle the exiting wrapper", close.called)

del w.tq  # restore the normal subprocess command path
w.FAIL_WINDOW = 3600
w.runs, w.fail_at, w.task_cpus, w.MAX_OWN_FAIL = {}, [], 1, float("inf")
queue_child = Mock()
queue_child.wait.return_value = 0
with patch.object(w, "make_room", return_value=True), patch.object(C.subprocess, "Popen", return_value=Mock(pid=42423)) as issued:
    w.start(claim("fixture/started", "started-token", "fixture"))
    live = w.runs[42423]
    os.close(live.sid_fd)
    live.sid_fd = None
    issued.return_value = queue_child
    for rc, command, failed in ((C.X["run_done"], "release", False),
                                (C.X["run_not_done"], "release", True),
                                (C.X["run_missing"], "missing", False),
                                (C.X["run_bad"], "release", True)):
        issued.reset_mock()
        live.rc, live.settled = rc, False
        write(w.task_log(live), "not started: token=fixture-secret")
        w.settle(live, live.started + w.EARLY_FAIL + 1)
        argv = issued.call_args.args[0]
        ok(f"actual settlement {command} (failed={failed}) keeps the original token, sent on stdin, and no raw logs",
           issued.call_count == 1 and argv[2] == command and argv[-1] == live.key
           and argv.count("--token") == 1 and argv[argv.index("--token")+1] == "-" and "started-token" not in argv
           and issued.return_value.stdin.write.call_args.args[0] == b"started-token\n"
           and ("--failed" in argv) == failed and "fixture-secret" not in " ".join(argv))
    live.lost, live.settled = "lost", False
    issued.reset_mock()
    w.settle(live, live.started + 1)
    ok("a superseded launch cannot issue any settlement", not issued.called)
with patch.object(w, "make_room", return_value=True), patch.object(C.subprocess, "Popen", side_effect=[OSError("fixture launch failed"), queue_child]) as issued:
    prior = set(w.runs)
    w.start(claim("fixture/not-started", "failed-launch-token", "fixture"))
    argv = issued.call_args.args[0]
    ok("failed launch settles only its original token and does not register an execution",
       set(w.runs) == prior and issued.call_count == 2 and argv[2] == "release" and argv[-1] == "fixture/not-started"
       and argv.count("--token") == 1 and argv[argv.index("--token")+1] == "-" and "failed-launch-token" not in argv
       and queue_child.stdin.write.call_args.args[0] == b"failed-launch-token\n"
       and "--failed" in argv)

exited = C.Run(421, "fixture/already-failed", token="failed")
active = C.Run(422, "fixture/stop-in-shutdown", token="stop")
old_lease = C.Run(423, "fixture/superseded", token="old")
exited.rc, old_lease.rc, old_lease.lost = C.X["run_not_done"], C.X["run_not_done"], "lost"
exited.ended = old_lease.ended = True
active.proc = Mock(poll=Mock(return_value=None))
w.runs = {r.pid: r for r in (exited, active, old_lease)}
signalled = []
with (patch.object(w, "state", side_effect=lambda r: r is active and not signalled),
      patch.object(w, "stop_tree", side_effect=lambda r, sig=None: signalled.append(r.key)) as term,
      patch.object(w, "tq", return_value=0) as calls, patch.object(w, "beat")):
    order = Mock()
    order.attach_mock(term, "stop_tree")
    order.attach_mock(calls, "tq")
    w.stop_all()
    ok("shutdown signals live work before settlement and keeps the existing failure without touching the old lease",
       order.mock_calls[0][0] == "stop_tree" and calls.call_count == 2
       and {c.kwargs["token"]: "--failed" in c.args for c in calls.call_args_list} == {"failed": True, "stop": False})

older = C.Run(321, "fake/one", token="stopped-lease")
neighbor = C.Run(654, "fake/two", token="live-lease")
w.qdir = os.path.join(T, "stopped-fixture")
older.proc = neighbor.proc = Mock(poll=Mock(return_value=None))
w.runs = {321: older, 654: neighbor}
w.pending_exits, w.exit_retry_at, w.STOP_POLL, w.STOP_WAIT = {}, 0, 1, 1
write(os.path.join(w.qdir, proto.QUEUE["stopped"], proto.safe(older.key)), "operator stopped this run")
with patch.object(w, "stop_tree") as signal_run, patch.object(w, "state", side_effect=lambda r: r is neighbor), \
        patch.object(w, "tq", side_effect=[1, 1, 0]) as calls, patch.object(C.time, "monotonic") as clock:
    clock.return_value = 100
    requested = w.check_stops()
    ok("a stop only requests: the stopped run is signalled at once, nothing else waits or is written",
       requested and older.stop_mono == 100 and signal_run.call_args.args == (older,) and not calls.called and neighbor.stop_mono is None)
    w.reap(100)
    ok("stopped work leaves active tracking without waiting on the queue lock", list(w.runs) == [654]
       and calls.call_args.args == ("release", older.key, "--lock-wait", "0"))
    clock.return_value = 101
    w.retry_exits()
    ok("one delayed release does not renew the exited run's lease or disturb its live neighbor",
       older.key in w.pending_exits and list(w.runs) == [654] and all(x.args[0] == "release" for x in calls.call_args_list))
    clock.return_value = 102
    w.retry_exits()
    ok("a recovered scheduler releases only the original stopped lease", not w.pending_exits
       and calls.call_args.kwargs["token"] == "stopped-lease" and calls.call_args.args[1] == older.key)
    w.pending_exits[older.key] = (older.token, 103, "release", ())
    clock.return_value = 104
    w.retry_exits()
    ok("retry remains bounded after the original stopped lease times out", not w.pending_exits and calls.call_count == 3)

huge = os.path.join(T, "long.log")
with open(huge, "wb") as f:
    f.seek(1 << 28)
    f.write(b"\nlast line\n")
ok("a sparse quarter-gigabyte log needs only a bounded tail", C.C.tail_lines(huge) == ["last line", ""])

# Real queue edits: a transient claim read failure must preserve both the token and the original outcome.
import taskq  # noqa: E402
q = os.path.join(T, "settlement")
store = taskq.qstore.FileStore(q)
key = "fixture/settle"
lease = dict(worker="77", token="original", beat=50)
store.claim_new(key, lease)
with (patch.dict(os.environ, TASKQ_DIR=q, TASKQ_DATA=T), patch.object(taskq, "TQ", q), patch.object(taskq, "_DB", None)):
    worker = ["--worker", "77"]
    failure = ["release", *worker, "--failed", "exit code 2", key]
    for unreadable in (None, {}):
        with patch.object(taskq, "claim_info", return_value=unreadable):
            blocked = [fixture.lease(cmd, "original")[0] for cmd in (failure, ["missing", *worker, key])]
        ok(f"unreadable lease ({unreadable}) refuses both settlements without recording or renewing",
           blocked == [taskq.REFUSED] * 2 and store.claim(key) == lease
           and store.get("inputs", key) is None and taskq.fail_tail(key) is None)
    header = proto.LOG_HEAD_FMT % ("77_1", "site", key, "1", "base", "build", "2026-01-01 01:02:03")
    write(os.path.join(T, proto.task_log(key, "77")), f"{header}\nout of memory\n{header}\n2026-01-01 01:02:04 not started: token=fixture-secret\n")
    rc = fixture.lease(failure, "original")[0]
    tail = taskq.fail_tail(key)
    ok("recovered failure ignores the previous attempt's OOM and does not copy raw secrets to the reason or tail",
       rc == 0 and store.no_claim(key) and tail["why"] == "exit code 2" and tail["lines"] == [header, "[redacted]"]
       and proto.fail_class(tail) != "oom" and "fixture-secret" not in json.dumps(tail))
    fresh = dict(lease, token="replacement")
    store.claim_new(key, fresh)
    fixture.lease(failure, "original")
    lost = fixture.lease(["missing", *worker, key], "original")[0]
    ok("retrying with an old token never affects the replacement claim",
       lost == 1 and store.claim(key) == fresh and taskq.fail_tail(key) == tail and store.get("inputs", key) is None)
fixture.finish()

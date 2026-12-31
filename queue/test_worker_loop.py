#!/usr/bin/env python3
"""Lease and stop deadlines across slow claims, blocked queue edits and pad vetoes."""
import os
from subprocess import TimeoutExpired
from unittest.mock import Mock, patch

from testdata import fixture

fixture.use()
root = fixture.tmpdir()
os.environ.update(TASKQ_ROOT=root, TASKQ_DIR=root + "/queue", TASKQ_DATA=root + "/data",
                  TASKQ_MACHINE="site-res", WORKER_DEVICE="cpu", WORKER_ID="site-res-cpu",
                  SLURM_JOB_ID="", TASKQ_HANDOFF="")
import consume as C  # noqa: E402

w = C.Worker()
w.slots, w.POLL, w.STOP_POLL, w.BEAT = 3, 30, 4, 10
w.get_end = Mock(return_value=0)
r = C.Run(321, "job/live", proc=Mock(poll=Mock(return_value=None)), token="lease")
w.runs[r.pid] = r
w.bundle_cur = lambda: None
clock = 100
events = []


def elapse(seconds):
    global clock
    clock += seconds


def veto(*_):
    events.append("veto")
    elapse(30)
    return False


def reap(_):
    events.append("reap")
    if events.count("beat") == 2 and w.MAX_OWN_FAIL:
        w.runs.clear()
        w.MAX_OWN_FAIL = 0


def renew(*args, **kwargs):
    assert args[:2] == ("beat", r.key) and kwargs["token"] == r.token
    events.append("beat")
    return 0


with (patch.object(C.signal, "signal"), patch.object(C.time, "monotonic", lambda: clock),
      patch.object(C.time, "sleep", elapse), patch.object(w, "tq", renew),
      patch.object(w, "watch_runs"), patch.object(w, "reap", reap),
      patch.object(w, "check_stops", side_effect=lambda: events.append("stop-check")),
      patch.object(w, "end_of", side_effect=lambda: events.append("allocation") or 0),
      patch.object(w, "claim", return_value=(0, "candidate", "")) as claim,
      patch.object(w, "start", veto), patch.object(w, "idle_wait", return_value=None)):
    r.lease_seen = clock
    assert w.loop() == 0
    assert claim.call_count == 1 and events[:4] == ["beat", "reap", "stop-check", "allocation"], events
    assert events[4:8] == ["veto", "stop-check", "reap", "beat"] and clock == 130, events
    fixture.passed("a handoff renews before slow probes and a veto yields to stop checks and renewal before any new claim")
    w.runs[r.pid] = r
    w.nap()
    assert clock == 140, clock
    fixture.passed("a long poll wakes on the monotonic renewal deadline")

slow = Mock()
slow.wait.side_effect = TimeoutExpired("release", 3)
slow.poll.return_value = None
beat = Mock()
beat.wait.return_value = 0
with (patch.object(C.time, "monotonic", return_value=137),
      patch.object(C.subprocess, "Popen", side_effect=[slow, beat])):
    assert w.tq("release", "job/other", token="previous") == C.X["timeout"]
    slow.wait.assert_called_once_with(timeout=3)
    slow.kill.assert_called_once()
    assert w.tq("beat", r.key, token=r.token, timeout=2) == 0
    assert w.claim("job")[0] == C.X["paused"]
    fixture.passed("an uninterruptible release has a bounded wait and cannot block heartbeat")
slow.poll.return_value = 0
child = Mock()
child.communicate.side_effect = [TimeoutExpired("next", 3), (C.spec.claim_reply("job/new", {}, "new-lease"), "")]
with (patch.object(C.time, "monotonic", side_effect=[139.5, 139.5, 140, 140]), patch.object(w, "record_exit") as release,
      patch.object(C.subprocess, "Popen", return_value=child)):
    assert w.claim("job")[0] != 0
    assert child.communicate.call_args_list[0].kwargs == {"timeout": .5}
    child.terminate.assert_called_once()
    release.assert_called_once_with("release", "job/new", token="new-lease")
    fixture.passed("next gets TERM for cleanup and a simultaneous complete reply releases only the returned generation")
child = Mock()
child.communicate.return_value = ("", "")
child.returncode = C.X["nothing"]
w.control_worker_id = "site-gpu"
with (patch.object(C.time, "monotonic", return_value=150), patch.object(C.subprocess, "Popen", return_value=child) as spawn,
      patch.object(w, "runs", {}), patch.object(w, "termination_pending", False), patch.object(w, "_queue_children", {})):
    w.claim("job")
    assert spawn.call_args.kwargs["env"]["TASKQ_CONTROL_WORKER"] == "site-gpu", spawn.call_args
    fixture.passed("next is told the worker's template id for its drain check, its arguments unchanged")
del w.control_worker_id


def interrupt(timeout):
    if not w.termination_pending:
        assert timeout <= 1
        w.termination_pending = True
        raise TimeoutExpired("next", timeout)
    return C.spec.claim_reply("job/new", {}, "new-lease")[:-2], ""


child = Mock()
child.communicate.side_effect = interrupt
with (patch.object(C.time, "monotonic", return_value=131), patch.object(w, "record_exit") as release,
      patch.object(C.subprocess, "Popen", return_value=child)):
    assert w.claim("job")[0] != 0
    child.terminate.assert_called_once()
    release.assert_not_called()
    fixture.passed("a stop interrupts slow next without an unqualified release for a partial reply")

w.runs.clear()
w.termination_pending, w.MAX_OWN_FAIL, w.own, w.refused, w.scanned, w.gate = False, float("inf"), 0, None, None, None
passes = []


def idle(why, *_):
    passes.append((why, w.gate, w.refused, w.scanned, w.claim.call_count))
    return 0 if len(passes) < 3 else None


refusal = C.proto.NEXT_REFUSED + '{"env": 2}'
with (patch.object(C.signal, "signal"), patch.object(C.drain, "tick"), patch.object(w, "report_usage"),
      patch.object(C.drain, "admit", side_effect=[None, "drained (maintenance)", None]),
      patch.object(w, "claim", side_effect=[(C.X["nothing"], None, refusal), (9, None, "queue broke")]),
      patch.object(w, "idle_wait", side_effect=idle), patch.object(w, "nap"), patch.object(C, "say")):
    assert w.loop() == 0
(w1, g1, r1, s1, c1), (w2, g2, r2, s2, c2), (w3, g3, r3, s3, c3) = passes
assert (w1, g1, r1, c1) == ("nothing", None, dict(code="env", n=2), 1) and s1, passes
assert (w2, g2, r2, s2, c2) == ("admit", "drained (maintenance)", dict(code="env", n=2), s1, 1), passes
assert (w3, g3, r3, s3, c3) == ("error", "cannot read the task queue", None, s1, 2), passes
fixture.passed("each pass reports its own gate: a scan that found nothing shows its refusal and time, a drain on the next pass"
               " shows the drain (the earlier scan kept as a scan), and a queue error makes the scan unknown")


def first_gpu_claim(handoff="", used=734):
    def probe(*args, **kwargs):
        if "query-compute-apps" in args[2]:
            return []
        return [["1", "GPU-test", str(used), "32768"] + (["0"] if "utilization.gpu" in args[2] else [])]

    with (patch.dict(os.environ, WORKER_DEVICE="gpu", WORKER_ID="site-res-gpu1", CUDA_VISIBLE_DEVICES="1",
                     TASKQ_HANDOFF=handoff), patch.object(C.C, "gpu_query", probe),
          patch.object(C.signal, "signal"), patch.object(C.Worker, "report_usage"),
          patch.object(C.threading.Thread, "start"), patch.object(C.Worker, "idle_wait", return_value=None),
          patch.object(C.Worker, "claim", return_value=(C.X["nothing"], None, "")) as claim):
        gpu = C.Worker()
        assert gpu.loop() == 0
        return claim.called, gpu.gate


# The old loop reaped the last run and exec'd the new bundle before its first idle poll.
with patch.dict(os.environ, WORKER_DEVICE="gpu", WORKER_ID="site-res-gpu1", CUDA_VISIBLE_DEVICES="1"):
    previous = C.Worker()
previous.idle_since = 0
just_finished = C.json.dumps(previous.handoff())
assert first_gpu_claim(just_finished) == (True, None)
assert first_gpu_claim(just_finished, used=2048) == (False, "GPU busy")
previous.idle_since = previous.t0
for start in ("", C.json.dumps(previous.handoff())):
    claimed, gate = first_gpu_claim(start)
    assert not claimed and gate.startswith("GPU idle for"), gate
fixture.passed("a bundle switch right after training keeps immediate admission and checks others' memory,"
               " while cold and already idle workers still wait")

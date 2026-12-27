#!/usr/bin/env python3
"""One Run per claim, one stop path, one settlement: real child processes this test starts and a real file queue."""
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from unittest.mock import patch

from testdata import fixture

fixture.use()
root = fixture.tmpdir()
os.environ.update(TASKQ_ROOT=root, TASKQ_DIR=root + "/queue", TASKQ_DATA=root + "/data", TASKQ_MACHINE="site-res",
                  WORKER_DEVICE="cpu", WORKER_ID="site-res-cpu", SLURM_JOB_ID="", TASKQ_HANDOFF="")
import consume as C  # noqa: E402
import taskq  # noqa: E402
from testdata import sample  # noqa: E402

ok = fixture.ok
W = "site-res-cpu"
started = []
WRAPPER = fixture.write(Path(root, "wrapper.py"), r'''
import os, signal, sys, time
fd, mode, out = int(sys.argv[1]), sys.argv[2], sys.argv[3]
child = os.fork()
if child == 0:
    os.setsid()
    with open("/proc/self/stat") as f:
        birth = f.read().rsplit(")", 1)[1].split()[19]
    os.write(fd, f"{os.getpid()} {birth}\n".encode())
    os.close(fd)
    if "stubborn" in mode:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if "fail" in mode:
        os._exit(1)
    while True:
        with open(out, "a") as f:
            f.write("x\n")
        time.sleep(0.05)
os.close(fd)
if mode.startswith("leave"):
    os._exit(5 if "unconfirmed" in mode else 137)
def term(*_):
    try:
        os.killpg(child, signal.SIGTERM)
    except OSError:
        pass
signal.signal(signal.SIGTERM, term)
while True:
    try:
        _, st = os.waitpid(child, 0)
        break
    except InterruptedError:
        continue
code = os.waitstatus_to_exitcode(st)
os._exit(143 if code < 0 else code)
''')


def queue_task(key):
    sample.enqueue(key, device="cpu")


def lease(key, worker=W):
    queue_task(key)
    rc, out, err = taskq.run(["next", "--worker", worker, "--envs", "base", "--device", "cpu", "--free-slots", "1"])
    reply = json.loads(out) if rc == 0 else {}
    assert reply.get("key") == key, (rc, out, err)
    return reply["token"]


def claimed(key):
    return taskq.claim_info(key)


def failed(key):
    return Path(os.environ["TASKQ_DIR"], C.proto.QUEUE.get("failtail", "failtail"), C.proto.safe(key)).exists()


def launch(w, key, token, mode):
    out = Path(root, "out", C.proto.safe(key))
    out.parent.mkdir(exist_ok=True)
    rd, wr = os.pipe()
    os.set_blocking(rd, False)
    proc = subprocess.Popen([sys.executable, WRAPPER, str(wr), mode, str(out)], pass_fds=(wr,), start_new_session=False)
    os.close(wr)
    started.append(proc.pid)
    r = C.Run(proc.pid, key, proc=proc, token=token)
    r.sid_fd = rd
    w.runs[r.pid] = r
    deadline = time.monotonic() + 5
    while r.sid is None and time.monotonic() < deadline:
        w.sid_of(r)
        time.sleep(0.02)
    assert r.sid, "the fake training published no session"
    started.append(r.sid)
    return r, out


def worker():
    w = C.Worker()
    w.slots, w.POLL, w.STOP_POLL, w.STOP_WAIT, w.TERM_WAIT, w.GIVEUP = 4, 1, 0.2, 2, 1, 6
    w.bundle_cur = lambda: None
    w.next_beat = time.monotonic() + 3600
    return w


def drive(w, until, limit):
    end = time.monotonic() + limit
    while not until() and time.monotonic() < end:
        w.supervise()
        w.reap(time.time())
        w.retry_exits()
        time.sleep(0.1)
    return until()


def grows(path):
    a = path.stat().st_size if path.exists() else 0
    time.sleep(0.3)
    return (path.stat().st_size if path.exists() else 0) > a


def stop_file(key):
    d = Path(os.environ["TASKQ_DIR"], C.proto.QUEUE["stopped"])
    d.mkdir(parents=True, exist_ok=True)
    (d / C.proto.safe(key)).write_text("test\n")


said = []


def replace_training(w):
    old, new = "t/low", "t/high"
    token = lease(old)
    running, _ = launch(w, old, token, "run")
    sample.enqueue(new, nice=1, device="cpu")
    w.envs = "base"
    def identity(k):
        t = taskq.find_task(k)
        return {field: t[field] for field in ("key", "nice", "added")}
    plan = dict(old=identity(old), new=identity(new), run=C.proto.digest(token), worker=W)
    def issue(pair):
        return taskq.executor_edits("replace", {old: dict(added=plan["old"]["added"], plan=pair)})[old]["status"]
    assert issue(dict(plan, run="stale")) == "refused"
    assert issue(plan) == "ok"
    with taskq.Lock():
        taskq.write_stop(new, "user")
    w.replace()
    assert not w.successor and running.stop_mono is None
    with taskq.Lock():
        taskq.clear_mark("stopped", new)
    assert issue(plan) == "ok"
    assert taskq.ST().claim_new(new, dict(worker="other", token="other", beat=time.time()))
    w.replace()
    assert not w.successor and running.stop_mono is None
    taskq.ST().claim_drop(new)
    assert issue(plan) == "ok"
    w.replace()
    assert w.successor and claimed(new)["worker"] == W and running.stop_mono is not None, said[-5:]
    _, reserved = w.successor
    assert issue(plan) == "refused"
    w.beat(time.time())
    with patch.object(w, "start") as start:
        w.finish_replacement()
        start.assert_not_called()
        assert drive(w, lambda: not claimed(old), 10)
        w.finish_replacement()
        start.assert_called_once_with(reserved)
    assert claimed(new) and not failed(old) and not taskq.stopped_info(old)
    w.close_run(reserved, time.time())
    assert not claimed(new) and not claimed(old)
    ok("Hub replacement claims the exact successor before stopping and requeues without a failure or persistent stop", True)


def stop_is_a_request(w):
    a_tok, b_tok = lease("t/stubborn"), lease("t/neighbour")
    a, a_out = launch(w, "t/stubborn", a_tok, "stubborn")
    b, _ = launch(w, "t/neighbour", b_tok, "run")
    stop_file("t/stubborn")
    t0 = time.monotonic()
    w.check_stops()
    ok("a stop request returns at once instead of waiting out the stop deadline", time.monotonic() - t0 < 1, time.monotonic() - t0)
    before = b.lease_seen
    w.next_beat = time.monotonic()
    beats = 0
    end = time.monotonic() + 10
    # Release can defer to a neighbour's heartbeat. Drive the same retry path as Worker.loop.
    while ("t/stubborn" in {r.key for r in w.runs.values()} or "t/stubborn" in w.pending_exits) and time.monotonic() < end:
        if time.monotonic() >= w.next_beat:
            w.beat(time.time())
            w.next_beat = time.monotonic() + 0.5
            beats += 1
        w.supervise()
        w.reap(time.time())
        w.retry_exits()
        time.sleep(0.1)
    ok("while one run is being forced, the other's lease is renewed on time", beats >= 2 and b.lease_seen > before, (beats, b.lease_seen, before))
    ok("the stubborn run is forced after its own deadline, released once, no failure",
       not claimed("t/stubborn") and not failed("t/stubborn") and any("did not stop within 2 seconds; forcing" in m for m in said), said[-5:])
    ok("the neighbour keeps running and keeps its lease", C.session_state(b.sid) is True and claimed("t/neighbour"))


def failure_before_stop(w):
    f_tok = lease("t/fails")
    f, _ = launch(w, "t/fails", f_tok, "fail")
    f.proc.wait()
    stop_file("t/fails")
    w.check_stops()
    drive(w, lambda: f not in w.runs.values(), 5)
    ok("a real failure that came before a user stop is recorded as the failure", failed("t/fails") and not claimed("t/fails"))


def wrapper_left_writer(w):
    l_tok = lease("t/leave")
    lv, lv_out = launch(w, "t/leave", l_tok, "leave stubborn")
    lv.proc.wait()
    w.reap(time.time())
    held = claimed("t/leave") and grows(lv_out)
    rival = taskq.run(["next", "--worker", "other", "--envs", "base", "--device", "cpu", "--free-slots", "1"])[0]
    ok("wrapper gone, training still writing: the lease is held and nobody else can claim it", held and rival != 0 and lv.detached)
    drive(w, lambda: lv not in w.runs.values(), 10)
    ok("once the session is cleared it is settled once as a failure by the wrapper's signal",
       C.session_state(lv.sid) is False and failed("t/leave") and not claimed("t/leave")
       and sum("t/leave finally stopped" in m for m in said) == 1, said[-4:])


def wrapper_unconfirmed(w):
    tok = lease("t/unconfirmed")
    r, out = launch(w, "t/unconfirmed", tok, "leave unconfirmed stubborn")
    r.proc.wait()
    w.reap(time.time())
    ok("run_task.sh exits 5 (session not confirmed cleared) with training still writing: the lease is held, not called a signal kill",
       claimed("t/unconfirmed") and grows(out) and r.detached and r.why != "signal" and not any("t/unconfirmed's run_task.sh was killed" in m for m in said),
       said[-3:])
    drive(w, lambda: r not in w.runs.values(), 10)
    ok("once the session is cleared it is released as unreadable, not recorded as a failure",
       C.session_state(r.sid) is False and not failed("t/unconfirmed") and not claimed("t/unconfirmed")
       and "t/unconfirmed" in w.excl and any("t/unconfirmed" in m and "could not confirm" in m for m in said), said[-4:])


def pid_reuse(w):
    orphan = subprocess.run(["bash", "-c", "sleep 30 > /dev/null 2>&1 & echo $!"], capture_output=True, text=True).stdout.strip()
    orphan = int(orphan)
    started.append(orphan)
    lone = C.Run(orphan, "t/reused", token="x")
    w.runs[lone.pid] = lone
    stranger = subprocess.Popen(["setsid", "sleep", "30"])
    started.append(stranger.pid)
    time.sleep(0.2)
    lone.sid, lone.session_start = stranger.pid, "1"
    w.request_stop(lone, "stop", 0)
    with patch.object(w, "record_exit"):
        drive(w, lambda: lone not in w.runs.values(), 3)
    ok("a wrapper PID that is not this worker's child and a reused session are never signalled",
       os.path.exists(f"/proc/{orphan}") and stranger.poll() is None and lone not in w.runs.values())


def settle_once(w):
    s_tok = lease("t/settle")
    r = C.Run(None, "t/settle", token=s_tok)
    r.ended, r.rc = True, 0
    with patch.object(w, "record_exit") as rec:
        w.settle(r, time.time())
        w.settle(r, time.time())
    ok("a Run settles exactly once", rec.call_count == 1, rec.call_args_list)
    fixture.lease(["release", "--worker", W, "t/settle"], s_tok)


def replay_generation(w):
    g_tok = lease("t/generation")
    fixture.lease(["release", "--worker", W, "t/generation"], g_tok)
    rc, out, _ = taskq.run(["next", "--worker", "other", "--envs", "base", "--device", "cpu", "--free-slots", "1"])
    other = json.loads(out)["token"]
    w.pending_exits["t/generation"] = (g_tok, time.monotonic() + 30, "release", ("--failed", "exit code 1"))
    w.exit_retry_at = 0
    w.retry_exits()
    info = claimed("t/generation") or {}
    ok("a replay after the lease changed hands writes nothing and stops", not w.pending_exits and not failed("t/generation")
       and info.get("token") == other)


def lost_lease(w):
    o_tok = lease("t/lost")
    o, _ = launch(w, "t/lost", o_tok, "run")
    fixture.lease(["release", "--worker", W, "t/lost"], o_tok)
    other = json.loads(taskq.run(["next", "--worker", "other", "--envs", "base", "--device", "cpu", "--free-slots", "1"])[1])["token"]
    w.beat(time.time())
    drive(w, lambda: o not in w.runs.values(), 5)
    info = claimed("t/lost") or {}
    ok("a lost lease stops the training and writes nothing over the new owner's claim",
       o not in w.runs.values() and C.session_state(o.sid) is False and info.get("token") == other and not failed("t/lost"))


def error_before_launch(w):
    queue_task("t/early")
    with patch.object(C.tempfile, "TemporaryFile", side_effect=RuntimeError("fixture")):
        rc, run, err = w.claim(W)
        try:
            w.start(run)
        except RuntimeError:
            pass
    w.stop_all()
    ok("an unexpected error between the claim and the launch still releases the claim once, with its token",
       rc == 0 and run.key == "t/early" and not claimed("t/early") and not failed("t/early"))


def term_before_launch(w):
    queue_task("t/term")
    rc, run, err = w.claim(W)
    w.termination_pending = True
    w.start(run)
    w.termination_pending = False
    w.retry_exits(final=True)
    ok("TERM after the claim and before the launch releases it without starting", not claimed("t/term") and run.pid is None
       and run not in w.runs.values())


def shutdown_unverified(w):
    u_tok = lease("t/unverified")
    u, _ = launch(w, "t/unverified", u_tok, "run")
    clear = threading.Event()
    real_state = C.session_state
    w.next_beat, w.BEAT = time.monotonic(), 1
    with patch.object(C, "session_state", lambda sid: real_state(sid) if clear.is_set() else None):
        stop = threading.Thread(target=w.stop_all)
        stop.start()
        time.sleep(4)
        import json
        usage = json.loads(Path(w.usage_file()).read_text())
        ok("a shutdown waiting on a session keeps its usage report, with the time its stop began",
           isinstance(usage.get("stopping_since"), (int, float)) and usage["stopping_since"] <= time.time() - 3, usage)
        beat_at = (claimed("t/unverified") or {}).get("beat", 0)
        rival = taskq.run(["next", "--worker", "other", "--envs", "base", "--device", "cpu", "--free-slots", "1"])[0]
        ok("shutdown with a session not verified clear keeps supervising it, holds and renews the lease, no other claim",
           stop.is_alive() and claimed("t/unverified") and beat_at > time.time() - 3.5 and rival != 0, (stop.is_alive(), beat_at))
        clear.set()
        stop.join(40)
    ok("once the session is verified clear the shutdown releases it", not stop.is_alive() and not claimed("t/unverified"),
       (stop.is_alive(), claimed("t/unverified")))


def shutdown_state_error(w):
    tok = lease("t/unreadable")
    r, _ = launch(w, "t/unreadable", tok, "run")
    real, errors = w.state, []
    def flaky(run):
        if run is r and len(errors) < 2:
            errors.append(1)
            raise RuntimeError("unreadable")
        return real(run)
    with patch.object(w, "state", flaky):
        stop = threading.Thread(target=w.stop_all)
        stop.start()
        stop.join(15)
    ok("a session whose state could not be read during shutdown stays supervised and is released once clear",
       len(errors) == 2 and not stop.is_alive() and not claimed("t/unreadable") and not os.path.exists(f"/proc/{r.sid}"), errors)


def adopted_user_stop(w):
    tok = lease("t/adopted")
    r, _ = launch(w, "t/adopted", tok, "stubborn")
    w.request_stop(r, "stop", w.STOP_WAIT)
    import json
    os.environ["TASKQ_HANDOFF"] = json.dumps(w.handoff())
    w2 = worker()
    a = w2.runs.get(r.pid)
    ok("a user stop handed over to a new worker keeps the stop wait as its kill deadline",
       a is not None and abs(a.kill_at - a.stop_mono - C.proto.WORK_LIMITS["STOP_WAIT"]) < 0.5, a and a.kill_at - a.stop_mono)
    w.runs.clear()
    w2.runs.clear()


for case in (replace_training, stop_is_a_request, failure_before_stop, wrapper_left_writer, wrapper_unconfirmed, pid_reuse, settle_once, replay_generation, lost_lease,
             error_before_launch, term_before_launch, shutdown_unverified, shutdown_state_error, adopted_user_stop):
    with taskq.Lock():
        taskq.write_tasks([t for t in taskq.read_tasks() if claimed(t["key"])])
    with patch.object(C, "say", said.append):
        try:
            case(worker())
        except Exception as e:  # noqa: BLE001
            ok(f"{case.__name__} runs", False, f"{type(e).__name__}: {e}")
    for pid in started:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
fixture.finish()

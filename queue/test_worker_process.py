#!/usr/bin/env python3
"""Deterministic worker signal, process identity and stop deadline tests."""
import signal
from pathlib import Path
from unittest.mock import patch

from testdata import fixture

fixture.use()
import consume as C  # noqa: E402

w = C.Worker.__new__(C.Worker)
w.qdir = fixture.tmpdir()
w.term_rc, w.term_why = 143, "end of allocation"
w.runs = {}
a, b, c = [C.Run(i, str(i), token=str(i)) for i in (101, 102, 103)]
with patch.object(w, "shutdown") as stop:
    with w.defer_shutdown():
        w.on_signal()
        w.on_signal()
        fixture.ok("shutdown waits for the unregistered task", w.termination_pending and not stop.called)
        w.runs[a.pid] = a
    fixture.ok("shutdown runs once on leaving the launch section", stop.call_count == 1 and stop.call_args.args[1] == 143)

w.termination_pending = False
w.STOP_WAIT, w.GIVEUP, w.TERM_WAIT = 4, 180, 15
w.runs = {r.pid: r for r in (a, b, c)}
stops = Path(w.qdir, C.proto.QUEUE["stopped"])
stops.mkdir()
for r in (a, b):
    (stops / r.key).touch()
clock = [0]
sent = []


def send(r, sig=signal.SIGTERM):
    sent.append((clock[0], r.key, sig))
    if sig == signal.SIGKILL:
        r.ended = True


def sleep(secs):
    clock[0] += secs


with (patch.object(w, "stop_tree", send), patch.object(w, "ended", lambda r: r.ended),
      patch.object(w, "state", lambda r: not r.ended), patch.object(w, "record_exit") as release,
      patch.object(C.time, "monotonic", lambda: clock[0])):
    w.check_stops()
    fixture.ok("a stop request signals both at once and returns without waiting", sent == [(0, r.key, signal.SIGTERM) for r in (a, b)])
    while len(w.runs) > 1 and clock[0] < 20:
        sleep(1)
        w.supervise()
        w.reap(clock[0])
    fixture.ok("two unresponsive tasks consume only one stop deadline",
               sent == [(t, r.key, sig) for t, sig in ((0, signal.SIGTERM), (4, signal.SIGKILL)) for r in (a, b)])
    fixture.ok("only confirmed exits settle with their original tokens and the neighbor keeps running",
               w.runs == {c.pid: c} and [x.kwargs["token"] for x in release.call_args_list] == [a.token, b.token])

# A PID is not proof of identity after waitpid reports ECHILD. A session
# leader can also be reused, but only after its old session is gone.
with (patch.object(C.os, "waitpid", side_effect=ChildProcessError),
      patch.object(C.os, "killpg") as group, patch.object(C, "kill") as kill,
      patch.object(C.subprocess, "run") as pkill, patch.object(C.C, "proc_stat") as stat):
    stat.return_value = ["S", "71", "103", "103"] + ["0"] * 15 + ["45"]
    w.stop_tree(c)
    fixture.ok("a reused wrapper PID is never signalled", c.ended and not kill.called)
    c.sid = 103
    w.sid_of(c)
    stat.return_value[-1] = "81"
    w.stop_tree(c)
    fixture.ok("a reused session is never signalled", c.sid is None and not group.called and not pkill.called)
    c.sid, stat.return_value = 104, None
    with patch.object(C.os, "getsid", return_value=1):
        w.stop_tree(c)
    fixture.ok("an orphaned session is still stopped across process groups",
               group.call_args.args == (104, signal.SIGTERM) and pkill.call_args.args[0][-2:] == ["-s", "104"])
hroot = Path(fixture.tmpdir())
henv = dict(TASKQ_DIR=str(hroot / "taskq"), TASKQ_DATA=str(hroot / "data"), TASKQ_MACHINE="site-slurm", SLURM_JOB_ID="123",
            WORKER_DEVICE="gpu", TASKQ_HANDOFF=C.json.dumps(dict(v=C.proto.HANDOFF + 1, tasks=[dict(pid=123456, key="handoff/run")])))
with patch.dict(C.os.environ, henv), patch.object(C, "say"), patch.object(C.C, "gpu_memory", return_value={"gpu": (0, 81920)}):
    new = C.Worker()
    new.gpu_gb, new.next_beat = None, C.time.monotonic() + 60

    fixture.pending(6, "case F: a handoff the new code cannot read is not taken for an empty worker that claims again",
                    (len(new.runs), new.can_add()[0]), (0, True), lambda g: g[0] or not g[1])
fixture.finish()

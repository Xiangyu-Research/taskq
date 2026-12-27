#!/usr/bin/env python3
"""Frozen task metadata, cancellation and the private start permit."""
import json
import os
import subprocess
from contextlib import contextmanager
from tempfile import TemporaryFile
from unittest.mock import Mock, patch

from testdata import fixture

fixture.use()
import consume as C  # noqa: E402


def claim(**changes):
    # Multiline user commands can look exactly like the old metadata output.
    s = dict(key="a/b", done=["complete"], inputs=[], res={}, vars={}, quiet_min="7",
             cmd="echo 'hello'\nTASK_OUT=other\nTASK_SAFE=wrong\nTASK_QUIET=²\ntrue", out="a dir/o'ut")
    s.update(changes)
    return C.spec.claim_reply("a/b", s, "lease")


def run(reply=None):
    return w.claimed(0, reply or claim(), "", "job")[1]


w = C.Worker.__new__(C.Worker)
w.W, w.control_worker_id, w.get_end, w.end = "job", "gpu", True, 7300
w.task_cpus, w.data, w.claim_started = 1, fixture.tmpdir(), 123
w.runs, w.later, w.POLL = {}, {}, 1
w.make_room, w.record_exit, w.fail = Mock(return_value=True), Mock(), Mock()
permit = {}


def launch(cmd, stdin, env, pass_fds):
    permit.update(json.loads(os.read(pass_fds[1], 4096)))
    return Mock(pid=4242)


with patch.object(C.subprocess, "Popen", side_effect=launch) as spawn:
    started = w.start(run())
    r = w.runs[4242]
    os.close(r.sid_fd)
    fixture.ok("one runner launch and no shell output parsing, even for multiline commands",
               started and spawn.call_count == 1 and r.quiet == 420 and r.safe == C.proto.safe("a/b")
               and r.outdir == os.path.join(w.data, "a dir/o'ut") and r.lease_seen == 123)
    fixture.ok("permit carries the original allocation deadline",
               permit == dict(worker="job", control_worker_id="gpu", token="lease", alloc_end=7300))

    @contextmanager
    def failed_close(*args, **kwargs):
        with TemporaryFile(*args, **kwargs) as f:
            yield f
        raise OSError("fixture close failed")

    w.runs.clear()
    with patch.object(C.tempfile, "TemporaryFile", failed_close):
        fixture.ok("a close error after launch keeps the wrapper registered and its lease intact",
                   w.start(run()) and w.runs[4242].token == "lease" and not w.fail.called)
        os.close(w.runs[4242].sid_fd)

    spawn.reset_mock()
    fixture.ok("a mismatched frozen key fails only the original lease without quoting task data",
               not w.start(run(claim(key="other", cmd="SECRET"))) and not spawn.called
               and w.fail.call_args.args[0] == "a/b" and w.fail.call_args.args[3].token == "lease"
               and "SECRET" not in str(w.fail.call_args.args[:3]) and 4242 in w.runs and len(w.runs) == 1)
    fixture.ok("a truncated next reply makes no Run: it never launches or releases without a token",
               run(claim().rsplit("lease", 1)[0]) is None and len(w.runs) == 1 and not spawn.called and not w.record_exit.called)

    helper = Mock()
    helper.poll.return_value = None
    helper.communicate.side_effect = subprocess.TimeoutExpired("gpu_busy", 5)
    w.busy().proc = helper
    w.make_room.reset_mock()
    fixture.ok("unconfirmed GPU helper exit after SIGKILL releases the lease without launching training",
               not w.start(run()) and helper.kill.called and w.busy().proc is helper
               and not w.make_room.called and not spawn.called and w.record_exit.call_args.args == ("release", "a/b")
               and w.record_exit.call_args.kwargs["token"] == "lease")
    helper.poll.return_value = helper.returncode = -9
    helper.communicate.side_effect = None
    helper.communicate.return_value = ("", "")
    fixture.ok("the worker can proceed once the helper exits", w.busy().stop() and w.busy().proc is None)
    w.record_exit.reset_mock()

    def stop_during_prepare():
        w.termination_pending = True
        return True

    w.make_room = Mock(side_effect=stop_during_prepare)
    fixture.ok("termination during preparation returns only the original lease and blocks later preparation",
               not w.start(run()) and w.record_exit.call_args.args == ("release", "a/b")
               and w.record_exit.call_args.kwargs["token"] == "lease" and not w.start(run()) and w.record_exit.call_count == 2
               and w.make_room.call_count == 1 and not spawn.called)

fixture.finish()

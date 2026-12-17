#!/usr/bin/env python3
"""A caller, mailbox and agent command using local fake transports. No service required."""
import os
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import agent as A  # noqa: E402
import agent_box as B  # noqa: E402


def lifecycle(tmp):
    machine = "local-test"
    B.make_key(tmp, machine)
    box = B.Box(tmp)
    call = B.Call(tmp, machine, "true")
    run = call.run_
    B.touch(run + ".alive")
    assert not box.cancelled(machine, call.id, queued=True)
    B.touch(run + ".cancel")
    assert box.cancelled(machine, call.id, queued=True)
    B.touch(run + ".json")
    assert not box.confirm_start(machine, call.id, b"first")
    os.unlink(run + ".cancel")
    assert box.confirm_start(machine, call.id, b"first")
    assert box.confirm_start(machine, call.id, b"first")
    assert not box.confirm_start(machine, call.id, b"second")
    fixture.passed("queued cancellation and start handshake: a live caller can authorize only one attempt")

    B.touch(B.mailbox(tmp, machine, "seen"))
    old = time.time() - B.STALE - 1
    os.utime(run + ".started", (old, old))
    assert call.stream() == 255 and os.path.exists(run + ".cancel")
    fixture.passed("a fresh machine heartbeat cannot hide a command that stopped acknowledging its lease")
    call.cleanup()

    call = B.Call(tmp, machine, "true")
    with patch.object(B.os, "isatty", return_value=False), patch.object(B.os, "read", side_effect=[b"prefix", OSError("read failed")]):
        call.pump_stdin()
    assert call.input_error and os.path.exists(call.run_ + ".cancel") and not os.path.exists(call.run_ + ".eof")
    assert call.stream() == 255
    fixture.passed("stdin read failure cancels the request without publishing a false EOF")


def transfer():
    http = Mock()
    owner = SimpleNamespace(m="test", key="local", http=http, forget=Mock())
    c = A.Command(owner, dict(id="test-id", cmd="true"))
    http.call.return_value = (410, {}, b"")
    assert not c.confirmed()
    c.p = Mock()
    c.p.poll.return_value = None
    c.p.stdin.fileno.return_value = 123
    c.kill = Mock()
    c.feed()
    c.p.wait.return_value = 0
    c.finish([])
    assert c.kill.called and c.input_failed and http.call.call_args.args[1].endswith("rc=255")
    fixture.passed("a broken transport cannot turn a truncated stdin into a successful command")

    requests, sent = [], bytearray()
    def get(method, path):
        requests.append(path)
        if len(requests) == 2:
            return 503, {}, b""
        off = int(path.split("=")[-1])
        data, eof = (b"end", 1) if off else (b"start", 0)
        sig = A.sign(owner.key, "in", owner.m, c.id, off, A.sha256(data), eof)
        return 200, {A.H_EOF.lower(): str(eof), A.H_DATA_SIG.lower(): sig}, data

    def write(fd, data):
        sent.extend(data[:2])
        return min(2, len(data))

    http.call.side_effect = get
    c.input_failed = False
    with patch.object(A.os, "write", side_effect=write), patch.object(A.time, "sleep"):
        c.feed()
    assert requests[1] == requests[2] and sent == b"startend" and not c.input_failed
    fixture.passed("transient errors resume from the same offset and short writes preserve all bytes")


with tempfile.TemporaryDirectory() as tmp:
    lifecycle(tmp)
transfer()

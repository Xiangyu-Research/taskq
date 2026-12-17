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


def bounded_output():
    http = Mock()
    owner = SimpleNamespace(m="test", key="local", http=http, forget=Mock())
    c = A.Command(owner, dict(id="fixture", cmd="true"))
    http.call.side_effect = [(503, {}, b""), (200, {}, b"")]
    with patch.object(c.interrupted, "wait", return_value=False):
        c.send_output("out", 12, b"known")
    assert [x.args[1] for x in http.call.call_args_list] == ["/out/fixture?s=out&off=12"] * 2
    fixture.passed("transient output failures retry exactly the same chunk")
    http.call.side_effect = [(409, {}, b""), (200, {}, b"")]
    f = Mock()
    c.p = Mock()
    c.p.wait.return_value = 0
    c.kill = Mock()
    with patch.object(A.os, "read", return_value=b"x"), patch.object(A.select, "select", side_effect=[([6], [], []), ([], [], [])]):
        c.drain(f, "out")
    c.finish([])
    assert f.close.called and c.kill.called and c.output_failed and owner.forget.called
    assert http.call.call_args.args[1].endswith("rc=255")
    fixture.passed("a definitive output gap reports incomplete output rather than success")
    http.call.side_effect = [(503, {}, b"")]
    with patch.object(A.time, "monotonic", side_effect=[0, 0, A.OUTPUT_IDLE, A.OUTPUT_IDLE]), patch.object(c.interrupted, "wait",
                                                                                                    return_value=False):
        try:
            c.send_output("err", 0, b"some")
        except OSError as e:
            assert "not confirmed" in str(e)
        else:
            raise AssertionError("output delivery should stop at its budget")
    http.call.side_effect = [(503, {}, b"")]
    with patch.object(c.interrupted, "wait", return_value=True):
        try:
            c.send_output("out", 0, b"some")
        except OSError:
            pass
        else:
            raise AssertionError("cancellation must interrupt output backoff")
    fixture.passed("persistent output failure and cancellation both bound the time a command can linger")


def recover_control_channel(tmp):
    with patch.dict(os.environ, {"TASKQ_AGENT_HOME": tmp}):
        A.write_json(A.path("config", "local-test"), dict(machine="local-test", key="fixture", url="http://127.0.0.1"))
        agent = A.Agent("local-test")
        agent.http = Mock()
        call = agent.http.call
        call.side_effect = [(200, {}, b"[]"), (200, {}, b'{"cancel":"bad"}'), (200, {}, b'{"cancel":[]}')]
        for _ in range(2):
            try:
                agent.report_alive()
            except ValueError:
                pass
            else:
                raise AssertionError("expected malformed heartbeat reply")
        agent.report_alive()
        fixture.passed("a status response with the wrong shape does not disable future heartbeat attempts")

        changed = []
        def update(rev):
            changed.append(rev)
            if len(changed) == 1:
                raise OSError("synthetic HTTP 503")
            return False  # definitive verification rejection, not eligible for another attempt

        call.side_effect = [(200, {}, b"[]"), (200, {}, b"bad json"), OSError("temporary"),
                            (204, {A.H_CODE.lower(): "candidate"}, b""),
                            (204, {A.H_CODE.lower(): "candidate"}, b""),
                            (204, {A.H_CODE.lower(): "candidate"}, b""),
                            (204, {A.H_CODE.lower(): "candidate"}, b""), KeyboardInterrupt]
        with (patch.object(A.threading, "Thread"), patch.object(A.time, "sleep"),
              patch.object(A.time, "monotonic", side_effect=[0, 0, 10, 20, 30]),
              patch.object(agent, "update", side_effect=update)):
            try:
                agent.loop()
            except KeyboardInterrupt:
                pass
        assert changed == ["candidate", "candidate"], changed
        fixture.passed("invalid poll replies and a temporary update failure recover; only a definite rejection sticks")

        call.side_effect = [(503, {}, b""), (200, {}, b"unexpected")]
        try:
            agent.update("requested")
        except OSError:
            pass
        else:
            raise AssertionError("temporary update connectivity should retry")
        assert agent.update("requested") is False
        fixture.passed("the update protocol distinguishes transport failures from a digest or signature failure")


with tempfile.TemporaryDirectory() as tmp:
    lifecycle(tmp)
    recover_control_channel(tmp)
    bounded_output()
transfer()

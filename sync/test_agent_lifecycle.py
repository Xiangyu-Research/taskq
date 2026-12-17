#!/usr/bin/env python3
"""A caller, mailbox and agent command using local fake transports. No service required."""
import os
import subprocess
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


def cooperative_drain(tmp):
    with patch.dict(os.environ, {"TASKQ_AGENT_HOME": tmp}):
        m = "local-test"
        pid = os.getpid()
        instance = dict(machine=m, pid=pid, boot=A.boot_id(), host=A.socket.gethostname(),
                        start=A.process_start(pid), id="exact-instance")
        A.write_json(A.path("ready", m), dict(instance, host="another-machine"))
        with patch.object(A, "running_pid", return_value=pid), patch.object(A.os, "kill") as kill:
            assert A.stop(m) == 1 and not kill.called and not os.path.exists(A.path("drain", m))
        A.write_json(A.path("ready", m), dict(instance, start="different"))
        with patch.object(A, "running_pid", return_value=pid), patch.object(A.os, "kill") as kill:
            assert A.stop(m) == 1 and not kill.called and not os.path.exists(A.path("drain", m))
        fixture.passed("shared or reused agent PID does not authorize a stop request")
        A.write_json(A.path("ready", m), instance)
        with patch.object(A, "running_pid", side_effect=[pid, None]), patch.object(A.os, "kill") as kill:
            assert A.stop(m) == 0 and not kill.called
        request = A.read_json(A.path("drain", m), {})
        assert request["id"] == instance["id"]
        # No services are started: a draining resident keeps a synthetic active command for one iteration.
        A.write_json(A.path("config", m), dict(machine=m, key="fixture", url="http://127.0.0.1"))
        agent = A.Agent(m)
        agent.instance, agent.http = instance, Mock()
        agent.running["foreground"] = object()
        with patch.object(A.threading, "Thread"), patch.object(A.time, "sleep", side_effect=lambda _: agent.running.clear()):
            agent.loop()
        assert not agent.http.call.called and not agent.running
        agent.instance = dict(instance, id="next-instance")
        assert not agent.stop_requested()
        fixture.passed("a verified stop drains foreground work without polling new work or affecting the next instance")
        with patch.object(A, "running_pid", return_value=pid), patch.object(A.time, "monotonic", side_effect=[0, 46]):
            assert A.stop(m) == 1
        fixture.passed("an unfinished drain returns busy rather than claiming the process stopped")


def drain_entrypoint(tmp):
    home = dict(os.environ, TASKQ_AGENT_HOME=tmp, PYTHONPATH=HERE)
    m = "drain-process"
    state, hold = os.path.join(tmp, "running"), os.path.join(tmp, "hold")
    with patch.dict(os.environ, {"TASKQ_AGENT_HOME": tmp}):
        A.write_json(A.path("config", m), dict(machine=m, key="fixture", url="http://127.0.0.1"))
        ready, req = A.path("ready", m), A.path("drain", m)
    open(hold, "w").close()
    script = """
import os, sys, time, agent as A
state, hold, machine = sys.argv[1:]
def fake_loop(self):
    open(state, "w").close()
    while os.path.exists(hold) or not self.stop_requested():
        time.sleep(0.02)
A.Agent.loop = fake_loop
sys.exit(A.main(["run", machine]))
"""
    def created(p, timeout=5):
        end = time.monotonic() + timeout
        while not os.path.isfile(p) and time.monotonic() < end:
            time.sleep(0.02)
        assert os.path.isfile(p), p

    daemon = subprocess.Popen([sys.executable, "-c", script, state, hold, m], env=home)
    try:
        created(ready)
        created(state)
        with subprocess.Popen([sys.executable, os.path.join(HERE, "agent.py"), "stop", m], env=home,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as stop:
            try:
                created(req)
                assert daemon.poll() is None and stop.poll() is None
            finally:
                os.unlink(hold)
            out, err = stop.communicate(timeout=5)
            assert stop.returncode == 0 and daemon.wait(timeout=5) == 0, (out, err)
    finally:
        if daemon.poll() is None:
            daemon.terminate()
            daemon.wait(timeout=5)
    fixture.passed("the real stop CLI waits for the verified fixture instance to drain without sending a signal")


def exact_routing():
    import cfg
    import common as C
    M = cfg.mtab()
    table = {"general": dict(ssh="render.example", agent=True), "account": dict(ssh="render@render.example"),
             "short": dict(ssh="backup@separate.example", agent=True)}
    with (patch.object(M, "MACHINES", table), patch.object(M, "store", return_value="store"),
          patch.object(M, "whoami", return_value="store"),
          patch.object(B, "agent_machines", return_value=(M, ["general", "short"])),
          patch.object(B, "real_ssh", return_value=71) as ssh, patch.object(B, "server", side_effect=OSError("service unavailable"))):
        assert M.by_ssh("render@render.example") == "account" and M.by_ssh("render.example") == "general"
        assert M.by_ssh("separate.example") == "short" and M.by_ssh("other@separate.example") is None
        assert B.xssh_main(["render@render.example", "pwd"]) == 71
        assert ssh.call_args.args[0][-2:] == ["render@render.example", "pwd"]
        ssh.reset_mock()
        assert B.xssh_main(["render.example", "pwd"]) == 255 and not ssh.called
        assert B.xssh_main(["-p", "2022", "render.example", "pwd"]) == 255 and not ssh.called
        assert B.xssh_main(["--machine"]) == 255 and not ssh.called
        with patch.object(C, "real_ssh_argv", return_value=["direct-ssh"]), patch.dict(os.environ, {"TASKQ_SSH": ""}):
            assert C.argv_on("account", "pwd")[:2] == ["direct-ssh", "render@render.example"]
    fixture.passed("exact SSH destinations and agent options never switch to a different configured transport")


def machine_ids():
    assert all(A.machine_id(n) for n in ("site_01", "render.eu-3", "x" * 64))
    assert not any(A.machine_id(n) for n in ("", "渲染机器", "render machine", "x" * 65, ".", "..", None))
    with patch.object(B, "tunnel") as outside, patch.object(B, "bootstrap") as setup:
        assert B.install("render machine") == B.start("render machine") == 2
        assert A.main(["ensure", "render machine"]) == 2
        assert not outside.called and not setup.called
    fixture.passed("an invalid protocol machine identifier is rejected before local setup or remote work")


def initialized_install(tmp):
    name, instance, blob = "fixture", "a" * 32, b"fixture code"
    sha = A.sha256(blob)
    machine = SimpleNamespace(MACHINES={name: {}}, whoami=lambda: "hub",
                              machine=lambda _: dict(transfer=["https://localhost.test"]))
    seen = Mock(side_effect=[dict(instance="b" * 32, sha=sha), dict(instance=instance, sha="different"),
                             dict(instance=instance, sha=sha)])
    response = SimpleNamespace(returncode=0, stdout="ready-agent %s %s\n" % (instance, sha), stderr="")
    with (patch.object(B, "tunnel", return_value=SimpleNamespace(machines=lambda: machine)),
          patch.object(B, "no_bootstrap", return_value=None), patch.object(B, "server", return_value=tmp),
          patch.object(B, "make_key", return_value="fixture"), patch.object(B, "code_bytes", return_value=blob),
          patch.object(B, "bootstrap", return_value=response), patch.object(B, "read_info", seen),
          patch.object(B.time, "sleep")):
        assert B.install(name, cron=False) == 0 and seen.call_count == 3
        response.returncode = 1
        assert B.install(name, cron=True) == 1 and seen.call_count == 3
    fixture.passed("installation requires this initialized agent and exact code, not a recent older heartbeat")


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
    cooperative_drain(tmp)
    drain_entrypoint(tmp)
    initialized_install(tmp)
    machine_ids()
    exact_routing()
    bounded_output()
transfer()

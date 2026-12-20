#!/usr/bin/env python3
"""Exercise the real signed transfer channel with a local substitute for sbatch."""
import contextvars
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "queue"), str(HERE.parent / "sites")]
from testdata import fixture  # noqa: E402

fixture.use()
root = Path(fixture.tmpdir(prefix="transfer-channel-"))
home = root / "home"
(home / ".taskq/agent").mkdir(parents=True)
shutil.copy(HERE / "agent.py", home / ".taskq/agent/")
port = fixture.free_port(26000, 29000)
os.environ.update(HOME=str(home), TASKQ_MACHINE="hub", TUNNEL_LOCK=str(root / "lock"),
                  TUNNEL_URL=f"http://127.0.0.1:{port}", TUNNEL_BIND=f"127.0.0.1:{port}",
                  TUNNEL_IDLE="3", TUNNEL_POLL="0.05", TASKQ_AGENT_WAIT="1")
import agent_box as box  # noqa: E402
import transfer_job as J  # noqa: E402
import tunnel as T  # noqa: E402
import slurm  # noqa: E402
import relay_remote as RM  # noqa: E402

site = "site-slurm"
entry = J.cfg.mtab().MACHINES[site]
entry.update(transfer_job="-p cpu-part --mem=2G -c 1 -t 30", agent=True)
for args in ("--gres=gpu:1", "-p gpu-part", "--wrap=echo", "--output=other", "--mem"):
    try:
        slurm.transfer_args(args)
    except ValueError:
        continue
    raise AssertionError(args)
fixture.ok("transfer jobs reject GPU and script overrides", True)

children = []
waiters = []
with patch.object(J.C, "run_on", return_value=(143, "", "")) as fail:
    try:
        with J.scope(site):
            raise AssertionError("failed submission fell back to the login node")
    except RuntimeError as exc:
        assert "not confirmed" in str(exc)
    assert sum("sbatch" in call.args[1] for call in fail.call_args_list) == 1
fixture.ok("uncertain submission is never repeated", not box.mailboxes(T.srv_dir()))

def login(name, cmd, input=None, timeout=None):
    assert name == site
    if "sbatch" in cmd:
        assert not children and "--wrap" not in cmd and "--no-requeue" in cmd
        prefix, script = cmd.split("sbatch ", 1)
        subprocess.run(["bash", "-c", prefix], input=input, text=True, check=True)
        directory, = (home / "q/tmp").iterdir()
        assert directory.stat().st_mode & 0o777 == 0o700
        assert (directory / "config").stat().st_mode & 0o777 == 0o600
        script = script.split("\n", 1)[1].removesuffix("SCRIPT")
        children.append(subprocess.Popen(["bash", "-c", script], cwd=directory))
        return 0, "42\n", ""
    if cmd.startswith("if test -f"):
        return 0, "", ""
    raise AssertionError(f"unexpected command on login node: {cmd[:80]}")

try:
    with patch.object(J.C, "run_on", side_effect=login), J.scope(site):
        address = J.current(site)
        d = T.srv_dir()
        box.Box(d).prune()
        assert box.read_key(d, address)
        with J.scope(site):
            assert J.current(site) == address
            assert T.peer(site, "cat", input="ok") == "ok"
        def borrow():
            assert not J.current(site)
            with J.scope(site, borrow=address):
                assert J.current(site) == address and T.peer(site, "echo reply").strip() == "reply"
            try:
                with J.scope("site-res", borrow=address):
                    raise AssertionError("wrong peer")
            except RuntimeError:
                pass
        contextvars.Context().run(borrow)
        with patch.object(RM, "op") as op:
            RM.store_op("send", dict(to=site))
            assert op.call_args.args[2]["transfer_session"] == address
            RM.store_op("publish", dict(frm=site))
            assert op.call_args.args[2]["transfer_session"] == address
            RM.store_op("send", dict(to="site-res"))
            assert "transfer_session" not in op.call_args.args[2]
        fixture.ok("only the intended Store peer borrows a live transfer channel", True)
        src, dst = root / "src", root / "dst"
        src.mkdir()
        (src / "file").write_bytes(b"payload")
        (src / "other").write_bytes(b"more")

        def wait_file(path):
            deadline = time.monotonic() + 12
            while not path.exists():
                assert time.monotonic() < deadline, f"first file was blocked by discovery: {path}"
                time.sleep(.02)
            assert path.read_bytes() == b"payload"

        source_file = T.source_file
        def delayed_source(top, rel):
            if rel == "other":
                wait_file(dst / "file")
            return source_file(top, rel)

        with patch.object(T, "source_file", delayed_source):
            assert not T.push(site, str(src), str(dst), ["file", "other"], link=False)
        kind, files = T.listing(site, str(dst))
        out = root / "out"

        def select(emit):
            emit("file")
            wait_file(out / "file")
            emit("other")

        assert not T.pull(site, str(dst), str(out), [(r, *v) for r, v in files.items()], select=select)
        assert (out / "other").read_bytes() == b"more"
        fixture.ok("push and pull deliver the first file while discovery is blocked", True)
        (dst / "file").unlink()
        walk = T.walk_files

        def delayed_walk(top):
            rows = dict(walk(top))
            yield "file", rows["file"]
            wait_file(dst / "file")
            yield "other", rows["other"]

        index = str(root / "snapshot")
        with patch.object(T, "walk_files", delayed_walk):
            stats = T.mirror(site, str(src), str(dst), index=index)
        assert stats["same"] == stats["files"] == 1 and not stats["bad"]
        counts = {}
        audit = T.mirror(site, str(src), str(dst), index=index, full=True, counts=counts)
        assert counts == {"scanned": 2, "checked": 2, "reused": 0, "found": 0} and audit["same"] == 2
        fixture.ok("signed peer checks and delivers before scan EOF, then checks every indexed file from scratch", True)
        fixture.ok("one allocation across scan, send, fetch and backup", len(children) == 1)
        # A real second Hub process registers before this one gives up its slot.
        # It has no way to submit a job, and must use the signed channel.
        waiter = subprocess.Popen([sys.executable, "-c", """
import sys
from unittest.mock import patch
sys.path[:0] = ["queue", "sites", "sync"]
import transfer_job as J
site, expected, options = sys.argv[1:]
J.cfg.mtab().MACHINES[site].update(transfer_job=options, agent=True)
def status(name, cmd, timeout):
    assert name == site and cmd.startswith("squeue ") and expected in cmd, cmd
    return 0, "42 RUNNING 01:00:00", ""
with patch.object(J.C, "run_on", side_effect=status), J.scope(site):
    assert J.current(site) == expected
    assert J.run_on(site, "echo next", 30)[:2] == (0, "next\\n")
""", site, address, entry["transfer_job"]])
        waiters.append(waiter)
        deadline = time.monotonic() + 10
        while True:
            probe = J.C.flock(T.lock_path(site) + ".slot.waiting", wait=False)
            if probe is None:
                break
            probe.close()
            assert waiter.poll() is None and time.monotonic() < deadline
            time.sleep(.02)
    assert waiter.wait(timeout=30) == 0
    fixture.ok("queued foreground transfers share a single CPU job across Hub processes", len(children) == 1)
    assert not J.current(site) and not box.mailboxes(d)
    assert children[0].wait(timeout=10) == 0
    for row in ("42 RUNNING 00:02:00", "42 COMPLETING 01:00:00", "41 RUNNING 01:00:00", "42 RUNNING unknown"):
        with patch.object(J.C, "run_on", return_value=(0, row, "")):
            assert not slurm.transfer_reusable(site, address, "42")
    fixture.ok("unconfirmed, expiring and different allocations cannot be reused", True)
    abandoned = "io-" + "a"*32
    box.make_key(d, abandoned)
    Path(box.mailbox(d, abandoned, J.proto.XFER_OWNER)).write_text(site)
    handoff = Path(box.mailbox(d, abandoned, J.proto.XFER_HANDOFF))
    handoff.touch()
    box.Box(d).prune()
    assert box.read_key(d, abandoned)
    os.utime(handoff, (1, 1))
    box.Box(d).prune()
    fixture.ok("controller exit revokes access, orphan sweep removes unlocked mailboxes", not box.mailboxes(d))
finally:
    for child in children + waiters:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=5)
    pid = T.server_pid(T.bind(), T.srv_dir())
    if pid:
        os.kill(pid, 15)

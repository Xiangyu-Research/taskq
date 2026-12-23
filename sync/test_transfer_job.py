#!/usr/bin/env python3
"""Exercise the real signed transfer channel with a local substitute for sbatch."""
import contextlib
import contextvars
import io
import json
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
import relay_transfer as RT  # noqa: E402
import site_ops  # noqa: E402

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


def test_timeouts():
    normal = "-p cpu-part --qos=normal -t 08:00:00"
    short = "-p cpu-part --qos=short -t 01:00:00"
    submitted = []
    state = "TIMEOUT"

    def scheduler(name, cmd, input=None, timeout=None):
        assert name == site
        if "sbatch" in cmd:
            address = json.loads(input)["machine"]
            assert address not in [a for a, _ in submitted]
            submitted.append((address, cmd.split(" <<", 1)[0]))
            Path(box.mailbox(T.srv_dir(), address, "seen")).touch()
            return 0, "42\n", ""
        if cmd.startswith("sacct "):
            assert "-j 42 " in cmd
            return 0, f"42|{submitted[-1][0]}|{state}\n", ""
        assert cmd.startswith("if test -f")
        return 0, "", ""

    assert any("backup_transfer_job" in e for e in slurm.check(site, dict(entry, backup_transfer_job="--gres=gpu:1")))
    with patch.object(J.C, "run_on", side_effect=scheduler), patch.dict(entry, transfer_job=short, backup_transfer_job=normal):
        with patch.object(RT, "_fetch", side_effect=[RT.RelayError("lost channel"), "ok"]) as fetch:
            assert RT.fetch(site, "task", token="claim") == "ok"
            assert fetch.call_args_list[0].args[:-1] == fetch.call_args_list[1].args[:-1]
            assert fetch.call_args_list[0].args[-1] is not fetch.call_args_list[1].args[-1]
        assert len(submitted) == 2 and all(slurm.transfer_args(short) in cmd for _, cmd in submitted)
        assert not J.current(site) and not box.mailboxes(T.srv_dir())
        fixture.ok("a timed-out fetch reacquires the foreground slot and rechecks the same assignment", True)

        args = dict(to=site, into="/archive", paths=["hub:" + str(root)])
        with patch.object(T, "backup", side_effect=[RuntimeError("lost channel"), []]):
            assert site_ops.op_backup(args) == []
        assert len(submitted) == 4 and all(slurm.transfer_args(normal) in cmd for _, cmd in submitted[2:])
        del entry["backup_transfer_job"]
        with J.scope(site, background=True):
            assert slurm.transfer_args(short) in submitted[-1][1]
        fixture.ok("backups retry with their own resources and default to the ordinary profile", True)

        for state, attempts in (("TIMEOUT", 3), ("CANCELLED", 1), ("RUNNING", 1), ("FAILED", 1)):
            with patch.object(RT, "_fetch", side_effect=RT.RelayError("lost channel")) as fetch:
                try:
                    RT.fetch(site, "task")
                    raise AssertionError("expected transfer failure")
                except (J.AllocationTimeout, RT.RelayError) as exc:
                    assert isinstance(exc, J.AllocationTimeout) == (state == "TIMEOUT")
                assert fetch.call_count == attempts
        assert not J.current(site) and not box.mailboxes(T.srv_dir())
    tag = submitted[0][0]
    for record in ((0, f"41|{tag}|TIMEOUT", ""), (0, "42|other|TIMEOUT", ""), (1, f"42|{tag}|TIMEOUT", "")):
        with patch.object(J.C, "run_on", return_value=record):
            assert not slurm.transfer_timed_out(site, tag, "42")
    fixture.ok("only a confirmed timeout of this job retries, at most twice", True)

    # Separate contexts model unrelated callers and let the submitter leave first.
    with (patch.object(J.C, "run_on", side_effect=scheduler), patch.dict(entry, transfer_job=short, backup_transfer_job=normal),
          patch("jobs.transfer_update", side_effect=AssertionError("reverse transfer blocked"))):
        for sending in (True, False):
            before = len(submitted)
            other = contextvars.Context()
            second = J.scope(site, sending=not sending)
            with contextlib.ExitStack() as cleanup, J.scope(site, background=True):
                backup = J.current(site)
                assert slurm.transfer_args(normal) in submitted[-1][1]
                assert J.C.flock(T.lock_path(site, background=True) + ".slot", wait=False) is None

                def transfer(*_):
                    address = J.current(site)
                    other.run(second.__enter__)
                    cleanup.callback(other.run, second.__exit__, None, None, None)
                    assert other.run(J.current, site) == address != backup
                    assert len(submitted) == before + 2 and slurm.transfer_args(short) in submitted[-1][1]
                    return 0

                with patch.object(T, "copy_files", side_effect=transfer):
                    paths = ["input", site + ":remote"] if sending else [site + ":remote", "output"]
                    assert contextvars.Context().run(T.copy_main, paths) == 0
                box.Box(T.srv_dir()).prune()
                assert box.read_key(T.srv_dir(), other.run(J.current, site))
                assert box.read_key(T.srv_dir(), backup)
            assert not box.mailboxes(T.srv_dir())
    fixture.ok("upload, download and backup use two jobs and the first caller can leave early", True)

    def interrupted():
        with J.scope(site, sending=False):
            assert J.current(site) == address
            raise RT.RelayError("download interrupted")

    with patch.object(J.C, "run_on", side_effect=scheduler), patch.object(J, "has_waiters", return_value=True):
        with J.scope(site):
            address = J.current(site)
            with contextlib.suppress(RT.RelayError):
                contextvars.Context().run(interrupted)
            box.Box(T.srv_dir()).prune()
            assert box.read_key(T.srv_dir(), address)
        fixture.ok("a failed download preserves the upload but prevents a later handoff", not box.mailboxes(T.srv_dir()))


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
    test_timeouts()
    with patch.object(J.C, "run_on", side_effect=login), J.scope(site):
        address = J.current(site)
        d = T.srv_dir()
        box.Box(d).prune()
        assert box.read_key(d, address)
        subprocess.run([sys.executable, "-c", """
import sys
from unittest.mock import patch
sys.path[:0] = ["queue", "sites", "sync"]
import transfer_job as J
import relay_transfer as RT
site, expected, options = sys.argv[1:]
J.cfg.mtab().MACHINES[site].update(transfer_job=options, agent=True)
def receive(*args):
    assert J.current(site) == expected
    assert J.run_on(site, "echo duplex", 10)[:2] == (0, "duplex\\n")
with patch.object(J.C, "run_on", side_effect=AssertionError("extra submission")), patch.object(RT, "_fetch", receive):
    RT.fetch(site, "task")
""", site, address, entry["transfer_job"]], check=True, timeout=20)
        fixture.ok("another process fetches on the signed channel while a push owns the job", True)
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

        ws = root / "workspace"
        meta = ws / ".taskq"
        meta.mkdir(parents=True)
        rel = "mounted/job/out/first"
        original = home / "q/data" / rel
        original.parent.mkdir(parents=True)
        original.write_bytes(b"payload")
        row = [rel, 7, original.stat().st_mtime_ns, J.C.sha256(str(original))]
        spec = dict(ws=str(ws), params=dict(mounted=dict(virtual=False, mounts=[
            dict(mode="rw", source=str(root / "published"), target="out")])))
        req = dict(out="mounted/job", key="job", marker=".taskq/done/1", rw_targets=["out"])

        # Send a real progress frame through the same signed agent, and block its
        # final reply until a second command on that allocation delivers the file.
        script = root / "listing.py"
        script.write_text(f"""
import json, sys, time
from pathlib import Path
assert sys.argv[1] == "list" and json.load(sys.stdin)["stream"]
frame = json.dumps(dict(items=[{row!r}]))
print({J.proto.XFER_MARK!r} + frame, file=sys.stderr, flush=True)
deadline = time.monotonic() + 12
while not (next(Path({str(meta)!r}).glob(".fetch-*")) / {rel!r}).exists():
    assert time.monotonic() < deadline, "blocked until scan EOF"
    time.sleep(.02)
print({J.proto.JSON_MARK!r} + frame)
""")
        with (contextlib.ExitStack() as stack, patch.object(RM, "prefix", return_value=""),
              patch.object(J.cfg, "bundle_rel", return_value=str(script))):
            result, tmp, evidence = RT.list_results(site, req, spec, stack)
            assert result["items"] == [row]
            original.unlink()
            inbox = meta / "confirmed"
            inbox.mkdir()
            with (patch.object(T, "pull", side_effect=AssertionError("redundant second pull")),
                  patch.object(site_ops, "__name__", "__main__"), contextlib.redirect_stderr(io.StringIO()) as signals):
                paths, staged = site_ops.fetch(T, site, str(home / "q/data"), str(inbox), {rel: row[1:]},
                                               lambda emit: emit(rel), prefetch=str(meta / tmp),
                                               received=evidence["received"])
                assert staged.reused == 1 and staged.current[paths[rel]][-1] == row[-1]
            frame = signals.getvalue().strip()
            assert frame == J.proto.XFER_MARK + json.dumps(dict(received_session=address))
            extra = original.with_name("late")
            extra.write_bytes(b"late")
            late = str(Path(rel).with_name("late"))
            want = {rel: row[1:], late: [4, extra.stat().st_mtime_ns, J.C.sha256(str(extra))]}
            with patch.object(T, "pull", wraps=T.pull) as pull:
                paths, staged = site_ops.fetch(T, site, str(home / "q/data"), str(inbox), want,
                                               lambda emit: (emit(rel), emit(late)), prefetch=str(meta / tmp),
                                               received=evidence["received"])
                emitted = []
                pull.call_args.args[3](emitted.append)
                assert emitted == [(late, tuple(want[late][:2]))]
                assert Path(paths[late]).read_bytes() == b"late"
            fixture.ok("only missing results use the channel after a partial prefetch", True)
            early = Path(paths[rel])
            wait_file(early)
            before = early.stat()
            early.write_bytes(b"changed")
            os.utime(early, ns=(before.st_atime_ns, before.st_mtime_ns))
            try:
                site_ops.fetch(T, site, str(home / "q/data"), str(inbox), {rel: row[1:]},
                               lambda emit: emit(rel), prefetch=str(meta / tmp), received=evidence["received"])
            except site_ops.Bad as exc:
                assert "changed after transfer" in str(exc)
            else:
                raise AssertionError("a modified prefetch reused a stale digest")
        assert not (meta / tmp).exists()
        fixture.ok("early result files arrive during inventory and survive verified publication without a second download", True)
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
            emit(("file", tuple(files["file"][:2])))
            wait_file(out / "file")
            emit(("other", tuple(files["other"][:2])))

        assert not T.pull(site, str(dst), str(out), select)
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
        assert isinstance(counts.pop("batch"), float)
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
        def publish(name, cmd, timeout, input, say):
            assert json.loads(input)["transfer_session"] == address
            say(J.proto.XFER_MARK + json.dumps(dict(received_session="stale")))
            assert J.current(site) == address
            # Use the real stderr pump. Publication cannot return until the
            # queued process has borrowed and used the released allocation.
            rc, _, err = J.C.run([sys.executable, "-c", "import sys; print(sys.argv[1], file=sys.stderr)", frame], say=say)
            assert not J.current(site) and waiter.wait(timeout=30) == 0
            return rc, J.proto.JSON_MARK + "{}", err

        with patch.object(J.C, "run_on", side_effect=publish):
            assert RM.store_op("publish", dict(frm=site)) == {}
        fixture.ok("a queued transfer finishes while publication is still open", True)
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

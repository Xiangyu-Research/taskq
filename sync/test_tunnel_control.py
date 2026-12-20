#!/usr/bin/env python3
"""Exercise quoted remote workdir operations via a local bash double, no network."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "queue" / "testdata"))
import fixture  # noqa: E402

fixture.use()
import tunnel as T  # noqa: E402
import proto  # noqa: E402

SOURCE = r"""import json, os, pathlib, time
def main(argv):
    print('at fixture: upload', flush=True)
    pathlib.Path("worker").write_text(str(os.getpid()))
    end = time.monotonic() + 5
    while not pathlib.Path('fixture-go').exists() and time.monotonic() < end:
        time.sleep(.03)
    plan=json.loads(pathlib.Path(argv[1]).read_text())
    if plan.get("fail"):
        raise RuntimeError("fixture worker stopped")
    pathlib.Path("results.jsonl").write_text(''.join(json.dumps([item[0], 'a' * 32]) + '\n' for item in plan['files']))
    return 0
"""


def independent_staging(tmp):
    root = Path(tmp)
    dest = root / "existing.txt"
    dest.write_text("old")
    item = {"files": {dest.name: [6, 0, 0o600]}, "dst": str(root)}
    (root / "first-fixture.out").touch()
    (root / "other-fixture.out").touch()
    first = T.Served(str(root / "first-fixture.json"), item)
    other = T.Served(str(root / "other-fixture.json"), item)
    a, b = [Path(T.part_path(str(dest), served.owner)) for served in (first, other)]
    assert a != b and a.parent == b.parent == root
    a.write_text("unused")
    b.write_text("result")
    first.clear_parts()
    assert not a.exists() and b.read_text() == "result" and dest.read_text() == "old"
    with T.owned_parent(str(root), dest.name) as (fd, leaf):
        T.place_at(fd, b.name, leaf, 0o600, 0)
    assert dest.read_text() == "result"
    fixture.passed("two normal transfers to the same destination own separate partials and only publish complete data")
    for invalid in (["ordinary", ""], ["ordinary", "./legacy"], ["ordinary", "ordinary"]):
        try:
            T.transfer_names(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError("inventory must validate as a whole")
    T.transfer_names(["reports/x", "plain", " tab\t and 国际.txt"])
    fixture.passed("whole inventory validation rejects empty, noncanonical and repeated names without invalidating normal files")


def leaf_links():
    with tempfile.TemporaryDirectory(prefix="tunnel-aliases-") as tmp:
        root = Path(tmp)
        orig = root / "original"
        orig.write_text("words")
        (root / "new").mkdir()
        (root / "sibling").mkdir()
        (root / "shortcut").symlink_to(root / "sibling")
        ns = {}
        exec(T.remote_source(T.put_links), ns)
        assert ns["put_links"](str(root), {"new/link": "../original"}) == []
        assert (root / "new" / "link").is_symlink() and (root / "new" / "link").read_text() == "words"
        assert ns["put_links"](str(root), {"shortcut/link": "../original"}) == ["shortcut/link"]
        assert not (root / "sibling" / "link").is_symlink()
        fixture.passed("explicit mirror leaf links stay supported while their directory boundaries remain fixed")


def target_type():
    with tempfile.TemporaryDirectory(prefix="tunnel-target-type-") as tmp:
        root = Path(tmp)
        src, dst = root / "src", root / "dst"
        src.mkdir()
        dst.mkdir()
        (src / "report").write_text("new")
        alias = dst / "older"
        alias.write_text("old")
        mtime = os.stat(src / "report").st_mtime_ns
        os.utime(alias, ns=(mtime, mtime))
        (dst / "report").symlink_to(alias)
        listed = T.scan(str(dst), ["report"], regular=True)[1]
        allowed_source = T.scan(str(dst), ["report"])[1]
        assert listed == {} and allowed_source["report"] == [3, mtime]
        files = {"report": (3, mtime, 0o600)}
        assert T.local_copy(str(src), str(dst), files, link=False) == []
        assert (dst / "report").read_text() == "new" and not (dst / "report").is_symlink()
        assert alias.read_text() == "old"
        fixture.passed("a normal target leaf link is not skipped; copying replaces it and leaves the referenced file unchanged")

        (src / "group").mkdir()
        (src / "group" / "note").write_text("fixture note")
        ordinary = dst / "ordinary"
        ordinary.mkdir()
        (dst / "group").symlink_to(ordinary)
        n = src / "group" / "note"
        files = {"group/note": (n.stat().st_size, n.stat().st_mtime_ns, 0o600)}
        assert T.local_copy(str(src), str(dst), files, link=False) == ["group/note"]
        assert not (ordinary / "note").exists()
        (dst / "group").unlink()
        (dst / "group").mkdir()
        assert not T.local_copy(str(src), str(dst), files, link=False)
        assert (dst / "group" / "note").read_text() == "fixture note"
        fixture.passed("a real target subdirectory remains writable; a directory alias is neither followed nor changed")


def identity(tmp):
    wd = Path(tmp) / "identity"
    wd.mkdir()

    def state(**changes):
        row = dict(host=os.uname().nodename, boot=Path(proto.BOOT_ID).read_text().strip(),
                   pid=os.getpid(), start="invalid")
        row.update(changes)
        (wd / "launch.json").write_text(json.dumps(row))
        return T.transfer_state(subprocess.check_output(["bash", "-c", T.status_cmd(str(wd))], text=True))[0]

    assert state() == "dead"
    assert state(host="a-different-login-node") == state(boot="another-boot") == state(start=None) == "unknown"
    (wd / "done.json").write_text(json.dumps({"ok": True}))
    assert state(host="a-different-login-node") == "done"
    fixture.passed("PID reuse is terminal only for the same host and boot, peers can read a durable result")


def main():
    target_type()
    leaf_links()
    with tempfile.TemporaryDirectory(prefix="taskq-local-paths-") as tmp:
        identity(tmp)
        independent_staging(tmp)
        root = Path(tmp) / "build team's 结果"
        m = SimpleNamespace(machine=lambda _: {"root": str(root)})
        sibling = root / "tmp" / "keep-me"
        sibling.mkdir(parents=True)
        record = sibling / "note.txt"
        record.write_text("unrelated fixture data")
        serve = SimpleNamespace(ensure=lambda: None, poll=lambda: None, moved=0, last=time.time(), progress=T.Progress("fixture", False, 13))
        fault = ""
        starts = []
        observed = []

        def ssh(name, cmd, check=True, input=None, timeout=5):
            if input is not None:
                starts.append(cmd)
                if fault == "setup":
                    input = json.dumps([None, {}, ""])
            r = subprocess.run(["bash", "-c", cmd], input=input, capture_output=True,
                               text=True, env=dict(os.environ, HOME=tmp), timeout=timeout)
            if r.returncode and check:
                raise RuntimeError(r.stderr)
            if fault == "lost" and input is not None:
                raise RuntimeError("fixture lost launch reply")
            text = "ordinary login banner\n" + r.stdout
            if T.STATUS_MARK in text:
                observed.append(T.transfer_state(text)[0])
                if observed[-1] == "run":
                    for current in sibling.parent.iterdir():
                        if current != sibling and (current / "worker").exists():
                            launch = json.loads((current / "launch.json").read_text())
                            assert launch["pid"] == int((current / "worker").read_text())
                            (current / "fixture-go").touch()
            if fault == "replaced" and "results.jsonl" in cmd:
                wd, = (d for d in sibling.parent.iterdir() if d != sibling)
                wd.rename(root / "moved")
                wd.mkdir()
                (wd / "note").write_text("other owner")
            return text

        with (patch.object(T, "peer", ssh), patch.object(T, "machines", return_value=m),
              patch.object(T, "_SOURCE", SOURCE), patch.object(T, "POLL", .04),
              patch.object(T, "STALL", 10), patch.object(T, "transfer_event")):
            files = [["report with tab\t and section 分.txt", 10], ["ordinary-file.txt", 3]]
            reply = T.run_remote("fixture", "_fetch", {"files": files}, serve)
            assert reply == {row[0]: "a" * 32 for row in files} and "run" in observed and observed[-1] == "done", (reply, observed)
            assert list(sibling.parent.iterdir()) == [sibling] and record.read_text() == "unrelated fixture data"
            fixture.passed("a normal transfer survives an apostrophe, spaces and Unicode in its root and login banners")
            fault = "lost"
            recovered = T.run_remote("fixture", "_fetch", {"files": files}, serve)
            assert reply == recovered and len(starts) == 2 and list(sibling.parent.iterdir()) == [sibling]
            fixture.passed("a lost launch reply reattaches to the same Python worker without starting another")
            fault = ""
            try:
                T.run_remote("fixture", "_send", {"fail": True}, serve)
            except RuntimeError as e:
                assert "fixture worker stopped" in str(e)
            else:
                raise AssertionError("failed worker cannot publish success")
            assert observed[-1] == "failed" and list(sibling.parent.iterdir()) == [sibling]
            fixture.passed("a failed transfer reports its exit and its log before cleanup")
            fault = "setup"
            try:
                T.run_remote("fixture", "_fetch", {}, serve)
            except RuntimeError as e:
                assert "TypeError" in str(e)
            else:
                raise AssertionError("expected failed pre-launch setup")
            assert list(sibling.parent.iterdir()) == [sibling] and record.read_text() == "unrelated fixture data"
            fixture.passed("failure while staging reclaims only the allocated workdir, not its neighbour")
            fault = "replaced"
            assert T.run_remote("fixture", "_fetch", {"files": files}, serve) == reply
            replacement, = (d for d in sibling.parent.iterdir() if d != sibling)
            assert (replacement / "note").read_text() == "other owner"
            fixture.passed("cleanup refuses a replacement directory even at the original path")
            try:
                T.control_reply(T.CONTROL_MARK + "{}\n" + T.CONTROL_MARK + "{}\n")
            except RuntimeError:
                pass
            else:
                raise AssertionError("duplicate frames must not authorize cleanup")
            fixture.passed("ambiguous framing does not produce a verified control result")
            for invalid in ([["not-planned", "="]], [["ordinary-file.txt", "="], ["ordinary-file.txt", "="]]):
                try:
                    T.receipt_rows(invalid, files)
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("unexpected or repeated transfer acknowledgement")
            assert T.receipt_rows([["ordinary-file.txt", "="]], files) == {"ordinary-file.txt": "="}
            try:
                T.receipt_rows([["ordinary-file.txt", "="]], files, allow_skip=False)
            except RuntimeError:
                pass
            else:
                raise AssertionError("a forced transfer cannot silently skip files")
            fixture.passed("structured receipts round-trip exact names and reject unknown or repeated acknowledgements")


if __name__ == "__main__":
    main()

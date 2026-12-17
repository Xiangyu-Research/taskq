#!/usr/bin/env python3
"""Exercise quoted remote workdir operations via a local bash double, no network."""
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

SOURCE = r"""import json, pathlib, sys, time
print('at fixture: upload', flush=True)
end = time.monotonic() + 5
while not pathlib.Path('fixture-go').exists() and time.monotonic() < end:
    time.sleep(.03)
plan=json.loads(pathlib.Path(sys.argv[2]).read_text())
name='results.v2.jsonl' if plan.get('receipt_format') == 2 else 'results.tsv'
pathlib.Path(name).write_text(''.join(json.dumps([item[0], 'a' * 32]) + '\n' for item in plan['files']))
"""


def independent_staging(tmp):
    root = Path(tmp)
    dest = root / "existing.txt"
    dest.write_text("old")
    item = {"files": {dest.name: [6, 0, 0o600]}, "dst": str(root), "pid": os.getpid()}
    first = T.Served(str(root / "first-fixture.json"), item)
    other = T.Served(str(root / "other-fixture.json"), item)
    a, b = Path(first.part_of(dest.name)), Path(other.part_of(dest.name))
    assert a != b and a.parent == b.parent == root
    a.write_text("unused")
    b.write_text("result")
    first.clear_parts()
    assert not a.exists() and b.read_text() == "result" and dest.read_text() == "old"
    T.settle(b, dest, 0o600, 0)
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


def regular_aliases():
    with tempfile.TemporaryDirectory(prefix="tunnel-aliases-") as tmp:
        root = Path(tmp)
        orig = root / "original"
        orig.write_text("words")
        st = orig.stat()
        args = [["new/alias", "original", 5, st.st_mtime_ns]]
        ns = {}
        # Exercise the exact source sent to the remote helper, with no SSH involved.
        exec(T.remote_source(T.copy_aliases), ns)
        assert ns["copy_aliases"](str(root), args, 1) == []
        copied = root / "new" / "alias"
        assert copied.read_text() == "words" and copied.stat().st_ino != st.st_ino
        (root / "sibling").mkdir()
        (root / "shortcut").symlink_to(root / "sibling")
        bad = ns["copy_aliases"](str(root), [["shortcut/alias", "original", 5, st.st_mtime_ns]], 1)
        assert bad == ["shortcut/alias"] and not (root / "sibling" / "alias").exists()
        fixture.passed("the generated alias helper keeps independent copies and refuses a directory alias")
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


def main():
    target_type()
    regular_aliases()
    with tempfile.TemporaryDirectory(prefix="taskq-local-paths-") as tmp:
        independent_staging(tmp)
        root = Path(tmp) / "build team's 结果"
        m = SimpleNamespace(machine=lambda _: {"root": str(root)})
        sibling = root / "tmp" / "keep-me"
        sibling.mkdir(parents=True)
        record = sibling / "note.txt"
        record.write_text("unrelated fixture data")
        serve = SimpleNamespace(ensure=lambda: None, poll=lambda: None, moved=0, last=time.time())
        fail_setup = [False]
        observed = []

        def ssh(name, cmd, check=True, input=None, timeout=5):
            if fail_setup[0] and cmd.startswith("cat > ") and "plan.json" in cmd:
                raise RuntimeError("fixture stopped before launch")
            r = subprocess.run(["bash", "-c", cmd], input=input, capture_output=True,
                               text=True, env=dict(os.environ, HOME=tmp), timeout=timeout)
            if r.returncode and check:
                raise RuntimeError(r.stderr)
            text = "ordinary login banner\n" + r.stdout
            if T.STATUS_MARK in text:
                observed.append(T.transfer_state(text)[0])
                if observed[-1] == "run":
                    for current in sibling.parent.iterdir():
                        if current != sibling:
                            (current / "fixture-go").touch()
            return text

        with (patch.object(T, "ssh", ssh), patch.object(T, "machines", return_value=m),
              patch.object(T, "_SOURCE", SOURCE), patch.object(T, "POLL", .04), patch.object(T, "transfer_event")):
            files = [["report with tab\t and section 分.txt", 10], ["ordinary-file.txt", 3]]
            reply = T.run_remote("fixture", "_fetch", {"files": files}, serve, 13)
            assert reply == {row[0]: "a" * 32 for row in files} and "run" in observed and observed[-1] == "done", (reply, observed)
            assert list(sibling.parent.iterdir()) == [sibling] and record.read_text() == "unrelated fixture data"
            fixture.passed("a normal transfer survives an apostrophe, spaces and Unicode in its root and login banners")
            fail_setup[0] = True
            try:
                T.run_remote("fixture", "_fetch", {}, serve, 10)
            except RuntimeError as e:
                assert "fixture stopped" in str(e)
            else:
                raise AssertionError("expected failed pre-launch setup")
            assert list(sibling.parent.iterdir()) == [sibling] and record.read_text() == "unrelated fixture data"
            fixture.passed("failure while staging reclaims only the allocated workdir, not its neighbour")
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
            fixture.passed("structured receipts round-trip exact names and reject unknown or repeated acknowledgements")


if __name__ == "__main__":
    main()

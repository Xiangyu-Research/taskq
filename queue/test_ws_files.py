"""Validate workspace inputs and symlink traversal independently of mount publication."""
import os
from unittest import TestCase

from testdata import fixture
fixture.use()
import ws_files as W  # noqa: E402

ok = fixture.passed
raises = TestCase().assertRaisesRegex


def test_scan(tmp):
    ws = os.path.join(tmp, "scan_ws")
    for rel in ("a.txt", "sub/b.txt", "sub/.taskq/c.txt", ".taskq/done/1", ".taskq/sent.json"):
        os.makedirs(os.path.dirname(os.path.join(ws, rel)), exist_ok=True)
        open(os.path.join(ws, rel), "w").write(rel)
    got = W.scan(ws)
    assert sorted(got) == ["a.txt", "sub/.taskq/c.txt", "sub/b.txt"] and got["a.txt"][0] == 5, got
    ok("scan: every file but the top-level .taskq dir (a nested one is the task's)")
    ds = os.path.join(tmp, "scan_ds")
    for rel in ("x.txt", "d/y.txt"):
        os.makedirs(os.path.dirname(os.path.join(ds, rel)), exist_ok=True)
        open(os.path.join(ds, rel), "w").write(rel)
    os.symlink(os.path.join(ds, "x.txt"), os.path.join(ws, "sub", "l.txt"))
    os.symlink("../scan_ds", os.path.join(ws, "dirlink"))
    links = {}
    got = W.scan(ws, links)
    assert sorted(got) == ["a.txt", "sub/.taskq/c.txt", "sub/b.txt"] and links == {"sub/l.txt": os.path.join(ds, "x.txt"), "dirlink": ds}, (got, links)
    ok("scan: links to a file or dir outside are listed with their real targets, not as files")

    def refused(target, word):
        p = os.path.join(ws, "bad")
        os.symlink(target, p)
        try:
            W.scan(ws)
            raise AssertionError(f"a link to {target} should be refused")
        except W.Unsent as e:
            assert "bad" in str(e) and word in str(e), e
        finally:
            os.remove(p)
    for target in ("a.txt", "sub"):
        os.symlink(target, os.path.join(ws, "latest"))
        W.scan(ws, links)
        assert links["latest"] == os.path.join(ws, target)
        os.remove(os.path.join(ws, "latest"))
    refused(".taskq/done", ".taskq")
    refused(".", "holds the workspace")
    refused("nowhere", "does not exist")
    refused(tmp, "holds the workspace")
    os.makedirs(os.path.join(tmp, ".hid", "k"), exist_ok=True)
    refused(os.path.join(tmp, ".hid", "k"), "hidden path")
    with raises(W.Unsent, "no workspace dir"):
        W.scan(os.path.join(tmp, "none"))
    ok("scan: a link to .taskq, to a dir holding the workspace, to a hidden path, or dangling is refused with the way out; a missing workspace dir too")
    os.symlink("../x.txt", os.path.join(ds, "d", "again.txt"))
    os.symlink("..", os.path.join(ds, "d", "up"))
    with raises(W.Unsent, "loop"):
        W.tree(ds)
    os.remove(os.path.join(ds, "d", "up"))
    assert W.tree(ds) == [("d/again.txt", os.path.join(ds, "x.txt")), ("d/y.txt", os.path.join(ds, "d/y.txt")), ("x.txt", os.path.join(ds, "x.txt"))]
    os.symlink("gone.txt", os.path.join(ds, "dangle"))
    with raises(W.Unsent, "does not exist"):
        W.tree(ds)
    ok("tree (a linked dir): every file, links followed to their real files; a loop or a dangling link inside is refused")


test_scan(fixture.tmpdir())

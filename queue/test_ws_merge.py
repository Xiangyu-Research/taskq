#!/usr/bin/env python3
"""Tests for a workspace copy coming back (queue/ws_merge.py, site_ops pull for a workspace step): the merge rules, the scan of what is
sent, and the pull run as the store runs it, with the test machine table's local hub entry playing the executor; a pull cut off after
some files moved is not done and the next one finishes with the marker last.
    python3 queue/test_ws_merge.py
"""
import json
import os
import shutil
import subprocess
import sys
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
import cfg as _cfg  # noqa: E402
import proto as P  # noqa: E402
import spec as S  # noqa: E402
import site_ops as SO  # noqa: E402
import ws as WS  # noqa: E402
import ws_merge as W  # noqa: E402

REPO = _cfg.REPO
SITE_OPS = os.path.join(HERE, "site_ops.py")
F = [10, 5 * 10 ** 9]


ok = fixture.passed
raises = TestCase().assertRaisesRegex


def test_plan():
    g = [11, 5 * 10 ** 9]
    h = [10, 9 * 10 ** 9]
    sub = [10, 5 * 10 ** 9 + 999]
    sent = dict(same=F, devchg=F, both=F, gone=F, gonechg=F, gonegone=F, localdel=F, delchg=F, bothsame=F)
    dev = dict(same=sub, devchg=g, both=g, new=g, bothnew=g, bothnewsame=g, localdel=g, bothsame=h, link="same")
    local = dict(same=F, devchg=F, both=h, gone=F, gonechg=g, bothnew=h, bothnewsame=g, bothsame=h, extra=F, delchg=None)
    p = W.plan(sent, dev, local)
    assert p == dict(take=["devchg", "link", "new"], both=["both", "bothnew", "localdel"], gone=["gone"]), p
    ok("plan: unchanged over there (mtime to the whole second) or already the same here -> nothing; changed or new over there and "
       "as sent here (or absent and never sent) -> taken; changed on both sides (also both added, deleted here) -> both; sent and "
       "gone over there: deleted here only when unchanged here; local-only files untouched")
    assert W.plan(dict(a=F), dict(a="b"), dict(a=F)) == dict(take=["a"], both=[], gone=[])
    assert W.plan({}, dict(a="b"), dict(a="b")) == dict(take=[], both=[], gone=[])
    assert W.plan({}, dict(a="b"), dict(a="c")) == dict(take=[], both=["a"], gone=[])
    ok("plan: links are entries too (a file replaced by a link; the same link already here; another link here)")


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


class Rig:
    """A store data dir D, the executor's data dir X (the test machine table's local hub entry under a temp HOME), a workspace dir ws
    (inside D or elsewhere) and its copy at X/<out>."""

    def __init__(self, tmp, name, inside):
        import mtab as M
        self.M = M
        self.tmp = tmp
        self.home = os.path.join(tmp, name, "home")
        self.X = os.path.join(self.home, M.machine(M.hub())["root"].replace("~/", ""), "data")
        self.D = os.path.join(tmp, name, "store")
        self.ws = os.path.join(self.D, "proj", "w1") if inside else os.path.join(tmp, name, "elsewhere", "w1")
        os.makedirs(self.ws)
        os.makedirs(self.X)
        self.ws = os.path.realpath(self.ws)
        steps = [dict(cmd=["true"], env=["base"], device="cpu")]
        self.sp = S.resolve("ws", WS.params_for(self.ws, 1, steps, self.D))
        self.out = self.sp["out"]
        assert self.out.startswith(P.ABS + "/") != inside, self.out
        self.copy = os.path.join(self.X, self.out)

    def put(self, top, rel, text, t=None):
        p = os.path.join(top, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            f.write(text)
        if t is not None:
            os.utime(p, (t, t))
        return [rel, os.path.getsize(p), os.stat(p).st_mtime_ns]

    def send(self, files):
        """Workspace files {rel: text} -> the same in the copy (same size and mtime), and the sent list."""
        sent = []
        for rel, text in files.items():
            sent.append(self.put(self.ws, rel, text, 1_000_000))
            self.put(self.copy, rel, text, 1_000_000)
        W.write_sent(self.ws, 1, self.M.hub(), sent)

    def listing(self):
        o = S.outputs(self.sp)
        with patch.object(SO, "root", return_value=os.path.dirname(self.X)):
            got = SO.op_list(dict(o, key=self.sp["key"]))
        assert got["workspace"] and not got["bad"]
        return got["items"], got["links"]

    def pull(self, items=None, links=None, env=None, token=None):
        it, ln = self.listing()
        r = subprocess.run([sys.executable, SITE_OPS, "pull"], capture_output=True, text=True, cwd=REPO, timeout=120,
                           env=dict(os.environ, TASKQ_ROOT=os.path.join(self.tmp, "pull_root"), HOME=self.home, **(env or {})),
                           input=json.dumps(dict(data=self.D, frm=self.M.hub(), spec=self.sp, items=it if items is None else items,
                                                 links=ln if links is None else links, token=token)))
        return r.returncode, S.json_in(r.stdout), r.stderr

    def pull_during(self, edit):
        """Copy the actual listed files, then change workspace state before the store commits."""
        items, links = self.listing()

        def pull(frm, src, dest, todo):
            for rel, *_ in todo:
                p = os.path.join(dest, rel)
                os.makedirs(os.path.dirname(p), exist_ok=True)
                shutil.copy2(os.path.join(self.copy, rel), p)
            edit()
            return []

        args = dict(items=items, links=links, frm=self.M.hub())
        with patch.object(SO, "root", return_value=self.tmp), patch.object(SO, "reach", return_value=self.tmp):
            return SO.pull_ws(args, self.D, self.sp, S, SimpleNamespace(pull=pull))

    def text(self, rel):
        with open(os.path.join(self.ws, rel)) as f:
            return f.read()

    def files(self):
        return sorted(os.path.relpath(os.path.join(dp, f), self.ws) for dp, _, fs in os.walk(self.ws) for f in fs)


def test_pull(tmp, inside):
    where = "inside the store data dir" if inside else f"outside it ({P.ABS}/...)"
    g = Rig(tmp, "in" if inside else "out", inside)
    g.send({"keep.txt": "k", "devchg.txt": "d0", "both.txt": "b0", "gone.txt": "g", "gonechg.txt": "c0", "sub/old.txt": "o"})
    rc, res, err = g.pull()
    assert rc and "no done marker" in err and not os.path.exists(os.path.join(g.ws, ".taskq", "done")), err[-300:]
    ok(f"pull ({where}): the copy over there without its done marker is not taken")
    g.put(g.copy, "devchg.txt", "d1-new")
    g.put(g.copy, "both.txt", "b1-dev")
    g.put(g.copy, "new.txt", "n")
    g.put(g.copy, "bothnew.txt", "bn-dev")
    g.put(g.copy, ".taskq/mine.txt", "task's own")
    os.remove(os.path.join(g.copy, "gone.txt"))
    os.remove(os.path.join(g.copy, "gonechg.txt"))
    shutil.rmtree(os.path.join(g.copy, "sub"))
    os.symlink("keep.txt", os.path.join(g.copy, "lk.txt"))
    g.put(g.copy, ".taskq/done/1", "")
    g.put(g.ws, "both.txt", "b1-local-edit")
    g.put(g.ws, "bothnew.txt", "bn-local")
    g.put(g.ws, "gonechg.txt", "c1-local")
    g.put(g.ws, "localonly.txt", "l")
    g.put(g.ws, ".taskq/done/0", "")
    log = P.safe(g.sp["key"]) + P.SAFE + "j1_" + P.LOG_PART + "1.log"
    g.put(os.path.join(g.X, P.TASK_LOGS), log, "the log")
    rc, res, err = g.pull()
    assert rc == 0, err[-500:]
    fr = P.WS_FROM + g.M.hub()
    assert res == dict(files=3, links=1, deleted=["gone.txt", "sub/old.txt"], conflicts=[["both.txt", "both.txt" + fr], ["bothnew.txt", "bothnew.txt" + fr]]), res
    assert g.text("devchg.txt") == "d1-new" and g.text("new.txt") == "n" and g.text(".taskq/mine.txt") == "task's own" and g.text("keep.txt") == "k"
    assert g.text("both.txt") == "b1-local-edit" and g.text("both.txt" + fr) == "b1-dev"
    assert g.text("bothnew.txt") == "bn-local" and g.text("bothnew.txt" + fr) == "bn-dev"
    assert g.text("gonechg.txt") == "c1-local" and g.text("localonly.txt") == "l" and not os.path.exists(os.path.join(g.ws, "gone.txt"))
    assert not os.path.exists(os.path.join(g.ws, "sub")), "a dir the task emptied goes"
    assert os.readlink(os.path.join(g.ws, "lk.txt")) == "keep.txt"
    assert os.stat(os.path.join(g.ws, "devchg.txt")).st_mtime_ns == os.stat(os.path.join(g.copy, "devchg.txt")).st_mtime_ns
    assert os.path.exists(os.path.join(g.ws, ".taskq", "done", "1")) and os.path.exists(os.path.join(g.ws, ".taskq", "done", "0"))
    assert not os.path.exists(os.path.join(g.ws, P.WS_SENT)) and not os.path.exists(os.path.join(g.ws, P.WS_IN))
    for d in (os.path.join(g.D, P.TASK_LOGS), os.path.join(g.ws, P.WS_LOGS)):
        assert open(os.path.join(d, log)).read() == "the log", d
    ok(f"pull ({where}): changed over there -> taken (its mtime kept); changed on both sides -> the workspace's stays, the executor's "
       "beside it as .from-<executor>, reported; gone over there -> deleted here unless changed here (emptied dirs go); local-only files "
       "and taskq's own files untouched; a link within the copy comes back as a relative link; part logs in the store's log dir and "
       "the workspace's; done marker written, sent list and inbox gone")

    W.write_sent(g.ws, 1, g.M.hub(), [["keep.txt", 1, 1_000_000 * 10 ** 9]])
    it, ln = g.listing()
    rc, res, err = g.pull(links=ln + [[os.path.join(g.out, "outside"), "other/x"]])
    assert rc and "points outside it" in err, err[-300:]
    rc, res, err = g.pull(items=it + [["other/x.txt", 1, 0]])
    assert rc and "not in its workspace copy" in err, err[-300:]
    os.remove(os.path.join(g.ws, P.WS_SENT))
    rc, res, err = g.pull()
    assert rc and "no " + P.WS_SENT in err, err[-300:]
    ok(f"pull ({where}): a link out of the copy, a listed path outside the copy, or no sent list -> refused")


def test_pull_links(tmp):
    g = Rig(tmp, "links", True)
    g.send({"keep.txt": "k", "sub/x.txt": "x"})
    shared = os.path.join(g.X, "shared", "ds")
    os.makedirs(shared)
    open(os.path.join(shared, "a.txt"), "w").write("a")
    os.makedirs(os.path.join(g.copy, "in"))
    os.symlink(os.path.relpath(shared, os.path.join(g.copy, "in")), os.path.join(g.copy, "in", "ds"))
    os.makedirs(os.path.join(g.ws, "in"))
    os.symlink("/somewhere/else/ds", os.path.join(g.ws, "in", "ds"))
    sent = W.read_sent(g.ws)
    W.write_sent(g.ws, 1, g.M.hub(), sent["files"], [["in/ds", "shared/ds"]])
    g.put(g.copy, "keep.txt", "k2")
    g.put(g.copy, ".taskq/done/1", "")
    it, ln = g.listing()
    assert [os.path.relpath(r, g.out) for r, _ in ln] == ["in/ds"], ln
    rc, res, err = g.pull(items=it + [[os.path.join(g.out, "in", "ds", "new.txt"), 1, 0]])
    assert rc and "came back where a link was sent" in err, err[-300:]
    os.remove(os.path.join(g.ws, "sub", "x.txt"))
    os.rmdir(os.path.join(g.ws, "sub"))
    os.symlink(shared, os.path.join(g.ws, "sub"))
    g.put(g.copy, "sub/x.txt", "x2")
    rc, res, err = g.pull()
    assert rc and "through the link sub" in err and open(os.path.join(shared, "a.txt")).read() == "a", err[-300:]
    assert not os.path.exists(os.path.join(shared, "x.txt")), "nothing written through the local link"
    os.remove(os.path.join(g.ws, "sub"))
    g.put(g.ws, "sub/x.txt", "x", 1_000_000)
    rc, res, err = g.pull()
    assert rc == 0 and res["links"] == 0 and not res["conflicts"], (res, err[-300:])
    assert os.readlink(os.path.join(g.ws, "in", "ds")) == "/somewhere/else/ds" and g.text("keep.txt") == "k2" and g.text("sub/x.txt") == "x2"
    ok("pull with links sent: the links stay as they are here (not taken, not conflicts); a file back where a link was sent, or one "
       "to write through a link in the workspace dir -> refused before anything is written")


def test_workspace_files(tmp):
    g = Rig(tmp, "user_tmp", True)
    g.send({"same.tmp": "keep", "edit.tmp": "old", "gone.tmp": "old"})
    g.put(g.copy, "edit.tmp", "changed")
    os.remove(os.path.join(g.copy, "gone.tmp"))
    g.put(g.copy, WS.done_rel(1), "")
    rc, res, err = g.pull()
    assert not rc and res["deleted"] == ["gone.tmp"] and g.text("same.tmp") == "keep" and g.text("edit.tmp") == "changed", err
    ok("list and pull: a workspace's .tmp files are merged like all other user files")


def test_fetch_edits(tmp):
    g = Rig(tmp, "edits", True)
    g.send({"out": "old", "remove": "old", "rename": "old"})
    g.put(g.copy, "out", "result")
    g.put(g.copy, "rename", "another result")
    os.remove(os.path.join(g.copy, "remove"))
    g.put(g.copy, WS.done_rel(1), "")

    def edit():
        g.put(g.ws, "out", "saved")
        g.put(g.ws, "remove", "saved")
        os.rename(os.path.join(g.ws, "rename"), os.path.join(g.ws, "moved"))

    with raises(SO.Bad, "changed"):
        g.pull_during(edit)
    assert g.text("out") == g.text("remove") == "saved" and g.text("moved") == "old"
    assert g.text(os.path.join(P.WS_IN, "out")) == "result" and WS.done_rel(1) not in g.files()
    side = W.beside("out", g.M.hub())
    g.put(g.ws, side, "previous conflict")
    rc, _, err = g.pull()
    assert rc and "already exists" in err and g.text(side) == "previous conflict", err
    os.rename(os.path.join(g.ws, side), os.path.join(g.ws, "saved"))
    rc, res, err = g.pull()
    assert not rc and len(res["conflicts"]) == 2 and g.text(side) == "result" and "rename" not in g.files(), err
    assert g.text("out") == g.text("remove") == "saved" and g.text("moved") == "old"
    ok("save, rename and edit a deletion during transfer: retry uses the cached files, keeps local edits and protects a prior conflict")


def test_conflict_destination_checks(tmp):
    g = Rig(tmp, "collision", True)
    side = W.beside("result", g.M.hub())
    g.send({"result": "old", side: "remote"})
    os.rename(os.path.join(g.copy, side), os.path.join(g.copy, "result"))
    g.put(g.ws, "result", "my edit")
    g.put(g.copy, WS.done_rel(1), "")
    rc, _, err = g.pull()
    assert rc and "overlap" in err and g.text(side) == "remote" and WS.done_rel(1) not in g.files(), err
    ok("a conflict landing path cannot also be a planned removal")

    h = Rig(tmp, "edit-recovered", True)
    h.send({"replayed": "old", "another": "old"})
    h.put(h.copy, "replayed", "remote change", 1_000_010)
    h.put(h.ws, "replayed", "remote change", 1_000_010)
    h.put(h.copy, "another", "new", 1_000_010)
    h.put(h.copy, WS.done_rel(1), "")
    with raises(SO.Bad, "changed"):
        h.pull_during(lambda: os.unlink(os.path.join(h.ws, "replayed")))
    assert h.text("another") == "old" and WS.done_rel(1) not in h.files()
    ok("a previously applied result changed during another transfer cannot certify completion")

    k = Rig(tmp, "collision-bytes", True)
    k.send({"result": "start"})
    k.put(k.ws, "result", "local")
    k.put(k.copy, "result", "right", 1_000_050)
    side = W.beside("result", k.M.hub())
    k.put(k.ws, side, "wrong", 1_000_050)  # same size and mtime, different bytes
    os.symlink("result", os.path.join(k.copy, "latest"))
    k.put(k.copy, WS.done_rel(1), "")
    rc, _, err = k.pull()
    assert rc and "already exists" in err and k.text(side) == "wrong" and WS.done_rel(1) not in k.files(), err
    k.put(k.ws, side, "right", 1_000_050)
    rc, result, err = k.pull()
    assert rc == 0 and result["conflicts"] and k.text("latest") == "right" and k.text("result") == "local", err
    ok("conflict replay verifies actual bytes and new result links follow the preserved executor version")


def test_shape(tmp):
    g = Rig(tmp, "reshape", True)
    g.send({"oldfile": "old", "dir/sub/a": "1", "dir/b": "2", "unchanged": "saved"})
    os.remove(os.path.join(g.copy, "oldfile"))
    g.put(g.copy, "oldfile/sub/new", "new nested")
    shutil.rmtree(os.path.join(g.copy, "dir"))
    g.put(g.copy, "dir", "new flat")
    g.put(g.copy, WS.done_rel(1), "")
    g.put(g.ws, "dir/local", "keep")
    rc, _, err = g.pull()
    assert rc and "would be lost" in err and WS.done_rel(1) not in g.files(), err
    assert g.text("oldfile") == "old" and g.text("dir/sub/a") == "1" and g.text("dir/local") == "keep"
    os.remove(os.path.join(g.ws, "dir/local"))
    rc, res, err = g.pull()
    assert not rc and not res["conflicts"] and WS.done_rel(1) in g.files(), (res, err)
    assert g.text("dir") == "new flat" and g.text("oldfile/sub/new") == "new nested"
    assert g.text("unchanged") == "saved"
    ok("file ↔ directory changes apply in dependency order, preserving local-only children and withholding done on conflict")


def test_changed_instance(tmp):
    g = Rig(tmp, "instance", True)
    g.send({"code": "old"})
    g.put(g.copy, "code", "new result")
    g.put(g.copy, WS.done_rel(1), "")
    with raises(SO.Bad, "changed") as exc:
        g.pull_during(lambda: W.write_sent(g.ws, 2, g.M.hub(), []))
    assert P.WS_SENT in str(exc.exception), exc.exception
    assert g.text("code") == "old" and W.read_sent(g.ws)["step"] == 2 and WS.done_rel(1) not in g.files()
    key = g.sp["key"]
    os.remove(os.path.join(g.copy, WS.done_rel(1)))
    for tasks in ([], [dict(key=key, state=P.S_FREE, added=2)]):
        r, n, mt = g.put(os.path.join(g.copy, P.WS_IN), "code", "patch")
        old = W.entry(os.path.join(g.copy, r), g.copy)
        with patch.object(SO, "root", return_value=os.path.dirname(g.X)), patch.object(SO, "local_status", return_value=dict(tasks=tasks)):
            result = SO.op_ws_patch(dict(apply=True, added=1, key=key, out=g.out, files=[[r, n, mt, old]]))
        assert result["refused"] and open(os.path.join(g.copy, r)).read() == "new result", result
    ok("pull checks the sent record again; patch refuses a step removed or queued again with the same key")
    with patch.object(SO, "root", return_value=os.path.dirname(g.X)), patch.object(SO, "local_status", return_value=dict(tasks=tasks)):
        args = dict(apply=True, added=2, key=key, out=g.out, files=[[r, n, mt, old]])
        first = SO.op_ws_patch(args)
        assert first["moved"] == [r] and not os.path.exists(os.path.join(g.copy, P.WS_IN))
        assert SO.op_ws_patch(args) == first
        assert open(os.path.join(g.copy, r)).read() == "patch"
    ok("patch acknowledges a repeated apply after a lost receipt and preserves a new instance's inbox")


def test_fetch(tmp):
    g = Rig(tmp, "retry", True)
    inbox = os.path.join(g.ws, P.WS_IN)
    _, n, mt = g.put(inbox, "ok", "cached", 1000)
    g.put(inbox, "gone", "invalid")
    g.put(g.X, "outside", "untouched")
    os.symlink(g.X, os.path.join(inbox, "sub"))
    remote = Mock()
    remote.pull.return_value = []
    try:
        SO.fetch(remote, "site", "data", inbox, {"ok": [n, mt + 1], "sub/file": F})
        raise AssertionError("an incomplete transfer was accepted")
    except SO.Bad as e:
        assert "sub/file" in str(e), e
    remote.pull.assert_called_once_with("site", "data", inbox, [("sub/file", *F)])
    assert os.listdir(inbox) == ["ok"]
    shutil.rmtree(inbox)
    os.symlink(g.X, inbox)
    with raises(SO.Bad, "inbox"):
        SO.fetch(remote, "site", "data", inbox, {})
    assert os.listdir(g.X) == ["outside"]
    ok("partial fetch reuses only matching files and never follows a stale inbox link")


HOOK = '''import os, sys
_n = int(os.environ.get("WS_TEST_STOP_AFTER") or 0)
if _n and sys.argv and sys.argv[0].endswith("site_ops.py"):
    _rep, _c = os.replace, [0]
    def _r(a, b, *k, **kw):
        if "/.taskq/in/" in a and "/.taskq/in/" not in b:
            _c[0] += 1
            if _c[0] > _n:
                raise OSError("stopped for the test")
        _rep(a, b, *k, **kw)
        with open(os.environ["WS_TEST_ORDER"], "a") as f:
            f.write(b + "\\n")
    os.replace = _r
'''


def test_pull_receipt(tmp):
    g = Rig(tmp, "receipt", True)
    g.send({"both.txt": "start"})
    g.put(g.ws, "both.txt", "kept here")
    g.put(g.copy, "both.txt", "changed there")
    g.put(g.copy, ".taskq/done/1", "")
    marker = os.path.join(g.ws, ".taskq/done/1")
    sent = W.read_sent(g.ws)
    rc, first, err = g.pull(token="claim-before-ack")
    assert rc == 0 and first["conflicts"], err
    emitted = os.stat(marker).st_ino, os.stat(marker).st_mtime_ns
    # Match the crash window between durable receipt and retiring the sent record.
    W.write_sent(g.ws, sent["step"], sent["to"], sent["files"], sent["links"])
    rc, replay, err = g.pull(token="claim-before-ack")
    assert W.read_sent(g.ws) is None
    assert rc == 0 and replay == first and emitted == (os.stat(marker).st_ino, os.stat(marker).st_mtime_ns), err
    rc, _, err = g.pull(token="later-claim")
    assert rc and "cannot merge it back" in err, err
    os.remove(marker)
    rc, _, err = g.pull(token="claim-before-ack")
    assert rc and "cannot merge it back" in err, err
    ok("a lost workspace-pull response replays its original conflict receipt only for the same intact claim")


def test_replay_writeback(tmp):
    ws = os.path.join(tmp, "replay")
    inbox = os.path.join(tmp, "replay.in")
    fixture.write(os.path.join(ws, "left/done.dat"), "new")
    fixture.write(os.path.join(inbox, "right/next.dat"), "later")
    left = W.entry(os.path.join(ws, "left/done.dat"), ws)
    right = W.entry(os.path.join(inbox, "right/next.dat"), inbox)
    before = {"left/done.dat": [1, 0], "remove/previous.dat": [1, 0]}
    dev = {"left/done.dat": left, "right/next.dat": right}
    local = {"left/done.dat": left, "right/next.dat": None}
    p = W.plan(before, dev, local)
    assert p["take"] == ["right/next.dat"] and not p["gone"]
    with patch.object(W.C, "fsync_paths", wraps=W.C.fsync_paths) as sync:
        W.apply(ws, inbox, p, dev, "site-res", local, done=["finish"], sent=before)
        synced = [items.args[0] for items in sync.call_args_list]
    assert {os.path.join(ws, "left", "done.dat"), os.path.join(ws, "right", "next.dat")} <= set(synced[0]), synced
    assert {os.path.join(ws, name) for name in ("left", "right", "remove")} <= set(synced[1]), synced
    assert os.path.isfile(os.path.join(ws, "finish"))
    ok("workspace replay flushes completed subtrees and previous removals before publishing")


def test_halfway(tmp):
    g = Rig(tmp, "half", True)
    g.send({f"f{i}.txt": "old" for i in range(4)})
    for i in range(4):
        g.put(g.copy, f"f{i}.txt", f"new{i}")
    os.remove(os.path.join(g.ws, P.WS_SENT))
    W.write_sent(g.ws, 1, g.M.hub(), [[f"f{i}.txt", 3, 1_000_000 * 10 ** 9] for i in range(4)] + [["d.txt", 1, 1_000_000 * 10 ** 9]])
    g.put(g.ws, "d.txt", "x", 1_000_000)
    g.put(g.copy, ".taskq/done/1", "")
    hook = os.path.join(tmp, "hook")
    os.makedirs(hook)
    with open(os.path.join(hook, "sitecustomize.py"), "w") as f:
        f.write(HOOK)
    order = os.path.join(tmp, "order.txt")
    env = dict(PYTHONPATH=hook, WS_TEST_STOP_AFTER="2", WS_TEST_ORDER=order)
    rc, res, err = g.pull(env=env)
    assert rc and "stopped for the test" in err, err[-300:]
    assert sorted(g.text(f"f{i}.txt") for i in range(4)) == ["new0", "new1", "old", "old"]
    assert not os.path.exists(os.path.join(g.ws, ".taskq", "done", "1")) and os.path.exists(os.path.join(g.ws, P.WS_SENT))
    assert S.facts([dict(spec=S.at_store(g.sp))], g.D)[g.sp["key"]]["done"] is False
    ok("copied halfway: a pull cut off after two of four files moved into place -> no done marker, the sent list stays, not done")
    open(order, "w").close()
    rc, res, err = g.pull(env=dict(env, WS_TEST_STOP_AFTER="100"))
    assert rc == 0 and res["files"] == 2 and res["deleted"] == ["d.txt"] and not res["conflicts"], (res, err[-300:])
    assert [g.text(f"f{i}.txt") for i in range(4)] == ["new0", "new1", "new2", "new3"] and not os.path.exists(os.path.join(g.ws, "d.txt"))
    moved = open(order).read().split()
    assert moved[-1] == os.path.join(g.ws, ".taskq", "done", "1"), moved
    assert S.facts([dict(spec=S.at_store(g.sp))], g.D)[g.sp["key"]]["done"] is True
    ok("copied halfway: the next pull takes only the files not yet in place (no conflict with the ones already moved), finishes the "
       "deletions and writes the done marker last")


def main():
    tmp = fixture.tmpdir(prefix="test_ws_merge_")
    try:
        test_plan()
        test_scan(tmp)
        test_pull(tmp, True)
        test_pull(tmp, False)
        test_pull_links(tmp)
        test_workspace_files(tmp)
        test_fetch_edits(tmp)
        test_conflict_destination_checks(tmp)
        test_shape(tmp)
        test_changed_instance(tmp)
        test_fetch(tmp)
        test_pull_receipt(tmp)
        test_replay_writeback(tmp)
        test_halfway(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("all passed")


if __name__ == "__main__":
    main()

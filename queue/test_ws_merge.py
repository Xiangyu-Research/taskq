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

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
import cfg as _cfg  # noqa: E402
import proto as P  # noqa: E402
import spec as S  # noqa: E402
import ws as WS  # noqa: E402
import ws_merge as W  # noqa: E402

REPO = _cfg.REPO
SITE_OPS = os.path.join(HERE, "site_ops.py")
F = [10, 5 * 10 ** 9]


ok = fixture.passed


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
    refused("a.txt", "into the workspace itself")
    refused("sub", "into the workspace itself")
    refused("nowhere", "does not exist")
    refused(tmp, "holds the workspace")
    os.makedirs(os.path.join(tmp, ".hid", "k"), exist_ok=True)
    refused(os.path.join(tmp, ".hid", "k"), "hidden path")
    try:
        W.scan(os.path.join(tmp, "none"))
        raise AssertionError("a missing workspace dir should be refused")
    except W.Unsent as e:
        assert "no workspace dir" in str(e), e
    ok("scan: a link into the workspace, to a dir holding it, to a hidden path, or dangling is refused with the way out; a missing workspace dir too")
    os.symlink("../x.txt", os.path.join(ds, "d", "again.txt"))
    os.symlink("..", os.path.join(ds, "d", "up"))
    try:
        W.tree(ds)
        raise AssertionError("a link loop should be refused")
    except W.Unsent as e:
        assert "loop" in str(e), e
    os.remove(os.path.join(ds, "d", "up"))
    assert W.tree(ds) == [("d/again.txt", os.path.join(ds, "x.txt")), ("d/y.txt", os.path.join(ds, "d/y.txt")), ("x.txt", os.path.join(ds, "x.txt"))]
    os.symlink("gone.txt", os.path.join(ds, "dangle"))
    try:
        W.tree(ds)
        raise AssertionError("a dangling link inside a linked dir should be refused")
    except W.Unsent as e:
        assert "does not exist" in str(e), e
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
        items, links = [], []
        for dp, dns, fs in os.walk(self.copy):
            for n in fs + [d for d in dns if os.path.islink(os.path.join(dp, d))]:
                p = os.path.join(dp, n)
                rel = os.path.relpath(p, self.X)
                if os.path.islink(p):
                    t = os.readlink(p)
                    links.append([rel, os.path.relpath(os.path.normpath(os.path.join(os.path.dirname(p), t)), self.X)])
                else:
                    items.append([rel, os.path.getsize(p), os.stat(p).st_mtime_ns])
        lg = os.path.join(self.X, P.TASK_LOGS)
        for n in sorted(os.listdir(lg)) if os.path.isdir(lg) else []:
            p = os.path.join(lg, n)
            items.append([os.path.relpath(p, self.X), os.path.getsize(p), os.stat(p).st_mtime_ns])
        return items, links

    def pull(self, items=None, links=None, env=None):
        it, ln = self.listing()
        r = subprocess.run([sys.executable, SITE_OPS, "pull"], capture_output=True, text=True, cwd=REPO, timeout=120,
                           env=dict(os.environ, TASKQ_ROOT=os.path.join(self.tmp, "pull_root"), HOME=self.home, **(env or {})),
                           input=json.dumps(dict(data=self.D, frm=self.M.hub(), spec=self.sp, items=it if items is None else items,
                                                 links=ln if links is None else links)))
        return r.returncode, S.json_in(r.stdout), r.stderr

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
        test_halfway(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("all passed")


if __name__ == "__main__":
    main()

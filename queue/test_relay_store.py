#!/usr/bin/env python3
"""Tests for inputs as plain files on an executor: site_ops have / place / gc / push run locally on a fake root (as
relay_remote.op calls them; free space faked with the free argument), and the hub side of relay_store.py (cold paths, file
lists). Also the store's pull: it takes only the task's own results from the executor's listing.
    python3 queue/test_relay_store.py
"""
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg as _cfg  # noqa: E402
REPO = _cfg.REPO  # project repo root (cfg.py)
from testdata import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import relay_store as G  # noqa: E402

GB = 10 ** 9


ok = fixture.passed


def local_rpy(root):
    """Run a site_ops.py operation locally with root as the root (same as relay_remote.op)."""
    def rpy(name, what, data=None, timeout=600):
        rc, res, err = fixture.site_op(what, root, data, cwd=REPO, timeout=timeout)
        if rc or res is None:
            raise RuntimeError(err[-500:])
        return res
    return rpy


def put(D, rel, size, mtime=None):
    """A file of size bytes at D/rel (real blocks, so removing it frees space), mtime in seconds when given → its [rel, size,
    mtime ns]."""
    p = os.path.join(D, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb") as f:
        f.write(b"x" * size)
    if mtime is not None:
        os.utime(p, (mtime, mtime))
    return [rel, size, os.stat(p).st_mtime_ns]


def have_place(tmp):
    R = os.path.join(tmp, "hp")
    D = os.path.join(R, "data")
    rpy = local_rpy(R)
    a = put(D, "ds/x/a.bin", 100)
    b = put(D, "ds/x/b.bin", 100)
    c = put(D, "ds/x/c.bin", 100)
    with open(os.path.join(D, "ds/x/c.bin"), "r+b") as f:
        f.write(b"y" * 100)
    os.utime(os.path.join(D, "ds/x/c.bin"), ns=(c[2], c[2]))
    os.makedirs(os.path.join(D, "ds/x/dir.bin"))
    os.symlink(os.path.join(D, "ds/x/a.bin"), os.path.join(D, "ds/x/link.bin"))
    want = [a, [b[0], 99, b[2]], c, [b[0], b[1], b[2] + 10 ** 9], ["ds/x/none.bin", 1, 0], ["ds/x/dir.bin", 0, 0], ["ds/x/link.bin", *a[1:]],
            [a[0], a[1], a[2] // 10 ** 9 * 10 ** 9 + 999]]
    got = rpy("x", "have", dict(files=want))
    assert got == ["ds/x/b.bin", "ds/x/b.bin", "ds/x/none.bin", "ds/x/dir.bin", "ds/x/link.bin"], got
    ok("have: a regular file with the same size and mtime to the whole second is there (stat only: changed content with the "
       "same size and mtime counts as there; nanoseconds a scratch filesystem drops do not matter); another size or second, "
       "missing, a dir or a link → not there")
    assert not os.path.exists(os.path.join(R, "state", "hashes.db")) and not os.path.exists(os.path.join(R, "blobs"))
    try:
        rpy("x", "have", dict(files=[["../out", 1, 0]]))
        raise AssertionError("expected a refusal")
    except RuntimeError as e:
        assert "bad path" in str(e), e
    ok("have: a path through .. is refused")

    late = put(os.path.join(tmp, "src"), "ds/x/late.bin", 5)
    os.makedirs(os.path.join(D, "ds/x"), exist_ok=True)
    shutil.copy2(os.path.join(tmp, "src", "ds/x/late.bin"), os.path.join(D, "ds/x/late.bin"))
    assert rpy("x", "place", dict(texts={}, files=[a, late])) == dict(missing=[])
    ok("place: once every file is there, nothing is missing")


def gc_local(tmp):
    R = os.path.join(tmp, "gc")
    D = os.path.join(R, "data")
    rpy = local_rpy(R)
    outside = os.path.join(tmp, "outside.bin")
    with open(outside, "wb") as f:
        f.write(b"o" * 5000)
    put(D, "old/a/f1.bin", 8192)
    put(D, "old/a/sub/f2.bin", 8192)
    put(D, "mid/x/y/b.bin", 8192)
    put(D, "new/c.bin", 8192)
    put(D, "keep/d.bin", 8192)
    os.makedirs(os.path.join(D, "lnk"))
    os.symlink(outside, os.path.join(D, "lnk", "out.bin"))
    cold = ["old/a", "gone/z.bin", "lnk/out.bin", "mid/x/y/b.bin", "new/c.bin"]
    r = rpy("x", "gc", dict(soft_gb=100, free=200 * GB, cold=cold))
    assert r == dict(freed=0, removed=[], free=200 * GB), r
    assert os.path.exists(os.path.join(D, "old/a/f1.bin"))
    ok("gc: free space at or above the soft limit → remove nothing")

    r = rpy("x", "gc", dict(soft_gb=20000 / GB, free=0, cold=cold))
    assert r["removed"] == ["old/a", "gone/z.bin", "lnk/out.bin", "mid/x/y/b.bin"], r
    assert r["freed"] >= 3 * 8192 and r["free"] == r["freed"], r
    assert not os.path.exists(os.path.join(D, "old/a")) and os.listdir(os.path.join(D, "mid")) == [] and os.path.isdir(os.path.join(D, "old"))
    assert os.path.exists(os.path.join(D, "new/c.bin")) and os.path.exists(os.path.join(D, "keep/d.bin"))
    assert os.path.getsize(outside) == 5000 and not os.path.lexists(os.path.join(D, "lnk", "out.bin"))
    ok("gc: removes cold paths oldest first (a dir as a whole, empty parents too, never the first level under data) until the soft limit is free, then stops; "
       "a path already gone counts as removed; a link is removed, never its target outside the data dir")

    os.makedirs(os.path.join(tmp, "elsewhere", "e"))
    put(os.path.join(tmp, "elsewhere"), "e/f.bin", 100)
    os.symlink(os.path.join(tmp, "elsewhere"), os.path.join(D, "via"))
    r = rpy("x", "gc", dict(soft_gb=1, free=0, cold=["via/e/f.bin", "../x/y", "new/c.bin"]))
    assert r["removed"] == ["new/c.bin"], r
    assert os.path.exists(os.path.join(tmp, "elsewhere", "e", "f.bin"))
    ok("gc: a path reached through a link out of the data dir, or through .., is left alone; the rest goes on")

    put(D, "hl/h.bin", 8192)
    os.link(os.path.join(D, "hl/h.bin"), os.path.join(tmp, "h_copy"))
    r = rpy("x", "gc", dict(soft_gb=1, free=0, cold=["hl/h.bin"]))
    assert r["removed"] == ["hl/h.bin"] and r["freed"] == 0, r
    ok("gc: a file with another hard link is removed but frees nothing")


def hub_side():
    import hubstate as HS
    st = dict(cold={"m": {"ds/a": 1.0, "ds/b/x.bin": 2.0, "ds/c": 3.0, "other/y": 4.0}})
    hit = G.warm(st, "m", iter(["ds/a/f.bin", "ds/b", "ds/c"]))
    assert sorted(hit) == ["ds/a", "ds/b/x.bin", "ds/c"] and st["cold"] == {"m": {"other/y": 4.0}}, (hit, st)
    G.warm(st, "m", ["other/y"])
    assert st["cold"] == {}, st
    ok("warm: takes the same, parent and child paths out of cold; an empty machine entry goes")

    holder = {}

    def add(st):
        holder["id"] = G.put_files(["ds/b.bin", "ds/a.bin", "ds/a.bin"])
        st.setdefault("keys", {}).setdefault("m", {})["t/1"] = dict(files=holder["id"], views=[], placed=["ds/a.bin"])
    G.update_state(add, "keys")
    G.update_state(lambda s: s.update(cold={"m": {"ds/z": 1}}), "cold")
    try:
        G.update_state(lambda s: s.update(keys={}, cold={}), "keys")
        raise AssertionError("unexpected write outside selected fields")
    except ValueError:
        pass
    assert G.load_state("cold") == {"cold": {"m": {"ds/z": 1}}}
    ok("partial relay updates isolate fields and roll back on undeclared writes")
    k = G.keys_of(G.load_state("keys"), "m")["t/1"]
    assert G.files_of(k) == ["ds/a.bin", "ds/b.bin"] and G.files_of({}) == [] and G.files_of(dict(files="nope")) == []
    G.update_state(lambda st: st["keys"]["m"]["t/1"].update(claim_token="current", staged=10), "keys")
    import json
    import qstore
    store = qstore.DbStore()
    try:
        with store.tx():
            G.fetch_receipt("m", "t/1", "current", 10, connection=store.conn())
            body = store.q("SELECT body FROM placed WHERE site='m' AND key='t/1'").fetchone()[0]
            assert json.loads(body)["fetch_status"] == "pending"
            raise RuntimeError("abandon lease edit")
    except RuntimeError as exc:
        assert str(exc) == "abandon lease edit"
    assert "fetch_status" not in G.keys_of(G.load_state("keys"), "m")["t/1"]
    with store.tx():
        G.fetch_receipt("m", "t/1", "current", 10, connection=store.conn())
    ok("a pending fetch commits or rolls back with the Hub lease check")
    assert G.keys_of(G.load_state("keys"), "m")["t/1"]["fetch_status"] == "pending"
    for token, staged in (("obsolete", 10), ("current", 9)):
        try:
            G.fetch_receipt("m", "t/1", token, staged, confirmed=True)
            raise AssertionError("another placement cannot confirm the result")
        except G.RelayError:
            pass
        assert G.keys_of(G.load_state("keys"), "m")["t/1"]["fetch_status"] == "pending"
    G.fetch_receipt("m", "t/1", "current", 10, confirmed=True)
    assert G.keys_of(G.load_state("keys"), "m")["t/1"]["fetch_status"] == "confirmed"
    ok("the durable receipt validates the same claim token and staging identity at both transitions")
    G.update_state(lambda st: st["keys"]["m"].pop("t/1"))
    assert HS.files(holder["id"]) == ["ds/a.bin", "ds/b.bin"]
    assert HS.sweep_files() >= 1 and HS.files(holder["id"]) == []
    ok("put_files / files_of: a sorted list of input files stored once by id; a list no record names stays until sweep_files")


def strict_paths():
    import site_ops as SO
    from taskq_api import RelayError
    for bad, depth in (("a/..", 1), ("a/b/../c", 1), ("a/b/../c/d", 2), ("/etc", 1), ("/a/b", 2), ("", 1), (".", 1), ("./", 1),
                       ("..", 1), ("a", 2)):
        for fn, err in ((SO.rel_ok, SO.Bad), (G.safe_rel, RelayError)):
            try:
                fn(bad, depth) if fn is SO.rel_ok else fn(bad)
                raise AssertionError((fn.__name__, bad))
            except err as e:
                assert "bad path" in str(e), e
    assert SO.rel_ok("a/./b//c", 2) == "a/b/c" and G.safe_rel("a/b/") == "a/b" and SO.rel_ok("a") == "a"
    ok("site_ops.rel_ok and relay_store.safe_rel: a .. anywhere (also one that normalises away), absolute, empty or the data dir "
       "itself are refused with their own error; clean paths come back normalised")


def push_local(tmp):
    """push from a store root to the hub machine (ssh None: a local copy), into data and pkgs."""
    M = _cfg.mtab()
    home = os.path.join(tmp, "push_home")
    troot = os.path.join(home, M.machine(M.hub())["root"].replace("~/", ""))
    srcd = os.path.join(tmp, "push_src")
    a = put(srcd, "ds/p/a.bin", 300, mtime=1_000_000)
    b = put(srcd, "ds/p/b.bin", 400, mtime=1_000_000)
    files = [[a[0], os.path.join(srcd, a[0])], [b[0], os.path.join(srcd, b[0])]]

    def push(fs, into="data"):
        return fixture.site_op("push", os.path.join(tmp, "push_root"), dict(to=M.hub(), files=fs, into=into), env=dict(HOME=home),
                               cwd=REPO, timeout=120)
    put(os.path.join(troot, "data"), "ds/p/b.bin", 17)
    rc, res, err = push(files)
    assert rc == 0 and res == [], (rc, res, err[-300:])
    rpy = local_rpy(troot)
    assert rpy("x", "have", dict(files=[a, b])) == [], "both there with the store's size and mtime"
    assert os.stat(os.path.join(troot, "data", a[0])).st_ino == os.stat(os.path.join(srcd, a[0])).st_ino
    assert not os.listdir(os.path.join(tmp, "push_root", "tmp"))
    ok("push: files land at their relative paths under the target's data dir (same host: hard links), a partial file there "
       "(copied halfway) is replaced, and the temp link tree is removed")
    rc, res, err = push(files[:1], into="pkgs")
    assert rc == 0 and res == [] and os.path.isfile(os.path.join(troot, "pkgs", a[0])), (rc, res, err[-300:])
    rc, res, err = push(files[:1], into="state")
    assert rc and res is None and "cannot push into" in err, (rc, res, err[-300:])
    ok("push: into pkgs as well; anything but data or pkgs is refused")


def main():
    tmp = fixture.tmpdir(prefix="test_relay_store_")
    try:
        have_place(tmp)
        gc_local(tmp)
        hub_side()
        strict_paths()
        push_local(tmp)
        pull_listing(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def pull_listing(tmp):
    """pull: the listing of files to fetch comes from the executor. A path that is not one of the task's results (outside the
    data dir through .., absolute, another task's output, a file next to out that fetch.extra does not name) stops the fetch
    before anything is written; a clean listing is fetched and placed. The hub entry of the test machine table is local, so
    its data dir (under a temp HOME) plays the executor."""
    M = _cfg.mtab()
    home = os.path.join(tmp, "pull_home")
    src = os.path.join(home, M.machine(M.hub())["root"].replace("~/", ""), "data")
    D = os.path.join(tmp, "pull_store")
    os.makedirs(D)
    from testdata.sample import step
    sp = step(dict(key="probe/pull1", cmd="true", env="base", out="proj/a/run1", done=["DONE"],
                                   fetch=dict(exclude=[], extra=["*.json"], also=[])))

    sp.pop("ws")  # transport without a workspace manifest

    def put(rel):
        os.makedirs(os.path.dirname(os.path.join(src, rel)), exist_ok=True)
        with open(os.path.join(src, rel), "w") as f:
            f.write(rel)
        return rel

    def pull(items):
        return fixture.site_op("pull", os.path.join(tmp, "pull_root"), dict(data=D, frm=M.hub(), spec=sp, items=items, links=[]),
                               env=dict(HOME=home), cwd=REPO, timeout=120)

    good = [put("proj/a/run1/r.csv"), put("proj/a/run1/sub/DONE.txt"), put("proj/a/run1/DONE"), put("proj/a/plans.json")]
    for rel in ("proj/a/run2/r.csv", "proj/a/notes.txt", "other.txt"):
        put(rel)
    with open(os.path.join(home, "outside.txt"), "w") as f:
        f.write("outside the data dir")
    listing = [[r, os.path.getsize(os.path.join(src, r)), os.stat(os.path.join(src, r)).st_mtime_ns] for r in good]
    up = os.path.relpath(os.path.join(home, "outside.txt"), src)
    for bad in (up, "proj/a/run1/../../../" + up, os.path.join(home, "outside.txt"), "proj/a/run2/r.csv", "proj/a/notes.txt", "other.txt"):
        rc, res, err = pull(listing + [[bad, 1, 0]])
        assert rc and res is None and ("bad path" in err or "are not its results" in err), (bad, rc, res, err[-300:])
        assert not os.listdir(D), (bad, os.listdir(D))
    ok("pull: a listing naming a path that is not the task's result (through .., absolute, another task's, not in fetch.extra) "
       "is refused before anything is written")
    rc, res, err = pull(listing)
    assert rc == 0 and res == dict(files=4, links=0), (rc, res, err[-300:])
    got = sorted(os.path.relpath(os.path.join(dp, f), D) for dp, _, fs in os.walk(D) for f in fs)
    assert got == sorted(good), got
    ok("pull: a clean listing is fetched and placed (out, the fetch.extra file next to it)")

def test_writer_waits_for_active_reader():
    from contextlib import nullcontext
    from unittest.mock import patch
    import relay_transfer as R

    key, reader, name = "fixture/write", "fixture/read", "site-res"
    placement = dict(key=reader, views=["shared/input"], placed=["file/list.txt"], outs=["unrelated/output"])
    staged = {reader: placement}
    for path in ("shared", "shared/input", "shared/input/nested", "file/list.txt"):
        assert R.output_readers(key, [path], staged) == [reader]
    assert not R.output_readers(key, ["shared/input-sibling", "file/list.txt-bak"], staged)
    assert not R.output_readers(key, ["shared/input"], {})
    report = {"views": [], "files": [], "texts": {}, "outs": ["shared/input/new-output"], "cleanup": []}
    with (patch.object(R, "lookup", return_value={"key": key}),
          patch.object(R, "unwanted", return_value=False),
          patch.object(R, "check_claim"), patch.object(R.taskq, "assignment_block", return_value=None),
          patch.object(R, "target_lock", return_value=nullcontext(True)),
          patch.object(R.ST, "load_state", return_value={"keys": {name: staged}}),
          patch.object(R.ST, "update_state"),
          patch.object(R, "meta_op", side_effect=[report]) as op, patch.object(R, "hold") as hold):
        assert R.stage(name, key, nice=1, say=lambda x: None) is None
        assert hold.call_args.args[:3] == (name, key, [reader]) and op.call_count == 1
    ok("a writer is held before even checking remote input copies when one active task reads its output range")

def test_workspace_place_rejects_retired_files():
    root = fixture.tmpdir()
    data = os.path.join(root, "data")
    out = "work/isolated"
    os.makedirs(os.path.join(data, out))
    retired = os.path.join(data, out, "former-input.txt")
    with open(retired, "w") as f:
        f.write("fixture")
    link = os.path.join(data, out, "renamed-link")
    os.symlink("former-input.txt", link)
    request = dict(files=[], texts={}, copy=True, workspace_manifest=dict(out=out, members=[]))
    for op in ("have", "place"):
        rc, result, err = fixture.site_op(op, root, request, cwd=REPO)
        assert rc != 0 and result is None and "unexpected entries" in err
    assert os.path.isfile(retired) and os.path.islink(link)
    stale = os.path.join(data, out, "former-input.txt")
    os.unlink(link)
    os.unlink(stale)
    rc, result, err = fixture.site_op("place", root, request, cwd=REPO)
    assert rc == 0 and result["workspace_checked"] and result["missing"] == [], err
    ok("a workspace staging operation refuses unlisted old files and links without deleting them, and succeeds once clean")

def test_raw_preflight_uses_file_members():
    root = fixture.tmpdir()
    data = os.path.join(root, "data")
    os.makedirs(os.path.join(data, "in", "empty"))
    os.makedirs(os.path.join(data, "in", "only-dir"))
    with open(os.path.join(data, "in", "file.txt"), "w") as f:
        f.write("fixture")
    with open(os.path.join(data, "in", "only-dir", "hidden.txt"), "w") as f:
        f.write("nested")
    pats = ["in/*", "in/empty", "in/only-*", "in/only-dir"]
    rc, result, err = fixture.site_op("probe", root, dict(data=data, pats=pats, inputs=True), cwd=REPO)
    assert rc == 0 and [result[p]["n"] for p in pats] == [1, 0, 0, 1], (result, err)
    ok("raw checks count only file glob matches and require explicit directories to have files")


if __name__ == "__main__":
    main()
    test_writer_waits_for_active_reader()
    test_workspace_place_rejects_retired_files()
    test_raw_preflight_uses_file_members()

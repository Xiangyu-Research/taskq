#!/usr/bin/env python3
"""Tests for inputs as plain files on an executor: site_ops have / place / gc / push run locally on a fake root (as
relay_remote.op calls them; free space faked with the free argument), and the hub side of relay_store.py (cold paths, file
lists). Also the store's pull: it takes only the task's own results from the executor's listing.
    python3 queue/test_relay_store.py
"""
import os
import shutil
import sys
from unittest.mock import patch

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
    from hashlib import sha256
    out = "mounted/x"
    a = put(D, out + "/a", 100)
    digest = sha256(b"x"*100).hexdigest()
    request = dict(out=out, files=[[*a, digest]], shared=[], dirs=[out], links=[])
    assert not rpy("x", "have", request)["missing"]
    path = os.path.join(D, a[0])
    with open(path, "wb") as f:
        f.write(b"y"*100)
    os.utime(path, ns=(a[2], a[2]))
    assert rpy("x", "place", request)["missing"] == [a[0]]
    ok("same size and timestamp never hide a changed private file")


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
    st = dict(cold={"m": {"ds/a": 1.0, "ds/b/x.bin": 2.0, "ds/c": 3.0, "other/y": 4.0}})
    hit = G.warm(st, "m", iter(["ds/a/f.bin", "ds/b", "ds/c"]))
    assert sorted(hit) == ["ds/a", "ds/b/x.bin", "ds/c"] and st["cold"] == {"m": {"other/y": 4.0}}, (hit, st)
    G.warm(st, "m", ["other/y"])
    assert st["cold"] == {}, st
    ok("warm: takes the same, parent and child paths out of cold; an empty machine entry goes")

    def add(st):
        st.setdefault("keys", {}).setdefault("m", {})["t/1"] = dict(private="mounted/x", shared=["mounted/input-y"])
    G.update_state(add, "keys")
    G.update_state(lambda s: s.update(cold={"m": {"ds/z": 1}}), "cold")
    try:
        G.update_state(lambda s: s.update(keys={}, cold={}), "keys")
        raise AssertionError("unexpected write outside selected fields")
    except ValueError:
        pass
    assert G.load_state("cold") == {"cold": {"m": {"ds/z": 1}}}
    ok("partial relay updates isolate fields and roll back on undeclared writes")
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


def publications():
    import jobs
    task = dict(key="t/1", state="done", assigned="m", claim_token="current", since=10)
    fetch = dict(key="t/1", step="relay_fetch", to="m", claim_token="current", started=11, state="failed")
    rec = dict(claim_token="current", staged=10)
    placed = dict(keys={"m": {"t/1": rec}})
    with patch.object(G, "load_state", return_value=placed) as load, patch.object(jobs, "jobs", return_value=[fetch]) as scan:
        assert not G.pending_publications([dict(task, assigned=None, worker="m"), dict(task, state="claimed")])
        assert not scan.called and not load.called
        assert G.pending_publications([task, dict(task, key="t/2")]) == {"t/1"}
        assert G.pending_publications([task, dict(task, key="t/2")], [dict(fetch, started=None)], placements=placed) == {"t/1"}
        scan.assert_called_once()
        load.assert_called_once_with("keys")
        for changed in (dict(to="elsewhere"), dict(claim_token="previous"), dict(started=9), dict(placement="partial"),
                        dict(step="relay_stage"), dict(state="lost"), dict(key="t/2")):
            assert not G.pending_publications([task], [dict(fetch, **changed)]), changed
        success = dict(fetch, started=12, state="done")
        assert not G.pending_publications([task], [fetch, success])
        rec.update(fetch_status="pending")
        for rows in ([], [success], [dict(fetch, state="lost")]):
            assert G.pending_publications([task], rows) == {"t/1"}
        rec.update(fetch_status="confirmed")
        assert not G.pending_publications([task], [fetch])
        assert G.pending_publications([dict(task, claim_token=None)], []) == {"t/1"}
        assert G.pending_publications([task], [dict(fetch, state="running")]) == {"t/1"}
        rec.update(claim_token="previous")
        assert G.pending_publications([task], [fetch]) == {"t/1"}
        scan.assert_called_once()
    ok("views use the current fetch and receipt, scanning jobs at most once and never reloading a supplied list")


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

    def push(fs, into="data", **opts):
        return fixture.site_op("push", os.path.join(tmp, "push_root"), dict(to=M.hub(), files=fs, into=into, **opts), env=dict(HOME=home),
                               cwd=REPO, timeout=120)
    put(os.path.join(troot, "data"), "ds/p/b.bin", 17)
    rc, res, err = push(files, versions={a[0]: 0}, copy=True)
    assert rc and "read-only source changed" in err
    rc, res, err = push(files)
    assert rc == 0 and res == [], (rc, res, err[-300:])
    assert all(os.stat(os.path.join(troot, "data", r)).st_size == n for r, n, _ in (a, b))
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
        publications()
        strict_paths()
        push_local(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_workspace_place_rejects_retired_files():
    root = fixture.tmpdir()
    data = os.path.join(root, "data")
    out = "mounted/isolated"
    os.makedirs(os.path.join(data, out))
    retired = os.path.join(data, out, "former-input.txt")
    with open(retired, "w") as f:
        f.write("fixture")
    link = os.path.join(data, out, "renamed-link")
    os.symlink("former-input.txt", link)
    request = dict(files=[], out=out, dirs=[out], links=[], shared=[])
    for op in ("have", "place"):
        rc, result, err = fixture.site_op(op, root, request, cwd=REPO)
        assert rc != 0 and result is None and "unexpected entries" in err
    assert os.path.isfile(retired) and os.path.islink(link)
    stale = os.path.join(data, out, "former-input.txt")
    os.unlink(link)
    os.unlink(stale)
    for extra in ("unexpected", ".taskq/done/stale"):
        path = os.path.join(data, out, extra)
        os.makedirs(path)
        rc, _, err = fixture.site_op("place", root, request, cwd=REPO)
        assert rc != 0 and "unexpected entries" in err and os.path.isdir(path)
        shutil.rmtree(os.path.join(data, out, extra.split("/")[0]))
    os.makedirs(os.path.join(data, out, ".taskq/done"))
    rc, result, err = fixture.site_op("place", root, request, cwd=REPO)
    assert rc == 0 and result["private_bytes"] >= 0 and result["missing"] == [], err
    ok("a workspace staging operation refuses unlisted old files and links without deleting them, and succeeds once clean")
    request["marker"] = ".taskq/done/1"
    pending = os.path.join(data, out, request["marker"] + ".tmp")
    open(pending, "w").close()
    for op in ("have", "place"):
        rc, result, err = fixture.site_op(op, root, request, cwd=REPO)
        assert rc == 0 and not result["missing"] and os.path.isfile(pending), err
        assert fixture.site_op(op, root, dict(request, marker=".taskq/done/2"), cwd=REPO)[0] != 0
    with open(pending, "w") as f:
        f.write("unrelated")
    assert fixture.site_op("place", root, request, cwd=REPO)[0] != 0
    os.unlink(pending)
    os.symlink("missing", pending)
    assert fixture.site_op("have", root, request, cwd=REPO)[0] != 0
    ok("only the exact step's empty completion reservation can survive a restage")

if __name__ == "__main__":
    main()
    test_workspace_place_rejects_retired_files()

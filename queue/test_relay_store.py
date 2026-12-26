#!/usr/bin/env python3
"""Tests for inputs as plain files on an executor: site_ops prepare_copy / gc / push run locally on a fake root (as
relay_remote.op calls them; disk readings mocked under the data lock), and the hub side of relay_store.py (cold paths, file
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
from testdata import fixture, sample as SA  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import relay_store as G  # noqa: E402
import ws  # noqa: E402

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


def place(tmp):
    R = os.path.join(tmp, "hp")
    D = os.path.join(R, "data")
    rpy = local_rpy(R)
    from hashlib import sha256
    out = ws.mounted_copy("hp")
    a = put(D, out + "/a", 100)
    digest = sha256(b"x"*100).hexdigest()
    request = dict(key="hp", out=out, files=[[*a, digest]], shared=[], dirs=[out], links=[])
    hit = rpy("x", "prepare_copy", request)
    assert hit["missing"] == [] and hit["free"] >= 0 and hit["private_bytes"] > 0
    path = os.path.join(D, a[0])
    with open(path, "wb") as f:
        f.write(b"y"*100)
    os.utime(path, ns=(a[2], a[2]))
    changed = rpy("x", "prepare_copy", request)
    assert changed["missing"] == [a[0]] and changed["free"] >= 0
    ok("same size and timestamp never hide a changed private file")


def gc_local(tmp):
    from types import SimpleNamespace
    import site_ops as SO
    root = os.path.join(tmp, "gc")
    data = os.path.join(root, "data")
    old, gone, link, hard, new = ("mounted/input-" + c * 64 for c in "abcde")
    cold = [old, gone, link, hard, new]
    put(data, old + "/sub/f.bin", 8192)
    put(data, new, 8192)
    put(data, hard, 8192)
    outside = os.path.join(tmp, "outside")
    os.link(os.path.join(data, hard), outside)
    os.symlink(outside, os.path.join(data, link))

    def gc(*free):
        with patch.object(SO, "root", return_value=root), \
                patch.object(shutil, "disk_usage", side_effect=[SimpleNamespace(free=n) for n in free]) as usage:
            result = SO.op_gc(dict(soft_gb=1, cold=cold))
            assert [call.args[0] for call in usage.call_args_list] == [data] * len(free)
            return result

    assert gc(10**9) == dict(freed=0, removed=[], free=10**9)
    assert os.path.exists(os.path.join(data, old))
    ok("gc: free space has recovered since the Hub request, removing nothing")
    result = gc(0, 40, 40, 40, 10**9)
    assert result == dict(freed=10**9, removed=cold[:-1], free=10**9), result
    assert os.listdir(os.path.join(data, "mounted")) == [os.path.basename(new)]
    assert os.path.getsize(outside) == 8192
    ok("gc rechecks free space after each root, counts absent paths and never follows links")

    put(data, "unknown/root", 1)
    rpy = local_rpy(root)
    invalid = ["unknown/root", "../a/b", new + "/child", "mounted", "mounted/../mounted/x"]
    assert not rpy("x", "gc", dict(soft_gb=10**9, cold=invalid))["removed"]
    private = "mounted/" + "a" * 64
    put(data, private + "/file", 1)
    for bad in [*invalid, new]:
        rc, _, _ = fixture.site_op("drop", root, dict(paths=[bad], logs="fixture"), cwd=REPO)
        assert rc, bad
    assert os.path.exists(os.path.join(data, "unknown/root")) and os.path.exists(os.path.join(data, new))
    path = os.path.join(data, "mounted")
    moved = os.path.join(tmp, "relocated")
    os.rename(path, moved)
    os.symlink(moved, path)
    drop = dict(paths=[private], logs="fixture")
    assert fixture.site_op("drop", root, drop, cwd=REPO)[0]
    assert os.path.isfile(os.path.join(data, private, "file"))
    os.unlink(path)
    os.rename(moved, path)
    put(data, "foreign/tasks/fixture__1_part1.log", 10)
    os.symlink("foreign", os.path.join(data, "logs"))
    assert fixture.site_op("drop", root, drop, cwd=REPO)[0]
    assert os.path.isfile(os.path.join(data, "foreign/tasks/fixture__1_part1.log"))
    os.unlink(os.path.join(data, "logs"))
    assert rpy("x", "drop", drop) is True and not os.path.lexists(os.path.join(data, private))
    assert rpy("x", "drop", drop) is True
    ok("drop rejects foreign roots and linked parents, then retries safely after the fault or a lost reply")


def hub_side():
    a, b = ("mounted/input-" + c * 64 for c in "ab")
    st = dict(cold={"m": {a: 1.0, b: 2.0}}, keys={"m": {"busy": dict(shared=[a], staged=1)}})
    G.warm(st, "m", iter([a]))
    G.chill(st, "m", [a, b])
    assert st["cold"] == {"m": {b: 2.0}}
    G.warm(st, "m", [b])
    assert st["cold"] == {}
    st["in_use"] = {"m": {"waiting": dict(by=["busy", "gone"], since=2)}}
    assert G.in_use_by(st, "m", "waiting") == ["busy"]
    st["keys"]["m"]["busy"]["staged"] = 3
    assert not G.in_use_by(st, "m", "waiting")
    ok("active shared roots never go cold and failed retries retain the original age; restaging releases waiters")

    def add(st):
        st.setdefault("keys", {}).setdefault("m", {})["t/1"] = dict(private="mounted/" + "c" * 64, shared=[a])
    G.update_state(add, "keys")
    G.update_state(lambda s: s.update(cold={"m": {"ds/z": 1}}), "cold")
    try:
        G.update_state(lambda s: s.update(keys={}, cold={}), "keys")
        raise AssertionError("unexpected write outside selected fields")
    except ValueError:
        pass
    assert G.load_state("cold") == {"cold": {"m": {"ds/z": 1}}}
    ok("partial relay updates isolate fields and roll back on undeclared writes")
    G.update_state(lambda st: st["keys"]["m"]["t/1"].update(claim_token="current", staged=10, accepted=True, remote_added=9.0,
                                                             frozen=SA.frozen("t/1")), "keys")

    def gen(token="current", staged=10, **kw):
        return G.record("t/1", dict(dict(G.keys_of(G.load_state("keys"), "m")["t/1"], claim_token=token, staged=staged), **kw))
    import json
    import qstore
    store = qstore.DbStore()
    try:
        with store.tx():
            G.fetch_receipt("m", "t/1", gen(), connection=store.conn())
            body = store.q("SELECT body FROM placed WHERE site='m' AND key='t/1'").fetchone()[0]
            assert json.loads(body)["fetch_status"] == "pending"
            raise RuntimeError("abandon lease edit")
    except RuntimeError as exc:
        assert str(exc) == "abandon lease edit"
    assert "fetch_status" not in G.keys_of(G.load_state("keys"), "m")["t/1"]
    with store.tx():
        G.fetch_receipt("m", "t/1", gen(), connection=store.conn())
    ok("a pending fetch commits or rolls back with the Hub lease check")
    assert G.keys_of(G.load_state("keys"), "m")["t/1"]["fetch_status"] == "pending"
    for other in (gen("obsolete"), gen(staged=9), gen(remote_added=8.0), gen(frozen=SA.frozen("t/1", cmd="false"))):
        try:
            G.fetch_receipt("m", "t/1", other, confirmed=True)
            raise AssertionError("another placement cannot confirm the result")
        except G.RelayError:
            pass
        assert G.keys_of(G.load_state("keys"), "m")["t/1"]["fetch_status"] == "pending"
    G.fetch_receipt("m", "t/1", gen(), confirmed=True)
    assert G.keys_of(G.load_state("keys"), "m")["t/1"]["fetch_status"] == "confirmed"
    ok("the durable receipt validates the same claim token, staging, executor entry and frozen definition at both transitions")
    G.update_state(lambda st: st["keys"]["m"].pop("t/1"))


def publications():
    import jobs
    task = dict(key="t/1", state="done", assigned="m", claim_token="current", since=10)
    fetch = dict(key="t/1", step="relay_fetch", to="m", claim_token="current", started=11, state="failed")
    rec = dict(claim_token="current", staged=10)
    placed = dict(keys={"m": {"t/1": rec}})
    with patch.object(jobs, "jobs", side_effect=PermissionError) as scan:
        assert G.pending_publications([task, dict(task, key="t/2")]) == {"t/1", "t/2"}
        assert scan.call_args.kwargs["strict"]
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
    assert SO.rel_ok("a/./b//c", 2) == "a/b/c" and G.safe_rel("mounted/" + "a" * 64) == "mounted/" + "a" * 64 and SO.rel_ok("a") == "a"
    ok("site_ops.rel_ok and relay_store.safe_rel: a .. anywhere (also one that normalises away), absolute, empty or the data dir "
       "itself are refused with their own error; copy roots use canonical paths")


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
        return fixture.site_op("send", os.path.join(tmp, "push_root"), dict(to=M.hub(), files=fs, into=into, **opts), env=dict(HOME=home),
                               cwd=REPO, timeout=120)
    put(os.path.join(troot, "data"), "ds/p/b.bin", 17)
    rc, res, err = push(files, versions={a[0]: 0})
    assert rc and "read-only source changed" in err
    rc, res, err = push(files)
    assert rc == 0 and res == [], (rc, res, err[-300:])
    assert all(os.stat(os.path.join(troot, "data", r)).st_size == n for r, n, _ in (a, b))
    assert not os.path.samefile(os.path.join(troot, "data", a[0]), os.path.join(srcd, a[0]))
    assert not os.path.exists(os.path.join(tmp, "push_root", "tmp"))
    assert push(files + files[:1])[0] != 0
    ok("push: files land at their relative paths under the target's data dir as independent copies, a partial file there "
       "(copied halfway) is replaced, without building a temp link tree")
    rc, res, err = push(files[:1], into="pkgs")
    assert rc == 0 and res == [] and os.path.isfile(os.path.join(troot, "pkgs", a[0])), (rc, res, err[-300:])
    assert os.path.samefile(os.path.join(troot, "pkgs", a[0]), os.path.join(srcd, a[0]))
    rc, res, err = push(files[:1], into="state")
    assert rc and res is None and "cannot push into" in err, (rc, res, err[-300:])
    ok("push: into pkgs as well; anything but data or pkgs is refused")


def main():
    tmp = fixture.tmpdir(prefix="test_relay_store_")
    try:
        place(tmp)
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
    out = ws.mounted_copy("isolated")
    os.makedirs(os.path.join(data, out))
    retired = os.path.join(data, out, "former-input.txt")
    with open(retired, "w") as f:
        f.write("fixture")
    link = os.path.join(data, out, "renamed-link")
    os.symlink("former-input.txt", link)
    request = dict(key="isolated", files=[], out=out, dirs=[out], links=[], shared=[])
    rc, result, err = fixture.site_op("prepare_copy", root, request, cwd=REPO)
    assert rc != 0 and result is None and "unexpected entries" in err
    assert os.path.isfile(retired) and os.path.islink(link)
    stale = os.path.join(data, out, "former-input.txt")
    os.unlink(link)
    os.unlink(stale)
    for extra in ("unexpected", ".taskq/done/stale"):
        path = os.path.join(data, out, extra)
        os.makedirs(path)
        rc, _, err = fixture.site_op("prepare_copy", root, request, cwd=REPO)
        assert rc != 0 and "unexpected entries" in err and os.path.isdir(path)
        shutil.rmtree(os.path.join(data, out, extra.split("/")[0]))
    os.makedirs(os.path.join(data, out, ".taskq/done"))
    rc, result, err = fixture.site_op("prepare_copy", root, request, cwd=REPO)
    assert rc == 0 and result["private_bytes"] >= 0 and result["missing"] == [], err
    ok("a workspace staging operation refuses unlisted old files and links without deleting them, and succeeds once clean")
    request["marker"] = ".taskq/done/1"
    pending = os.path.join(data, out, request["marker"] + ".tmp")
    for invalid in ("", "a"*31, "a"*33, "A"*32, "g"*32):
        with open(pending, "w") as f:
            f.write(invalid)
        assert fixture.site_op("prepare_copy", root, request, cwd=REPO)[0] != 0 and os.path.isfile(pending)
    assert fixture.site_op("prepare_copy", root, dict(request, marker=".taskq/done/2"), cwd=REPO)[0] != 0
    with open(pending, "w") as f:
        f.write(os.urandom(16).hex())
    rc, result, err = fixture.site_op("prepare_copy", root, request, cwd=REPO)
    assert rc == 0 and not result["missing"] and os.path.isfile(pending), err
    with open(pending, "w") as f:
        f.write("unrelated")
    assert fixture.site_op("prepare_copy", root, request, cwd=REPO)[0] != 0
    os.unlink(pending)
    os.symlink("missing", pending)
    assert fixture.site_op("prepare_copy", root, request, cwd=REPO)[0] != 0
    ok("only the exact step's completion reservation (one launch nonce) can survive a restage")

if __name__ == "__main__":
    main()
    test_workspace_place_rejects_retired_files()

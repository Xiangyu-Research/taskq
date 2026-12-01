#!/usr/bin/env python3
"""Tests for inputs as plain files on an executor: site_ops have / place / gc / push run locally on a fake root (as
relay_remote.op calls them; free space faked with the free argument), and the hub side of relay_store.py (gc, cold paths, file
lists). Also the store's pull: it takes only the task's own results from the executor's listing.
    python3 queue/test_relay_store.py
"""
import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg as _cfg  # noqa: E402
REPO = _cfg.REPO  # project repo root (cfg.py)
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import relay_store as G  # noqa: E402
import spec as S  # noqa: E402

GB = 10 ** 9


def ok(msg):
    print(f"PASS:{msg}")


SITE_OPS = os.path.join(HERE, "site_ops.py")


def local_rpy(root):
    """Run a site_ops.py operation locally with root as the root (same as relay_remote.op)."""
    def rpy(name, what, data=None, timeout=600):
        r = subprocess.run([sys.executable, SITE_OPS, what], input=json.dumps(data), capture_output=True, text=True,
                           cwd=REPO, timeout=timeout, env=dict(os.environ, TASKQ_ROOT=root))
        res = S.json_in(r.stdout)
        if r.returncode or res is None:
            raise RuntimeError(r.stderr[-500:])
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

    import base64
    texts = {"ds/x/params.json": base64.b64encode(b"{}").decode(), "ds/y/note.txt": base64.b64encode(b"hi").decode()}
    r = rpy("x", "place", dict(texts=texts, files=[a, ["ds/x/late.bin", 5, 0]]))
    assert r == dict(missing=["ds/x/late.bin"]), r
    assert open(os.path.join(D, "ds/x/params.json")).read() == "{}" and open(os.path.join(D, "ds/y/note.txt")).read() == "hi"
    assert not [f for dp, _, fs in os.walk(D) for f in fs if f.endswith(".tmp")]
    ok("place: writes the texts (no temp file left) and reports the files still not there")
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
    calls = []

    def op(name, what, data):
        calls.append((name, what, data))
        return dict(freed=1, removed=list(data["cold"]), free=data["free"])
    budget, G.budget = G.budget, lambda name: None
    try:
        assert G.gc("site-res", ["a/b"], op, 0) is None and not calls
    finally:
        G.budget = budget
    assert G.gc("site-res", [], op, 0) is None and not calls
    assert G.gc("site-res", ["a/b"], op, 100 * GB) is None and not calls
    r = G.gc("site-res", ["a/b", "c/d"], op, 99 * GB)
    assert calls == [("site-res", "gc", dict(soft_gb=100, free=99 * GB, cold=["a/b", "c/d"]))] and r["removed"] == ["a/b", "c/d"], calls
    ok("relay_store.gc: asks the machine only when it has a budget, something is cold and free space is below the soft limit")

    st = dict(cold={"m": {"ds/a": 1.0, "ds/b/x.bin": 2.0, "ds/c": 3.0, "other/y": 4.0}})
    hit = G.warm(st, "m", ["ds/a/f.bin", "ds/b", "ds/c"])
    assert sorted(hit) == ["ds/a", "ds/b/x.bin", "ds/c"] and st["cold"] == {"m": {"other/y": 4.0}}, (hit, st)
    G.warm(st, "m", ["other/y"])
    assert st["cold"] == {}, st
    ok("warm: takes the same, parent and child paths out of cold; an empty machine entry goes")

    holder = {}

    def add(st):
        holder["id"] = G.put_files(["ds/b.bin", "ds/a.bin", "ds/a.bin"])
        st.setdefault("keys", {}).setdefault("m", {})["t/1"] = dict(files=holder["id"], views=[], placed=["ds/a.bin"])
    G.update_state(add)
    k = G.keys_of(G.load_state(), "m")["t/1"]
    assert G.files_of(k) == ["ds/a.bin", "ds/b.bin"] and G.files_of({}) == [] and G.files_of(dict(files="nope")) == []
    G.update_state(lambda st: st["keys"]["m"].pop("t/1"))
    assert HS.files(holder["id"]) == ["ds/a.bin", "ds/b.bin"]
    assert HS.sweep_files() >= 1 and HS.files(holder["id"]) == []
    ok("put_files / files_of: a sorted list of input files stored once by id; a list no record names stays until sweep_files")


def push_local(tmp):
    """push from a store root to the hub machine (ssh None: a local copy), into data and pkgs."""
    import mtab as M
    home = os.path.join(tmp, "push_home")
    troot = os.path.join(home, M.machine(M.hub())["root"].replace("~/", ""))
    srcd = os.path.join(tmp, "push_src")
    a = put(srcd, "ds/p/a.bin", 300, mtime=1_000_000)
    b = put(srcd, "ds/p/b.bin", 400, mtime=1_000_000)
    files = [[a[0], os.path.join(srcd, a[0])], [b[0], os.path.join(srcd, b[0])]]

    def push(fs, into="data"):
        r = subprocess.run([sys.executable, SITE_OPS, "push"], capture_output=True, text=True, cwd=REPO, timeout=120,
                           env=dict(os.environ, TASKQ_ROOT=os.path.join(tmp, "push_root"), HOME=home),
                           input=json.dumps(dict(to=M.hub(), files=fs, into=into)))
        return r.returncode, S.json_in(r.stdout), r.stderr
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
        push_local(tmp)
        pull_listing(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def pull_listing(tmp):
    """pull: the listing of files to fetch comes from the executor. A path that is not one of the task's results (outside the
    data dir through .., absolute, another task's output, a file next to out that fetch.extra does not name) stops the fetch
    before anything is written; a clean listing is fetched and placed. The hub entry of the test machine table is local, so
    its data dir (under a temp HOME) plays the executor."""
    import mtab as M
    home = os.path.join(tmp, "pull_home")
    src = os.path.join(home, M.machine(M.hub())["root"].replace("~/", ""), "data")
    D = os.path.join(tmp, "pull_store")
    os.makedirs(D)
    sp = S.resolve("command", dict(key="probe/pull1", cmd="true", env="base", out="proj/a/run1", done=["DONE"],
                                   fetch=dict(exclude=[], extra=["*.json"], also=[])))

    def put(rel):
        os.makedirs(os.path.dirname(os.path.join(src, rel)), exist_ok=True)
        with open(os.path.join(src, rel), "w") as f:
            f.write(rel)
        return rel

    def pull(items):
        r = subprocess.run([sys.executable, SITE_OPS, "pull"], capture_output=True, text=True, cwd=REPO, timeout=120,
                           env=dict(os.environ, TASKQ_ROOT=os.path.join(tmp, "pull_root"), HOME=home),
                           input=json.dumps(dict(data=D, frm=M.hub(), spec=sp, items=items, links=[])))
        return r.returncode, S.json_in(r.stdout), r.stderr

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


if __name__ == "__main__":
    main()

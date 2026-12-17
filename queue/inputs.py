#!/usr/bin/env python3
"""Task inputs: check they are all present before starting; when the executor allows it, build a task-private view on the
node's local disk and copy the input files there in the background.

    inputs.py prepare <data dir> <task name> <local root or empty> <input>...
        Check every input (file, dir walked, or glob; unreadable counts as missing) and print the data dir, or build a links-only
        private view under <root>/views/<task name>/ plus <root>/views/<task name>.todo.json and print the view root. Each view
        link points at the local copy <root>/data/<source version>/<rel> when it is usable, else at the original. Missing inputs → exit 4 with a
        count and examples on stderr.
    inputs.py prepare-manifest <data dir> <task name> <local root or empty> <pinned list>
        Use exact Store-resolved members instead of rerunning a dynamic input command.
    inputs.py copy <local root> <task name>
        Copy each listed file to <root>/data/<source version>/<rel> and repoint the view at it, keeping at least STAGE_KEEP_GB (default 300) GB
        free. Copies on one node are serialized by a lock; a failure keeps reading the original.
A local copy is keyed by the source path and file version. Copies are read-only, with the original's size and precise mtime.
Other jobs' matching copies are checked against the original before hard-linking. New copies are verified (MD5), fsynced and
renamed without repointing any existing view at a new source version.
Exit codes: 0 ok; 4 missing inputs; anything else = the worker cannot confirm inputs and must not start.
The local root and other jobs' dirs sit in a shared temp dir with predictable names: the root must be a private dir of this
account (created 0700; one made by another account or a planted link means reading in place), and only this account's dirs are
reused or removed.
"""
import fcntl
import glob
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import proto  # noqa: E402
import common as C  # noqa: E402

MISSING = proto.EXIT["run_missing"]
PAR = int(os.environ.get("STAGE_PAR", 16))
KEEP_GB = float(os.environ.get("STAGE_KEEP_GB", 300))
CHUNK = 1 << 22


def entries(data, inp):
    """One input → ([(path relative to the data dir, absolute path)], [missing descriptions]). A glob expands to matching files;
    no matches counts as missing."""
    rel = os.path.relpath(inp, data)
    if rel == ".." or rel.startswith("../"):
        return [], [f"{inp} is not inside the data dir"]
    try:
        hits = C.source_glob(data, rel) if glob.has_magic(rel) else [inp]
        if not hits:
            return [], [f"{rel} (no matches)"]
        return [(os.path.relpath(p, data), p) for h in hits for p, _ in C.source_files(h)], []
    except OSError as e:
        return [], [f"{rel} (unreadable: {e})"]


def look(p):
    """Readable file -> size, exact mtime and an identity specific to its source and version."""
    try:
        st = os.stat(p)
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode) or not os.access(p, os.R_OK):
        return None
    identity = (os.path.realpath(p), st.st_dev, st.st_ino, st.st_ctime_ns, st.st_size, st.st_mtime_ns)
    return st.st_size, st.st_mtime_ns, hashlib.sha256(os.fsencode(repr(identity))).hexdigest()


def usable(p, size, mtime_ns):
    """p is a regular file of this account (not a link), read-only, of size bytes and mtime mtime_ns → its stat,
    else None."""
    try:
        st = os.lstat(p)
    except OSError:
        return None
    if (not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or st.st_mode & 0o222
            or st.st_size != size or st.st_mtime_ns != mtime_ns):
        return None
    return st


def live_jobs():
    """Job ids this account still has in Slurm; cannot check → None (then do not remove other jobs' dirs).
    Array subjobs show %i as <array id>_<index> while SLURM_JOB_ID (the local dir name) is %A; accept both."""
    if not shutil.which("squeue"):
        return None
    try:
        r = subprocess.run(["squeue", "-h", "-u", os.environ.get("USER", ""), "-o", "%A %i"], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return None
    if r.returncode:
        return None
    return {x.split("_")[0] for x in r.stdout.split()}


def jobs_dirs(root):
    """Local copies of this account's jobs on this node (in the same parent dir; real dirs owned by this account, another
    account's dirs and links are never used or removed) → {job id: dir}."""
    out = {}
    for d in glob.glob(os.path.join(os.path.dirname(root), proto.STAGE_DIR_PREFIX + "*")):
        j = os.path.basename(d)[len(proto.STAGE_DIR_PREFIX):]
        try:
            st = os.lstat(d)
        except OSError:
            continue
        if j.isdigit() and stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid():
            out[j] = d
    return out


def clean_old(root):
    live = live_jobs()
    if live is None:
        return
    for j, d in jobs_dirs(root).items():
        if d != root and j not in live:
            print(f"removing local copy {d} of ended job {j}", file=sys.stderr)
            shutil.rmtree(d, ignore_errors=True)


def private_root(root):
    """The local root is a private dir of this account → True; else say so (inputs are read in place) → False."""
    if C.private_dir(root):
        return True
    print(f"local copy dir {root} is not a private dir of this account (another account made it, or it is a link); reading inputs in place",
          file=sys.stderr)
    return False


def local(root, rel, version):
    return os.path.join(root, proto.ROOT["data"], version, rel)


def prepare(data, key, root, inputs):
    data = os.path.abspath(data)
    found, miss = {}, []
    for inp in inputs:
        e, m = entries(data, os.path.abspath(inp))
        for rel, p in e:
            found.setdefault(rel, p)
        miss += m
    with ThreadPoolExecutor(PAR) as ex:
        info = dict(zip(found, ex.map(look, found.values())))
    miss += [f"{r} (not a readable file)" for r, x in info.items() if x is None]
    if miss:
        print(f"missing inputs: {len(miss)} ({'; '.join(miss[:5])}{' …' if len(miss) > 5 else ''})", file=sys.stderr)
        return MISSING
    root = os.path.abspath(root) if root else ""
    try:
        view = prepare_view(root, key, found, info) if root and private_root(root) else data
    except OSError as e:
        # The input check has finished. A cache error cannot make those inputs
        # unusable, so start with the original data root instead.
        print(f"local input staging unavailable: {e}; reading inputs in place", file=sys.stderr)
        view = data
    print(view)
    return 0


def prepare_view(root, key, found, info):
    clean_old(root)
    view = os.path.join(root, "views", key)
    shutil.rmtree(view, ignore_errors=True)
    todo = []
    for rel, src in found.items():
        size, mtime_ns, version = info[rel]
        p = os.path.join(view, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        dst = local(root, rel, version)
        if usable(dst, size, mtime_ns):
            os.symlink(dst, p)
        else:
            os.symlink(src, p)
            todo.append([rel, src, size, mtime_ns, version])
    C.atomic_write(view + ".todo.json", json.dumps(todo))
    return view


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def drop_stale_tmp(d):
    """Remove temp files left by stopped copies (<name>.<pid>.tmp, pid dead) under d."""
    for top, _, fs in os.walk(d):
        for f in fs:
            pid = f[:-len(proto.TMP)].rsplit(".", 1)[-1] if f.endswith(proto.TMP) else ""
            if pid.isdigit() and not alive(int(pid)):
                try:
                    os.remove(os.path.join(top, f))
                except OSError:
                    pass


def copy(root, key):
    t0 = time.time()
    root = os.path.abspath(root)
    if not private_root(root):
        return 0
    view = os.path.join(root, "views", key)
    with open(view + ".todo.json") as f:
        todo = json.load(f)
    drop_stale_tmp(os.path.join(root, proto.ROOT["data"]))
    others = [d for d in jobs_dirs(root).values() if d != root]
    lock = os.path.join(os.path.dirname(root), f".{proto.STAGE_DIR_PREFIX}{os.getuid()}.lock")
    try:
        lk = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    except OSError as e:
        print(f"cannot open the copy lock {lock} ({e}); not copying, reading in place")
        return 0
    try:
        if os.fstat(lk).st_uid != os.getuid():
            print(f"the copy lock {lock} belongs to another account; not copying, reading in place")
            return 0
        fcntl.flock(lk, fcntl.LOCK_EX)  # one copy at a time on this node: no other copy between the space check and the copy
        matches = {}
        need = 0
        for rel, src, size, mt, version in todo:
            if usable(local(root, rel, version), size, mt):
                continue
            for other in others:
                q = local(other, rel, version)
                st = usable(q, size, mt)
                if st:
                    try:
                        if C.sha256(q) == C.sha256(src):
                            matches[rel] = (q, st)
                            break
                    except OSError:
                        continue
            else:
                need += size
        free = shutil.disk_usage(root).free
        if free - need < KEEP_GB * 1024 ** 3:
            print(f"local disk has {free / 1024 ** 3:.0f} GB; copying {need / 1024 ** 3:.0f} GB would leave less than {KEEP_GB:.0f} GB, not copying, reading in place")
            return 0
        return _copy(root, view, todo, matches, t0)
    finally:
        os.close(lk)


def md5_of(f):
    """MD5 of the open file f, read from the start."""
    f.seek(0)
    h = hashlib.md5()
    for b in iter(lambda: f.read(CHUNK), b""):
        h.update(b)
    return h.hexdigest()


def put_copy(src, dst, size, mtime_ns):
    """Copy src to dst (temp + rename): MD5 of the bytes read and of the temp file must match, size must be size; closed to
    group and others, mtime set to mtime_ns, fsynced. Mismatch → OSError, dst untouched."""
    def make(tmp):
        h = hashlib.md5()
        with open(src, "rb") as fi, open(os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600), "w+b") as fo:
            for b in iter(lambda: fi.read(CHUNK), b""):
                h.update(b)
                fo.write(b)
            fo.flush()
            if md5_of(fo) != h.hexdigest():
                raise OSError(f"{src}: the written copy does not match the bytes read (MD5)")
            got = os.fstat(fo.fileno()).st_size
            if got != size:
                raise OSError(f"{src}: size {got}, expected {size}")
            os.fchmod(fo.fileno(), stat.S_IMODE(os.fstat(fi.fileno()).st_mode) & ~0o222)
            os.utime(fo.fileno(), ns=(mtime_ns, mtime_ns))
            os.fsync(fo.fileno())
    C.atomic_put(dst, make)


def put_link(q, st, dst, size, mtime_ns):
    """Hard-link q (lstat st) to dst (temp + rename) when the link is still that file and usable → True; else dst untouched → False."""
    def make(tmp):
        os.link(q, tmp, follow_symlinks=False)
        t = usable(tmp, size, mtime_ns)
        if not t or (t.st_dev, t.st_ino) != (st.st_dev, st.st_ino):
            raise OSError(f"{q} changed while linking")
    try:
        C.atomic_put(dst, make)
        return True
    except OSError:
        return False


def _copy(root, view, todo, matches, t0):
    """Each file: its local copy is usable, else hard-linked from another job's usable copy, else copied from the original; then the
    view link is repointed at it. The original must still have the size and mtime from the check."""
    def one(item):
        rel, src, size, mtime_ns, version = item
        dst = local(root, rel, version)
        try:
            if look(src) != (size, mtime_ns, version):
                raise OSError("changed since the check")
            if usable(dst, size, mtime_ns):
                how = "had"
            elif rel in matches:
                if not put_link(*matches[rel], dst, size, mtime_ns):
                    raise OSError("verified copy changed while linking")
                how = "linked"
            else:
                put_copy(src, dst, size, mtime_ns)
                how = "copied"
            if look(src) != (size, mtime_ns, version):
                raise OSError("changed during the copy")
            C.atomic_link(dst, os.path.join(view, rel))
        except OSError as e:
            return "bad", f"{os.path.basename(rel)}: {e}"
        return how, size
    with ThreadPoolExecutor(min(PAR, 8)) as ex:
        res = list(ex.map(one, sorted(todo)))
    n = {k: sum(1 for h, _ in res if h == k) for k in ("copied", "linked", "had")}
    gb = sum(x for h, x in res if h == "copied") / 1024 ** 3
    bad = [x for h, x in res if h == "bad"]
    print(f"{time.strftime('%F %T')} inputs copied to local {view}: {len(res) - len(bad)}/{len(res)} files (new {n['copied']} "
          f"{gb:.1f} GB, hard-linked {n['linked']}, already present {n['had']}), {time.time() - t0:.0f} s"
          + (f"; {len(bad)} were not copied, reading in place ({'; '.join(bad[:3])})" if bad else ""))
    return 0



def manifest_inputs(data, manifest):
    """Read a pinned Store-side inventory, reject corrupted or nonrelative members."""
    import re
    if not re.fullmatch(re.escape(proto.INPUT_MANIFEST_DIR) + r"/[0-9a-f]{64}\.json", manifest):
        raise ValueError("invalid input list reference")
    with open(os.path.join(data, manifest), "rb") as f:
        raw = f.read()
    if hashlib.sha256(raw).hexdigest() != os.path.basename(manifest).removesuffix(".json"):
        raise ValueError("the pinned input list has changed")
    paths = json.loads(raw)
    if not isinstance(paths, list) or any(not isinstance(p, str) or any(x in ("", ".", "..") for x in p.split("/"))
                                          or glob.has_magic(p) for p in paths):
        raise ValueError("invalid entry in pinned input list")
    return [os.path.join(data, p) for p in dict.fromkeys(paths)]


def main(argv):
    if argv[:1] == ["prepare-manifest"] and len(argv) == 5:
        try:
            paths = manifest_inputs(argv[1], argv[4])
        except (OSError, ValueError) as e:
            print(f"cannot read pinned task inputs: {e}", file=sys.stderr)
            return proto.EXIT["run_unreadable"]
        if not paths:
            print(os.path.abspath(argv[1]))
            return 0
        return prepare(argv[1], argv[2], argv[3], paths)
    if argv[:1] == ["prepare"] and len(argv) >= 4:
        return prepare(argv[1], argv[2], argv[3], argv[4:])
    if argv[:1] == ["copy"] and len(argv) == 3:
        return copy(argv[1], argv[2])
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

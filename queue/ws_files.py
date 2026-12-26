"""Workspace inventory, sent metadata and completion markers."""
import json
import os
import re
import stat

import common as C
import proto as P


class Unsent(ValueError):
    """The workspace cannot be sent safely."""


def link_target(ws, rel):
    """Only internal links travel with the workspace. External inputs need an explicit mount."""
    p = os.path.join(ws, rel)
    t = os.path.realpath(p)
    if C.under(ws, t):
        raise Unsent(f"{rel} links to a directory that holds the workspace")
    if not C.under(t, ws):
        raise Unsent(f"{rel} links outside the workspace: use a ro mount for {t}")
    if C.under(p, t) or C.under(t, os.path.join(ws, P.WS_DIR)):
        raise Unsent(f"{rel} links to its parent or {P.WS_DIR}: {t}")
    if not os.path.exists(t):
        raise Unsent(f"{rel} points to {t}, which does not exist")
    return t


def via_link(ws, rel):
    """The first dir above rel in the workspace dir ws that is a symlink (relative to ws), or None."""
    parts = rel.split("/")[:-1]
    return next(("/".join(parts[:i]) for i in range(1, len(parts) + 1) if os.path.islink(os.path.join(ws, *parts[:i]))), None)


def scan(ws, links=None, *, exclude=(), directories=None):
    """Files under the workspace dir ws except its top-level proto.WS_DIR -> {rel: [size, mtime ns]}; its symlinks (to files or dirs)
    go into the dict links as {rel: real target} (link_target: one that cannot be sent -> Unsent); ws not a dir -> Unsent."""
    if not os.path.isdir(ws) or os.path.islink(ws):
        raise Unsent(f"no workspace dir {ws}")
    files, links = {}, {} if links is None else links

    found = []
    for p, x in C.walk_files(ws, skip=(P.WS_DIR,), exclude=exclude, dirs=found):
        rel = os.path.relpath(p, ws)
        if re.search(r"[\s\x00-\x1f\x7f*?\[]", rel):
            raise Unsent(f"{rel!r}: no whitespace, control characters, *, ? or [ in the names inside a workspace")
        if stat.S_ISLNK(x.st_mode):
            links[rel] = link_target(ws, rel)
        elif not stat.S_ISREG(x.st_mode):
            raise Unsent(f"{rel} is not a regular file")
        elif not os.access(p, os.R_OK):
            raise Unsent(f"cannot read {rel}")
        else:
            files[rel] = [x.st_size, x.st_mtime_ns]
    dirs = {os.path.relpath(d, ws) for d in found}
    if directories is not None:
        directories.update(dirs)
    if links:
        paths = files.keys() | links.keys()
        for rel, target in links.items():
            dest = os.path.relpath(target, ws)
            if dest not in paths and dest not in dirs:
                raise Unsent(f"{rel} points to an excluded source: {dest}")
    return files


def same(a, b):
    """Allow rounding to seconds only when one side actually has a coarse timestamp."""
    return (b is not None and a[0] == b[0] and a[2:] == b[2:] and
            (a[1] == b[1] or (a[1] % P.MTIME_RES == 0 or b[1] % P.MTIME_RES == 0)
             and a[1] // P.MTIME_RES == b[1] // P.MTIME_RES))


def complete(root, marker):
    """Missing means unfinished. A wrong file type or an IO failure must block scheduling."""
    if os.path.islink(root) or via_link(root, marker):
        raise OSError(f"linked completion directory: {root}/{marker}")
    try:
        st = os.lstat(os.path.join(root, marker))
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(st.st_mode):
        raise OSError(f"invalid completion marker: {os.path.join(root, marker)}")
    return True


def read_sent(ws):
    """proto.WS_SENT of the workspace dir -> dict, or None when absent."""
    try:
        if via_link(ws, P.WS_SENT):
            raise OSError("linked Store metadata")
        with open(os.path.join(ws, P.WS_SENT), opener=C.open_log) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def has_history(root):
    return C.exists(os.path.join(root, P.WS_SENT)) or C.exists(os.path.join(root, P.WS_DONE))


def write_sent(root, sent):
    if via_link(root, P.WS_SENT):
        raise OSError("linked Store metadata")
    C.atomic_write(os.path.join(root, P.WS_SENT), json.dumps(sent))
    C.fsync_paths([os.path.join(root, P.WS_DIR), root])


def marker_stamp(root, marker):
    if complete(root, marker):
        st = os.lstat(os.path.join(root, marker))
        return [st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_dev, st.st_ino]
    if C.exists(os.path.join(root, marker) + P.TMP):
        raise ValueError("pending Store completion marker")
    return None


def commit_step(root, marker):
    if marker_stamp(root, marker):
        raise ValueError("unexpected completion marker")
    path = os.path.join(root, marker)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "xb") as f:
        os.fsync(f.fileno())
    C.fsync_paths(dirs_up(root, [marker]))


def parents(rel):
    d = os.path.dirname(rel)
    while d:
        yield d
        d = os.path.dirname(d)


def dirs_up(ws, rels):
    out = {ws}
    for r in rels:
        out.update(os.path.join(ws, d) for d in parents(r))
    return sorted(out)


def data_dir(root):
    """Resolve the configured volume only. Children still require a link-free path."""
    return os.path.realpath(os.path.join(root, P.ROOT["data"]))


def identity(path, *, root=None, shared=False):
    """Keep device numbers local to a transfer. Durable receipts also bind to the configured volume."""
    st = os.lstat(path)
    if (not (stat.S_ISDIR(st.st_mode) or shared and stat.S_ISREG(st.st_mode))
            or st.st_uid != os.geteuid() or os.path.realpath(path) != os.path.abspath(path)):
        raise OSError(f"unsafe copy root: {path}")
    dev = st.st_dev
    if root is not None:
        data = data_dir(root)
        anchor = os.stat(data)
        if dev != anchor.st_dev or not C.under(os.path.abspath(path), data):
            raise OSError(f"copy outside executor volume: {path}")
        # On anonymous cluster mounts (BeeGFS), the same volume gets a
        # different device number per node. Bind to the data directory's
        # inode in a separate numeric namespace, after the local device check.
        if not os.statvfs(data).f_fsid:
            dev = -1 - anchor.st_ino
    return [dev, st.st_ino]


def owner_path(root, out):
    if not P.copy_root(out, shared=False):
        raise ValueError("invalid execution root")
    return os.path.join(root, P.ROOT["copies"], os.path.basename(out))


def owner(root, out, *, optional=False):
    """A receipt binds one admitted queue row to the actual directory. Missing differs from damaged."""
    path = owner_path(root, out)
    if os.path.realpath(path) != os.path.abspath(path):
        raise OSError("linked owner path")
    try:
        with open(path, "rb", opener=C.open_log) as f:
            st = os.fstat(f.fileno())
            if st.st_uid != os.geteuid() or st.st_nlink != 1 or st.st_mode & 0o077:
                raise OSError("unsafe copy record")
            row = json.load(f)
            after = os.lstat(path)
            if not os.path.samestat(st, after) or st.st_ctime_ns != after.st_ctime_ns:
                raise OSError("copy record replaced")
    except FileNotFoundError:
        if optional:
            return None
        raise OSError(f"missing copy record: {out}") from None
    except ValueError:
        raise OSError(f"invalid copy record: {out}") from None
    if (not isinstance(row, dict) or not re.fullmatch("[0-9a-f]{64}", str(row.get("proof")))
            or not isinstance(row.get("root"), list) or len(row["root"]) != 2
            or not all(type(n) is int for n in row["root"]) or "added" in row and not P.valid_stamp(row["added"])):
        raise OSError(f"invalid copy record: {out}")
    attempt = set(row) - {"proof", "root", "added", "request", "aliases"}
    if attempt and (attempt not in ({"launch"}, {"success"}) or "added" not in row
                    or not re.fullmatch("[0-9a-f]{64}", str(row[next(iter(attempt))]))):
        raise OSError("invalid execution evidence")
    return row


def bound(root, out, *, added=None, proof=None):
    row = owner(root, out)
    if (identity(os.path.join(data_dir(root), out), root=root) != row["root"]
            or proof is not None and row["proof"] != proof or added is not None and not P.same_submission(row, added)):
        raise OSError(f"execution copy changed: {out}")
    return row


def save_owner(root, out, row, **kwargs):
    path = owner_path(root, out)
    if os.path.realpath(path) != os.path.abspath(path):
        raise OSError("linked owner path")
    C.atomic_write(path, json.dumps(row), mode=0o600, **kwargs)
    C.fsync_paths([os.path.dirname(path), os.path.join(root, P.ROOT["state"])])


def execution(data, out, added=None):
    # Receipts stay on the site even when data is on another volume.
    root, name = os.path.split(os.path.abspath(data))
    root = os.path.realpath(root)
    if name != P.ROOT["data"]:
        raise OSError("invalid executor data root")
    row = bound(root, out, added=added)
    if "added" not in row:
        raise OSError("unconfirmed admission")
    return row


def begin(root, out, added, **kwargs):
    """Under the local queue lock. Keep only the hash of this launch capability."""
    row = bound(root, out, added=added)
    if "success" in row:
        raise OSError("already completed")
    nonce = os.urandom(P.LAUNCH_NONCE).hex()
    row["launch"] = P.digest([row["proof"], row["root"], added, nonce])
    save_owner(root, out, row, **kwargs)
    return nonce


def finish(root, out, added, nonce, success, **kwargs):
    row = bound(root, out, added=added)
    launch = P.digest([row["proof"], row["root"], added, nonce])
    if row.pop("launch", None) != launch:
        raise OSError("obsolete execution")
    if success:
        row["success"] = P.digest(["success", launch])
    save_owner(root, out, row, **kwargs)

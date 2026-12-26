"""Executor-only assembly. No network operations. Lock order is data, then queue for the final edit."""
import ctypes
import fcntl
import os
import re
import shutil
import stat
import tempfile
from contextlib import suppress

import common as C
import mounted
import proto as P
import ws_files as W


def rename(src, dst, *, exchange=False):
    """Linux atomic no-replace or exchange. Never emulate these with check-then-clobber."""
    libc = ctypes.CDLL(None, use_errno=True)
    if not hasattr(libc, "renameat2"):
        raise OSError("filesystem lacks safe delivery rename")
    if libc.renameat2(-100, os.fsencode(src), -100, os.fsencode(dst), 2 if exchange else 1):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), dst)


def area(root, out):
    return os.path.join(root, P.ROOT["inbox"], os.path.basename(out))


def check_area(path):
    dev, ino = W.identity(path)
    if os.lstat(path).st_mode & 0o077 or not re.fullmatch(f"{dev}-{ino}-[0-9a-f]{{32}}", os.path.basename(path)):
        raise OSError("unrecognized receiving directory")


def request_tag(a, nonce):
    return P.digest([nonce, a["out"], a["proof"], a.get("repair"), a.get("users"), a["roots"]])[:16]


def reserve(root, out, a):
    parent = area(root, out)
    if os.path.realpath(parent) != parent:
        raise ValueError("linked receiving area")
    os.makedirs(parent, mode=0o700, exist_ok=True)
    W.identity(parent)
    # Only the latest directory can commit. A late transport can only recreate a different inode.
    for old in os.scandir(parent):
        try:
            check_area(old.path)
        except OSError:
            continue
        try:
            release_area(old.path)
        except BlockingIOError:
            # Invalidate the address immediately. Never remove an open writer's files.
            rename(old.path, os.path.join(parent, old.name.rsplit("-", 1)[0] + "-" + os.urandom(16).hex()))
    temp = tempfile.mkdtemp(dir=parent)
    dev, ino = W.identity(temp)
    nonce = os.urandom(8).hex()
    name = f"{dev}-{ino}-{nonce}{request_tag(a, nonce)}"
    path = os.path.join(parent, name)
    rename(temp, path)
    os.mkdir(os.path.join(path, "inbox"), 0o700)
    return name


def inbox(root, out, name):
    if not isinstance(name, str) or not re.fullmatch("[0-9]+-[0-9]+-[0-9a-f]{32}", name):
        raise ValueError("invalid receiving address")
    return os.path.join(area(root, out), name, "inbox")


def seal(base, a):
    check_area(base)
    name = os.path.basename(base)
    if name[-16:] != request_tag(a, name[-32:-16]):
        raise ValueError("receiving request changed")
    incoming = os.path.join(base, "inbox")
    W.identity(incoming)
    fd = os.open(incoming, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rename(incoming, os.path.join(base, "sealed"))
    finally:
        os.close(fd)


def assemble(inv, base, diff, cache, ops):
    """Only verified numbered files cross from the private inbox into a new, empty tree."""
    incoming = os.path.join(base, "sealed")
    W.identity(incoming)
    tree = os.path.join(base, "tree")
    os.mkdir(tree, 0o700)
    slots = inv.slots()
    wanted = {r for rows in diff.values() for r in rows}
    files = [(r, os.path.join(incoming, slots[r]), row) for r, *row in inv.files if r in wanted]
    failed = ops.check_files(files, cache, ops.FileCount("recheck", len(files), cache=cache))
    if failed:
        raise ValueError(f"files missing after transfer: {failed[:3]}")
    dirs = {tree}
    for _, r, v in inv.members():
        if r not in wanted:
            continue
        p = os.path.join(tree, r)
        parent = p if v is None else os.path.dirname(p)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        dirs.update(os.path.join(tree, x) for x in W.parents(r))
        if v is None:
            dirs.add(p)
        elif isinstance(v, str):
            os.symlink(v, p)
        else:
            src = os.path.join(incoming, slots[r])
            row = mounted.rename_verified(src, p, cache.current.pop(src, None))
            if row:
                cache.current[p] = row
            if not ops.matches_file(p, *v[:3], cache=cache):
                raise ValueError(f"received member changed: {r}")
            C.fsync_paths([p])
    C.fsync_paths(sorted(dirs, key=len, reverse=True))
    return tree


def old_copy(root, inv, a):
    row = W.owner(root, inv.out, optional=True)
    path = os.path.join(root, P.ROOT["data"], inv.out)
    if "repair" in a or "stopped" in a:
        added = a["repair"]["added"] if "repair" in a else a["stopped"]
        return W.bound(root, inv.out, added=added)
    if row and "added" in row:
        raise ValueError("copy was already admitted")
    if os.path.lexists(path):
        if not row or W.identity(path) != row["root"]:
            raise ValueError(f"unexpected entries in unowned workspace: {inv.out}")
        return row
    return None


def retire(root, inv, old, base):
    """An unaccepted private tree can only move aside under the original inode witness."""
    path = os.path.join(root, P.ROOT["data"], inv.out)
    if W.identity(path) != old["root"]:
        raise OSError("copy replaced")
    rename(path, os.path.join(base, "previous"))
    C.fsync_paths([os.path.dirname(path)])


def install(root, inv, a, old, diff, tree):
    data = os.path.join(root, P.ROOT["data"])
    top = os.path.join(data, P.WS_COPIES)
    os.makedirs(top, exist_ok=True)
    W.identity(top)
    for b in inv.shared:
        if b not in diff:
            continue
        dst = os.path.join(data, b)
        rename(os.path.join(tree, b), dst, exchange=os.path.lexists(dst))
        C.fsync_paths([top])
    if "repair" in a:
        # Only missing ordinary members and authorized shared links. Writable roots are never visited.
        for r in sorted(diff.get(inv.out, ())):
            src, dst = os.path.join(tree, r), os.path.join(data, r)
            if W.via_link(data, r):
                raise ValueError(f"linked parent: {r}")
            if stat.S_ISDIR(os.lstat(src).st_mode):
                os.mkdir(dst)
            else:
                rename(src, dst, exchange=os.path.islink(dst))
            C.fsync_paths([os.path.dirname(dst)])
    elif inv.out in diff:
        if old:
            retire(root, inv, old, os.path.dirname(tree))
        src = os.path.join(tree, inv.out)
        W.save_owner(root, inv.out, dict(proof=a["proof"], root=W.identity(src)))
        rename(src, os.path.join(data, inv.out))
        C.fsync_paths([top, data])


def release_area(path):
    with suppress(FileNotFoundError):
        check_area(path)
        for entry in os.scandir(path):
            if entry.is_dir(follow_symlinks=False):
                fd = os.open(entry.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    os.close(fd)
        shutil.rmtree(path)

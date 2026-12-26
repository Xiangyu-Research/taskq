"""Executor-only assembly. No network operations. Lock order is data, then queue for the final edit."""
import ctypes
import fcntl
import os
import re
import shutil
import stat
import tempfile
from contextlib import contextmanager, suppress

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
    with os.scandir(parent) as entries:
        previous = list(entries)
    for old in previous:
        try:
            check_area(old.path)
        except OSError:
            continue
        with exclusive(old.path):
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


@contextmanager
def exclusive(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def seal(base, a):
    check_area(base)
    name = os.path.basename(base)
    if name[-16:] != request_tag(a, name[-32:-16]):
        raise ValueError("receiving request changed")
    incoming = os.path.join(base, "inbox")
    W.identity(incoming)
    with exclusive(incoming):
        rename(incoming, os.path.join(base, "sealed"))


def assemble(inv, base, diff, cache, ops):
    """Only verified numbered files cross from the private inbox into a new, empty tree."""
    incoming = os.path.join(base, "sealed")
    W.identity(incoming)
    tree = os.path.join(base, "tree")
    os.mkdir(tree, 0o700)
    slots = inv.slots()
    wanted = {r for rows in diff.values() for r in rows}
    files = []
    dirs = {tree}
    for _, r, v in inv.members():
        if r not in wanted:
            continue
        p = os.path.join(tree, r)
        parent = p if v is None else os.path.dirname(p)
        if parent not in dirs:
            os.makedirs(parent, mode=0o700, exist_ok=True)
            dirs.update(os.path.join(tree, x) for x in W.parents(r))
        if v is None:
            dirs.add(p)
        elif isinstance(v, str):
            os.symlink(v, p)
        else:
            src = os.path.join(incoming, slots[r])
            try:
                st = os.lstat(src)
                if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
                    raise ValueError(f"invalid received member: {r}")
                rename(src, p)
            except FileNotFoundError:
                raise ValueError(f"files missing after transfer: {r}") from None
            files.append((r, p, v[:3]))
    failed = ops.check_files(files, cache, ops.FileCount("recheck", len(files), cache=cache))
    if failed:
        raise ValueError(f"files missing after transfer: {failed[:3]}")
    # The tunnel already fsynced every sealed file. Persist directory entries after the local moves.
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
        for name in os.listdir(path):
            child = os.path.join(path, name)
            if stat.S_ISDIR(os.lstat(child).st_mode):
                with exclusive(child):
                    pass
        shutil.rmtree(path)


def references(data):
    """Check live executor rows too. A delayed cold list cannot override a later queue admission."""
    import taskq
    refs = {}
    for row in taskq.read_tasks():
        sp = row.get("spec") or {}
        for m in (sp.get("params", {}).get("mounted") or {}).get("mounts", ()):
            if m["mode"] == "ro":
                p = os.path.join(data, sp["out"], m["target"])
                if os.path.islink(p):
                    dest = os.path.relpath(os.path.realpath(p), data)
                    refs.setdefault(dest, set()).add(row["key"])
    return refs


def busy_copies(a, changed, ops):
    """Under the local queue lock, only exact idle holders may change an input."""
    import taskq
    key, repair = a["key"], a.get("repair")
    added = repair["added"] if repair else a["stopped"]
    state = P.S_INPUT if repair else P.S_STOPPED
    idle = {t["key"]: t for t in ops.local_status()["tasks"]
            if t["state"] == state and not (t.get("worker") or t.get("worker_held") or t.get("control_error"))}
    row = idle.get(key)
    if not P.same_submission(row, added) or not taskq.ST().no_claim(key):
        return [key]
    if not repair:
        return []
    if not row.get("input_since") or row["input_since"] != repair["input_since"]:
        return [key]
    users = {k: stamp for b in changed for k, stamp in repair["users"].get(b, {}).items()}
    return sorted(k for k, stamp in users.items() if not P.same_submission(idle.get(k), stamp)
                  or not idle[k].get("input_since") or not taskq.ST().no_claim(k))


def compare(data, inv, cache, ops, *, inputs=False, check="precheck", skip_private=False):
    """Read-only. Report differences grouped by the declaring root, including empty directories."""
    out = inv.out
    wanted = {r: (base, v) for base, r, v in inv.members(inputs=inputs)}
    rw = {b for b, (mode, _) in inv.roots.items() if mode == "rw"}
    changes = {}
    files = []
    def change(path):
        changes.setdefault(wanted[path][0], []).append(path)

    def inspect(path):
        p = os.path.join(data, path)
        if inputs and path in rw:
            if os.path.islink(p):
                raise ops.Bad(f"linked writable root: {path}")
            return
        if path not in wanted:
            if inputs and C.under(path, out):
                return
            raise ops.Bad(f"workspace copy contains unexpected entries: {path}; keeping the copy for inspection")
        _, value = wanted[path]
        st = os.lstat(p)
        if value is None and stat.S_ISDIR(st.st_mode):
            for n in os.listdir(p):
                inspect(os.path.join(path, n))
        elif isinstance(value, str) and stat.S_ISLNK(st.st_mode):
            if os.readlink(p) != value:
                change(path)
        elif isinstance(value, list) and stat.S_ISREG(st.st_mode):
            files.append([path, *value[:3]])
        else:
            raise ops.Bad(f"unexpected mount type: {path}")
        seen.add(path)

    seen = set()
    for b in (out, *inv.shared):
        if b == out and skip_private:
            continue
        if C.exists(os.path.join(data, b)) or os.path.islink(os.path.join(data, b)):
            inspect(b)
    for r in wanted.keys() - seen:
        change(r)
    for r in ops.absent(data, files, cache=cache, check=check):
        change(r)
    return changes


def authorize(a, inv, diff, data, ops):
    import taskq
    key = a["key"]
    if "repair" not in a and "stopped" not in a:
        if taskq.find_task(key):
            raise ops.Bad("refusing to replace a queued execution copy")
        return sorted({k for b in diff for k in a["users"].get(b, ())})
    if "repair" in a and "stopped" in a:
        raise ops.Bad("ambiguous copy request")
    if not os.path.isdir(os.path.join(data, inv.out)):
        raise ops.Bad("missing execution copy")
    if busy := busy_copies(a, diff, ops):
        return busy
    if "stopped" in a:
        if diff:
            raise ops.Bad("stopped workspace file, directory or link changed")
        return []
    for r in diff.get(inv.out, ()):
        p = os.path.join(data, r)
        if os.path.lexists(p):
            if not os.path.islink(p):
                raise ops.Bad("refusing to replace a changed private file")
            dest = os.path.normpath(os.path.join(os.path.dirname(r), os.readlink(p)))
            if dest not in a["repair"].get("previous", ()):
                raise ops.Bad(f"workspace link changed: {r}")
    return []


def prepare(a, ops):
    """Reserve an isolated receiver or finish its exact request. Compare never repairs a tree."""
    import ws
    R = ops.root()
    data = ops.sub(R, "data")
    if a["out"] != ws.mounted_copy(a["key"]):
        raise ops.Bad("invalid workspace root")
    inv = mounted.Inventory(a)
    inputs = "repair" in a or "stopped" in a
    if not inputs and not re.fullmatch("[a-f0-9]{64}", a.get("proof", "")):
        raise ops.Bad("missing initial delivery proof")
    cache = mounted.Verified()
    scopes = {b: mounted.Verified(R, b) for b in (inv.out, *inv.shared)}
    with ops.lock(R):
        if os.path.islink(os.path.join(data, P.WS_COPIES)):
            raise ops.Bad("invalid copy directory")
        old = old_copy(R, inv, a)
        for index in scopes.values():
            index.load()
            cache.previous.update(index.previous)
        replace = old and not inputs and old["proof"] != a["proof"]
        diff = compare(data, inv, cache, ops, inputs=inputs, skip_private=replace, check=a.get("check", "precheck"))
        if busy := authorize(a, inv, diff, data, ops):
            return dict(busy=busy)
        if "stopped" in a:
            return dict(missing=[])
        # Replacement needs every file in the root, even those still matching in the old copy.
        if not inputs and any(b not in inv.shared for b in diff):
            diff = {b: v for b, v in diff.items() if b in inv.shared}
            diff[inv.out] = [r for b, r, _ in inv.members() if b not in inv.shared]
        for b in set(inv.shared).intersection(diff):
            p = os.path.join(data, b)
            if os.path.lexists(p):
                st = os.lstat(p)
                if scopes[b].previous.get("") != [st.st_dev, st.st_ino]:
                    raise ops.Bad(f"cannot replace unowned shared input: {b}")
            diff[b] = [r for base, r, _ in inv.members() if base == b]
        if "inbox" not in a:
            paths = {r for group in diff.values() for r in group}
            missing = [r for r, *_ in inv.files if r in paths]
            return dict(missing=missing, changed=sorted(diff), free=shutil.disk_usage(data).free,
                        inbox=reserve(R, inv.out, a))
        base = os.path.dirname(inbox(R, inv.out, a["inbox"]))
        seal(base, a)
    with exclusive(base):
        try:
            tree = assemble(inv, base, diff, cache, ops)
            with ops.lock(R):
                check_area(base)
                return commit(R, data, inv, a, old, diff, tree, scopes, cache, ops)
        finally:
            release_area(base)


def commit(R, data, inv, a, old, diff, tree, scopes, cache, ops):
    import taskq
    with taskq.Lock():
        if old_copy(R, inv, a) != old:
            raise ops.Bad("workspace changed while receiving")
        if busy := authorize(a, inv, diff, data, ops):
            return dict(busy=busy)
        if changed := set(inv.shared).intersection(diff):
            refs = references(data)
            for b in changed:
                permitted = set(a.get("repair", {}).get("users", {}).get(b, ())) | {a["key"]}
                if other := refs.get(b, set()) - permitted:
                    return dict(busy=sorted(other))
                path = os.path.join(data, b)
                if os.path.lexists(path):
                    st = os.lstat(path)
                    if scopes[b].previous.get("") != [st.st_dev, st.st_ino]:
                        raise ops.Bad(f"shared input changed: {b}")
        install(R, inv, a, old, diff, tree)
    for path, row in list(cache.current.items()):
        if C.under(path, tree):
            cache.current[os.path.join(data, os.path.relpath(path, tree))] = row
    inputs = "repair" in a
    if compare(data, inv, cache, ops, inputs=inputs, check="recheck"):
        raise ops.Bad("workspace changed before acceptance")
    for _, r, value in inv.members(inputs=inputs):
        if isinstance(value, str) and not C.exists(os.path.join(data, r)):
            raise ops.Bad(f"dangling or cyclic workspace link: {r}")
    for b, index in scopes.items():
        p = os.path.join(data, b)
        st = os.lstat(p)
        index.current = {k: v for k, v in cache.current.items() if C.under(k, p)}
        if inputs and b == inv.out:
            index.current = {**index.previous, **index.current}
        index.current[""] = [st.st_dev, st.st_ino]
        index.save()
    return dict(missing=[], private_bytes=C.du([os.path.join(data, inv.out)])[0])

"""Executor-only assembly. No network operations. Lock order is data, then queue for the final edit."""
import ctypes
import errno
import fcntl
from functools import lru_cache
import json
import os
import re
import shutil
import stat
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager, suppress

import common as C
import proto as P
import ws_files as W


def atomic_rename(src, dst, *, exchange=False):
    """Linux atomic no-replace or exchange. Never emulate these with check-then-clobber."""
    libc = ctypes.CDLL(None, use_errno=True)
    if not hasattr(libc, "renameat2"):
        raise OSError(errno.ENOSYS, "filesystem lacks safe delivery rename")
    if libc.renameat2(-100, os.fsencode(src), -100, os.fsencode(dst), 2 if exchange else 1):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), dst)


@lru_cache(maxsize=16)
def _exclusive_dirs(parent, device):
    """BeeGFS rejects a directory rename even onto an empty directory."""
    with tempfile.TemporaryDirectory(dir=parent) as probe:
        src, dst = (tempfile.mkdtemp(dir=probe) for _ in range(2))
        if os.stat(probe).st_dev != device:
            return False
        try:
            os.rename(src, dst)
        except FileExistsError:
            return True
        return False


def rename(src, dst, *, replace_link_at=None):
    """Executor-only installation under the placement lock or inside an isolated receiver."""
    try:
        return atomic_rename(src, dst, exchange=replace_link_at is not None)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.EOPNOTSUPP, errno.ENOSYS):
            raise
    st = os.lstat(src)
    if stat.S_ISDIR(st.st_mode):
        if replace_link_at is not None or not _exclusive_dirs(os.path.dirname(dst), st.st_dev):
            raise OSError(errno.EOPNOTSUPP, "no exclusive directory rename", dst)
        os.rename(src, dst)
        return
    # Plain rename can overwrite files on these same volumes. Link creation
    # is exclusive. A crash before unlink leaves two names and blocks admission.
    if replace_link_at is not None:
        old = os.lstat(dst)
        if not stat.S_ISLNK(old.st_mode):
            raise FileExistsError(dst)
        # Only a previously authorized mount link can be repaired. Preserve
        # anything displaced outside the disposable receiver on interruption.
        holding = tempfile.mkdtemp(dir=quarantine_dir(replace_link_at))
        saved = os.path.join(holding, "previous")
        os.rename(dst, saved)
        if not os.path.samestat(old, os.lstat(saved)):
            raise OSError(f"changed mount preserved at {saved}")
    os.link(src, dst, follow_symlinks=False)
    os.unlink(src)
    if replace_link_at is not None:
        os.unlink(saved)
        os.rmdir(holding)


def receivers(root):
    return os.path.join(W.data_dir(root), os.path.basename(P.ROOT["inbox"]))


def area(root, out):
    return os.path.join(receivers(root), os.path.basename(out))


def check_area(path):
    dev, ino = W.identity(path)
    if os.lstat(path).st_mode & 0o077 or not re.fullmatch(f"{dev}-{ino}-[0-9a-f]{{64}}", os.path.basename(path)):
        raise OSError("unrecognized receiving directory")


def request_tag(a, nonce):
    fields = [nonce, a["out"], a["proof"], a.get("repair"), a.get("users"), a["roots"]]
    return P.digest(fields + ([a["prepare"]] if a.get("prepare") else []))[:16]


def revoke(parent, tag="", *, address=None):
    """Data lock held. Detach even a locked receiver. An assembler must re-open its address to commit."""
    if os.path.realpath(parent) != parent:
        raise ValueError("linked receiving area")
    if not os.path.exists(parent):
        return
    for name in os.listdir(parent):
        if address and name != address or not name.split("-")[-1].startswith(tag):
            continue
        path = os.path.join(parent, name)
        try:
            check_area(path)
        except FileNotFoundError:
            continue
        except OSError as exc:
            print(f"preserving unverified receiver {path}: {exc}", file=sys.stderr)
            continue
        try:
            with exclusive(path):
                release_area(path)
        except BlockingIOError:
            rename(path, os.path.join(parent, name.rsplit("-", 1)[0] + "-" + os.urandom(32).hex()))
    C.fsync_paths([parent])


def reserve(root, out, a, inv, missing):
    parent = area(root, out)
    if os.path.realpath(parent) != parent:
        raise ValueError("linked receiving area")
    os.makedirs(parent, mode=0o700, exist_ok=True)
    W.identity(parent)
    temp = tempfile.mkdtemp(dir=parent)
    dev, ino = W.identity(temp)
    nonce = os.urandom(8).hex()
    name = f"{dev}-{ino}-{a['proof'][:32]}{nonce}{request_tag(a, nonce)}"
    path = os.path.join(parent, name)
    try:
        rename(temp, path)
    except OSError:
        with suppress(OSError):
            os.rmdir(temp)
        raise
    incoming = os.path.join(path, "inbox")
    os.mkdir(incoming, 0o700)
    # Only isolated, verified files survive a directed move. The ordinary
    # assembler verifies them again against the final Store inventory.
    slots = inv.slots()
    wanted = set(missing)
    for prev in os.listdir(parent):
        if prev == name:
            continue
        base = os.path.join(parent, prev)
        ready = os.path.join(base, "prepared")
        if os.path.isdir(ready):
            check_area(base)
            with exclusive(base):
                W.identity(ready)
                for row in inv.files:
                    r = row[0]
                    if r not in wanted:
                        continue
                    try:
                        rename(os.path.join(ready, P.digest(row)), os.path.join(incoming, slots[r]))
                        wanted.remove(r)
                    except FileNotFoundError:
                        pass
        revoke(parent, address=prev)
    missing[:] = [r for r in missing if r in wanted]
    return name


def address(name):
    if not isinstance(name, str) or not re.fullmatch("[0-9]+-[0-9]+-[0-9a-f]{64}", name):
        raise ValueError("invalid receiving address")
    return name


def inbox(root, out, name):
    """The sender builds a remote path. Only the receiver can resolve its data volume."""
    return os.path.join(root, P.ROOT["inbox"], os.path.basename(out), address(name), "inbox")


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
    if name[-64:-32] != a["proof"][:32] or name[-16:] != request_tag(a, name[-32:-16]):
        raise ValueError("receiving request changed")
    incoming = os.path.join(base, "inbox")
    W.identity(incoming)
    with exclusive(incoming):
        rename(incoming, os.path.join(base, "sealed"))


def preparations(root):
    """Only sealed receiver trees count. The sender gets a report, never an execution proof."""
    import ws
    result = {}
    parent = receivers(root)
    if not os.path.isdir(parent) or os.path.realpath(parent) != parent:
        return result
    for area_entry in os.scandir(parent):
        if not area_entry.is_dir(follow_symlinks=False):
            continue
        for item in os.scandir(area_entry.path):
            try:
                base = item.path
                check_area(base)
                W.identity(os.path.join(base, "prepared"))
                with open(os.path.join(base, P.PREPARED_RECEIPT), opener=C.open_log) as f:
                    row = json.load(f)
                key = row["key"]
                if (area(root, ws.mounted_copy(key)) == area_entry.path and isinstance(row["id"], str)
                        and type(row["private"]) is int and row["private"] >= 0
                        and isinstance(row["shared"], list) and all(P.copy_root(p, shared=True) for p in row["shared"])):
                    result[key] = dict(row, address=item.name, expired=time.time() - row["at"] >= P.INTENT_KEEP)
            except (OSError, ValueError, TypeError, KeyError):
                continue
    return result


def prepare_only(inv, base, diff, cache, ops, a):
    """Keep an unclaimable receiver. Never publish a root, receipt or queue entry here."""
    wanted = {r for rows in diff.values() for r in rows}
    slots, sealed = inv.slots(), os.path.join(base, "sealed")
    W.identity(sealed)
    files = []
    for row in inv.files:
        if row[0] not in wanted:
            continue
        src = os.path.join(sealed, slots[row[0]])
        st = os.lstat(src)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
            raise ValueError("invalid prepared member")
        dst = os.path.join(sealed, P.digest(row))
        rename(src, dst)
        files.append((row[0], dst, row[1:]))
    if ops.check_files(files, cache, ops.FileCount("recheck", len(files), cache=cache)):
        raise ValueError("prepared copy failed verification")
    rename(sealed, os.path.join(base, "prepared"))
    shared = sorted(set(inv.shared).intersection(diff))
    private = sum(v[0] for b, r, v in inv.members() if b not in inv.shared and r in wanted and isinstance(v, list))
    row = dict(id=a["prepare"], key=a["key"], private=private, shared=shared, at=time.time())
    C.atomic_write(os.path.join(base, P.PREPARED_RECEIPT), json.dumps(row), mode=0o600)
    C.fsync_paths([os.path.join(base, "prepared"), base])
    return dict(missing=[], prepared=True)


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
    path = os.path.join(W.data_dir(root), inv.out)
    if "repair" in a or "stopped" in a:
        added = a["repair"]["added"] if "repair" in a else a["stopped"]
        return W.bound(root, inv.out, added=added)
    if row and "added" in row:
        raise ValueError("copy was already admitted")
    if os.path.lexists(path):
        if not row or W.identity(path, root=root) != row["root"]:
            raise ValueError(f"unexpected entries in unowned workspace: {inv.out}")
        return row
    return None


def retire(root, inv, old, base):
    """An unaccepted private tree can only move aside under the original inode witness."""
    path = os.path.join(W.data_dir(root), inv.out)
    if W.identity(path, root=root) != old["root"]:
        raise OSError("copy replaced")
    rename(path, os.path.join(base, "previous"))
    C.fsync_paths([os.path.dirname(path)])


def quarantine_dir(root):
    dest = os.path.join(W.data_dir(root), os.path.basename(P.ROOT["quarantine"]))
    if os.path.realpath(dest) != dest:
        raise ValueError("linked quarantine")
    os.makedirs(dest, mode=0o700, exist_ok=True)
    return dest


def quarantine(root, path):
    dest = quarantine_dir(root)
    saved = os.path.join(dest, os.path.basename(path) + "-" + os.urandom(16).hex())
    rename(path, saved)
    C.fsync_paths([dest, os.path.dirname(path), os.path.dirname(dest)])
    return saved


def shared_path(root, rel):
    if not P.copy_root(rel, shared=True):
        raise ValueError(f"not a shared version: {rel}")
    path = os.path.join(root, P.ROOT["shared"], os.path.basename(rel))
    if os.path.realpath(path) != path:
        raise ValueError(f"linked shared receipt: {rel}")
    return path


def remember_shared(root, rel, path, members):
    """Persist the verified inventory before publication. Only the local hash cache is disposable."""
    receipt = shared_path(root, rel)
    body = [W.identity(path, root=root, shared=True), {k: v and v[:3] for k, v in members.items()}]
    C.atomic_write(receipt, json.dumps([P.digest([rel, body]), body], separators=(",", ":")), mode=0o600)
    C.fsync_paths([os.path.dirname(receipt), os.path.join(root, P.ROOT["state"])])


def shared_owner(root, rel, path):
    with open(shared_path(root, rel), opener=C.open_log) as f:
        record = json.load(f)
    if not isinstance(record, list) or len(record) != 2 or record[0] != P.digest([rel, record[1]]):
        raise ValueError(f"damaged shared receipt: {rel}")
    identity, members = record[1]
    if identity != W.identity(path, root=root, shared=True):
        raise ValueError(f"unknown cache owner: {rel}")
    return identity, members


def collect(root, rel, ops):
    """Under the placement lock, detach an unreferenced root and delete only a complete copy."""
    import mounted
    receipt = shared_path(root, rel)
    path = os.path.join(W.data_dir(root), rel)
    if os.path.realpath(os.path.dirname(path)) != os.path.dirname(path):
        raise ValueError(f"linked cache parent: {rel}")
    if os.path.lexists(path):
        identity, members = shared_owner(root, rel, path)
        saved = quarantine(root, path)
        parent, name = os.path.split(saved)
        roots = {name: ("ro", members)}
        if W.identity(saved, root=root, shared=True) != identity or compare(parent, roots, mounted.Verified(), ops):
            print(f"gc: preserved changed input {rel} at {saved}", file=sys.stderr)
        else:
            if os.path.isdir(saved):
                shutil.rmtree(saved)
            else:
                os.unlink(saved)
            C.fsync_paths([parent])
    with suppress(FileNotFoundError):
        os.unlink(receipt)
    mounted.Verified(root, rel).discard()


def install(root, inv, a, old, diff, tree):
    data = W.data_dir(root)
    top = os.path.join(data, P.WS_COPIES)
    os.makedirs(top, exist_ok=True)
    W.identity(top)
    for b in inv.shared:
        if b not in diff:
            continue
        dst = os.path.join(data, b)
        src = os.path.join(tree, b)
        if os.path.lexists(dst):
            # Never leave displaced, possibly foreign members under a disposable receiver.
            quarantine(root, dst)
        remember_shared(root, b, src, inv.roots[b][1])
        rename(src, dst)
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
                rename(src, dst, replace_link_at=root if os.path.islink(dst) else None)
            C.fsync_paths([os.path.dirname(dst)])
    elif inv.out in diff:
        if old:
            retire(root, inv, old, os.path.dirname(tree))
        src = os.path.join(tree, inv.out)
        # The queue cannot identify mounts before admission or after row removal.
        aliases = [r for b, r, v in inv.members() if b == inv.out and isinstance(v, str)
                   and os.path.normpath(os.path.join(os.path.dirname(r), v)) in inv.shared]
        W.save_owner(root, inv.out, dict(request=a["proof"], proof=P.digest([a["proof"], a["inbox"]]),
                                         aliases=aliases, root=W.identity(src, root=root)))
        rename(src, os.path.join(data, inv.out))
        C.fsync_paths([top, data])


def release_area(path):
    with suppress(FileNotFoundError), ExitStack() as locks:
        check_area(path)
        for name in os.listdir(path):
            child = os.path.join(path, name)
            if stat.S_ISDIR(os.lstat(child).st_mode):
                locks.enter_context(exclusive(child))
        shutil.rmtree(path)


def references(root):
    """Check live executor rows too. A delayed cold list cannot override a later queue admission."""
    import taskq
    data = W.data_dir(root)
    refs = {}
    known = {}
    for row in taskq.read_tasks():
        sp = row.get("spec") or {}
        known[sp.get("out")] = row["key"]
        for m in (sp.get("params", {}).get("mounted") or {}).get("mounts", ()):
            if m["mode"] == "ro":
                p = os.path.join(data, sp["out"], m["target"])
                if os.path.islink(p):
                    dest = os.path.relpath(os.path.realpath(p), data)
                    refs.setdefault(dest, set()).add(row["key"])
    top = os.path.join(data, P.WS_COPIES)
    if os.path.isdir(top):
        W.identity(top)
        for name in os.listdir(top):
            out = os.path.join(P.WS_COPIES, name)
            if not P.copy_root(out, shared=False) or out in known:
                continue
            owner = W.bound(root, out)
            for r in owner["aliases"]:
                if not C.under(r, out) or C.rel_under(r) != r:
                    raise ValueError(f"invalid mount reference: {r}")
                link = os.path.join(data, r)
                dest = os.path.normpath(os.path.join(os.path.dirname(r), os.readlink(link)))
                if not P.copy_root(dest, shared=True):
                    raise ValueError(f"invalid shared reference: {r}")
                refs.setdefault(dest, set()).add(out)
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


def compare(data, roots, cache, ops, *, inputs=False, check="precheck", skip_private=False):
    """Read-only. Report differences grouped by the declaring root, including empty directories."""
    import mounted
    wanted = {r: (base, v) for base, r, v in mounted.members(roots, inputs=inputs)}
    rw = {b for b, (mode, _) in roots.items() if mode == "rw"}
    changes = {}
    files = []
    def change(path):
        changes.setdefault(wanted[path][0], []).append(path)

    def inspect(path, shared):
        p = os.path.join(data, path)
        if inputs and path in rw:
            if os.path.islink(p):
                raise ops.Bad(f"linked writable root: {path}")
            return
        if path not in wanted:
            if shared:
                changes.setdefault(shared, []).append(path)
                return
            if inputs:
                return
            raise ops.Bad(f"workspace copy contains unexpected entries: {path}; keeping the copy for inspection")
        _, value = wanted[path]
        st = os.lstat(p)
        if value is None and stat.S_ISDIR(st.st_mode):
            for n in os.listdir(p):
                inspect(os.path.join(path, n), shared)
        elif isinstance(value, str) and stat.S_ISLNK(st.st_mode):
            if os.readlink(p) != value:
                change(path)
        elif isinstance(value, list) and stat.S_ISREG(st.st_mode):
            files.append([path, *value[:3]])
        elif shared:
            change(path)
        else:
            raise ops.Bad(f"unexpected mount type: {path}")
        seen.add(path)

    seen = set()
    for b, (mode, _) in roots.items():
        if mode == "rw" or mode == "private" and skip_private:
            continue
        if C.exists(os.path.join(data, b)) or os.path.islink(os.path.join(data, b)):
            inspect(b, b if mode == "ro" else None)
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
    import mounted
    R = ops.root()
    data = W.data_dir(R)
    if a["out"] != ws.mounted_copy(a["key"]):
        raise ops.Bad("invalid workspace root")
    inv = mounted.Inventory(a)
    inputs = "repair" in a or "stopped" in a
    if not inputs and not re.fullmatch("[a-f0-9]{64}", a.get("proof", "")):
        raise ops.Bad("missing initial delivery proof")
    if a.get("prepare") and inputs:
        raise ops.Bad("only new deliveries can be prepared")
    if "cancel" in a:
        with ops.lock(R):
            revoke(area(R, inv.out), address=a["cancel"])
        return dict(missing=[])
    cache = mounted.Verified()
    scopes = {b: mounted.Verified(R, b) for b in (inv.out, *inv.shared)}
    with ops.lock(R):
        if os.path.islink(os.path.join(data, P.WS_COPIES)):
            raise ops.Bad("invalid copy directory")
        old = old_copy(R, inv, a)
        if a.get("prepare") and old is not None:
            raise ops.Bad("copy already exists at preparation target")
        for b, index in scopes.items():
            path = os.path.join(data, b)
            if b != inv.out and os.path.lexists(path):
                shared_owner(R, b, path)
            index.load()
            cache.previous.update(index.previous)
        replace = old and not inputs and old.get("request") != a["proof"]
        diff = compare(data, inv.roots, cache, ops, inputs=inputs, skip_private=replace, check=a.get("check", "precheck"))
        if busy := authorize(a, inv, diff, data, ops):
            return dict(busy=busy)
        if "stopped" in a:
            return dict(missing=[])
        if not inputs and not diff and old and "inbox" not in a:
            revoke(area(R, inv.out))
            return installed(R, data, inv.out)
        # Replacement needs every file in the root, even those still matching in the old copy.
        if not inputs and any(b not in inv.shared for b in diff):
            diff = {b: v for b, v in diff.items() if b in inv.shared}
            diff[inv.out] = [r for b, r, _ in inv.members() if b not in inv.shared]
        for b in set(inv.shared).intersection(diff):
            diff[b] = [r for base, r, _ in inv.members() if base == b]
        if "inbox" not in a:
            paths = {r for group in diff.values() for r in group}
            missing = [r for r, *_ in inv.files if r in paths]
            return dict(missing=missing, changed=sorted(diff), free=shutil.disk_usage(data).free,
                        inbox=reserve(R, inv.out, a, inv, missing))
        base = os.path.join(area(R, inv.out), address(a["inbox"]))
        seal(base, a)
    with exclusive(base):
        if a.get("prepare"):
            return prepare_only(inv, base, diff, cache, ops, a)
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
            refs = references(R)
            for b in changed:
                permitted = set(a.get("repair", {}).get("users", {}).get(b, ())) | {a["key"], inv.out}
                if other := refs.get(b, set()) - permitted:
                    return dict(busy=sorted(other))
                path = os.path.join(data, b)
                if os.path.lexists(path):
                    shared_owner(R, b, path)
        install(R, inv, a, old, diff, tree)
    for path, row in list(cache.current.items()):
        if C.under(path, tree):
            cache.current[os.path.join(data, os.path.relpath(path, tree))] = row
    inputs = "repair" in a
    if compare(data, inv.roots, cache, ops, inputs=inputs, check="recheck"):
        raise ops.Bad("workspace changed before acceptance")
    for _, r, value in inv.members(inputs=inputs):
        if isinstance(value, str) and not C.exists(os.path.join(data, r)):
            raise ops.Bad(f"dangling or cyclic workspace link: {r}")
    for b, index in scopes.items():
        p = os.path.join(data, b)
        index.current = {k: v for k, v in cache.current.items() if C.under(k, p)}
        if inputs and b == inv.out:
            index.current = {**index.previous, **index.current}
        index.save()
    return installed(R, data, inv.out)


def installed(root, data, out):
    return dict(missing=[], proof=W.bound(root, out)["proof"], private_bytes=C.du([os.path.join(data, out)])[0])

"""Workspace copies coming back (queue/ws.py): what was sent (proto.WS_SENT), the copy's listing over there and the workspace dir as it
is now -> what to take, keep beside (proto.WS_FROM) or delete, and putting that in place with the done markers last. Stdlib, proto
and common only: it runs on the store.
An entry is [size, mtime ns] for a file or the target (relative to the workspace dir) for a link; absent is None. Links sent with
the workspace stay as they were on the store. A new link inside the copy comes back as a relative link."""
import json
import os
import re
import shutil
import stat

import common as C
import proto as P


class Unsent(Exception):
    """The workspace cannot be sent or merged safely."""


def own(rel):
    """taskq's own paths in a workspace dir, never taken from a copy: the done markers (written last by the store), the inbox and the
    sent list."""
    return any(rel == x or rel.startswith(x + "/") for x in (P.WS_DONE, P.WS_IN, P.WS_SENT, P.WS_RECEIPT))


def link_target(ws, rel):
    """The symlink rel in the workspace dir ws -> the real path it points to: a file or dir in the copy or an external
    input that does not hold ws or the home dir; a dangling link or anything else -> Unsent with the reason."""
    p = os.path.join(ws, rel)
    t, w = os.path.realpath(p), os.path.realpath(ws)
    if not os.path.exists(t):
        raise Unsent(f"{rel} is a link to {os.readlink(p)}, which does not exist: fix or remove the link")
    if C.under(w, t):
        raise Unsent(f"{rel} is a link to {t}, which holds the workspace: link something inside it instead")
    home = os.path.realpath(os.path.expanduser("~"))
    if C.under(t, w):
        if C.under(p, t) or C.under(t, os.path.join(w, P.WS_DIR)):
            raise Unsent(f"{rel} links to its parent or {P.WS_DIR}: {t}")
    elif any(c.startswith(".") for c in t.split("/")) or C.under(home, t):
        raise Unsent(f"{rel} is a link to {t}: a hidden path or one holding the home dir is never sent")
    if not os.path.isdir(t) and not os.path.isfile(t):
        raise Unsent(f"{rel} is a link to {t}, which is not a regular file or dir")
    if not os.access(t, os.R_OK | (os.X_OK if os.path.isdir(t) else 0)):
        raise Unsent(f"{rel} is a link to {t}, which cannot be read")
    return t


def tree(top):
    """Every file under the dir top, following links -> sorted [(rel, real path)]; an unreadable file or dir, a dangling link, a
    link loop or anything but regular files and dirs -> Unsent."""
    out = []

    def walk(d, rel, chain):
        r = os.path.realpath(d)
        if r in chain:
            raise Unsent(f"the links under {top} make a loop at {rel}")
        try:
            names = sorted(os.listdir(d))
        except OSError as e:
            raise Unsent(f"cannot read {d}: {e.strerror}") from None
        for n in names:
            p, q = os.path.join(d, n), f"{rel}/{n}" if rel else n
            if os.path.isdir(p):
                walk(p, q, chain | {r})
            elif os.path.isfile(p):
                if not os.access(p, os.R_OK):
                    raise Unsent(f"cannot read {p}")
                out.append((q, os.path.realpath(p)))
            elif os.path.islink(p) and not os.path.exists(p):
                raise Unsent(f"{p} is a link to {os.readlink(p)}, which does not exist")
            else:
                raise Unsent(f"{p} is not a regular file or dir")
    walk(top, "", frozenset())
    return out


def via_link(ws, rel):
    """The first dir above rel in the workspace dir ws that is a symlink (relative to ws), or None."""
    parts = rel.split("/")[:-1]
    return next(("/".join(parts[:i]) for i in range(1, len(parts) + 1) if os.path.islink(os.path.join(ws, *parts[:i]))), None)


def scan(ws, links=None, *, sendable=False):
    """Files under the workspace dir ws except its top-level proto.WS_DIR -> {rel: [size, mtime ns]}; its symlinks (to files or dirs)
    go into the dict links as {rel: real target} (link_target: one that cannot be sent -> Unsent); ws not a dir -> Unsent."""
    if not os.path.isdir(ws) or os.path.islink(ws):
        raise Unsent(f"no workspace dir {ws}")
    files, links = {}, {} if links is None else links

    for p, x in C.walk_files(ws, skip=(P.WS_DIR,)):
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
    if sendable and links:
        # Empty directory records do not exist on older executors. Neither a wholly
        # empty tree nor one with only empty descendants would materialize there.
        paths = set(files) | set(links)
        parents = {"/".join(names[:i]) for p in paths for names in (p.split("/"),) for i in range(1, len(names))}
        root = os.path.realpath(ws)
        for rel, target in links.items():
            if C.under(target, root) and os.path.isdir(target):
                dest = os.path.relpath(target, root)
                if dest not in parents:
                    raise Unsent(f"{rel} points to the empty dir {dest}; add a file or remove the link")
    return files


def entry(p, ws):
    """The entry of path p in the workspace dir ws, or None."""
    try:
        x = os.lstat(p)
    except (FileNotFoundError, NotADirectoryError):
        return None
    if stat.S_ISLNK(x.st_mode):
        t = os.readlink(p)
        return os.path.relpath(os.path.normpath(t if t.startswith("/") else os.path.join(os.path.dirname(p), t)), ws)
    return [x.st_size, x.st_mtime_ns] if stat.S_ISREG(x.st_mode) else ["dir", 0]


def same(a, b):
    """Two entries are the same: both files with that size and mtime (to proto.MTIME_RES), or both links to that target."""
    if a is None or b is None or isinstance(a, str) != isinstance(b, str):
        return False
    if isinstance(a, str):
        return a == b
    return a[0] == b[0] and a[1] // P.MTIME_RES == b[1] // P.MTIME_RES


def beside(rel, frm):
    return f"{rel}{P.WS_FROM}{frm}"


def plan(sent, dev, local):
    """sent {rel: entry} as sent, dev {rel: entry} the copy over there, local {rel: entry} the workspace dir now (at least every rel of
    sent and dev) -> dict(take: dev replaces local, both: changed on both sides (local stays, dev goes beside), gone: delete locally).
    Unchanged over there, or already the same here: nothing. Changed or new over there: taken when local is as sent (or absent and
    never sent), else both. Sent and gone over there: deleted when local is as sent, else kept. Local-only files: untouched."""
    take, both, gone = [], [], []
    sent_dirs = {parent for r in sent for parent in parents(r)}
    for rel, d in sorted(dev.items()):
        s, lo = sent.get(rel), local.get(rel)
        if same(d, s) or same(d, lo):
            continue
        # A directory is implicit in a flat file list. It can make way for a
        # file when its children were sent; apply verifies every child first.
        replacing = lo == ["dir", 0] and rel in sent_dirs
        (take if lo == s or replacing else both).append(rel)  # both measured on the store; full precision
    for rel, s in sorted(sent.items()):
        if rel not in dev and local.get(rel) == s:
            gone.append(rel)
    return dict(take=take, both=both, gone=gone)


def read_sent(ws):
    """proto.WS_SENT of the workspace dir -> dict, or None when absent."""
    try:
        with open(os.path.join(ws, P.WS_SENT)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def write_sent(ws, step, to, files, links=()):
    """Record what the copy of step `step` was sent to executor `to` with: files [[rel, size, mtime ns]] (rel to ws), links [[rel,
    target relative to the data dir over there]] (never brought back)."""
    C.atomic_write(os.path.join(ws, P.WS_SENT), json.dumps(dict(step=step, to=to, files=sorted(files), links=sorted(links))))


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


def commit_markers(root, moved, touched, markers, place, extra=()):
    """Make verified data and directory edits durable before making completion visible."""
    C.fsync_paths(moved)
    C.fsync_paths([*dirs_up(root, touched), *extra], missing_ok=True)
    for rel in markers:
        place(rel)
    C.fsync_paths(dirs_up(root, markers))


def same_content(a, b):
    """Equal bytes, without trusting the partially received copy's metadata alone."""
    with open(a, "rb") as left, open(b, "rb") as right:
        while True:
            data = left.read(1024 * 1024)
            if data != right.read(1024 * 1024):
                return False
            if not data:
                return True


def apply(ws, inbox, p, dev, frm, local, logs=(), log_dirs=(), done=(), sent=None, receipt=None):
    """Put plan p in place in the workspace dir ws: taken files from inbox/<rel> (same filesystem: renamed), links as relative links,
    changed-on-both-sides files and links beside their local version; deletions (and the dirs they empty); part logs (paths under
    inbox's sibling log dir, copied into each of log_dirs); flush all that; then the done markers (rels to ws, in order, the first
    last), flushed with their dirs; finally the sent list and the inbox go."""
    moved = []
    local = local.copy()

    def check(dst):
        q = os.path.join(ws, dst)
        if via_link(ws, dst) or entry(q, ws) != local.get(dst):
            raise Unsent(f"{dst} changed in {ws} while fetching; retry the merge")
        return q

    def put(rel, dst):
        q = check(dst)
        if rel != dst and local.get(dst) is not None:
            if same(local[dst], dev[rel]):
                return  # already placed by a partial merge
            raise Unsent(f"{dst} already exists in {ws}; move it aside before retrying")
        if isinstance(dev[rel], str):
            C.atomic_link(os.path.relpath(os.path.join(ws, dev[rel]), os.path.dirname(q)), q)
            return
        src = os.path.join(inbox, rel)
        os.makedirs(os.path.dirname(q), exist_ok=True)
        os.replace(src, q)
        moved.append(q)
    def remove(rel):
        q = check(rel)
        os.remove(q)
        d = os.path.dirname(q)
        while d != ws and d.startswith(ws + "/"):
            try:
                os.rmdir(d)
            except OSError:
                break
            d = os.path.dirname(d)

    # Remove only structural blockers ahead of the writes. A partial merge
    # remains retryable; unrelated deletions still happen after the writes.
    writes = [(r, r) for r in p["take"]] + [(r, beside(r, frm)) for r in p["both"]]
    gone = set(p["gone"])
    destinations = {dst for _, dst in writes}
    if (len(destinations) != len(writes) or destinations & gone
            or any(destinations.intersection(parents(dst)) for dst in destinations)):
        raise Unsent("result paths overlap a conflict copy or removal; nothing was merged")
    if sent is not None:
        for rel, remote in dev.items():
            if not same(sent.get(rel), remote) and same(local.get(rel), remote):
                check(rel)  # an already-applied changed result is part of this commit
    dirs = {d for r in gone for d in parents(r)}
    early = set()

    def retiring(d):
        with os.scandir(os.path.join(ws, d)) as entries:
            for child in entries:
                r = os.path.join(d, child.name)
                if r in gone:
                    early.add(r)
                elif r in dirs and child.is_dir(follow_symlinks=False):
                    retiring(r)
                else:
                    raise Unsent(f"{d} cannot become a file: local entry {r} would be lost")

    for rel in gone:
        check(rel)
    for rel, dst in writes:
        q = check(dst)
        if rel != dst and local.get(dst) is not None:
            remote = dev[rel]
            if not same(local[dst], remote) or not isinstance(remote, str) and not same_content(q, os.path.join(inbox, rel)):
                raise Unsent(f"{dst} already exists in {ws}; move it aside before retrying")
        if local.get(dst) == ["dir", 0]:
            retiring(dst)
        for d in parents(dst):
            if d in gone:
                early.add(d)
            elif entry(os.path.join(ws, d), ws) not in (None, ["dir", 0]):
                raise Unsent(f"{dst} cannot be placed: {d} is not a directory")
    for rel in sorted(early):
        remove(rel)
    for rel, dst in writes:
        if local.get(dst) == ["dir", 0]:
            if entry(os.path.join(ws, dst), ws) == ["dir", 0]:
                os.rmdir(os.path.join(ws, dst))  # no children remain after an interrupted or already-applied delete
            local[dst] = None
        put(rel, dst)
    for rel in p["gone"]:
        if rel not in early:
            remove(rel)
    for lp in logs:
        for ld in log_dirs:
            q = os.path.join(ld, os.path.basename(lp))
            if os.path.abspath(q) == os.path.abspath(lp):
                continue
            C.atomic_copy(lp, q)
            moved.append(q)
    rels = p["take"] + [beside(r, frm) for r in p["both"]] + p["gone"]
    if sent is not None:
        # A prior interrupted attempt may have applied some of this generation
        # already. Those files and directory edits still need writeback.
        for rel in sorted(sent.keys() | dev.keys()):
            old, new = sent.get(rel), dev.get(rel)
            if same(old, new):
                continue
            for dest in (rel, beside(rel, frm)) if new is not None else (rel,):
                if via_link(ws, dest):
                    continue
                q = os.path.join(ws, dest)
                actual = entry(q, ws)
                if (dest == rel and new is None and actual is None) or same(actual, new):
                    rels.append(dest)
                    if isinstance(new, list) and new != ["dir", 0]:
                        moved.append(q)
    moved = sorted(set(moved))
    commit_markers(ws, moved, rels, tuple(reversed(tuple(done))), lambda rel: C.atomic_write(os.path.join(ws, rel), ""), log_dirs)
    if receipt is not None:
        receipt()
    try:
        os.remove(os.path.join(ws, P.WS_SENT))
    except FileNotFoundError:
        pass
    shutil.rmtree(inbox, ignore_errors=True)

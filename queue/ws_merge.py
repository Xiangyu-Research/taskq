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
    return any(rel == x or rel.startswith(x + "/") for x in (P.WS_DONE, P.WS_IN, P.WS_SENT))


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


def scan(ws, links=None):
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
    for rel, d in sorted(dev.items()):
        s, lo = sent.get(rel), local.get(rel)
        if same(d, s) or same(d, lo):
            continue
        (take if lo == s else both).append(rel)  # both measured on the store, so use full mtime precision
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


def dirs_up(ws, rels):
    out = {ws}
    for r in rels:
        d = os.path.dirname(r)
        while d:
            out.add(os.path.join(ws, d))
            d = os.path.dirname(d)
    return sorted(out)


def apply(ws, inbox, p, dev, frm, local, logs=(), log_dirs=(), done=()):
    """Put plan p in place in the workspace dir ws: taken files from inbox/<rel> (same filesystem: renamed), links as relative links,
    changed-on-both-sides files and links beside their local version; deletions (and the dirs they empty); part logs (paths under
    inbox's sibling log dir, copied into each of log_dirs); flush all that; then the done markers (rels to ws, in order, the first
    last), flushed with their dirs; finally the sent list and the inbox go."""
    moved = []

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
    # Preflight before moving anything, then check each destination again right before changing it.
    for r in p["take"] + [beside(r, frm) for r in p["both"]] + p["gone"]:
        check(r)
    for rel in p["take"]:
        put(rel, rel)
    for rel in p["both"]:
        put(rel, beside(rel, frm))
    for rel in p["gone"]:
        q = check(rel)
        os.remove(q)
        d = os.path.dirname(q)
        while d != ws and d.startswith(ws + "/"):
            try:
                os.rmdir(d)
            except OSError:
                break
            d = os.path.dirname(d)
    for lp in logs:
        for ld in log_dirs:
            q = os.path.join(ld, os.path.basename(lp))
            if os.path.abspath(q) == os.path.abspath(lp):
                continue
            C.atomic_copy(lp, q)
            moved.append(q)
    rels = p["take"] + [beside(r, frm) for r in p["both"]] + p["gone"]
    C.fsync_paths(moved + dirs_up(ws, rels) + list(log_dirs))
    for rel in reversed(list(done)):
        C.atomic_write(os.path.join(ws, rel), "")
    C.fsync_paths(dirs_up(ws, done))
    try:
        os.remove(os.path.join(ws, P.WS_SENT))
    except FileNotFoundError:
        pass
    shutil.rmtree(inbox, ignore_errors=True)

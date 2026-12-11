"""Workspace copies coming back (queue/ws.py): what was sent (proto.WS_SENT), the copy's listing over there and the workspace dir as it
is now -> what to take, keep beside (proto.WS_FROM) or delete, and putting that in place with the done markers last. Stdlib and proto
only: it runs on the store.
An entry is [size, mtime ns] for a file or the target (relative to the workspace dir) for a link; absent is None. A link the
workspace dir holds was sent as a link to the file or dir it points to, placed beside the copy over there; it never comes back."""
import json
import os
import shutil
import stat

import proto as P


class Unsent(Exception):
    """The workspace dir holds something that cannot be sent."""


def own(rel):
    """taskq's own paths in a workspace dir, never taken from a copy: the done markers (written last by the store), the inbox and the
    sent list."""
    return any(rel == x or rel.startswith(x + "/") for x in (P.WS_DONE, P.WS_IN, P.WS_SENT))


def link_target(ws, rel):
    """The symlink rel in the workspace dir ws -> the real path it points to: a readable file or dir outside ws that does not hold
    ws, not hidden and not holding the home dir; a dangling link or anything else -> Unsent with the reason."""
    p = os.path.join(ws, rel)
    t, w = os.path.realpath(p), os.path.realpath(ws)
    if not os.path.exists(t):
        raise Unsent(f"{rel} is a link to {os.readlink(p)}, which does not exist: fix or remove the link")
    if t == w or t.startswith(w + "/"):
        raise Unsent(f"{rel} is a link into the workspace itself ({t}): only links to files and dirs outside it can be sent")
    if w.startswith(t.rstrip("/") + "/"):
        raise Unsent(f"{rel} is a link to {t}, which holds the workspace: link something inside it instead")
    home = os.path.realpath(os.path.expanduser("~"))
    if any(c.startswith(".") for c in t.split("/")) or home == t or home.startswith(t.rstrip("/") + "/"):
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

    def raise_(e):
        raise e
    for dp, dns, fs in os.walk(ws, onerror=raise_):
        if dp == ws and P.WS_DIR in dns:
            dns.remove(P.WS_DIR)
        for n in fs + dns:
            p = os.path.join(dp, n)
            rel = os.path.relpath(p, ws)
            x = os.lstat(p)
            if stat.S_ISLNK(x.st_mode):
                links[rel] = link_target(ws, rel)
            elif stat.S_ISREG(x.st_mode):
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
        (take if lo is None and s is None or same(lo, s) else both).append(rel)
    for rel, s in sorted(sent.items()):
        if rel not in dev and same(local.get(rel), s):
            gone.append(rel)
    return dict(take=take, both=both, gone=gone)


def read_sent(ws):
    """proto.WS_SENT of the workspace dir -> dict, or None when absent."""
    try:
        with open(os.path.join(ws, P.WS_SENT)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def tmp_of(p):
    return f"{p}.{os.getpid()}{P.TMP}"


def fsync(p):
    try:
        fd = os.open(p, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def write(p, data):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    t = tmp_of(p)
    with open(t, "w") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(t, p)


def write_sent(ws, step, to, files, links=()):
    """Record what the copy of step `step` was sent to executor `to` with: files [[rel, size, mtime ns]] (rel to ws), links [[rel,
    target relative to the data dir over there]] (never brought back)."""
    write(os.path.join(ws, P.WS_SENT), json.dumps(dict(step=step, to=to, files=sorted(files), links=sorted(links))))


def link(target, p):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    t = tmp_of(p)
    if os.path.lexists(t):
        os.remove(t)
    os.symlink(target, t)
    os.replace(t, p)


def dirs_up(ws, rels):
    out = {ws}
    for r in rels:
        d = os.path.dirname(r)
        while d:
            out.add(os.path.join(ws, d))
            d = os.path.dirname(d)
    return sorted(out)


def apply(ws, inbox, p, dev, frm, logs=(), log_dirs=(), done=()):
    """Put plan p in place in the workspace dir ws: taken files from inbox/<rel> (same filesystem: renamed), links as relative links,
    changed-on-both-sides files and links beside their local version; deletions (and the dirs they empty); part logs (paths under
    inbox's sibling log dir, copied into each of log_dirs); flush all that; then the done markers (rels to ws, in order, the first
    last), flushed with their dirs; finally the sent list and the inbox go."""
    moved = []

    def put(rel, dst):
        q = os.path.join(ws, dst)
        if isinstance(dev[rel], str):
            link(os.path.relpath(os.path.join(ws, dev[rel]), os.path.dirname(q)), q)
            return
        src = os.path.join(inbox, rel)
        if not os.path.exists(src) and same(entry(q, ws), dev[rel]):
            return
        os.makedirs(os.path.dirname(q), exist_ok=True)
        os.replace(src, q)
        moved.append(q)
    for rel in p["take"]:
        put(rel, rel)
    for rel in p["both"]:
        put(rel, beside(rel, frm))
    for rel in p["gone"]:
        q = os.path.join(ws, rel)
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
            os.makedirs(ld, exist_ok=True)
            t = tmp_of(q)
            shutil.copy2(lp, t)
            os.replace(t, q)
            moved.append(q)
    rels = p["take"] + [beside(r, frm) for r in p["both"]] + p["gone"]
    for q in moved + dirs_up(ws, rels) + list(log_dirs):
        fsync(q)
    for rel in reversed(list(done)):
        q = os.path.join(ws, rel)
        os.makedirs(os.path.dirname(q), exist_ok=True)
        open(tmp_of(q), "w").close()
        os.replace(tmp_of(q), q)
    for q in dirs_up(ws, done):
        fsync(q)
    try:
        os.remove(os.path.join(ws, P.WS_SENT))
    except FileNotFoundError:
        pass
    shutil.rmtree(inbox, ignore_errors=True)

"""Workspace inventory, sent metadata and completion markers."""
import json
import os
import re
import stat

import common as C
import proto as P


class Unsent(Exception):
    """The workspace cannot be sent safely."""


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


def same(a, b):
    """Two entries are the same: both files with that size and mtime (to proto.MTIME_RES), or both links to that target."""
    if a is None or b is None or isinstance(a, str) != isinstance(b, str):
        return False
    if isinstance(a, str):
        return a == b
    return a[0] == b[0] and a[1] // P.MTIME_RES == b[1] // P.MTIME_RES


def read_sent(ws):
    """proto.WS_SENT of the workspace dir -> dict, or None when absent."""
    try:
        with open(os.path.join(ws, P.WS_SENT)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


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

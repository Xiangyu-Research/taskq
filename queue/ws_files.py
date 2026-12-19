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


def scan(ws, links=None, *, exclude=()):
    """Files under the workspace dir ws except its top-level proto.WS_DIR -> {rel: [size, mtime ns]}; its symlinks (to files or dirs)
    go into the dict links as {rel: real target} (link_target: one that cannot be sent -> Unsent); ws not a dir -> Unsent."""
    if not os.path.isdir(ws) or os.path.islink(ws):
        raise Unsent(f"no workspace dir {ws}")
    files, links = {}, {} if links is None else links

    for p, x in C.walk_files(ws, skip=(P.WS_DIR,), exclude=exclude):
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
    if links:
        paths = files.keys() | links.keys()
        dirs = {d for r in paths for d in parents(r)}
        for rel, target in links.items():
            dest = os.path.relpath(target, ws)
            if dest not in paths and dest not in dirs:
                raise Unsent(f"{rel} points to an empty dir or excluded source: {dest}")
    return files


def same(a, b):
    """Transport file identity at the executor's timestamp resolution."""
    return b is not None and a[0] == b[0] and a[1] // P.MTIME_RES == b[1] // P.MTIME_RES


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


def commit_markers(root, moved, touched, markers, place):
    """Make verified data and directory edits durable before making completion visible."""
    C.fsync_paths(moved)
    C.fsync_paths(dirs_up(root, touched), missing_ok=True)
    for rel in markers:
        place(rel)
    C.fsync_paths(dirs_up(root, markers))

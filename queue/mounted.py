"""Mounted workspace export and publication. Only explicit rw targets can change the Store."""
import hashlib
import json
import os
import shutil
import stat
import tempfile

import common as C
import proto as P
import ws_files as W


def config(spec):
    """Reject unsupported definitions before touching a source or result."""
    m = (spec.get("params") or {}).get("mounted")
    if (not isinstance(m, dict) or set(m) != {"virtual", "mounts"}
            or not isinstance(m["virtual"], bool) or not isinstance(m["mounts"], list)):
        raise ValueError("a pipeline requires explicit mount metadata")
    for item in m["mounts"]:
        if (not isinstance(item, dict) or set(item) != {"source", "target", "mode"}
                or not all(isinstance(v, str) and v for v in item.values()) or item["mode"] not in ("ro", "rw")):
            raise ValueError("invalid pipeline mount")
    return m


def validate(mounts, root, data):
    home = os.path.realpath(os.path.expanduser("~"))
    seen = []
    for m in mounts:
        s, t, mode = m["source"], m["target"], m["mode"]
        if mode not in ("ro", "rw") or not t or C.rel_under(t) != t or C.under(t, P.WS_DIR):
            raise ValueError(f"invalid mount target or mode: {t!r} ({mode})")
        if any(c in s + t for c in "\0\n\r{}*?[") or not os.path.isabs(s):
            raise ValueError(f"invalid mount path: {s} or {t}")
        if os.path.realpath(s) != s or any(C.under(p, s) for p in (root, data, home)):
            raise ValueError(f"source changed or covers a workspace, store or home: {s}")
        if P.WS_DIR in s.split("/"):
            raise ValueError(f"reserved metadata path: {s}")
        for prev in seen:
            if C.under(t, prev["target"]) or C.under(prev["target"], t):
                raise ValueError(f"overlapping targets: {t}, {prev['target']}")
            if "rw" in (mode, prev["mode"]) and (C.under(s, prev["source"]) or C.under(prev["source"], s)):
                raise ValueError(f"overlapping writable sources: {s}, {prev['source']}")
        seen.append(m)


def tree(path):
    """Inventory one writable mount. Missing roots are distinct from empty directories."""
    files, dirs, links = {}, [], {}
    def visit(p, suffix):
        st = os.lstat(p)
        if stat.S_ISREG(st.st_mode):
            files[suffix] = [st.st_size, st.st_mtime_ns]
        elif stat.S_ISDIR(st.st_mode):
            dirs.append(suffix)
            for n in sorted(os.listdir(p)):
                visit(os.path.join(p, n), os.path.join(suffix, n))
        elif stat.S_ISLNK(st.st_mode) and suffix:
            dest = os.readlink(p)
            if os.path.isabs(dest) or not C.under(os.path.realpath(p), os.path.realpath(path)):
                raise ValueError(f"link leaves writable mount: {p}")
            links[suffix] = dest
        else:
            raise ValueError(f"unsupported file or linked mount root: {p}")
    try:
        os.lstat(path)
    except FileNotFoundError:
        return files, dirs, links
    visit(path, "")
    return files, dirs, links


def join(top, rel):
    return os.path.join(top, rel) if rel else top


def workspace(root, data, mounted):
    """Remove all local sources before applying any mount. Targets never mask other entries."""
    mounts = mounted["mounts"]
    validate(mounts, root, data)
    excluded = {m["source"] for m in mounts if C.under(m["source"], root)}
    links = {}
    files = {} if mounted["virtual"] else W.scan(root, links, exclude=excluded)
    entries = files.keys() | links.keys()
    for m in mounts:
        target = m["target"]
        if any(C.under(r, target) or C.under(target, r) for r in entries):
            raise ValueError(f"mount shadows another workspace entry: {target}")
    return files, links


def readonly(src):
    """One immutable cache key per source inventory, including removals."""
    digest = hashlib.sha256(os.fsencode(src))
    members = []
    for path, st in C.source_files(src):
        rel = "" if path == src else os.path.relpath(path, src)
        digest.update(json.dumps([rel, st.st_size, st.st_mtime_ns]).encode())
        members.append((rel, os.path.realpath(path), st.st_size))
    return f"{P.WS_COPIES}/input-{digest.hexdigest()}", members


def export(spec, data, *, inputs=readonly):
    """Build the complete copy from disjoint inputs. Never remove anything from a composed view."""
    import ws
    mounted, out, root = config(spec), spec["out"], spec["ws"]
    if out != ws.mounted_copy(spec["key"]):
        raise ValueError("invalid pipeline copy path")
    ordinary, internal = workspace(root, data, mounted)
    private, shared = sum(n for n, _ in ordinary.values()), {}
    files = {join(out, r): join(root, r) for r in sorted(ordinary)}
    links = [[join(out, r), join(out, os.path.relpath(t, root)), t] for r, t in sorted(internal.items())]
    views, dirs, writable = set(), {out}, {}
    for m in mounted["mounts"]:
        src, target = m["source"], join(out, m["target"])
        if m["mode"] == "ro":
            cache, members = inputs(src)
            shared[cache] = sum(n for _, _, n in members)
            if os.path.isdir(src):
                views.add(cache)
                dirs.add(cache)
            files.update((join(cache, rel), p) for rel, p, _ in members)
            links.append([target, cache, src])
            continue
        fs, ds, ls = tree(src)
        private += sum(n for n, _ in fs.values())
        writable[m["target"]] = [fs, ds, ls]
        dirs.update(join(target, d) for d in (ds if fs or ds else [""]))
        files.update((join(target, f), join(src, f)) for f in fs)
        for rel, dest in ls.items():
            path = join(target, rel)
            links.append([path, os.path.normpath(os.path.join(os.path.dirname(path), dest)), join(src, rel)])
    return dict(private_bytes=private, shared_bytes=shared, params=spec["params"], files=list(files.items()), links=links, views=sorted(views),
                mounted_dirs=sorted(dirs), writable=writable, texts={}, outs=[out], cleanup=[out])


def check_copy(out, writable, files, links, dirs):
    """Verify the actual transfer list against the snapshot used to propagate deletions."""
    sent = {r: [size, mt] for r, size, mt, *_ in files}
    targets = {r: dest for r, dest, *_ in links}
    directories = set(dirs)
    for name, (fs, ds, ls) in writable.items():
        base = join(out, name)
        if (any(sent.get(join(base, r)) != value for r, value in fs.items())
                or any(join(base, d) not in directories for d in (ds if ds or fs else [""]))
                or any(targets.get(join(base, r)) != os.path.normpath(join(os.path.dirname(join(base, r)), dest))
                       for r, dest in ls.items())):
            raise ValueError(f"incomplete writable mount: {name}")


def inventory(data, out, targets):
    """Executor listing. Never traverse scratch or a shared input, even after a failure."""
    top = os.path.join(data, out)
    if not os.path.isdir(top) or os.path.islink(top):
        raise ValueError(f"missing workspace copy: {out}")
    files, dirs, links = [], [], []
    for t in targets:
        if not t or C.rel_under(t) != t or W.via_link(top, t):
            raise ValueError(f"invalid writable target {t}")
        fs, ds, ls = tree(join(top, t))
        base = join(out, t)
        files.extend([join(base, n), *v] for n, v in fs.items())
        dirs.extend(join(base, d) for d in ds)
        links.extend([join(base, n), dest] for n, dest in ls.items())
    return files, dirs, links


def remember(a):
    """The generation and pre-transfer inventory fence publication and partial retries."""
    fields = ("step", "to", "writable", "token")
    record = {k: a.get(k) for k in fields}
    C.atomic_write(join(a["ws"], P.WS_SENT), json.dumps(record))


def publish(a, data, sp, tunnel, ops):
    """Pull into a private inbox and verify everything before mirroring. Publish success last."""
    root, out, frm = sp["ws"], sp["out"], a["frm"]
    mounts = config(sp)["mounts"]
    validate(mounts, root, data)
    rw = {m["target"]: m["source"] for m in mounts if m["mode"] == "rw"}
    dirs = a["mounted_dirs"]
    sent = W.read_sent(root)
    if not sent or sent.get("token") != a.get("token") or sent["to"] != frm or sent["step"] != sp["params"]["step"]:
        raise ValueError("wrong mounted workspace generation")
    marker = sp["done"][0]
    success = not a.get("partial")
    prefix = f"{P.TASK_LOGS}/{P.safe(sp['key'])}{P.SAFE}"
    proof = P.result_receipt(a["token"], frm, sp, a["items"], a["links"], dirs) if a.get("token") else None
    targets = {}
    def destination(r):
        if not r or C.rel_under(r) != r or not C.under(r, out):
            raise ValueError(f"bad mounted result {r}")
        rel = os.path.relpath(r, out)
        for tgt, src in rw.items():
            if C.under(rel, tgt):
                dst = os.path.normpath(os.path.join(src, os.path.relpath(rel, tgt)))
                targets[r] = dst
                return dst
        raise ValueError(f"undeclared writable result {r}")
    logs, want, links = {}, {}, {}
    present = False
    for r, n, mt in a["items"]:
        if r == join(out, marker):
            present = True
        elif r.startswith(prefix) and os.path.basename(r) == r[len(P.TASK_LOGS)+1:] and C.rel_under(r) == r:
            logs[r] = [n, mt]
        else:
            destination(r)
            want[r] = [n, mt]
    if success and not present:
        raise ValueError("missing completion marker")
    for r in dirs:
        destination(r)
    for r, dest in a["links"]:
        dst = destination(r)
        top = next(src for src in rw.values() if C.under(dst, src))
        if dst == top or os.path.isabs(dest) or not C.under(os.path.normpath(os.path.join(os.path.dirname(dst), dest)), top):
            raise ValueError(f"link leaves writable mount: {r}")
        links[r] = dest
    if len(targets) != len(want) + len(links) + len(dirs):
        raise ValueError("overlapping mounted results")
    leaves = set(want) | set(links)
    if any(leaves.intersection(W.parents(r)) for r in targets):
        raise ValueError("file or link above another result")
    remote = f"{ops.reach(frm)}/{P.ROOT['data']}"
    meta = join(root, P.WS_DIR)
    if os.path.islink(meta):
        raise ValueError("linked metadata dir")
    os.makedirs(meta, exist_ok=True)
    # Reusing the previous response after a disconnected transfer requires the
    # same generation and a full match of all results, including empty directories.
    current = {t: list(tree(src)) for t, src in rw.items()}
    unchanged = set()
    for target, (fs, ds, ls) in current.items():
        prefix = join(out, target)
        for rel, value in fs.items():
            if want.get(join(prefix, rel)) == value:
                unchanged.add(join(prefix, rel))
    incoming = {r: row for r, row in want.items() if r not in unchanged}
    with tempfile.TemporaryDirectory(dir=meta) as inbox:
        ops.fetch(tunnel, frm, remote, inbox, {**incoming, **logs})
        with ops.result_lock(data), ops.lock(ops.root()):
            if W.read_sent(root) != sent:
                raise ValueError("mounted generation changed while fetching")
            validate(mounts, root, data)
            old, old_dirs = set(), set()
            for tgt, src in rw.items():
                observed = list(tree(src))
                if current[tgt] != observed:
                    raise ValueError(f"writable source changed during sync: {src}")
                fs, ds, ls = observed
                # Never delete or overwrite Store-only entries created after staging.
                before_files, before_dirs, before_links = sent["writable"][tgt]
                for rel, value in {**fs, **ls}.items():
                    r = join(join(out, tgt), rel)
                    if (value != before_files.get(rel) and value != before_links.get(rel)
                            and value != want.get(r) and value != links.get(r)):
                        raise ValueError(f"writable source changed outside this task: {join(src, rel)}")
                if any(join(join(out, tgt), d) not in dirs for d in set(ds) - set(before_dirs)):
                    raise ValueError(f"unexpected directory in writable source: {src}")
                old.update(join(src, rel) for rel in (*fs, *ls))
                old_dirs.update(join(src, d) for d in ds)
            new_dirs = {targets[d] for d in dirs}
            new = {targets[r] for r in leaves}
            gone = sorted(old - new)
            for path in gone:
                os.unlink(path)
            for path in sorted(old_dirs - new_dirs, key=len, reverse=True):
                os.rmdir(path)
            for path in sorted(new_dirs, key=len):
                os.makedirs(path, exist_ok=True)
            def copy(r, dst):
                C.atomic_put(dst, lambda tmp: shutil.copy2(join(inbox, r), tmp))
            for r in incoming:
                copy(r, targets[r])
            for r, dest in links.items():
                C.atomic_link(dest, targets[r])
            for r in logs:
                copy(r, join(root, P.WS_LOGS + "/" + os.path.basename(r)))
                copy(r, join(data, r))
            C.fsync_paths([targets[r] for r in incoming])
            C.fsync_paths({os.path.dirname(p) for p in old | old_dirs | new | new_dirs} | new_dirs, missing_ok=True)
            sent["writable"] = {t: list(tree(src)) for t, src in rw.items()}
            C.atomic_write(join(root, P.WS_SENT), json.dumps(sent))
            if success:
                C.atomic_write(join(root, marker), "")
                C.fsync_paths([os.path.dirname(join(root, marker))])
    return dict(files=len(incoming), links=len(links), deleted=gone, conflicts=[], receipt=proof)

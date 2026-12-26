"""Mounted workspace export and publication. Only explicit rw targets can change the Store."""
import fcntl
import hashlib
import json
import os
import shutil
import signal
import stat
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager, suppress

import common as C
from delivery import atomic_rename as rename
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


def summary(spec):
    """Public mount mapping, without placement or claim metadata."""
    items = ((spec.get("params") or {}).get("mounted") or {}).get("mounts", ())
    return {mode: [{"source": m["source"], "target": m["target"]} for m in items if m["mode"] == mode]
            for mode in ("ro", "rw")}


def describe(mounts):
    for mode, items in mounts.items():
        for m in items:
            yield f"  {mode}  {m['source']} -> {m['target']}"
    yield "  Other workspace files are scratch."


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


def version(st):
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


class Verified:
    """Local evidence only. Never trust the other endpoint's cache."""
    def __init__(self, root=None, scope=None):
        self.root = root
        if root is not None:
            name = hashlib.sha256(os.fsencode(scope)).hexdigest()
            self.path = os.path.join(root, P.ROOT["state"], "verified", name)
        self.previous, self.current = {}, {}
        self.reused = 0

    def discard(self):
        with suppress(OSError):
            os.unlink(self.path)

    def load(self):
        try:
            with open(self.path, "rb", opener=C.open_log) as f:
                checksum = f.readline(65)
                body = f.read()
            if checksum == hashlib.sha256(body).hexdigest().encode() + b"\n":
                rows = json.loads(body)
                if isinstance(rows, dict):
                    self.previous = rows
        except (OSError, ValueError):
            pass

    def save(self):
        if self.current:
            body = json.dumps(self.current, separators=(",", ":")).encode()
            with suppress(OSError):
                C.atomic_write(self.path, hashlib.sha256(body).hexdigest().encode() + b"\n" + body, mode=0o600)


def fingerprint(path, meta, *, st=None, cache=None):
    st = st or os.lstat(path)
    if not stat.S_ISREG(st.st_mode) or [st.st_size, st.st_mtime_ns] != meta:
        raise ValueError(f"file changed during inventory: {path}")
    stamp = version(st)
    # A coarse change time cannot distinguish a same-size rewrite with restored mtime.
    if cache is not None and st.st_ctime_ns % P.MTIME_RES:
        row = cache.current.get(path, cache.previous.get(path))
        if isinstance(row, list) and row[:-1] == stamp and isinstance(row[-1], str) and len(row[-1]) == 64:
            cache.current[path] = row
            cache.reused += 1
            return row[-1]
    digest = C.sha256(path)
    after = os.lstat(path)
    if not stat.S_ISREG(after.st_mode) or version(after) != stamp:
        raise ValueError(f"file changed during inventory: {path}")
    if cache is not None:
        cache.current[path] = stamp + [digest]
    return digest


def check_links(links, members=None):
    """Resolve each writable link inside its mount, expanding symlinks before '..'."""
    for rel, dest in links.items():
        parts = rel.split("/")[:-1]
        todo = dest.split("/")[::-1]
        followed = 1
        if not dest or dest.startswith("/"):
            raise ValueError(f"link leaves writable mount: {rel}")
        while todo:
            part = todo.pop()
            if part == "..":
                if not parts:
                    raise ValueError(f"link leaves writable mount: {rel}")
                parts.pop()
            elif part not in ("", "."):
                name = "/".join([*parts, part])
                alias = links.get(name)
                if alias is None:
                    if members is not None and (name not in members or todo and members[name] is not None):
                        raise ValueError(f"dangling writable link: {rel}")
                    parts.append(part)
                    continue
                followed += 1
                if followed > 40:
                    raise ValueError(f"cyclic or excessive writable links: {rel}")
                todo.extend(reversed(alias.split("/")))
        if not parts or C.under(rel, "/".join(parts)):
            raise ValueError(f"cyclic writable link: {rel}")


def tree(path, *, hashes=True, retry=False, progress=None, found=None, cache=None):
    """Inventory one writable mount. Missing roots are distinct from empty directories."""
    files, dirs, links = {}, [], {}
    def visit(p, suffix):
        st = os.lstat(p)
        if stat.S_ISREG(st.st_mode):
            meta = [st.st_size, st.st_mtime_ns]
            files[suffix] = meta + [fingerprint(p, meta, st=st, cache=cache)] if hashes else meta
            if found:
                found(suffix, files[suffix])
            if progress:
                progress()
        elif stat.S_ISDIR(st.st_mode):
            dirs.append(suffix)
            for n in sorted(os.listdir(p)):
                visit(os.path.join(p, n), os.path.join(suffix, n))
        elif stat.S_ISLNK(st.st_mode) and suffix:
            dest = os.readlink(p)
            if os.path.isabs(dest) or not C.under(os.path.realpath(p), os.path.realpath(path)):
                raise ValueError(f"link leaves writable mount: {p}")
            if not retry and (not os.path.exists(p) or C.under(p, os.path.realpath(p))):
                raise ValueError(f"dangling or cyclic writable link: {p}")
            links[suffix] = dest
        else:
            raise ValueError(f"unsupported file or linked mount root: {p}")
    try:
        os.lstat(path)
    except FileNotFoundError:
        return files, dirs, links
    visit(path, "")
    check_links(links)
    return files, dirs, links


def join(top, rel):
    return os.path.join(top, rel) if rel else top


def workspace(root, data, mounted, directories=None):
    """Remove all local sources before applying any mount. Targets never mask other entries."""
    mounts = mounted["mounts"]
    validate(mounts, root, data)
    excluded = {m["source"] for m in mounts if C.under(m["source"], root)}
    links = {}
    if directories is None:
        directories = set()
    files = {} if mounted["virtual"] else W.scan(root, links, exclude=excluded, directories=directories)
    entries = files.keys() | links.keys()
    for d in directories:
        if any(C.under(d, m["target"]) for m in mounts):
            raise ValueError(f"mount shadows another workspace entry: {d}")
    for m in mounts:
        target = m["target"]
        if any(C.under(r, target) or C.under(target, r) for r in entries):
            raise ValueError(f"mount shadows another workspace entry: {target}")
    return files, links


def readonly(src, *, progress=None):
    """One immutable cache key per source inventory, including removals."""
    digest = hashlib.sha256(os.fsencode(src))
    members, dirs = [], []
    def relative(path):
        return "" if path == src else os.path.relpath(path, src)
    for path, st in C.source_files(src, dirs=dirs):
        rel = relative(path)
        digest.update(json.dumps([rel, st.st_size, st.st_mtime_ns, st.st_ctime_ns]).encode())
        members.append([rel, st.st_size, st.st_mtime_ns, os.path.realpath(path), st.st_ctime_ns])
        if progress:
            progress()
    dirs = [relative(d) for d in dirs]
    digest.update(json.dumps(dirs).encode())
    return f"{P.WS_COPIES}/input-{digest.hexdigest()}", members, dirs


def members(roots, *, inputs=False):
    for b, (mode, rows) in roots.items():
        if inputs and mode == "rw":
            continue
        for p, v in (rows or {"": None}).items():
            yield b, join(b, p), v


class Inventory:
    """Canonical wire tree. Each relative member is a directory (null), link text or file version."""
    def __init__(self, doc, mounts=None):
        import re
        self.out = out = doc["out"]
        if not P.copy_root(out, shared=False):
            raise ValueError("invalid workspace root")
        self.roots = {}
        for base, mode, rows in doc["roots"]:
            if (base in self.roots or C.rel_under(base) != base or
                    not (mode == "private" and base == out or mode == "ro" and P.copy_root(base, shared=True)
                         or mode == "rw" and base != out and C.under(base, out))):
                raise ValueError(f"invalid inventory root: {base}")
            members = {}
            for path, value in rows:
                if (not isinstance(path, str) or path and C.rel_under(path) != path or path in members
                        or mode == "private" and C.under(path, P.WS_DIR)):
                    raise ValueError(f"invalid or duplicate inventory member: {path}")
                if isinstance(value, list):
                    if (len(value) != 4 or any(type(value[i]) is not int or value[i] < 0 for i in (0, 1, 3))
                            or not isinstance(value[2], str) or not re.fullmatch("[0-9a-f]{64}", value[2])):
                        raise ValueError(f"invalid file version: {path}")
                elif value is not None and (mode == "ro" or not path or not isinstance(value, str)
                                            or not value or os.path.isabs(value) or "\0" in value):
                    raise ValueError(f"invalid link: {path}")
                members[path] = value
            if members or mode != "rw":
                if "" not in members or any(members.get(os.path.dirname(r), False) is not None for r in members if r):
                    raise ValueError(f"incomplete inventory: {base}")
            if mode == "rw":
                check_links({r: v for r, v in members.items() if isinstance(v, str)}, members)
            self.roots[base] = mode, members
        if out not in self.roots or self.roots[out][1][""] is not None:
            raise ValueError("missing private directory")
        plain = self.roots[out][1]
        targets = set()
        for base, (mode, _) in self.roots.items():
            if mode == "rw":
                t = os.path.relpath(base, out)
                if t in plain or plain.get(os.path.dirname(t), False) is not None or C.under(t, P.WS_DIR):
                    raise ValueError(f"overlapping writable mount: {t}")
                targets.add(t)
        aliases = {}
        for r, text in plain.items():
            if isinstance(text, str):
                dest = os.path.normpath(join(os.path.dirname(join(out, r)), text))
                if text != os.path.relpath(dest, os.path.dirname(join(out, r))) or C.under(join(out, r), dest):
                    raise ValueError(f"invalid workspace link: {r}")
                if dest in self.shared:
                    aliases[r] = dest
                else:
                    rel = os.path.relpath(dest, out)
                    if rel not in plain or isinstance(plain[rel], str):
                        raise ValueError(f"unknown link target: {r}")
        if set(aliases.values()) != set(self.shared):
            raise ValueError("unreferenced input root")
        if mounts is not None:
            expected = {m["target"]: m["mode"] for m in mounts}
            if len(expected) != len(mounts) or expected != dict.fromkeys(targets, "rw") | dict.fromkeys(aliases, "ro"):
                raise ValueError("incomplete mount list")

    @property
    def wire(self):
        return dict(out=self.out, roots=[[b, mode, [[r, v] for r, v in sorted(rows.items())]]
                                          for b, (mode, rows) in sorted(self.roots.items())])

    @property
    def shared(self):
        return sorted(b for b, (mode, _) in self.roots.items() if mode == "ro")

    @property
    def writable(self):
        return {os.path.relpath(b, self.out): [
            {p: v[:3] for p, v in m.items() if isinstance(v, list)},
            sorted(p for p, v in m.items() if v is None),
            {p: v for p, v in m.items() if isinstance(v, str)}]
            for b, (mode, m) in self.roots.items() if mode == "rw"}

    def members(self, *, inputs=False):
        return members(self.roots, inputs=inputs)

    def slots(self):
        return {r: str(i) for i, r in enumerate(sorted(r for r, *_ in self.files))}

    @property
    def files(self):
        return [[r, *v[:3]] for _, r, v in self.members() if isinstance(v, list)]

    def sources(self, spec):
        """Resolve source paths only on the Store."""
        roots = {self.out: spec["ws"]}
        for m in config(spec)["mounts"]:
            t = join(self.out, m["target"])
            if m["mode"] == "ro":
                t = os.path.normpath(join(os.path.dirname(t), self.roots[self.out][1][m["target"]]))
            roots[t] = m["source"]
        return {r: (os.path.realpath(join(roots[b], os.path.relpath(r, b))), v[3])
                for b, r, v in self.members() if isinstance(v, list)}


def export(spec, data, *, inputs=readonly, measure=False, progress=None, cache=None):
    """Measure without hashing. For delivery bind every member to its declared root."""
    import ws
    mounted, out, root = config(spec), spec["out"], spec["ws"]
    if out != ws.mounted_copy(spec["key"]):
        raise ValueError("invalid pipeline copy path")
    directories = set()
    ordinary, internal = workspace(root, data, mounted, directories)
    private, shared = sum(n for n, _ in ordinary.values()), {}
    cache_keys, roots = {}, []
    plain = {"": None, **dict.fromkeys(directories)}
    def file(p, meta, ct=None, evidence=cache):
        st = os.lstat(p)
        if ct is not None and st.st_ctime_ns != ct:
            raise ValueError(f"source changed during inventory: {p}")
        return [*meta, fingerprint(p, meta, st=st, cache=evidence), st.st_ctime_ns]
    if not measure:
        for r, meta in ordinary.items():
            plain[r] = file(join(root, r), meta)
            if progress:
                progress()
        for r, dest in internal.items():
            plain[r] = os.path.relpath(dest, os.path.dirname(join(root, r)))
    for m in mounted["mounts"]:
        src, t = m["source"], m["target"]
        target = join(out, t)
        for d in W.parents(t):
            plain.setdefault(d, None)
        if m["mode"] == "ro":
            if src not in cache_keys:
                key, members, ds = inputs(src, progress=progress) if progress else inputs(src)
                cache_keys[src] = key
                shared[key] = sum(row[1] for row in members)
                if not measure:
                    rows = [[d, None] for d in ds]
                    source = Verified(cache.root, "source/" + key) if cache and cache.root else None
                    if source:
                        source.load()
                    rows.extend([r, file(path, [n, mt], ct, source)] for r, n, mt, path, ct in members)
                    if source:
                        source.save()
                    roots.append([key, "ro", rows])
            plain[t] = os.path.relpath(cache_keys[src], os.path.dirname(target))
            continue
        fs, ds, ls = tree(src, hashes=not measure, progress=progress, cache=cache)
        private += sum(v[0] for v in fs.values())
        if not measure:
            rows = [[d, None] for d in ds] + [[r, v] for r, v in ls.items()]
            rows.extend([r, [*v, os.lstat(join(src, r)).st_ctime_ns]] for r, v in fs.items())
            roots.append([target, "rw", rows])
    if measure:
        return private, shared
    roots.append([out, "private", list(plain.items())])
    return Inventory(dict(out=out, roots=roots), mounted["mounts"]).wire


def inventory(data, out, targets, *, progress=None, cache=None, found=None):
    """Executor listing. Never traverse scratch or a shared input, even after a failure."""
    top = os.path.join(data, out)
    if not os.path.isdir(top) or os.path.islink(top):
        raise ValueError(f"missing workspace copy: {out}")
    files, dirs, links = [], [], []
    for t in targets:
        if not t or C.rel_under(t) != t or W.via_link(top, t):
            raise ValueError(f"invalid writable target {t}")
        base = join(out, t)
        report = (lambda n, v: found([join(base, n), *v])) if found else None
        fs, ds, ls = tree(join(top, t), progress=progress, cache=cache, found=report)
        files.extend([join(base, n), *v] for n, v in fs.items())
        dirs.extend(join(base, d) for d in ds)
        links.extend([join(base, n), dest] for n, dest in ls.items())
    return files, dirs, links


def check_baseline(writable):
    for files, _, _ in writable.values():
        for row in files.values():
            if len(row) != 3 or not isinstance(row[2], str) or len(row[2]) != 64:
                raise ValueError("missing writable baseline digest")


def remember(a):
    """The generation and pre-transfer inventory fence publication and partial retries."""
    fields = ("step", "to", "writable", "token")
    record = {k: a.get(k) for k in fields}
    saved = W.read_sent(a["ws"]) or {}
    if saved.get("publishing"):
        raise ValueError("previous publication is still pending")
    check_baseline(record["writable"])
    if saved and not (a.get("verify") or a.get("new_token")):
        if saved.get("token") == record["token"] and all(saved.get(k) == record[k] for k in fields):
            return True
        if saved.get("token") == record["token"] and "published" in saved:
            return False
        if a.get("previous") != P.digest(saved):
            return False
    if not saved and a.get("previous"):
        return False
    new_token = a.get("new_token")
    if a.get("verify") or new_token:
        if any(saved.get(k) != record[k] for k in ("step", "to")) or not isinstance(saved.get("writable"), dict):
            return False
        before, current = saved["writable"], record["writable"]
        if before.keys() != current.keys():
            return False
        for target, group in current.items():
            old, new = entries(*before[target]), entries(*group)
            if old.keys() != new.keys() or any(not matches(v, old[r], baseline=True) for r, v in new.items()):
                return False
        if saved.get("token") != record["token"]:
            return bool(new_token and saved.get("token") == new_token)
        if not new_token:
            return True
        record["token"] = new_token
    W.write_sent(a["ws"], record)
    return True


DIRECTORY = object()


def entries(files, dirs, links):
    """Lists describe files, strings are link text and directories have a distinct identity."""
    return {**files, **links, **dict.fromkeys(dirs, DIRECTORY)}


def matches(actual, recorded, *, baseline=False):
    """Compare all evidence recorded at dispatch. Only transfer destinations allow clock rounding."""
    if isinstance(actual, list) and isinstance(recorded, list):
        if baseline:
            return len(recorded) == 3 and actual == recorded
        return W.same(actual, recorded)
    return actual == recorded


def protect_version(fd, stamp):
    """Guard a digest across an intentional ctime change (utime or rename).

    A lease lasts until the caller closes fd. Only processes that handle SIGIO
    synchronously can opt in. Unsupported filesystems use full verification.
    """
    if (not hasattr(fcntl, "F_SETLEASE") or signal.getsignal(signal.SIGIO) != signal.SIG_IGN
            or stamp[-1] % P.MTIME_RES == 0):
        return False
    try:
        fcntl.fcntl(fd, fcntl.F_SETLEASE, fcntl.F_RDLCK)
    except OSError:
        return False
    st = os.fstat(fd)
    if st.st_nlink != 1 or version(st) != stamp:
        raise OSError("verified result changed before installation")
    return True


def protected_version(fd):
    """A contested lease or a new hard link invalidates the shortcut."""
    st = os.fstat(fd)
    if st.st_nlink == 1 and fcntl.fcntl(fd, fcntl.F_GETLEASE) == fcntl.F_RDLCK:
        return version(st)
    return None


def rename_verified(src, dst, row):
    """Carry a digest across rename only while the same inode is protected against writers."""
    if not row:
        rename(src, dst)
        return None
    with open(src, "rb", opener=C.open_log) as f:
        protected = protect_version(f.fileno(), row[:-1])
        rename(src, dst)
        if protected:
            stamp = protected_version(f.fileno())
            if stamp and stamp[:-1] == row[:-2]:
                return stamp + [row[-1]]
    return None


def fetch_name(path, proof):
    dev, ino = W.identity(path)
    return f".fetch-{dev}-{ino}-{proof}"


def reclaim(parent, proof, *, single=False):
    """Recover only an unlocked private inode from this publication. Never infer ownership in a writable mount."""
    if not C.exists(parent):
        return
    with os.scandir(parent) as entries:
        for entry in entries:
            if not entry.name.endswith("-" + proof) or not entry.name.startswith(".fetch-"):
                continue
            try:
                if fetch_name(entry.path, proof) != entry.name:
                    raise ValueError(f"replaced fetch area: {entry.path}")
                fd = os.open(entry.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    if single:
                        names = os.listdir(fd)
                        if names == ["member"]:
                            # Interrupted before the inode could be bound. Isolate it and retry elsewhere.
                            print(f"preserving unidentified publication member in {entry.path}", file=sys.stderr)
                            continue
                        for name in names:
                            st = os.stat(name, dir_fd=fd, follow_symlinks=False)
                            if name != f"member-{st.st_dev}-{st.st_ino}" or st.st_nlink != 1:
                                raise ValueError(f"unidentified publication temporary file: {entry.path}")
                    shutil.rmtree(entry.path)
                finally:
                    os.close(fd)
            except (FileNotFoundError, BlockingIOError):
                continue


@contextmanager
def receiver(parent, proof, *, single=False):
    """Directory lock lasts through publication, including any co-located prefetch."""
    W.identity(parent)
    tmp = tempfile.mkdtemp(dir=parent)
    fd = os.open(tmp, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        path = join(parent, fetch_name(tmp, proof))
        os.rename(tmp, path)
        try:
            yield path
        finally:
            if not os.path.samestat(os.fstat(fd), os.lstat(path)):
                raise ValueError(f"fetch area replaced: {path}")
            if single:
                if not os.listdir(fd):
                    os.rmdir(path)
            else:
                shutil.rmtree(path)
    finally:
        os.close(fd)


def volume(path):
    """Find the destination mount, including bind mounts, even before its parent exists."""
    p = os.path.dirname(path)
    while not os.path.isdir(p):
        p = os.path.dirname(p)
    if os.path.realpath(p) != p:
        raise ValueError(f"linked destination: {p}")
    fd = os.open(p, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with open(f"/proc/self/fdinfo/{fd}") as info:
            return next(int(line.split()[1]) for line in info if line.startswith("mnt_id:"))
    finally:
        os.close(fd)


def receiving_volume(root, inbox, targets, sizes, proof):
    """Check the whole operation before removing anything. Only use the configured private tmp volume."""
    local = volume(join(inbox, "probe"))
    tmp = join(root, P.ROOT["tmp"])
    need = {}
    for path, size in sizes:
        mount = volume(path)
        if mount != local:
            need[mount] = need.get(mount, 0) + size
    if need:
        os.makedirs(tmp, exist_ok=True)
        W.identity(tmp)
        if need.keys() != {volume(join(tmp, "probe"))} or any(C.under(tmp, p) or C.under(p, tmp) for p in targets):
            raise ValueError(f"no private staging on destination mounts {sorted(need)}")
        if shutil.disk_usage(tmp).free < sum(need.values()):
            raise ValueError(f"not enough space for cross-volume publication at {tmp}")
    for parent in ([tmp, inbox] if need else [inbox]):
        with tempfile.TemporaryDirectory(dir=parent) as probe:
            with tempfile.NamedTemporaryFile(dir=probe, delete=False) as f:
                rename(f.name, join(probe, "probe"))
    return tmp


def stage_member(stack, src, dst, link, tmp, proof, row):
    """Complete all cross-mount copies before the first destructive change."""
    if link is not None:
        os.makedirs(os.path.dirname(src), exist_ok=True)
        os.symlink(link, src)
    if volume(src) == volume(dst):
        return src, row
    base = stack.enter_context(receiver(tmp, proof, single=True))
    part = join(base, "member")
    if link is None:
        os.close(os.open(part, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    else:
        os.symlink(link, part)
    st = os.lstat(part)
    owned = join(base, f"member-{st.st_dev}-{st.st_ino}")
    os.rename(part, owned)
    if link is None:
        shutil.copy2(src, owned)
        if not os.path.samestat(st, os.lstat(owned)):
            raise ValueError("publication temporary file replaced")
        C.fsync_paths([owned])
        if not row or C.sha256(owned) != row[-1]:
            raise ValueError("cross-volume copy changed")
    if not os.path.samestat(st, os.lstat(owned)):
        raise ValueError("publication temporary file replaced")
    return owned, None


def displaced(path, meta, tmp, proof):
    parent = meta if volume(path) == volume(join(meta, "probe")) else tmp
    return join(parent, ".displaced-" + proof + "-" + P.digest(path))


def verify_old(path, expected):
    st = os.lstat(path)
    if stat.S_ISDIR(st.st_mode):
        return expected == DIRECTORY and not os.listdir(path)
    if stat.S_ISLNK(st.st_mode):
        return expected == os.readlink(path)
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or expected[:2] != [st.st_size, st.st_mtime_ns]:
        return False
    with open(path, "rb", opener=C.open_log) as f:
        if hasattr(fcntl, "F_SETLEASE") and signal.getsignal(signal.SIGIO) == signal.SIG_IGN:
            try:
                fcntl.fcntl(f, fcntl.F_SETLEASE, fcntl.F_RDLCK)
            except BlockingIOError:
                return False  # a writer still holds the displaced file
            except OSError:
                pass  # filesystems without leases still require a stable, complete digest
        return C.sha256(path) == expected[-1] and version(os.fstat(f.fileno())) == version(st) == version(os.lstat(path))


def protect_old(path, saved, expected):
    """Hold the actual displaced object outside disposable areas, including across a process crash."""
    if os.path.realpath(os.path.dirname(path)) != os.path.dirname(path):
        raise ValueError(f"linked publication ancestor: {path}")
    rename(path, saved)
    C.fsync_paths([os.path.dirname(path), os.path.dirname(saved)])
    if not verify_old(saved, expected):
        try:
            rename(saved, path)
        except OSError as exc:
            raise ValueError(f"publication conflict at {path}, preserved at {saved}") from exc
        raise ValueError(f"publication conflict at {path}")


def destinations(a, sp, rw):
    """Map each declared output once and validate the entire tree before touching the Store."""
    out, dirs, safe_key = sp["out"], a["mounted_dirs"], P.safe(sp["key"])
    targets = {}
    by_mount = {src: {} for src in rw.values()}
    def destination(r, value):
        if not r or C.rel_under(r) != r or not C.under(r, out):
            raise ValueError(f"bad mounted result {r}")
        rel = os.path.relpath(r, out)
        for tgt, src in rw.items():
            if C.under(rel, tgt):
                dst = os.path.normpath(os.path.join(src, os.path.relpath(rel, tgt)))
                targets[r] = dst
                by_mount[src][os.path.relpath(dst, src)] = value
                return dst, src
        raise ValueError(f"undeclared writable result {r}")
    logs, want, links = {}, {}, {}
    for r, n, mt, digest in a["items"]:
        if not isinstance(digest, str) or len(digest) != 64:
            raise ValueError(f"missing result digest: {r}")
        if os.path.dirname(r) == P.TASK_LOGS and P.is_part_log(os.path.basename(r), safe_key) and C.rel_under(r) == r:
            logs[r] = [n, mt, digest]
        else:
            want[r] = [n, mt, digest]
            destination(r, want[r])
    if len(a["items"]) != len(want) + len(logs):
        raise ValueError("duplicate result inventory entry")
    for r in dirs:
        destination(r, None)
    for r, dest in a["links"]:
        if not isinstance(dest, str) or "\0" in dest:
            raise ValueError(f"invalid writable link: {r}")
        dst, top = destination(r, dest)
        if dst == top:
            raise ValueError(f"link leaves writable mount: {r}")
        links[r] = dest
    for members in by_mount.values():
        check_links({r: v for r, v in members.items() if isinstance(v, str)}, members)
    if len(targets) != len(want) + len(links) + len(dirs) or len(links) != len(a["links"]):
        raise ValueError("overlapping mounted results")
    leaves = want.keys() | links.keys()
    if any(leaves.intersection(W.parents(r)) for r in targets):
        raise ValueError("file or link above another result")
    return targets, logs, want, links


def flatten(out, writable):
    return {join(join(out, t), rel): v for t, group in writable.items() for rel, v in entries(*group).items()}


def publish(a, data, sp, tunnel, ops):
    """Pull into a private inbox and verify everything before mirroring. Publish success last."""
    last = time.monotonic()

    def elapsed(phase):
        nonlocal last
        now = time.monotonic()
        if ops.__name__ == "__main__":
            print(f"result {phase}: {now - last:.3f}s", flush=True)
        last = now

    root, out, frm = sp["ws"], sp["out"], a["frm"]
    mounts = config(sp)["mounts"]
    validate(mounts, root, data)
    rw = {m["target"]: m["source"] for m in mounts if m["mode"] == "rw"}
    dirs = a["mounted_dirs"]
    sent = W.read_sent(root)
    if not sent or not a.get("token") or sent.get("token") != a["token"] or sent["to"] != frm or sent["step"] != sp["params"]["step"]:
        raise ValueError("wrong mounted workspace generation")
    check_baseline(sent["writable"])
    marker = sp["done"][0]
    success = not a.get("partial")
    proof = P.result_receipt(a.get("placement") or a["token"], frm, sp, a["items"], a["links"], dirs, partial=a.get("partial"), success=a.get("success"))
    targets, logs, want, links = destinations(a, sp, rw)
    wanted = entries(want, dirs, links)
    remote = f"{ops.reach(frm)}/{P.ROOT['data']}"
    meta = join(root, P.WS_DIR)
    if os.path.islink(meta):
        raise ValueError("linked metadata dir")
    os.makedirs(meta, exist_ok=True)

    def log_paths(r):
        return join(root, P.WS_LOGS + "/" + os.path.basename(r)), join(data, r)

    def confirm():
        """Verify the published tree, including deletions, links, empty directories and both log copies."""
        count = ops.FileCount("verify", len(want) + len(logs), cache=cache)
        writable = {t: tree(src, cache=cache, progress=count.step) for t, src in rw.items()}
        final = flatten(out, writable)
        if final.keys() != wanted.keys() or any(not matches(v, wanted[r]) for r, v in final.items()):
            raise ValueError("published files differ from the verified inventory")
        for r, expected in logs.items():
            for p in log_paths(r):
                st = os.lstat(p)
                if not stat.S_ISREG(st.st_mode) or not W.same([st.st_size, st.st_mtime_ns, C.sha256(p)], expected):
                    raise ValueError(f"published log changed: {p}")
            count.step()
        count.report()
        return writable

    def recheck():
        if W.read_sent(root) != sent:
            raise ValueError("mounted generation changed while fetching")
        validate(mounts, root, data)

    def commit(stamp):
        sent.pop("publishing", None)
        sent["published"] = dict(receipt=proof, marker=stamp)
        W.write_sent(root, sent)

    retry = bool(sent.get("publishing"))
    cache = Verified(ops.root(), root)
    previous_commit = sent.get("published") or {}
    if retry or previous_commit.get("receipt") == proof or previous_commit.get("marker") or W.marker_stamp(root, marker):
        with ops.lock(ops.root()):
            recheck()
            if retry and sent["publishing"] != proof:
                raise ValueError("a different result publication is incomplete")
            stamp = W.marker_stamp(root, marker)
            if not retry and previous_commit.get("receipt") == proof:
                if stamp != previous_commit["marker"]:
                    raise ValueError("published completion marker changed")
                ops.received_session(frm)
                cache.load()
                confirm()
                return dict(files=0, links=0, deleted=[], receipt=proof)
            if previous_commit.get("marker"):
                # An orphan may have lost the Hub assignment after the Store committed.
                if (not a.get("placement") or stamp != previous_commit["marker"] or previous_commit["receipt"] !=
                        P.result_receipt(a["token"], frm, sp, a["items"], a["links"], dirs, success=a["success"])):
                    raise ValueError("a different final result was already published")
            if stamp:
                # A marker can precede the durable receipt. Only confirm exact contents.
                if not success:
                    raise ValueError("cannot publish a partial result after completion")
                ops.received_session(frm)
                sent["writable"] = confirm()
                commit(stamp)
                return dict(files=0, links=0, deleted=[], receipt=proof)
    if retry:
        cache.discard()
    else:
        cache.load()
    evidence = a.get("evidence", {}) if a.get("prefetch") else {}
    if not retry:
        cache.previous.update(evidence.get("existing", {}))
    count = ops.FileCount("compare", len(want), cache=cache)
    current, incoming = {}, {}

    def select(emit):
        for r in logs:
            emit(r)
        unseen = dict(want)

        def compare(r, actual):
            if r in unseen:
                row = unseen.pop(r)
                if not matches(actual, row):
                    incoming[r] = row
                    emit(r)
                count.step()

        for t, src in rw.items():
            prefix = join(out, t)
            current[t] = tree(src, retry=retry, cache=cache, found=lambda rel, v: compare(join(prefix, rel), v))
        for r in list(unseen):
            compare(r, None)
        count.report()

    # Reserved under .taskq so backup scans can skip unpublished results.
    reclaim(meta, proof)
    reclaim(join(ops.root(), P.ROOT["tmp"]), proof, single=True)
    with receiver(meta, proof) as inbox, ExitStack() as stack:
        prefetch = a.get("prefetch")
        if prefetch:
            if not prefetch.startswith(".fetch-") or os.path.basename(prefetch) != prefetch:
                raise ValueError("invalid fetch directory")
            prefetch = join(meta, prefetch)
            if fetch_name(prefetch, P.digest(["prefetch", out])) != a["prefetch"]:
                raise ValueError("unowned prefetch directory")
            ops.check_inbox(prefetch)
        paths, staged = ops.fetch(tunnel, frm, remote, inbox, {**want, **logs}, select, prefetch=prefetch,
                                  received=evidence.get("received"))
        elapsed(f"compare and fetch ({staged.reused}/{len(paths)} receiver digests reused)")
        with ops.lock(ops.root()):
            elapsed("lock wait")
            recheck()
            if W.marker_stamp(root, marker):
                raise ValueError("unexpected Store completion marker")
            old, old_dirs, changes, held = set(), set(), {}, {}
            tmp = join(ops.root(), P.ROOT["tmp"])
            for tgt, src in rw.items():
                observed = tree(src, retry=retry, cache=cache)
                if current[tgt] != observed:
                    raise ValueError(f"writable source changed during sync: {src}")
                fs, ds, ls = observed
                # Never delete or overwrite Store-only entries created after staging.
                before = entries(*sent["writable"][tgt])
                now = entries(fs, ds, ls)
                prefix = join(out, tgt)
                for rel in before.keys() | now.keys():
                    r = join(prefix, rel)
                    previous, actual = before.get(rel), now.get(rel)
                    desired = wanted.get(r)
                    path = join(src, rel)
                    identical = matches(actual, desired)
                    if identical and not retry:
                        continue
                    saved = displaced(path, meta, tmp, proof) if previous is not None else None
                    if retry and saved and os.path.lexists(saved):
                        if not verify_old(saved, previous):
                            raise ValueError(f"publication conflict at {path}, preserved at {saved}")
                        held[saved] = previous
                        if actual is None:
                            continue
                    if identical:
                        continue
                    if not matches(actual, previous, baseline=True):
                        raise ValueError(f"writable source changed outside this task: {path}")
                    if actual is not None:
                        changes[path] = (saved, actual)
                old.update(join(src, rel) for rel in (*fs, *ls))
                old_dirs.update(join(src, d) for d in ds)
            elapsed("conflict check")
            new_dirs = {targets[d] for d in dirs}
            new = {targets[r] for r in (*want, *links)}
            gone = sorted(old - new)
            additions = set(incoming) | {r for r in links if targets[r] in changes or targets[r] not in old}
            sizes = [(targets[r], want[r][0] if r in incoming else 0) for r in additions]
            sizes.extend((p, 0) for p in changes.keys() | (new_dirs - old_dirs))
            tmp = receiving_volume(ops.root(), inbox, rw.values(), sizes, proof)
            staged_paths = {}
            for r in sorted(additions):
                src = paths[r] if r in incoming else join(inbox, r)
                staged_paths[r] = stage_member(stack, src, targets[r], links.get(r), tmp, proof, staged.current.get(src))
            sent["publishing"] = proof
            W.write_sent(root, sent)
            recheck()
            for path in sorted(changes, key=len, reverse=True):
                saved, expected = changes[path]
                protect_old(path, saved, expected)
                held[saved] = expected
                cache.current.pop(path, None)
                cache.previous.pop(path, None)
            try:
                # Writable roots can be absent together with their parent directories.
                for src in rw.values():
                    if src in new_dirs or src in new:
                        os.makedirs(os.path.dirname(src), exist_ok=True)
                for path in sorted(new_dirs - old_dirs, key=len):
                    if os.path.realpath(os.path.dirname(path)) != os.path.dirname(path):
                        raise ValueError(f"linked publication ancestor: {path}")
                    os.mkdir(path)
                carried = 0
                for r, (src, evidence) in staged_paths.items():
                    dst = targets[r]
                    if os.path.realpath(os.path.dirname(dst)) != os.path.dirname(dst):
                        raise ValueError(f"linked publication ancestor: {dst}")
                    row = rename_verified(src, dst, evidence)
                    if row:
                        cache.current[dst] = row
                        carried += 1
            except FileExistsError as exc:
                raise ValueError(f"publication conflict at {exc.filename}") from exc
            for r in logs:
                for path in log_paths(r):
                    C.atomic_copy(paths[r], path)
            elapsed(f"install ({carried}/{len(incoming)} digests carried across rename)")
            log_files = {path for r in logs for path in log_paths(r)}
            C.fsync_paths({targets[r] for r in want} | log_files)
            C.fsync_paths({os.path.dirname(p) for p in old | old_dirs | new | new_dirs | log_files} | new_dirs, missing_ok=True)
            elapsed("fsync")
            final_tree = confirm()
            for path, expected in held.items():
                if not verify_old(path, expected):
                    raise ValueError(f"displaced object changed: {path}")
            recheck()
            for path, expected in held.items():
                (os.rmdir if expected == DIRECTORY else os.unlink)(path)
            sent["writable"] = final_tree
            elapsed("final verification")
            if success:
                W.commit_step(root, marker)
            stamp = W.marker_stamp(root, marker)
            if bool(stamp) != success:
                raise ValueError("completion marker changed during publication")
            commit(stamp)
            cache.save()
            elapsed("commit")
    return dict(files=len(incoming), links=len(links), deleted=gone, receipt=proof)

#!/usr/bin/env python3
"""Operations run on an executor or the store: the hub calls them through relay_remote.op, running the bundle in that
machine's root (local machines too). Root R is TASKQ_ROOT; store operations also get the data dir (data). Operations import
only what they need, and progress goes to stderr.

    python3 site_ops.py <op>    args are one JSON object on stdin; the result is one line starting with proto.JSON_MARK;
                                on failure: non-zero exit, error on stderr. Operations: status, states, have, place, ws_links,
                                list, drop, gc, env_mark, env_states, done, probe, rm, export, pull, sent, ws_patch, collect, facts,
                                backup, push
"""
import base64
import fnmatch
import glob
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import common as C  # noqa: E402
import ws_merge as W  # noqa: E402


class Bad(Exception):
    """Bad arguments or state: report to the hub instead of treating it as unreachable."""


def root():
    r = os.environ.get("TASKQ_ROOT")
    if not r:
        raise Bad("TASKQ_ROOT is not set")
    return os.path.realpath(os.path.expanduser(r))


def sub(R, k):
    return os.path.join(R, proto.ROOT[k])


def rel_ok(r, depth=1):
    """A path relative to the data dir and inside it (common.rel_under), at least depth levels -> normalised."""
    n = C.rel_under(r, depth)
    if n is None:
        raise Bad(f"bad path: {r}")
    return n


def done_missing(D, out, done):
    """proto.done_missing for files under data dir D / out (done: proto.done_items form)."""
    return proto.done_missing(done, lambda a: C.exists(os.path.join(D, out, a)))


def lock(R):
    return C.flock(os.path.join(R, proto.ROOT["data_lock"]))


# ---------------- inputs ----------------
def absent(D, files, copy=False):
    """A writable workspace copy must not share an inode, even on a cache hit."""
    def present(r, n, m):
        try:
            st = os.lstat(os.path.join(D, rel_ok(r)))
        except (FileNotFoundError, NotADirectoryError):
            return False
        return (stat.S_ISREG(st.st_mode) and (not copy or st.st_nlink == 1)
                and W.same([st.st_size, st.st_mtime_ns], [n, m]))
    return [r for r, n, m in files if not present(r, n, m)]


def check_workspace_manifest(D, manifest):
    """Refuse unexpected entries in a never-to-be-overwritten workspace copy; never delete them."""
    out = rel_ok(manifest["out"], 2)
    top = os.path.join(D, out)
    members = {rel_ok(path) for path in manifest["members"]}
    if any(not C.under(path, out) or path == out for path in members):
        raise Bad(f"workspace inventory names members outside {out}")
    if not os.path.lexists(top):
        return
    if not os.path.isdir(top) or os.path.islink(top):
        raise Bad(f"workspace copy {out} is not a regular directory")
    unexpected = []
    for path, info in C.walk_files(top, skip=(proto.WS_DIR,)):
        rel = os.path.relpath(path, D)
        if rel not in members or not (stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)):
            unexpected.append(rel)
            if len(unexpected) == 5:
                break
    if unexpected:
        raise Bad(f"workspace copy contains unexpected entries: {', '.join(unexpected)}; keeping the copy for inspection")


def op_have(A):
    """Which expected files are absent, optionally after checking the workspace's existing inventory."""
    R = root()
    D = sub(R, "data")
    if (manifest := A.get("workspace_manifest")) is None:
        return absent(D, A["files"], A.get("copy"))
    with lock(R):
        check_workspace_manifest(D, manifest)
        return dict(missing=absent(D, A["files"], A.get("copy")), workspace_checked=True,
                    **({"mounted": True} if "mounted_dirs" in A else {}))


def op_place(A):
    """texts {relative path: base64}, files [[relative path, bytes, mtime ns]]: under the lock write the texts (temp file and
    rename), then check every file is there (absent) → dict(missing=[relative paths])."""
    R = root()
    D = sub(R, "data")
    with lock(R):
        if (manifest := A.get("workspace_manifest")) is not None:
            check_workspace_manifest(D, manifest)
        for d in A.get("mounted_dirs", ()):
            path = os.path.join(D, rel_ok(d, 2))
            if not C.under(d, proto.WS_COPIES) or W.via_link(D, d) or os.path.islink(path):
                raise Bad(f"invalid mounted directory: {d}")
            os.makedirs(path, exist_ok=True)
        for rel, b in A["texts"].items():
            C.atomic_write(os.path.join(D, rel_ok(rel)), base64.b64decode(b))
        return dict(missing=absent(D, A["files"], A.get("copy")), **({"workspace_checked": True} if manifest is not None else {}))


def op_ws_links(A):
    """out: a workspace step's copy; links [[link in the copy, target]] (relative to the data dir; target inside the copy or external):
    under the lock make each link (relative, temp link then rename) whose target is there → dict(missing=[targets not there])."""
    R = root()
    D = sub(R, "data")
    out = rel_ok(A["out"], 2)
    with lock(R):
        pairs = [(rel_ok(rel), rel_ok(to, 2)) for rel, to in A["links"]]
        for r, t in pairs:
            if not C.under(r, out) or r == out or C.under(r, t) or C.under(t, os.path.join(out, proto.WS_DIR)):
                raise Bad(f"link {r} -> {t}: invalid link or target for the copy {out}")
        # Materialize parents before following any target. A directory containing
        # only links must exist even when its incoming link appears first.
        checked = set()
        for r, _ in pairs:
            parent = D
            for name in r.split("/")[:-1]:
                parent = os.path.join(parent, name)
                if parent not in checked:
                    if os.path.lexists(parent):
                        if os.path.islink(parent) or not os.path.isdir(parent):
                            raise Bad(f"{os.path.relpath(parent, D)} is not an actual directory for {r}")
                    else:
                        os.mkdir(parent)
                    checked.add(parent)
        miss = []
        for r, t in pairs:
            p = os.path.join(D, r)
            if not os.path.exists(os.path.join(D, t)):
                miss.append(t)
            elif os.path.isdir(p) and not os.path.islink(p):
                raise Bad(f"{r} is a dir over there, it cannot become a link")
            else:
                C.atomic_link(os.path.relpath(os.path.join(D, t), os.path.dirname(p)), p)
        return dict(missing=miss)


# ---------------- fetch ----------------
def op_list(A):
    """out: the main dir; outs: dirs to fetch (out and the rest); done; exclude: file names not to fetch; extra: files in out's
    parent to fetch too; key: part logs; inputs: this task's input files (relative paths, recorded at stage time).
    → dict(done, missing, items=[[relative path, size, mtime ns]], links=[[relative path, target relative to the data dir]], bad=[relative path]).
    Every symlink in the outputs becomes the logical path it points at (relative to the data dir): a target inside the data dir
    (by path or real path) by path; a target elsewhere ending in one of this task's inputs (a link made through another view of
    the inputs, such as a node-local copy) as that input; anything else → bad."""
    R = root()
    D = sub(R, "data")
    Dr = os.path.realpath(D)
    os.stat(D)
    outs = [rel_ok(o) for o in A["outs"]]
    ins = sorted({rel_ok(r) for r in A.get("inputs") or []}, key=len, reverse=True)
    items, links, bad = [], [], []

    def add(p, x=None):
        x = x or os.lstat(p)
        items.append([os.path.relpath(p, D), x.st_size, x.st_mtime_ns])

    def link(p):
        t = os.readlink(p)
        a = os.path.normpath(t if t.startswith("/") else os.path.join(os.path.dirname(p), t))
        rel = os.path.relpath(p, D)
        for base in (D, Dr):
            if a.startswith(base + "/"):
                links.append([rel, os.path.relpath(a, base)])
                return
        to = next((r for r in ins if a.endswith("/" + r)), None)
        (links.append([rel, to]) if to else bad.append(rel))

    if "rw_targets" in A:
        import mounted
        try:
            items, dirs, links = mounted.inventory(D, outs[0], A["rw_targets"])
        except ValueError as e:
            raise Bad(str(e)) from None
        marker = os.path.join(D, outs[0], rel_ok(A["done"][0][0]))
        miss = done_missing(D, outs[0], A["done"])
        if not miss:
            if not stat.S_ISREG(os.lstat(marker).st_mode):
                raise Bad("invalid completion marker")
            add(marker)
        for p in proto.part_files(D, proto.safe(A["key"])):
            add(p)
        return dict(done=not miss, missing=miss, items=items, links=links, bad=[], mounted_dirs=dirs, workspace=True)
    for o in outs:
        top = os.path.join(D, o)
        if not C.exists(top):
            continue
        for p, st in C.walk_files(top):
            f = os.path.basename(p)
            # A workspace omission means "delete on the store". Its .tmp files are ordinary user files.
            if not A.get("workspace") and (f.endswith(proto.TMP) or any(fnmatch.fnmatch(f, x) for x in A["exclude"])):
                continue
            if stat.S_ISLNK(st.st_mode):
                link(p)
            elif stat.S_ISREG(st.st_mode):
                add(p, st)
            elif A.get("workspace"):
                raise Bad(f"{p} is not a regular file or link")
    for x in A["extra"]:
        for p in glob.glob(os.path.join(os.path.dirname(os.path.join(D, outs[0])), x)):
            if os.path.isfile(p) and not os.path.islink(p):
                add(p)
    for p in proto.part_files(D, proto.safe(A["key"])):
        add(p)
    miss = done_missing(D, outs[0], A["done"])
    res = dict(done=not miss, missing=miss, items=items, links=links, bad=bad)
    if A.get("workspace"):
        res["workspace"] = True
    return res


def remove(D, rel):
    """Remove D/rel (a file, link or dir; at least two levels; never through a link out of D) and then its empty parents →
    bytes freed (regular files with no other link), or None when it was not there."""
    p = os.path.join(D, rel_ok(rel, 2))
    if not os.path.lexists(p):
        return None
    if not C.inside(os.path.dirname(p), D):
        raise Bad(f"{rel} is reached through a link out of the data dir")
    freed = 0
    if os.path.isdir(p) and not os.path.islink(p):
        for dp, dns, fns in os.walk(p, topdown=False):
            for f in fns + [n for n in dns if os.path.islink(os.path.join(dp, n))]:
                q = os.path.join(dp, f)
                x = os.lstat(q)
                os.remove(q)
                freed += x.st_blocks * 512 if stat.S_ISREG(x.st_mode) and x.st_nlink == 1 else 0
            for n in dns:
                q = os.path.join(dp, n)
                if os.path.isdir(q) and not os.path.islink(q):
                    os.rmdir(q)
        os.rmdir(p)
    else:
        x = os.lstat(p)
        os.remove(p)
        freed = x.st_blocks * 512 if stat.S_ISREG(x.st_mode) and x.st_nlink == 1 else 0
    d = os.path.dirname(p)
    while len(os.path.relpath(d, D).split("/")) >= 2:
        try:
            os.rmdir(d)
        except OSError:
            break
        d = os.path.dirname(d)
    return freed


def op_drop(A):
    """paths: paths to remove (relative to the data dir, at least two levels); remove empty parents too. logs: prefix of part
    log names (safe key)."""
    D = sub(root(), "data")
    n = 0
    for rel in A["paths"]:
        try:
            if remove(D, rel) is not None:
                n += 1
        except Bad:
            continue
    for p in proto.part_files(D, A["logs"]):
        os.remove(p)
    return n


# ---------------- status ----------------
def local_status():
    import taskq
    try:
        status = taskq.public_status()
    except taskq.DiskError as e:
        raise Bad(str(e)) from None
    if status.get("unreadable_rows"):
        raise Bad("cannot read a complete task queue")
    status.pop("version")
    return status


def op_states(A):
    return {t["key"]: t["state"] for t in local_status()["tasks"]}


def env_states(R, A):
    """{env: dict(active, ok, failed, building)}: the marker files of the envs A names (A: env_root, envs)."""
    ed = sub(R, "envs_ok")
    st = {}
    er = os.path.expanduser(A.get("env_root") or sub(R, "envs"))
    for n in A.get("envs") or []:
        active = os.path.realpath(os.path.join(er, n))
        d = st[n] = dict(active=os.path.exists(os.path.join(active, proto.ENV_ACTIVATE)), built="")
        try:
            with open(os.path.join(active, ".built"), encoding="utf-8") as f:
                d["built"] = f.readline(128).strip()
        except (OSError, ValueError):
            pass
        for x in ("ok", "failed", "building"):
            try:
                d[x] = open(os.path.join(ed, n + proto.ENV_MARK[x])).readline().strip()
            except OSError:
                d[x] = ""
    return st


def op_env_states(A):
    """A: env_root, envs → dict(envs_st: env_states, now)."""
    return dict(envs_st=env_states(root(), A), now=int(time.time()))


def executor_type(t):
    """Executor type t's module (sites/executors.py; it reads config and plugins, so only status loads it)."""
    if core_path("sites") not in sys.path:
        sys.path.insert(0, core_path("sites"))
    import executors
    return executors.get(t)


def outputs_used(data, specs):
    """Bytes written per task, counting a hard link only once across tasks. Walk only queued output dirs."""
    seen, used = set(), {}
    for s in specs:
        if not s.get("out"):
            continue
        try:
            p = os.path.join(data, rel_ok(s["out"]))
        except Bad:
            continue
        if not os.path.islink(p):
            used[s["key"]] = C.du([p], seen=seen)[0]
    return used


def live_logs(data, tasks, clipped=None):
    """Give each active claim a recent task line before spending the site's allowance on extras."""
    import taskq
    clipped = set() if clipped is None else clipped
    out, active, pads, old_lines = {}, [], [], []
    limit = left = proto.LIVE_TAIL_LIMIT
    buffered = 0
    for t in tasks:
        worker = t.get("worker")
        if not worker or t["state"] != proto.S_CLAIMED:
            continue
        key = t["key"]
        claim = taskq.claim_info(key) or {}
        tag = claim.get("log") or worker
        if claim.get("worker") != worker or "/" in tag:
            continue
        path = proto.task_log(key, tag)
        lines = taskq.read_tail(os.path.join(data, path), proto.LIVE_TAIL_LINES)
        if lines:
            active.append((key, os.path.basename(path), lines[-1]))
            for line in reversed(lines[:-1]):
                n = len(line.encode()) + 1
                if buffered + n <= limit:
                    old_lines.append((key, os.path.basename(path), line, n))
                    buffered += n
                else:
                    clipped.add(key)
        if worker.isdigit():
            pads.append((key, f"{proto.WORKER_LOGS}/gpu_pad_{worker}.log"))
    for i, (key, name, line) in enumerate(active):
        quota = left // (len(active) - i)
        raw = line.encode()
        if len(raw) + 1 > quota:
            clipped.add(key)
            line = raw[-(quota - 1):].decode(errors="ignore") if quota >= 4 else ""
        if line:
            out.setdefault(key, {})[name] = [line]
            left -= len(line.encode()) + 1
    for key, name, line, n in old_lines:
        if n <= left and name in out.get(key, {}):
            out[key][name].insert(0, line)
            left -= n
        else:
            clipped.add(key)
    for key, path in pads:
        if left <= 1:
            clipped.add(key)
            continue
        lines = taskq.read_tail(os.path.join(data, path), proto.LIVE_TAIL_LINES)
        selected = []
        for line in reversed(lines):
            n = len(line.encode()) + 1
            if n > left:
                clipped.add(key)
                break
            selected.append(line)
            left -= n
        if selected:
            out.setdefault(key, {})[os.path.basename(path)] = list(reversed(selected))
    return out


def op_status(A):
    """A: sched (the executor type), its status_args, env_root, envs."""
    R = root()
    st = local_status()
    sp = [{k: t["spec"].get(k) for k in proto.COLLECT_FIELDS} for t in st["tasks"] if t.get("spec")]
    import spec
    data = sub(R, "data")
    col = spec.collect(sp, data)
    try:
        raw = executor_type(A.get("sched")).read_status(A)
    except Exception:
        raw = None
    resources = None
    if A.get("resources"):
        try:
            resources = executor_type(A["sched"]).resources()
        except Exception:  # an optional probe must not invalidate the scheduler's reading
            pass
    envs_st = env_states(R, A)
    free = shutil.disk_usage(R).free
    out_used = outputs_used(data, sp)
    clipped = set()
    tails = live_logs(data, st["tasks"], clipped)
    return dict(taskq=st, tasks=col.get("tasks"), tails=tails, tail_clipped=sorted(clipped),
                seglogs=col.get("seglogs") or [], sched_raw=raw, resources=resources, free=free, dev=os.stat(R).st_dev,
                overrides_digest=C.observed_controls(os.path.join(R, proto.ROOT["overrides"])),
                envs_st=envs_st, now=int(time.time()), out_used=sum(out_used.values()), out_by_task=out_used,
                envs_ok={n: d["ok"] for n, d in envs_st.items() if d["ok"] and d["active"] and not d["building"]
                         and d["failed"].split()[:1] != [d["ok"]]},
                bundle=os.path.basename(os.path.realpath(sub(R, "current"))))


# ---------------- cleanup ----------------
def op_gc(A):
    """soft_gb; free (bytes, measured when absent); cold: input paths no staged task uses, oldest first. Under the lock remove
    them in that order while free space is below soft_gb → dict(freed, removed (also ones already gone), free)."""
    R = root()
    D = sub(R, "data")
    soft = int(A["soft_gb"] * 1e9)
    free0 = A["free"] if A.get("free") is not None else shutil.disk_usage(R).free
    out = dict(freed=0, removed=[], free=free0)
    with lock(R):
        for rel in A["cold"]:
            if free0 + out["freed"] >= soft:
                break
            try:
                n = remove(D, rel)
            except Bad as e:
                print(f"gc: not removing {rel}: {e}", file=sys.stderr)
                continue
            out["freed"] += n or 0
            out["removed"].append(rel)
    out["free"] = free0 + out["freed"]
    return out


# ---------------- env ----------------
def op_env_mark(A):
    """Reserve this executor's shared build resources; only that owner can clear them."""
    E, SD, n = os.path.expanduser(A["env_root"]), os.path.expanduser(A["sd"]), A["env"]
    owner = A.get("owner")
    if not isinstance(owner, str) or not re.fullmatch(r"[0-9a-f]{32}", owner):
        return dict(ok=False, owner_required=True)
    os.makedirs(SD, exist_ok=True)
    path = os.path.join(SD, proto.ENV_BUILD_OWNER)
    gate = C.flock(os.path.join(SD, proto.ENV_BUILD_GATE), wait=False)
    if gate is None:
        return dict(ok=False, busy=True)
    with gate:
        try:
            with open(path) as f:
                existing = f.read().strip()
        except FileNotFoundError:
            existing = None
        mark = os.path.join(SD, n + proto.ENV_MARK["building"])
        if A["mode"] == "clear":
            if existing != owner:
                return dict(ok=True, released=False)
            try:
                os.remove(mark)
            except FileNotFoundError:
                pass
            os.remove(path)
            return dict(ok=True, released=True, owner=owner)
        if A["mode"] != "reserve":
            raise Bad("incorrect environment reservation operation")
        if existing not in (None, owner):
            return dict(ok=False, busy=True)
        p = E
        while not os.path.isdir(p):
            parent = os.path.dirname(p)
            if parent == p:
                raise Bad("cannot identify the environment filesystem")
            p = parent
        free = shutil.disk_usage(p).free
        now = int(time.time())
        ok = free >= A["need"]
        if ok and existing is None:
            C.atomic_write(path, owner + "\n", mode=0o600)
        target = mark if ok else os.path.join(SD, n + proto.ENV_MARK["failed"])
        C.atomic_write(target, (proto.ENV_BUILDING_FMT % (A["hash"], now) if ok else
                               proto.ENV_NOSPACE_FMT % (A["hash"], now, A["need"], free)) + "\n")
        # A forced rebuild cannot continue to advertise the older verdict.
        try:
            os.remove(os.path.join(SD, n + proto.ENV_MARK["ok"]))
        except FileNotFoundError:
            pass
        return dict(ok=ok, free=free, need=A["need"], **({"owner":owner} if ok else {}))


# ---------------- store data dir ----------------
def store_dir(A):
    return os.path.realpath(os.path.expanduser(A["data"]))


def op_done(A):
    """items {name: dict(out, done[, ws])} → {name: missing done items} ([] = done). A workspace step (ws) is judged in its workspace
    dir, not at out (where its copy sits on executors)."""
    D = store_dir(A)
    return {k: done_missing(D, v["ws"] if v.get("ws") else rel_ok(v["out"]), v["done"]) for k, v in A["items"].items()}


def matches(D, pat):
    """A glob relative to the data dir → matching paths (a dir counts as everything under it)."""
    return glob.glob(os.path.join(D, rel_ok(pat)), recursive=True)


def newest(paths):
    return max((st.st_mtime for top in paths for _, st in C.source_files(top)), default=None)


def result_lock(data):
    """Serialize result publication with conditional completion-marker removal."""
    if os.environ.get("TASKQ_ROOT"):
        suffix = hashlib.sha256(os.fsencode(data)).hexdigest()[:20]
        path = os.path.join(root(), proto.ROOT["state"], "result-" + suffix + ".lock")
    else:
        path = os.path.join(data, ".relay-publish.lock")
    check_inbox(path)
    return C.flock(path)


def marker_identity(D, matches):
    def identity(st):
        return [st.st_dev, st.st_ino, st.st_mode, st.st_size, st.st_mtime_ns, st.st_ctime_ns]

    files = []
    for path in sorted(matches):
        info = os.lstat(path)
        target = None
        if stat.S_ISLNK(info.st_mode):
            try:
                target = identity(os.stat(path))
            except FileNotFoundError:
                pass
        files.append([os.path.relpath(path, D), identity(info), target])
    return files


def op_probe(A):
    """Read file counts and times; optionally capture identities for completion markers."""
    D = store_dir(A)
    res = {}
    identify = set(A.get("identify") or ())
    for pat in A["pats"]:
        if A.get("inputs"):
            try:
                rows = C.input_inventory(D, rel_ok(pat))
                res[pat] = dict(n=len(rows), newest=max(st.st_mtime for _, st in rows))
            except OSError as e:
                res[pat] = dict(n=0, reason=str(e))
        elif pat in identify:
            got = matches(D, pat)
            before = marker_identity(D, got)
            latest = newest(got)
            if before == marker_identity(D, matches(D, pat)):
                res[pat] = dict(n=len(got), newest=latest, identity=before)
        else:
            got = matches(D, pat)
            res[pat] = dict(n=len(got), newest=newest(got), size=C.du(got, follow=True)[0] if A.get("size") else None)
    return res


def op_rm_if(A):
    """Remove planned completion markers only if their exact Store observations still hold."""
    D = store_dir(A)
    expected = A["expected"]
    if not expected:
        raise Bad("no completion markers were observed")
    with result_lock(D):
        observed = {pat: marker_identity(D, matches(D, pat)) for pat in expected}
        if observed != expected:
            raise Bad("completion markers changed; wait for a fresh result snapshot")
        return op_rm(dict(data=D, pats=list(expected)))


def op_rm(A):
    """pats: globs of files to delete (relative to the data dir; write dir/** for everything under a dir) → dict(n=files removed,
    bytes=freed, dirs=matched directories left because they still hold something). Removes files and links only, never a directory
    with something in it and nothing outside the data dir; a matched directory that is empty afterwards goes too."""
    D = store_dir(A)
    n, freed, dirs = 0, 0, set()
    for pat in A["pats"]:
        for p in matches(D, pat):
            if not C.inside(p, D) or os.path.realpath(p) == D:
                continue
            if os.path.isdir(p) and not os.path.islink(p):
                dirs.add(os.path.normpath(p))
                continue
            x = os.lstat(p)
            freed += x.st_blocks * 512 if stat.S_ISREG(x.st_mode) and x.st_nlink == 1 else 0
            os.remove(p)
            n += 1
    left = 0
    for d in sorted(dirs, key=len, reverse=True):  # deepest first, so a dir whose subdirs all went goes too
        try:
            os.rmdir(d)
        except OSError:
            left += 1
    return dict(n=n, bytes=freed, dirs=left)


# ---------------- machines with files to send (store data, hub wheelhouse): push to executors, fetch, backup ----------------
def core_path(*parts):
    return os.path.join(os.path.dirname(HERE), *parts)


def mods():
    """Scheduler modules needed only for transfers and spec resolution (names, spec, mtab, tunnel; they read config and
    plugins): import lazily so executor operations do not need them."""
    for d in ("sites", "sync"):
        if core_path(d) not in sys.path:
            sys.path.insert(0, core_path(d))
    import mtab
    import names
    import spec
    import tunnel
    return mtab, names, spec, tunnel


def task_call(f, *a, **kw):
    """Errors from specs and plugins (RelayError, SpecError) → Bad: the hub gets the reason."""
    _, N, S, _ = mods()
    try:
        return f(*a, **kw)
    except (N.RelayError, S.SpecError) as e:
        raise Bad(str(e)) from None


def reach(name):
    """From this machine to executor name: → its root. Machines with ssh=None all live on the hub machine and see each other
    as local (tunnel.local)."""
    M = mods()[0]
    m, me = M.machine(name), M.whoami()
    if name != me and m["ssh"] is None and (me is None or M.machine(me)["ssh"] is not None):
        raise Bad(f"{name} is on the hub machine (ssh is None); {me} cannot reach it")
    return m["root"].rstrip("/")


def op_export(A):
    """spec: a resolved spec → what sending this task needs (sites/names.py export, on the store data dir):
    dict(params, views, outs, cleanup, texts={relative path: base64}, files=[[relative path, bytes, mtime ns, real path on the store]],
    links=[[link in a workspace copy, its target, real path on the store]])."""
    N = mods()[1]
    D = store_dir(A)
    ex = task_call(N.export, A["spec"], D)
    files = []
    for rel, p in ex["files"]:
        x = os.stat(p)
        files.append([rel, x.st_size, x.st_mtime_ns, p])
    texts = {k: base64.b64encode(v if isinstance(v, bytes) else v.encode()).decode() for k, v in ex["texts"].items()}
    return dict(params=ex["params"], views=ex["views"], outs=ex["outs"], cleanup=ex["cleanup"], texts=texts, files=files,
                links=ex.get("links") or [], **({"mounted_dirs": ex["mounted_dirs"], "writable": ex["writable"]} if "mounted_dirs" in ex else {}), **({"spec": ex["spec"]} if "spec" in ex else {}))


def op_push(A):
    """to: executor; files [[relative path, path here]]; into: "data" or "pkgs" → put each file at that relative path under the
    executor's R/<into> (tunnel.push: a file already there with the same size and mtime is skipped; same host: hard link when
    possible, unless copy: a workspace copy, whose step may change its files in place) → relative paths not transferred."""
    T = mods()[3]
    R = root()
    troot = reach(A["to"])
    if A["into"] not in ("data", "pkgs"):
        raise Bad(f"cannot push into {A['into']}")
    os.makedirs(sub(R, "tmp"), exist_ok=True)
    tmp = tempfile.mkdtemp(prefix="push_", dir=sub(R, "tmp"))
    try:
        rels = []
        for rel, p in A["files"]:
            r = rel_ok(rel)
            q = os.path.join(tmp, r)
            os.makedirs(os.path.dirname(q), exist_ok=True)
            os.symlink(os.path.realpath(p), q)
            rels.append(r)
        return T.push(A["to"], tmp, f"{troot}/{proto.ROOT[A['into']]}", sorted(rels), link=not A.get("copy"), inputs=A["into"] == "data")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def place(src, D, written, sp, links=()):
    """Move verified results (under src, same relative paths as the data dir) into data dir D, markers last: regular files →
    files matching fetch.extra in out's parent (keep existing ones) → output symlinks (links [(relative path, target relative
    to the data dir)], written as relative links) → flush them and their dirs to disk → MANIFEST.json → done markers (in
    reverse done order, first item last) → flush the markers' dirs. After a power cut a marker never points at missing data."""
    S = mods()[2]
    o = S.outputs(sp)
    rout = o["outs"][0]
    par = os.path.dirname(rout)
    rank = {f"{rout}/{alt}": n for n, item in enumerate(o["done"]) for alt in item}
    first, parent, man, done = [], [], [], []
    for w in written:
        group = (done if w in rank else man if w == f"{rout}/{proto.MANIFEST}" else parent
                 if os.path.dirname(w) == par and any(fnmatch.fnmatch(os.path.basename(w), x) for x in o["extra"]) else first)
        group.append(w)
    marker_links = {w: target for w, target in links if w in rank or w == f"{rout}/{proto.MANIFEST}"}
    targets = dict(links)
    for marker, target in marker_links.items():
        seen = {marker}
        while target in targets and target not in seen:
            seen.add(target)
            target = targets[target]
        if target in seen or not (os.path.exists(os.path.join(src, target))
                                  or os.path.exists(os.path.join(D, target))):
            raise Bad(f"completion link {marker} has no available result target: {target}")
    done.extend(w for w in marker_links if w in rank)
    if f"{rout}/{proto.MANIFEST}" in marker_links:
        man.append(f"{rout}/{proto.MANIFEST}")
    done.sort(key=lambda w: -rank[w])

    def mv(w):
        p = os.path.join(D, w)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        os.replace(os.path.join(src, w), p)

    def put_link(rel, to):
        p = os.path.join(D, rel)
        C.atomic_link(os.path.relpath(os.path.join(D, to), os.path.dirname(p)), p)

    def publish(w):
        if w in marker_links:
            put_link(w, marker_links[w])
        else:
            mv(w)

    moved = list(first)
    for w in first:
        mv(w)
    for w in parent:
        if not os.path.exists(os.path.join(D, w)):
            mv(w)
            moved.append(w)
    for rel, to in links:
        if rel not in marker_links:
            put_link(rel, to)
    markers = man + done
    # Flush marker bodies in staging before moving their names into view.
    data = [os.path.join(D, w) for w in moved]
    data.extend(os.path.join(src, w) for w in markers if w not in marker_links)
    W.commit_markers(D, data, moved + [r for r, _ in links] + markers, markers, publish)


def durable_result_receipt(path, record):
    """Acknowledge only after both the receipt's body and its directory entry are durable."""
    C.atomic_write(path, json.dumps(record), mode=0o600)
    flush_result_receipt(path)


def flush_result_receipt(path):
    parent = os.path.dirname(path)
    C.fsync_paths([path, parent, os.path.dirname(parent)])


def read_result_receipt(path):
    check_inbox(path)
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, ValueError):
        return None


def op_pull(A):
    """frm: executor; spec; items [[relative path, bytes, mtime ns]], links [[relative path, target relative to the data dir]]:
    outputs listed by list over there → fetch into .relay_in/<safe key> under the store data dir (skip files from a previous
    partial fetch with matching size and mtime), verify against the spec (names.import_), then place them in the data dir
    (place, markers last) → dict(files, links). The listing comes from the executor: a path that is not one of this task's
    results (spec.owns; links only inside the output dirs) stops the fetch before anything is written."""
    _, N, S, T = mods()
    D = store_dir(A)
    sp = A["spec"]
    if sp.get("ws") and sp.get("params", {}).get("mounted"):
        import mounted
        try:
            return mounted.publish(A, D, sp, T, sys.modules[__name__])
        except ValueError as e:
            raise Bad(str(e)) from None
    if sp.get("ws"):
        return pull_ws(A, D, sp, S, T)
    o = S.outputs(sp)
    links = [(rel_ok(r), rel_ok(t)) for r, t in A["links"]]
    off = [r for r, _ in links if not any(C.under(r, x) for x in o["outs"])]
    if off:
        raise Bad(f"links for {sp['key']} are not inside the output dirs: {off[:3]}")
    want = {rel_ok(r): [n, m] for r, n, m in A["items"]}
    off = [r for r in want if not S.owns(o, r)]
    if off:
        raise Bad(f"files listed for {sp['key']} are not its results: {off[:3]}")
    token = A.get("token")
    signature = proto.result_receipt(token, A["frm"], sp, A["items"], A["links"]) if token else None
    # Keep one receipt per task and Store, rather than one permanent file per attempt.
    receipt_id = hashlib.sha256(json.dumps([D, sp["key"]]).encode()).hexdigest()
    if os.environ.get("TASKQ_ROOT"):
        receipt_dir = os.path.join(root(), proto.ROOT["state"], "result-receipts")
    else:
        receipt_dir = os.path.join(D, ".relay-receipts")
    receipt_path = os.path.join(receipt_dir, receipt_id + ".json")
    paths = [os.path.join(D, r) for r in (want.keys() | dict(links).keys())]

    def already_published():
        record = read_result_receipt(receipt_path)
        if not isinstance(record, dict) or not isinstance(record.get("result"), dict):
            return None
        if record["result"].get("receipt") != signature:
            return None
        try:
            if marker_identity(D, paths) != record.get("observed"):
                return None
        except (FileNotFoundError, NotADirectoryError):
            return None
        # A crash or fsync error may leave a readable but unconfirmed receipt.
        flush_result_receipt(receipt_path)
        return record["result"]

    if signature:
        with result_lock(D):
            if result := already_published():
                return result
    troot = reach(A["frm"])
    name = proto.safe(sp["key"])
    if token:
        name += "." + hashlib.sha256(token.encode()).hexdigest()
    inbox = os.path.join(D, proto.RELAY_INBOX, name)
    out = inbox + ".real"
    check_inbox(out)
    fetch(T, A["frm"], f"{troot}/{proto.ROOT['data']}", inbox, want)
    shutil.rmtree(out, ignore_errors=True)
    os.makedirs(inbox, exist_ok=True)
    written = task_call(N.import_, sp, inbox, out, D, links=[r for r, _ in links])
    if set(written) != set(want):
        raise Bad(f"{sp['key']}: fetched inventory differs from the executor listing, not publishing")
    result = dict(files=len(written), links=len(links))
    with result_lock(D):
        if signature and (committed := already_published()):
            result = committed
        else:
            place(out, D, written, sp, links)
            if signature:
                check_inbox(receipt_path)
                # Removing staging links can change the ctime of the published inode.
                for d in (inbox, out):
                    shutil.rmtree(d, ignore_errors=True)
                result["receipt"] = signature
                durable_result_receipt(receipt_path, dict(result=result, observed=marker_identity(D, paths)))
    for d in (inbox, out):
        shutil.rmtree(d, ignore_errors=True)
    return result


def check_inbox(inbox):
    if os.path.islink(inbox) or os.path.islink(os.path.dirname(inbox)):
        raise Bad(f"refusing a linked inbox: {inbox}")


def fetch(T, frm, src, inbox, want):
    """Reuse verified files from a previous attempt, removing stale entries without following links."""
    check_inbox(inbox)
    want = dict(want)
    if os.path.exists(inbox):
        for path, st in C.walk_files(inbox):
            rel = os.path.relpath(path, inbox)
            if stat.S_ISREG(st.st_mode) and W.same([st.st_size, st.st_mtime_ns], want.get(rel)):
                del want[rel]
            else:
                os.unlink(path)
    for rel in want:
        path = os.path.join(inbox, rel)
        if os.path.isdir(path):
            # Previous attempts can leave now-empty directories where the new
            # inventory expects files. Never discard cached files or follow links.
            for root, _, _ in os.walk(path, topdown=False, followlinks=False):
                os.rmdir(root)
    if want:
        bad = T.pull(frm, src, inbox, [(r, *v) for r, v in want.items()])
        if bad:
            raise Bad(f"{len(bad)} files were not fetched ({bad[:3]})")
        missing = absent(inbox, [(r, *v) for r, v in want.items()])
        if missing:
            raise Bad(f"{len(missing)} files missing or changed after transfer ({missing[:3]})")


def pull_ws(A, D, sp, S, T):
    """pull for a workspace step (queue/ws.py): the copy's listing over there (items and links under out) is merged into the workspace
    dir against what was sent (ws_merge.plan): the files needed land in its proto.WS_IN first, then move into place; part logs go to
    the store's part log dir and the workspace's proto.WS_LOGS; the done markers come last → dict(files, links, deleted, conflicts).
    Links sent with the copy (sent's links) stay as they are; a file or dir in their place over there, or anything that would be
    written or deleted through a link in the workspace dir, stops the merge before anything is written."""
    ws, out, frm = sp["ws"], rel_ok(sp["out"], 2), A["frm"]
    o = S.outputs(sp)
    done = [item[0] for item in o["done"]]
    token = A.get("token")
    def digest(contents):
        return hashlib.sha256(json.dumps(contents, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    signature = proto.result_receipt(token, frm, sp, A["items"], A["links"]) if token else None
    receipt_path = os.path.join(ws, proto.WS_RECEIPT)

    def identities():
        return marker_identity(ws, [os.path.join(ws, rel_ok(r)) for r in done])

    sent = W.read_sent(ws)
    if signature:
        with result_lock(D), lock(root()):
            sent = W.read_sent(ws)
            try:
                with open(receipt_path) as f:
                    last = json.load(f)
                if (last.get("digest") == signature and (sent is None or last.get("sent") == digest(sent))
                        and last.get("markers") == identities()):
                    flush_result_receipt(receipt_path)
                    if sent is not None:
                        os.unlink(os.path.join(ws, proto.WS_SENT))
                    shutil.rmtree(os.path.join(ws, proto.WS_IN), ignore_errors=True)
                    return dict(last["result"], receipt=signature)
            except (FileNotFoundError, ValueError, AttributeError, KeyError):
                pass
    if sent is None:
        raise Bad(f"{sp['key']}: no {proto.WS_SENT} in {ws} (what its copy was sent with), cannot merge it back")
    if sent["to"] != frm or sent["step"] != sp["params"]["step"]:
        raise Bad(f"{sp['key']}: {proto.WS_SENT} in {ws} belongs to another step or executor")
    sl = {r for r, _ in sent.get("links") or []}
    dev, logs, off = {}, {}, []
    for rel, size, mtime in A["items"]:
        r = rel_ok(rel)
        if C.under(r, out) and r != out:
            if not W.own(os.path.relpath(r, out)):
                dev[os.path.relpath(r, out)] = [size, mtime]
        elif o["logs"] and r.startswith(o["logs"]) and proto.SAFE not in r[len(o["logs"]):]:
            logs[os.path.basename(r)] = [size, mtime]
        else:
            off.append(rel)
    if off:
        raise Bad(f"files listed for {sp['key']} are not in its workspace copy: {off[:3]}")
    for rel, t in A["links"]:
        r, t = rel_ok(rel), rel_ok(t)
        if C.under(r, out) and r != out and os.path.relpath(r, out) in sl:
            continue
        if not C.under(r, out) or r == out or not C.under(t, out):
            raise Bad(f"{sp['key']}: link {rel} in the workspace copy points outside it ({t}); only links within the copy come back")
        if C.under(r, t) or C.under(t, os.path.join(out, proto.WS_DIR)):
            raise Bad(f"{sp['key']}: invalid internal link {r} -> {t}")
        if not W.own(os.path.relpath(r, out)):
            dev[os.path.relpath(r, out)] = os.path.relpath(t, out)
    listed = {os.path.relpath(rel_ok(i[0]), out) for i in A["items"]}
    miss = proto.done_missing(o["done"], lambda a: os.path.normpath(a) in listed)
    if miss:
        raise Bad(f"{sp['key']}: the workspace copy over there has no done marker {miss}")
    odd = sorted(r for r in dev if any(C.under(r, x) for x in sl))
    if odd:
        raise Bad(f"{sp['key']}: {odd[0]} came back where a link was sent; a step must not replace a linked file or dir")
    have = {x[0]: list(x[1:]) for x in sent.get("files") or []}
    rels = set(dev) | set(have)
    local = {r: W.entry(os.path.join(ws, r), ws) for r in rels}
    p = W.plan(have, dev, local)
    conflicts = {r: W.beside(r, frm) for r in p["both"] if not isinstance(dev[r], str)}
    if conflicts:
        dev = {r: conflicts.get(target, target) if isinstance(target, str) else target for r, target in dev.items()}
        p = W.plan(have, dev, local)
    via = next(((r, v) for r in p["take"] + p["both"] + p["gone"] for v in [W.via_link(ws, r)] if v), None)
    if via:
        raise Bad(f"{sp['key']}: {via[0]} would be written or deleted through the link {via[1]} in {ws}; replace that link by a dir, then retry")
    need = {r: dev[r] for r in p["take"] if not isinstance(dev[r], str)}
    for r in p["both"]:
        side = W.beside(r, frm)
        local[side] = W.entry(os.path.join(ws, side), ws)
        if not isinstance(dev[r], str) and (local[side] is None or W.same(local[side], dev[r])):
            need[r] = dev[r]
    inbox = os.path.join(ws, proto.WS_IN)
    logd = os.path.join(ws, proto.WS_LOGS)
    troot = reach(frm)
    fetch(T, frm, f"{troot}/{proto.ROOT['data']}/{out}", inbox, need)
    bad = T.pull(frm, f"{troot}/{proto.ROOT['data']}/{proto.TASK_LOGS}", logd, [(n, *v) for n, v in logs.items()]) if logs else []
    if bad:
        raise Bad(f"{len(bad)} files were not fetched ({bad[:3]})")
    result = dict(files=sum(1 for r in p["take"] if not isinstance(dev[r], str)),
                  links=sum(1 for r in p["take"] if isinstance(dev[r], str)),
                  deleted=p["gone"], conflicts=[[r, W.beside(r, frm)] for r in p["both"]])

    if signature:
        result["receipt"] = signature

    def receipt():
        durable_result_receipt(receipt_path, dict(digest=signature, sent=digest(sent), markers=identities(), result=result))

    with result_lock(D), lock(root()):
        if W.read_sent(ws) != sent:
            raise Bad(f"{sp['key']}: {proto.WS_SENT} changed while fetching; retry the merge")
        try:
            W.apply(ws, inbox, p, dev, frm, local, logs=[os.path.join(logd, n) for n in sorted(logs)],
                    log_dirs=[os.path.join(D, proto.TASK_LOGS), logd], done=done, sent=have,
                    receipt=receipt if signature else None)
        except W.Unsent as e:
            raise Bad(str(e)) from None
    return result


def op_sent(A):
    """ws, step, to, files [[rel to ws, size, mtime ns]], links [[rel to ws, target rel to the data dir over there]]: record in the workspace dir what its copy was sent with (proto.WS_SENT)."""
    if A.get("virtual"):
        os.makedirs(A["ws"], exist_ok=True)
    if not os.path.isdir(A["ws"]):
        raise Bad(f"no workspace dir {A['ws']}")
    with lock(root()):
        if "expected" in A and W.read_sent(A["ws"]) != A["expected"]:
            raise Bad(f"{proto.WS_SENT} changed during patch; retry the patch")
        if "writable" in A:
            import mounted
            mounted.remember(A)
        else:
            W.write_sent(A["ws"], A["step"], A["to"], A["files"], A.get("links") or [])
    return True


def op_ws_patch(A):
    """key, out (a workspace copy here, relative to the data dir), files [[rel to the copy, size, mtime ns, its entry as sent or
    None]] (taskq patch): without apply -> dict(state: key's state in this queue, there: the rels the copy already has in that version,
    changed: the others whose version in the copy is no longer the one sent). apply: under the data lock each file the store pushed
    under <copy>/proto.WS_IN with that size and mtime replaces the copy's, except where the copy changed since it was sent; the inbox
    goes -> dict(state, moved, changed, missing). Refuse if the checked task instance (added) left or finished meanwhile."""
    R = root()
    out = rel_ok(A["out"], 2)
    copy = os.path.join(sub(R, "data"), out)
    if not os.path.isdir(copy):
        raise Bad(f"no workspace copy {out} here")
    files = [(rel_ok(f[0]), f[1], f[2], f[3]) for f in A["files"]]
    if any(r == proto.WS_DIR or r.startswith(proto.WS_DIR + "/") for r, *_ in files):
        raise Bad(f"taskq's own files ({proto.WS_DIR}) are not patched")

    inbox = os.path.join(copy, proto.WS_IN)
    apply = A.get("apply")
    moved, chg, miss = [], [], []
    with lock(R):
        check_inbox(inbox)
        task = next((t for t in local_status()["tasks"] if t["key"] == A["key"]), {})
        state, added = task.get("state"), task.get("added")
        if apply and (state in (None, proto.S_DONE) or added is None or added != A.get("added")):
            if state == proto.S_DONE and added is not None and added == A.get("added"):
                shutil.rmtree(inbox, ignore_errors=True)
            return dict(state=state, refused=True, moved=[], changed=[], missing=[])
        for rel, size, mtime, was in files:
            dst, src = os.path.join(copy, rel), os.path.join(inbox, rel)
            if W.via_link(copy, rel):
                chg.append(rel)
                continue
            now = W.entry(dst, copy)
            if W.same(now, [size, mtime]):
                moved.append(rel)  # already applied, even if its receipt was lost
            elif now != was and not W.same(now, was):
                chg.append(rel)
            elif apply:
                if W.via_link(inbox, rel) or not W.same(W.entry(src, inbox), [size, mtime]):
                    miss.append(rel)
                    continue
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                os.replace(src, dst)
                moved.append(rel)
        if not apply:
            return dict(state=state, added=added, there=sorted(moved), changed=chg)
        C.fsync_paths([os.path.join(copy, r) for r in moved] + W.dirs_up(copy, moved))
        shutil.rmtree(inbox, ignore_errors=True)
    return dict(state=state, moved=moved, changed=chg, missing=miss)


def op_collect(A):
    """specs → how these tasks look in the store data dir (spec.py collect, the same as in executor status); wait: max seconds
    to wait."""
    S = mods()[2]
    return S.collect([S.at_store(s) for s in A["specs"]], store_dir(A), wait=A.get("wait"))


def op_facts(A):
    """items [dict(spec, since, tags)] → results and logs for each task in the store data dir (spec.facts: the same as the
    executor queue computes locally); the hub queue uses it to decide state."""
    S = mods()[2]
    return S.facts([dict(it, spec=S.at_store(it["spec"])) for it in A["items"]], store_dir(A))


def backup_sources(_, paths):
    """Sent to the source before copying any of the batch."""
    import os
    for path in paths:
        if os.path.realpath(path) == "/" or not os.path.isdir(path):
            raise ValueError(f"{path} must be a directory other than /")
        with os.scandir(path):
            pass
    return True


def backup_destinations(top, paths):
    """Reject unsafe parents and report trees that require a full check. Runs at destination."""
    import os
    if os.path.realpath(top) == "/":
        raise ValueError("the backup directory must not be /")
    missing = []
    for path in paths:
        dest = top
        for part in path.split("/"):
            dest = os.path.join(dest, part)
            if os.path.islink(dest) or os.path.lexists(dest) and not os.path.isdir(dest):
                raise ValueError(f"unsafe backup directory {dest}")
        if not os.path.isdir(dest):
            missing.append(path)
    return missing


def op_backup(A):
    """Copy a batch via the store. Only links within one source machine can refer to each other."""
    import cfg
    import schema
    M = cfg.mtab()
    target, into, host = A["to"], A["into"], M.backup_host()
    if target not in M.MACHINES or target in (M.store(), host) or not into:
        raise Bad(f"invalid backup destination {target!r}")
    groups, errors = schema.backup_paths(A["paths"], M.MACHINES, target, host)
    if errors:
        raise Bad("; ".join(errors))
    cache = cfg.state("backup-index")
    # Serialize manual and scheduled runs before either can create the machine namespace.
    with C.flock(os.path.join(cache, hashlib.sha256(target.encode()).hexdigest() + ".lock")):
        return copy_trees(target, into, groups, host, cache, A.get("full", False))


def copy_trees(target, into, groups, host, cache, full):
    T = mods()[3]
    cacheable = not any(C.inside(cache, path) for path in groups.get(host, {}))
    try:
        for name, paths in groups.items():
            if name == host:
                backup_sources("/", paths)
            elif T.remote(name, backup_sources, "/", list(paths), force_remote=True) is not True:
                raise Bad(f"cannot verify source {name}")
        missing = T.remote(target, backup_destinations, into, [p for paths in groups.values() for p in paths.values()],
                           force_remote=bool(T.machines().machine(target)["agent"]))
        if not isinstance(missing, list):
            raise Bad(f"cannot verify destination {target}")
    except (OSError, ValueError, RuntimeError) as e:
        raise Bad(str(e)) from None
    out, errs = [], []
    for name, paths in groups.items():
        moved = {p: os.path.join(into, rel) for p, rel in paths.items()}
        for here, there in moved.items():
            label = f"{name}:{here}"
            print(f"backup of {label} to {target}:{there}", file=sys.stderr, flush=True)
            digest = hashlib.sha256(json.dumps([name, here, target, there]).encode()).hexdigest()
            index = os.path.join(cache, digest + ".json") if cacheable else None
            try:
                r = T.mirror(target, here, there, moved, source=None if name == host else name,
                             index=index, full=full or paths[here] in missing)
            except (OSError, ValueError, RuntimeError) as e:
                errs.append(f"{label}: {e}")
                continue
            bad = r.pop("bad")
            out.append(dict(r, path=label))
            print(f"{label}: {r['files']} files ({r['bytes'] / 1e9:.2f} GB) and {r['links']} links copied, {r['same']} files already there"
                  + (f", {len(bad)} not copied" if bad else ""), file=sys.stderr, flush=True)
            if bad:
                errs.append(f"{label}: {len(bad)} not copied ({', '.join(bad[:5])}{' ...' if len(bad) > 5 else ''})")
    if errs:
        raise Bad("; ".join(errs))
    return out


OPS = {k[3:]: v for k, v in globals().items() if k.startswith("op_")}


def main(argv):
    if len(argv) != 1 or argv[0] not in OPS:
        sys.exit("usage: site_ops.py <" + "|".join(sorted(OPS)) + "> (args are JSON on stdin)")
    out, sys.stdout = sys.stdout, sys.stderr  # progress (tunnel, backup) goes to stderr; stdout carries only the result line
    try:
        res = OPS[argv[0]](json.load(sys.stdin))
    except Bad as e:
        sys.exit(f"{argv[0]}: {e}")
    finally:
        sys.stdout = out
    print(proto.JSON_MARK + json.dumps(res), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
    if sys.argv[1] == "collect":
        os._exit(0)  # do not wait for stalled storage readers after flushing the result

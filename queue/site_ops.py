#!/usr/bin/env python3
"""Operations run on an executor or the store: the hub calls them through relay_remote.op, running the bundle in that
machine's root (local machines too). Root R is TASKQ_ROOT; store operations also get the data dir (data). Operations import
only what they need, and progress goes to stderr.

    python3 site_ops.py <op>    args are one JSON object on stdin; the result is one line starting with proto.JSON_MARK;
                                on failure: non-zero exit, error on stderr. Operations: status, states, have, place,
                                list, drop, gc, env_mark, env_states, export, pull, sent, collect, facts,
                                backup, push
"""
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
import ws_files as W  # noqa: E402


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


def lock(R):
    return C.flock(os.path.join(R, proto.ROOT["data_lock"]))


# ---------------- inputs ----------------
def absent(data, files):
    """Coarse disk timestamps are sufficient only inside a versioned shared cache."""
    missing = []
    for rel, size, mt, *hashes in files:
        path = os.path.join(data, rel_ok(rel))
        try:
            st = os.lstat(path)
            if (stat.S_ISREG(st.st_mode) and st.st_nlink == 1
                    and W.same([st.st_size, st.st_mtime_ns], [size, mt])
                    and (not hashes or not hashes[0] or C.sha256(path) == hashes[0])):
                continue
        except FileNotFoundError:
            pass
        missing.append(rel)
    return missing


def workspace_copy(a, *, place):
    """Check the complete private tree before pushing and again under the placement lock."""
    R = root()
    data = sub(R, "data")
    out = rel_ok(a["out"], 2)
    roots = {out, *a["shared"]}
    if any(os.path.dirname(rel_ok(p, 2)) != proto.WS_COPIES for p in roots):
        raise Bad("invalid workspace root")
    files = {r for r, *_ in a["files"]}
    links = dict(a["links"])
    dirs = set(a["dirs"])
    members = files | links.keys() | dirs
    dirs.update(d for r in members for d in W.parents(r) if d != proto.WS_COPIES)
    if (files & links.keys() or dirs & (files | links.keys()) or out not in dirs
            or any(rel_ok(p, 2) != p or "/".join(p.split("/")[:2]) not in roots for p in members)
            or any(not C.under(r, out) or (t not in members and t not in dirs) or C.under(r, t) for r, t in links.items())):
        raise Bad("inconsistent workspace inventory")
    with lock(R):
        if os.path.islink(os.path.join(data, proto.WS_COPIES)):
            raise Bad("invalid copy directory")
        metadata = {os.path.join(out, p) for p in (proto.WS_DIR, proto.WS_DONE)}
        # A killed runner may leave its reservation. It still blocks completion
        # and is replaced by begin only after this exact step is allowed to run.
        marker = rel_ok(a["marker"]) if "marker" in a else ""
        pending = os.path.join(out, marker + proto.TMP) if os.path.dirname(marker) == proto.WS_DONE else None
        def inspect(d):
            with os.scandir(os.path.join(data, d)) as entries:
                for entry in entries:
                    rel = os.path.join(d, entry.name)
                    if (rel in dirs or rel in metadata) and entry.is_dir(follow_symlinks=False):
                        inspect(rel)
                    elif rel in links and entry.is_symlink():
                        continue
                    elif rel == pending and entry.is_file(follow_symlinks=False):
                        st = entry.stat(follow_symlinks=False)
                        if st.st_size or st.st_nlink != 1 or st.st_uid != os.geteuid():
                            raise Bad(f"invalid completion reservation: {rel}")
                    elif rel not in files or not entry.is_file(follow_symlinks=False):
                        raise Bad(f"workspace copy contains unexpected entries: {rel}; keeping the copy for inspection")
        for r in roots:
            path = os.path.join(data, r)
            if os.path.lexists(path):
                if os.path.islink(path) or (r in dirs) != os.path.isdir(path):
                    raise Bad(f"unexpected mount type: {r}")
                if r in dirs:
                    inspect(r)
        missing = absent(data, a["files"])
        if not place:
            return dict(missing=missing, free=shutil.disk_usage(data).free)
        if missing:
            return dict(missing=missing)
        for d in sorted(dirs):
            os.makedirs(os.path.join(data, d), exist_ok=True)
        for r, t in links.items():
            C.atomic_link(os.path.relpath(t, os.path.dirname(r)), os.path.join(data, r))
        for r in links:
            if not os.path.exists(os.path.join(data, r)):
                raise Bad(f"dangling or cyclic workspace link: {r}")
        return dict(missing=[], private_bytes=C.du([os.path.join(data, out)])[0])


def op_have(A):
    return workspace_copy(A, place=False)


def op_place(A):
    return workspace_copy(A, place=True)


def op_list(A):
    """List only writable mounts, the completion marker and the task's own part logs."""
    import mounted
    data, out = sub(root(), "data"), rel_ok(A["out"], 2)
    try:
        items, dirs, links = mounted.inventory(data, out, A["rw_targets"])
        marker = rel_ok(A["marker"])
        done = W.complete(os.path.join(data, out), marker)
    except (ValueError, OSError) as e:
        raise Bad(str(e)) from None
    paths = list(proto.part_files(data, proto.safe(A["key"])))
    if done:
        paths.append(os.path.join(data, out, marker))
    for p in paths:
        st = os.lstat(p)
        if not stat.S_ISREG(st.st_mode):
            raise Bad(f"not a regular file: {p}")
        items.append([os.path.relpath(p, data), st.st_size, st.st_mtime_ns])
    return dict(done=done, items=items, links=links, mounted_dirs=dirs)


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
    tasks = local_status()["tasks"]
    if A and (keys := A.get("idle_inputs")):
        import taskq
        # These tasks cannot be claimed until the staging lock holder clears
        # their input markers. A stale or unreadable claim is not permission.
        idle = {t["key"] for t in tasks if t["state"] == proto.S_INPUT and not t.get("worker") and not t.get("control_error")}
        return all(k in idle and taskq.ST().no_claim(k) for k in keys)
    return {t["key"]: t["state"] for t in tasks}


def env_states(R, A):
    """Raw per-environment evidence. A read error is distinct from absent markers."""
    sd = sub(R, "envs_ok")
    er = os.path.expanduser(A.get("env_root") or sub(R, "envs"))
    return {n: C.env_markers(sd, er, n) for n in A.get("envs") or []}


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
    """A: sched (the executor type), env_root, envs and optional resource flags."""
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
    free = shutil.disk_usage(data).free
    clipped = set()
    tails = live_logs(data, st["tasks"], clipped)
    return dict(taskq=st, tasks=col.get("tasks"), tails=tails, tail_clipped=sorted(clipped),
                seglogs=col.get("seglogs") or [], sched_raw=raw, resources=resources, free=free, dev=os.stat(data).st_dev,
                overrides_digest=C.observed_controls(os.path.join(R, proto.ROOT["overrides"])),
                envs_st=envs_st, now=int(time.time()), out_by_task=outputs_used(data, sp),
                bundle=os.path.basename(os.path.realpath(sub(R, "current"))))


# ---------------- cleanup ----------------
def op_gc(A):
    """soft_gb; free (bytes, measured when absent); cold: input paths no staged task uses, oldest first. Under the lock remove
    them in that order while free space is below soft_gb → dict(freed, removed (also ones already gone), free)."""
    R = root()
    D = sub(R, "data")
    soft = int(A["soft_gb"] * 1e9)
    with lock(R):
        free0 = A["free"] if A.get("free") is not None else shutil.disk_usage(D).free
        out = dict(freed=0, removed=[], free=free0)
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
        built, active = C.env_prefix_state(E, n, A["hash"])
        reuse = active and built == A["hash"]
        need = 0 if reuse else A["need"]
        ok = free >= need
        if ok and existing is None:
            C.atomic_write(path, owner + "\n", mode=0o600)
        target = mark if ok else os.path.join(SD, n + proto.ENV_MARK["failed"])
        C.atomic_write(target, (proto.ENV_BUILDING_FMT % (A["hash"], now) if ok else
                               proto.ENV_NOSPACE_FMT % (A["hash"], now, need, free)) + "\n")
        # A forced rebuild cannot continue to advertise the older verdict.
        try:
            os.remove(os.path.join(SD, n + proto.ENV_MARK["ok"]))
        except FileNotFoundError:
            pass
        return dict(ok=ok, free=free, need=need, reuse=reuse, **({"owner": owner} if ok else {}))


# ---------------- store data dir ----------------
def store_dir(A):
    return os.path.realpath(os.path.expanduser(A["data"]))


def result_lock(data):
    """Serialize result publication with conditional completion-marker removal."""
    if os.environ.get("TASKQ_ROOT"):
        suffix = hashlib.sha256(os.fsencode(data)).hexdigest()[:20]
        path = os.path.join(root(), proto.ROOT["state"], "result-" + suffix + ".lock")
    else:
        path = os.path.join(data, ".relay-publish.lock")
    check_inbox(path)
    return C.flock(path)


def core_path(*parts):
    return os.path.join(os.path.dirname(HERE), *parts)


def mods():
    """Scheduler modules needed only for transfers and spec resolution (spec, mtab, tunnel; they read config and
    plugins): import lazily so executor operations do not need them."""
    for d in ("sites", "sync"):
        if core_path(d) not in sys.path:
            sys.path.insert(0, core_path(d))
    import mtab
    import spec
    import tunnel
    return mtab, spec, tunnel


def reach(name):
    """From this machine to executor name: → its root. Machines with ssh=None all live on the hub machine and see each other
    as local (tunnel.local)."""
    M = mods()[0]
    if M.local(name) and not M.shares_files(name):
        raise Bad(f"{name} is on the hub machine (ssh is None); {M.whoami()} cannot reach it")
    return M.machine(name)["root"].rstrip("/")


def op_export(A):
    import mounted
    try:
        return mounted.export(A["spec"], store_dir(A))
    except (OSError, ValueError) as e:
        raise Bad(str(e)) from None


def op_push(A):
    """to: executor; files [[relative path, path here]]; into: "data" or "pkgs" → put each file at that relative path under the
    executor's R/<into> (tunnel.push: a file already there with the same size and mtime is skipped; same host: hard link when
    possible, unless copy: a workspace copy, whose step may change its files in place) → relative paths not transferred."""
    T = mods()[2]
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
        def check_versions():
            versions = A.get("versions", {})
            for rel, path in A["files"]:
                if rel in versions and os.stat(path).st_ctime_ns != versions[rel]:
                    raise Bad(f"read-only source changed during staging: {path}")
        check_versions()
        failed = T.push(A["to"], tmp, f"{troot}/{proto.ROOT[A['into']]}", sorted(rels), link=not A.get("copy"), inputs=A["into"] == "data")
        check_versions()
        return failed
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def op_pull(A):
    import mounted
    try:
        return mounted.publish(A, store_dir(A), A["spec"], mods()[2], sys.modules[__name__])
    except ValueError as e:
        raise Bad(str(e)) from None


def check_inbox(inbox):
    if os.path.islink(inbox) or os.path.islink(os.path.dirname(inbox)):
        raise Bad(f"refusing a linked inbox: {inbox}")


def fetch(T, frm, src, inbox, want):
    """The inbox is fresh. Verify content before changing anything in the Store."""
    if not want:
        return
    check_inbox(inbox)
    bad = T.pull(frm, src, inbox, [(r, *v[:2]) for r, v in want.items()])
    if bad:
        raise Bad(f"{len(bad)} files were not fetched ({bad[:3]})")
    missing = absent(inbox, [(r, *v) for r, v in want.items()])
    if missing:
        raise Bad(f"{len(missing)} files missing or changed after transfer ({missing[:3]})")


def op_sent(A):
    """Fence result publication with the assignment and initial writable inventory."""
    if A.get("virtual"):
        os.makedirs(A["ws"], exist_ok=True)
    if not os.path.isdir(A["ws"]):
        raise Bad(f"no workspace dir {A['ws']}")
    with lock(root()):
        if "writable" not in A:
            raise Bad("missing writable mount inventory")
        import mounted
        mounted.remember(A)
    return True


def op_collect(A):
    """specs → how these tasks look in the store data dir (spec.py collect, the same as in executor status); wait: max seconds
    to wait."""
    S = mods()[1]
    return S.collect([S.at_store(s) for s in A["specs"]], store_dir(A), wait=A.get("wait"))


def op_facts(A):
    """items [dict(spec, since, tags)] → results and logs for each task in the store data dir (spec.facts: the same as the
    executor queue computes locally); the hub queue uses it to decide state."""
    S = mods()[1]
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
    T = mods()[2]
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

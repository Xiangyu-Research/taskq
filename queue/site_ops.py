#!/usr/bin/env python3
"""Operations run on an executor or the store: the hub calls them through relay_remote.op, running the bundle in that
machine's root (local machines too). Root R is TASKQ_ROOT; store operations also get the data dir (data). Operations import
only what they need, and progress goes to stderr.

    python3 site_ops.py <op>    args are one JSON object on stdin; the result is one line starting with proto.JSON_MARK;
                                on failure: non-zero exit, error on stderr. Operations: status, states, progress, queue, prepare_copy,
                                list, drop, gc, env_mark, env_states, export, pull, baseline, collect, facts,
                                backup, push
"""
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import time

HERE = os.path.dirname(os.path.realpath(__file__))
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
class FileCount:
    """Report completed file operations on the existing stderr channel."""
    def __init__(self, total=None, *, cache=None, final=False):
        self.count, self.total = 0, total
        self.cache = cache
        self.final = final
        self.report()

    def step(self):
        self.count += 1
        if time.monotonic() >= self.next:
            self.report()

    def report(self):
        self.next = time.monotonic() + proto.XFER_SAMPLE
        if self.final:
            row = dict(phase="finalizing", verified=self.count, verify_total=self.total)
        elif self.total is None:
            row = dict(phase="scanning", scanned=self.count)
        else:
            row = dict(phase="checking", checked=self.count, check_total=self.total)
        if self.cache is not None:
            row["reused"] = self.cache.reused
        if __name__ == "__main__":
            print(proto.XFER_MARK + json.dumps(row), file=sys.stderr, flush=True)


def matches_file(path, size, mt, digest=None, *, cache=None):
    import mounted
    try:
        st = os.lstat(path)
        return (stat.S_ISREG(st.st_mode) and st.st_nlink == 1
                and W.same([st.st_size, st.st_mtime_ns], [size, mt])
                and (not digest or mounted.fingerprint(path, [st.st_size, st.st_mtime_ns], st=st, cache=cache) == digest))
    except FileNotFoundError:
        return False


def check_files(items, cache, count=None):
    """Check independent files concurrently. Only the caller publishes cache entries and progress."""
    from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
    import mounted

    def check(path, expected):
        # Share only the previous, immutable snapshot. A failed check must
        # never put its freshly computed digest into the next snapshot.
        local = mounted.Verified()
        local.previous = cache.previous
        if matches_file(path, *expected, cache=local):
            return local

    missing = []
    pending = {}

    def collect():
        done, _ = wait(pending, return_when=FIRST_COMPLETED)
        for future in done:
            i, rel, path = pending.pop(future)
            local = future.result()
            if local is None:
                cache.current.pop(path, None)
                missing.append((i, rel))
            else:
                cache.current.update(local.current)
                cache.reused += local.reused
            if count:
                count.step()

    # Bound both open files and queued work even for very large inventories.
    # Keep manifest order for retries and for deterministic missing-file lists.
    workers = 16
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i, (rel, path, expected) in enumerate(items):
            pending[pool.submit(check, path, expected)] = i, rel, path
            if len(pending) >= 4 * workers:
                collect()
        while pending:
            collect()
    return [rel for _, rel in sorted(missing)]


def absent(data, files, *, cache=None):
    """Coarse disk timestamps are sufficient only inside a versioned shared cache."""
    import mounted
    cache = cache or mounted.Verified()
    count = FileCount(len(files), cache=cache)
    items = ((rel, os.path.join(data, rel_ok(rel)), expected) for rel, *expected in files)
    missing = check_files(items, cache, count)
    count.report()
    return missing


def busy_copies(a, missing):
    """Check the exact queue instance before a repair or read-only stopped-copy handover."""
    import taskq
    key, repair = a["key"], a.get("repair")
    added = repair["added"] if repair else a["stopped"]
    state = proto.S_INPUT if repair else proto.S_STOPPED
    idle = {t["key"]: t for t in local_status()["tasks"]
            if t["state"] == state and not (t.get("worker") or t.get("worker_held") or t.get("control_error"))}
    row = idle.get(key)
    if not proto.same_submission(row, added) or not taskq.ST().no_claim(key):
        return [key]
    if not repair:
        return []
    if not row.get("input_since") or row["input_since"] != repair["input_since"]:
        return [key]
    touched = {"/".join(r.split("/")[:2]) for r in missing}
    users = {other for root in touched for other in repair["users"].get(root, ())}
    return sorted(k for k in users if k not in idle or not taskq.ST().no_claim(k))


def op_prepare_copy(a):
    """Check the inventory under the data lock. Only a complete copy can be placed."""
    import mounted
    import taskq
    import ws
    R = root()
    data = sub(R, "data")
    out = a["out"]
    if out != ws.mounted_copy(a["key"]) or not all(proto.copy_root(p, shared=True) for p in a["shared"]):
        raise Bad("invalid workspace root")
    roots = {out, *a["shared"]}
    repair, verify = "repair" in a, "stopped" in a
    existing = repair or verify
    if (repair and verify) or (existing and "rw_targets" not in a):
        raise Bad("ambiguous execution copy request")
    rw = {os.path.join(out, rel_ok(t)) for t in a.get("rw_targets", ())}
    def writable(r):
        return any(C.under(r, target) for target in rw)

    files = {r for r, *_ in a["files"]}
    links = dict(a["links"])
    raw = dict(a.get("rw_links", ()))
    dirs = set(a["dirs"])
    members = files | links.keys() | raw.keys() | dirs
    if any(rel_ok(p, 2) != p or "/".join(p.split("/")[:2]) not in roots for p in members):
        raise Bad("invalid workspace inventory path")
    dirs.update(d for r in members for d in W.parents(r) if d != proto.WS_COPIES)
    if (files & (links.keys() | raw.keys()) or dirs & (files | links.keys() | raw.keys()) or out not in dirs
            or any(not C.under(r, out) or writable(r) or (t not in members and t not in dirs) or C.under(r, t)
                   for r, t in links.items()) or any(not writable(r) or r in rw for r in raw)):
        raise Bad("inconsistent workspace inventory")
    # For a live copy the writable tree is owned by the task. Do not even create
    # directories there: an intentionally deleted target is part of its result.
    payload = a["files"]
    if existing:
        payload = [row for row in payload if not writable(row[0])]
        dirs = {d for d in dirs if not writable(d)}
    else:
        for top in rw:
            try:
                mounted.check_links({os.path.relpath(r, top): dest for r, dest in raw.items() if C.under(r, top)})
            except ValueError as e:
                raise Bad(str(e)) from None
    with lock(R):
        if not existing and taskq.find_task(a["key"]):
            raise Bad("refusing to replace a queued execution copy")
        if os.path.islink(os.path.join(data, proto.WS_COPIES)):
            raise Bad("invalid copy directory")
        if existing and not os.path.isdir(os.path.join(data, out)):
            raise Bad("missing execution copy")
        metadata = {os.path.join(out, p) for p in (proto.WS_DIR, proto.WS_DONE)}
        required = members | metadata | dirs
        # A killed runner may leave its reservation. It still blocks completion
        # and is replaced by begin only after this exact step is allowed to run.
        marker = rel_ok(a["marker"]) if "marker" in a else ""
        pending = os.path.join(out, marker + proto.TMP) if os.path.dirname(marker) == proto.WS_DONE else None
        def inspect(d):
            with os.scandir(os.path.join(data, d)) as entries:
                for entry in entries:
                    rel = os.path.join(d, entry.name)
                    if existing and rel in rw:
                        if entry.is_symlink():
                            raise Bad(f"linked writable root: {rel}")
                    elif (rel in dirs or rel in metadata) and entry.is_dir(follow_symlinks=False):
                        inspect(rel)
                    elif (rel in links or rel in raw) and entry.is_symlink():
                        continue
                    elif rel == pending and entry.is_file(follow_symlinks=False):
                        st = entry.stat(follow_symlinks=False)
                        if st.st_size or st.st_nlink != 1 or st.st_uid != os.geteuid():
                            raise Bad(f"invalid completion reservation: {rel}")
                    elif existing and C.under(d, out) and d not in metadata and rel not in required:
                        continue  # unrelated scratch left by this task
                    elif rel not in files or not entry.is_file(follow_symlinks=False):
                        raise Bad(f"workspace copy contains unexpected entries: {rel}; keeping the copy for inspection")
        for r in roots:
            path = os.path.join(data, r)
            if os.path.lexists(path):
                if os.path.islink(path) or (r in dirs) != os.path.isdir(path):
                    raise Bad(f"unexpected mount type: {r}")
                if r in dirs:
                    inspect(r)
        cache = mounted.Verified(R, out)
        cache.load()
        missing = absent(data, payload, cache=cache)
        free = shutil.disk_usage(data).free
        if existing and (busy := busy_copies(a, missing)):
            return dict(busy=busy)
        if repair and any(C.under(r, out) and os.path.lexists(os.path.join(data, r)) for r in missing):
            raise Bad("refusing to replace a changed private file")
        if missing:
            cache.save()
            return dict(missing=missing, free=free)
        for d in sorted(dirs):
            path = os.path.join(data, d)
            if not verify:
                os.makedirs(path, exist_ok=True)
            elif not os.path.isdir(path):
                raise Bad(f"missing workspace directory: {d}")
        targets = {r: os.path.relpath(t, os.path.dirname(r)) for r, t in links.items()}
        if not existing:
            targets.update(raw)
        for r, text in targets.items():
            path = os.path.join(data, r)
            if os.path.islink(path) and os.readlink(path) == text:
                continue
            if verify or (repair and os.path.lexists(path) and links[r] not in a["shared"]):
                raise Bad(f"workspace link changed: {r}")
            C.atomic_link(text, path)
        for r in targets:
            if not os.path.exists(os.path.join(data, r)):
                raise Bad(f"dangling or cyclic workspace link: {r}")
        cache.save()
        return dict(missing=[], free=free, private_bytes=C.du([os.path.join(data, out)])[0])


def op_list(A):
    """List only writable mounts, the completion marker and the task's own part logs."""
    import mounted
    data, out = sub(root(), "data"), rel_ok(A["out"], 2)
    try:
        cache = mounted.Verified(root(), out)
        cache.load()
        count = FileCount(cache=cache)
        batch = []
        def flush():
            if batch:
                print(proto.XFER_MARK + json.dumps(dict(items=batch)), file=sys.stderr, flush=True)
                batch.clear()

        def offer(row):
            batch.append(row)
            if not count.count or len(batch) >= 64 or time.monotonic() >= count.next:
                flush()

        stream = __name__ == "__main__" and A.get("stream")
        items, dirs, links = mounted.inventory(data, out, A["rw_targets"], progress=count.step, cache=cache,
                                               found=offer if stream else None)
        flush()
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
        meta = [st.st_size, st.st_mtime_ns]
        items.append([os.path.relpath(p, data), *meta, mounted.fingerprint(p, meta)])
        if stream:
            offer(items[-1])
        count.step()
    flush()
    count.report()
    cache.save()
    return dict(done=done, items=items, links=links, mounted_dirs=dirs)


def remove(data, rel, *, shared=None):
    """Remove an entire copy, never following the mounted directory or its contents through symlinks."""
    if not proto.copy_root(rel, shared=shared):
        raise Bad(f"bad path: {rel}")
    import mounted
    mounted.Verified(root(), rel).discard()
    try:
        fd = os.open(os.path.join(data, proto.WS_COPIES), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return
    try:
        name = os.path.basename(rel)
        try:
            os.unlink(name, dir_fd=fd)
        except FileNotFoundError:
            pass
        except IsADirectoryError:
            shutil.rmtree(name, dir_fd=fd)
    finally:
        os.close(fd)


def op_drop(A):
    """Acknowledge only when the private copy and its own part logs are gone."""
    R = root()
    data, key = sub(R, "data"), A["logs"]
    logs = os.path.join(data, proto.TASK_LOGS)
    with lock(R):
        if W.via_link(data, proto.TASK_LOGS) or not key or "/" in key:
            raise Bad("invalid task log path")
        for rel in A["paths"]:
            remove(data, rel, shared=False)
        try:
            fd = os.open(logs, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            return True
        try:
            for f in os.listdir(fd):
                if proto.is_part_log(f, key):
                    os.unlink(f, dir_fd=fd)
        finally:
            os.close(fd)
    return True


# ---------------- status ----------------
def op_queue(A):
    """Queue edits return one result per requested task from the executing bundle."""
    import taskq
    action = A["action"]
    try:
        rows = taskq.executor_edits(action, A["requests"])
    except (taskq.DiskError, ValueError) as e:
        raise Bad(str(e)) from None
    return dict(action=action, bundle=executing_bundle(), rows=rows)


def gpu_log_usage(data, now):
    """{worker: GPU part of a usage report} from each GPU log written within WORKER_USAGE_FRESH (workers of any bundle keep one)."""
    d = os.path.join(data, proto.WORKER_LOGS)
    head, tail = proto.WORKER_GPU_LOG.split("{}")
    try:
        names = [n for n in os.listdir(d) if n.startswith(head) and n.endswith(tail)]
    except OSError:
        return {}
    out = {}
    for n in names:
        path = os.path.join(d, n)
        try:
            at = os.stat(path).st_mtime
            if now - at > proto.WORKER_USAGE_FRESH:
                continue
            with open(path, "rb") as f:
                offset = max(0, f.seek(0, os.SEEK_END) - 4096)
                f.seek(offset)
                if offset:
                    f.readline()
                lines = f.read().decode(errors="replace").splitlines()
        except OSError:
            continue
        rows = [[x.strip() for x in ln.split(",")] for ln in lines]
        rows = [r for r in rows if len(r) == 5]
        if not rows:
            continue
        # nvidia-smi can timestamp different devices a few milliseconds apart.
        stamp = rows[-1][0].partition(".")[0]
        last = [r for r in rows if r[0].partition(".")[0] == stamp]
        try:
            used, total = (sum(int(r[i].split()[0]) for r in last) for i in (2, 3))
            utils = [int(r[4].split()[0]) for r in last]
        except (ValueError, IndexError):
            continue
        out[n[len(head):len(n) - len(tail)]] = dict(gpu_used=used, gpu_total=total, gpu_util=round(sum(utils) / len(utils)), sampled=int(at))
    return out


def worker_usage(data=None):
    """Each worker's last usage report (proto.QUEUE["usage"]), at most WORKER_USAGE_FRESH old, unreadable ones left out; a worker
    without one (an older bundle) but with a recent GPU log gets the GPU part from it."""
    import taskq
    d = os.path.join(taskq.TQ, proto.QUEUE["usage"])
    try:
        names = [n for n in os.listdir(d) if n.endswith(".json")]
    except OSError:
        names = []
    out, now = [], time.time()
    for n in sorted(names):
        try:
            with open(os.path.join(d, n)) as f:
                r = json.load(f)
        except (OSError, ValueError):
            continue
        if isinstance(r, dict) and type(r.get("sampled")) in (int, float) and now - r["sampled"] <= proto.WORKER_USAGE_FRESH:
            out.append({k: r.get(k) for k in proto.WORKER_USAGE})
    have = {r["worker"] for r in out if isinstance(r["worker"], str)}
    for worker, gpu in sorted(gpu_log_usage(data, now).items() if data else ()):
        if worker not in have:
            gpu["worker"] = worker
            out.append({k: gpu.get(k) for k in proto.WORKER_USAGE})
    return out


def job_usage(A):
    """What the executor type reads about its own jobs' use (sites/executors.py job_usage), or None."""
    try:
        read = getattr(executor_type(A.get("sched")), "job_usage", None)
        return read() if read else None
    except Exception:  # an optional probe must not invalidate the status
        return None


def local_status():
    import taskq
    try:
        status = taskq.public_status()
    except taskq.DiskError as e:
        raise Bad(str(e)) from None
    if status.get("unreadable_rows"):
        raise Bad("cannot read a complete task queue")
    for row in status["tasks"]:
        if row["state"] == proto.S_STOPPED:
            try:
                row["stopped"] = taskq.stopped_info(row["key"], strict=True)
            except (OSError, ValueError):
                row["stopped"] = None
            if not row["stopped"]:
                row["control_error"] = True
    status.pop("version")
    return status


def op_states(_):
    return {t["key"]: t["state"] for t in local_status()["tasks"]}


def op_progress(added):
    """Read only requested submissions. No environmental probes, part logs, or cache writes."""
    import taskq
    import spec
    data = sub(root(), "data")
    tasks = [t for t in taskq.read_tasks(keys=added) if proto.same_submission(t, added[t["key"]])]
    rows = taskq.status_rows(tasks)
    seen = spec.progress_cache(data) if any(row.get("worker") for row in rows) else {}
    out = {}
    for row in rows:
        key, s = row["key"], row["spec"]
        if not s or row.get("control_error") or row.get("claim_confirmed") is False:
            continue
        item = {k: row[k] for k in ("added", "state", "worker", "worker_held", "since", "idle_since") if k in row}
        if row["state"] == proto.S_STOPPED:
            item["stopped"] = taskq.stopped_info(key, strict=True)
        if row.get("worker"):
            try:
                item["runs"] = spec.task_runs(s, data, spec.out_dir(s, data), seen)
            except Exception:  # noqa: BLE001  a broken progress reader cannot discard other tasks
                continue
        out[key] = item
    return out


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
    out, active, old_lines = {}, [], []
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
    return out


def executing_bundle():
    """Identify the executing code even when code/current changes during a command."""
    return os.path.basename(os.path.dirname(HERE).removesuffix("/" + proto.BUNDLE_CORE))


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
                bundle=executing_bundle(), worker_usage=worker_usage(data), job_usage=job_usage(A))


# ---------------- cleanup ----------------
def op_gc(A):
    """Recheck actual free space under the placement lock after each cold root."""
    R = root()
    data, soft = sub(R, "data"), int(A["soft_gb"] * 1e9)
    removed = []
    with lock(R):
        free = initial = shutil.disk_usage(data).free
        for rel in A["cold"]:
            if free >= soft:
                break
            try:
                remove(data, rel)
            except Bad as e:
                print(f"gc: {e}", file=sys.stderr)
                continue
            removed.append(rel)
            free = shutil.disk_usage(data).free
    return dict(freed=max(0, free - initial), removed=removed, free=free)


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
    tunnel.XFER_STREAM = sys.stderr
    return mtab, spec, tunnel


def reach(name):
    """From this machine to executor name: → its root. Machines with ssh=None all live on the hub machine and see each other
    as local (tunnel.local)."""
    M = mods()[0]
    if M.local(name) and not M.shares_files(name):
        raise Bad(f"{name} is on the hub machine (ssh is None); {M.whoami()} cannot reach it")
    return M.machine(name)["root"].rstrip("/")


def op_inventory(A):
    import mounted
    try:
        cache = mounted.Verified(root(), A["spec"]["ws"])
        cache.load()
        count = FileCount(cache=cache)
        result = mounted.export(A["spec"], store_dir(A), progress=count.step, cache=cache)
        count.report()
        cache.save()
        return result
    except (OSError, ValueError) as e:
        raise Bad(str(e)) from None


def op_send(A):
    """to: executor; files [[relative path, path here]]; into: "data" or "pkgs" → put each file at that relative path under the
    executor's R/<into>. Only packages may hard link. Workspace copies are always independent."""
    T = mods()[2]
    troot = reach(A["to"])
    if A["into"] not in ("data", "pkgs"):
        raise Bad(f"cannot push into {A['into']}")
    paths = {}
    versions = A.get("versions", {})
    for rel, path in A["files"]:
        r = rel_ok(rel)
        if r in paths:
            raise Bad(f"duplicate file: {r}")
        paths[r] = os.path.realpath(path)
    failed = T.push(A["to"], paths, f"{troot}/{proto.ROOT[A['into']]}", paths, link=A["into"] == "pkgs", versions=versions)
    for rel, path in A["files"]:
        if rel in versions and os.stat(path).st_ctime_ns != versions[rel]:
            raise Bad(f"read-only source changed during staging: {path}")
    return failed


def op_publish(A):
    import mounted
    try:
        return mounted.publish(A, store_dir(A), A["spec"], mods()[2], sys.modules[__name__])
    except ValueError as e:
        raise Bad(str(e)) from None


def check_inbox(inbox):
    if os.path.islink(inbox) or os.path.islink(os.path.dirname(inbox)):
        raise Bad(f"refusing a linked inbox: {inbox}")


def received_session(frm):
    """Local validation and publication no longer need the Slurm allocation."""
    if __name__ == "__main__":
        import transfer_job
        if address := transfer_job.current(frm):
            print(proto.XFER_MARK + json.dumps(dict(received_session=address)), file=sys.stderr, flush=True)


def fetch(T, frm, src, inbox, want, select, *, prefetch=None, received=None):
    """Verify selected files in their private directories before modifying the Store."""
    import mounted
    check_inbox(inbox)
    paths, downloaded = {}, {}

    def discover(emit):
        def include(r):
            if prefetch:
                try:
                    with T.owned_parent(prefetch, r) as (fd, leaf):
                        if stat.S_ISREG(T.file_at(fd, leaf).st_mode):
                            # Leave the inode in place so its ctime still covers the receiver's digest.
                            paths[r] = os.path.join(prefetch, r)
                            return
                except FileNotFoundError:
                    pass
            paths[r] = os.path.join(inbox, r)
            emit(r)
        select(include)

    # A completed prefetch needs no second pipeline or tunnel lock. Only
    # missing entries discovered against the live tree require a late pull.
    pending = []
    if prefetch:
        discover(pending.append)

    def late(emit):
        for r in pending:
            emit(r)

    if pending or not prefetch:
        items = [(r, *want[r][:2]) for r in (pending if prefetch else want)]
        bad = T.pull(frm, src, inbox, items, select=late if prefetch else discover, verified=downloaded)
        if bad:
            raise Bad(f"{len(bad)} files were not fetched ({bad[:3]})")
    received_session(frm)
    staged = mounted.Verified()
    for r, path in paths.items():
        row = downloaded.get(r) or (received or {}).get(r)
        if row:
            staged.previous[path] = row
    missing = check_files(((r, path, want[r]) for r, path in paths.items()), staged)
    if missing:
        raise Bad(f"{len(missing)} files missing or changed after transfer ({missing[:3]})")
    return paths, staged


def op_baseline(A):
    """Fence result publication with the assignment and initial writable inventory."""
    if "new_token" in A and (A.get("verify") or not A["new_token"]):
        raise Bad("invalid baseline reassignment")
    if A.get("virtual") and not (A.get("verify") or A.get("new_token")):
        os.makedirs(A["ws"], exist_ok=True)
    if not os.path.isdir(A["ws"]):
        raise Bad(f"no workspace dir {A['ws']}")
    with lock(root()):
        if not A.get("token") or "writable" not in A:
            raise Bad("missing claim token or writable mount inventory")
        if os.path.islink(os.path.join(A["ws"], proto.WS_DIR)):
            raise Bad("linked workspace metadata")
        import mounted
        try:
            return mounted.remember(A)
        except ValueError as e:
            raise Bad(str(e)) from None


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
    """Validate all sources before copying."""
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
    """Mirror each source via the store. Only links within one source machine can refer to each other."""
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
    from contextlib import ExitStack
    import transfer_job

    @transfer_job.retry_timeouts
    def mirror():
        mods()  # Route allocation waits to the Hub before the first file operation.
        with ExitStack() as stack:
            for n in sorted({target, *groups}):
                if n != host:
                    stack.enter_context(transfer_job.scope(n, sending=n == target, background=True))
            return copy_trees(target, into, groups, host, cache, A.get("full", False))

    # Keep manual and scheduled runs serialized across allocation retries.
    with C.flock(os.path.join(cache, hashlib.sha256(target.encode()).hexdigest() + ".lock")):
        return mirror()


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
    counts, remaining = {}, sum(map(len, groups.values()))
    for name, paths in groups.items():
        moved = {p: os.path.join(into, rel) for p, rel in paths.items()}
        for here, there in moved.items():
            remaining -= 1
            label = f"{name}:{here}"
            print(f"backup of {label} to {target}:{there}", file=sys.stderr, flush=True)
            digest = hashlib.sha256(json.dumps([name, here, target, there]).encode()).hexdigest()
            index = os.path.join(cache, digest + ".sqlite") if cacheable else None
            try:
                r = T.mirror(target, here, there, moved, source=None if name == host else name,
                             index=index, full=full or paths[here] in missing, counts=counts, final=not remaining)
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
    if not any(r["bytes"] for r in out):
        body = "empty" if any(r["files"] for r in out) else "links" if any(r["links"] for r in out) else "none"
        T.transfer_event(channel=target, body=body, last=time.time())
    return out


OPS = {k[3:]: v for k, v in globals().items() if k.startswith("op_")}


def main(argv):
    if len(argv) != 1 or argv[0] not in OPS:
        sys.exit("usage: site_ops.py <" + "|".join(sorted(OPS)) + "> (args are JSON on stdin)")
    out, sys.stdout = sys.stdout, sys.stderr  # progress (tunnel, backup) goes to stderr; stdout carries only the result line
    try:
        args = json.load(sys.stdin)
        if argv[0] in ("send", "publish"):
            import transfer_job
            if argv[0] == "publish":
                # This process serves one request. A contested read lease is checked
                # synchronously by rename_verified and released by closing the file.
                import signal
                signal.signal(signal.SIGIO, signal.SIG_IGN)
            peer = args["to" if argv[0] == "send" else "frm"]
            with transfer_job.scope(peer, sending=argv[0] == "send", borrow=args.pop("transfer_session", None)):
                res = OPS[argv[0]](args)
        else:
            res = OPS[argv[0]](args)
    except (Bad, RuntimeError) as e:
        sys.exit(f"{argv[0]}: {e}")
    finally:
        sys.stdout = out
    print(proto.JSON_MARK + json.dumps(res), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
    if sys.argv[1] == "collect":
        os._exit(0)  # do not wait for stalled storage readers after flushing the result

#!/usr/bin/env python3
"""Operations run on an executor or the store: the hub calls them through relay_remote.op, running the bundle in that
machine's root (local machines too). Root R is TASKQ_ROOT; store operations also get the data dir (data). Operations import
only what they need, and progress goes to stderr.

    python3 site_ops.py <op>    args are one JSON object on stdin; the result is one line starting with proto.JSON_MARK;
                                on failure: non-zero exit, error on stderr. Operations: status, states, progress, queue, prepare_copy,
                                list, drop, gc, env_mark, env_states, inventory, send, publish, baseline, collect,
                                facts, backup (orchestrated by tunnel.backup)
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
    def __init__(self, op, total=None, *, cache=None):
        self.op, self.count, self.total, self.cache = op, 0, total, cache
        self.report()

    def step(self):
        self.count += 1
        if time.monotonic() >= self.next:
            self.report()

    def report(self):
        self.next = time.monotonic() + proto.XFER_SAMPLE
        field = proto.XFER_OPS[self.op]
        row = dict(op=self.op, phase=proto.XFER_FILE_PHASE[field])
        row[field] = self.count
        if self.total is not None:
            row[proto.XFER_TOTALS[field]] = self.total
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
        if path in cache.current:
            local.previous = {path: cache.current[path]}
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


def absent(data, files, *, cache=None, check="precheck"):
    """Check regular files in parallel against the source manifest."""
    import mounted
    cache = cache or mounted.Verified()
    if check not in ("precheck", "recheck"):
        raise Bad("invalid copy check")
    count = FileCount(check, len(files), cache=cache)
    items = ((rel, os.path.join(data, rel_ok(rel)), expected) for rel, *expected in files)
    missing = check_files(items, cache, count)
    count.report()
    return missing


def busy_copies(a, changed):
    """Under the local queue lock, only exact idle holders may change an input."""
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
    users = {k: stamp for b in changed for k, stamp in repair["users"].get(b, {}).items()}
    return sorted(k for k, stamp in users.items() if not proto.same_submission(idle.get(k), stamp)
                  or not idle[k].get("input_since") or not taskq.ST().no_claim(k))


def compare(data, inv, cache, *, inputs=False, check="precheck", skip_private=False):
    """Read-only. Report differences grouped by the declaring root, including empty directories."""
    out = inv.out
    wanted = {r: (base, v) for base, r, v in inv.members(inputs=inputs)}
    rw = {b for b, (mode, _) in inv.roots.items() if mode == "rw"}
    changes = {}
    files = []
    def change(path):
        changes.setdefault(wanted[path][0], []).append(path)

    def inspect(path):
        p = os.path.join(data, path)
        if inputs and path in rw:
            if os.path.islink(p):
                raise Bad(f"linked writable root: {path}")
            return
        if path not in wanted:
            if inputs and C.under(path, out):
                return
            raise Bad(f"workspace copy contains unexpected entries: {path}; keeping the copy for inspection")
        _, value = wanted[path]
        st = os.lstat(p)
        if value is None and stat.S_ISDIR(st.st_mode):
            for n in os.listdir(p):
                inspect(os.path.join(path, n))
        elif isinstance(value, str) and stat.S_ISLNK(st.st_mode):
            if os.readlink(p) != value:
                change(path)
        elif isinstance(value, list) and stat.S_ISREG(st.st_mode):
            files.append([path, *value[:3]])
        else:
            raise Bad(f"unexpected mount type: {path}")
        seen.add(path)

    seen = set()
    for b in (out, *inv.shared):
        if b == out and skip_private:
            continue
        if C.exists(os.path.join(data, b)) or os.path.islink(os.path.join(data, b)):
            inspect(b)
    for r in wanted.keys() - seen:
        change(r)
    for r in absent(data, files, cache=cache, check=check):
        change(r)
    return changes


def authorize(a, inv, diff, data):
    import taskq
    key = a["key"]
    if "repair" not in a and "stopped" not in a:
        if taskq.find_task(key):
            raise Bad("refusing to replace a queued execution copy")
        return sorted({k for b in diff for k in a["users"].get(b, ())})
    if "repair" in a and "stopped" in a:
        raise Bad("ambiguous copy request")
    if not os.path.isdir(os.path.join(data, inv.out)):
        raise Bad("missing execution copy")
    if busy := busy_copies(a, diff):
        return busy
    if "stopped" in a:
        if diff:
            raise Bad("stopped workspace file, directory or link changed")
        return []
    for r in diff.get(inv.out, ()):
        p = os.path.join(data, r)
        if os.path.lexists(p):
            if not os.path.islink(p):
                raise Bad("refusing to replace a changed private file")
            dest = os.path.normpath(os.path.join(os.path.dirname(r), os.readlink(p)))
            if dest not in a["repair"].get("previous", ()):
                raise Bad(f"workspace link changed: {r}")
    return []


def op_prepare_copy(a):
    """Reserve an isolated receiver or finish its exact request. Compare never repairs a tree."""
    import delivery
    import mounted
    import taskq
    import ws
    R = root()
    data = sub(R, "data")
    if a["out"] != ws.mounted_copy(a["key"]):
        raise Bad("invalid workspace root")
    inv = mounted.Inventory(a)
    inputs = "repair" in a or "stopped" in a
    if not inputs and not re.fullmatch("[a-f0-9]{64}", a.get("proof", "")):
        raise Bad("missing initial delivery proof")
    cache = mounted.Verified()
    scopes = {b: mounted.Verified(R, b) for b in (inv.out, *inv.shared)}
    with lock(R):
        if os.path.islink(os.path.join(data, proto.WS_COPIES)):
            raise Bad("invalid copy directory")
        old = delivery.old_copy(R, inv, a)
        for index in scopes.values():
            index.load()
            cache.previous.update(index.previous)
        replace = old and not inputs and old["proof"] != a["proof"]
        diff = compare(data, inv, cache, inputs=inputs, skip_private=replace, check=a.get("check", "precheck"))
        if busy := authorize(a, inv, diff, data):
            return dict(busy=busy)
        if "stopped" in a:
            return dict(missing=[])
        # Replacement needs every file in the root, even those still matching in the old copy.
        if not inputs and any(b not in inv.shared for b in diff):
            diff = {b: v for b, v in diff.items() if b in inv.shared}
            diff[inv.out] = [r for b, r, _ in inv.members() if b not in inv.shared]
        for b in set(inv.shared).intersection(diff):
            p = os.path.join(data, b)
            if os.path.lexists(p):
                st = os.lstat(p)
                if scopes[b].previous.get("") != [st.st_dev, st.st_ino]:
                    raise Bad(f"cannot replace unowned shared input: {b}")
            diff[b] = [r for base, r, _ in inv.members() if base == b]
        paths = {r for group in diff.values() for r in group}
        missing = [r for r, *_ in inv.files if r in paths]
        if "inbox" not in a:
            return dict(missing=missing, changed=sorted(diff), free=shutil.disk_usage(data).free,
                        inbox=delivery.reserve(R, inv.out, a))
        base = os.path.dirname(delivery.inbox(R, inv.out, a["inbox"]))
        delivery.seal(base, a)
        try:
            tree = delivery.assemble(inv, base, diff, cache, sys.modules[__name__])
            with taskq.Lock():
                if delivery.old_copy(R, inv, a) != old:
                    raise Bad("workspace changed while receiving")
                if busy := authorize(a, inv, diff, data):
                    return dict(busy=busy)
                if changed := set(inv.shared).intersection(diff):
                    refs = references(data)
                    for b in changed:
                        permitted = set(a.get("repair", {}).get("users", {}).get(b, ())) | {a["key"]}
                        if other := refs.get(b, set()) - permitted:
                            return dict(busy=sorted(other))
                        path = os.path.join(data, b)
                        if os.path.lexists(path):
                            st = os.lstat(path)
                            if scopes[b].previous.get("") != [st.st_dev, st.st_ino]:
                                raise Bad(f"shared input changed: {b}")
                delivery.install(R, inv, a, old, diff, tree)
            for path, row in list(cache.current.items()):
                if C.under(path, tree):
                    cache.current[os.path.join(data, os.path.relpath(path, tree))] = row
            if compare(data, inv, cache, inputs=inputs, check="recheck"):
                raise Bad("workspace changed before acceptance")
            for _, r, value in inv.members(inputs=inputs):
                if isinstance(value, str) and not C.exists(os.path.join(data, r)):
                    raise Bad(f"dangling or cyclic workspace link: {r}")
            for b, index in scopes.items():
                p = os.path.join(data, b)
                st = os.lstat(p)
                index.current = {k: v for k, v in cache.current.items() if C.under(k, p)}
                index.current[""] = [st.st_dev, st.st_ino]
                index.save()
            return dict(missing=[], private_bytes=C.du([os.path.join(data, inv.out)])[0])
        finally:
            delivery.release_area(base)


def op_list(A):
    """List only writable mounts, the completion marker and the task's own part logs."""
    import mounted
    data, out = sub(root(), "data"), rel_ok(A["out"], 2)
    try:
        cache = mounted.Verified(root(), out)
        cache.load()
        count = FileCount("scan", cache=cache)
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
    index = mounted.Verified(root(), rel)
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
        os.fsync(fd)
        index.discard()
    finally:
        os.close(fd)


def op_drop(a):
    """Retire only the directory originally bound to this submission, and only after queue removal."""
    import taskq
    import ws
    R, key = root(), a["key"]
    data, out = sub(R, "data"), ws.mounted_copy(key)
    logs = os.path.join(data, proto.TASK_LOGS)
    with lock(R):
        with taskq.Lock():
            if not taskq.ST().db:
                os.makedirs(taskq.ST().path(proto.QUEUE["claims"]), exist_ok=True)
            if taskq.find_task(key) or not taskq.ST().no_claim(key):
                raise Bad(f"{key}: execution still owned")
            row = W.owner(R, out, optional=True)
            present = os.path.lexists(os.path.join(data, out))
            if not row and not present:
                return True
            if not row or not (proto.same_submission(row, a.get("added")) or
                               "added" not in row and row["proof"] == a.get("proof")):
                raise Bad(f"{key}: stale cleanup")
            if W.via_link(data, proto.TASK_LOGS):
                raise Bad("invalid task log path")
            if present:
                W.bound(R, out)
        if present:
            remove(data, out, shared=False)
        try:
            fd = os.open(logs, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            pass
        else:
            try:
                for f in os.listdir(fd):
                    if proto.is_part_log(f, proto.safe(key)):
                        os.unlink(f, dir_fd=fd)
                os.fsync(fd)
            finally:
                os.close(fd)
        path = W.owner_path(R, out)
        C.fsync_paths([os.path.dirname(os.path.join(data, out))], missing_ok=True)
        os.unlink(path)
        C.fsync_paths([os.path.dirname(path)])
    return True


# ---------------- status ----------------
def op_queue(A):
    """Queue edits return one result per requested task from the executing bundle."""
    import taskq
    action = A["action"]
    try:
        with lock(root()):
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
        if isinstance(r, dict) and type(r.get("sampled")) in (int, float) and 0 <= now - r["sampled"] <= proto.WORKER_USAGE_FRESH:
            out.append({k: r.get(k) for k in proto.WORKER_USAGE})
    have = {r["worker"] for r in out if isinstance(r["worker"], str)}
    for worker, gpu in sorted(gpu_log_usage(data, now).items() if data else ()):
        if worker not in have:
            gpu["worker"] = worker
            out.append({k: gpu.get(k) for k in proto.WORKER_USAGE})
    return out


def cards(A):
    """The card totals the executor type reads for its capacity (sites/executors.py cards), or None."""
    try:
        read = getattr(executor_type(A.get("sched")), "cards", None)
        return read() if read else None
    except Exception:  # an optional probe must not invalidate the status
        return None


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
        if row["state"] == proto.S_STOPPED and not row.get("stopped"):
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
            item["stopped"] = row["stopped"]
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
                bundle=executing_bundle(), accepts=list(proto.ADD_FEATURES), worker_usage=worker_usage(data),
                job_usage=job_usage(A), cards=cards(A))


# ---------------- cleanup ----------------
def references(data):
    """Check live executor rows too. A delayed cold list cannot override a later queue admission."""
    import taskq
    refs = {}
    for row in taskq.read_tasks():
        sp = row.get("spec") or {}
        for m in (sp.get("params", {}).get("mounted") or {}).get("mounts", ()):
            if m["mode"] == "ro":
                p = os.path.join(data, sp["out"], m["target"])
                if os.path.islink(p):
                    dest = os.path.relpath(os.path.realpath(p), data)
                    refs.setdefault(dest, set()).add(row["key"])
    return refs


def op_gc(A):
    """Recheck actual free space under the placement lock after each cold root."""
    R = root()
    data, soft = sub(R, "data"), int(A["soft_gb"] * 1e9)
    removed = []
    with lock(R):
        free = initial = shutil.disk_usage(data).free
        refs = references(data) if free < soft else {}
        for rel in A["cold"]:
            if rel in refs:
                continue
            if free >= soft:
                break
            try:
                import mounted
                if not proto.copy_root(rel, shared=True):
                    raise Bad(f"not a shared version: {rel}")
                p = os.path.join(data, rel)
                if os.path.lexists(p):
                    index = mounted.Verified(R, rel)
                    index.load()
                    st = os.lstat(p)
                    if index.previous.get("") != [st.st_dev, st.st_ino]:
                        raise Bad(f"unknown cache owner: {rel}")
                remove(data, rel, shared=True)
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
        count = FileCount("scan", cache=cache)
        result = mounted.export(A["spec"], store_dir(A), progress=count.step, cache=cache)
        count.report()
        cache.save()
        return result
    except (OSError, ValueError) as e:
        raise Bad(str(e)) from None


def op_send(A):
    """Resolve inventory members here. Only package transfers may hard link."""
    T = mods()[2]
    troot = reach(A["to"])
    if A["into"] not in ("data", "pkgs"):
        raise Bad(f"cannot push into {A['into']}")
    paths = {}
    versions = {}
    if A["into"] == "data":
        import mounted
        spec = A["spec"]
        inv = mounted.Inventory(A["inventory"], mounted.config(spec)["mounts"])
        sources = inv.sources(spec)
        import delivery
        slots = inv.slots()
        into = delivery.inbox(troot, inv.out, A["inbox"])
        for r in A["files"]:
            paths[slots[r]], versions[slots[r]] = sources[r]
    else:
        into = os.path.join(troot, proto.ROOT["pkgs"])
        paths = {rel_ok(r): os.path.realpath(p) for r, p in A["files"]}
    if len(paths) != len(A["files"]):
        raise Bad("duplicate transfer member")
    failed = T.push(A["to"], paths, into, paths, link=A["into"] == "pkgs", versions=versions)
    for r, ct in versions.items():
        if os.stat(paths[r]).st_ctime_ns != ct:
            raise Bad(f"source changed during staging: {r}")
    if A["into"] == "data":
        return [r for r in A["files"] if slots[r] in failed]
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
            emit((r, tuple(want[r][:2])))
        select(include)

    # A completed prefetch needs no second pipeline or tunnel lock. Only
    # missing entries discovered against the live tree require a late pull.
    pending = []
    if prefetch:
        discover(pending.append)

    def late(emit):
        for row in pending:
            emit(row)

    if pending or not prefetch:
        bad = T.pull(frm, src, inbox, late if prefetch else discover, verified=downloaded)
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
            return mods()[2].backup(target, into, groups, host, cache, A.get("full", False))

    # Keep manual and scheduled runs serialized across allocation retries.
    with C.flock(os.path.join(cache, hashlib.sha256(target.encode()).hexdigest() + ".lock")):
        try:
            return mirror()
        except (OSError, ValueError, RuntimeError) as e:
            if isinstance(e, transfer_job.AllocationTimeout):
                raise
            raise Bad(str(e)) from None


OPS = {k[3:]: v for k, v in globals().items() if k.startswith("op_")}


def main(argv):
    if not argv or argv[0] not in OPS or argv != proto.site_args(argv[0]):
        sys.exit("usage: site_ops.py <" + "|".join(sorted(OPS)) + "> (args are JSON on stdin)")
    out, sys.stdout = sys.stdout, sys.stderr  # progress (tunnel, backup) goes to stderr; stdout carries only the result line
    try:
        args = json.load(sys.stdin)
        if argv[0] == "prepare_copy":
            import signal
            signal.signal(signal.SIGIO, signal.SIG_IGN)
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
    except (Bad, RuntimeError, ValueError, OSError, KeyError, TypeError) as e:
        sys.exit(f"{argv[0]}: {e}")
    finally:
        sys.stdout = out
    print(proto.JSON_MARK + json.dumps(res), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
    if sys.argv[1] == "collect":
        os._exit(0)  # do not wait for stalled storage readers after flushing the result

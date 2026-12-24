#!/usr/bin/env python3
"""Validation and inspection of workspace steps frozen on the hub.

  spec.py shell|done|begin|complete|failed --spec <JSON>
  spec.py shell|done|begin|complete|failed --stdin   read a frozen spec without exposing arguments
  spec.py collect --json < input.json machine-local collect() (cross-version reads use it): input {"specs": [spec...], "root": data dir
                                     (optional, as done), "wait": seconds (optional, default COLLECT_WAIT)}; output one @@JSON line
                                     {"version": ..., "tasks", "seglogs"[, "stuck", "errors"]}
"""
import bisect
import fnmatch
import glob
import json
import math
import os
import re
import shlex
import stat
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # the scheduler code root
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg as _cfg  # noqa: E402
import common as _C  # noqa: E402
import proto as P  # noqa: E402
import schema  # noqa: E402
REPO = _cfg.REPO  # the user's repo root (cfg.py)
FRESH_LOG = P.FRESH_LOG
SAFE = P.SAFE
safe = P.safe  # key -> filename (claims, part logs)
JSON_MARK = P.JSON_MARK  # JSON read by another machine over ssh goes only on a line starting with it (queue/README.md)


COLLECT_WAIT = 90  # seconds collect waits in all (tasks are read concurrently)


def json_out(obj):
    print(JSON_MARK + json.dumps(obj), flush=True)


# ---------------- resolving ----------------
class SpecError(ValueError):
    pass


_REF = re.compile(r"(?<!\$)\{(\w+)(:q)?\}")  # {name} puts the value in as is, {name:q} shell-quoted (one word)
VAR_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")  # an env var name in vars (it becomes a shell variable)


def _size_ok(sent):
    """A sent spec must stay within P.SPEC_MAX (so it fits in one command-line argument, as run_task.sh --spec <JSON> by hand
    takes it) -> SpecError."""
    n = len(json.dumps(sent, ensure_ascii=False, separators=(",", ":")).encode())
    if n > P.SPEC_MAX:
        raise SpecError(f"the spec is {n // 1024} KB, at most {P.SPEC_MAX // 1024} KB (one command-line argument for run_task.sh --spec "
                        "by hand): put long lists in a file")


_CTRL = re.compile(r"[\x00-\x1f\x7f]")


def bad_key(k):
    """Why k cannot be a task name -> text, or None. Names become file names, command-line arguments and lines of output:
    parts separated by /, none empty, . or ..; no spaces or control characters; not starting with -."""
    if re.search(r"\s", k) or _CTRL.search(k):
        return "no spaces, tabs, newlines or control characters"
    if k.startswith("-"):
        return "must not start with -"
    if any(x in ("", ".", "..") for x in k.split("/")):
        return "parts separated by / must not be empty, . or .."
    return None


def _rel_ok(v, what, name=False):
    """A path relative to the data dir (name=True: a file name pattern) -> SpecError unless plain: no control characters, not
    absolute, no . or .. parts (name: no / at all)."""
    if not (isinstance(v, str) and v):
        raise SpecError(f"{what} must be a non-empty string: {v!r}")
    why = ("no control characters" if _CTRL.search(v) else
           "a file name pattern, no /" if name and "/" in v else
           "relative to the data dir" if v.startswith("/") else
           "no . or .. parts" if any(x in (".", "..") for x in v.rstrip("/").split("/")) else None)
    if why:
        raise SpecError(f"bad {what} {v!r}: {why}")


def check_fields(s):
    """Validate decoded fields. At submission and on receipt, from_sent also checks the wire size."""
    miss = sorted(SENT_REQUIRED - s.keys())
    if miss:
        raise SpecError(f"the spec is missing fields {', '.join(miss)}")
    for k in ("key", "cmd", "out"):
        if not (isinstance(s[k], str) and s[k]):
            raise SpecError(f"{k} must be a non-empty string: {s[k]!r}")
    if reason := bad_key(s["key"]):
        raise SpecError(f"bad task name {s['key']!r}: {reason}")
    _rel_ok(s["out"], "out")
    if isinstance(s.get("done"), str):
        s["done"] = [s["done"]]
    if not (isinstance(s["done"], list) and s["done"] and all(isinstance(x, str) and x for x in s["done"])):
        raise SpecError(f"done must be a non-empty list of filenames: {s['done']!r}")
    for x in s["done"]:
        for alt in x.split("|"):
            _rel_ok(alt, "done marker (relative to out)")
    for k, typ in (("vars", dict), ("fetch", dict), ("res", dict), ("log", str)):
        if s.get(k) is not None and not isinstance(s[k], typ):
            raise SpecError(f"{k} must be a {'dict' if typ is dict else 'string'}" + ("" if k == "vars" else f": {s[k]!r}"))
    for n in s.get("vars") or {}:  # each becomes a shell variable in run_task.sh (export NAME=value)
        if not VAR_NAME.fullmatch(str(n)):
            raise SpecError(f"vars name {n!r} is not a shell variable name (letters, digits and _, not starting with a digit)")
    v = s["inputs"]
    if isinstance(v, str):
        v = [v]
    if v is not None and (not isinstance(v, list) or not all(isinstance(x, str) and x for x in v)):
        raise SpecError(f"inputs must be a list of paths: {v!r}")
    if any(".." in x.split("/") for x in v or []):
        raise SpecError(f"inputs must not contain ..: {v!r}")
    s["inputs"] = v or []
    if "device" in s and not schema.TYPES["device"][0](s["device"]):
        raise SpecError(f"device must be gpu or cpu: {s['device']!r}")
    s["res"] = _resources(s.get("res") or {})
    _check_run(s)
    pins = s.get("env_pins")
    if pins is not None:
        names = set(envs_of(s))
        if not isinstance(pins, dict) or any(name not in names or not isinstance(digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None for name, digest in pins.items()):
            raise SpecError("invalid pinned environment versions")


def _resources(raw):
    """Normalize the declared requirements and reject unknown keys."""
    res = dict(raw)
    if set(res).difference(schema.RESOURCE_KEYS):
        raise SpecError(f"res may only hold {', '.join(schema.RESOURCE_KEYS)}: {res!r}")
    for k, v in res.items():
        if v is None:
            continue
        if k == "mem":
            if _C.memory_mb(v) is None:
                raise SpecError(f"res.mem must look like 32G: {v!r}")
            res[k] = str(v)
            continue
        try:
            res[k] = float(v) if k == "gpu_mem" else int(v)
        except (TypeError, ValueError, OverflowError):
            raise SpecError(f"res.{k} must be a number: {v!r}") from None
        if not 0 <= res[k] < math.inf or (isinstance(v, float) and res[k] != v):
            raise SpecError(f"invalid res.{k}: {v!r}")
    return res


def _check_run(s):
    """Output space, stall and job limits, and self-managed checkpoints."""
    if s.get("out_gb") is not None:
        try:
            good = not isinstance(s["out_gb"], bool) and 0 <= float(s["out_gb"]) < math.inf
        except (TypeError, ValueError, OverflowError):
            good = False
        if not good:
            raise SpecError(f"out_gb must be a number of GB: {s['out_gb']!r}")
    v = s.get("quiet_min")
    if v is not None:
        try:
            n = None if isinstance(v, bool) else int(v)
        except (TypeError, ValueError, OverflowError):
            n = None
        if n is None or not 0 < n < math.inf or (isinstance(v, float) and v != n):
            raise SpecError(f"quiet_min must be a whole number of minutes above 0: {v!r}")
        s["quiet_min"] = n
    if s.get("env") is not None:
        names = envs_of(s)
        s["env"] = names[0] if isinstance(s["env"], str) and len(names) == 1 else names


def kind_of(s):
    return s.get("device")


def envs_of(s):
    """A comma-separated string or list; preserve order (the first env runs the command)."""
    v = (s or {}).get("env")
    if v is None or v == "":
        return []
    if not schema.is_strs(v):
        raise SpecError(f"env must name environments: {v!r}")
    names = [name.strip() for item in schema.strings(v) for name in item.split(",")]
    if any(not name or _CTRL.search(name) for name in names):
        raise SpecError(f"env must contain non-empty names: {v!r}")
    return names


def unprovable(device, res):
    """A requirement no worker that claims this device can ever prove: GPU memory on a cpu task."""
    if (res or {}).get("gpu_mem") is not None and device != "gpu":
        return "a GPU memory requirement (res.gpu_mem, vram_gb) needs a GPU task (device = gpu, gpu = true): a cpu worker never proves GPU memory"
    return None


def compare(res, mem_mb=None, gpu_mem=None):
    """Each item the task's res requires against what is proven to be offered (None: not proven) -> (shortfall [(item, need,
    have)], unproven [item]). The hub rules out only a shortfall; a worker claims only with neither."""
    res = res or {}
    need = [("mem", _C.memory_mb(res.get("mem")), mem_mb), ("gpu_mem", res.get("gpu_mem"), gpu_mem)]
    return [(k, n, h) for k, n, h in need if n is not None and h is not None and n > h], [k for k, n, h in need if n is not None and h is None]


def time_fits(left, min_left=P.MIN_LEFT):
    """Seconds left in an allocation (None: no limit or unknown) leave room to claim: more than min_left."""
    return left is None or left > min_left


def expand(v, data, repo=REPO):
    """Expand {data} and {repo} to this machine's paths at run time."""
    if isinstance(v, list):
        return [expand(x, data, repo) for x in v]
    if isinstance(v, dict):
        return {k: expand(x, data, repo) for k, x in v.items()}
    if not isinstance(v, str):
        return v

    def sub(m):
        name = m.group(1)
        if name not in ("data", "repo"):
            raise SpecError(f"unknown {{{name}}} (have: data, repo)")
        path = str(data if name == "data" else repo)
        return shlex.quote(path) if m.group(2) else path
    return _REF.sub(sub, v)


def out_dir(s, root):
    return os.path.join(root, s["out"])


def at_store(s):
    """A spec as the store reads it: a workspace step's (queue/ws.py) results are in its workspace dir (an absolute out, which
    out_dir keeps), not at out (where its copy sits on executors)."""
    return dict(s, out=s["ws"]) if s.get("ws") else s


def is_done(s, root):
    """Done: every done item exists under out (one of a | separated item suffices).
    A missing file means not done; other read failures (disk gone) raise OSError and are not treated as not done."""
    fd = out_dir(s, root)
    os.stat(root)
    if s.get("ws") and s.get("done") and s["done"][0].startswith(P.WS_DONE + "/"):
        import ws_files
        return ws_files.complete(fd, s["done"][0])
    return not P.done_missing(P.done_items(s.get("done")), lambda a: _C.exists(os.path.join(fd, a)))


def training_logs(spec, out):
    return glob.glob(os.path.join(out, spec["log"])) if spec.get("log") else []


def log_age(s, root):
    """Seconds since the training log last changed; no log -> None."""
    logs = training_logs(s, out_dir(s, root))
    return time.time() - max(os.path.getmtime(p) for p in logs) if logs else None


# ---------------- facts on disk (taskq.py uses them to judge queue states) ----------------
def dir_age(d):
    """Seconds since the newest mtime of d and its immediate entries (when inferring a test set the log may not move while the
    prediction dir changes); none -> None."""
    try:
        ms = [os.path.getmtime(d)] + [e.stat().st_mtime for e in os.scandir(d)]
    except OSError:
        return None
    return time.time() - max(ms)


def part_logs(root):
    """Names in the part log dir, sorted: facts lists it once and looks each task up by prefix (listing it for every task costs
    tasks x logs). Only absence proves that no part log exists."""
    try:
        return sorted(os.listdir(os.path.join(root, P.TASK_LOGS)))
    except FileNotFoundError:
        return []


def parts_of(root, key, names=None, tag=None):
    """Part log paths for this exact key or a known worker tag."""
    pre = f"{safe(key)}{SAFE}" + (f"{tag}_" if tag is not None else "")
    pattern = f"{'*_' if tag is None else ''}{P.LOG_PART}*.log"
    names = part_logs(root) if names is None else names
    i = bisect.bisect_left(names, pre)
    while i < len(names) and names[i].startswith(pre):
        name = names[i]
        rest = name[len(pre):]
        if (tag is not None or SAFE not in rest) and fnmatch.fnmatchcase(rest, pattern):
            yield os.path.join(root, P.TASK_LOGS, name)
        i += 1


def part_mtimes(paths):
    for path in paths:
        try:
            yield os.path.getmtime(path)
        except FileNotFoundError:
            pass


def seg_age(root, key, tag, names=None):
    """Seconds since the part log for this job was last changed, or None."""
    mt = max(part_mtimes(parts_of(root, key, names, tag=str(tag))), default=None)
    return None if mt is None else time.time() - mt


def ran(root, key, since=None, names=None):
    """Whether this exact task has a part log, optionally newer than since."""
    paths = parts_of(root, key, names)
    try:
        return next(paths, None) is not None if since is None else any(m >= float(since) for m in part_mtimes(paths))
    except (TypeError, ValueError):
        return False


def facts(items, root):
    """[dict(spec, since, tags, lean)] -> {task key: dict(done, log_age, out_age, ran, tag_age={tag: seconds}, at)}: each task's
    results and logs in data dir root (since: the task's added, older part logs do not count; tags: job names in the claim; at: the
    time just before measuring, so at - log_age is never later than the log's mtime). lean: only done, at and, when not done,
    log_age (what a queue state needs). An executor computes its own queue; the hub computes the hub queue on the store (site_ops
    facts). root unreadable or done cannot be judged -> OSError (not treated as not done). The part log dir is listed once for all
    tasks."""
    os.listdir(root)
    at = time.time()
    names = part_logs(root) if any(not it.get("lean") for it in items) else []
    out = {}
    for it in items:
        s = it["spec"]
        lean = it.get("lean")
        done = is_done(s, root)
        row = out[s["key"]] = dict(done=done, log_age=None if lean and done else log_age(s, root), at=at)
        if not lean:
            fd = out_dir(s, root)
            row.update(out_age=dir_age(fd), ran=ran(root, s["key"], it.get("since"), names),
                       tag_age={t: seg_age(root, s["key"], t, names) for t in it.get("tags") or () if t})
    return out


def run_points(run):
    """Absolute progress observations; retain legacy plug-in timestamps as local."""
    if "tl_epoch" in run:
        return [(t, e) for t, e in good_points(run["tl_epoch"])
                if type(t) in (int, float) and type(e) in (int, float)
                and 0 < t < 100_000_000_000 and 0 <= e < float("inf")]
    points = []
    for pair in run.get("tl") or ():
        try:
            t, e = pair
            at = datetime.strptime(t, "%Y-%m-%d %H:%M:%S").timestamp()
            if type(e) in (int, float) and 0 <= e < float("inf"):
                points.append((at, e))
        except (ValueError, TypeError, OSError, OverflowError):
            continue
    return points


def last_run_points(runs):
    """Never order a proven absolute clock against an unlabelled wall clock."""
    absolute = [(p[-1][0], p) for run in runs if "tl_epoch" in run and (p := run_points(run))]
    if absolute:
        return max(absolute, key=lambda x: x[0])[1]
    return run_points(max(runs, key=lambda r: r.get("end") or "")) if runs else []


def eta_at(runs, nep, since=None, *, points=None):
    """Extrapolate in epoch seconds. Display code owns the local time zone."""
    pts = last_run_points(runs) if points is None else points
    if since:
        pts = [(t, e) for t, e in pts if t >= int(since)]
    if not pts or not nep:
        return None
    a, first = pts[0]
    b, done = pts[-1]
    if done >= nep or done <= first or b <= a:
        return None
    try:
        eta = b + (b - a) * ((nep - done) / (done - first))
        return eta if 0 < eta < 100_000_000_000 else None
    except OverflowError:
        return None


def epochs_done(f):
    """Completed units on one copy, independent of ETA and the display time zone."""
    return max((r.get("epochs_done") or 0 for r in f.get("runs") or ()), default=0)


def progress_of(f):
    """A task record (collect / one_task, or an executor's entry relay keeps) -> dict(frac, eta, last, epochs, total): the only
    progress rule. frac: done -> 1.0, total known -> epochs / total (0.0 before the first epoch), else None; eta: when the
    latest run reaches total (eta_at); last: time of the latest progress point. No record -> all empty."""
    out = dict(frac=None, eta=None, last=None, epochs=0, total=None)
    if not f:
        return out
    runs = f.get("runs") or []
    total = max((r.get("total") or 0 for r in runs), default=0) or (f.get("debug") or {}).get(P.TOTAL_INFO)
    out["total"] = total = total if type(total) in (int, float) and 0 < total < math.inf else None
    out["epochs"] = epochs_done(f)
    points = last_run_points(runs)
    if points:
        out["last"] = points[-1][0]
    if f.get("final"):
        out["frac"] = 1.0
    elif total:
        out["frac"] = min(out["epochs"] / total, 1.0)
        out["eta"] = eta_at(runs, total, f.get("since"), points=points)
    return out


def progress_json(fd, seen=None):
    """The task's own out/PROGRESS_FILE ({"done": n, "total": m}, written by its command) -> (one progress entry, its points to
    keep); absent or unreadable -> None. tl_epoch holds [epoch seconds, done] samples."""
    p = os.path.join(fd, P.PROGRESS_FILE)
    try:
        with open(p) as f:
            d = json.load(f)
            mt = os.fstat(f.fileno()).st_mtime
        if isinstance(d.get("done"), bool):
            return None
        done = int(d.get("done"))
        if not 0 <= done < 2**63:
            return None
    except (OSError, ValueError, OverflowError, TypeError, AttributeError):
        return None
    return progress_sample(d, done, mt, seen)


def progress_sample(d, done, mt, seen):
    """Apply the same time and rate rules to file and workspace observations."""
    total = d.get("total")
    total = int(total) if type(total) in (int, float) and 1 <= total < 2**63 else None
    phase = d["phase"][:100] if isinstance(d.get("phase"), str) else ""
    started, initial = d.get("started"), d.get("initial", 0)
    if not (type(started) in (int, float) and 0 < started <= mt and type(initial) is int and 0 <= initial <= done):
        started, initial = None, 0
    identity = [phase, total, started, initial] if started else [phase, total, None]
    prior = seen.get("points") if isinstance(seen, dict) and seen.get("stage") == identity else []
    pts = progress_points(prior, mt, done)
    # Keep observations as well as the reported baseline. If the file survives a
    # restart, eta_at can still measure a rate using only points in the new claim.
    if started and pts[0] != [started, initial]:
        pts.insert(0, [started, initial])
    end = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(mt))
    return dict(start=None, end=end, epochs_done=done, total=total, tl_epoch=pts, phase=phase), dict(stage=identity, points=pts)


def progress_points(seen, mt, done):
    """Points of a progress file seen so far plus the one read now (mtime, done) -> points to keep: the last PROGRESS_KEEP seconds,
    at least two; a file that went back (rewritten from the start) starts over."""
    pts = good_points(seen)
    if pts and (mt < pts[-1][0] or done < pts[-1][1]):
        pts = []
    if not pts or pts[-1] != [mt, done]:
        pts.append([mt, done])
    return [x for x in pts[:-2] if x[0] >= mt - P.PROGRESS_KEEP] + pts[-2:]


def good_points(seen):
    """Points as kept in PROGRESS_CACHE, damaged ones left out."""
    if isinstance(seen, dict):
        seen = seen.get("points")
    return [list(x) for x in (seen if isinstance(seen, list) else []) if isinstance(x, list) and len(x) == 2
            and all(isinstance(v, (int, float)) for v in x)]


def plain_log(path):
    """Without a progress reader: record only the log's mtime."""
    t = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(os.path.getmtime(path)))
    return dict(start=None, end=t, epochs_done=0, tl=[])


# How progress and training settings are read: generic ones here; model-specific ones in readers/<name>.py under each
# TASKQ_PLUGINS dir (PROGRESS, INFO tables, stdlib only), merged on load.
PROGRESS = {"progress_json": plain_log, None: plain_log}  # progress_json: the log supplies the time, progress is read separately
INFO = {None: lambda fd: {}}
WORKSPACE_PROGRESS = []


def reader_sources():
    """readers/*.py (here and in each TASKQ_PLUGINS dir) -> {name: source} (empty when the dirs are absent)."""
    if HERE not in sys.path:
        sys.path.append(HERE)
    import cfg
    out, where = {}, {}
    for plugin in [HERE] + cfg.plugin_dirs():
        for f, p in cfg.readers(plugin):
            if f[:-3] in where and os.path.realpath(where[f[:-3]]) != os.path.realpath(p):
                raise SpecError(f"{p} and {where[f[:-3]]} have the same name; the later one would replace the earlier")
            where[f[:-3]] = p
            out[f[:-3]] = open(p, encoding="utf-8").read()
    return out


def load_readers(sources):
    """Merge each reader's PROGRESS and INFO (duplicate names are an error, not an override)."""
    import types
    for name, src in sources.items():
        m = types.ModuleType(f"spec_reader_{name}")
        exec(compile(src, f"readers/{name}.py", "exec"), m.__dict__)
        if hasattr(m, "workspace_progress"):
            if not callable(m.workspace_progress):
                raise SpecError(f"readers/{name}.py workspace_progress must be callable")
            WORKSPACE_PROGRESS.append(m.workspace_progress)
        for table, own in ((PROGRESS, getattr(m, "PROGRESS", {})), (INFO, getattr(m, "INFO", {}))):
            dup = sorted(set(own) & set(table))
            if dup:
                raise SpecError(f"readers/{name}.py has duplicate names {', '.join(map(str, dup))}")
            table.update(own)


load_readers(reader_sources())


def metrics(s, fd):
    out = {}
    for col, (fn, path) in (s.get("metrics") or {}).items():
        try:
            v = json.load(open(os.path.join(fd, fn)))
            for k in path:
                v = v[k]
            out[col] = v
        except Exception:  # noqa: BLE001
            pass
    return out


COLLECT_FIELDS = P.COLLECT_FIELDS


def task_specs(queue=()):
    """Specs for collect() on each machine (only the fields it needs, to keep the amount sent over ssh small)."""
    return [{k: t["spec"].get(k) for k in COLLECT_FIELDS} for t in queue if t.get("spec")]


COLLECT_READERS = 8  # cap simultaneous storage probes even for very large queues


def collect(specs, root, wait=None):
    """Each task on this machine (passes, ledger): {"tasks": {key: ...}, "seglogs": [...]}, plus "stuck": [key...] when some
    reads did not finish, and "errors": {key: reason} when reading failed (not stuck; other tasks carry on).
    specs: [spec] (at least key, out, done, log, progress, info, metrics); root: this machine's data dir.
    Part logs are under logs/tasks/.
    wait: one deadline for all filesystem operations. Stuck daemon readers cannot delay process exit."""
    end = time.monotonic() + wait if wait is not None else None
    jobs = [(s["key"], s) for s in specs] + [("@seglogs", None)]
    observed = {}

    def probe(k, s):
        points = {}
        try:
            value = one_task(s, root, seen, points) if s is not None else seg_logs(root, specs)
            observed[k] = value, points, None
        except Exception as e:  # noqa: BLE001
            observed[k] = None, {}, f"{type(e).__name__}: {e}"[:300]

    if end is None:
        seen = progress_cache(root)
        for k, s in jobs:
            probe(k, s)
    else:
        import threading
        from collections import deque

        def background(fn, *args, **kwargs):
            th = threading.Thread(target=fn, args=args, kwargs=kwargs, daemon=True)
            th.start()
            return th

        # Cached rates are optional. A slow cache must not block all independent reads
        # or be overwritten with incomplete history if we time out while opening it.
        loaded = []
        reader = background(lambda: loaded.append(progress_cache(root)))
        reader.join(min(0.05, max(0, end - time.monotonic())))
        seen = loaded[0] if loaded else None
        pending = deque(jobs)
        pending.rotate(1)  # don't starve the independent part log scan

        def worker():
            while time.monotonic() < end:
                try:
                    job = pending.popleft()
                except IndexError:
                    return
                probe(*job)

        workers = [background(worker) for _ in range(min(COLLECT_READERS, len(jobs)))]
        for th in workers:
            th.join(max(0, end - time.monotonic()))

    # Late readers must never mutate the result or publish partial points.
    done = observed.copy()
    res = {k: v for k, (v, _, _) in done.items()}
    errors = {k: e for k, (_, _, e) in done.items() if e}
    pts = {ck: p for _, points, _ in done.values() for ck, p in points.items()}
    if end is None:
        progress_cache(root, seen, pts)
    elif seen is not None and time.monotonic() < end:
        writer = background(progress_cache, root, seen, pts, check_files=False)
        writer.join(max(0, end - time.monotonic()))
    out = {"tasks": {s["key"]: res[s["key"]] for s in specs if res.get(s["key"]) is not None}, "seglogs": res.get("@seglogs") or []}
    stuck = [k for k, _ in jobs if k not in res and k not in errors]
    if stuck:
        out["stuck"] = stuck
    if errors:
        out["errors"] = errors
    return out


def one_task(s, root, seen=None, pts=None):
    """One task for collect; no output dir yet -> None. A task without its own progress reader (progress None or progress_json)
    whose command writes out/PROGRESS_FILE gets one run from it (end: the latest of it and its logs) instead of the log runs, which
    carry only mtimes; seen: PROGRESS_CACHE as read, pts: where its points to keep go ({out dir relative to root: points})."""
    fd = out_dir(s, root)
    if not os.path.isdir(fd):
        return None
    runs = task_runs(s, root, fd, seen, pts)
    return dict(runs=runs, final=is_done(s, root),
                metrics=metrics(s, fd), debug=INFO.get(s.get("info"), INFO[None])(fd))


def workspace_progress(s, root, fd, seen):
    """Trusted account readers may recognize a workspace without a progress file. Never run workspace code."""
    for read in WORKSPACE_PROGRESS:
        try:
            sample = read(fd, parts_of(root, s["key"]))
            if not sample:
                continue
            done, total, at = sample["done"], sample["total"], sample["at"]
            if (type(done) is int and type(total) is int and 0 <= done <= total and 0 < total < 2**63
                    and type(at) in (int, float) and 0 < at < 1e11):
                run, kept = progress_sample(sample, done, at, seen)
                kept["workspace"] = True
                return run, kept
        except Exception:  # An optional reader must not hide the task or its output markers.
            continue
    return None


def task_runs(s, root, fd, seen, pts=None):
    """Read training runs without collecting metrics or task-directory inventory."""
    logs = sorted(training_logs(s, fd))
    parse = PROGRESS.get(s.get("progress"), plain_log)
    runs = []
    for p in logs:
        try:
            runs.append(parse(p))
        except OSError:
            pass
    ck = os.path.relpath(fd, root)
    previous = (seen or {}).get(ck)
    pj = progress_json(fd, previous) if s.get("progress") in (None, "progress_json") else None
    if not pj and s.get("ws") and s.get("progress") is None and not s.get("log"):
        pj = workspace_progress(s, root, fd, previous)
    if pj:
        run, kept = pj
        run["end"] = max([run["end"]] + [r["end"] for r in runs if r.get("end")])
        runs = [run]
        if pts is not None:
            pts[ck] = kept
    return runs


def progress_cache(root, seen=None, now=None, *, check_files=True):
    """PROGRESS_CACHE under the data dir root. Without now: read it -> {out dir relative to root: points} (absent or unreadable
    -> {}). With now (the same from this collect): save those, plus entries from seen not read this time whose progress file
    is still there and whose last point is within PROGRESS_KEEP (another caller's tasks). Workspace samples have
    no required file, so their age alone determines retention. With a deadline we only use
    age, never re-reading a potentially stuck file just to prune the cache. Nothing left -> remove the file."""
    path = os.path.join(root, P.PROGRESS_CACHE)
    if now is None:
        try:
            with open(path) as f:
                d = json.load(f)
            return d if isinstance(d, dict) else {}
        except Exception:  # noqa: BLE001
            return {}
    cut = time.time() - P.PROGRESS_KEEP
    try:
        keep = dict({k: v for k, v in (seen or {}).items() if (good_points(v) or [[0]])[-1][0] >= cut
                     and (not check_files or (isinstance(v, dict) and v.get("workspace"))
                          or os.path.isfile(os.path.join(root, k, P.PROGRESS_FILE)))}, **now)
        if keep == (seen or {}):
            return None
        if keep:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            _C.write_json(path, keep, indent=None)
        else:
            os.remove(path)
    except Exception:  # noqa: BLE001  a damaged cache only costs the rate; never the collect
        pass
    return None


SEGLOG_FLUSH = 100  # first checkpoint, then double the interval to bound total bytes written on a cold scan


def part_key(name, keys):
    """Find the longest known safe key. Older job tags can contain the separator."""
    key = name.rpartition(SAFE)[0]
    while key and key not in keys:
        key = key.rpartition(SAFE)[0]
    return key


def seg_logs(root, specs=()):
    """Part logs for collect: [{name, first, trained}]. trained: a line is an exact run_task completion record or holds one of the
    trained marks of its task (among specs; a log of another task keeps what was read before, or counts DONE_LINE only). A log is
    read again only when it is new, shrank, changed while not yet trained, or was read with other marks (a trained log stays
    trained and its first line does not change); what was read is kept in SEGLOG_CACHE."""
    path = os.path.join(root, P.SEGLOG_CACHE)
    own = {P.safe(s["key"]): sorted(s.get("trained") or []) for s in specs}
    done_record = re.compile(P.LOG_DONE)
    try:
        with open(path) as f:
            cache = json.load(f)
        old = cache["logs"] if cache.get("format") == 2 else {}
    except (OSError, ValueError, KeyError, AttributeError):
        old = {}
    new, out, n = {}, [], 0
    flush = SEGLOG_FLUSH

    def save():
        try:
            _C.write_json(path, {"format": 2, "logs": dict(old, **new)}, indent=None)
        except OSError:
            pass

    logs = fnmatch.filter(part_logs(root), f"*_{P.LOG_PART}*.log")
    if not logs:
        try:
            os.remove(path)
        except OSError:
            pass
        return []
    for name in logs:
        p = os.path.join(root, P.TASK_LOGS, name)
        try:
            st = os.lstat(p)
            if not stat.S_ISREG(st.st_mode):
                continue
        except OSError:
            continue
        sz, mt = st.st_size, st.st_mtime_ns
        marks = own.get(part_key(name, own))
        e = old.get(name)
        e = e if isinstance(e, list) and len(e) == 5 else None
        if e and (e[3] and sz >= e[0] or (sz, mt) == (e[0], e[1]) and marks in (None, e[4])):
            first, trained, marks = e[2], e[3], e[4]
        else:
            first, trained, marks = "", False, marks or []
            try:
                with open(p, errors="replace", opener=_C.open_log) as f:
                    header = f.readline(2048).strip()
                    first = P.log_line(header) if header.startswith("job ") else ""
                    trained = any(done_record.fullmatch(line.rstrip("\r\n")) or any(x in line for x in marks) for line in f)
            except OSError:
                continue
            n += 1
            if n == flush:
                save()
                flush *= 2
        new[name] = [sz, mt, first, trained, marks]
        out.append(dict(name=name, first=first, trained=trained))
    if n or set(old) != set(new):
        old = {}
        save()
    return out


# ---------------- looking up tasks ----------------
SENT_REQUIRED = frozenset(("key", "cmd", "out", "done", "inputs", "res", "vars"))
SENT_DROP = ("archive", "plan_id", "names", "exp")  # fields only meaningful on the hub: names used for expansion, experiment id


def sendable(s):
    """A resolved spec -> the version sent to an executor (drops SENT_DROP; {data} and {repo} are left for that side to expand)."""
    return {k: v for k, v in s.items() if k not in SENT_DROP}


def _pipeline_step(s):
    return bool(s.get("plan_id")) or str(s.get("out")).startswith(P.WS_COPIES + "/")


def from_sent(text, *, stored=False):
    """Shared validation for admission, stored rows and worker input. Old history can lack mounts."""
    try:
        s = json.loads(text) if isinstance(text, str) else text
    except (ValueError, TypeError) as e:
        raise SpecError(f"the spec is not a JSON object: {e}")
    if not isinstance(s, dict):
        raise SpecError("the spec is not a JSON object")
    s = s.copy()
    check_fields(s)
    # Completed workspaces from before mounted copies have neither a plan nor a private output.
    params = s.get("params")
    mounted = isinstance(params, dict) and "mounted" in params
    if _pipeline_step(s) or (s.get("ws") and (not stored or mounted)):
        check_pipeline(s)
    if not stored:
        if why := unprovable(s.get("device"), s["res"]):
            raise SpecError(why)
        _size_ok(sendable(s))
    return s


def check_pipeline(s):
    import mounted
    params = s.get("params")
    if not isinstance(params, dict):
        raise SpecError("missing pipeline parameters")
    # A frozen wire record can carry null placeholders. Never execute input commands.
    if (s["inputs"] or any((s.get("fetch") or {}).values())
            or any(d.get(k) is not None for d in (s, params) for k in ("inputs_cmd", "input_manifest"))):
        raise SpecError("declare inputs and outputs with mounts")
    removed = {"step_place", "archive", "pick", "verify", "workflow", "gather", "after", "gpus", "wait_gpu"}
    invalid = removed.intersection(s.keys() | params.keys())
    if invalid:
        raise SpecError(f"unsupported pipeline fields: {', '.join(sorted(invalid))}")
    try:
        mounted.config(s)
    except ValueError as e:
        raise SpecError(str(e)) from None
    import ws
    if not _pipeline_step(s) and P.WS_SEP not in str(s.get("key")):
        return  # non-pipeline worker protocol records
    if not isinstance(s.get("ws"), str) or not s["ws"].startswith("/") or params.get("ws") != s["ws"]:
        raise SpecError("missing pipeline identity")
    copied = ("key", "cmd", "device", "out", "done", "res", "out_gb", "vars")
    extra = params.keys() - {"ws", "step", "n", "mounted", "name", "label"} - set(copied) - {"env"}
    if extra:
        raise SpecError(f"unknown pipeline parameters: {', '.join(sorted(extra))}")
    if s.get("recipe") != P.WS_RECIPE or s.get("exp") is not None:
        raise SpecError("invalid pipeline type")
    try:
        path, index = ws.step_source(s["ws"], params.get("step"))
    except ValueError as e:
        raise SpecError(str(e)) from None
    n = params.get("n")
    if (s.get("key") != ws.step_key(path, index) or type(n) is not int or not 1 <= index <= n
            or s.get("out") != ws.mounted_copy(s["key"]) or s.get("done") != [ws.done_rel(params["step"])]):
        raise SpecError("inconsistent pipeline key, step or output paths")
    if "device" not in s or "env" not in s:
        raise SpecError("missing pipeline device or environment")
    # Older snapshots also put execution fields in params. Never let those override the step.
    for k in copied:
        if k in params and params[k] != s.get(k):
            raise SpecError(f"conflicting pipeline field {k}")
    if "env" in params and envs_of(params) != envs_of(s):
        raise SpecError("conflicting pipeline field env")


SHELL_FIELDS = ("key", "env", "out")


def shell_lines(s, data, repo=REPO):
    """For run_task.sh: turn the spec into shell variables (expanded for this machine's data dir and repo). Only the used fields
    are expanded: params hold the original params and may carry other {names}. Every value is shell-quoted (or a number); a vars
    name that is not a shell variable name -> SpecError (run_task.sh evaluates these lines)."""
    bad = [k for k in s.get("vars") or {} if not VAR_NAME.fullmatch(str(k))]
    if bad:
        raise SpecError(f"vars name {bad[0]!r} is not a shell variable name (letters, digits and _, not starting with a digit)")
    e = expand({k: s[k] for k in SHELL_FIELDS if k in s}, data, repo)
    e["cmd"] = s["cmd"] if _pipeline_step(s) else expand(s["cmd"], data, repo)
    V = P.SHELL_VARS
    lines = [f"{V['key']}={shlex.quote(e['key'])}", f"{V['env']}={shlex.quote((envs_of(e) or [''])[0])}", f"{V['cmd']}={shlex.quote(e['cmd'])}",
             f"{V['out']}={shlex.quote(os.path.join(data, e['out']))}", f"{V['safe']}={shlex.quote(safe(e['key']))}",
             f"{V['env_pins']}={shlex.quote(json.dumps(s.get('env_pins') or {})) if s.get('env_pins') else ''}",
             f"{V['ws']}={int(bool(s.get('ws')))}"]
    return "\n".join(lines)


def env_function(s, data, repo=REPO):
    """Export task variables only inside the command's subshell, keeping run_task.sh's own variables intact."""
    values = expand(s.get("vars") or {}, data, repo)
    exports = [f"export {k}={shlex.quote(str(v))}" for k, v in values.items() if VAR_NAME.fullmatch(str(k))]
    return "\n".join(["task_env() {", ":", *exports, "}"])


MARKER_COMMANDS = ("done", "begin", "complete", "failed")


def main(argv):
    sys.path.insert(0, HERE)
    import cfg
    cfg.use_config()
    if not argv:
        print(__doc__.split("Commands:")[1], file=sys.stderr)
        return 2
    cmd, args = argv[0], argv[1:]
    try:
        return _main(cmd, args)
    except SpecError as e:
        print(f"spec.py: {e}", file=sys.stderr)
        return P.EXIT["done_bad"]
    except OSError as e:
        if cmd not in MARKER_COMMANDS:
            raise
        print(f"spec.py: cannot read the data dir: {e}", file=sys.stderr)
        return DISK_RC


DISK_RC = P.EXIT["done_unreadable"]  # spec.py done cannot read the disk (all exit codes live in proto.EXIT)


def claim_reply(key, frozen, token):
    """taskq worker next's reply, the one place it is written: the key, --spec and the frozen task as one shell-quoted JSON
    word, the claim's token; one per line."""
    return "\n".join((key, "--spec " + shlex.quote(json.dumps(frozen, ensure_ascii=False, separators=(",", ":"))), token))


def read_claim(text):
    """next's reply -> (key, token, frozen task: a JSON object naming key, or None when that line is unusable); SpecError when
    it is not one whole reply. Errors quote nothing from the reply."""
    lines = text[:-1].split("\n") if text.endswith("\n") else []
    if len(lines) != 3 or bad_key(lines[0]) or not re.fullmatch(r"[!-~]+", lines[2]):
        raise SpecError("incomplete claim from next")
    try:
        words = shlex.split(lines[1])
        frozen = json.loads(words[1]) if len(words) == 2 and words[0] == "--spec" else None
    except (ValueError, IndexError):
        frozen = None
    if not isinstance(frozen, dict) or frozen.get("key") != lines[0]:
        frozen = None
    return lines[0], lines[2], frozen


def stdin_spec():
    """--stdin: the frozen task on stdin, one JSON object."""
    try:
        got = json.loads(sys.stdin.read())
    except ValueError as e:
        raise SpecError(f"--stdin takes JSON: {e}") from None
    if not isinstance(got, dict):
        raise SpecError("--stdin takes a spec (a JSON object)")
    return got


def _main(cmd, args):
    if cmd == "collect":
        return collect_cmd(args)
    if cmd != "shell" and cmd not in MARKER_COMMANDS:
        print(f"spec.py: unknown command {cmd}", file=sys.stderr)
        return 2
    if args == ["--stdin"]:
        s = from_sent(stdin_spec())
    elif args[:1] == ["--spec"] and len(args) == 2:
        s = from_sent(args[1])
    else:
        raise SpecError(f"{cmd} needs --spec <JSON> or --stdin")
    data = local_data()
    if cmd in MARKER_COMMANDS and not data:
        raise SpecError("cannot tell this machine's data dir (TASKQ_DATA or machines.py data)")
    if cmd == "shell":
        print(shell_lines(s, data) + "\n" + env_function(s, data))
        return 0
    return marker_command(cmd, s, data)


def marker_command(cmd, s, data):
    """Run one marker operation in this short-lived CLI process."""
    root = os.path.join(data, expand(s["out"], data))
    pipeline = _pipeline_step(s)
    if pipeline:
        # This CLI process only operates on an already staged copy. Anchor writes in
        # that directory so atomic_write cannot recreate it after a concurrent move.
        fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fchdir(fd)
        finally:
            os.close(fd)
        root = "."
    elif cmd != "begin":
        return P.EXIT["done_yes"] if is_done(s, data) else P.EXIT["done_no"]
    else:
        os.makedirs(root, exist_ok=True)
    if cmd == "begin":
        for mount in (s.get("params", {}).get("mounted") or {}).get("mounts", []):
            if mount["mode"] == "ro" and not _C.exists(os.path.join(root, mount["target"])):
                print(f"missing read-only mount: {mount['target']}")
                return P.EXIT["run_missing"]
        if not pipeline:
            return 0
    import ws_files
    marker = s["done"][0]
    present = ws_files.complete(root, marker, include_pending=cmd != "done")
    if cmd == "begin":
        # Ignore command-created markers while running, including after an abrupt kill.
        nonce = os.urandom(P.LAUNCH_NONCE).hex()
        _C.atomic_write(marker + P.TMP, nonce)
        print(nonce)
        return 0
    if cmd != "done":
        fd = os.open(marker + P.TMP, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            regular = stat.S_ISREG(os.fstat(fd).st_mode)
            held = os.read(fd, 2 * P.LAUNCH_NONCE + 1).decode(errors="replace")
        finally:
            os.close(fd)
        if not regular or not held or held != os.environ.get("TASKQ_LAUNCH_ID"):
            raise OSError("missing, invalid or another launch's completion reservation")
        if cmd == "complete":
            _C.atomic_write(marker, "")
        elif present:
            os.unlink(marker)
        os.unlink(marker + P.TMP)
        _C.fsync_paths(ws_files.dirs_up(root, [marker]), missing_ok=True)
        present = ws_files.complete(root, marker)
    return P.EXIT["done_yes"] if present else P.EXIT["done_no"]


def local_data():
    """This machine's data dir (cfg.data_dir); absent -> ""."""
    import cfg
    return cfg.data_dir()


def collect_cmd(args):
    """spec.py collect --json: stdin {"specs": [...], "root": ..., "wait": ...} -> one @@JSON line (with version)."""
    if args != ["--json"]:
        raise SpecError("usage: spec.py collect --json < input.json")
    try:
        d = json.loads(sys.stdin.read())
        specs, root, wait = d["specs"], d.get("root") or local_data(), d.get("wait", COLLECT_WAIT)
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        raise SpecError(f"input must be {{\"specs\": [...], \"root\": ...}}: {type(e).__name__}: {e}") from None
    if not root:
        raise SpecError("cannot tell this machine's data dir (input root, TASKQ_DATA or machines.py data)")
    result = collect(specs, os.path.expanduser(root), wait=wait)
    # The frozen collect protocol includes wall-clock samples. Keep these at
    # the wire boundary only. The internal progress path uses epoch seconds.
    for task in result["tasks"].values():
        for run in task["runs"]:
            if "tl_epoch" in run and "tl" not in run:
                run["tl"] = [[time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)), n] for t, n in run["tl_epoch"]]
    json_out({"version": P.VERSION, **result})
    sys.stdout.flush()
    os._exit(0)  # do not wait for stuck reader threads


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

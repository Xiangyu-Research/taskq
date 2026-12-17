#!/usr/bin/env python3
"""A task spec: recipe (queue/recipes.py) + params -> the full spec (key, env, command, output dir, what counts as done, ...).
Every scheduling script parses and judges through here and builds no paths itself. collect() runs on the machine that holds the data
(status on an executor, collect on the store; queue/site_ops.py).

Commands:
  spec.py shell <recipe> k=v...       shell statements for run_task.sh (TASK_KEY, TASK_ENV, TASK_CMD, TASK_OUT and vars, expanded for
                                      this machine; then drops .taskq.toml's task_unset for this machine and adds its task_vars not
                                      yet set, except for a workspace step)
  spec.py done <recipe> k=v...        exit 0 when done, 1 when not
  spec.py shell|done --spec <JSON>    same, with a spec already resolved (the hub resolves it when sending; executors do not look up recipes)
  spec.py shell|done|outputs --stdin [--sh]  same, with the arguments on stdin: one JSON list (["--spec", "<JSON>"] or
                                      ["<recipe>", "k=v", ...]) or a resolved spec (a JSON object); run_task.sh and the worker pass
                                      them so, as a spec (tokens in vars) must not appear on a command line
  spec.py resolve <recipe> k=v...     the resolved spec (JSON, one line)
  spec.py outputs <key>|--spec <JSON> [--sh]  this task's outputs (outputs(), JSON); --sh: shell statements for archive_task.sh
  spec.py collect --json < input.json machine-local collect() (cross-version reads use it): input {"specs": [spec...], "root": data dir
                                     (optional, as done), "wait": seconds (optional, default COLLECT_WAIT)}; output one @@JSON line
                                     {"version": ..., "tasks", "seglogs"[, "stuck", "errors"]}
A k=v value starting with [ or { is read as JSON (e.g. done='["a","b|c"]'); everything else is a string.
"""
import bisect
import fnmatch
import glob
import itertools
import json
import math
import os
import re
import shlex
import stat
import subprocess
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
BUILTIN = ("data", "repo")  # names expanded for this machine at run time
FRESH_LOG = P.FRESH_LOG
SAFE = P.SAFE
safe = P.safe  # key -> filename (claims, part logs)
JSON_MARK = P.JSON_MARK  # JSON read by another machine over ssh goes only on a line starting with it (queue/README.md)


COLLECT_WAIT = 90  # seconds collect waits in all (tasks are read concurrently)


def json_out(obj):
    print(JSON_MARK + json.dumps(obj), flush=True)


json_in = _C.json_in


# ---------------- resolving ----------------
class SpecError(ValueError):
    pass


_REF = re.compile(r"(?<!\$)\{(\w+)(:q)?\}")  # {name} puts the value in as is, {name:q} shell-quoted (one word)
VAR_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")  # an env var name in vars (it becomes a shell variable)


def combinations(each):
    """Yield parameter combinations in declaration order, including one empty combination for a single task."""
    for values in itertools.product(*each.values()):
        yield dict(zip(each, values))


def list_names(each):
    return {f"{k}_list": " ".join(map(str, vs)) for k, vs in each.items()}


def fill(v, names, keep=BUILTIN):
    """Replace {name} with its value and {name:q} with its value shell-quoted (one shell word whatever it holds); lists and dicts
    recursively. ${X} belongs to the shell and is left alone; names in keep stay as they are. If the whole value is one {name} and
    that value is not a string (e.g. done is a list), return the value itself."""
    if isinstance(v, str):
        m = _REF.fullmatch(v)
        if m and not m.group(2) and m.group(1) in names and not isinstance(names[m.group(1)], str):
            return names[m.group(1)]

        def sub(m):
            k = m.group(1)
            if k in names:
                return shlex.quote(str(names[k])) if m.group(2) else str(names[k])
            if k in keep:
                return m.group(0)
            raise SpecError(f"unknown {{{k}}} (have: {', '.join(sorted(names))})")
        return _REF.sub(sub, v)
    if isinstance(v, list):
        return [fill(x, names, keep) for x in v]
    if isinstance(v, dict):
        return {k: fill(x, names, keep) for k, x in v.items()}
    return v


def resolve(recipe, params, exp=None):
    """recipe + params -> spec (dict). exp: the experiment id from the experiment table (recorded only)."""
    import copy
    import recipes as R  # only used here (collect() runs on other machines where this file is absent)
    if recipe not in R.RECIPES:
        raise SpecError(f"unknown recipe {recipe} (have: {', '.join(R.RECIPES)})")
    r = R.RECIPES[recipe]
    odd = sorted(set(r) - set(schema.RECIPE_FIELDS) - set(schema.RECIPE_KEYS))
    if odd:
        raise SpecError(f"unknown field {', '.join(odd)} in recipe {recipe} (see RECIPE_FIELDS in queue/schema.py)")
    fields = list(schema.RECIPE_FIELDS)
    over = {k: v for k, v in params.items() if k in fields and k not in r["params"]}
    p = {k: v for k, v in r["params"].items()}
    extra = [k for k in params if k not in p and k not in over]
    taken = sorted(set(params) & set(BUILTIN))
    if taken:
        raise SpecError(f"a param cannot be named {', '.join(taken)} ({{{taken[0]}}} is expanded per executor; write inputs in inputs)")
    if extra:
        raise SpecError(f"recipe {recipe} has no params {', '.join(extra)} (have: {', '.join(p)}; a param named after a field sets it)")
    p.update({k: v for k, v in params.items() if k not in over})
    missing = [k for k, v in p.items() if v is R.REQUIRED]
    if missing:
        raise SpecError(f"recipe {recipe} is missing params {', '.join(missing)}")
    p = {k: (str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v) for k, v in p.items()}
    p = fill_params(p)  # a default referring to another param (e.g. model)
    s = {}
    for k in fields:
        if k not in r and schema.RECIPE_FIELDS[k][1] is schema.REQUIRED:
            raise SpecError(f"recipe {recipe} is missing field {k}")
        v = copy.deepcopy(r[k] if k in r else schema.RECIPE_FIELDS[k][1])
        if k in over:
            v = {**v, **over[k]} if isinstance(v, dict) and isinstance(over[k], dict) else over[k]
        s[k] = fill(v, p)
    if s["place"] is not None:
        if not schema.is_strs(s["place"]):
            raise SpecError(f"place must name executors: {s['place']!r}")
        s["place"] = schema.strings(s["place"])
    _check(s)
    s.update(recipe=recipe, params={k: v for k, v in params.items()}, exp=exp, names=p)
    _size_ok(sendable(s))
    return s


def refs(v, raw=False):
    """Template names in v (str, list or dict) -> list; raw: only those put in as is ({name}, not {name:q})."""
    if isinstance(v, str):
        return [m.group(1) for m in _REF.finditer(v) if not (raw and m.group(2))]
    if isinstance(v, (list, tuple)):
        return [n for x in v for n in refs(x, raw)]
    if isinstance(v, dict):
        return [n for x in v.values() for n in refs(x, raw)]
    return []


def fill_params(p):
    """Params whose values refer to other params ({name}, e.g. a default model="{ds}/{variant}") -> every value filled once, from the
    filled values of the params it names; text filled in is never read as a template again (a quoted {x:q} stays quoted). Params that
    refer to each other in a loop -> SpecError."""
    out, busy = {}, []

    def get(k):
        if k in out:
            return
        if k in busy:
            raise SpecError(f"params refer to each other in a loop: {' -> '.join(busy[busy.index(k):] + [k])}")
        busy.append(k)
        for n in refs(p[k]):
            if n in p:
                get(n)
        out[k] = fill(p[k], {**p, **out})
        busy.pop()
    for k in p:
        get(k)
    return {k: out[k] for k in p}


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


def _check(s, progress=True):
    """Common spec fields: normalise and check inputs, resume, res and progress.
    progress=False: do not check the progress reader (a spec from the hub was checked already; running a task does not need it and
    whoever reads progress reports itself). key, cmd, out, done, vars, log and fetch are checked here too, so add (and an
    executor receiving a spec) rejects bad ones instead of failing later when reading the queue: the task name (bad_key), out,
    done and fetch paths stay inside the data dir.""" 
    for k in ("key", "cmd", "out"):
        if k in s and not (isinstance(s[k], str) and s[k]):
            raise SpecError(f"{k} must be a non-empty string: {s[k]!r}")
    if "key" in s and bad_key(s["key"]):
        raise SpecError(f"bad task name {s['key']!r}: {bad_key(s['key'])}")
    if "out" in s:
        _rel_ok(s["out"], "out")
    if (manifest := s.get("input_manifest")) is not None and not (
            isinstance(manifest, str) and re.fullmatch(re.escape(P.INPUT_MANIFEST_DIR) + r"/[0-9a-f]{64}\.json", manifest)):
        raise SpecError("input_manifest must be a pinned TaskQ input list")
    if isinstance(s.get("done"), str):
        s["done"] = [s["done"]]
    if "done" in s and not (isinstance(s["done"], list) and s["done"] and all(isinstance(x, str) and x for x in s["done"])):
        raise SpecError(f"done must be a non-empty list of filenames: {s['done']!r}")
    for x in s.get("done") or []:
        for alt in x.split("|"):
            _rel_ok(alt, "done marker (relative to out)")
    for k, typ in (("vars", dict), ("fetch", dict), ("res", dict), ("log", str)):
        if s.get(k) is not None and not isinstance(s[k], typ):
            raise SpecError(f"{k} must be a {'dict' if typ is dict else 'string'}" + ("" if k == "vars" else f": {s[k]!r}"))
    for n in s.get("vars") or {}:  # each becomes a shell variable in run_task.sh (export NAME=value)
        if not VAR_NAME.fullmatch(str(n)):
            raise SpecError(f"vars name {n!r} is not a shell variable name (letters, digits and _, not starting with a digit)")
    for k, name in (("also", False), ("extra", True), ("exclude", True)):
        v = (s.get("fetch") or {}).get(k)
        if v is not None and not isinstance(v, list):
            raise SpecError(f"fetch.{k} must be a list: {v!r}")
        for x in v or []:
            _rel_ok(x, f"fetch.{k} entry", name=name)
    for k in ("inputs", "resume"):
        v = s.get(k)
        if isinstance(v, str):
            v = [v]
        if v is not None and (not isinstance(v, list) or not all(isinstance(x, str) and x for x in v)):
            raise SpecError(f"{k} must be a list of paths: {v!r}")
        if k == "inputs" and any(".." in x.split("/") for x in v or []):
            raise SpecError(f"inputs must not contain ..: {v!r}")
        s[k] = v if k == "resume" else (v or [])
    if "device" in s and not schema.TYPES["device"][0](s["device"]):
        raise SpecError(f"device must be gpu or cpu: {s['device']!r}")
    s["res"] = _resources(s.get("res") or {})
    _check_run(s)
    if progress and s.get("progress") not in PROGRESS:
        raise SpecError(f"unknown progress reader {s.get('progress')} (have: {', '.join(k for k in PROGRESS if k)})")


def _resources(raw):
    """Validate old GPU hints on input. Only actual requirements enter the execution spec."""
    res = dict(raw)
    if set(res).difference(schema.RESOURCE_KEYS, ("gpus", "wait_gpu")):
        raise SpecError(f"res may only hold {', '.join(schema.RESOURCE_KEYS)}: {res!r}")
    for k, v in res.items():
        if v is None:
            continue
        if k == "mem":
            if mem_mb(v) is None:
                raise SpecError(f"res.mem must look like 32G: {v!r}")
            res[k] = str(v)
            continue
        try:
            res[k] = float(v) if k == "gpu_mem" else int(v)
        except (TypeError, ValueError, OverflowError):
            raise SpecError(f"res.{k} must be a number: {v!r}") from None
        if not 0 <= res[k] < math.inf or (isinstance(v, float) and res[k] != v):
            raise SpecError(f"invalid res.{k}: {v!r}")
    if (res.get("gpus") or 0) > 1:
        raise SpecError(f"res.gpus is at most 1 (a worker gives each task one GPU): {res['gpus']!r}")
    return schema.resources(res)


def _check_run(s):
    """Output space, stall and job limits, and self-managed checkpoints."""
    if s.get("out_gb") is not None:
        try:
            good = not isinstance(s["out_gb"], bool) and 0 <= float(s["out_gb"]) < math.inf
        except (TypeError, ValueError, OverflowError):
            good = False
        if not good:
            raise SpecError(f"out_gb must be a number of GB: {s['out_gb']!r}")
    for k, cast, what in (("quiet_min", int, "a whole number of minutes"), ("hours", float, "a number of hours")):
        v = s.get(k)
        if v is None:
            continue
        try:
            n = None if isinstance(v, bool) else cast(v)
        except (TypeError, ValueError, OverflowError):
            n = None
        if n is None or not 0 < n < math.inf or (cast is int and isinstance(v, float) and v != n):
            raise SpecError(f"{k} must be {what} above 0: {v!r}")
        s[k] = n
    if s.get("resumable") is not None:
        s["resumable"] = _switch("resumable", s["resumable"])
    if "archive" in s:
        s["archive"] = archive_of(s)
    if "env" in s:
        names = envs_of(s)
        s["env"] = names[0] if isinstance(s["env"], str) and len(names) == 1 else names


def _switch(name, value):
    result = {"true": True, "false": False, "1": True, "0": False}.get(str(value).strip().lower())
    if result is None:
        raise SpecError(f"{name} must be true or false: {value!r}")
    return result


def archive_of(s):
    """Older stored specs may hold archive options rather than a switch."""
    value = s.get("archive")
    return bool(value) if value is None or isinstance(value, dict) else _switch("archive", value)


def kind_of(s):
    return s.get("device") or schema.RECIPE_FIELDS["device"][1]


def places(s, available):
    """Order available machines by the submitted step. An explicit empty list permits no machine."""
    order, allowed = s.get("step_place"), s.get("place")
    names = available if order is None else [n for n in order if n in available]
    return [n for n in names if allowed is None or n in allowed]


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


def mem_mb(v):
    """"32G" -> MB; absent or unrecognized -> None."""
    m = re.fullmatch(r"(\d+)([KMGT]?)", str(v))
    if not m:
        return None
    return int(m.group(1)) * {"K": 1 / 1024, "": 1, "M": 1, "G": 1024, "T": 1024 ** 2}[m.group(2)]


def uninterrupted_seconds(s):
    """A task without a restart mechanism must fit the remaining allocation."""
    return 0 if s.get("resumable") or s.get("resume") else float(s.get("hours") or 0) * 3600


def scheduled_seconds(s):
    """Allow a minute for a finite allocation to start its worker before it can claim."""
    required = uninterrupted_seconds(s)
    return required + 60 if required else 0


def fits(res, cpus=None, mem_mb_=None, gpu_mem=None):
    """The task's res fits what the worker offers (an item the worker does not state is not checked) -> (fits, shortfall)."""
    res = res or {}
    need = [("cpus", res.get("cpus"), cpus, " CPUs"), ("mem", mem_mb(res.get("mem")), mem_mb_, " MB memory"),
            ("gpu_mem", res.get("gpu_mem"), gpu_mem, " GB GPU memory")]
    short = [f"{k} needs {n}{u}, only {h}" for k, n, h, u in need if n is not None and h is not None and n > h]
    return not short, "; ".join(short)


def parse_kv(args):
    out = {}
    for a in args:
        if "=" not in a:
            raise SpecError(f"a param must be written k=v: {a}")
        k, v = a.split("=", 1)
        out[k] = v
        if v[:1] in ("[", "{"):
            try:
                out[k] = json.loads(v)
            except ValueError:
                pass
    return out


def kv_args(recipe, params):
    """recipe + params -> command-line args (run_task.sh <recipe> k=v...)."""
    return [recipe] + [f"{k}={v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)}" for k, v in params.items()]


def expand(v, data, repo=REPO):
    """Expand {data} and {repo} to this machine's paths at run time."""
    return fill(v, dict(data=data, repo=repo), keep=())


def listed_inputs(cmd, data, vars=None, timeout=300):
    """Run the step's inputs_cmd (task names already filled in) once at the repo root -> the inputs it prints (relative to the
    data dir, one per line). {data} and {repo} expand to data and the repo root; vars (the task's env vars, expanded the same) and
    TASKQ_DATA=data go to it, and it gets the core lib and commands like a task's command from run_task.sh (TASKQ_LIB, the core's
    bin/ first on PATH). Error or timeout -> SpecError."""
    cmd = expand(cmd, data)
    from shutil import which
    env = dict(os.environ)
    env.update({k: str(expand(v, data)) for k, v in (vars or {}).items()})
    core_bin, search = os.path.join(CORE, "bin"), env.get("PATH")
    env.update(TASKQ_DATA=data, TASKQ_LIB=HERE, PATH=os.pathsep.join([core_bin, search]) if search else core_bin)
    try:
        p = subprocess.run([which("bash") or "bash", "-c", cmd], cwd=REPO, capture_output=True, text=True, timeout=timeout, env=env)
    except subprocess.TimeoutExpired:
        raise SpecError(f"inputs_cmd timed out ({timeout}s): {cmd}")
    except OSError as e:
        raise SpecError(f"could not start inputs_cmd: {type(e).__name__}") from None
    if p.returncode:
        raise SpecError(f"inputs_cmd failed ({p.returncode}): {(p.stderr or p.stdout).strip()[-300:]}")
    return [ln.strip().rstrip("/") for ln in p.stdout.splitlines() if ln.strip()]


# ---------------- reading files (stdlib only; collect is sent to other machines) ----------------
def out_dir(s, root):
    return os.path.join(root, s["out"])


def at_store(s):
    """A spec as the store reads it: a workspace step's (queue/ws.py) results are in its workspace dir (an absolute out, which
    out_dir keeps), not at out (where its copy sits on executors)."""
    return dict(s, out=s["ws"]) if s.get("ws") else s


def outputs(s):
    """A task's outputs; out, done, fetch, archive and the part log are interpreted only here (fetch, place, done checks and
    archiving all use it):
      outs     dirs to fetch and back up (relative to the data dir): out, plus fetch.also
      done     done markers (relative to out): every item is required; a | separated item is an alternative, one suffices
      exclude  files not to fetch (filenames)
      extra    files next to out to fetch and back up too (wildcards, e.g. *.json)
      archive  whether to back up to the backup machine after fetching to the store (archive_task.sh)
      workspace  present for workspace steps: list every file so only real deletions propagate
      logs     part log filename prefix (relative to the data dir)"""
    f = s.get("fetch") or {}
    out = dict(outs=schema.output_dirs(s),
               done=P.done_items(s.get("done")), exclude=list(f.get("exclude") or []), extra=list(f.get("extra") or []),
               archive=archive_of(s), logs=f"{P.TASK_LOGS}/{safe(s['key'])}{SAFE}" if s.get("key") else None)
    if s.get("ws"):
        out["workspace"] = True
    return out


def export_dirs(s):
    """Only remote export needs a project and task level; old/local results remain readable."""
    dirs = outputs(s)["outs"]
    for path in dirs:
        if _C.rel_under(path, 2) is None:
            raise SpecError(f"{s['key']}: bad output dir {path} (must be inside the data dir, at least two levels)")
    return dirs


def owns(o, rel):
    """Is this path (relative to the data dir) one of the task's results (o: outputs()): inside an output dir, one of its part
    logs, or a file next to out that fetch.extra names? Fetching and placing take nothing else."""
    par = os.path.dirname(o["outs"][0])
    return (any(_C.under(rel, x) for x in o["outs"])
            or bool(o["logs"]) and rel.startswith(o["logs"]) and SAFE not in rel[len(o["logs"]):]
            or bool(par) and os.path.dirname(rel) == par and any(fnmatch.fnmatch(os.path.basename(rel), x) for x in o["extra"]))


def done_missing(o, exists):
    """Items still missing from outputs' done (proto.done_missing; exists takes a path relative to out)."""
    return P.done_missing(o["done"], exists)


def done_with(o, exists, empty=True):
    """Done: every done item exists. An empty done -> empty (true when judging a finished run, false when adopting a checkpoint
    from elsewhere)."""
    return empty if not o["done"] else not done_missing(o, exists)


def is_done(s, root):
    """Done: every done item exists under out (one of a | separated item suffices).
    A missing file means not done; other read failures (disk gone) raise OSError and are not treated as not done."""
    fd = out_dir(s, root)
    os.stat(root)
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
    tasks x logs). Absent or unreadable -> []."""
    try:
        return sorted(os.listdir(os.path.join(root, P.TASK_LOGS)))
    except OSError:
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
        except OSError:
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
    """[dict(spec, since, tags, lean)] -> {task key: dict(done, log_age, out_age, resumable, ran, tag_age={tag: seconds}, at)}: each task's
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
            try:
                res = bool(s.get("resume")) and resumable(s, fd)
            except (OSError, KeyError, TypeError, ValueError):
                res = False
            row.update(out_age=dir_age(fd), resumable=res, ran=ran(root, s["key"], it.get("since"), names),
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
    """Extrapolate in absolute seconds, then localize only the returned display time."""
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
        return datetime.fromtimestamp(b + (b - a) * ((nep - done) / (done - first)))
    except (OSError, ValueError, OverflowError):
        return None


def total_of(f):
    """A task record (collect / one_task) -> total epochs (latest runs, else the debug info the task reported); unknown -> None."""
    runs = (f or {}).get("runs") or []
    t = max([r.get("total") or 0 for r in runs] or [0])
    if not t:
        t = ((f or {}).get("debug") or {}).get(P.TOTAL_INFO) or 0
    return t if isinstance(t, (int, float)) and t > 0 else None


def progress_of(f):
    """A task record (collect / one_task, or an executor's entry relay keeps) -> dict(frac, eta, last, epochs, total): the only
    progress rule. frac: done -> 1.0, total known -> epochs / total (0.0 before the first epoch), else None; eta: when the
    latest run reaches total (eta_at); last: time of the latest progress point. No record -> all empty."""
    out = dict(frac=None, eta=None, last=None, epochs=0, total=None)
    if not f:
        return out
    runs = f.get("runs") or []
    out["total"] = total = total_of(f)
    out["epochs"] = max([r.get("epochs_done") or 0 for r in runs] or [0])
    points = last_run_points(runs)
    if points:
        try:
            out["last"] = datetime.fromtimestamp(points[-1][0])
        except (OSError, ValueError, OverflowError):
            pass
    if f.get("final"):
        out["frac"] = 1.0
    elif total:
        out["frac"] = min(out["epochs"] / total, 1.0)
        out["eta"] = eta_at(runs, total, f.get("since"), points=points)
    return out


def progress_json(fd, seen=None):
    """The task's own out/PROGRESS_FILE ({"done": n, "total": m}, written by its command) -> (one progress entry, its points to
    keep); absent or unreadable -> None. seen: earlier points of this file ([[epoch seconds, done], ...]); tl holds them too, so
    eta_at has a rate."""
    p = os.path.join(fd, P.PROGRESS_FILE)
    try:
        d = json.load(open(p))
        done = max(0, int(d.get("done") or 0))
        mt = os.path.getmtime(p)
    except (OSError, ValueError, OverflowError, TypeError, AttributeError):
        return None
    total = d.get("total")
    total = int(total) if isinstance(total, (float, int)) and 0 < total < 2**63 else None
    phase = d["phase"][:100] if isinstance(d.get("phase"), str) else ""
    started, initial = d.get("started"), d.get("initial", 0)
    if not (isinstance(started, (int, float)) and 0 < started <= mt and isinstance(initial, int) and 0 <= initial <= done):
        started, initial = None, 0
    identity = [phase, total, started]
    prior = seen.get("points") if isinstance(seen, dict) and seen.get("stage") == identity else []
    pts = progress_points(prior, mt, done)
    if started:
        pts = [[started, initial], [mt, done]]
    tl = [[time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(a)), n] for a, n in pts]
    return dict(start=None, end=tl[-1][0], epochs_done=done, total=total, tl=tl, tl_epoch=pts, phase=phase), dict(stage=identity, points=pts)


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


def resumable(s, fd):
    """Any of the resume checkpoints (glob) exists under out."""
    return any(glob.glob(os.path.join(fd, g)) for g in s.get("resume") or [])


def plain_log(path):
    """Without a progress reader: record only the log's mtime."""
    t = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(os.path.getmtime(path)))
    return dict(start=None, end=t, epochs_done=0, tl=[])


# How progress and training settings are read: generic ones here; model-specific ones in readers/<name>.py under each
# TASKQ_PLUGINS dir (PROGRESS, INFO tables, stdlib only), merged on load.
PROGRESS = {"progress_json": plain_log, None: plain_log}  # progress_json: the log supplies the time, progress is read separately
INFO = {None: lambda fd: {}}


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


def all_tasks(queue=()):
    """Progress readers and status share submitted sources and any other queued tasks."""
    import experiments as E
    plan = E.saved_plan()
    tasks = ({k: t for k, t in plan["nodes"].items() if not t["step"] and t["exp"]} if plan else dict(E.tasks()))
    for t in queue:
        if t.get("spec") or t["key"] not in tasks:
            tasks[t["key"]] = t
    return [dict(key=k, spec=t.get("spec"), exp=t.get("exp")) for k, t in tasks.items()]


def task_specs(queue=()):
    """Specs for collect() on each machine (only the fields it needs, to keep the amount sent over ssh small)."""
    return [{k: t["spec"].get(k) for k in COLLECT_FIELDS} for t in all_tasks(queue) if t["spec"]]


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
    logs = sorted(training_logs(s, fd))
    parse = PROGRESS.get(s.get("progress"), plain_log)
    runs = []
    for p in logs:
        try:
            runs.append(parse(p))
        except OSError:
            pass
    ck = os.path.relpath(fd, root)
    pj = progress_json(fd, (seen or {}).get(ck)) if s.get("progress") in (None, "progress_json") else None
    if pj:
        run, kept = pj
        run["end"] = max([run["end"]] + [r["end"] for r in runs if r.get("end")])
        runs = [run]
        if pts is not None:
            pts[ck] = kept
    return dict(runs=runs, final=is_done(s, root),
                metrics=metrics(s, fd), debug=INFO.get(s.get("info"), INFO[None])(fd), resumable=resumable(s, fd))


def progress_cache(root, seen=None, now=None, *, check_files=True):
    """PROGRESS_CACHE under the data dir root. Without now: read it -> {out dir relative to root: points} (absent or unreadable
    -> {}). With now (the same from this collect): save those, plus entries from seen not read this time whose progress file
    is still there and whose last point is within PROGRESS_KEEP (another caller's tasks). With a deadline we only use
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
                     and (not check_files or os.path.isfile(os.path.join(root, k, P.PROGRESS_FILE)))}, **now)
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
SENT_DROP = ("place", "step_place", "plan_id", "names", "exp")  # fields only meaningful on the hub: allowed executors, names used for expansion, experiment id


def sendable(s):
    """A resolved spec -> the version sent to an executor (drops SENT_DROP; {data} and {repo} are left for that side to expand)."""
    return {k: v for k, v in s.items() if k not in SENT_DROP}


def from_sent(text):
    """A sent spec (JSON) -> spec; bad format -> SpecError."""
    try:
        s = json.loads(text) if isinstance(text, str) else dict(text)
    except (ValueError, TypeError) as e:
        raise SpecError(f"the spec is not a JSON object: {e}")
    if not isinstance(s, dict):
        raise SpecError(f"the spec is not a JSON object: {s!r:.80}")
    check_sent(s)
    _size_ok(sendable(s))
    return s


def check_sent(s):
    """Validate decoded fields. At submission and on receipt, from_sent also checks the wire size."""
    miss = sorted(SENT_REQUIRED - s.keys())
    if miss:
        raise SpecError(f"the spec is missing fields {', '.join(miss)}")
    _check(s, progress=False)
    pins = s.get("env_pins")
    if pins is not None:
        names = set(envs_of(s))
        if not isinstance(pins, dict) or any(name not in names or not isinstance(digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None for name, digest in pins.items()):
            raise SpecError("invalid pinned environment versions")


def lookup(key, *, catalog=True):
    """A queued definition always wins. Only an explicit CLI query may fall back to the catalog."""
    import taskq
    if taskq.have_queue() and (t := taskq.find_task(key)):
        return taskq.spec_of(t)
    if catalog:
        import experiments as E
        if t := E.tasks().get(key):
            return t["spec"]
    return None


SHELL_FIELDS = ("key", "env", "cmd", "out", "inputs", "res", "vars")


def shell_lines(s, data, repo=REPO):
    """For run_task.sh: turn the spec into shell variables (expanded for this machine's data dir and repo). Only the used fields
    are expanded: params hold the original params and may carry other {names}. Every value is shell-quoted (or a number); a vars
    name that is not a shell variable name -> SpecError (run_task.sh evaluates these lines)."""
    bad = [k for k in s.get("vars") or {} if not VAR_NAME.fullmatch(str(k))]
    if bad:
        raise SpecError(f"vars name {bad[0]!r} is not a shell variable name (letters, digits and _, not starting with a digit)")
    e = expand({k: s[k] for k in SHELL_FIELDS if k in s}, data, repo)
    V = P.SHELL_VARS
    lines = [f"{V['key']}={shlex.quote(e['key'])}", f"{V['env']}={shlex.quote((envs_of(e) or [''])[0])}", f"{V['cmd']}={shlex.quote(e['cmd'])}",
             f"{V['out']}={shlex.quote(os.path.join(data, e['out']))}", f"{V['safe']}={shlex.quote(safe(e['key']))}",
             f"{V['inputs']}=(" + " ".join(shlex.quote(os.path.join(data, x)) for x in e["inputs"]) + ")",
             f"TASK_INPUT_MANIFEST={shlex.quote(s.get('input_manifest') or '')}",
             f"{V['env_pins']}={shlex.quote(json.dumps(s.get('env_pins') or {})) if s.get('env_pins') else ''}",
             f"TASK_DYNAMIC_INPUTS={int(bool(s.get('inputs_cmd')))}",
             f"{V['local']}={int(bool(e['res'].get('local_inputs')))}", f"{V['ws']}={int(bool(s.get('ws')))}",
             f"{V['quiet']}={shlex.quote(str(s.get('quiet_min') or ''))}"]
    return "\n".join(lines)


def env_function(s, data, repo=REPO, machine=None):
    """For run_task.sh: the shell function task_env, which the command's own subshell calls: machine_vars, then the spec's vars
    exported. Kept out of run_task.sh's own variables, so a vars name such as TASK_OUT, DATA or PATH changes only the command's env."""
    e = expand({"vars": s.get("vars") or {}}, data, repo)
    return "\n".join(["task_env() {", ":"] + machine_vars(machine, ws=bool(s.get("ws")))
                     + [f"export {k}={shlex.quote(str(v))}" for k, v in e["vars"].items() if VAR_NAME.fullmatch(str(k))] + ["}"])


def machine_vars(name=None, ws=False, settings=None):
    """The project's (.taskq.toml; settings: these instead) task_unset and task_vars for machine name (default this machine) ->
    shell statements: first unset what task_unset lists (set for the whole job in the worker's env, but the task computes its own),
    then set task_vars entries not set (non-empty) yet. ws: the task is a workspace step, which gets neither (it has no project)."""
    if ws:
        return []
    s = _cfg.settings() if settings is None else settings
    name = _cfg.mtab().whoami() if name is None else name
    un = (s.get("task_unset") or {}).get(name) or ()
    tv = (s.get("task_vars") or {}).get(name) or {}
    return ([f"unset {k}" for k in ([un] if isinstance(un, str) else un) if VAR_NAME.fullmatch(str(k))]
            + [f"[[ -n ${{{k}:-}} ]] || export {k}={shlex.quote(str(v))}" for k, v in tv.items() if VAR_NAME.fullmatch(str(k))])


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
        if cmd != "done":
            raise
        print(f"spec.py: cannot read the data dir: {e}", file=sys.stderr)
        return DISK_RC


DISK_RC = P.EXIT["done_unreadable"]  # spec.py done cannot read the disk (all exit codes live in proto.EXIT)


def stdin_args():
    """--stdin: the arguments on stdin, one JSON list of strings, or a resolved spec (a JSON object, as --spec <JSON>) -> list."""
    try:
        got = json.loads(sys.stdin.read())
    except ValueError as e:
        raise SpecError(f"--stdin takes JSON: {e}") from None
    if isinstance(got, dict):
        return ["--spec", json.dumps(got, ensure_ascii=False)]
    if isinstance(got, list) and got and all(isinstance(x, str) for x in got):
        return got
    raise SpecError("--stdin takes a JSON list of arguments or a spec (a JSON object)")


def _main(cmd, args):
    if cmd in ("shell", "done", "outputs") and args[:1] == ["--stdin"]:
        args = stdin_args() + args[1:]
    if cmd in ("shell", "done", "resolve", "outputs") and not args:
        raise SpecError(f"{cmd} needs arguments")
    if cmd == "collect":
        return collect_cmd(args)
    if cmd in ("shell", "done", "outputs") and args[:1] == ["--spec"] and len(args) >= 2:
        s = from_sent(args[1])
        args = args[1:]
    elif cmd in ("shell", "done", "resolve"):
        s = resolve(args[0], parse_kv(args[1:]))
    elif cmd == "outputs":
        s = lookup(args[0])
        if s is None:
            print(f"no {args[0]} in the task queue or the experiment table", file=sys.stderr)
            return 1
    else:
        print(f"spec.py: unknown command {cmd}", file=sys.stderr)
        return 2
    data = local_data()
    if cmd == "done" and not data:
        raise SpecError("cannot tell this machine's data dir (TASKQ_DATA or machines.py data)")
    if cmd == "outputs":
        o = outputs(s)
        if "--sh" not in args[1:]:
            print(json.dumps(o, ensure_ascii=False, indent=1))
            return 0
        test = " && ".join("{ " + " || ".join("test -e " + shlex.quote(a) for a in item) + "; }" for item in o["done"])
        print("\n".join([f"KEY={shlex.quote(s['key'])}", f"OUTS=({' '.join(shlex.quote(x) for x in o['outs'])})", f"EXTRA=({' '.join(shlex.quote(x) for x in o['extra'])})",
                         f"TEST={shlex.quote(test or 'true')}", f"ARCHIVE={int(o['archive'])}", f"LOGS={shlex.quote(o['logs'] or '')}"]))
    elif cmd == "resolve":
        print(json.dumps(s, ensure_ascii=False, separators=(",", ":")))
    elif cmd == "shell":
        print(shell_lines(s, data) + "\n" + env_function(s, data))
    elif cmd == "done":
        return P.EXIT["done_yes"] if is_done(s, data) else P.EXIT["done_no"]
    return 0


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
    json_out({"version": P.VERSION, **collect(specs, os.path.expanduser(root), wait=wait)})
    sys.stdout.flush()
    os._exit(0)  # do not wait for stuck reader threads


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

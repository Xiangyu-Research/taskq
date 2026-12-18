"""Config field tables: machine table (MACHINES in machines.py), each machine's workers, the project file (.taskq.toml), experiment
table (experiments and steps).
Each entry is (type, default, one-line description). taskq check verifies against it (unknown fields are errors), taskq machines fields
prints it, and a test checks the README config tables match it. Type names are in TYPES below.
"""

import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import proto  # noqa: E402

REQUIRED = object()  # writing it as the default = required

# ---------------- machine table: one entry per physical machine ----------------
MACHINE_FIELDS = {
    # connection
    "label": ("str", REQUIRED, "name shown in alerts and pages"),
    "hostname": ("regex", REQUIRED, "regex matching this machine's hostname (hostname -s)"),
    "ssh": ("str?", None, "ssh name the hub connects to; None = the machine the hub runs on"),
    "agent": ("bool", False, "the hub reaches this machine through its resident agent (taskq site agent install) instead of ssh"),
    "ssh_master": ("bool", False, "ssh only over a persistent connection (ControlMaster); do not connect while it is down"),
    "disk": ("disk?", None, "(dir to check, alert below this many GB free, urgent below this many GB or None)"),
    "gpu_log": ("bool", False, "start GPU use records at boot (monitor/gpu_log.sh)"),
    "env_job": ("str?", None, "slurm: srun args for building envs on a compute node (required to build envs there)"),
    # roles
    "roles": ("roles", (), "hub (hub queue, scheduling passes), store (home of results, data dir in data), backup (backup_paths are copied to backup)"),
    "repo": ("str?", None, "hub: the project clone its timed commands use"),
    "container": ("str?", None, "hub: the docker container it runs in on its host; on another machine of that host (both without ssh) taskq runs the hub's commands there (docker exec)"),
    "data": ("str?", None, "store: data dir (home of results)"),
    "backup": ("str?", None, "backup: destination root for scheduled backups"),
    "backup_host": ("str?", None, "store: machine owning the mounted data directory (default: the store itself)"),
    "backup_paths": ("strs", (), "backup: machine:/absolute/path goes under <backup>/machine/absolute/path"),
    "transfer": ("pair?", None, "store: file service (public address, listen address:port)"),
    "ui_proxy": ("strs", (), "the hub's machine, when it is the store too: IP addresses of the front proxy that signs people in; only requests from them reach the hub API and web console on the file service (each pass hands them to it); empty = neither"),
    # execution
    "root": ("str?", None, "root (data, pkgs, code, queue, state, tmp); executors and the store need it"),
    "scheduler": ("sched?", None, "executor type: resident (workers that stay up, each a job under the root) or slurm (submit worker jobs)"),
    "workers": ("workers", (), "resident executor: this machine's workers, each see WORKER_FIELDS"),
    "jobs": ("jobs", {}, "slurm executor: {gpu: sbatch options dict(partition, gres (default gpu:1), cpus, mem), plus two that are not sbatch options: slots, how many trainings one job runs at once (default 1), and qos, {QOS: (time limit per job, jobs left for others)}; without qos it submits no jobs}"),
    "ready": ("int", 1, "executor: how many unclaimed tasks to keep ready there (per worker kind)"),
    "gpu_pad": ("triple?", None, "slurm: (floor, target, high) MiB for the worker job's own GPU pad"),
    "job_names": ("str?", None, "slurm: job name style (STYLES in sites/slurm.py); None = pair"),
    "envs": ("envs", {}, "{env name: 'spec' | ('spec', variant) | ('venv', dir)}: 'spec' envs are built from <config dir>/specs/<name>.yml; ('venv', dir) is a venv made by hand, activated by <dir>/bin/activate"),
    "worker_env": ("str?", None, "executor: env in envs the worker and its GPU pad run in (the pad needs torch); None = python3 from PATH, no GPU pad"),
    "budget": ("pair", (100, 50), "(start cleaning when the disk has less than this many GB free, keep at least this many GB free after a transfer)"),
}

# ---------------- one worker of a resident executor ----------------
WORKER_FIELDS = {
    "gpu": ("str?", None, "which GPU (CUDA_VISIBLE_DEVICES); None = a CPU-only worker"),
    "cpus": ("int?", None, "most cores to use; None = all"),
    "slots": ("int+", 1, "how many run at once"),
    "window": ("window?", None, '("HH:MM", "HH:MM") in hub time: takes and runs tasks only from the start to the end (an end before the start crosses midnight); outside it each pass drains it until the next start; None = always'),
}

# ---------------- the project file: .taskq.toml at the project root ----------------
AUTO_SWITCHES = proto.AUTO_SWITCHES

PROJECT_FIELDS = {
    "config": ("str?", None, f"config dir (machines.py, specs/); None = the site settings dir {proto.CONFIG_DIR}"),
    "plugins": ("strs", (), "plugin dirs"),
    "experiments": ("str?", None, "wildcard path of the experiment tables"),
    "bundle": ("strs", (), "extra dirs or files carried in the executor bundle"),
    "bundle_skip": ("strs", (), "left out of the bundle (fnmatch wildcards over paths from the project root)"),
    "entry": ("str?", None, "main loop entry (relative to the repo of each machine in cron)"),
    "cron": ("cron", (), "[[time, subcommand(, machine)], ...]: taskq site setup puts each into the agent clock of its machine (default the hub), calling entry in that machine's repo (cloned from the hub repo's git origin when missing)"),
    "state": ("str", proto.HUB_STATE_DIR + "/", "state dir (also overrides account state when explicitly set)"),
    "name": ("str", "taskq", "prefix of push titles"),
    "glibc_floor": ("str?", None, "cap for env locks (micromamba solves and pip platforms); None = sites/envlock.py's GLIBC_FLOOR"),
    "auto": ("auto", {k: True for k in AUTO_SWITCHES}, "[auto] table: which automatic parts are on (each true unless set false): " + ", ".join(AUTO_SWITCHES)),
    "quiet_hours": ("hours?", (22, 8), "[start hour, end hour], hub time: in between only urgent problems are pushed, the rest when they end; [] = push at any hour"),
    "task_vars": ("strmaps", {}, "[task_vars.<machine>] tables of NAME = \"value\": env vars set for this project's tasks run on that machine (a value already set is kept); never for workspace steps"),
    "task_unset": ("strsmap", {}, "[task_unset] table of <machine> = [NAME, ...]: env vars dropped from this project's tasks run on that machine (set for the whole job, the task computes its own); never for workspace steps"),
}
PROJECT_PATHS = ("config", "plugins", "experiments", "bundle")  # relative to the dir holding .taskq.toml


_INPUTS_CMD = ("str?", None, "command that prints inputs too (one path per line relative to the data dir), run on the store to list what to send")
_VERIFY = ("str?", None, "recipes.py VERIFY function that checks fetched results on the store (None = the done markers only)")
_DEVICE = ("device", "gpu", "gpu (needs a GPU) or cpu (CPU only)")
_PLACE = ("strs?", None, "allowed executors, None allows any executor with a worker of its device")
RESOURCE_KEYS = ("cpus", "mem", "gpu_mem", "local_inputs")
_RES = ("dict", {}, f"resources: {', '.join(RESOURCE_KEYS)} (local_inputs=1 copies inputs to node-local disk after start)")
_OUT_GB = ("num?", None, "roughly how many GB of output (leaves room when choosing a machine; None = proto.OUT_GB)")
_TIME = {
    "quiet_min": ("int?", None, "minutes without observed activity before an advisory, None uses the worker's limit"),
    "hours": ("num?", None, "estimated hours per run, checked against job limits unless the task can resume"),
    "resumable": ("bool", False, "continues from its own checkpoint, so a shorter job limit is fine (resume patterns count too)"),
}


def time_params(step):
    """Step limits carried into both workspace and experiment submissions."""
    return {k: step[k] for k in _TIME if step.get(k) is not None and step.get(k) is not False}


def output_dirs(sp):
    """The main output followed by the extra directories returned with it."""
    also = (sp.get("fetch") or {}).get("also") or []
    return [os.path.normpath(o.strip("/")) for o in [sp["out"], *also]]


def resources(res):
    """Execution requirements of a validated spec. Device selects the worker. Old GPU hints survive only in the original params."""
    out = dict(res)
    out.pop("wait_gpu", None)
    if out.get("gpus") in (None, 0, 1, "0", "1"):
        out.pop("gpus", None)
    return out


# ---------------- experiment table (each module in .taskq.toml's experiments: EXPERIMENTS, FINAL) ----------------
EXP_FIELDS = {
    "id": ("str", REQUIRED, "unique short name (instance id, taskq add --exp)"),
    "recipe": ("str", REQUIRED, "training recipe (recipes.py)"),
    "params": ("dict", {}, "recipe params; a name of a recipe field that is not a recipe param sets that field on every task (e.g. "
                           "metrics, vars, inputs)"),
    "each": ("dict", {}, "{param: [values...]}: expand into one task per combination; absent = one task"),
    "after": ("steps", (), "steps after each task is done (STEP_FIELDS), done in order"),
    "group_after": ("steps", (), "experiment-wide steps (STEP_FIELDS); order follows inputs and outputs"),
    "names": ("dict", {}, "extra names available in step templates (analysis scripts also read name-of)"),
    "nice": ("int", 0, "nice when taskq add --exp has no --nice"),
    "meta": ("dict", {}, "the project's own entries (e.g. exp, label, model, hours, design for its ledger): the loaded entry and exp "
                         "list --json carry them as top-level keys; exp is {exp} in step templates"),
}

STEP_FIELDS = {
    "name": ("str", REQUIRED, "step name (steps with one name share place, label and quiet)"),
    "cmd": ("str", REQUIRED, "command to run on the executor (template; working dir is the project in the bundle, {data} is the data dir there)"),
    "out": ("strs", REQUIRED, "outputs (relative to the data dir; several allowed, the first is the main dir). A path belongs to one step only"),
    "done": ("strs", REQUIRED, "done markers: files under the first output, every item required; 'a|b' needs one; may use {param}"),
    "inputs": ("strs", (), "inputs (relative to the data dir, wildcards allowed); an input inside another step's output runs after it, "
                           "across experiments too; in experiment-wide steps {param} (of each) expands over every value"),
    "inputs_cmd": _INPUTS_CMD,
    "verify": _VERIFY,
    "env": ("strs", REQUIRED, "env name (one or several; may use {param} like cmd)"),
    "device": _DEVICE,
    "res": _RES,
    "out_gb": _OUT_GB,
    "temp": ("strs", (), "temp files under the first output (wildcards; dir/** for everything under a dir; never a done marker): after "
                         "every step using them is done and they are fetched, the store deletes them and records it in the event log"),
    "rerun": ("bool", False, "redo when an input is newer than the output"),
    "nice": ("int", 0, "priority for independent FINAL tasks; experiment stages inherit their source priority"),
    "only": ("dict?", None, "per-task steps: only for tasks where each takes these values ({param: [values...]})"),
    "place": ("strs?", None, "allowed executors in preference order, frozen at submission"),
    "label": ("str?", None, "plain name in pushes and progress reports; None = the step name"),
    "quiet": ("bool", False, "left out of progress reports"),
    **_TIME,
}


# ---------------- a recipe (each RECIPES entry in recipes.py) and a task spec ----------------
# Fields of a recipe other than params (RECIPE_KEYS); all may use {param}, plus {data} (the executor's data dir) and {repo} (the
# project in the bundle). A task param named after a field sets that field (dicts merge, everything else is replaced). A recipe that
# omits a field takes the default here.
RECIPE_FIELDS = {
    "key": ("str", REQUIRED, "task name (queue, claims, ledger all use it; must be unique): parts separated by /, none empty, . or ..; no spaces; not starting with -"),
    "env": ("strs", REQUIRED, "env name (each machine's envs; several comma-separated or a list)"),
    "cmd": ("str", REQUIRED, "command run with bash in the project root in the bundle; a rerun continues from the last run (after release another worker continues from the checkpoint)"),
    "out": ("str", REQUIRED, "output dir (relative to the data dir): fetch and ledger all look here"),
    "done": ("strs", REQUIRED, "done markers: files under out, every item required; 'a|b' needs one"),
    "vars": ("dict", {}, "env vars set before running (names: letters, digits and _, not starting with a digit)"),
    "log": ("str?", "*.log", "logs under out (glob): how long since the last update judges whether someone is working"),
    "progress": ("str?", None, "progress reader (spec.py PROGRESS, readers/ plugins); `None` or `progress_json`: out/PROGRESS.json if the command writes it"),
    "resume": ("strs?", None, "checkpoints under out (glob): any one means progress, kept there on release for the same machine to continue; None = none"),
    "res": _RES,
    "info": ("str?", None, "training settings reader (ledger params column)"),
    "metrics": ("dict", {}, "ledger validation metrics: {column: (JSON file under out, key path)}"),
    "inputs": ("strs", [], "inputs that must exist on the executor (relative to the data dir, wildcards allowed): transferred before sending, checked again before start; an experiment step's inputs are these"),
    "inputs_cmd": _INPUTS_CMD,
    "fetch": ("dict", {"exclude": [], "extra": []}, "fetch to the store: exclude (not fetched), extra (next to out, fetched too, e.g. *.json), "
                                                    "also (other dirs to fetch, relative to the data dir)"),
    "verify": _VERIFY,
    "pick": ("str?", None, "recipes.py PICK function listing the files of the input dirs to send (relative to the data dir); those "
                           "dirs stay views; None = every file"),
    "trained": ("strs", [], "a part log line containing one of these = at least one round finished (lines starting with run_task.sh's "
                            "DONE_LINE count too)"),
    "place": _PLACE,
    "device": _DEVICE,
    "step": ("str?", None, "experiment step name, None for training"),
    "out_gb": _OUT_GB,
    "ws": ("str?", None, "workspace step (queue/ws.py): the workspace dir on the hub; the command runs in its copy at out, and the whole copy comes back to the workspace dir"),
    **_TIME,
}
RECIPE_KEYS = ("params",)

# ---------------- a workspace's pipeline file (proto.WS_FILE at the top of the workspace dir; queue/ws.py) ----------------
PIPELINE_FIELDS = {
    "name": ("str", None, "display name"),
    "after": ("strs", (), "pipeline paths or submitted workspace task keys"),
    "mounts": ("steps", (), "sources mapped into the workspace"),
    "step": ("steps", REQUIRED, "commands executed in order"),
}
PIPELINE_MOUNT_FIELDS = {
    "source": ("str", REQUIRED, "store path, relative to this pipeline or absolute"),
    "target": ("str", REQUIRED, "relative path inside the copy"),
    "mode": ("str", REQUIRED, "ro shares input, rw synchronizes changes including deletions"),
}
PIPELINE_STEP_FIELDS = {
    "name": ("str", None, "display name of this step"),
    "env": ("str", None, "one environment"),
    "command": ("str", REQUIRED, "shell command in the workspace"),
    "resources": ("dict", {}, "requirements of this step"),
}
PIPELINE_RESOURCE_FIELDS = {
    "gpu": ("bool", False, "requires one GPU"),
    "memory_gb": ("int+", None, "minimum RAM in GB"),
    "vram_gb": ("int+", None, "minimum GPU memory in GB"),
}

WS_FIELDS = {
    "label": ("str?", None, "plain name in status, pushes and progress reports; None = the workspace dir name"),
    "step": ("steps", REQUIRED, "the steps in order ([[step]] tables, fields WS_STEP_FIELDS); each runs after the one before is back"),
    "after": ("strs", [], "workspace dirs or pipeline files (relative to this dir, or absolute) that must finish before this pipeline is sent"),
    "params": ("dict", {}, "template parameters: scalars and arrays, one run of the steps for every combination of array values"),
}
WS_STEP_FIELDS = {
    "cmd": ("strs", REQUIRED, "commands run one after another with bash in the workspace's copy on the executor; the step fails at the first that exits non-zero"),
    "env": ("strs", [], "env name (one or several: the worker must have all, the first is activated), or an env file in the workspace (.yml / .yaml, an env spec); none = the worker's own shell"),
    "device": _DEVICE,
    "vars": ("strmap", {}, "env vars for its commands; values may use {data} (the executor's data dir), as a recipe's vars"),
    "res": _RES,
    "place": _PLACE,
    "out_gb": ("num?", None, "GB the step adds to the workspace's copy; a machine needs room for the copy and this; None = 0"),
    "name": ("str?", None, "plain name of the step in status and pushes; None = its number"),
    "after": ("strs", [], "prerequisites by name; each must be an earlier step in this pipeline"),
    "gather": ("bool", False, "run once after all parameter combinations; gather steps must come last"),
    "progress": RECIPE_FIELDS["progress"],
    **_TIME,
}


def strings(v):
    """One string is one item, including when it contains path separators."""
    return [v] if isinstance(v, str) else list(v or ())


def defaults(table, entry):
    """Fill entry with the defaults of fields it omits (REQUIRED is not filled)."""
    out = {**{k: v[1] for k, v in table.items() if v[1] is not REQUIRED}, **entry}
    for k, (kind, _, _) in table.items():
        v = out.get(k)
        if kind in ("strs", "strs?") and is_strs(v):
            out[k] = strings(v)
        elif kind == "strsmap" and TYPES[kind][0](v):
            out[k] = {name: strings(x) for name, x in v.items()}
    return out


TABLES = {  # taskq machines fields prints these
    "MACHINE_FIELDS": "machine table (MACHINES in machines.py, one entry per machine)",
    "WORKER_FIELDS": "resident executor workers (each workers entry)",
    "PROJECT_FIELDS": "the project file (.taskq.toml at the project root)",
    "EXP_FIELDS": "experiments (EXPERIMENTS in each experiment table)",
    "STEP_FIELDS": "steps (after, group_after, FINAL in the experiment tables)",
    "RECIPE_FIELDS": "recipes (RECIPES in recipes.py)",
    "PIPELINE_FIELDS": "mounted pipeline",
    "PIPELINE_MOUNT_FIELDS": "mounted pipeline directories and files",
    "PIPELINE_STEP_FIELDS": "mounted pipeline steps",
    "PIPELINE_RESOURCE_FIELDS": "resources for one step",
    "WS_FIELDS": "a workspace's pipeline file (default pipeline.toml at the top of the workspace dir)",
    "WS_STEP_FIELDS": "the steps of a pipeline file ([[step]] tables)",
}


# ---------------- field types (the type names in schema.py's tables) ----------------
def _tup(v, n=None):
    return isinstance(v, (tuple, list)) and (n is None or len(v) == n)


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _regex(v):
    try:
        re.compile(v)
        return isinstance(v, str)
    except (re.error, TypeError):
        return False


def is_strs(v):
    return isinstance(v, str) or _tup(v) and all(isinstance(x, str) for x in v)


def _sched():
    """Executor types (sites/executors.py)."""
    import cfg
    return list(cfg.executors().TYPES)


def _window(v):
    import switches
    return switches.window_ok(v)


class _Text:
    """A description computed when shown."""

    def __init__(self, f):
        self.f = f

    def __str__(self):
        return self.f()


TYPES = {  # type name -> (check, how to write it)
    "str": (lambda v: isinstance(v, str), "a string"),
    "str?": (lambda v: v is None or isinstance(v, str), "a string or None"),
    "strs": (is_strs, "a string or a list of strings"),
    "strs?": (lambda v: v is None or is_strs(v), "a string, a list of strings or None"),
    "int": (lambda v: isinstance(v, int) and not isinstance(v, bool), "an integer"),
    "int+": (lambda v: isinstance(v, int) and not isinstance(v, bool) and v >= 1, "a positive integer"),
    "int?": (lambda v: v is None or isinstance(v, int) and not isinstance(v, bool), "an integer or None"),
    "num?": (lambda v: v is None or _num(v), "a number or None"),
    "bool": (lambda v: isinstance(v, bool), "True / False"),
    "hours?": (lambda v: v is None or _tup(v, 0) or (_tup(v, 2) and all(isinstance(x, int) and 0 <= x < 24 for x in v)), "[start hour, end hour] or []"),
    "window?": (_window, '("HH:MM", "HH:MM") with two different times, or None'),
    "dict": (lambda v: isinstance(v, dict), "a dict"),
    "dict?": (lambda v: v is None or isinstance(v, dict), "a dict or None"),
    "regex": (_regex, "a regex"),
    "pair": (lambda v: _tup(v, 2) and all(_num(x) for x in v), "a 2-number tuple"),
    "pair?": (lambda v: v is None or _tup(v, 2), "a 2-tuple or None"),
    "triple?": (lambda v: v is None or _tup(v, 3) and all(_num(x) for x in v), "a 3-number tuple or None"),
    "disk?": (lambda v: v is None or _tup(v, 3) and isinstance(v[0], str) and _num(v[1]) and (v[2] is None or _num(v[2])),
              "(dir, GB, GB or None) or None"),
    "roles": (lambda v: _tup(v) and is_strs(v) and set(v) <= {"hub", "store", "backup"}, "a tuple of hub, store, backup"),
    "sched?": (lambda v: v is None or v in _sched(), _Text(lambda: f"{', '.join(_sched())} or None")),
    "device": (lambda v: v in ("gpu", "cpu"), "gpu or cpu"),
    "strmap": (lambda v: isinstance(v, dict) and all(isinstance(k, str) and isinstance(x, str) for k, x in v.items()), "{string: string}"),
    "strmaps": (lambda v: isinstance(v, dict) and all(TYPES["strmap"][0](x) for x in v.values()), "tables [<name>] of string = string"),
    "strsmap": (lambda v: isinstance(v, dict) and all(is_strs(x) for x in v.values()), "a table of <name> = a string or a list of strings"),
    "envs": (lambda v: isinstance(v, dict), "{env name: definition}"),
    "jobs": (lambda v: isinstance(v, dict) and set(v) <= {"gpu"} and all(isinstance(o, dict) for o in v.values())
             and all(o.get("slots") is None or (type(o["slots"]) is int and o["slots"] >= 1) for o in v.values()),
             "{gpu: dict(partition, gres, cpus, mem, slots=trainings at once, a positive int)}"),
    "workers": (lambda v: _tup(v) and all(isinstance(w, dict) for w in v), "list of workers (each a dict, see WORKER_FIELDS)"),
    "steps": (lambda v: _tup(v) and all(isinstance(s, dict) for s in v), "list of steps (dicts)"),
    "auto": (lambda v: isinstance(v, dict), "a table [auto] of name = true / false"),
    "cron": (lambda v: _tup(v) and all(_tup(x) and len(x) in (2, 3) and all(isinstance(y, str) for y in x) for x in v), "[[time, subcommand(, machine)], ...]"),
}
assert {t for tab in TABLES for t, _, _ in globals()[tab].values()} <= set(TYPES)


def wrong_types(d, table):
    """The fields of d (those in table) whose value is not of their type -> {field: what it must be}, in table order."""
    return {k: TYPES[t][1] for k, (t, _, _) in table.items() if k in d and not TYPES[t][0](d[k])}


def backup_rel(name, path):
    """Destination layout for directory backups."""
    if not re.fullmatch(r"[\w-][\w.-]*", name):
        raise ValueError(f"invalid backup machine name {name!r}")
    p = "/" + os.path.normpath(path).lstrip("/")
    if not path.startswith("/") or p == "/" or ".." in path.split("/") or re.search(r"[\x00-\x1f\x7f]", path):
        raise ValueError(f"{name + ':' + path!r} must be an absolute path of a dir other than /, without ..")
    return name + p


def backup_paths(paths, machines, target, local=None):
    """Group machine:/path entries by source and reject the whole batch on any error."""
    if not is_strs(paths):
        return {}, ["expected a path or a list of paths"]
    groups, errors = {}, []
    for entry in strings(paths):
        name, sep, path = entry.partition(":")
        if not sep or entry.startswith("/"):
            errors.append(f"{entry!r} must use machine:/absolute/path")
            continue
        if name not in machines:
            errors.append(f"unknown source machine {name!r}")
            continue
        if name == target:
            errors.append(f"{entry}: backup source and destination must be different machines")
            continue
        try:
            rel = backup_rel(name, path)
        except ValueError as e:
            errors.append(str(e))
            continue
        p = rel[len(name):]
        if local == name:
            if not os.path.isdir(p):
                errors.append(f"{p} is not a dir here on {name}")
            elif os.path.realpath(p) == "/":
                errors.append(f"{p} resolves to the filesystem root")
        dirs = groups.setdefault(name, {})
        if p in dirs:
            errors.append(f"duplicate backup source {name}:{p}")
        for other in dirs:
            parent, child = sorted((p, other))
            if child.startswith(parent + "/"):
                errors.append(f"{child} is inside {parent}, which is copied whole already on {name}")
        dirs[p] = rel
    return groups, errors

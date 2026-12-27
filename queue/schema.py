"""Config field tables: machine table (MACHINES in machines.py), each machine's workers, the project file (.taskq.toml), pipelines and frozen workspace steps.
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
    "transfer_job": ("str?", None, "Slurm CPU sbatch resources for file operations via an Agent on a compute node"),
    "backup_transfer_job": ("str?", None, "Optional Slurm CPU sbatch resources for backups, defaults to transfer_job"),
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
    "gpu_fill": ("triple?", None, "slurm: (floor, target, high) MiB: hold GPU memory (the pad) and keep the visible GPUs busy with matrix multiplication while no task is claimable"),
    "job_names": ("str?", None, "slurm: job name style (STYLES in sites/slurm.py); None = pair"),
    "envs": ("envs", {}, "{env name: 'spec' | ('spec', variant) | ('venv', dir)}: 'spec' envs are built from <config dir>/specs/<name>.yml; ('venv', dir) is a venv made by hand, activated by <dir>/bin/activate"),
    "worker_env": ("str?", None, "executor: env in envs the worker and its GPU fill helpers run in (the pad and idle matrix multiplication need torch); None = python3 from PATH, no GPU pad"),
    "budget": ("pair", (100, 50), "(start cleaning when the disk has less than this many GB free, keep at least this many GB free after a transfer)"),
    "volume": ("str?", None, "executor: name of the filesystem its root is on; executors naming the same volume share one free-space budget (None: executors share one when they have the same ssh name and report the same device)"),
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

    "entry": ("str?", None, "main loop entry (relative to the repo of each machine in cron)"),
    "cron": ("cron", (), "[[time, subcommand(, machine)], ...]: taskq site setup puts each into the agent clock of its machine (default the hub), calling entry in that machine's repo (cloned from the hub repo's git origin when missing)"),
    "state": ("str", proto.HUB_STATE_DIR + "/", "state dir (also overrides account state when explicitly set)"),
    "name": ("str", "taskq", "prefix of push titles"),
    "glibc_floor": ("str?", None, "cap for env locks (micromamba solves and pip platforms); None = sites/envlock.py's GLIBC_FLOOR"),
    "auto": ("auto", {k: True for k in AUTO_SWITCHES}, "[auto] table: which automatic parts are on (each true unless set false): " + ", ".join(AUTO_SWITCHES)),
    "quiet_hours": ("hours?", (22, 8), "[start hour, end hour], hub time: in between only urgent problems are pushed, the rest when they end; [] = push at any hour"),
}
PROJECT_PATHS = ("config", "plugins")  # relative to the dir holding .taskq.toml


# Limits understood by the executor protocol. Pipeline resources are defined below.
RESOURCE_KEYS = ("mem", "gpu_mem")


# The runnable subset of the frozen worker protocol. This is not a second input language.
SPEC_FIELDS = {
    "key": ("str", REQUIRED, "unique task key"),
    "ws": ("str", REQUIRED, "absolute workspace directory on the store"),
    "cmd": ("str", REQUIRED, "literal shell command for this step"),
    "env": ("str?", None, "environment activated for the command"),
    "device": ("device", "cpu", "worker kind, derived from resources.gpu"),
    "res": ("dict", {}, "worker resource limits derived from step.resources"),
    "out": ("str", REQUIRED, "private executor copy, derived from the key"),
    "done": ("strs", REQUIRED, "completion marker relative to the copy"),
    "out_gb": ("num?", None, "additional disk space reserved for output growth"),
}

# ---------------- a workspace's pipeline file (proto.WS_FILE at the top of the workspace dir; queue/ws.py) ----------------
PIPELINE_FIELDS = {
    "name": ("str", None, "display name"),
    "after": ("strs", (), "submitted or same-batch pipeline paths or task keys"),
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


def project_errors(conf):
    """Invalid project controls must block both runtime settings and check."""
    errors = []
    if "state" in conf and (not isinstance(conf["state"], str) or not conf["state"].strip()):
        errors.append("state must be a non-empty path")
    auto = conf.get("auto", {})
    if not isinstance(auto, dict):
        errors.append("[auto] must be a table of name = true / false")
    else:
        for k, v in auto.items():
            if k not in AUTO_SWITCHES:
                errors.append(f"[auto] {k} is not an automatic part (may write: {', '.join(AUTO_SWITCHES)})")
            elif not isinstance(v, bool):
                errors.append(f"[auto] {k} must be true or false, got {v!r}")
    return errors


def env_label(value):
    return isinstance(value, str) and value not in (".", "..") and bool(re.fullmatch(r"[A-Za-z0-9._+!-]+", value))


def is_spec(entry):
    return entry == "spec" or _tup(entry, 2) and entry[0] == "spec" and env_label(entry[1])


def env_errors(envs):
    """Yield per-entry errors before a malformed declaration can be used as a manual venv."""
    if not isinstance(envs, dict):
        yield "envs must be a dictionary"
        return
    for name, entry in envs.items():
        if not env_label(name):
            yield f"invalid environment name {name!r}"
        if is_spec(entry):
            continue
        if not (_tup(entry, 2) and entry[0] == "venv" and isinstance(entry[1], str) and entry[1].strip()):
            yield f'env {name} must be "spec", ("spec", variant) or ("venv", dir), got {entry!r}'


def strings(v):
    """One string is one item, including when it contains path separators."""
    return [v] if isinstance(v, str) else list(v or ())


def defaults(table, entry):
    """Fill entry with the defaults of fields it omits (REQUIRED is not filled)."""
    out = {**{k: v[1] for k, v in table.items() if v[1] is not REQUIRED}, **entry}
    for k, (kind, _, _) in table.items():
        v = out.get(k)
        if kind == "strs" and is_strs(v):
            out[k] = strings(v)
    return out


TABLES = {  # taskq machines fields prints these
    "MACHINE_FIELDS": "machine table (MACHINES in machines.py, one entry per machine)",
    "WORKER_FIELDS": "resident executor workers (each workers entry)",
    "PROJECT_FIELDS": "the project file (.taskq.toml at the project root)",
    "SPEC_FIELDS": "executor fields derived from a pipeline step",
    "PIPELINE_FIELDS": "mounted pipeline",
    "PIPELINE_MOUNT_FIELDS": "mounted pipeline directories and files",
    "PIPELINE_STEP_FIELDS": "mounted pipeline steps",
    "PIPELINE_RESOURCE_FIELDS": "resources for one step",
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
    "int": (lambda v: isinstance(v, int) and not isinstance(v, bool), "an integer"),
    "int+": (lambda v: isinstance(v, int) and not isinstance(v, bool) and v >= 1, "a positive integer"),
    "int?": (lambda v: v is None or isinstance(v, int) and not isinstance(v, bool), "an integer or None"),
    "num?": (lambda v: v is None or _num(v), "a number or None"),
    "bool": (lambda v: isinstance(v, bool), "True / False"),
    "hours?": (lambda v: v is None or _tup(v, 0) or (_tup(v, 2) and all(type(x) is int and 0 <= x < 24 for x in v)), "[start hour, end hour] or []"),
    "window?": (_window, '("HH:MM", "HH:MM") with two different times, or None'),
    "dict": (lambda v: isinstance(v, dict), "a dict"),
    "regex": (_regex, "a regex"),
    "pair": (lambda v: _tup(v, 2) and all(_num(x) for x in v), "a 2-number tuple"),
    "pair?": (lambda v: v is None or _tup(v, 2), "a 2-tuple or None"),
    "triple?": (lambda v: v is None or _tup(v, 3) and all(_num(x) for x in v), "a 3-number tuple or None"),
    "disk?": (lambda v: v is None or _tup(v, 3) and isinstance(v[0], str) and _num(v[1]) and (v[2] is None or _num(v[2])),
              "(dir, GB, GB or None) or None"),
    "roles": (lambda v: _tup(v) and is_strs(v) and set(v) <= {"hub", "store", "backup"}, "a tuple of hub, store, backup"),
    "sched?": (lambda v: v is None or v in _sched(), _Text(lambda: f"{', '.join(_sched())} or None")),
    "device": (lambda v: v in ("gpu", "cpu"), "gpu or cpu"),
    "envs": (lambda v: not any(env_errors(v)), "{env name: definition}"),
    "jobs": (lambda v: isinstance(v, dict) and set(v) <= {"gpu"} and all(isinstance(o, dict) for o in v.values())
             and all(o.get("slots") is None or (type(o["slots"]) is int and o["slots"] >= 1) for o in v.values()),
             "{gpu: dict(partition, gres, cpus, mem, slots=trainings at once, a positive int)}"),
    "workers": (lambda v: _tup(v) and all(isinstance(w, dict) for w in v), "list of workers (each a dict, see WORKER_FIELDS)"),
    "steps": (lambda v: _tup(v) and all(isinstance(s, dict) for s in v), "list of steps (dicts)"),
    "auto": (lambda v: isinstance(v, dict), "a table [auto] of name = true / false"),
    "cron": (lambda v: _tup(v) and all(_tup(x) and len(x) in (2, 3) and all(isinstance(y, str) for y in x) for x in v), "[[time, subcommand(, machine)], ...]"),
}
assert {t for tab in TABLES for t, _, _ in globals()[tab].values()} == set(TYPES)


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

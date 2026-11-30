"""Config field tables: machine table (MACHINES in machines.py), each machine's workers, the project file (.taskq.toml), experiment
table (experiments and steps).
Each entry is (type, default, one-line description). taskq check verifies against it (unknown fields are errors), taskq machines fields
prints it, and a test checks the README config tables match it. Type names are in check.py's TYPES.
"""

import os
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
    "tz": ("str?", None, "this machine's time zone (IANA name, e.g. Asia/Kuala_Lumpur); worker hours use it; None = local time zone"),
    "conda": ("pair", None, "(conda location, env the worker and GPU pad run in: a name in envs, else a conda env of that install)"),
    "pueue": ("str", "~/.local/bin/pueue", "pueue location"),
    "disk": ("disk?", None, "(dir to check, alert below this many GB free, urgent below this many GB or None)"),
    "gpu_log": ("bool", False, "start GPU use records at boot (monitor/gpu_log.sh; run_task.sh's TASK_GPU_IDLE reads them)"),
    "quick_tunnel": ("bool", False, "transfer files over the store's temporary tunnel (its quick) instead of its fixed address"),
    "transfer_job": ("str?", None, "slurm: srun args for large transfers on a compute node"),
    "env_job": ("str?", None, "slurm: srun args for building envs on a compute node; None = use transfer_job"),
    # roles
    "roles": ("roles", (), "hub (hub queue, health check), store (home of results, data dir in data), backup (archive backups go to backup)"),
    "repo": ("str?", None, "hub: the project clone its timed commands use"),
    "data": ("str?", None, "store: data dir (home of results)"),
    "backup": ("str?", None, "backup: where archive backups go (data dir layout)"),
    "transfer": ("pair?", None, "store: file service (public address, listen address:port)"),
    "quick": ("str?", None, "store: metrics address of the standing temporary tunnel to its file service (a cloudflared quick tunnel started with --metrics, such as http://127.0.0.1:20999); executors with quick_tunnel get the address it reports"),
    "ui_proxy": ("strs", (), "the hub's machine, when it is the store too: IP addresses of the front proxy that signs people in; only requests from them reach the hub API and web console on the file service (each health round hands them to it); empty = neither"),
    # execution
    "root": ("str?", None, "root (blobs, data, code, queue, state, tmp); executors and the store need it"),
    "scheduler": ("sched?", None, "executor type: pueue (resident workers), slurm (submit worker jobs) or one from the executors plugin"),
    "workers": ("workers", (), "pueue executor: this machine's workers, each see WORKER_FIELDS"),
    "jobs": ("jobs", {}, "slurm executor: {gpu|cpu: sbatch options dict(partition, gres, cpus, mem), plus two that are not sbatch options: slots, how many trainings one job runs at once (default 1), and qos, gpu {QOS: (time limit per job, jobs left for others)}, cpu (QOS, time limit, most jobs); a kind without qos submits no jobs}"),
    "ready": ("int", 1, "executor: how many unclaimed tasks to keep ready there (per worker kind)"),
    "gpu_pad": ("triple?", None, "slurm: (floor, target, high) MiB for the worker job's own GPU pad"),
    "job_names": ("str?", None, "slurm: job name style (STYLES in sites/slurm.py); None = pair"),
    "envs": ("envs", {}, "{env name: ('conda', name) | ('venv', dir, base env) | 'spec' | ('spec', variant)}"),
    "prebuild": ("prebuild", (), "more envs built from their description here (as for 'spec' envs), each a name or (name, variant)"),
    "budget": ("pair", (100, 50), "(start cleaning when the disk has less than this many GB free, keep at least this many GB free after a transfer)"),
    "task_vars": ("strmap", {}, "extra env vars for tasks run on this machine"),
    "task_unset": ("strs", (), "env vars to drop from tasks run on this machine"),
    "manual_groups": ("groups", {}, "manual pueue groups {group: (how many at once, GPU or None, {env vars})}; the core never queues into them"),
}

# ---------------- one worker of a pueue executor ----------------
WORKER_FIELDS = {
    "gpu": ("str?", None, "which GPU (CUDA_VISIBLE_DEVICES); None = a CPU-only worker"),
    "cpus": ("int?", None, "most cores to use; None = all"),
    "slots": ("int", 1, "how many run at once"),
    "hours": ("hours", (), "claim and run only in these hours: [(start HH:MM, end HH:MM, first day or None, last day or None)]; empty = all day"),
    "idle": ("int?", None, "minutes the GPU must be idle after someone else used it before starting"),
    "wait": ("int?", None, "most minutes to wait while the GPU is busy"),
}

# ---------------- the project file: .taskq.toml at the project root ----------------
AUTO_SWITCHES = proto.AUTO_SWITCHES

PROJECT_FIELDS = {
    "config": ("str", ".", "config dir (machines.py, specs/); without a .taskq.toml, config/"),
    "plugins": ("strs", (), "plugin dirs"),
    "experiments": ("str?", None, "wildcard path of the experiment tables"),
    "bundle": ("strs", (), "extra dirs or files carried in the executor bundle"),
    "bundle_skip": ("strs", (), "left out of the bundle (fnmatch wildcards over paths from the project root)"),
    "bundle_check": ("str?", None, "check that the bundle compiles, using this machine's env python"),
    "code_dirs": ("strs", (), "dirs watched for '+changes' after the code version in logs"),
    "env_script": ("str?", None, "script sourced first by tasks added with taskq pueue-add"),
    "entry": ("str?", None, "main loop entry (relative to the repo of each machine in cron)"),
    "cron": ("cron", (), "[[time, subcommand(, machine)], ...]: taskq site setup puts each into the agent clock of its machine (default the hub), calling entry in that machine's repo (cloned from the hub repo's git origin when missing)"),
    "state": ("str", "~/.local/state/taskq/", "state dir"),
    "name": ("str", "taskq", "prefix of push titles"),
    "glibc_floor": ("str?", None, "cap for env locks (conda solves and pip platforms); None = sites/envlock.py's GLIBC_FLOOR"),
    "auto": ("auto", {k: True for k in AUTO_SWITCHES}, "[auto] table: which automatic parts are on (each true unless set false): " + ", ".join(AUTO_SWITCHES)),
}
PROJECT_PATHS = ("config", "plugins", "experiments", "bundle", "code_dirs", "env_script")  # relative to the dir holding .taskq.toml


# ---------------- experiment table (each module in .taskq.toml's experiments: EXPERIMENTS, FINAL) ----------------
EXP_FIELDS = {
    "id": ("str", REQUIRED, "unique short name (instance id, taskq add --exp)"),
    "exp": ("str", "", "experiment number (ledger)"),
    "label": ("str", "", "one-line description"),
    "model": ("str", "", "model name (ledger grouping)"),
    "hours": ("num?", None, "hours each task counts as (ledger total progress)"),
    "recipe": ("str", REQUIRED, "training recipe (recipes.py)"),
    "params": ("dict", {}, "recipe params"),
    "fields": ("dict", {}, "extra spec fields to set (e.g. metrics, vars, inputs); the recipe must let tasks set them (its override)"),
    "each": ("dict", {}, "{param: [values...]}: expand into one task per combination; absent = one task"),
    "after": ("steps", (), "steps after each task is done (STEP_FIELDS), done in order"),
    "group_after": ("steps", (), "experiment-wide steps (STEP_FIELDS); order follows inputs and outputs"),
    "names": ("dict", {}, "extra names available in step templates (analysis scripts also read name-of)"),
    "nice": ("int", 0, "nice when taskq add --exp has no --nice"),
    "design": ("str", "", "neutral note on what was done (for the facts file)"),
}

STEP_FIELDS = {
    "name": ("str", REQUIRED, "step name (taskq hold patterns match it; steps with one name share place, label and quiet)"),
    "cmd": ("str", REQUIRED, "command to run on the executor (template; working dir is the project in the bundle, {data} is the data dir there)"),
    "out": ("strs", REQUIRED, "outputs (relative to the data dir; several allowed, the first is the main dir). A path belongs to one step only"),
    "done": ("strs", REQUIRED, "done markers: files under the first output, every item required; 'a|b' needs one; may use {param}"),
    "inputs": ("strs", (), "inputs (relative to the data dir, wildcards allowed); an input inside another step's output runs after it, "
                           "across experiments too; in experiment-wide steps {param} (of each) expands over every value"),
    "inputs_cmd": ("str?", None, "command that prints inputs too (one path per line relative to the data dir; used by the relay plugin)"),
    "relay": ("str", "path", "which plugin prepares inputs and checks results when sending to an executor (sites/names.py)"),
    "env": ("strs", REQUIRED, "env name (one or several; may use {param} like cmd)"),
    "device": ("device", "gpu", "gpu (needs a GPU) or cpu (CPU only)"),
    "res": ("dict", {}, "resources (recipes.py res)"),
    "out_gb": ("num?", None, "roughly how many GB of output (leaves room when choosing a machine; None = proto.OUT_GB)"),
    "temp": ("strs", (), "temp files under the first output (wildcards; dir/** for everything under a dir; never a done marker): after "
                         "every step using them is done and they are fetched, the store deletes them and records it in the event log"),
    "rerun": ("bool", False, "redo when an input is newer than the output"),
    "nice": ("int", 0, "nice in the hub queue"),
    "only": ("dict?", None, "per-task steps: only for tasks where each takes these values ({param: [values...]})"),
    "place": ("strs?", None, "executors it may run on, in preference order; None = any executor with a worker of its device (read again every round)"),
    "label": ("str?", None, "plain name in pushes and progress reports; None = the step name"),
    "quiet": ("bool", False, "left out of progress reports"),
}


# ---------------- a recipe (each RECIPES entry in recipes.py) and a task spec ----------------
# Fields of a recipe other than params, open and override (RECIPE_KEYS); all may use {param}, plus {data} (the executor's data dir)
# and {repo} (the project in the bundle). A task param named after a field sets that field (dicts merge, everything else is
# replaced) only where the recipe lets tasks set it (TASK_SETS, the recipe's override; every field on an open recipe). A recipe that
# omits a field takes the default here.
RECIPE_FIELDS = {
    "key": ("str", REQUIRED, "task name (queue, claims, ledger all use it; must be unique): parts separated by /, none empty, . or ..; no spaces; not starting with -"),
    "env": ("strs", REQUIRED, "env name (each machine's envs; several comma-separated or a list)"),
    "cmd": ("str", REQUIRED, "command run with bash in the project root in the bundle; a rerun continues from the last run (after release another worker continues from the checkpoint)"),
    "out": ("str", REQUIRED, "output dir (relative to the data dir): fetch, archive and ledger all look here"),
    "done": ("strs", REQUIRED, "done markers: files under out, every item required; 'a|b' needs one"),
    "vars": ("dict", {}, "env vars set before running (names: letters, digits and _, not starting with a digit)"),
    "log": ("str?", "*.log", "logs under out (glob): how long since the last update judges whether someone is working"),
    "progress": ("str?", None, "progress reader (spec.py PROGRESS, readers/ plugins); `None` or `progress_json`: out/PROGRESS.json if the command writes it"),
    "resume": ("strs?", None, "checkpoints under out (glob): any one means progress, kept there on release for the same machine to continue; None = none"),
    "res": ("dict", {}, "resources: gpus, cpus, mem, gpu_mem, wait_gpu (minutes), local_inputs (1 = copy to node-local disk after start)"),
    "owner": ("str?", None, "whose task (None = own)"),
    "info": ("str?", None, "training settings reader (ledger params column)"),
    "metrics": ("dict", {}, "ledger validation metrics: {column: (JSON file under out, key path)}"),
    "checkpoint": ("str?", None, "file under out whose checksum the ledger records"),
    "inputs": ("strs", [], "inputs that must exist on the executor (relative to the data dir, wildcards allowed): transferred before sending, checked again before start; an experiment step's inputs are these"),
    "inputs_cmd": ("str?", None, "command that prints inputs too (one path per line relative to the data dir), to list on the store what to transfer"),
    "fetch": ("dict", {"exclude": [], "extra": []}, "fetch to the store: exclude (not fetched), extra (next to out, fetched too, e.g. *.json), "
                                                    "also (other dirs to fetch, relative to the data dir)"),
    "archive": ("bool", False, "back up to the backup machine after fetching, and verify"),
    "relay": ("str", "path", "plugin used to list inputs and check results: path = inputs are those in inputs (sites/names.py); others = relay_plugins.py"),
    "place": ("strs?", None, "executors it may run on, in preference order; None = any executor with a worker of its device"),
    "device": ("device", "gpu", "gpu (needs a GPU) or cpu"),
    "step": ("str?", None, "experiment step name (steps added by advance have it; training is None): its place is the step's, read from the experiment table"),
    "out_gb": ("num?", None, "roughly how many GB of output (leaves room when choosing a machine); None = proto.OUT_GB"),
}
# a recipe's own keys besides the fields: params (params and defaults), open (True = a task may carry any params and set any field),
# override (more fields its tasks may set, beyond TASK_SETS)
RECIPE_KEYS = ("params", "open", "override")
# fields a task's params may set on any recipe: its name, where and when it runs, whose it is
TASK_SETS = ("key", "place", "res", "device", "out_gb", "owner")
# code run on executors and on the store: a task brings its own only on an open recipe (a closed recipe cannot list them in override)
OPEN_ONLY = ("cmd", "inputs_cmd")


def defaults(table, entry):
    """Fill entry with the defaults of fields it omits (REQUIRED is not filled)."""
    return {**{k: v[1] for k, v in table.items() if v[1] is not REQUIRED}, **entry}


TABLES = {  # taskq machines fields prints these
    "MACHINE_FIELDS": "machine table (MACHINES in machines.py, one entry per machine)",
    "WORKER_FIELDS": "pueue executor workers (each workers entry)",
    "PROJECT_FIELDS": "the project file (.taskq.toml at the project root)",
    "EXP_FIELDS": "experiments (EXPERIMENTS in each experiment table)",
    "STEP_FIELDS": "steps (after, group_after, FINAL in the experiment tables)",
    "RECIPE_FIELDS": "recipes (RECIPES in recipes.py)",
}

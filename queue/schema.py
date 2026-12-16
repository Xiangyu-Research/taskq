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
    "disk": ("disk?", None, "(dir to check, alert below this many GB free, urgent below this many GB or None)"),
    "gpu_log": ("bool", False, "start GPU use records at boot (monitor/gpu_log.sh)"),
    "env_job": ("str?", None, "slurm: srun args for building envs on a compute node (required to build envs there)"),
    # roles
    "roles": ("roles", (), "hub (hub queue, scheduling passes), store (home of results, data dir in data), backup (archives and backup_paths are copied to backup)"),
    "repo": ("str?", None, "hub: the project clone its timed commands use"),
    "container": ("str?", None, "hub: the docker container it runs in on its host; on another machine of that host (both without ssh) taskq runs the hub's commands there (docker exec)"),
    "data": ("str?", None, "store: data dir (home of results)"),
    "backup": ("str?", None, "backup: the dir backups go to there: archives to <backup>/<the store data dir's name>, each of backup_paths to <backup>/<its name>"),
    "backup_paths": ("strs", (), "backup: dirs on the store (absolute paths) copied to <backup>/<their name> there every BACKUP_EVERY: files and symlinks new or changed since; nothing there is deleted"),
    "transfer": ("pair?", None, "store: file service (public address, listen address:port)"),
    "ui_proxy": ("strs", (), "the hub's machine, when it is the store too: IP addresses of the front proxy that signs people in; only requests from them reach the hub API and web console on the file service (each pass hands them to it); empty = neither"),
    # execution
    "root": ("str?", None, "root (data, pkgs, code, queue, state, tmp); executors and the store need it"),
    "scheduler": ("sched?", None, "executor type: resident (workers that stay up, each a job under the root), slurm (submit worker jobs) or one from the executors plugin"),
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
    "state": ("str", "~/.local/state/taskq/", "state dir"),
    "name": ("str", "taskq", "prefix of push titles"),
    "glibc_floor": ("str?", None, "cap for env locks (micromamba solves and pip platforms); None = sites/envlock.py's GLIBC_FLOOR"),
    "auto": ("auto", {k: True for k in AUTO_SWITCHES}, "[auto] table: which automatic parts are on (each true unless set false): " + ", ".join(AUTO_SWITCHES)),
    "quiet_hours": ("hours?", (22, 8), "[start hour, end hour], hub time: in between only urgent problems are pushed, the rest when they end; [] = push at any hour"),
    "task_vars": ("strmaps", {}, "[task_vars.<machine>] tables of NAME = \"value\": env vars set for this project's tasks run on that machine (a value already set is kept); never for workspace steps"),
    "task_unset": ("strsmap", {}, "[task_unset] table of <machine> = [NAME, ...]: env vars dropped from this project's tasks run on that machine (set for the whole job, the task computes its own); never for workspace steps"),
}
PROJECT_PATHS = ("config", "plugins", "experiments", "bundle")  # relative to the dir holding .taskq.toml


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
    "inputs_cmd": ("str?", None, "command that prints inputs too (one path per line relative to the data dir), run on the store to list what to send"),
    "verify": ("str?", None, "recipes.py VERIFY function that checks fetched results on the store (None = the done markers only)"),
    "env": ("strs", REQUIRED, "env name (one or several; may use {param} like cmd)"),
    "device": ("device", "gpu", "gpu (needs a GPU) or cpu (CPU only)"),
    "res": ("dict", {}, "resources (recipes.py res)"),
    "out_gb": ("num?", None, "roughly how many GB of output (leaves room when choosing a machine; None = proto.OUT_GB)"),
    "temp": ("strs", (), "temp files under the first output (wildcards; dir/** for everything under a dir; never a done marker): after "
                         "every step using them is done and they are fetched, the store deletes them and records it in the event log"),
    "rerun": ("bool", False, "redo when an input is newer than the output"),
    "nice": ("int", 0, "nice in the hub queue"),
    "only": ("dict?", None, "per-task steps: only for tasks where each takes these values ({param: [values...]})"),
    "place": ("strs?", None, "executors it may run on, in preference order; None = any executor with a worker of its device (read again every pass)"),
    "label": ("str?", None, "plain name in pushes and progress reports; None = the step name"),
    "quiet": ("bool", False, "left out of progress reports"),
    "quiet_min": ("int?", None, "minutes with no change in its log or output dir after which the worker stops it as stalled; None = the worker's limit, 30 min"),
    "hours": ("num?", None, "roughly how many hours one run takes; an executor whose job time limit is shorter does not get it unless resumable"),
    "resumable": ("bool", False, "a run stopped part way continues from its own checkpoint, so a job time limit shorter than hours is fine"),
}


# ---------------- a recipe (each RECIPES entry in recipes.py) and a task spec ----------------
# Fields of a recipe other than params (RECIPE_KEYS); all may use {param}, plus {data} (the executor's data dir) and {repo} (the
# project in the bundle). A task param named after a field sets that field (dicts merge, everything else is replaced). A recipe that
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
    "res": ("dict", {}, "resources: gpus, cpus, mem, gpu_mem, local_inputs (1 = copy to node-local disk after start)"),
    "info": ("str?", None, "training settings reader (ledger params column)"),
    "metrics": ("dict", {}, "ledger validation metrics: {column: (JSON file under out, key path)}"),
    "inputs": ("strs", [], "inputs that must exist on the executor (relative to the data dir, wildcards allowed): transferred before sending, checked again before start; an experiment step's inputs are these"),
    "inputs_cmd": ("str?", None, "command that prints inputs too (one path per line relative to the data dir), to list on the store what to transfer"),
    "fetch": ("dict", {"exclude": [], "extra": []}, "fetch to the store: exclude (not fetched), extra (next to out, fetched too, e.g. *.json), "
                                                    "also (other dirs to fetch, relative to the data dir)"),
    "archive": ("bool", False, "back up to the backup machine after fetching, and verify"),
    "verify": ("str?", None, "recipes.py VERIFY function that checks fetched results on the store (None = the done markers only)"),
    "pick": ("str?", None, "recipes.py PICK function listing the files of the input dirs to send (relative to the data dir); those "
                           "dirs stay views; None = every file"),
    "trained": ("strs", [], "a part log line containing one of these = at least one round finished (lines starting with run_task.sh's "
                            "DONE_LINE count too)"),
    "place": ("strs?", None, "executors it may run on, in preference order; None = any executor with a worker of its device"),
    "device": ("device", "gpu", "gpu (needs a GPU) or cpu"),
    "step": ("str?", None, "experiment step name (steps added by advance have it; training is None): its place is the step's, read from the experiment table"),
    "out_gb": ("num?", None, "roughly how many GB of output (leaves room when choosing a machine); None = proto.OUT_GB"),
    "ws": ("str?", None, "workspace step (queue/ws.py): the workspace dir on the hub; the command runs in its copy at out, and the whole copy comes back to the workspace dir"),
    "quiet_min": ("int?", None, "minutes with no change in its log or output dir after which the worker stops it as stalled; None = the worker's limit, 30 min"),
    "hours": ("num?", None, "roughly how many hours one run takes; an executor whose job time limit is shorter does not get it unless resumable"),
    "resumable": ("bool", False, "a run stopped part way continues from its own checkpoint, so a job time limit shorter than hours is fine (resume set counts too)"),
}
RECIPE_KEYS = ("params",)

# ---------------- a workspace's pipeline file (proto.WS_FILE at the top of the workspace dir; queue/ws.py) ----------------
WS_FIELDS = {
    "label": ("str?", None, "plain name in status, pushes and progress reports; None = the workspace dir name"),
    "step": ("steps", REQUIRED, "the steps in order ([[step]] tables, fields WS_STEP_FIELDS); each runs after the one before is back"),
    "after": ("strs", [], "workspace dirs (relative to this one, or absolute) that must have every step done before any step of this one is sent"),
}
WS_STEP_FIELDS = {
    "cmd": ("strs", REQUIRED, "commands run one after another with bash in the workspace's copy on the executor; the step fails at the first that exits non-zero"),
    "env": ("strs", [], "env name (one or several: the worker must have all, the first is activated), or an env file in the workspace (.yml / .yaml, an env spec); none = the worker's own shell"),
    "device": ("device", "gpu", "gpu (needs a GPU) or cpu"),
    "vars": ("strmap", {}, "env vars for its commands; values may use {data} (the executor's data dir), as a recipe's vars"),
    "res": ("dict", {}, "resources, as a recipe's res"),
    "place": ("strs?", None, "executors it may run on, in preference order; None = any executor with a worker of its device"),
    "out_gb": ("num?", None, "GB the step adds to the workspace's copy; a machine needs room for the copy and this; None = 0"),
    "name": ("str?", None, "plain name of the step in status and pushes; None = its number"),
    "quiet_min": ("int?", None, "minutes with no change in its log or output dir after which the worker stops it as stalled; None = the worker's limit, 30 min"),
    "hours": ("num?", None, "roughly how many hours one run takes; an executor whose job time limit is shorter does not get it unless resumable"),
    "resumable": ("bool", False, "a run stopped part way continues from its own checkpoint, so a job time limit shorter than hours is fine"),
}


def defaults(table, entry):
    """Fill entry with the defaults of fields it omits (REQUIRED is not filled)."""
    return {**{k: v[1] for k, v in table.items() if v[1] is not REQUIRED}, **entry}


TABLES = {  # taskq machines fields prints these
    "MACHINE_FIELDS": "machine table (MACHINES in machines.py, one entry per machine)",
    "WORKER_FIELDS": "resident executor workers (each workers entry)",
    "PROJECT_FIELDS": "the project file (.taskq.toml at the project root)",
    "EXP_FIELDS": "experiments (EXPERIMENTS in each experiment table)",
    "STEP_FIELDS": "steps (after, group_after, FINAL in the experiment tables)",
    "RECIPE_FIELDS": "recipes (RECIPES in recipes.py)",
    "WS_FIELDS": "a workspace's pipeline file (pipeline.toml at the top of the workspace dir)",
    "WS_STEP_FIELDS": "the steps of a pipeline file ([[step]] tables)",
}

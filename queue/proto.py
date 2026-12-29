#!/usr/bin/env python3
"""Scheduler protocol: names, directory layout, formats, constants, exit codes and fields shared across scripts and machines live only here.
When an on-disk format changes, bump FORMAT and add the rewrite of the old format in taskq self migrate
in the same commit; it runs once in the cutover, where every executor switches bundles together.

Standard library only, no imports of other scheduler files (site_ops.py on executors and bash scripts read it via proto.py sh).
  python3 proto.py sh     assignments for bash (eval "$(python3 proto.py sh)"), names are TQ_<UPPER>
  python3 proto.py json   the whole protocol (JSON)
  python3 proto.py timings  the README's timings table (TIMINGS), with its markers
"""
import json
import os
import re
import sys

VERSION = 2  # included in cross-version command output (status --json, collect --json); fields are add-only, bump only when changed

# ---------------- account layout (independent of project discovery and machine roles) ----------------
BASE_DIR = "~/.taskq"
BASE_PATHS = {name: f"{BASE_DIR}/{name}" for name in (
    "config", "core", "state", "logs", "cache", "tmp", "projects", "plugins", "runtime", "executor", "store", "hub", "agent")}
SETTINGS_FILE = "settings.json"
TASK_TITLES = "task_titles.json"  # optional display names for existing queue entries
HOME_DIR = BASE_PATHS["core"]  # installed scheduler; TASKQ_HOME may name another installation
CONFIG_DIR = BASE_PATHS["config"]
STATE_DIR = BASE_PATHS["state"]  # state local to an account, independent of the hub and executor roots
HUB_DIR = BASE_PATHS["hub"]
HUB_STATE_DIR = HUB_DIR + "/state"
HUB_VIEW = HUB_DIR + "/runtime"  # optional alias on the host for displaying the container database path only
LEGACY_DIRS = {"config": "~/.config/taskq", "core": "~/.local/share/taskq", "state": "~/.local/state/taskq",
               "agent": "~/.local/share/taskq-agent"}
LIVE = CONFIG_DIR + "/live.json"  # hub's live project {repo, origin, t}, shared with the host and file service


def _existing(current, old, marker=None):
    """Choose one whole directory. An empty directory from setup must not hide existing work."""
    new, previous = map(os.path.expanduser, (current, old))
    if os.path.islink(new) or not os.path.isdir(previous):
        return current
    if marker:
        for directory, value in ((new, current), (previous, old)):
            if os.path.isfile(os.path.join(directory, marker)):
                return value
    try:
        with os.scandir(new) as entries:
            if next(entries, None) is not None:
                return current
    except FileNotFoundError:
        pass
    return old


def _site_dir():
    """Keep the machine table, publication journal and notification settings on one mount."""
    old = LEGACY_DIRS["config"]
    current, previous = map(os.path.expanduser, (CONFIG_DIR, old))
    if not os.path.isdir(previous) or os.path.isdir(current) and os.path.samefile(current, previous):
        return CONFIG_DIR

    def configured(directory):
        files = ("machines.py", "specs", HUB_RUN + ".publication.json", LIVE, PUSH_TOPIC, PUSH_TOKEN)
        return any(os.path.lexists(os.path.join(directory, os.path.basename(name))) for name in files)

    if configured(previous):
        if os.path.islink(current) or configured(current):
            raise ValueError(f"conflicting site settings in {current} and {previous}; use one directory for both paths")
        return old
    return _existing(CONFIG_DIR, old)


def path(name, *parts, expand=True):
    """Account path. Keep ~ for shell commands when expand=False. No project config or machine table is needed."""
    base = BASE_PATHS[name]
    if name == "core":
        base = os.environ.get("TASKQ_HOME") or base
    elif name == "config":
        base = _site_dir()
    elif name in LEGACY_DIRS:
        base = _existing(base, LEGACY_DIRS[name], "agent.py" if name == "agent" else None)
    p = os.path.join(base, *parts)
    return os.path.expanduser(p) if expand else p


def hub_state_dir(expand=True):
    """Keep the queue database, locks and hub state together when upgrading an existing installation."""
    p = _existing(HUB_STATE_DIR, LEGACY_DIRS["state"], DB)
    return os.path.expanduser(p) if expand else p


def site_file(filename):
    """Use one account directory independently of project overrides."""
    if filename.startswith(CONFIG_DIR + "/"):
        return path("config", filename.removeprefix(CONFIG_DIR + "/"))
    return os.path.expanduser(filename)


# ---------------- executor root R (the root in the machine table machines.py; relay.py creates it, the bundle's worker uses it) ----------------
ROOT = dict(
    code="code",                 # bundle code/<bundle> (relay_bundle.py, the name is a content hash)
    current="code/current",      # bundle in use (symlink; resolved when a queued job starts)
    queue="queue",               # the executor's task queue (TASKQ_DIR)
    data="data",                 # mounted workspace copies and shared inputs (TASKQ_DATA)
    pkgs="pkgs",                 # env packages <first 2 of sha256>/<sha256>, the hub wheelhouse's layout (sites/envs.py)
    state="state",               # relay bookkeeping
    jobs="state/jobs",           # a resident executor's workers, run as jobs (queue/jobs.py, sites/resident.py)
    envs_ok="state/envs",        # marker that an env is built <env>.ok (sites/envs.py)
    copies="state/copies",
    shared="state/shared",
    quarantine="data/.quarantine",
    inbox="data/.receive",
    data_lock="state/data.lock",  # lock for placing and removing inputs (site_ops.lock)
    deploy_lock="state/deploy.lock",  # lock for pushing bundles (relay.py deploy)
    tmp="tmp",                   # temp files for half-transferred files
    envs="envs",                 # envs built from specs on the executor (sites/envs.py)
    overrides="state/overrides.json",  # the executor's switches from the hub (queue/switches.py site_doc): {"drain": {worker id or "*": {value, until, why, by}}}; consumers/drain.py reads it
    machine="machine",           # this root's machine name, one line (relay.py deploy and self migrate write it); cfg.bundle_root takes it as the mark of a root
    format="state/format",       # this root's on-disk format stamp (FORMAT_FILE under state/, what cfg.state(FORMAT_FILE) gives there)
)
# where the scheduler core sits inside a bundle (relative to the bundle root): queued Slurm jobs and worker commands find the launcher there
BUNDLE_CORE = "scripts/taskq"

JOBS = "jobs"  # the hub's jobs dir in its state dir (transfers, fetches, backups, env builds; queue/jobs.py)
JOB_FILES = dict(meta=".json", pid=".pid", log=".log", stop=".stop", rc=".rc", xfer=".xfer")  # one job's files in a jobs dir: <id><suffix>
JOB_NEXT = ".next"  # a jobs dir's id counter
JOB_LOCK = ".lock"  # a jobs dir's lock (ids, one running job per name)
JOB_STATES = ("running", "done", "failed", "stopped", "lost")  # queue/jobs.py get
MKDIRS = ("code", "queue", "tmp", "state", "data/logs/tasks", "data/logs/workers")  # created when relay.py first makes the root

# ---------------- on-disk format version (taskq self migrate, queue/migrate.py) ----------------
# The on-disk format this code reads and writes. Each place records the format its state is in, one line with the number:
# the hub state dir (<state dir>/FORMAT_FILE) and every executor and store root (ROOT format). Hub passes and workers of
# this code run only where the stamp says exactly FORMAT (common.format_problem).
FORMAT = 10
FORMAT_FILE = "format"
assert ROOT["format"] == ROOT["state"] + "/" + FORMAT_FILE
SNAPSHOTS = "snapshots"  # under the hub state dir: <time>-format<N>/ copies of the hub database and stamp self migrate takes before applying
SNAPSHOT_KEEP = 3        # self migrate keeps this many snapshots (the newest)


TMP = ".tmp"            # suffix of half-written files (exclusive name), renamed when done
LAUNCH_NONCE = 16        # random bytes held only by the task launcher
OUT_GB = 10             # default output allowance in GB for placement and staging (budget.out_gb)


# ---------------- queue dirs (the hub queue and executors use the same layout, taskq.py) ----------------
QUEUE = dict(
    tasks="tasks.jsonl",      # one task per line
    claims="claims",          # claims/<safe key>/info
    skips="skips",
    inputs="inputs",          # missing inputs
    released="released",      # last release: "<time> <worker> <why>" (see RELEASE_WHY)
    failtail="failtail",      # failtail/<safe key>: the end of the part log of the last failure (JSON, FAIL_TAIL_FIELDS)
    stopped="stopped",        # stopped/<safe key>: stopped tasks; running workers check every 5 seconds
    lock="lock",
    usage="usage",            # usage/<safe worker>.json: what each running worker uses (WORKER_USAGE), removed when it ends
)
# a worker's usage/<safe worker>.json, rewritten every WORKER_USAGE_EVERY seconds. worker: its name (a Slurm job id, or the
# resident worker's id); gpus: its CUDA_VISIBLE_DEVICES or null; tasks: the keys holding its slots (starting, running, stopping
# or cleaning); cleaning: those of them whose session outlived its wrapper; sampled: when written; ends: when its
# job ends (null: unknown or never); gpu_util: mean % over its GPUs at the last sample; gpu_used / gpu_total, mem_used / mem_limit:
# MiB; cpu: % of its cpus used by it and its tasks since the previous report; refused: its last claim scan's most common
# refusal, {code (MISFIT), n: tasks}, {} when that scan refused none (null: unknown, the queue could not be scanned or an older
# worker); scanned: when that scan ran; gate: what kept this pass from scanning or claiming (null: it scanned); idle_since:
# when it last ran out of tasks (null while it runs one); stopping_since: when the oldest stop of a run whose session is not yet
# verified clear was requested (null: none, or an older worker); held_since: when a failed check of the new bundle began holding
# it off new claims (null: not held, or an older worker); claiming: whether the worker takes new work now, claiming_why: its gate
# when not (consume.claiming; null: before its first claim round, or an older worker)
# can_replace: accepts a Hub pair. replace_refused: run id whose release would not free enough memory.
# replacing: renewing both claims while the outgoing session exits.
# taskq worker next's reply on stdout (spec.claim_reply / spec.read_claim): one JSON line, read only by the worker of the same bundle
CLAIM_REPLY = ("key", "token", "spec")
WORKER_USAGE = ("worker", "host", "gpus", "tasks", "sampled", "ends", "gpu_util", "gpu_used", "gpu_total", "cpu", "cpus",
                "mem_used", "mem_limit", "refused", "idle_since", "stopping_since", "cleaning", "gate", "scanned",
                "held_since", "claiming", "claiming_why", "can_replace", "replace_refused", "replacing")
# why a worker template cannot claim a task of its device, in the words "<n> staged tasks <words> <worker>": the Hub's match
# (refill.demand) and the worker's claim scan (taskq next) use the same codes
MISFIT = dict(limits="need more memory than one slot of", unproven="need memory not yet proven on", env="need an environment missing on",
              env_version="wait for their pinned environment version on", time="need more time than is left on")
NEXT_REFUSED = "refused: "  # taskq next exiting with nothing to claim while it refused tasks: one stderr line, this then JSON {MISFIT code: tasks}
WORKER_USAGE_EVERY = 60
WORKER_USAGE_FRESH = 300      # an older report (its worker gone without removing it) is not shown
CLAIM_INFO = "info"
LOCK_OWNER = "owner"      # inside the queue lock dir (QUEUE["lock"]): one line host<TAB>pid<TAB>random token (taskq.py Lock)
# fields of claims/<key>/info of a worker's claim (executor queue)
CLAIM_FIELDS = ("worker", "host", "since", "beat", "token", "log")  # log: job name in the part log (next --log-tag; same as worker when absent)
KEPT_FAILURE = "kept_failure"  # in a Hub assignment: failure_id of the failure its release keeps, null: its release clears it; set before a remote removal

# ---------------- state of processes on an executor (TASKQ_ROOT) inside the root (cfg.state; the rest is under state/) ----------------
STATE_IN_ROOT = {"taskq": ROOT["queue"]}  # everything else -> state/

# ---------------- marker files ----------------
MTIME_RES = 10 ** 9  # ns: a file counts as already there when its size matches and its mtime agrees to the whole second (cluster scratch filesystems keep whole seconds); sync/tunnel.py keeps a copy
GPU_PAD_FILES = (".mib", ".ready", ".start")
# GPU pad and worker handshake in this account's private dir (0700): <GPU_PAD_DIR><uid>/<job>{.mib,.ready,.start} (gpu_pad_base)
GPU_PAD_DIR = "/tmp/taskq_gpu_pad_"


def gpu_pad_base(job, uid):
    """Handshake prefix of a job's GPU pad (in this account's private dir GPU_PAD_DIR<uid>)."""
    return f"{GPU_PAD_DIR}{uid}/{job}"


# ---------------- logs ----------------
TASK_LOGS = "logs/tasks"       # under the data dir: part logs <safe key>__<job>_part<part>.log
WORKER_LOGS = "logs/workers"   # workers, Slurm's %x_%j.out
WORKER_GPU_LOG = "worker_{}_gpu.csv"  # in WORKER_LOGS: a GPU worker's nvidia-smi samples (timestamp, index, memory used, memory total, utilization), one line per GPU each minute
LOG_PART = "part"
SEGLOG_CACHE = "logs/seglogs.json"  # under the data dir: what collect last read from each part log (spec.seg_logs), so unchanged logs are not reread
PROGRESS_FILE = "PROGRESS.json"  # in a task's out dir: {"done": n, "total": m}, written by its command (path in TASKQ_PROGRESS)
PROGRESS_CACHE = "logs/progress.json"  # under the data dir: stage identity and (time, done) observations from each PROGRESS_FILE (spec.progress_points)
PROGRESS_KEEP = 6 * 3600  # PROGRESS_CACHE keeps points this recent
DONE_LINE = "DONE"             # done record prefix, followed by an exact timestamp (LOG_DONE)
STALL_LINE = "STALLED"         # legacy part log line recording an automatic stall stop
STALL_WHY = "stalled: no output for {quiet} min (limit {limit} min)"  # how a stall reads in that line and in the failure reason (class stall)

# ---------------- GPU usage records (monitor/gpu_log.sh writes; the pass reads) ----------------
GPU_LOG_SUB = "gpu_usage"        # in this machine's own state dir (cfg.machine_state: its root's state/ when the table gives it a root); override with GPU_LOG_DIR
GPU_LOG_FILE = "gpu_%Y-%m.csv"   # one per month (strftime)
GPU_SAMPLE_GAP = 90             # allow jitter in one-minute idle samples, never bridge a missed minute
GPU_BUSY_SIZE = 8192            # matrix dimension of the idle GPU busy work (gpu_fill)
GPU_LOG_PID = "gpu_log.pid"      # in the GPU log dir: pid of the running gpu_log.sh, locked (flock) while it runs, so a second start exits
# ---------------- pushes to the phone (monitor/push.py; the hub's deployment sets TASKQ_PUSH_URL, TASKQ_PUSH_DETAIL) ----------------
PUSH_URL = "https://ntfy.sh"
PUSH_TOPIC = CONFIG_DIR + "/ntfy_topic"  # file holding the channel name (the name does not go in a repo)
PUSH_TOKEN = CONFIG_DIR + "/ntfy_token"  # file holding an access token, sent as Authorization: Bearer when it exists
# ---------------- boot ----------------
UPTIME = "/proc/uptime"
BOOT_ID = "/proc/sys/kernel/random/boot_id"  # changes at every boot (sync/agent.py keeps a copy for @reboot clock entries, it runs alone)

# ---------------- workspaces (queue/ws.py): each step runs one command in a private copy; only writable mounts return ----------------
WS_FILE = "pipeline.toml"     # the pipeline file at the top of a workspace (schema.PIPELINE_FIELDS)
WS_DIR = ".taskq"             # taskq's own files inside a workspace (reserved for task metadata)
WS_DONE = ".taskq/done"       # <WS_DONE>/<step>: Store only, after validating the published step
WS_SENT = ".taskq/sent.json"  # assignment identity and writable baseline for publication
WS_LOGS = ".taskq/logs"       # in the workspace dir: the steps' part logs, brought back with it
WS_SEP = "@"                  # task key of a step: <workspace dir path without the leading />@<step> (steps count from 1)
WS_COMMANDS = "commands"  # state metadata for directory-free submissions
WS_COPIES = "mounted"  # executor-private step copies, distinct from source data
WS_RECIPE = "ws"              # the recipe of workspace steps (queue/ws.py)
_COPY_ROOT = re.compile(re.escape(WS_COPIES) + r"/(input-)?[0-9a-f]{64}")


def copy_root(rel, *, shared=None):
    """Only whole private copies and versioned shared inputs can be placed or collected."""
    m = isinstance(rel, str) and _COPY_ROOT.fullmatch(rel)
    return bool(m) and (shared is None or bool(m[1]) == shared)


# ---------------- key -> filename ----------------
SAFE = "__"


def site_args(op):
    # A mandatory argument also makes earlier site_ops reject this request before reading stdin.
    if op in ("inventory", "prepare_copy", "send", "queue", "list", "baseline", "publish", "drop", "gc"):
        return [op, f"workspace-{FORMAT}"]
    return [op]


def delivery_proof(site, key, token, inventory):
    if not all(isinstance(v, str) and v for v in (site, key, token, inventory)):
        raise ValueError("missing initial delivery identity")
    return digest(["workspace", site, key, token, inventory])


def result_receipt(token, site, spec, items, links, dirs, *, partial=None, success=None):
    """Bind one exact result listing to its assignment or orphan and, for partials, its failure."""
    fields = [token, site, spec, sorted(items), sorted(links), sorted(dirs)]
    if partial:
        if success is not None:
            raise ValueError("cannot combine progress with a success proof")
        fields.append(partial)
    elif not isinstance(success, str) or not re.fullmatch("[a-f0-9]{64}", success):
        raise ValueError("missing successful execution proof")
    else:
        fields.append(["success", success])
    return digest(fields)


def digest(fields):
    import hashlib
    import json
    encoded = json.dumps(fields, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


PREPARED_RECEIPT = "prepared.json"


def preparation(key, token):
    return digest(["prepared", key, token])


def replacement_path(queue, worker):
    """Ephemeral Hub instruction. Only the named live lease may consume it."""
    return os.path.join(queue, QUEUE["usage"], digest([worker]) + ".replace")


def safe(key):
    """key -> filename (claim records, stops, part logs)."""
    return key.replace("/", SAFE)


def is_part_log(name, safe_key):
    """name is a part log file of the task whose safe() is safe_key, not of one with a longer key (no SAFE after the prefix)."""
    pre = safe_key + SAFE
    return name.startswith(pre) and SAFE not in name[len(pre):]


def part_files(data, safe_key, suffix="*"):
    """Files owned by this exact legacy task-log prefix."""
    import glob
    stem = glob.escape(os.path.join(data, TASK_LOGS, safe_key + SAFE))
    return (p for p in glob.iglob(stem + suffix) if is_part_log(os.path.basename(p), safe_key))


def task_log(key, job, part=1, kind="part"):
    """Path of a part log relative to the data dir."""
    return f"{TASK_LOGS}/{safe(key)}{SAFE}{job}_{kind}{part}.log"


# ---------------- JSON read back over ssh ----------------
JSON_MARK = "@@JSON "  # only the line starting with it is read (spec.json_out / common.json_frame)

# ---------------- time (seconds) ----------------
STALE_BEAT = 20 * 60   # a claim whose heartbeat has not been renewed for this long is stale
FRESH_LOG = 15 * 60    # a part log updated within this long counts as still running (not claimed)
HALF_CLAIM = 5 * 60    # a claim with only a dir and no info is stale after this long
# queue lock dir (taskq.py Lock): its holder touches it every LOCK_KEEP; one untouched this long is taken over, by what is known of
# the holder: dead (no process here, or no owner file) / on another host (liveness unknown) / alive here (its pid may be reused)
LOCK_KEEP = 30
LOCK_DEAD, LOCK_REMOTE, LOCK_MAX = 120, 600, 900
LOCK_WAIT = 0.5        # retry interval while waiting for a lock
BEAT = 5 * 60          # worker heartbeat interval
MIN_LEFT = 3600        # claim only with more than this many seconds remaining in the allocation
STOP_POLL = 5          # a worker looks for stop requests (taskq stop) of its running tasks this often
STOP_WAIT = 20         # then it gives the stopped training this long to exit before SIGKILL, and releases the task
GPU_BUSY_STOP = 5      # how long the idle GPU busy work gets to exit after SIGTERM before SIGKILL
GPU_BUSY_RETRY = 60    # wait before retrying the idle GPU busy work after an unexpected exit
UNREADABLE_WAIT = 10 * 60  # a task whose data disk could not be read is released and not claimed by that worker again for this long
# old bundle cleanup (relay.deploy cleans the root's code/, relay_bundle.prune cleans bundles built on the hub)
CODE_KEEP = 3                # keep the most recent bundles besides the one in use
CODE_KEEP_S = 4 * 86400      # bundles under the root's code/ touched within this long are kept (running workers touch theirs every loop)
CODE_CLAIM_SLACK = 3600      # also keep bundles touched since this long before the earliest claim among tasks still claimed: a task that keeps running after a switch still uses its claim's bundle
# retries: each list holds the waits (seconds) before automatic retry 1, 2, ...; once it is used up the failure needs you.
# A task that failed on an executor keeps its claim there: a failure of a class in RETRY_CLASSES is run again there after each wait
# from the failure; any other class needs you at once (relay.plan)
RETRY_CLASSES = ("killed", "oom")
RETRY_WAITS = (30 * 60, 90 * 60, 270 * 60)  # a failure of a class in RETRY_CLASSES is run again on its executor after each wait
WORKER_WAITS = (0, 30 * 60, 60 * 60)  # a resident worker that failed is started again after each wait (resident.plan)
XFER_WAITS = (0, 0)          # retry waits for a failed transfer of one claim since the last bundle change (relay_flow.History.status)
META_TIMEOUT = 10 * 60       # a staging's file lists, checks and small writes (prepare_copy, no bulk data) may take this long plus
                             # META_PER_FILE per input file, at most META_MAX; then they fail and the staging is retried (only the push of
                             # the data itself may take days; its tunnel, sync/tunnel.py, stops after an hour without progress)
META_PER_FILE = 0.05         # seconds added to META_TIMEOUT per input file
META_MAX = 2 * 3600          # the most META_TIMEOUT grows to
MOVE_TIMEOUT = 3 * 86400     # max run time for one data push, fetch or backup (the tunnel stops after STALL seconds without progress)
STAGE_HOLD = 3600            # a staging (or cleanup) holding an executor's staging lock this long is reported (site:<machine>:stagelock) until it lets go
STAGE_POLL = 30              # a staging waiting for that lock asks this often whether the hub queue still wants its task (stopped or removed: it gives up)
RETRY_KEEP = 3 * 86400       # automatic retries further apart than this count from zero again
DRAIN_FAILS = 3              # this many different tasks failing on one executor within DRAIN_WINDOW (counted since its drain last
                             # changed; steps of one pipeline count once, classes in DRAIN_SKIP not at all)
                             # drain it (soft) with the reason and a pushed problem, until taskq drain <machine> --clear
DRAIN_WINDOW = 3600          # the window of DRAIN_FAILS
DRAIN_SKIP = ("stall", "oom")  # failure classes that lie in the task rather than the machine: not counted towards DRAIN_FAILS
STRANDED_WAIT = 6 * 3600     # after this wait without a usable worker, relay.stranded returns an idle task with no progress
                             # to the hub queue or reports a problem for a task with progress
DRAIN_BY = "relay"           # the switch's by for an automatic drain
WINDOW_BY = "window"         # the switch's by for a drain outside a worker's window (WORKER_FIELDS window)
PAUSE_BY = "pause"           # the by of the whole-machine hard drain a pause gives its executor (switches.site_doc); it has no local end
PAUSE_WAIT = 3600            # a pause still winding down after this long is a problem (site:<machine>:pausing) naming what it waits for
JOB_CANCELS = 3              # this many worker jobs of an executor in a row cancelled by someone else before they started raise
                             # site:<machine>:jobs, until one of its worker jobs starts
JOB_CUTS = 3                 # a task whose run was ended this many times by its worker job's end (cancelled by someone else, preemption)
                             # is stopped in the hub queue (site:<machine>:cut:<key>; taskq resume <key>); a time limit counts only with
                             # confirmed timing on the longest allocation; one full run (JOB_LIMIT_FULL) can stop the task at once
JOB_LIMIT_FULL = 0.9         # a run cut by its job's time limit had the job when it held it for at least this share of the job's run
                             # time; one taken later in the job says nothing about fitting into a whole job
JOB_END_WAIT = 24 * 3600     # a worker job gone from the scheduler's list whose end state cannot be read yet is asked again each pass for this long
JOB_CUT_WHY = "its worker jobs kept ending under it"  # the stop record JOB_CUTS writes (taskq status shows it)
JOB_LIMIT_WHY = "its run cannot finish within the worker job's time limit and has no checkpoint"  # the same, for a time limit
# failure classes from the failure record: the end of the part log and the reason (first match wins; none: "error")
FAIL_CLASSES = (("oom", r"out of memory|OutOfMemoryError|CUDA error: out of memory|MemoryError|oom-kill|Cannot allocate memory"),
                ("stall", r"(?m)^(?:" + STALL_LINE + r" |" + STALL_WHY.split("{")[0] + ")"),
                ("missing", r"No such file or directory|FileNotFoundError|does not exist"),
                ("killed", r"\bKilled\b|SIGKILL|SIGTERM|signal 9|DUE TO TIME LIMIT|CANCELLED"))


def fail_class(tail):
    """A failure record (failtail: lines, why) -> the first class in FAIL_CLASSES its text matches, else "error"."""
    import re
    t = tail or {}
    text = "\n".join(list(t.get("lines") or []) + [t.get("why") or ""])
    return next((c for c, rx in FAIL_CLASSES if re.search(rx, text)), "error")
# hub side
SITE_FRESH = 2 * 3600        # executor state recorded by relay counts as current for this long; a machine with claimed tasks unreadable this long is reported
FETCH_LATE = 3600            # a fetch that succeeded this long ago while the hub still does not see the task done is reported
SITE_STATUS_TIMEOUT = 90     # reading an executor's status: skip it this pass when its storage hangs this long
SPEC_MAX = 120 * 1024        # bytes: most a sent spec holds (workers pass it on stdin; it still fits in one command-line argument, Linux allows 128 KB, for run_task.sh --spec <JSON> by hand)
PASS_SLOW = 10 * 60          # a pass longer than this is reported: events waited behind it
PASS_MAX = 30 * 60           # hub run kills a pass still running after this long
AGENT_REVIVE = 5 * 60        # an agent silent this long is restarted by the next pass
AGENT_DOWN = 30 * 60         # an agent silent this long is reported
AGENT_STALE = 2 * 60         # a machine whose agent has not called for this long is unreachable: xssh exits 255 at once
AGENT_SKEW = 300             # an agent's signed request may differ from the hub's clock by this much (sync/agent_box.py)
AGENT_CATCHUP = 10 * 60      # clock entries missed while the agent was down still run, once each, when due this recently (sync/agent.py keeps a copy)
HUB_STEP = 60                # hub run's own step (taskq site setup when needed, its clock, the file server, hub-run.json) runs this often
HUB_LATE = 3 * HUB_STEP      # taskq hub run --check (the container's health check) fails when the last step is older than this
JOB_KEEP = 24 * 3600         # an ended job is pruned this long after it ended, unless it is the newest of its name and failed
EVENTS_BACK = 24 * 3600      # taskq events without --since, -n or --key reaches back this far
DEBOUNCE = 3                 # merge background wakes for this long (commands and manual pokes skip this wait)
PASS_GAP = 20                # minimum gap after a busy lock or before a background pass
CRASH_BACKOFF = (60, 30 * 60)  # a pass that failed is tried again after the first wait, doubled each time up to the second
PASS_EVERY = 5 * 60          # hub run starts a pass this long after the last one started, whether or not anything woke it
PLAN_FRESH = PASS_MAX + PASS_EVERY  # a pass decision older than this explains nothing and drives no advice or forecast; taskq show and the console give only its time
PROGRESS_EVERY = 25          # seconds between lightweight reads of active executors
PROGRESS_GAP = 3             # coalesce Agent changes and leave room for scheduling
SITE_PROGRESS_TIMEOUT = 10   # budget for one read of an executor's active assignments
GIT_EVERY = 5 * 60           # hub run checks the core's and the project's origin for new commits this often
GIT_ALERT = 2 * 3600         # hub run reports failing origin checks once they have failed this long
HOUSEKEEP_EVERY = 24 * 3600  # daily upkeep: drop input file lists no record names, delete finished intents (`intents.prune`), compact the hub database, prune bundles
BACKUP_EVERY = 24 * 3600     # a backup machine's backup_paths are copied there again this long after the last copy started
HEARTBEAT_EVERY = 10 * 60    # TASKQ_HEARTBEAT is fetched this often while hub run is healthy
ETA_EVERY = 30 * 60          # hub run predicts when each Slurm executor's queued jobs start (taskq site eta) this often
ETA_TIMEOUT = 10 * 60        # a prediction run taking longer is stopped
ETA_KEEP = 2 * ETA_EVERY     # an older prediction is not shown
PROBLEM_KEEP = 24 * 3600     # a problem that went away is remembered this long: back within it, it is listed again but not pushed
                             # again (unless it got worse); back later it is a new problem (pushed again)
PROBLEM_GONE_PASSES = 2      # a problem is gone once this many passes in a row did not find it; until then it stays listed as it was


# the time constants the READMEs refer to by name; their values are in the README's timings table (python3 proto.py timings)
TIMINGS = ("DEBOUNCE", "PASS_GAP", "PASS_EVERY", "PASS_SLOW", "PASS_MAX", "CRASH_BACKOFF", "AGENT_REVIVE", "AGENT_DOWN",
           "PROGRESS_EVERY", "PROGRESS_GAP", "SITE_PROGRESS_TIMEOUT", "GIT_EVERY", "GIT_ALERT", "HOUSEKEEP_EVERY", "BACKUP_EVERY", "HEARTBEAT_EVERY", "ETA_EVERY", "ETA_TIMEOUT", "ETA_KEEP", "RETRY_WAITS",
           "WORKER_WAITS", "XFER_WAITS", "RETRY_KEEP", "DRAIN_FAILS", "DRAIN_WINDOW", "STRANDED_WAIT", "BEAT", "MIN_LEFT", "STALE_BEAT", "FRESH_LOG", "SITE_FRESH", "FETCH_LATE", "PROGRESS_KEEP", "AGENT_SKEW",
           "API_CACHE", "API_LIVE", "API_TIMEOUT", "API_WAIT", "API_STALE", "GIT_WAIT",
           "STOP_POLL", "STOP_WAIT", "UNREADABLE_WAIT", "AGENT_STALE", "AGENT_CATCHUP", "HUB_STEP", "HUB_LATE",
           "JOB_KEEP", "EVENTS_BACK", "INTENT_KEEP", "SUMMARY_WINDOW", "SUMMARY_RUNS", "SUMMARY_PACE")
TIMINGS += ("PAUSE_WAIT", "META_TIMEOUT", "META_MAX", "STAGE_HOLD", "STAGE_POLL", "JOB_CANCELS", "JOB_CUTS", "JOB_END_WAIT", "PLAN_FRESH")
COUNTS = ("DRAIN_FAILS", "JOB_CANCELS", "JOB_CUTS")  # in TIMINGS but counts, not seconds


def span(sec):
    """Seconds for people: 30 -> "30 s", 600 -> "10 min", 7200 -> "2 h", 604800 -> "7 d"."""
    sec = int(sec)
    if sec >= 2 * 86400 and sec % 86400 == 0:
        return f"{sec // 86400} d"
    if sec >= 3600 and sec % 3600 == 0:
        return f"{sec // 3600} h"
    if sec >= 60 and sec % 60 == 0:
        return f"{sec // 60} min"
    return f"{sec} s"


def timings_markdown():
    """The README's timings table: each TIMINGS constant, its value and its comment in this file."""
    import re
    src = open(__file__, encoding="utf-8").read()
    rows = ["| constant | value | what |", "|---|---|---|"]
    for k in TIMINGS:
        m = re.search(rf"^{k} = [^#\n]*#\s*(.*)((?:\n[ ]+#.*)*)", src, re.M)
        text = (m.group(1) + " " + " ".join(ln.strip().lstrip("#").strip() for ln in m.group(2).splitlines() if ln.strip())).strip()
        v = globals()[k]
        val = str(v) if k in COUNTS else ", ".join(span(x) for x in v) if isinstance(v, tuple) else span(v)
        rows.append(f"| `{k}` | {val} | {text.replace('|', chr(92) + '|')} |")
    return "\n".join(rows)


def seconds(x):
    """A duration, 90 or 90s, 30m, 6h, 2d -> seconds (float); ValueError when it is not one (the one parser for durations)."""
    import re
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([smhd]?)", str(x).strip())
    if not m:
        raise ValueError(f"not a duration: {x} (90s, 30m, 6h, 2d)")
    value = float(m.group(1)) * dict(s=1, m=60, h=3600, d=86400)[m.group(2) or "s"]
    if value >= float("inf"):
        raise ValueError("duration is too long to represent")
    return value


def hours(sec):
    """A duration for people: 10800 -> "3 hours"."""
    h = sec / 3600
    return f"{h:g} hour{'' if h == 1 else 's'}"


def inline_credential(argv):
    return any(arg.startswith("--token=") or arg == "--token" and
               (i+1 == len(argv) or argv[i+1] != "-" or argv.count(arg) != 1) for i, arg in enumerate(argv))


def valid_stamp(value):
    """Queue admissions and staging times are positive, finite seconds. JSON booleans are not times."""
    return type(value) in (int, float) and 0 < value < float("inf")


def same_stamp(actual, expected):
    return valid_stamp(actual) and valid_stamp(expected) and actual == expected


def attempt(tail):
    """The executor's own name for one failed attempt: (job, exact executor time); None unless both are well-formed."""
    if not isinstance(tail, dict):
        return None
    job, at = tail.get("job"), tail.get("occurred")
    return (job, float(at)) if isinstance(job, str) and job.strip() and valid_stamp(at) else None


def failure_id(tail, machine=None):
    """The one identity of an executor failure: (executor, job, exact executor time); None when any part is missing or malformed.
    machine: the executor the record was just read from; without it the record (a Hub copy) must name its executor."""
    a = attempt(tail)
    m = tail.get("machine") if a and machine is None else machine
    return (m, *a) if a is not None and isinstance(m, str) and m else None


def rank(nice, progress, order):
    """The one priority order, the executor's taskq next and the hub's scheduling alike: lower nice first, then progress
    first, then queue order. Displacement reads it backwards."""
    return nice, not progress, order


def plan_fresh(placement, now):
    """A pass decision (with its time) still explains the task at now (PLAN_FRESH)."""
    t = (placement or {}).get("time")
    return type(t) in (int, float) and now - t < PLAN_FRESH


def same_submission(row, added):
    """Callers select by key first. Only the exact entry time in that queue identifies the submission."""
    return isinstance(row, dict) and same_stamp(row.get("added"), added)


def owns_lease(claim, holder, token):
    """The exact lease: its holder (the assigned site, else the worker) and the token its claim or assignment printed."""
    return (isinstance(claim, dict) and isinstance(token, str) and bool(token) and bool(holder)
            and str(claim.get("assigned") or claim.get("worker")) == str(holder) and claim.get("token") == token)


def owns_assignment(claim, site, token):
    """Check the Hub's claim record under the task key before changing an assignment."""
    return owns_lease(claim, site, token) and bool(claim.get("assigned"))


def same_claim(row, token):
    """Within one executor and key, two missing tokens never prove assignment ownership."""
    return isinstance(row, dict) and isinstance(token, str) and bool(token) and row.get("claim_token") == token


def known_local_claim(info):
    """An incomplete lease blocks a takeover but is not evidence of a running worker."""
    beat = (info or {}).get("beat")
    return bool((info or {}).get("worker") and valid_stamp(beat))


def worker_holds(a, now):
    """Use the executor's decision, including an incomplete claim protecting a finished copy."""
    if "worker_held" in a:
        return a["worker_held"]
    return bool(a.get("worker")) and claim_alive(a, None, now, a.get("task_log_age"))


# ---------------- done rule (the only one: executors, the store, the hub and every tool use it) ----------------
def done_items(done):
    """A step's done field (a string or a list of "a|b" strings) -> [[alternative, ...], ...]."""
    return [str(d).split("|") for d in ([done] if isinstance(done, str) else done or [])]


def done_missing(items, exists):
    """Items (from done_items) with no alternative present, written back as "a|b"; exists(alternative) -> bool is supplied by
    the caller (local files under out, a listing fetched from another machine, ...). Done means this is empty."""
    return ["|".join(alts) for alts in items if not any(exists(a) for a in alts)]


def claim_alive(info, made, now, log_age=None, stale=None, fresh=None, half=None):
    """Is a claim in an executor queue still alive (shared by taskq.py and the hub reading it through relay_remote.py)?
    info: contents of claims/<key>/info (None when unreadable); made: dir mtime; log_age: seconds since the part log last changed.
    stale, fresh, half: override STALE_BEAT, FRESH_LOG, HALF_CLAIM (taskq.py tests change them through env vars)."""
    if info is None:
        return now - made <= (HALF_CLAIM if half is None else half)
    if info.get("assigned"):
        return True
    if now - (info.get("beat") or 0) < (STALE_BEAT if stale is None else stale):
        return True
    return log_age is not None and log_age < (FRESH_LOG if fresh is None else fresh)


# ---------------- task states (taskq.py state(), local_status state) ----------------
STATES = dict(
    free="claimable",
    claimed="claimed (or assigned to an executor)",
    busy="unclaimed, but its training log changed within 15 minutes",
    stale="claim expired",
    failed="failed (its failure record waits for the hub: retried after a wait, or it needs you)",
    input="missing inputs",
    stopped="stopped",
    bad="spec cannot be parsed",
    done="done",
)
S_FREE, S_CLAIMED, S_BUSY, S_STALE = "free", "claimed", "busy", "stale"
# Derived display states, excluded from the executor queue protocol.
S_STOPPING, S_UNOBSERVED = "stopping", "unobserved"
S_FAILED, S_INPUT, S_STOPPED, S_BAD, S_DONE = "failed", "input", "stopped", "bad", "done"
assert {S_FREE, S_CLAIMED, S_BUSY, S_STALE, S_FAILED, S_INPUT, S_STOPPED, S_BAD, S_DONE} == set(STATES)
UNCLAIMED = (S_FREE, S_STALE)  # unclaimed and claimable
RESTING = UNCLAIMED + (S_INPUT, S_STOPPED)  # states an idle hold or idle removal may confirm (no worker holds the copy)
TERMINAL = (S_DONE, S_STOPPED, S_BAD)  # no worker may start it
READY_HOLD = "waiting-for-ready-capacity"  # executor-only stop preserving a released task's progress


ADVANCE = "successor"
STOP_HOLD = "capacity"
STOP_CUT = "interruption"


def stop_record(source, stamp, why):
    """Public operation reference. Never expose the intent owner or a claim credential."""
    import secrets
    return f"{source}/{secrets.token_hex(12)} {stamp} {why}".rstrip()


def stop_source(record):
    head = (record or "").partition(" ")[0]
    kind, _, ref = head.partition("/")
    return kind if re.fullmatch("[0-9a-f]{24}", ref) else None


def ready_held(stopped):
    return stop_source(stopped) == STOP_HOLD


def stop_text(record):
    return record.partition(" ")[2] if stop_source(record) else record


# ---------------- exit codes ----------------
EXIT = dict(
    # taskq.py
    next_ok=0, nothing=10, wait=11, paused=12, lost=13,  # next / beat --strict; 12 also: data dir unreadable, or on-disk format not this code's
    refused=3, gone=4,                                   # removal refused or task key not found
    no_queue=2,                                          # not on the hub and no local queue
    spec_refused=2,                                      # add: a spec it cannot read (executor verify: lines VERIFY_REFUSED); submit: a workspace it cannot queue
    ws_done=6,                                           # submit: every step of the workspace is done (refused: one of its steps is in the hub queue)
    # run_task.sh
    run_done=0, run_failed=1, run_bad=2, run_not_done=3, run_missing=4, run_unreadable=5, run_term=143,
    # spec.py done
    done_yes=0, done_no=1, done_bad=2, done_unreadable=5,
    # taskq internal pass: another pass holds the pass lock (taskq hub run tries again shortly)
    pass_busy=76,
    # relay_remote.op: the bundle in use on that machine has no such script or operation (older bundle)
    old_bundle=66,
    # taskq hub get (monitor/hubapi.py): API_ERRORS bad_request, not_found, failed
    api_bad=2, api_none=4, api_read=5,
    # common.run: timeout, failed to start
    timeout=124,
    # queue/jobs.py: start could not start the command; start found a job of that name running; stop found nothing to act on
    job_failed=1, job_busy=3, job_none=4,
)

VERIFY_REFUSED = "cannot verify: "  # executor verify: followed by "<key>: <why>" for each unconfirmed step

# ---------------- field tables ----------------
# third item of released/<key>: why it was released (taskq.py records it from release's arguments; worker calls do not change)
RELEASE_WHY = dict(back="back",        # normal release: stopped, time limit, stalled, not training this round
                   failed="failed",    # release --failed
                   skip="skip",        # release --skip: this machine cannot run it
                   missing="missing")  # missing: missing inputs
# Source of both the frozen status field lists and taskq status --json --help descriptions.
STATUS_DOC = (
    ("taskq status --json: the hub queue", dict(
        enabled="the hub queue's master switch is on (tasks are sent out); always true for an executor's queue",
        tasks="one entry per task, fields below",
        recent_failures=f"tasks whose failure was recorded in the last {hours(DRAIN_WINDOW)}",
        paused="claiming is refused (the on-disk state is not in this code's format)",
        recent_skips="{executor: how many tasks it released as unable to run in the last 24 h}")),
    ("each task", dict(
        order="position it was added in", nice="priority, lower runs first", key="task id", exp="optional task metadata",
        recipe="recipe name", params="recipe parameters", spec="the resolved spec (null when it cannot be resolved)",
        added="when it entered this queue (seconds)",
        state="free | claimed | stale (claim expired) | busy (its part log moves outside the queue) | input (missing inputs) | stopped | failed | done | bad (spec or control unreadable)",
        note="state in words: who holds it, why it stopped, what is missing", worker="claiming job (null for a Hub assignment)", host="host of that job",
        since="claimed at (seconds)", assigned="executor it is assigned to (claimed by the hub for an executor)",
        input_since="missing inputs recorded at (seconds)", beat="last heartbeat (seconds)", log_age="seconds since its part log changed",
        task_log_age="seconds since the claiming job's own log changed", out_age="seconds since its output dir changed (claimed tasks)",
        failures="1 while its failure record is there (failed, or on the hub: failed on its executor), else 0", skipped_by="executors that released it as unable to run it (taskq retry clears it)",
        progress="half-done somewhere (has epochs or a checkpoint)", fail_tail="the last failure's log tail, or null",
        retry_at="{executor: when (seconds) the hub runs it again there after its failure}; empty: not retried automatically, it needs you (taskq retry)",
        stall="Reserved for older status readers. Always null.")),
)

_STATUS_QUEUE, _STATUS_ROW = (dict(fields) for _, fields in STATUS_DOC)
STATUS_TOP = tuple(_STATUS_QUEUE)
# File queue layout is independent of help text and status field ordering.
TASK_FIELDS = ("order", "nice", "key", "exp", "recipe", "params", "spec", "added")
STATUS_FIELDS = ("spec", *(k for k in _STATUS_ROW if k not in TASK_FIELDS))


COLLECT_FIELDS = ("key", "out", "done", "log", "progress", "info", "metrics", "trained", "ws")  # spec fields spec.collect wants
COLLECT_TOP = ("tasks", "seglogs", "stuck", "errors")  # result of spec.collect
COLLECT_TASK = ("runs", "final", "metrics", "debug")  # per task
SEGLOG_FIELDS = ("name", "first", "trained")
LOG_HEAD_CODE = r"code (\S+?),"  # how the code commit appears in the first part log line (run_task.sh writes; regex)

# cli_json.py (taskq machines show): values the core computes from the machine table
MSHOW_VERSION = 2  # machine configuration, independent of worker status and collection
MSHOW_TOP = ("version", "hub", "machines", "specs")
MSHOW_MACHINE = ("name", "label", "scheduler", "roles", "executor", "paused", "kinds", "workers", "worker_cmds", "root",
                 "root_q", "manual_envs", "activate")
# workers: mtab.workers list; worker_cmds: {worker id: command that starts it} (resident executors);
# paused: why nothing new starts there for a pause (pausing, paused, or Hub switches that cannot be read), null
# otherwise (the pause's state: taskq switches --json); manual_envs: envs usable without a built marker
MSHOW_SPEC = ("hash", "base", "torch", "error")  # torch: {variant: index_url}; error: why the description is unreadable, null when fine


# taskq status --inventory: live diagnostic facts, separate from the Hub task document
INVENTORY_TOP = ("version", "now", "hub", "data", "queue", "sources", "machines", "tasks", "code")
INVENTORY_TASK = ("key", "added", "copy", "parts", "commits")
INVENTORY_MACHINE = ("name", "label", "scheduler", "ok", "why", "gpus", "jobs")  # gpus: [{gpu, uuid, util, mem, apps: [{pid, mem, args}]}]; jobs: queue/jobs.py dicts (the hub's own, a resident executor's workers), null when the machine was not read
# taskq wait (monitor/wait.py): --until name -> the task words (TASK_WORDS keys) that count as reached; a task in another settled word
# ends the wait early; exit codes, first that applies: timeout, gone (a key not known, or removed from the queue without results), other, reached
ACTIVE_WORDS = ("running", "overdue")
WAIT_UNTIL = dict(running=(*ACTIVE_WORDS, "back", "done"), done=("done",), failed=("failed", "bad"),
                  settled=("done", "failed", "bad", "stopped", "cancelled"))
WAIT_SETTLED = WAIT_UNTIL["settled"]
WAIT_EXIT = dict(reached=0, other=1, usage=2, gone=4, unreadable=5, timeout=124)
WAIT_POLL = (60, 600)  # first interval, cap (doubles each time)
WAIT_TIMEOUT = 24 * 3600

INVENTORY_COPY = ("source", "final", "epochs", "runs", "metrics", "debug")
INVENTORY_PART = ("name", "job", "part", "machine", "trained", "commit")  # part log: job, part number, machine, at least one round done, code commit
PROBLEM_FIELDS = ("id", "msg", "level", "kind", "first", "active", "notified", "plain", "type",  # kind: event | state; plain: push text in plain words (plain.problem); type: alert_type(id)
                    "cause", "push", "members")  # cause: alert_cause (pushed as one line); push: this problem is pushed at all; members: problems with the same cause
SUMMARY_WINDOW = 24 * 3600  # taskq status (monitor/summary.py): "due in the next" / "last" window
SUMMARY_OVERDUE = 3600  # a running task this far past its estimated finish is listed under "Needs you"
SUMMARY_RUNS = 30 * 24 * 3600  # finish estimate (taskq status, the overview): a step's typical run time is the median of its runs that ended done within this
SUMMARY_PACE = 7 * 24 * 3600  # finish estimate: the pace is the running task-hours per day within this
SUMMARY_DIRS = 12  # most rows workspace steps take in taskq status's Progress (queue/taskstate.py dir_rows: the biggest is split first)
# Task status codes in display order. Text output and overview v2 render their labels.
TASK_WORDS = dict(overdue="overdue", running="running", sending="being sent", ready="ready",
                  back="done, coming back", pending="pending", dependencies="waiting for dependencies",
                  failed="failed", missing="missing inputs", stopping="stopping",
                  stopped="stopped", bad="spec unreadable", done="done", cancelled="cancelled", unobserved="current state unavailable")
# Main states (queue/taskstate.py classify), in display order: code -> (text, the words that have it). A waiting task whose
# same-claim Hub send or fetch job is running is transferring instead; stopping and unobserved have no main of their own.
TASK_MAINS = dict(running=("running", ACTIVE_WORDS), transferring=("transferring", ()),
                  waiting=("waiting", ("pending", "dependencies", "ready", "sending", "back")),
                  failed=("failed", ("failed", "missing", "bad")), stopped=("stopped", ("stopped",)), done=("done", ("done",)),
                  cancelled=("cancelled", ("cancelled",)))
TASK_MAIN = {w: m for m, (_, words) in TASK_MAINS.items() for w in words}
TASK_BLOCKED = ("missing", "bad")  # failed main, but a fault the user clears (inputs, spec), not an execution failure
TRANSFER_STEPS = dict(stage="relay_stage", fetch="relay_fetch")  # Hub job step of each transfer verb (relay_flow.Transfer.step)
TASK_TRANSFERS = {TRANSFER_STEPS["stage"]: "send", TRANSFER_STEPS["fetch"]: "fetch"}  # Hub job step -> direction a transferring task shows
# control operation under way, shown over the main of the last evidence: stopping (a stop not yet in effect), cancelling (taskq rm
# of a task in use), moving (taskq move)
TASK_CONTROLS = dict(stopping="stopping", cancelling="being removed", moving="being moved")
# cause: why a task has no trustworthy current phase (unobserved) or how a waiting one comes back (back)
TASK_CAUSES = dict(results="the executor finished; results come back", partial="a stopped task's progress comes back",
                   publication="done; results not yet published", stale="no fresh executor list",
                   unmatched="the executor list holds another claim for this task", claim="the executor list does not hold this claim",
                   unconfirmed="the executor could not confirm its state", unknown="the hub state cannot be read")
# removal from the Hub queue closes the submission with one last progress sample (queue/events.py close; data: word, why,
# closed=True; state NULL, so it is no completion and no observed time): done for a finished one whose last sample was not done,
# cancelled for an unfinished one a user removed with taskq rm
CANCELLED = "cancelled"
CLOSE_WHY = dict(done="finished; removed from the queue before its completion was sampled", cancelled="removed with taskq rm")
ENDED = ("done", CANCELLED)  # the words that end a submission's history
HISTORY_CANCELLED = 50  # the Hub history document lists this many latest cancellations
TOTAL_INFO = "num_epochs"  # key in INFO for "total rounds" (used when runs have no total; overview total, progress, eta)

# ---------------- alerts (problem ids in health.py; plain.py explains them by kind) ----------------
REBOOT_RESIDENT = (f"; its workers start again when there is work for them, and the tasks they were running are claimed again once "
                   f"their claims go stale ({STALE_BEAT // 60} minutes without a heartbeat)")  # boot alert of a resident executor, after "<machine> rebooted at <time>"
# id = kind:<args>…, args joined with ":" in the order below; a problem with the same id is pushed once
ALERTS = dict(
    down=("machine",), unread=("machine",), readerr=("machine",), logindex=("machine",), collect=("machine",), code=("machine",), taskq=("machine",),
    tqoff=("machine",), tqblocked=("key",), tqroom=("key",),
    disk=("machine",), gpulog=("machine",), boot=("machine", "boot_id"),
    site=("machine", "sub", "key"), topup=("machine", "qos", "kind"), advance=("step", "who"),
    relaystage=("key",), relayfetch=("key",), relay=("machine",), feed=("sub", "machine"),
    relayadd=("machine", "op", "key"),
    relaytask=("key",),
    health=("sub", "machine"),  # scheduling itself (slow: the last pass took longer than PASS_SLOW; git: the hub's origin checks fail)
    revive=("sub",),  # restarting agents that stopped calling (AUTO["revive"]) failed
    db=("machine",),  # the hub database cannot be written
    agent=("machine",),  # a machine's resident agent has not called the hub, two agents of one machine take turns calling it, or the file
    # service the agents call is not answering (sync/agent_box.py)
    web=("machine",),  # the hub's ui_proxy could not be handed to the file service (sync/web.py record)
    intent=("id",),  # taskq rm / move failed or gave up this pass, or its step raised (queue/intents.py)
    backup=("sub", "machine"),  # copying backup_paths to a backup machine failed (failed), could not be started (start), or its step raised (error)
    ws=("sub", "key"),  # a workspace's next step was not queued (pipeline: its pipeline file or dir is not right now; held: its predecessor's copy or results still protect it; add: adding failed; error: the step raised)
)

# how each alert type is pushed (health.update; a type not listed: pushed, its own cause). push=False: only listed by taskq problems
# (a problem's data push overrides it: alert_push).
# cause: a template over the id's parts (named as in ALERTS) and the problem's data; problems with the same cause go out as one
# line, pushed again only when their number doubles or their level rises (a cause whose problems are all gone starts over);
# a template whose fields are missing falls back to the id
ALERT_RULES = dict(
    posted=dict(push=False),
    tqroom=dict(cause="tqroom:{places}"),
    tqblocked=dict(cause="tqblocked:{places}"),
    relaytask=dict(cause="relaytask:{error}"),
    relayfetch=dict(cause="relayfetch:{machine}:{step}"),
    relaystage=dict(cause="relaystage:{machine}:{step}"),
    relayadd=dict(cause="relayadd:{machine}:{op}"),
    site=dict(cause="site:{machine}:{sub}"),
    advance=dict(cause="advance:{step}"),
)


ALERT_RANK = {"info": 0, "normal": 1, "urgent": 2}


def alert_order(pid, level, first):
    """The stable representative for both notification and status."""
    return -ALERT_RANK.get(level, 1), str(first or "9999"), pid

def alert_id(kind, *args):
    """A problem's id: its type (a key of ALERTS, such as posted or site), then its parts, joined by ':'."""
    return ":".join([kind] + [str(a) for a in args if a not in (None, "")])


def alert_type(pid):
    """A problem id -> its type (the first part, alert_id's kind): the only way to tell problems apart by what they are about.
    A problem's kind field says something else: event (happened once) or state (lasts until solved)."""
    return str(pid).split(":", 1)[0]


def alert_parts(pid):
    """A problem id -> {part name: value}, named as in ALERTS (the last part keeps any further ':')."""
    kind, _, rest = str(pid).partition(":")
    names = ALERTS.get(kind, ())
    return dict(zip(names, rest.split(":", len(names) - 1))) if names and rest else {}


def alert_cause(pid, data=None):
    """A problem -> its cause (ALERT_RULES); the id itself when its type has no template or the template's fields are missing."""
    t = ALERT_RULES.get(alert_type(pid), {}).get("cause")
    if not t:
        return str(pid)
    f = {k: ",".join(sorted(map(str, v))) if isinstance(v, (list, tuple, set)) else v for k, v in (data or {}).items()}
    try:
        return t.format(**{**f, **alert_parts(pid)})
    except (KeyError, IndexError, ValueError):
        return str(pid)


def alert_push(pid, data=None):
    """Whether this problem is pushed at all: its data's push when set (taskq problems post --push), else its type's ALERT_RULES push."""
    if (data or {}).get("push") is not None:
        return bool(data["push"])
    return ALERT_RULES.get(alert_type(pid), {}).get("push", True)


# a problem's value: message text (str), or dict(msg=text, data={…}, after=minutes before reporting, level="info" (recorded, not
# pushed, not under "Needs you") / "urgent") (plain.py reads data, never parses text)
def alert(msg, after=0, level=None, **data):
    v = dict(msg=msg, data=data) if data else {"msg": msg}
    if after:
        v["after"] = after
    if level:
        v["level"] = level
    return v if len(v) > 1 else msg


# ---------------- env vars (TASKQ_*, and a few other names below): who sets them, what they mean; kind = run (set in production) / test (tests only; thresholds keep their defaults in production) ----------------
ENV = dict(
    TASKQ_REPLACE=("run", "digest of the Hub replacement request to revalidate under the executor queue lock during worker next"),
    TASKQ_AGENT_STALE=("test", "seconds without a call from a machine's agent before xssh treats it as unreachable (default AGENT_STALE; sync/agent_box.py)"),
    TASKQ_AGENT_GONE=("test", "seconds a caller's .alive may go stale before the agent stops its command (default 30)"),
    TASKQ_AGENT_CLAIM=("test", "seconds a command may wait for the agent to pick it up (default 60)"),
    TASKQ_AGENT_WAIT=("test", "seconds one long poll of the agent may hang on the hub (default 25; sync/agent.py)"),
    TASKQ_AGENT_ALIVE=("test", "seconds between the agent's reports of running commands (default 10)"),
    TASKQ_AGENT_HOME=("test", "home dir of the agent's files instead of ~ (tests only)"),
    TASKQ_AGENT_CODE=("test", "the agent.py the hub serves instead of sync/agent.py (tests only)"),
    TASKQ_AGENT_URL=("test", "the hub address taskq site agent install gives the agent instead of the store's transfer (tests only)"),
    TASKQ_SSH=("test", "the SSH executable used for direct and bootstrap connections (defaults to ssh)"),
    TASKQ_DATA=("run", "this process's data dir (run_task.sh, worker_start.sh set it from cfg.data_dir for the task's command); when unset cfg.data_dir derives it from TASKQ_ROOT or the store's data"),
    TASKQ_ROOT=("run", "process on an executor: this machine's root (set by resident worker commands, Slurm job submission, relay_remote.prefix); queue, state and data dir derive from it (cfg.state, cfg.data_dir)"),
    TASKQ_DIR=("test", "queue dir (tests only); when unset cfg.state('taskq'); when set the on-disk format stamp is not checked (common.format_problem)"),
    TASKQ_QSTORE=("test", "db / files: keep the hub queue in the hub database or in the queue dir whatever qstore.hub_db() would pick (tests only)"),
    TASKQ_CONFIG=("run", "config dir (machines.py, specs/); when unset the project's .taskq.toml config, else CONFIG_DIR (cfg.py)"),
    TASKQ_PLUGINS=("run", "plugin dirs, several separated by :; defaults to project plugins or ~/.taskq/plugins (cfg.py)"),
    TASKQ_STANDALONE=("run", "1 = ignore project discovery and use only the account settings (--no-project)"),
    TASKQ_STATE=("run", "root of the state dir; when unset the state setting in .taskq.toml (cfg.py)"),
    TASKQ_REPO=("run", "the user's repo root; when unset: <repo> if the core is embedded in <repo>/scripts/taskq, otherwise project.py finds the project, else the core itself"),
    TASKQ_PROJECT=("run", "the user's project root (with .taskq.toml, whose settings cfg.py reads); when unset searches upward from the current dir (project.py)"),
    TASKQ_PUSH_URL=("run", "hub deployment: the push server (ntfy; default PUSH_URL); https only, except on this machine"),
    TASKQ_PUSH_DETAIL=("run", "hub deployment: 0 = a push says only how many items need attention, never task names, paths or error text"),
    TASKQ_HEARTBEAT=("run", "hub deployment: URL taskq hub run fetches every so often while its passes succeed, so an outside service (a dead-man's switch) alerts when they stop"),
    TASKQ_HOME=("run", "where install.sh clones taskq (default HOME_DIR)"),
    TASKQ_ORIGIN=("run", "where install.sh clones from (default the GitHub repo)"),
    TASKQ_GPU_PAD_STARTED=("run", "GPU pad already started (set by gpu_pad_start.sh to avoid starting twice)"),
    TASKQ_LIB=("run", "the scheduler core's queue/ dir (run_task.sh sets it for the task's command and puts the core's bin/ first on PATH)"),
    TASKQ_TASK=("run", "key of the task whose command this process runs (run_task.sh sets it for the command); hub queue edits (HUB_EDITS) and hub database writes (note, notify, problems post) refuse to write under the executor root TASKQ_ROOT points at when it is set"),
    TASKQ_PROGRESS=("run", "where the task's command may write its progress, {\"done\": n, \"total\": m} (run_task.sh sets it to <out>/PROGRESS_FILE)"),
    TASKQ_ENVS=("run", "envs a worker may claim (comma separated); when unset machines.py's envs"),
    TASKQ_PROG=("run", "command name bin/taskq passes to bash scripts (such as taskq site setup), used in usage and errors; scripts unset it after reading"),
    TASKQ_PASS=("run", "1 = this process is a scheduling pass or runs under one (taskq hub run sets it): commands it runs do not wake the hub again"),
    TASKQ_MACHINE=("run", "which machine in the machine table this is (set by resident worker commands, Slurm job submission, relay_remote.prefix and clock entries); when unset the unique hostname match"),
    TASKQ_GPU_PAD_SCRIPT=("test", "replaces gpu_pad.py"),
    TASKQ_GPU_PAD_BASE=("test", "replaces the GPU pad handshake prefix (gpu_pad_base: <GPU_PAD_DIR><uid>/<job>)"),
    TASKQ_GPU_BUSY_SCRIPT=("test", "replaces queue/gpu_busy.py (idle matrix multiplication under gpu_fill)"),
    TASKQ_LAST=("test", "replaces the state dir's last"),
    TASKQ_LOCK_WAIT=("test", "retry interval while waiting for a lock (seconds, default 0.5)"),
    TASKQ_LOCK_KEEP=("test", "how often a held queue lock is touched (seconds, default 30)"),
    TASKQ_STALE_BEAT=("test", "replaces STALE_BEAT"),
    TASKQ_FRESH_LOG=("test", "replaces FRESH_LOG"),
)
# Worker thresholds. PATIENCE depends on the device.
WORK_LIMITS = dict(ADD_AFTER=900, UTIL_MAX=90, MIN_LEFT=MIN_LEFT, ERR_MAX=600,
                   IDLE_MAX=2400, IDLE_POLL=60, IDLE_EXIT=1800, EARLY_FAIL=600, FAIL_WINDOW=3600,
                   STALL_MAX=1800, GIVEUP=180, BEAT=BEAT, STOP_POLL=STOP_POLL,
                   STOP_WAIT=STOP_WAIT, TERM_WAIT=15, POLL=30,
                   GPU_QUIET=900, GPU_OTHERS_MB=1024, GPU_OTHERS_UTIL=10)
for _k in (*WORK_LIMITS, "PATIENCE"):
    ENV["TASKQ_" + _k] = ("test", "override a worker threshold")
# consumer bundle switch: the old process writes its tasks as JSON into TASKQ_HANDOFF and execs the new bundle's worker_start.sh, which takes over
HANDOFF = 1                # handoff format version; the new bundle's probe dry-reads the exact handoff before the old process execs it
HANDOFF_TOP = ("v", "t0", "changed", "excl", "later", "fail_at", "tasks", "idle_since", "lease_seen", "lease_unknown", "pending_missing", "pending_stopped",
               "n")  # idle_since: when the worker went idle, so IDLE_EXIT keeps counting across a bundle switch; pending_* always empty
# (exits settle before a switch); n: the number of tasks (absent from older senders)
HANDOFF_TASK = ("pid", "key", "token", "started", "outdir", "safe", "jtag", "stalled", "why", "sid", "zomb", "ended", "ooms", "quiet",
                "session_start")  # /proc start time of the session leader to detect a reused SID after exec
ENV["TASKQ_HANDOFF"] = ("run", "tasks handed by the old consumer to the new one on a bundle switch (JSON, fields in HANDOFF_TOP / HANDOFF_TASK)")
ENV["TASKQ_WORKER_ORIGIN"] = ("run", "1 when the launcher has saved the pre-activation environment")
WORKER_ORIGIN_KEYS = ("PATH", "VIRTUAL_ENV", "VIRTUAL_ENV_PROMPT", "PYTHONHOME", "_OLD_VIRTUAL_PATH",
                      "_OLD_VIRTUAL_PYTHONHOME", "CONDA_PREFIX", "CONDA_DEFAULT_ENV", "CONDA_SHLVL")
for _base in WORKER_ORIGIN_KEYS:
    ENV["TASKQ_WORKER_ORIGIN_" + _base] = ("run", "optional original worker-launch environment value, restored at handoff")
ENV["TASKQ_PREFLIGHT_FD"] = ("run", "private descriptor for the candidate launcher to return its checked environment")
ENV["TASKQ_HANDOFF_FD"] = ("run", "private descriptor holding the handoff the candidate launcher's probe dry-reads before a switch")
ENV["TASKQ_HANDOFF_PID"] = ("run", "the switching worker's PID, which the candidate launcher's probe checks the handoff's runs against")
ENV["TASKQ_CHECKED_WORKER_PY"] = ("run", "the interpreter selected by the Worker launcher preflight; consumed at exec")
ENV["TASKQ_CONTROL_WORKER"] = ("run", "the worker's machine-table template id for next's drain check under the queue lock, given when it differs from --worker (a Slurm job)")
ENV["TASKQ_ALLOC_END"] = ("run", "worker allocation end in epoch seconds for next; 0 for unknown, unset for no limit")
ENV["TASKQ_SESSION_FD"] = ("run", "private pipe from the new training session to its worker; closed before running the task")
ENV["TASKQ_LAUNCH_FD"] = ("run", "private unlinked file containing the worker lease to recheck immediately before running")

ENV["TASKQ_DB"] = ("run", "hub database file (db.py); default <state dir>/taskq.db")
ENV["TASKQ_BY"] = ("run", "who a command runs for, recorded as by in the switches and intents it makes; bin/taskq sets it to the caller when it runs a command in the hub's container (HUB_EXEC); default <user>@<host>")
ENV["TASKQ_AT"] = ("run", "JSON with project, origin and commit from bin/taskq for forwarded changes. The Hub verifies the checkout and waits for that revision (GIT_WAIT)")
ENV["TASKQ_SEEN"] = ("run", "the paths a command names, as {real path: \"<device>:<inode>\"} where it was typed (null for missing output paths), set by bin/taskq when it runs the command in the hub's container: the container refuses a path that is not the same file or dir there")
ENV["TASKQ_XFER"] = ("run", "latest transfer sample for one Hub job, assigned by jobs.py")
ENV["TASKQ_LISTENER_FD"] = ("run", "listening socket inherited by the file server from its launcher")
ENV["TASKQ_DRY"] = ("run", "1 = this process and its children only read (set by bin/taskq for the read commands of HUB_COMMANDS and by taskq plan): a missing hub database is made, and one older than this code upgraded, in a private copy, never in place (db.dry_path)")
# local executor (a machine in machines.py with ssh=None that is also the hub): the hub process's own variables are not passed to it (as when
# sshing elsewhere), otherwise its worker and taskq.py would use the hub's config, data dir and queue. common.argv_on and sites/resident.py worker commands strip them
HUB_ONLY_ENV = ("TASKQ_XFER", "TASKQ_CONFIG", "TASKQ_PLUGINS", "TASKQ_REPO", "TASKQ_PROJECT", "TASKQ_STANDALONE", "TASKQ_DATA", "TASKQ_DIR", "TASKQ_STATE",
                "TASKQ_LIB", "TASKQ_ENVS", "TASKQ_MACHINE", "TASKQ_LAST", "TASKQ_TASK")
ENV["TASKQ_TEST_SETUP_BUNDLE"] = ("test", "the command taskq site setup <name> runs instead of relay.py bundle, given the name (tests that cannot push a bundle)")
ENV["TASKQ_FORMAT_ANY"] = ("test", "1 = skip the on-disk format stamp check (tests that build state by hand; testdata/fixture.py and fixture.sh set it)")
for _k in ("FLOOR_MIB", "TARGET_MIB", "HIGH_MIB"):
    ENV["TASKQ_GPU_PAD_" + _k] = ("run", "GPU pad memory threshold from the machine table's gpu_fill (gpu_pad_start.sh sets it, gpu_pad.py reads it)")
for _k in ("RETRY_DELAY", "MAX_FAILS", "RESET_AFTER"):
    ENV["TASKQ_GPU_PAD_" + _k] = ("test", "gpu_pad_start.sh restart setting, default in it")
# env vars the core reads under names without TASKQ_ (test_protocol.py checks every name the core reads is in ENV, RUN_ENV or SHELL_VARS)
ENV.update(
    GPU_LOG_DIR=("test", "dir of this machine's GPU usage records instead of GPU_LOG_SUB in its state dir (cfg.gpu_log_dir)"),
    GPU_LOG_INTERVAL=("test", "seconds between monitor/gpu_log.sh's records (default 60)"),
    SETUP_GPU_LOG=("run", "the machine's gpu_log, passed by queue/setup.sh when it runs itself on that machine; unset: read from the machine table there"),
    SETUP_ORIGIN=("run", "the hub repo's git origin, passed by queue/setup.sh likewise; unset: the local repo's origin"),
    HUB_IDLE=("run", "1 = the hub container starts without taskq hub run, for maintenance (deploy/hub/entry.sh)"),
    HUB_PROJECT_ORIGIN=("run", "optional project Git origin cloned by the hub container (deploy/hub/entry.sh)"),
    TUNNEL_URL=("test", "the file server's public address instead of the store's transfer (sync/tunnel.py)"),
    TUNNEL_BIND=("test", "the address the file server listens on instead of the store's transfer (sync/tunnel.py, agent_box.py, health.py)"),
    TUNNEL_LOCK=("test", "lock file of tunnel pushes, whose dir also holds the file server's files (sync/tunnel.py; default in the account's state dir)"),
    TUNNEL_IDLE=("test", "seconds the file server stays up without sessions (default 300)"),
    TUNNEL_CHUNK=("test", "bytes per piece of a tunnel transfer (default 90 MiB)"),
    TUNNEL_NPAR=("test", "parallel pieces of a tunnel transfer (default 8)"),
    TUNNEL_STALL=("test", "seconds without progress before a tunnel transfer stops (default 3600)"),
    TUNNEL_POLL=("test", "maximum seconds between checks of the remote transfer process (default 60)"),
    TUNNEL_RETRY=("test", "seconds between a tunnel transfer's retries (default 10)"),
    TUNNEL_ABORT=("test", "seconds a failed tunnel transfer waits for its remote side to stop before leaving it (default 120)"),
    TUNNEL_TEST_BADMD5=("test", "a tunnel transfer reports this file's checksum wrong"),
    TUNNEL_TEST_DROP=("test", "a tunnel transfer drops these files (comma separated) in its first round"),
    TUNNEL_TEST_REQUIRE_UA=("test", "the file server refuses requests without the tunnel's User-Agent"),
)

# ---------------- env vars of workers and tasks (not TASKQ_*: a task's own command reads several of them) ----------------
# role -> (name, kind as in ENV, who sets it and what it means). A worker inherits them from its launcher, run_task.sh from the worker,
# the task's command from run_task.sh. Python reads and sets them as RUN_VARS[role]; bash scripts write the names; queue/README.md
# lists them; test_protocol.py checks every WORKER_* / TASK_* / RUN_TASK_* name in the core is here or in SHELL_VARS
RUN_ENV = dict(
    worker=("WORKER_ID", "run", "the worker's name: its machine table id <machine>-<worker> (its resident worker command sets it, "
                                "sites/mtab.worker_env); a Slurm worker takes its job id instead"),
    device=("WORKER_DEVICE", "run", "gpu or cpu: which tasks the worker claims (resident worker command); unset = gpu"),
    key=("TASK_KEY", "run", "the task's name: the worker sets it for run_task.sh (spec.py shell sets it there too)"),
    jobtag=("TASK_JOBTAG", "run", "the job name in the task's part log name and first line: the worker's name, plus -<start time> for a "
                                  "resident worker (the worker sets it; run_task.sh does not start without it); the training stops once "
                                  "the worker is gone"),
    part=("TASK_PART", "run", "the part number in the part log name (the worker sets 1); unset = 1"),
    cpus=("TASK_CPUS", "run", "cores for this task: the worker's cores divided by its slots (the worker sets it)"),
    test_gpu=("WORKER_TEST_GPU", "test", "replaces the GPU records the gpu_share plugin reads: average utilisation, records, MiB used, MiB total"),
    stop_wait=("RUN_TASK_STOP_WAIT", "test", "replaces how long run_task.sh waits for stopped training before forcing it (seconds)"),
    boss_poll=("RUN_TASK_BOSS_POLL", "test", "replaces how often run_task.sh's watcher checks that its worker is still there (seconds)"),
)
RUN_VARS = {k: v[0] for k, v in RUN_ENV.items()}
SHELL_VARS = dict(key="TASK_KEY", env="TASK_ENV", env_pins="TASK_ENV_PINS", cmd="TASK_CMD", out="TASK_OUT", safe="TASK_SAFE",
                  ws="TASK_WS")


# problems posted by hand (taskq problems post, monitor/problems.py): problem posted:<name>, kept until taskq problems clear;
# --at: listed only from then on (its after)
POSTED_NAME = r"[A-Za-z0-9_-]+"
ALERTS["posted"] = ("name",)
AUTO_SWITCHES = {  # the [auto] table of .taskq.toml
    "advance": "queue the next frozen step after its predecessor is published",
    "revive": "a pass restarts agents that stopped calling",
}
# Day-to-day switches. The first value is the default. Worker scope also accepts an entire machine.
SWITCHES = dict(
    queue=dict(scope=None, values=("off",), help="nothing is assigned or sent and no task is fetched, stopped, removed or brought back; running tasks keep running and drains are still pushed"),
    drain=dict(scope="worker", values=("on", "soft"), help="stop workers and release their tasks on the next pass; "
               "with --soft let running tasks finish. Drained workers take no new tasks"),
    pause=dict(scope="machine", values=("on", "stopped"), help="nothing new starts there; its workers stop at once and each of its tasks"
               " comes back with what its rw mounts and logs hold on disk to run elsewhere; once all are back the hub stops contacting it"),
)
# A pause row's value: "on" while it winds down (pausing), "stopped" once the hub confirmed that request complete (paused); only the
# hub's confirmation writes "stopped" (switches.settle_pause), a repeated taskq pause keeps the request.
PAUSE_ON, PAUSE_DONE = "on", "stopped"
PAUSE_STATE = {PAUSE_ON: "pausing", PAUSE_DONE: "paused"}
PAUSE_UNKNOWN = "unknown"
SWITCH_FIELDS = ("name", "target", "value", "t", "until", "why", "by")
SWITCH_JSON = SWITCH_FIELDS + ("state",)  # taskq switches --json rows; state: PAUSE_STATE for a pause, else the value
SWITCH_TOP = ("version", "switches")


def strictest_drain(entries):
    """The one drain that applies when several do (a worker's own and its machine's): "on" outranks "soft"."""
    entries = [e for e in entries if e]
    return next((e for e in entries if e.get("value") == "on"), entries[0] if entries else None)


def switch_live(name, row, now):
    """Hub rows and executor overrides use the same values and expiry rules."""
    if name not in SWITCHES or not isinstance(row, dict) or row.get("value") not in SWITCHES[name]["values"]:
        raise ValueError(f"invalid {name} switch")
    until = row.get("until")
    if until is not None and (type(until) not in (int, float) or not 0 <= until < float("inf")):
        raise ValueError(f"invalid {name} switch deadline")
    return not until or until > now


def applied_drain(drains, keys, now):
    """The drain in force on one worker of an executor's overrides ({worker id or "*": entry}): the live entries (switch_live) under
    its keys and "*", the strictest. The hub's enforcement (relay.push_switches) and the worker (consumers/drain.py) both use it."""
    return strictest_drain([drains[k] for k in (*keys, "*") if k and k in drains and switch_live("drain", drains[k], now)])


TASK_TRANSFER_STEPS = frozenset(TASK_TRANSFERS)
ENV_BUILD = "env_build"    # step of the hub job taskq site env MACHINE --build starts (named env_build:<machine>, one per machine at a time; sites/envs_cli.py)
BACKUP = "backup"          # step of the hub job that copies a backup machine's backup_paths there (named backup:<machine>; queue/backup.py)
# One complete store sample on stderr. The Hub job keeps only the latest sample, separately from its human log.
XFER_OWNER = "transfer.owner"  # held by the process owning a temporary compute mailbox
XFER_HANDOFF = "transfer.next"  # short-lived receipt between queued foreground controllers
XFER_HANDOFF_TTL = 30
XFER_MIN_LEFT = 10 * 60  # minimum remaining CPU allocation time for a queued transfer
XFER_MARK = "@@taskq-transfer "
XFER_SAMPLE = 1  # seconds between local byte samples, independent of remote process polling
XFER_COUNTS = ("scanned", "checked", "check_total", "reused", "found", "verified", "verify_total")
XFER_PACE = 10  # seconds over which the hub job measures the checking rate (check_speed, items per second)
XFER_ENDED = 50  # most ended transfer jobs the ended document lists
XFER_PHASES = ("scanning", "checking", "waiting", "preparing", "copying", "verifying", "finalizing", "finished", "failed")
XFER_FIELDS = ("phase", "round", "channel", "receiving", "waiting", "moved", "total", "speed", "average", "active_seconds",
               "last", "stream_started", "traffic")
XFER_MODEL = 2  # .xfer snapshot layout: separate wait, files and bytes readings
TRAFFIC_CURSOR = "telemetry:cursor"
# file operation -> its count: scan lists a source, precheck and recheck compare an input list with the target before and after
# sending, check compares the files a copy sends, compare matches results with the store before publishing, verify is the final check
XFER_OPS = dict(scan="scanned", precheck="checked", check="checked", recheck="checked", compare="checked", verify="verified")
XFER_FILE_PHASE = dict(scanned="scanning", checked="checking", verified="finalizing")
XFER_TOTALS = dict(checked="check_total", verified="verify_total")  # count -> its fixed total, sent only once the list is complete
XFER_STAGES = ("scanned", "checked", "verified")  # within one batch of file events a later count never yields to an earlier one
XFER_WAIT_REASONS = ("staging", "transfer", "allocation")
# how a job moved no sampled body: none (nothing to send), links (only links changed), empty (only empty files written),
# shared (copied on a shared disk, unsampled)
XFER_BODIES = ("none", "links", "empty", "shared")
XFER_OUTCOMES = ("delivered", "deferred", "cancelled", "refused", "published", "partial", "checked")  # business results the caller confirmed

# ---------------- env build states (sites/envs.py classify writes them; relay.py's env problem lists them; taskq site env prints them) ----------------
ENV_STATE = dict(
    ok="ok",
    failed="check failed",
    nospace="no space",
    building="building",
    stopped="building (may have stopped)",
    changed="spec changed",
    missing="not built",
    invalid="invalid spec or lock",
    unobserved="unknown",
    not_spec="not spec-built",
)


def env_prefix(env_root, env, digest):
    """Immutable managed prefix. Verify the full digest in .built before use."""
    return os.path.join(env_root, f"{env}-{digest[:12]}")


# ---------------- env build marker files (sites/envs.py's build script and site_ops.py env_mark write them; site_ops.py
# env_states reads them) ----------------
# <env><suffix> in the marker dir (an executor's ROOT["envs_ok"]): ok holds the hash built; building and failed one line in the formats below
ENV_MARK = dict(ok=".ok", failed=".failed", building=".building", log=".log")
ENV_ACTIVATE = ".activate"          # in a spec-built env's dir (<root>/envs/<env>/): the shell lines that activate it (sites/envs.py writes, mtab.activate sources)
ENV_BUILD_GATE = ".build-machine.lock"        # builders serialize install and cleanup on one executor root
ENV_BUILD_OWNER = ".build-machine.owner"     # exact reservation spans preflight, shared packages and the build
ENV_BUILDING_FMT = "%s %d"            # .building: hash, start time (epoch seconds)
ENV_FAILED_FMT = "%s %d rc %d"        # .failed after a build failed: hash, time, exit code
ENV_NOSPACE = "nospace"               # third word of .failed when the build was skipped for lack of space
ENV_NOSPACE_FMT = "%s %d " + ENV_NOSPACE + " %d %d"  # hash, time, bytes needed, bytes free
ENV_BUILD_MIN = 60                    # time limit of one build over there (minutes): Slurm job limit, else a timeout
ENV_BUILD_TIMEOUT = 4 * 3600          # how long the hub waits for one build at most (seconds)
ENV_STALE = ENV_BUILD_TIMEOUT         # .building untouched this long counts as stopped

# ---------------- Slurm GPU start prediction (sites/slurm_eta.py) ----------------
ETA = "slurm_eta"  # under the state dir: <partition>/ with the queue snapshots and predictions of taskq site eta (sites/slurm_eta.py)
ETA_FILES = dict(raw="raw", pred="predictions.jsonl", starts="starts.json", running="running.json", ends="ends.json",
                 base="user_base.json", ours="our_jobs.json", users="users.json")

# ---------------- env locks (sites/envlock.py) ----------------
WHEELHOUSE = "wheelhouse"      # under the state dir: each locked file wheelhouse/<first 2 of sha256>/<sha256>
ENVLOCK_TOOLS = "envlock"      # under the state dir: the standalone Python and micromamba that taskq env lock unpacks
LOCK_SUFFIX = ".lock.json"     # lock next to an env description <name>.<variant>.lock.json
WS_ENVS = "ws_envs"            # under the state dir: <name>.yml and its locks of the envs workspace steps name by a file (sites/envs.py workspace_spec)
WS_ENV_PREFIX = "ws-"          # such an env's name: this, then the first WS_ENV_HASH hex digits of the file's sha256
WS_ENV_HASH = 12
WS_ENV_SUFFIXES = (".yml", ".yaml")  # a workspace step's env ending in one of these is a file in the workspace, not an env name
LOCK_FORMAT = 2
LOCK_TOP = ("format", "name", "variant", "spec_sha256", "platform", "base", "python", "micromamba", "conda", "pip", "tools", "created")
LOCK_PYTHON = ("version", "release", "url", "fn", "size", "sha256")  # a Python env's standalone Python (install_only tarball)
LOCK_MICROMAMBA = ("version", "url", "fn", "size", "md5", "sha256")  # a conda env's installer (conda-forge package with bin/micromamba)
LOCK_CONDA = ("name", "version", "build", "channel", "subdir", "url", "fn", "size", "md5", "sha256")
LOCK_PIP = ("name", "version", "url", "fn", "size", "sha256", "no_deps")  # pure-Python wheel built locally: url is null, built_from is the source archive URL
LOCK_UNHASHED = ("created",)   # keys removed when hashing (the description's hash, base's lock_sha256)


def wheel(h):
    """sha256 -> relative path under the state dir."""
    return f"{WHEELHOUSE}/{h[:2]}/{h}"


def is_ws_env(name):
    """Whether an env name is one made from a workspace's env file (WS_ENV_PREFIX and WS_ENV_HASH hex digits)."""
    n = str(name or "")
    return n.startswith(WS_ENV_PREFIX) and len(n) == len(WS_ENV_PREFIX) + WS_ENV_HASH and all(c in "0123456789abcdef" for c in n[len(WS_ENV_PREFIX):])


# ---------------- one task's history (taskq show --log, queue/tasklog.py) ----------------
# first line of each part in a part log (run_task.sh writes): job_part @ host, task=key, part N, env E, code C, start time
LOG_HEAD_FMT = "job %s @ %s, task=%s, part %s, env %s, code %s, %s"  # printf format: job, host, key, part, env, code, start
LOG_HEAD = r"job (\S+) @ ([^,]+), task=(.*?), part (\d+), env ([^,]*), code ([^,]*), (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})"
# lines after the header (tasklog.py reads):
LOG_ENDED_FMT = "command ended (exit %s), %s"  # command, exit code, rest
LOG_ENDED_RE = r"command ended \(exit (-?\d+)\), (.*)"
LOG_NOT_STARTED_FMT = "not started: %s"
LOG_NOT_STARTED_RE = r"not started: (.*)"
LOG_UNREADABLE = "disk unreadable"           # prefix of the ENDED rest when the data dir cannot be read
# full part-log line regexes: each writer format above plus the timestamp run_task.sh puts in front; readers use these
LOG_TS = r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})"
LOG_DONE = DONE_LINE + "(?: " + LOG_TS + ")?"  # bare DONE is a legacy exact record
LOG_LINE_TS = r"^" + LOG_TS + r"(?:\.\d+)?:? ?(.*)$"
LOG_ENDED = r"^" + LOG_TS + r" " + LOG_ENDED_RE + r"$"
LOG_NOT_STARTED = r"^" + LOG_TS + r" " + LOG_NOT_STARTED_RE + r"$"
LOG_STALLED = r"^" + STALL_LINE + r" " + LOG_TS + r":? ?(.*)$"
TASKLOG_TOP = ("version", "key", "data", "attempts", "events", "jobs")
TASKLOG_ATTEMPT = ("file", "path", "job", "machine", "host", "part", "env", "code", "start", "end", "last", "state", "exit", "note")
TASKLOG_EVENT = ("log", "time", "text")
# Public history never contains the execution command, claim identity, PID or other internal job metadata.
TASKLOG_JOB = ("id", "name", "step", "to", "label", "started", "ended", "state", "rc")
TASKLOG_STATES = dict(
    done="done",
    not_done="command exited normally but training did not finish",
    failed="command failed (exit is the exit code)",
    unreadable="disk unreadable, cannot tell whether training finished",
    not_started="did not start (note is the reason)",
    stalled="stopped by the worker as stalled",
    running="log updated within FRESH_LOG, still running",
    ended="no end record (stopped, released or the job ended)",
)

SECRETS = [  # look-alike secrets: a bundle holding one is refused (tokens with a fixed prefix; bare hex keys only next to their name)
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36}\b"),  # GitHub
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{60,}"),
    re.compile(r"\bglpat-[A-Za-z0-9_-]{20,}"),  # GitLab
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),  # AWS access key id, and the secret key next to its name
    re.compile(r"(?i)\baws_secret_access_key\b[\"'\]]*\s*[:=]\s*[\"']?[A-Za-z0-9/+]{40}(?![A-Za-z0-9/+])"),
    re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"),  # Slack
    re.compile(r"\bhooks\.slack\.com/services/T[A-Za-z0-9]+/B[A-Za-z0-9]+/[A-Za-z0-9]{20,}"),
    re.compile(r"\bdiscord(?:app)?\.com/api/webhooks/\d+/[A-Za-z0-9_-]{60,}"),
    re.compile(r"\b\d{8,10}:AA[A-Za-z0-9_-]{33}\b"),  # Telegram bot
    re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{32,}"),  # OpenAI, Anthropic
    re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"),  # Google API key, OAuth client secret
    re.compile(r"\bGOCSPX-[A-Za-z0-9_-]{28}\b"),
    re.compile(r"\btk_[a-z0-9]{29}\b"),  # ntfy
    re.compile(r"\bhf_[A-Za-z0-9]{34}\b"),  # Hugging Face (user and older org tokens)
    re.compile(r"\bapi_org_[A-Za-z0-9]{34}\b"),
    re.compile(r"(?i)\bwandb_api_key\b[\"'\]]*\s*[:=]\s*[\"']?(?:local-)?[0-9a-f]{40}\b"),  # Weights & Biases (40 hex) by name
    re.compile(r"(?i)\bwandb\.login\([^)]*\bkey\s*=\s*[\"'](?:local-)?[0-9a-f]{40}\b"),
    re.compile(r"(?i)\bapi\.wandb\.ai\b.*\bpassword\s+(?:local-)?[0-9a-f]{40}\b"),
    re.compile(r"\bnpm_[A-Za-z0-9]{36}\b"),  # npm, PyPI
    re.compile(r"\bpypi-AgEIcHlwaS5vcmc[A-Za-z0-9_-]{50,}"),
    re.compile(r"\b[rs]k_live_[0-9A-Za-z]{24,}\b"),  # Stripe
    re.compile(r"\beyJ[A-Za-z0-9_-]{20,}\.eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}"),  # JWT
]


LOG_SECRET = re.compile(r"""(?i)(?:password|passwd|secret|token|api[_-]?key|authorization|cookie|credential)["'\]]*\s*[:=]|\bbearer\s+|://[^/\s]+:[^/\s]+@|--(?:password|token|api-key)\s""")


def log_line(line):
    """Drop the whole line on a credential match. Do this before clipping any value."""
    if LOG_SECRET.search(line) or any(rx.search(line) for rx in SECRETS):
        return "[redacted]"
    return "".join(c for c in line if c.isprintable() or c == "\t")


# failtail/<key> (QUEUE["failtail"]): a task's failure record, the one sign that it failed. release --failed writes it on the executor
# (why: release's reason; lines: the end of the run's part log); while it is there nobody claims the task. The relay copies it into
# the hub queue (machine: the executor) and drops the copy once it retries the task or the task leaves that executor, except
# when it leaves for that executor's pause (taskq.release_assignment): then only a taskq retry drops it
FAIL_TAIL_FIELDS = ("time", "job", "log", "machine", "lines", "why", "occurred")
RETRY_FAILURE = ("time", "job", "machine", "occurred")  # what a taskq retry records of the failure it clears (EV_RETRY_CLEAR data)
LIVE_TAIL_LINES = 8      # per active task, refreshed on each executor probe
LIVE_TAIL_LIMIT = 64 * 1024  # maximum UTF-8 text bytes per executor snapshot
FAIL_TAIL_LINES = 50     # at most this many lines
FAIL_TAIL_WIDTH = 300    # each cut to this many characters
FAIL_TAIL_BYTES = 8000   # all lines together at most this many characters (oldest dropped first)
FAIL_TAIL_READ = 64 * 1024  # bytes read from the end of the part log
# queue edits that belong to the hub queue: refused inside a task's command (TASKQ_TASK) when the queue is the executor's own (TASKQ_ROOT)
HUB_EDITS = ("set-nice", "remove", "stop", "resume", "retry")

# ---------------- hub database and event log (queue/db.py, queue/events.py) ----------------
DB = "taskq.db"  # under the state dir
REPATH_PENDING = "repath_pending"  # SQLite meta entry tracking incomplete workspace migration
LAST = "last"  # under the state dir: <name>.json, the last recorded value of common.changed
DB_COMPACT = (0.5, 64 << 20)  # the daily upkeep pass compacts the database (VACUUM) when free pages are over this share and this many bytes
STAGE_LOCK = "stage_{}.lock"  # under the hub's relay state dir, per executor: one input transfer (prepare_copy → send → verify) at a time
PASS = "pass"  # in the passes' state dir (<state>/health): pass.lock is held (flock) by the running pass (and by self migrate), one at a time; text "pid start-time"
HUB_RUN = "hub-run"  # in the state dir: hub-run.json (taskq hub run's heartbeat and loop state), hub-run.lock (one per account)
RECEIPTS = "poke-results"  # short-lived terminal results for explicit waiters
WAKE = "wake"  # in the state dir: one empty file per reason to run a pass (hubstate.poke), consumed by taskq hub run
EVENT_FIELDS = ("id", "time", "t", "source", "kind", "level", "key", "site", "msg", "data")  # taskq events --json, one per line
EV_SUBMITTED = "submitted"  # event kind (source taskq): a user queued a submission (key; t: its added)
EV_ADVANCED = "advanced"  # event kind (source taskq): advance queued a workspace's next step (key; t: its added); once per predecessor submission
EV_FAILED = "failed"  # event kind: a task failed on an executor (the relay copied its failure record; data: why, cls)
EV_RETRY = "retry"  # event kind: an automatic retry (key: the task, or worker:<id> for a restarted resident worker; site: the executor)
EV_RETRY_CLEAR = "retry_clear"  # event kind: taskq retry; automatic retries of that key (on that site, or all when site is empty) count from here
EV_PAUSED = "paused"  # event kind (source switch): the hub confirmed a pause request complete (site; data: t, the request's time)
EV_RETURNED = "returned"  # event kind (source relay): an assignment handed back to the hub queue (site: the executor it left; key)
EV_INTENT = "intent"  # event kind: an operation that takes more than one pass (queue/intents.py) was made or changed state
EV_PUSH = "push"  # event kind (source notify): a push to the phone by the hub (msg: the problem names and the text's first line; data: problems, title, priority)
EV_JOB_END = "job_end"  # event kind: a worker job of an executor ended (site: the executor; data: job, state, why, started, keys, cut)

# ---------------- intents (queue/intents.py; table intent in the hub database) ----------------
INTENT_FIELDS = ("id", "kind", "key", "args", "state", "t", "deadline", "note", "by")  # taskq intents --json rows
INTENT_KEEP = 24 * 3600  # rm and move give up after this long (a stop they made is undone); a directed move, this long after it was recorded
ADD_FEATURES = ("first", "prepare")  # optional fields of an add request this bundle acts on, reported in site_ops status (accepts); relay sends a directed move only to an executor that reports "first"
RETRY_WORKER = "worker:"  # key prefix of a resident worker's retry events (then its id)
PROGRESS_TOP = ("version", "rows")  # taskq progress --json
PROGRESS_FIELDS = ("time", "t", "key", "state", "progress", "site", "data", "added")  # a row whenever state, progress or machine changes
PROBLEMS_TOP = ("version", "checked", "problems")  # taskq problems --json; each problem's fields in PROBLEM_FIELDS


# ---------------- hub API and web console ----------------
# The hub answers reads with documents: named, versioned JSON objects of hub state. One command makes them (taskq hub get,
# monitor/hubapi.py); the file service passes them on over HTTP to the people the front proxy signed in (sync/web.py), for the
# console page (sync/ui/). A document depends only on its name and parameters, never on who asks, and is read from what the hub
# has on disk (as of the last pass); making one connects to no machine. Nothing over HTTP changes the hub.
API_VERSION = 10              # in the path and in every document; fields are add-only, bump only when one changes or goes
# GET UI_PREFIX + API_PATH -> API_HELLO; GET UI_PREFIX + API_PATH + <document>?<parameter>=<value>&... -> that document
API_PATH = f"api/v{API_VERSION}/"
API_LIVE = 1                  # seconds a live transfer document may be reused
API_CACHE = 10                # seconds an answer also serves later requests for the same document and parameters
API_TIMEOUT = 60              # seconds one document may take (it is not made then)
API_WAIT = 10                 # seconds a request waits for a new answer when the document kept may stand in (sync/web.py Documents)
API_STALE = 900               # the oldest a document kept may be to stand in; Age (header): seconds since an answer began to be made
API_BUILDS = 4                # documents made at once; further requests wait
API_KEPT = 64                 # answers kept; past that, the oldest one that is not fresh makes way
API_PARAMS = (8, 512)         # most parameters in one request, longest value in characters
API_NAME = r"[a-z][a-z0-9_]*"  # a document's or a parameter's name


def api_parameters(pairs):
    """Validate decoded CLI or HTTP document parameters identically."""
    most, longest = API_PARAMS
    values = {}
    for k, v in pairs:
        if not re.fullmatch(API_NAME, k):
            raise ValueError(f"{k!r} is not a parameter name")
        if k in values:
            raise ValueError(f"{k} is given twice")
        if len(v) > longest or not v.isprintable():
            raise ValueError(f"the value of {k} is longer than {longest} characters or has characters that cannot be printed")
        if len(values) >= most:
            raise ValueError(f"at most {most} parameters")
        values[k] = v
    return values


API_HELLO = ("api", "user")   # api: API_VERSION; user: who the front proxy signed in (UI_USER_HEADER)
# A refused request: {version, error: {kind, text}}. kind -> HTTP status. taskq hub get prints the same object and exits with
# EXIT api_bad (bad_request), api_none (not_found), api_read (failed); not_allowed and timeout are file service only. Never
# 502 or 504: Cloudflare in front of the hub puts its own page, unsigned, in place of those
API_ERROR = ("version", "error")
API_ERRORS = dict(bad_request=400,  # unknown, repeated or missing parameter, or a malformed request
                  not_found=404,    # no such document, or nothing under that parameter
                  not_allowed=405,  # a method other than GET or HEAD
                  failed=500,       # the document could not be made
                  timeout=503)      # not made within API_TIMEOUT
# document -> (parameters it needs, parameters it takes, what it is). In every document: times are whole seconds since the
# epoch (null: none); a task's word is a key of TASK_WORDS; a machine is its name in the machine table
API_DOCS = dict(
    index=((), (), "the documents there are (API_INDEX)"),
    history=((), (), "cumulative completed submissions and GPU time (API_HISTORY)"),
    summary=((), ("machine",), "the hub on one screen, optionally with one machine's resources (API_SUMMARY)"),
    tasks=((), (), "every task: its word, where it is, its progress, its place in the hub queue (what taskq status --all prints; API_TASKS)"),
    task=(("key",), ("detail",), "one task and its status; detail=1 includes execution, jobs and diagnostics (API_TASK_PAGE)"),
    jobs=((), (), "retained Hub jobs including transfers (API_JOBS)"),
    job=(("job", "record"), (), "one retained Hub job and its bounded log preview (API_JOB_PAGE)"),
    activity=((), ("source", "site", "key", "chain", "cursor"), "ten events, chain=1 for all stages of key's chain, with scheduler controls and problems only on the global first page (API_ACTIVITY)"),
    transfers=((), (), "active transfer progress and backup status (API_TRANSFERS)"),
    ended=((), (), "the latest ended transfer jobs with their last progress (API_ENDED)"),
)
API_INDEX = ("version", "documents")  # documents: [API_DOC]
API_DOC = ("name", "needs", "takes", "text")
# now: when it was made; checked: the last pass; hub: the hub's machine; labels: {machine: label}; queue_ok: the hub queue
# could be read; words: [[word, text]] in display order; states: API_STATES; mains: {main code, or unobserved: tasks}; window: seconds that soon looks ahead and done / failed look back;
# soon: [API_TASK] expected to finish within it, soonest first; done, failed: how many tasks finished / failed within it;
# expires: next time-based change to the current summary. done counts current submissions by their last finish.
# finish: API_FINISH; running: [API_TASK] including work running on the hub without an executor
API_SUMMARY = ("version", "now", "checked", "schedule", "hub", "labels", "queue_ok", "words", "states", "mains", "attention", "machines", "steps", "soon",
               "window", "done", "failed", "finish", "running", "recent", "completions", "expires")
# series: hour, day, week, month, year -> [epoch, cumulative completions, cumulative GPU seconds]
# at each boundary. incomplete counts completions with missing or partial runtime evidence.
# samples: same windows -> machines and utilization (per-machine and overall CPU and GPU means
# and bin values in %, null if absent), and routes (bytes per bin by source/destination). since: start of resource and traffic monitoring.
# cancelled: the latest HISTORY_CANCELLED submissions removed with taskq rm, newest first, each API_CANCELLED; latest: no later
# submission of the key is known. cancelled_counts: series window -> every cancellation since its first boundary.
API_HISTORY = ("version", "now", "labels", "series", "incomplete", "samples", "since", "cancelled", "cancelled_counts")
API_CANCELLED = ("key", "added", "at", "latest")
# Queue forecast (monitor/summary.py finish). eta schedules tasks on the executors the last pass allowed them, on credible worker
# capacity, after their upstream steps, with serial transfers; with unknown or stuck tasks it is the finish of the estimable part.
# tasks counts the steps in that schedule and work sums their remaining runtime in seconds.
# pace reports historical running seconds per day within SUMMARY_PACE.
# unknown counts stopping or unobserved tasks and steps without a duration, an allowed executor or credible capacity, that need
# someone, or whose upstream has no evidence of finishing.
# stuck counts failed, missing-input, stopped and unreadable tasks.
# state: unknown (some tasks estimated or not), stuck (only blocked ones left) or done; partial: some estimated, others not
API_FINISH = ("eta", "work", "pace", "over", "tasks", "unknown", "stuck", "state", "partial")  # over: SUMMARY_PACE
# what needs someone: a problem (id as in taskq problems; more: ids of further problems with the same cause), an overdue task
# (overdue:<key>) or an executor without news (stale:<machine>)
API_ATTENTION = ("id", "text", "since", "more")
# an executor. paused: why (null: not paused); read: when relay last read it (null: never); stale: not read within SITE_FRESH;
# count: {word: tasks there} without zeros; slots: slots of its resident workers (null: it has none); jobs: {running, queued}
# at its scheduler (null: it has none); held: [API_HELD] tasks its queue refused (its bundle cannot read their spec), handed back
# until it switches bundles; running: [API_TASK] running or overdue there
# open_slots: resident slots accepting work after windows and drains. gpu: utilization and paired MiB totals
# for enabled devices or running allocations. The detailed host inventory includes excluded devices too.
# free_slots: null when unknown or while its queue refuses claims; refusing: that refusal ({code, ...}: claims_refused,
# unreadable_rows; null: none). Detailed observations are available only for the requested machine.
# resources: optional executor observation (sites/resident.py or sites/slurm.py resources), free: disk bytes;
# squeue: this account's [id, name, state, elapsed, QOS, nodes or pending reason] rows, null when unavailable
# state: one of MACHINE_STATES, the hub's one reading of whether it takes work (monitor/summary.py machine_state);
# running_count, ready_count: its running and ready tasks (null: unknown); running_partial: true when unobserved or stopping tasks
# may add to running_count (a lower bound; null: unknown); capacity: {running, queued} worker jobs at its scheduler or
# {open, slots, free} resident slots (null: unknown); needs_check: paused, stale or holding tasks back; each resources.gpus entry's
# state: stale, paused, ok (open), drained or null (unknown)
API_MACHINE = ("name", "label", "paused", "pause", "drains", "read", "stale", "count", "slots", "free_slots", "jobs", "held", "running",
               "scheduler", "resources", "free", "squeue", "workers", "environments", "worker_jobs", "bundle", "worker_stats", "open_slots", "gpu", "refusing",
               "state", "running_count", "ready_count", "capacity", "needs_check", "running_partial")
MACHINE_STATES = ("paused", "stale", "unknown", "refusing", "drained", "partial", "unobserved", "ok")
# worker_stats (only with summary?machine=): [API_WORKER_STATS] one per Slurm job of this account (squeue) or per resident worker
# that reported or holds tasks; null when nothing was read. job: Slurm job id or worker id; state: RUNNING, PENDING, ...; node: where it
# runs; elapsed / left: seconds run / until its time limit; reason: why it waits; start_eta: predicted start of a pending job
# (taskq site eta), null when unknown; usage from WORKER_USAGE, the scheduler and recent GPU logs, null when unavailable
# (refused, cleaning, gate, scanned, held_since null: unknown or its report predates the field); claiming: whether it takes new work
# now and claiming_why why not, the worker's own (WORKER_USAGE; null: no report, or an older worker); idle_state: cleaning, idle (since idle_since), busy (holds tasks) or unknown
API_WORKER_STATS = ("job", "state", "node", "elapsed", "left", "reason", "start_eta", "gpu", "tasks", "gpu_util", "gpu_used",
                    "gpu_total", "cpu", "cpus", "mem_used", "mem_limit", "sampled", "refused", "idle_since", "cleaning", "gate", "scanned",
                    "held_since", "claiming", "claiming_why", "idle_state")
API_HELD = ("key", "why", "since", "stage_title")
API_STEP = ("step", "total", "count")  # count: {word: tasks of this step} without zeros; steps with most tasks first; a
# workspace step's step is a dir holding workspaces, ending in "/" (queue/taskstate.py dir_rows)
# exp: its experiment (null: none); where: the machine it is on (null: nowhere yet); frac: 0..1 done; eta: estimated finish;
# since: running since; last: latest progress seen; epochs / total: rounds done / in all; nice, rank (1 = first among the
# unfinished) and note are the hub queue's, null for a task not in it; note is null too for a claimed task (it would only say where)
API_TASK = ("key", "exp", "step", "phase", "word", "where", "frac", "eta", "since", "last", "epochs", "total", "nice", "rank", "note",
            "title", "group", "stage_title", "added", "finished", "last_site", "eta_source", "cause", "observed",
            "main", "control", "transfer", "ran", "ran_since", "left", "chain", "stage", "stages", "target")
# target: requested destination while pending or waiting for dependencies, else null. Only where indicates placement.
# ran: seconds its runs lasted, waiting and transfers excluded, up to ran_since (null: it is not running) or its last run's end; null: none seen.
# left: how long a task that is not running yet should run, from comparable completed tasks (null: unknown).
# chain: pipelines that each follow exactly one other are one piece of work in stages. The same chain in several rows (null: not a
# workspace step), with this row's stage among stages; branches and joins start a chain of their own (monitor/task_detail.py lineage).
# cause: a TASK_CAUSES code for a back or unobserved task, else null. observed: when the executor list it comes from was read.
# main: a TASK_MAINS code, null while no current phase is proven (unobserved, or stopping without evidence); control: a
# TASK_CONTROLS code or null; transfer: send or fetch while main is transferring, else null.
# eta_source: progress (current rate), history (comparable completed tasks), or null.
# added: precise queue entry time without rounding. finished: observed change into its ended word (done, failed, missing, stopped, bad),
# never inferred from first sight or an older entry.
# last_site: last claimed executor for a finished task in the task list, distinct from a current assignment.
# stage_title: short display name for this queue entry, or null when unavailable.
# title: a workspace step's "<label>, step i/n" (queue/ws.py), else null; group: the dir holding
# its workspace (queue/taskstate.py dir_rows), else null
# states: the main-state dictionary (taskstate.classify): mains [[code, text, [words]]] in display order, blocked [words],
# controls [[code, text]], causes [[code, text]]
API_STATES = ("mains", "blocked", "controls", "causes")
API_BASE = ("version", "now", "hub", "labels", "words", "states")
API_TASKS = API_BASE + ("checked", "queue_ok", "tasks")
# detail=1 includes execution (bounded log and resources), related jobs and why.timeline.
API_TASK_PAGE = API_BASE + ("queue_ok", "key", "task", "why", "pipeline", "transfer", "execution", "jobs")
API_JOBS = API_BASE + ("jobs",)
API_JOB_PAGE = API_BASE + ("job", "log")
API_ACTIVITY = API_BASE + ("checked", "switches", "intents", "problems", "events", "sources", "automatic", "next")
API_TRANSFERS = ("version", "now", "hub", "labels", "transfers", "backups")
# id, name, step, to (the machine it is for), label (what it does, in words): its hub job's; started: when the job started;
# moved / total: useful progress when known. A growing inventory has no total yet.
# speed is a rolling rate and sent counts all observed traffic, including retries.
# active_seconds sums measured body time over the job's streams. average uses sent / active_seconds.
API_TRANSFER_JOB = ("id", "name", "step", "to", "label", "started", "record")
# key: associated task, if any. source and destination: machine IDs for the current leg.
API_TRANSFER = API_TRANSFER_JOB + ("moved", "total", "speed", "average", "last", "sent", "confirmed", *XFER_COUNTS, "waiting", "channel", "clocked",
                                   "key", "source", "destination", "phase", "round", "stage_title", "check_speed", "active_seconds",
                                   "progress")
# progress: {model, wait: {why, at}, files: {op, n, total, scanned, reused, found, at, rate}, bytes: {round, moved, total, traffic,
# confirmed, speed, at, closed, bad}, body, lanes, outcome, sent, confirmed, active_seconds, average, state, exempt}; null: no report yet; a total is present only when
# fixed, at is the hub's arrival time, body says why no body bytes moved (XFER_BODIES, never with sent > 0), lanes counts the
# directions that carried bytes, outcome is the caller's confirmed result. The other fields are projected from it for older pages.
# ended: [API_ENDED_TRANSFER] newest end first, at most XFER_ENDED; state and rc: the job's, ended: when it ended
API_ENDED = ("version", "now", "hub", "labels", "ended")
API_ENDED_TRANSFER = API_TRANSFER + ("state", "ended", "rc")
UI_PREFIX = "/ui/"            # the mount for people: the console page (sync/ui/) and the API. The rest of the file service is transfers and agents
UI_USER_HEADER = "Remote-User"  # who is signed in, set by the front proxy; a request without it is refused
# in the file service's dir: {proxies: [address]}, the front proxies whose requests the UI_PREFIX mount takes. Each pass
# writes it from the hub's ui_proxy (none: removes it); the file service reads it again whenever it changes
UI_FRONT = "serve.front"
UI_POLICY_TTL = PASS_MAX + 2 * PASS_EVERY  # old permissions cannot stay active through unbounded publication failures


def ui_addresses(values):
    """Canonicalize the same approved addresses on both sides of the local handoff."""
    if isinstance(values, str):
        values = (values,)
    if not isinstance(values, (tuple, list, set, frozenset)):
        return []
    return sorted({a.strip() for a in values if isinstance(a, str) and a.strip()})

UI_SNAPSHOT = "serve.queue"  # atomic {repo, epoch, summary, tasks} from the last scheduling or progress pass

# ---------------- commands that run on the hub ----------------
# read sets TASKQ_DRY. change and write require the caller's revision. Only change wakes the scheduler.
# Typed on another machine on the hub's host
# (both ssh None in the machine table, the hub's container set), bin/taskq runs the command line in the hub's container
# instead: HUB_EXEC [-t when stdin and stdout are terminals] -e TASKQ_BY=<user>@<host> [-e TASKQ_AT=<revision JSON>] [-e TASKQ_SEEN=<paths>] <container>
# taskq --project <the hub's repo> <words> <arguments>; elsewhere the commands that need the hub refuse (taskq.off_hub).
# A command that changes something, typed in a checkout of the project, is refused there while that checkout's commit is not
# on its origin/main, and runs on the hub once the hub's clone has it (TASKQ_AT): it asks the hub loop for a git step and
# waits for it (hub-run.json git), up to GIT_WAIT
HUB_EXEC = ("docker", "exec", "-i")
HUB_COMMANDS = {
    **{w: "read" for w in ("status", "problems", "show", "log", "progress", "jobs", "site status", "site agent", "site env", "switches", "hub get",
                           "events", "intents", "wait", "self repath")},
    **{w: "change" for w in ("nice", "stop", "resume", "retry", "rm", "move", "drain", "pause",
                             "submit", "queue", "site bundle", "site resend", "site setup")},
    **{w: "write" for w in ("note", "notify", "plan", "hub poke", "site eta", "self migrate",
                            "internal stage", "internal fetch", "internal backup", "internal pass")},
}
HUB_RAISES = {"site env": ("--build",), "intents": ("--drop",), "self repath": ("--apply",)}
HUB_ACTIONS = {"site agent": ("install", "start"), "jobs": ("stop",), "problems": ("post", "clear")}  # only the first argument selects a subcommand
HUB_BARE = ("site setup",)  # commands of HUB_COMMANDS that run where they are typed when given no arguments
GIT_WAIT = 600  # seconds a command waits for the hub's clone to have the caller's commit (TASKQ_AT)


def given(rest, opts):
    """Options of opts among rest, before a bare --."""
    rest = rest[:rest.index("--")] if "--" in rest else rest
    return [o for o in opts if any(a == o or a.startswith(o + "=") for a in rest)]


def hub_command(words, rest):
    """None when the command line runs where it is typed (its help does too), otherwise its HUB_COMMANDS mode."""
    kind = HUB_COMMANDS.get(words)
    if kind is None or (words in HUB_BARE and not rest) or given(rest, ("-h", "--help")):
        return None
    if words in ("submit", "nice", "rm", "site env") and given(rest, ("-n", "--dry-run")):
        return "read"
    if rest and rest[0] in HUB_ACTIONS.get(words, ()):
        return "change"
    if given(rest, HUB_RAISES.get(words, ())):
        return "write" if words == "self repath" else "change"
    return kind

# ---------------- for bash ----------------
def sh_vars():
    out = {"TQ_SAFE": SAFE, "TQ_TASK_LOGS": TASK_LOGS,
           "TQ_WORKER_LOGS": WORKER_LOGS, "TQ_DONE_LINE": DONE_LINE, "TQ_JSON_MARK": JSON_MARK,
           "TQ_STALE_BEAT": STALE_BEAT, "TQ_FRESH_LOG": FRESH_LOG, "TQ_BEAT": BEAT,
           "TQ_GPU_LOG_FILE": GPU_LOG_FILE, "TQ_GPU_LOG_PID": GPU_LOG_PID, "TQ_PROGRESS_FILE": PROGRESS_FILE,
           "TQ_LOG_HEAD_FMT": LOG_HEAD_FMT, "TQ_LOG_ENDED_FMT": LOG_ENDED_FMT, "TQ_LOG_NOT_STARTED_FMT": LOG_NOT_STARTED_FMT,
           "TQ_LOG_UNREADABLE": LOG_UNREADABLE}
    out.update({f"TQ_GPU_PAD_{x[1:].upper()}": x for x in GPU_PAD_FILES})  # TQ_GPU_PAD_MIB, _READY, _START
    out["TQ_LOG_PART"] = LOG_PART
    out["TQ_GPU_PAD_DIR"] = GPU_PAD_DIR
    out.update({f"TQ_ROOT_{k.upper()}": v for k, v in ROOT.items()})
    out.update({f"TQ_Q_{k.upper()}": v for k, v in QUEUE.items()})
    out.update({f"TQ_EXIT_{k.upper()}": v for k, v in EXIT.items()})
    return out


def everything():
    g = globals()
    return {k: g[k] for k in sorted(g) if k.isupper() and not k.startswith("_")}


def main(argv):
    import shlex
    if argv[:1] == ["sh"]:
        print("\n".join(f"{k}={shlex.quote(str(v))}" for k, v in sh_vars().items()))
        return 0
    if argv[:1] == ["timings"]:
        print(f"<!-- timings -->\n{timings_markdown()}\n<!-- /timings -->")
        return 0
    if argv[:1] == ["json"]:
        print(json.dumps(everything(), ensure_ascii=False, indent=1, default=lambda x: x.pattern if isinstance(x, re.Pattern) else sorted(x)))
        return 0
    print(__doc__.strip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

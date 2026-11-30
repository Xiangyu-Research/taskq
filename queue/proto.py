#!/usr/bin/env python3
"""Scheduler protocol: names, directory layout, formats, constants, exit codes and fields shared across scripts and machines live only here.
When an on-disk format changes, bump FORMAT and add the rewrite of the old format as its step in taskq self migrate (migrate.STEPS)
in the same commit; it runs once in the cutover, where every executor switches bundles together.

Standard library only, no imports of other scheduler files (site_ops.py on executors and bash scripts read it via proto.py sh).
  python3 proto.py sh     assignments for bash (eval "$(python3 proto.py sh)"), names are TQ_<UPPER>
  python3 proto.py json   the whole protocol (JSON)
  python3 proto.py timings  the README's timings table (TIMINGS), with its markers
"""
import json
import sys

VERSION = 1  # included in cross-version command output (status --json, collect --json); fields are add-only, bump only when changed

# ---------------- executor root R (the root in the machine table machines.py; relay.py creates it, the bundle's worker uses it) ----------------
ROOT = dict(
    code="code",                 # bundle code/<bundle> (relay_bundle.py, the name is a content hash)
    current="code/current",      # bundle in use (symlink; resolved when a queued job starts)
    queue="queue",               # the executor's task queue (TASKQ_DIR)
    blobs="blobs",               # data files, stored by sha256
    data="data",                 # views of each task (TASKQ_DATA)
    state="state",               # relay bookkeeping
    jobs="state/jobs",           # a resident executor's workers, run as jobs (queue/jobs.py, sites/resident.py)
    pins="state/pins",           # blobs pinned by tasks being transferred or whose view is not ready (relay.py stage writes, relay_store.py gc keeps)
    envs_ok="state/envs",        # marker that an env is built <env>.ok (sites/envs.py)
    hashes="state/hashes.db",    # sha256 cache of data files on the store (by path, size, mtime; site_ops.hashes)
    view_lock="state/view.lock",  # lock for creating and removing views
    deploy_lock="state/deploy.lock",  # lock for pushing bundles (relay.py deploy)
    tmp="tmp",                   # temp files for half-transferred files
    envs="envs",                 # envs installed on the executor (conda, venv)
    overrides="state/overrides.json",  # the executor's switches from the hub (queue/switches.py site_doc): {"drain": {worker id or "*": {value, until, why}}, "gpu_pad": {value, until, why}}; consumers/drain.py and gpu_pad.py read it
    machine="machine",           # this root's machine name, one line (relay.py deploy and self migrate write it); cfg.bundle_root takes it as the mark of a root
    format="state/format",       # this root's on-disk format stamp (FORMAT_FILE under state/, what cfg.state(FORMAT_FILE) gives there)
)
# where the scheduler core sits inside a bundle (relative to the bundle root): queued Slurm jobs and worker commands find the launcher there
BUNDLE_CORE = "scripts/taskq"
BUNDLE_DOCS = (".md", ".png", ".jpg", ".jpeg", ".gif", ".svg", ".pdf", ".ipynb", ".html", ".tex", ".bib", ".docx", ".pptx", ".xlsx")  # left out of the bundle by design: taskq check does not look for code naming them
JOBS = "jobs"  # the hub's jobs dir in its state dir (transfers, fetches, archives, env builds; queue/jobs.py)
JOB_FILES = dict(meta=".json", pid=".pid", log=".log", stop=".stop", rc=".rc")  # one job's files in a jobs dir: <id><suffix>
JOB_NEXT = ".next"  # a jobs dir's id counter
JOB_LOCK = ".lock"  # a jobs dir's lock (ids, one running job per name)
JOB_STATES = ("running", "done", "failed", "stopped", "lost")  # queue/jobs.py get
MKDIRS = ("code", "queue", "blobs", "tmp", "state", "data/logs/tasks", "data/logs/workers")  # created when relay.py first makes the root

# ---------------- on-disk format version (taskq self migrate, queue/migrate.py) ----------------
# The on-disk format this code reads and writes. Each place records the format its state is in, one line with the number:
# the hub state dir (<state dir>/FORMAT_FILE) and every executor and store root (ROOT format). Hub passes and workers of
# this code run only where the stamp says exactly FORMAT (common.format_problem); taskq self migrate runs the numbered steps
# up to FORMAT and writes the stamps. No stamp is format 0 (state from before stamps). A format change bumps FORMAT and adds
# its step to migrate.STEPS in the same commit; code of older bundles does not read the stamp.
FORMAT = 4
FORMAT_FILE = "format"
assert ROOT["format"] == ROOT["state"] + "/" + FORMAT_FILE
SNAPSHOTS = "snapshots"  # under the hub state dir: <time>-format<N>/ copies of the hub database and stamp self migrate takes before applying
SNAPSHOT_KEEP = 3        # self migrate keeps this many snapshots (the newest)


def blob(h):
    """sha256 -> relative path under the root (one blob layout: executor blobs and node-local caches alike)."""
    return f"blobs/{h[:2]}/{h}"


BLOB_STAT = ".st"       # blobs/<h2>/<h>.st: "size mtime(ns)" of a blob when ingested or received and sha256-checked; mismatch (hardlink source changed in place) -> drop and ingest again
BLOB_STAMP = "{size} {mtime_ns}"  # what a .st record holds (site_ops.stamp; the tunnel's receiving side fills it after checking a pushed blob's sha256)
PIN_TTL = 12 * 3600     # a pinned blob (state/pins/<key>.json) no longer counts as pinned after this long without an update
TMP_KEEP = 24 * 3600    # temp files with a dot in blobs (half-transferred) are kept this long
TMP = ".tmp"            # suffix of half-written files (common.tmp_of: <name>.<pid>.tmp), renamed when done
OUT_GB = 10             # GB reserved for a task's outputs (archive, results) when choosing an executor and the spec has no out_gb (refill.choose)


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
    held="tasks.held.jsonl",  # unclaimed tasks set aside while self migrate switches the bundle (nobody can claim them meanwhile)
)
CLAIM_INFO = "info"
LOCK_OWNER = "owner"      # inside the queue lock dir (QUEUE["lock"]): one line host<TAB>pid<TAB>random token (taskq.py Lock)
# fields of claims/<key>/info of a worker's claim (executor queue)
CLAIM_FIELDS = ("worker", "host", "since", "beat", "token", "log")  # log: job name in the part log (next --log-tag; same as worker when absent)

# ---------------- state of processes on an executor (TASKQ_ROOT) inside the root (cfg.state; the rest is under state/) ----------------
STATE_IN_ROOT = {"taskq": ROOT["queue"]}  # everything else -> state/

# ---------------- marker files ----------------
INCOMPLETE = ".incomplete"     # a dir half created (relay making a view); any level means missing
MANIFEST = "MANIFEST.json"     # fetched result: written last, only present when the fetch is complete (relay_transfer.py)
RELAY_INBOX = ".relay_in"      # half-fetched results in the store data dir .relay_in/<safe key> (site_ops.py pull)
STAGE_DIR_PREFIX = "taskq_stage_"  # input copy on node-local disk $TMPDIR/taskq_stage_<job> (inputs.py, run_task.sh, consumers/slurm.py)
GPU_PAD_FILES = (".mib", ".ready", ".start")
# GPU pad and worker handshake in this account's private dir (0700): <GPU_PAD_DIR><uid>/<job>{.mib,.ready,.start} (gpu_pad_base)
GPU_PAD_DIR = "/tmp/taskq_gpu_pad_"


def gpu_pad_base(job, uid):
    """Handshake prefix of a job's GPU pad (in this account's private dir GPU_PAD_DIR<uid>)."""
    return f"{GPU_PAD_DIR}{uid}/{job}"


# ---------------- logs ----------------
TASK_LOGS = "logs/tasks"       # under the data dir: part logs <safe key>__<job>_part<part>.log
WORKER_LOGS = "logs/workers"   # workers, GPU pad, Slurm's %x_%j.out
LOG_PART = "part"
SEGLOG_CACHE = "logs/seglogs.json"  # under the data dir: what collect last read from each part log (spec.seg_logs), so unchanged logs are not reread
PROGRESS_FILE = "PROGRESS.json"  # in a task's out dir: {"done": n, "total": m}, written by its command (path in TASKQ_PROGRESS)
PROGRESS_CACHE = "logs/progress.json"  # under the data dir: {out dir: [[time, done], ...]} collect saw in each PROGRESS_FILE (spec.progress_points)
PROGRESS_KEEP = 6 * 3600  # PROGRESS_CACHE keeps points this recent (spec.eta_at uses the last 3 h)
DONE_LINE = "DONE"             # a part log line starting with it = done (run_task.sh writes, spec.py reads)
STALL_LINE = "STALLED"         # a part log line starting with it = stopped by the worker as stalled (consume.py writes and counts)

# ---------------- GPU usage records (monitor/gpu_log.sh writes; run_task.sh's TASK_GPU_IDLE and the pass read) ----------------
GPU_LOG_SUB = "gpu_usage"        # in this machine's own state dir (cfg.machine_state: its root's state/ when the table gives it a root); override with GPU_LOG_DIR
GPU_LOG_FILE = "gpu_%Y-%m.csv"   # one per month (strftime)
GPU_LOG_PID = "gpu_log.pid"      # in the GPU log dir: pid of the running gpu_log.sh, locked (flock) while it runs; on_boot.sh checks the lock
# ---------------- pushes to the phone (monitor/push.py; the hub's deployment sets TASKQ_PUSH_URL, TASKQ_PUSH_DETAIL) ----------------
PUSH_URL = "https://ntfy.sh"
PUSH_TOPIC = "~/.config/taskq/ntfy_topic"  # file holding the channel name (the name does not go in a repo)
PUSH_TOKEN = "~/.config/taskq/ntfy_token"  # file holding an access token, sent as Authorization: Bearer when it exists
# ---------------- the @reboot log (cfg.boot_log) ----------------
LOGS = "logs"                    # in this machine's own state dir
BOOT_LOG = "on_boot"             # the machine's @reboot output (agent clock from setup.sh), in LOGS
BOOT_ID = "/proc/sys/kernel/random/boot_id"  # changes at every boot (the digest's K line; sync/agent.py keeps a copy, it runs alone)

# ---------------- key -> filename ----------------
SAFE = "__"


def safe(key):
    """key -> filename (claim records, stops, part logs)."""
    return key.replace("/", SAFE)


def task_log(key, job, part=1, kind="part"):
    """Path of a part log relative to the data dir."""
    return f"{TASK_LOGS}/{safe(key)}{SAFE}{job}_{kind}{part}.log"


# ---------------- JSON read back over ssh ----------------
JSON_MARK = "@@JSON "  # only the line starting with it is read (spec.json_out / json_in)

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
STOP_POLL = 5          # a worker looks for stop requests (taskq stop) of its running tasks this often
STOP_WAIT = 20         # then it gives the stopped training this long to exit before SIGKILL, and releases the task
STALL_WINDOW = 7 * 86400  # a task that stalls again within this long of an earlier stall (its part logs) records a failure
UNREADABLE_WAIT = 10 * 60  # a task whose data disk could not be read is released and not claimed by that worker again for this long
# old bundle cleanup (relay.deploy cleans the root's code/, relay_bundle.prune cleans bundles built on the hub)
CODE_KEEP = 3                # keep the most recent bundles besides the one in use
SWITCH_HOLD_S = 90           # self migrate: after switching an executor's bundle, keep unclaimed tasks aside this long (a worker of the old bundle that checked the bundle just before can still claim once)
CODE_KEEP_S = 4 * 86400      # bundles under the root's code/ touched within this long are kept (running workers touch theirs every loop)
CODE_CLAIM_SLACK = 3600      # also keep bundles touched since this long before the earliest claim among tasks still claimed: a task that keeps running after a switch still uses its claim's bundle
# retries: each list holds the waits (seconds) before automatic retry 1, 2, ...; once it is used up the failure needs you.
# A task that failed on an executor keeps its claim there: a failure of a class in RETRY_CLASSES is run again there after each wait
# from the failure; any other class needs you at once (relay.plan)
RETRY_CLASSES = ("killed", "oom")
RETRY_WAITS = (30 * 60, 90 * 60, 270 * 60)  # a failure of a class in RETRY_CLASSES is run again on its executor after each wait
WORKER_WAITS = (0, 30 * 60, 60 * 60)  # a pueue worker whose task failed is started again after each wait (refill.pueue_plan)
XFER_WAITS = (0, 0)          # a failed transfer (stage / fetch) of one claim is queued again after each wait (since the bundle last changed; relay.again)
RETRY_KEEP = 3 * 86400       # automatic retries further apart than this count from zero again
DRAIN_FAILS = 3              # this many different tasks failing on one executor within DRAIN_WINDOW (counted since its drain last
                             # changed) drain it (soft) with the reason and a pushed problem, until taskq drain <machine> --clear
DRAIN_WINDOW = 3600          # the window of DRAIN_FAILS
DRAIN_BY = "relay"           # the switch's by for an automatic drain
# failure classes from the failure record: the end of the part log and the reason (first match wins; none: "error")
FAIL_CLASSES = (("oom", r"out of memory|OutOfMemoryError|CUDA error: out of memory|MemoryError|oom-kill|Cannot allocate memory"),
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
FETCH_LATE = 3600            # a fetch/archive that succeeded this long ago while the hub still does not see the task done is reported
NOSLOT_ALERT = 3 * 3600      # a claim this old that still cannot be staged (no CPU job slot) is reported
VIEW_KEEP = 6 * 3600         # input views built this recently are kept (a task just staged, not added yet, or just released)
ORPHAN_KEEP = 24 * 3600      # an orphan blob on the store is removed once its last change (ctime: its other link went away) is this old
ORPHAN_GC_TIMEOUT = 1500     # the orphan sweep (a hub IO job the daily upkeep queues) walks the store's whole data and blob dirs (cold metadata: 10+ minutes)
MISSING_TIMEOUT = (600, 0.05)  # site_ops missing before staging: seconds, plus this many per file (one stat each, slow on cold metadata)
SITE_STATUS_TIMEOUT = 90     # reading an executor's status: skip it this pass when its storage hangs this long
JOB_WAIT = 600               # srun -I: most a command run in a CPU job (machines.py transfer_job) waits to be scheduled
LIVE = "~/.config/taskq/live.json"  # the hub's live project {repo, origin, t}: each pass writes it; the file service makes documents and runs commands there (sync/runs.py)
SPEC_MAX = 120 * 1024        # bytes: most a sent spec holds (workers pass it on stdin; it still fits in one command-line argument, Linux allows 128 KB, for run_task.sh --spec <JSON> by hand)
WATCH_EVERY = 30             # an executor's agent runs the queue digest (taskq internal digest) this often (agent watch)
WATCH_SCHED_EVERY = 120      # an executor's agent runs the scheduler digest (the executor adapter's digest_cmd) this often on a Slurm executor
PASS_SLOW = 10 * 60          # a pass longer than this is reported: events waited behind it
PASS_MAX = 30 * 60           # hub run kills a pass still running after this long
AGENT_REVIVE = 5 * 60        # an agent silent this long is restarted by the next pass
AGENT_DOWN = 30 * 60         # an agent silent this long is reported
SAY_AGAIN = 60               # the file service logs the same refused request to serve.log at most this often
AGENT_STALE = 2 * 60         # a machine whose agent has not called for this long is unreachable: xssh exits 255 at once
AGENT_CATCHUP = 10 * 60      # clock entries missed while the agent was down still run, once each, when due this recently (sync/agent.py keeps a copy)
HUB_STEP = 60                # hub run's own step (taskq site setup when needed, its clock, the file server, hub-run.json) runs this often
HUB_LATE = 3 * HUB_STEP      # taskq hub run --check (the container's health check) fails when the last step is older than this
JOB_KEEP = 24 * 3600         # an ended job is pruned this long after it ended, unless it is the newest of its name and failed
EVENTS_BACK = 24 * 3600      # taskq events without --since, -n or --key reaches back this far
STAGE_RETRY = 10 * 60        # a stage that found no slot (exit stage_later) is tried again after this long
HUB_WATCH = 5                # hub run reads the hub's own pueue (IO jobs ending) this often
DEBOUNCE = 3                 # hub run starts a pass this long after the first change it has not handled (a burst of commands makes one pass)
PASS_GAP = 20                # hub run starts a pass at least this long after the last one ended
CRASH_BACKOFF = (60, 30 * 60)  # a pass that failed is tried again after the first wait, doubled each time up to the second
FLOOD_MAX = 20               # a machine whose watch wakes the hub more often than this in an hour is followed with a backoff instead
FLOOD_BACKOFF = 10 * 60      # the longest wait of that backoff
WATCH_STALL = 3              # a watch entry that has not ended for this many of its intervals is reported, and that machine read
PROGRESS_EVERY = 30 * 60     # while tasks run, a progress pass (observation only) runs this often
GIT_EVERY = 5 * 60           # hub run checks the core's and the project's origin for new commits this often
GIT_ALERT = 2 * 3600         # hub run reports failing origin checks once they have failed this long
ETA_EVERY = 30 * 60          # with Slurm executors, the queue snapshot for taskq site eta is recorded this often
HOUSEKEEP_EVERY = 24 * 3600  # daily upkeep: compact the hub database, prune bundles, sweep the store's orphan blobs
HEARTBEAT_EVERY = 10 * 60    # TASKQ_HEARTBEAT is fetched this often while hub run is healthy
PROBLEM_KEEP = 6 * 3600      # a state problem that went away is remembered this long: back within it (flapping) it is not pushed again;
                             # back later it is a new problem (pushed again)
PUEUE_LIVE = ("Running", "Queued", "Stashed", "Paused", "Locked")  # pueue task statuses that are not finished


# the time constants the READMEs refer to by name; their values are in the README's timings table (python3 proto.py timings)
TIMINGS = ("DEBOUNCE", "PASS_GAP", "PASS_SLOW", "PASS_MAX", "CRASH_BACKOFF", "HUB_WATCH", "WATCH_EVERY", "WATCH_SCHED_EVERY",
           "WATCH_STALL", "FLOOD_MAX", "FLOOD_BACKOFF", "AGENT_REVIVE", "AGENT_DOWN", "STAGE_RETRY", "PROGRESS_EVERY", "GIT_EVERY",
           "GIT_ALERT", "ETA_EVERY", "HOUSEKEEP_EVERY", "HEARTBEAT_EVERY", "RETRY_WAITS", "WORKER_WAITS", "XFER_WAITS", "RETRY_KEEP",
           "DRAIN_FAILS", "DRAIN_WINDOW", "BEAT", "STALE_BEAT", "FRESH_LOG", "SITE_FRESH", "FETCH_LATE", "PROGRESS_KEEP", "DEVICE_SKEW",
           "RUN_WAIT", "RUN_IDLE", "RUN_GRACE", "RUN_RETRY", "API_CACHE", "API_TIMEOUT", "API_WAIT", "API_STALE", "API_OPS_BACK",
           "STOP_POLL", "STOP_WAIT", "STALL_WINDOW", "UNREADABLE_WAIT", "AGENT_STALE", "AGENT_CATCHUP", "HUB_STEP", "HUB_LATE",
           "SAY_AGAIN", "JOB_KEEP", "EVENTS_BACK", "INTENT_KEEP", "SUMMARY_WINDOW", "RUN_MOST", "RUN_KEEP", "RUN_TREES")
COUNTS = ("WATCH_STALL", "FLOOD_MAX", "DRAIN_FAILS", "RUN_MOST", "RUN_TREES")  # in TIMINGS but counts, not seconds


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
    return float(m.group(1)) * dict(s=1, m=60, h=3600, d=86400)[m.group(2) or "s"]


def hours(sec):
    """A duration for people: 10800 -> "3 hours"."""
    h = sec / 3600
    return f"{h:g} hour{'' if h == 1 else 's'}"


def worker_holds(a, now):
    """A task entry of taskq status (local_status) is still held by a worker there: it names a worker whose heartbeat or task
    log is fresh (the claim_alive rule on what status reports). A done marker under a held task means results are still being written."""
    return bool(a.get("worker")) and (now - (a.get("beat") or 0) < STALE_BEAT
                                      or (a.get("task_log_age") is not None and a["task_log_age"] < FRESH_LOG))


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
S_FAILED, S_INPUT, S_STOPPED, S_BAD, S_DONE = "failed", "input", "stopped", "bad", "done"
assert {S_FREE, S_CLAIMED, S_BUSY, S_STALE, S_FAILED, S_INPUT, S_STOPPED, S_BAD, S_DONE} == set(STATES)
UNCLAIMED = (S_FREE, S_STALE)  # unclaimed and claimable

# ---------------- exit codes ----------------
EXIT = dict(
    # taskq.py
    next_ok=0, nothing=10, wait=11, paused=12, lost=13,  # next / beat --strict; 12 also: data dir unreadable, or on-disk format not this code's
    refused=3, gone=4,                                   # remove
    no_queue=2,                                          # not on the hub and no local queue
    spec_refused=2,                                      # add: a spec it cannot read (add --update-only: lines REPLACE_REFUSED)
    # run_task.sh
    run_done=0, run_failed=1, run_bad=2, run_not_done=3, run_missing=4, run_unreadable=5, run_term=143,
    # spec.py done
    done_yes=0, done_no=1, done_bad=2, done_unreadable=5,
    # relay.py stage
    stage_later=75,
    # taskq internal pass: another pass holds the pass lock (taskq hub run tries again shortly)
    pass_busy=76,
    # relay_remote.op: the bundle in use on that machine has no such script or operation (older bundle)
    old_bundle=66,
    # taskq hub get (monitor/hubapi.py), and a command the hub refused for a signed-in machine (sync/hubclient.py): API_ERRORS
    # bad_request and not_allowed, not_found, forbidden
    api_bad=2, api_none=4, api_forbidden=3,
    # common.run: timeout, failed to start
    timeout=124,
)

REPLACE_REFUSED = "cannot replace: "  # add --update-only: this line prefix, then "<key>: <why>", for each spec it cannot read

# ---------------- field tables ----------------
# taskq.local_status() per task (beyond a line of tasks.jsonl)
STATUS_FIELDS = ("spec", "state", "note", "worker", "host", "since", "assigned", "input_since", "beat", "log_age",
                 "task_log_age", "out_age", "failures", "skipped_by", "progress",  # progress: half-done on this machine (taskq.has_progress)
                 "fail_tail",  # fail_tail: the last failure's log tail (FAIL_TAIL_FIELDS) or None
                 "retry_at")  # retry_at: {executor: when the hub runs it again there after its failure}
STATUS_TOP = ("enabled", "tasks", "recent_failures", "paused", "recent_skips")
TASK_FIELDS = ("order", "nice", "key", "exp", "recipe", "params", "spec", "added")  # a line of tasks.jsonl; added: when it entered this queue
# third item of released/<key>: why it was released (taskq.py records it from release's arguments; worker calls do not change)
RELEASE_WHY = dict(back="back",        # normal release: stopped, time limit, stalled, not training this round
                   failed="failed",    # release --failed
                   skip="skip",        # release --skip: this machine cannot run it
                   missing="missing")  # missing: missing inputs
# taskq status --help: what the --json fields mean (test_protocol: every name in STATUS_TOP, TASK_FIELDS, STATUS_FIELDS,
# OVERVIEW_TOP, OVERVIEW_TASK and OVERVIEW_TASK_QUEUE is described)
STATUS_DOC = (
    ("taskq status --json: the hub queue", dict(
        enabled="the hub queue's master switch is on (tasks are sent out); always true for an executor's queue",
        tasks="one entry per task, fields below",
        recent_failures=f"tasks whose failure was recorded in the last {hours(DRAIN_WINDOW)}",
        paused="claiming is refused (the on-disk state is not in this code's format)",
        recent_skips="{executor: how many tasks it released as unable to run in the last 24 h}")),
    ("each task", dict(
        order="position it was added in", nice="priority, lower runs first", key="task id", exp="experiment table entry (null: added by recipe or sheet)",
        recipe="recipe name", params="recipe parameters", spec="the resolved spec (null when it cannot be resolved)",
        added="when it entered this queue (seconds)",
        state="free | claimed | stale (claim expired) | busy (its part log moves outside the queue) | input (missing inputs) | stopped | failed | done | bad (spec unreadable)",
        note="state in words: who holds it, why it stopped, what is missing", worker="claiming job or executor", host="host of that job",
        since="claimed at (seconds)", assigned="executor it is assigned to (claimed by the hub for an executor)",
        input_since="missing inputs recorded at (seconds)", beat="last heartbeat (seconds)", log_age="seconds since its part log changed",
        task_log_age="seconds since the claiming job's own log changed", out_age="seconds since its output dir changed (claimed tasks)",
        failures="1 while its failure record is there (failed, or on the hub: failed on its executor), else 0", skipped_by="executors that released it as unable to run it (taskq retry clears it)",
        progress="half-done somewhere (has epochs or a checkpoint)", fail_tail="the last failure's log tail, or null",
        retry_at="{executor: when (seconds) the hub runs it again there after its failure}; empty: not retried automatically, it needs you (taskq retry)")),
    ("taskq status --all --json: every task with its copies (overview.py)", dict(
        version="format version", now="when it was built", hub="hub machine", data="data dir", queue="hub queue switch and readability",
        sources="where state was read and when", machines="each machine: reachable, GPUs, pueue", tasks="one entry per task, fields below",
        health="the last pass's problems (taskq problems --json fields)", code="code version")),
    ("each task (--all)", dict(
        key="task id", exp="experiment", recipe="recipe", params="parameters", names="experiment names filled in", owner="always null",
        out="output dir", checkpoint="always null (recipes do not name a checkpoint file)", queue="its hub queue entry: rank, state, nice, assigned, note, worker, host (null: not queued)",
        copy="the best copy of its results: where, epochs, last, metrics", total="rounds in all", progress="fraction done (0-1)",
        eta="expected finish (seconds)", parts="training parts (part logs)", commits="code commits it ran with",
        word="where it is in plain words, as taskq status shows it", where="machine it runs on or waits at", since="started there (seconds; null unless running)")),
    ("its queue entry (--all)", dict(
        rank="position among unfinished tasks", state="hub queue state (above)", nice="priority", assigned="executor",
        note="state in words", worker="claiming job", host="host")),
)

COLLECT_FIELDS = ("key", "out", "done", "log", "progress", "info", "metrics", "resume", "trained")  # spec fields spec.collect wants
COLLECT_TOP = ("tasks", "seglogs", "stuck", "errors")  # result of spec.collect
COLLECT_TASK = ("runs", "final", "metrics", "debug", "resumable")  # per task
SEGLOG_FIELDS = ("name", "first", "trained")
LOG_HEAD_CODE = r"code (\S+?),"  # how the code commit appears in the first part log line (run_task.sh writes; regex)

# experiments.py list --json / tasks --json: one JSON line, callable objects by name, other objects as {"type": class name, attributes…}
EXP_LIST_TOP = ("version", "experiments", "final")      # experiments: loaded experiment table entries (schema.EXP_FIELDS, meta flattened, fields, rq); final: FINAL steps
EXP_TASKS_TOP = ("version", "tasks")
EXP_TASK_FIELDS = ("key", "exp", "recipe", "params", "each", "short", "label", "names", "spec")  # label: task name in the hub pueue label
# cli_json.py (taskq exp steps): each task's steps in flow/compile.py instances (task), experiment level (group), FINAL (final), command filled from names
EXP_STEPS_TOP = ("version", "data", "steps", "errors")  # errors: problems pushing the experiment table to instances (flow.errors)
# id: instance id; out: outputs (the first is the main dir); inputs: declared inputs (expanded); done: with --done, whether done files are present under the first output;
# needs: with --needs, inputs printed by inputs_cmd; null when not asked or absent
EXP_STEP_FIELDS = ("level", "exp", "key", "id", "name", "cmd", "names", "out", "inputs", "done", "needs", "error")

# cli_json.py (taskq machines show): values the core computes from the machine table
MSHOW_TOP = ("version", "hub", "machines", "specs")
MSHOW_MACHINE = ("name", "label", "scheduler", "roles", "executor", "paused", "kinds", "workers", "worker_cmds", "groups", "root",
                 "root_q", "ready_envs", "activate", "task_sh")
# workers: mtab.workers list; worker_cmds: {worker id: pueue add command to start it} (pueue executors); groups: {group: [slots, GPUs, env]};
# paused: current pause reason in PAUSE or null; ready_envs: envs usable without a built marker; task_sh: statements spec shell adds on this machine
MSHOW_SPEC = ("hash", "base", "torch", "error")  # torch: {variant: index_url}; error: why the description is unreadable, null when fine

# cli_json.py (taskq spec export / import): sent by relay plugins, checked on fetch
RELAY_EXPORT_TOP = ("version", "params", "files", "texts", "views", "outs", "cleanup", "logs")  # logs: part log filename prefixes
RELAY_IMPORT_TOP = ("version", "written")

# overview.py --json: all state a summary like the ledger needs, one JSON line
OVERVIEW_TOP = ("version", "now", "hub", "data", "queue", "sources", "machines", "tasks", "health", "code")
OVERVIEW_MACHINE = ("name", "label", "scheduler", "ok", "why", "gpus", "pueue")  # gpus: [{gpu, uuid, util, mem, apps: [{pid, mem, args}]}]
OVERVIEW_TASK = ("key", "exp", "recipe", "params", "names", "owner", "out", "checkpoint", "queue", "copy", "total", "progress",
                 "eta", "parts", "commits", "word", "where", "since")  # word, where, since (start on the executor, seconds; null unless running): taskstate.py (as taskq status shows it)
OVERVIEW_TASK_QUEUE = ("rank", "state", "nice", "assigned", "note", "worker", "host")  # rank: position among unfinished tasks in the hub queue (1-based)
# taskq wait (monitor/wait.py): --until name -> the task words (TASK_WORDS keys) that count as reached; a task in another settled word
# ends the wait early; exit codes, first that applies: timeout, gone (a key not known, or removed from the queue without results), other, reached
WAIT_UNTIL = dict(running=("running", "overdue", "back", "done"), done=("done",), failed=("failed", "bad"),
                  settled=("done", "failed", "bad", "stopped"))
WAIT_SETTLED = ("done", "failed", "bad", "stopped")
WAIT_EXIT = dict(reached=0, other=1, usage=2, gone=4, timeout=124)
WAIT_POLL = (60, 600)  # first interval, cap (doubles each time)
WAIT_TIMEOUT = 24 * 3600

OVERVIEW_COPY = ("where", "source", "final", "epochs", "start", "last", "runs", "metrics", "debug", "resumable")
OVERVIEW_PART = ("name", "job", "part", "machine", "trained", "commit")  # part log: job, part number, machine, at least one round done, code commit
OVERVIEW_PROBLEM = ("id", "msg", "level", "kind", "first", "active", "notified", "plain", "type",  # kind: event | state; plain: push text in plain words (plain.problem); type: alert_type(id)
                    "cause", "push", "members")  # cause: alert_cause (pushed as one line); push: this problem is pushed at all; members: problems with the same cause
SUMMARY_WINDOW = 24 * 3600  # taskq status (monitor/summary.py): "due in the next" / "last" window
SUMMARY_OVERDUE = 3600  # a running task this far past its estimated finish is listed under "Needs you"
# where a task is, in plain words (queue/taskstate.py, the one rule; taskq status, taskq status --all --json word, the progress
# snapshot); in this order on the screen
TASK_WORDS = dict(overdue="overdue", running="running", sending="being sent", waiting="waiting there",
                  back="done, coming back", failed="failed", missing="missing inputs", stopped="stopped", bad="spec unreadable",
                  not_sent="not sent yet", not_queued="not queued yet", done="done")
TOTAL_INFO = "num_epochs"  # key in INFO for "total rounds" (used when runs have no total; overview total, progress, eta)

# ---------------- alerts (problem ids in health.py; plain.py explains them by kind) ----------------
# id = kind:<args>…, args joined with ":" in the order below; a problem with the same id is pushed once
ALERTS = dict(
    down=("machine",), unread=("machine",), readerr=("machine",), collect=("machine",), code=("machine",), taskq=("machine",),
    tqoff=("machine",), tqblocked=("key",), tqroom=("key",), pueued=("machine",), pueue=("machine", "id", "end"),
    disk=("machine",), gpulog=("machine",), boot=("machine", "time"),
    site=("machine", "sub", "key"), topup=("machine", "qos", "kind"), advance=("step", "who"),
    relaystage=("key",), relayfetch=("key",), relay=("machine",), feed=("sub", "machine"),
    relayadd=("machine", "op", "key"),
    relaytask=("key",),
    health=("sub", "machine"),  # scheduling itself (slow: the last pass took longer than PASS_SLOW; git: the hub's origin checks fail; flood: a
    # machine's changes wake the hub too often; watch: a machine's watch stopped reporting)
    revive=("sub",),  # automatic pueued recovery (AUTO["revive"]) failed
    db=("machine",),  # the hub database cannot be written
    agent=("machine",),  # a machine's resident agent has not called the hub, or the file service the agents call is not answering (sync/agent_box.py)
    web=("machine",),  # the hub's ui_proxy could not be handed to the file service (sync/web.py record)
    quick=("machine",),  # the store's standing temporary tunnel (quick) is not ready while an executor transfers over it
    intent=("id",),  # taskq rm / move failed or gave up this pass, or its step raised (queue/intents.py)
)


# how each alert type is pushed (health.update; a type not listed: pushed, its own cause). push=False: only listed by taskq problems
# (a problem's data push overrides it: alert_push).
# cause: a template over the id's parts (named as in ALERTS) and the problem's data; problems with the same cause go out as one
# line, pushed again only when their number doubles or their level rises (a cause unseen for PROBLEM_KEEP starts over);
# a template whose fields are missing falls back to the id
ALERT_RULES = dict(
    notice=dict(push=False),
    tqroom=dict(cause="tqroom:{places}"),
    tqblocked=dict(cause="tqblocked:{places}"),
    relaytask=dict(cause="relaytask:{error}"),
    relayfetch=dict(cause="relayfetch:{machine}:{step}"),
    relaystage=dict(cause="relaystage:{machine}:{step}"),
    relayadd=dict(cause="relayadd:{machine}:{op}"),
    site=dict(cause="site:{machine}:{sub}"),
    advance=dict(cause="advance:{step}"),
    pueue=dict(cause="pueue:{machine}:{step}"),
)


def alert_id(kind, *args):
    """A problem's id: its type (a key of ALERTS, such as notice or site), then its parts, joined by ':'."""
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
    """Whether this problem is pushed at all: its data's push when set (a notice set with --push), else its type's ALERT_RULES push."""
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


# ---------------- env vars (TASKQ_*): who sets them, what they mean; kind = run (set in production) / test (tests only; thresholds keep their defaults in production) ----------------
ENV = dict(
    TASKQ_AGENT_STALE=("test", "seconds without a call from a machine's agent before xssh treats it as unreachable (default AGENT_STALE; sync/agent_box.py)"),
    TASKQ_AGENT_GONE=("test", "seconds a caller's .alive may go stale before the agent stops its command (default 30)"),
    TASKQ_AGENT_CLAIM=("test", "seconds a command may wait for the agent to pick it up (default 60)"),
    TASKQ_AGENT_WAIT=("test", "seconds one long poll of the agent may hang on the hub (default 25; sync/agent.py)"),
    TASKQ_AGENT_ALIVE=("test", "seconds between the agent's reports of running commands (default 10)"),
    TASKQ_AGENT_HOME=("test", "home dir of the agent's files instead of ~ (tests only)"),
    TASKQ_AGENT_CODE=("test", "the agent.py the hub serves instead of sync/agent.py (tests only)"),
    TASKQ_AGENT_URL=("test", "the hub address taskq site agent install gives the agent instead of the store's transfer (tests only)"),
    TASKQ_REAL_SSH=("test", "the ssh xssh runs for machines without an agent (default ssh; tests point it at a fake)"),
    TASKQ_DATA=("run", "this process's data dir (run_task.sh, worker_start.sh set it from cfg.data_dir for the task's command); when unset cfg.data_dir derives it from TASKQ_ROOT or the store's data"),
    TASKQ_ROOT=("run", "process on an executor: this machine's root (set by pueue worker commands, worker.sbatch, relay_remote.prefix); queue, state and data dir derive from it (cfg.state, cfg.data_dir)"),
    TASKQ_DIR=("test", "queue dir (tests only); when unset cfg.state('taskq'); when set the on-disk format stamp is not checked (common.format_problem)"),
    TASKQ_QSTORE=("test", "db / files: keep the hub queue in the hub database or in the queue dir whatever qstore.hub_db() would pick (tests only)"),
    TASKQ_CONFIG=("run", "config dir (machines.py); when unset the project's .taskq.toml config, or <project>/config without .taskq.toml (cfg.py)"),
    TASKQ_PLUGINS=("run", "plugins dir; when unset the project's .taskq.toml plugins (cfg.py)"),
    TASKQ_STATE=("run", "root of the state dir; when unset the state setting in .taskq.toml (cfg.py)"),
    TASKQ_REPO=("run", "the user's repo root; when unset: <repo> if the core is embedded in <repo>/scripts/taskq, otherwise project.py finds the project, else the core itself"),
    TASKQ_PROJECT=("run", "the user's project root (with .taskq.toml, whose settings cfg.py reads); when unset searches upward from the current dir (project.py)"),
    TASKQ_PUSH_URL=("run", "hub deployment: the push server (ntfy; default PUSH_URL); https only, except on this machine"),
    TASKQ_PUSH_DETAIL=("run", "hub deployment: 0 = a push says only how many items need attention, never task names, paths or error text"),
    TASKQ_HEARTBEAT=("run", "hub deployment: URL taskq hub run fetches every so often while its passes succeed, so an outside service (a dead-man's switch) alerts when they stop"),
    TASKQ_HOME=("run", "where install.sh clones taskq (default ~/.local/share/taskq)"),
    TASKQ_ORIGIN=("run", "where install.sh clones from (default the GitHub repo)"),
    TASKQ_GPU_PAD=("run", "0 = no GPU pad for this job (set by inference and analysis scripts)"),
    TASKQ_GPU_PAD_STARTED=("run", "GPU pad already started (set by gpu_pad_start.sh to avoid starting twice)"),
    TASKQ_LIB=("run", "the scheduler core's queue/ dir (run_task.sh sets it for the task's command and puts the core's bin/ first on PATH)"),
    TASKQ_TASK=("run", "key of the task whose command this process runs (run_task.sh sets it for the command); hub queue edits (HUB_EDITS) and hub database writes (note, notify, notice) refuse to write under the executor root TASKQ_ROOT points at when it is set"),
    TASKQ_PROGRESS=("run", "where the task's command may write its progress, {\"done\": n, \"total\": m} (run_task.sh sets it to <out>/PROGRESS_FILE)"),
    TASKQ_ENVS=("run", "envs a worker may claim (comma separated); when unset machines.py's envs"),
    TASKQ_PROG=("run", "command name bin/taskq passes to bash scripts (such as taskq boot), used in usage and errors; scripts unset it after reading"),
    TASKQ_PASS=("run", "1 = this process is a scheduling pass or runs under one (taskq hub run sets it): commands it runs do not wake the hub again"),
    TASKQ_MACHINE=("run", "which machine in the machine table this is (set by pueue worker commands, worker.sbatch, relay_remote.prefix, the boot step and revive); when unset the unique hostname match"),
    TASKQ_HEAD_CMD=("test", "replaces the command that reads the code version"),
    TASKQ_GPU_PAD_SCRIPT=("test", "replaces gpu_pad.py"),
    TASKQ_GPU_PAD_BASE=("test", "replaces the GPU pad handshake prefix (gpu_pad_base: <GPU_PAD_DIR><uid>/<job>)"),
    TASKQ_TEST_FAKEBIN=("test", "dir holding fake commands"),
    TASKQ_LAST=("test", "replaces the state dir's last"),
    TASKQ_LOCK_WAIT=("test", "retry interval while waiting for a lock (seconds, default 0.5)"),
    TASKQ_LOCK_KEEP=("test", "how often a held queue lock is touched (seconds, default 30)"),
    TASKQ_STALE_BEAT=("test", "replaces STALE_BEAT"),
    TASKQ_FRESH_LOG=("test", "replaces FRESH_LOG"),
)
# consumer (consume.py) thresholds (test), defaults in consume.py's Worker.__init__
for _k in ("ADD_AFTER", "UTIL_MAX", "MIN_LEFT", "PATIENCE", "ERR_MAX", "IDLE_MAX", "IDLE_POLL", "IDLE_EXIT", "EARLY_FAIL",
           "FAIL_WINDOW", "STALL_MAX", "GIVEUP", "BEAT", "POLL", "STOP_POLL", "STOP_WAIT", "TERM_WAIT"):
    ENV["TASKQ_" + _k] = ("test", "consume.py threshold, default in Worker.__init__")
# consumer bundle switch: the old process writes its tasks as JSON into TASKQ_HANDOFF and execs the new bundle's worker_start.sh, which takes over
HANDOFF = 1                # handoff format version; a new process accepts only the same version, otherwise the claim expires and someone else can take it
HANDOFF_TOP = ("v", "t0", "changed", "excl", "later", "fail_at", "tasks", "idle_since")  # idle_since: when the worker went idle,
# so IDLE_EXIT keeps counting across a bundle switch; missing → counted from the switch
HANDOFF_TASK = ("pid", "key", "token", "started", "outdir", "safe", "jtag", "stalled", "why", "sid", "zomb", "ended")
ENV["TASKQ_HANDOFF"] = ("run", "tasks handed by the old consumer to the new one on a bundle switch (JSON, fields in HANDOFF_TOP / HANDOFF_TASK); worker_start.sh keeps going without a worker env when set")
ENV["TASKQ_ADMITTED"] = ("run", "1 = the consumer checked the GPU before claiming (gpu_idle plugin); run_task.sh no longer waits for it")
ENV["TASKQ_STAGE_ROOT"] = ("run", "node-local staging root (set by the consumer's slurm plugin); run_task.sh copies inputs there only when set")
ENV["TASKQ_DB"] = ("run", "hub database file (db.py); default <state dir>/taskq.db")
ENV["TASKQ_LOGIN"] = ("run", "this machine's login to a hub instead of LOGIN (sync/hubclient.py)")
ENV["TASKQ_BY"] = ("run", "who a command runs for, recorded as by in what it changes (EV_OP events, switches); a run on the hub sets it to the device; default <user>@<host>")
ENV["TASKQ_RUN"] = ("run", "the run (RUN_ID) a command runs in on the hub for a signed-in machine (sync/runs.py sets it): recorded in its EV_OP events; a command in a run never goes to a hub itself")
ENV["TASKQ_DRY"] = ("run", "1 = this process and its children only read (set by bin/taskq for READ_ONLY commands and by taskq plan): a hub database older than this code is migrated in a private copy, never in place (db.dry_path)")
# local executor (a machine in machines.py with ssh=None that is also the hub): the hub process's own variables are not passed to it (as when
# sshing elsewhere), otherwise its worker and taskq.py would use the hub's config, data dir and queue. relay_remote.site_argv and sites/pueue.py worker commands strip them
HUB_ONLY_ENV = ("TASKQ_CONFIG", "TASKQ_PLUGINS", "TASKQ_REPO", "TASKQ_PROJECT", "TASKQ_DATA", "TASKQ_DIR", "TASKQ_STATE",
                "TASKQ_LIB", "TASKQ_ENVS", "TASKQ_MACHINE", "TASKQ_LAST", "TASKQ_TASK")
ENV["TASKQ_TEST_SETUP_BUNDLE"] = ("test", "the command taskq site setup <name> runs instead of relay.py bundle, given the name (tests that cannot push a bundle)")
ENV["TASKQ_SWITCH_HOLD"] = ("test", "seconds self migrate keeps unclaimed tasks aside after switching a bundle (default SWITCH_HOLD_S)")
ENV["TASKQ_FORMAT_ANY"] = ("test", "1 = skip the on-disk format stamp check (tests that build state by hand; testdata/fixture.py and fixture.sh set it)")
# gpu_pad.py arguments (test), defaults on its command line
for _k in ("FLOOR_MIB", "TARGET_MIB", "HIGH_MIB", "CHUNK_MIB", "MIN_FREE_MIB", "MIN_TRAIN_MIB", "MIN_TOTAL_MIB", "INTERVAL",
           "SETTLE", "START_HOLD", "RETRY_DELAY", "MAX_FAILS", "RESET_AFTER"):
    ENV["TASKQ_GPU_PAD_" + _k] = ("test", "gpu_pad.py argument, default on its command line")

# ---------------- env vars of workers and tasks (not TASKQ_*: a task's own command reads several of them) ----------------
# role -> (name, kind as in ENV, who sets it and what it means). A worker inherits them from its launcher, run_task.sh from the worker,
# the task's command from run_task.sh. Python reads and sets them as RUN_VARS[role]; bash scripts write the names; queue/README.md
# lists them; test_protocol.py checks every WORKER_* / TASK_* / RUN_TASK_* name in the core is here or in SHELL_VARS
RUN_ENV = dict(
    worker=("WORKER_ID", "run", "the worker's name: its machine table id <machine>-<worker> (its pueue worker command sets it, "
                                "sites/mtab.worker_env); a Slurm worker takes its job id instead"),
    device=("WORKER_DEVICE", "run", "gpu or cpu: which tasks the worker claims (pueue worker command; cpu_worker.sbatch sets cpu); unset = gpu"),
    gpu_idle=("TASK_GPU_IDLE", "run", "minutes no one else may have used the worker's GPU in the GPU usage records before a task starts: "
                                      "the machine table worker's idle (pueue worker command); the gpu_idle plugin checks it before "
                                      "claiming, run_task.sh started by hand waits for it"),
    wait_gpu=("TASK_WAIT_GPU", "run", "most minutes run_task.sh waits for a busy GPU: spec.py shell sets it from the task's res.wait_gpu "
                                      "(empty = wait forever); the pueue worker command sets the machine table worker's wait"),
    key=("TASK_KEY", "run", "the task's name: the worker sets it for run_task.sh (spec.py shell sets it there too)"),
    jobtag=("TASK_JOBTAG", "run", "the job name in the task's part log name and first line: the worker's name, plus -<start time> for a "
                                  "resident worker (the worker sets it); set = started by a worker: one try, and the training stops once "
                                  "the worker is gone; unset = <hostname>-<time>"),
    part=("TASK_PART", "run", "the part number in the part log name (the worker sets 1); unset = 1"),
    cpus=("TASK_CPUS", "run", "cores for this task: the worker's cores divided by its slots (the worker sets it)"),
    inputs_root=("TASK_INPUTS_ROOT", "run", "where the task's command reads its inputs, at the same relative paths as in the data dir: "
                                            "the data dir, or a node-local copy (res.local_inputs with TASKQ_STAGE_ROOT); run_task.sh sets it"),
    test_gpu=("WORKER_TEST_GPU", "test", "replaces the GPU records the gpu_share plugin reads: average utilisation, records, MiB used, MiB total"),
    tries=("RUN_TASK_TRIES", "test", "replaces how many times run_task.sh tries a failing command"),
    poll=("RUN_TASK_POLL", "test", "replaces run_task.sh's wait before trying again (seconds)"),
    gpu_poll=("RUN_TASK_GPU_POLL", "test", "replaces how often run_task.sh checks a busy GPU (seconds)"),
    stop_wait=("RUN_TASK_STOP_WAIT", "test", "replaces how long run_task.sh waits for stopped training before forcing it (seconds)"),
    boss_poll=("RUN_TASK_BOSS_POLL", "test", "replaces how often run_task.sh's watcher checks that its worker is still there (seconds)"),
)
RUN_VARS = {k: v[0] for k, v in RUN_ENV.items()}
# shell variables spec.py shell prints for run_task.sh to evaluate (role -> name); the worker reads out and safe from it too
SHELL_VARS = dict(key="TASK_KEY", env="TASK_ENV", cmd="TASK_CMD", out="TASK_OUT", safe="TASK_SAFE", wait_gpu="TASK_WAIT_GPU",
                  inputs="TASK_INPUTS", local="TASK_LOCAL")


# project notices (taskq notice, monitor/notice.py): in the hub database; each reports one problem notice:<name>
NOTICE_NAME = r"[A-Za-z0-9_-]+"
NOTICE_FIELDS = ("name", "text", "since", "at", "push")  # since: when it was last posted (%Y-%m-%d %H:%M:%S); push: notice set --push
ALERTS["notice"] = ("name",)
AUTO_SWITCHES = {  # the [auto] table of .taskq.toml
    "advance": "add downstream steps of finished training to the hub queue from the experiment table",
    "envs": "build and switch executors' spec envs from lock files (sites/envs.py)",
    "revive": "a pass restores pueued and agents when they are gone",
}
# day-to-day switches (queue/switches.py; table switch in the hub database): name -> (target, values, what it does). A set
# switch holds until it is cleared or expires; executors get theirs in ROOT["overrides"].
SWITCHES = dict(
    queue=("", ("off",), "the hub queue's master switch: off = nothing is assigned or sent; running tasks keep running"),
    drain=("machine or machine/worker", ("on", "soft"), "on: stop the workers there now (running tasks are released and resume later or"
           " elsewhere) and start none; soft: running tasks finish, nothing new is claimed; a drained machine is sent no new tasks and"
           " a drained Slurm executor submits no jobs"),
    pause=("machine", ("on",), "no connections or sends to that machine"),
    hold=("step pattern", ("on",), "do not queue matching downstream steps"),
    gpu_pad=("executor", ("off",), "no GPU pad on that machine's jobs (sent there with its other switches; ends on time even when the hub cannot reach it)"),
)
SWITCH_FIELDS = ("name", "target", "value", "t", "until", "why", "by")  # taskq switches --json rows
SWITCH_TOP = ("version", "switches")
PUEUE_SEEN = "pueue_seen.json"  # in the hub's state dir: {pueue machine: {t: last time pueued was seen, running: [groups running then]}} (for revive)

ENV_BUILD = "env_build"    # step name of a task that builds an env for an executor (task record, pueue label env_build:<machine>:<env>): queued in the hub core group (IO_GROUP), env built on that executor
RELAY_OWNED = ("relay_stage", "relay_fetch", "relay_archive", ENV_BUILD)  # IO_GROUP steps relay.py watches and reports itself (relaystage, relayfetch, site:<machine>:env): the pass does not report their pueue failures again

# ---------------- env build states (sites/envs.py classify writes them; relay.py and monitor/plain.py compare; they reach status --json) ----------------
ENV_STATE = dict(
    ok="ok",
    failed="check failed",
    nospace="no space",
    building="building",
    stopped="building (may have stopped)",
    changed="spec changed",
    missing="not built",
    not_spec="not spec-built",
)

# ---------------- env build marker files (sites/envs.py's build script and site_ops.py env_mark write them; envs.py and site_ops.py
# env_states read them) ----------------
# <env><suffix> in the marker dir (an executor's ROOT["envs_ok"]): ok holds the hash built; building and failed one line in the formats below
ENV_MARK = dict(ok=".ok", failed=".failed", building=".building", log=".log")
ENV_BUILDING_FMT = "%s %d"            # .building: hash, start time (epoch seconds)
ENV_FAILED_FMT = "%s %d rc %d"        # .failed after a build failed: hash, time, exit code
ENV_NOSPACE = "nospace"               # third word of .failed when the build was skipped for lack of space
ENV_NOSPACE_FMT = "%s %d " + ENV_NOSPACE + " %d %d"  # hash, time, bytes needed, bytes free
ENV_BUILD_MIN = 60                    # time limit of one build over there (minutes): Slurm job limit, pueue timeout
ENV_BUILD_TIMEOUT = 4 * 3600          # how long the hub waits for one build at most (seconds)
ENV_STALE = ENV_BUILD_TIMEOUT         # .building untouched this long counts as stopped
ENV_RETRY = 6 * 3600                  # a build skipped for lack of space is retried after this long

# ---------------- Slurm GPU start prediction (sites/slurm_eta.py) ----------------
ETA = "slurm_eta"  # under the state dir: <partition>/ with the queue snapshots and predictions of taskq site eta (sites/slurm_eta.py)
ETA_FILES = dict(raw="raw", pred="predictions.jsonl", starts="starts.json", running="running.json", ends="ends.json",
                 base="user_base.json", ours="our_jobs.json", users="users.json")

# ---------------- env locks (sites/envlock.py) ----------------
WHEELHOUSE = "wheelhouse"      # under the state dir: each locked file wheelhouse/<first 2 of sha256>/<sha256>
LOCK_SUFFIX = ".lock.json"     # lock next to an env description <name>.<variant>.lock.json
LOCK_FORMAT = 1
LOCK_TOP = ("format", "name", "variant", "spec_sha256", "platform", "base", "conda", "pip", "tools", "created")
LOCK_CONDA = ("name", "version", "build", "channel", "subdir", "url", "fn", "size", "md5", "sha256")
LOCK_PIP = ("name", "version", "url", "fn", "size", "sha256", "no_deps")  # pure-Python wheel built locally: url is null, built_from is the source archive URL
LOCK_UNHASHED = ("created",)   # keys removed when hashing (the description's hash, base's lock_sha256)


def wheel(h):
    """sha256 -> relative path under the state dir."""
    return f"{WHEELHOUSE}/{h[:2]}/{h}"


# ---------------- one task's history (taskq show --log, queue/tasklog.py) ----------------
# first line of each part in a part log (run_task.sh writes): job_part @ host, task=key, part N, env E, code C, start time
LOG_HEAD_FMT = "job %s @ %s, task=%s, part %s, env %s, code %s, %s"  # printf format: job, host, key, part, env, code, start
LOG_HEAD = r"job (\S+) @ ([^,]+), task=([^,]*), part (\d+), env ([^,]*), code ([^,]*), (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})"
# lines after the header (tasklog.py reads):
LOG_ENDED_FMT = "command ended (exit %s), %s"  # command, exit code, rest
LOG_ENDED_RE = r"command ended \(exit (-?\d+)\), (.*)"
LOG_NOT_STARTED_FMT = "not started: %s"
LOG_NOT_STARTED_RE = r"not started: (.*)"
LOG_GPU_BUSY_FMT = "GPU %s busy%s, not running"
LOG_GPU_BUSY_RE = r"GPU \S+ busy.*not running"
LOG_UNREADABLE = "disk unreadable"           # prefix of the ENDED rest when the data dir cannot be read
# full part-log line regexes: each writer format above plus the timestamp run_task.sh puts in front; readers use these
LOG_TS = r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})"
LOG_LINE_TS = r"^" + LOG_TS + r"(?:\.\d+)?:? ?(.*)$"
LOG_ENDED = r"^" + LOG_TS + r" " + LOG_ENDED_RE + r"$"
LOG_NOT_STARTED = r"^" + LOG_TS + r" " + LOG_NOT_STARTED_RE + r"$"
LOG_GPU_BUSY = r"^" + LOG_TS + r" " + LOG_GPU_BUSY_RE + r"$"
LOG_STALLED = r"^" + STALL_LINE + r" " + LOG_TS + r":? ?(.*)$"
TASKLOG_TOP = ("version", "key", "data", "attempts", "events", "records")
TASKLOG_ATTEMPT = ("file", "path", "job", "machine", "host", "part", "env", "code", "start", "end", "last", "state", "exit", "note")
TASKLOG_EVENT = ("log", "time", "text")  # records: this key's entry in the hub's task records (hubstate.records), as is
TASKLOG_STATES = dict(
    done="done",
    not_done="command exited normally but training did not finish",
    failed="command failed (exit is the exit code)",
    unreadable="disk unreadable, cannot tell whether training finished",
    not_started="did not start (note is the reason)",
    gpu_busy="GPU was busy, gave up waiting",
    stalled="stopped by the worker as stalled",
    running="log updated within FRESH_LOG, still running",
    ended="no end record (stopped, released or the job ended)",
)

# failtail/<key> (QUEUE["failtail"]): a task's failure record, the one sign that it failed. release --failed writes it on the executor
# (why: release's reason; lines: the end of the run's part log); while it is there nobody claims the task. The relay copies it into
# the hub queue (machine: the executor) and drops the copy once it retries the task or the task leaves that executor
FAIL_TAIL_FIELDS = ("time", "job", "log", "machine", "lines", "why")
FAIL_TAIL_LINES = 50     # at most this many lines
FAIL_TAIL_WIDTH = 300    # each cut to this many characters
FAIL_TAIL_BYTES = 8000   # all lines together at most this many characters (oldest dropped first)
FAIL_TAIL_READ = 64 * 1024  # bytes read from the end of the part log
# queue edits that belong to the hub queue: refused inside a task's command (TASKQ_TASK) when the queue is the executor's own (TASKQ_ROOT)
HUB_EDITS = ("add", "set", "set-nice", "take", "remove", "stop", "resume", "unskip", "retry")

# ---------------- hub database and event log (queue/db.py, queue/events.py) ----------------
DB = "taskq.db"  # under the state dir
DB_COMPACT = (0.5, 64 << 20)  # the daily upkeep pass compacts the database (VACUUM) when free pages are over this share and this many bytes
STAGE_LOCK = "stage_{}.lock"  # under the hub's relay state dir, per executor: one blob transfer (missing → ingest → push → view) at a time
PASS = "pass"  # in the passes' state dir (<state>/health): pass.lock is held (flock) by the running pass (and by self migrate), one at a time; text "pid start-time"
HUB_RUN = "hub-run"  # in the state dir: hub-run.json (taskq hub run's heartbeat and loop state), hub-run.lock (one per account)
WAKE = "wake"  # in the state dir: one empty file per reason to run a pass (hubstate.poke), consumed by taskq hub run
WATCH = "watch"  # in the state dir: watch.json, what each executor's watch runs (relay.put_watches, every pass; taskq hub run reads it)
EVENT_FIELDS = ("id", "time", "t", "source", "kind", "level", "key", "site", "msg", "data")  # taskq events --json, one per line
EV_FAILED = "failed"  # event kind: a task failed on an executor (the relay copied its failure record; data: why, cls)
EV_RETRY = "retry"  # event kind: an automatic retry (key: the task, or worker:<id> for a restarted pueue worker; site: the executor)
EV_RETRY_CLEAR = "retry_clear"  # event kind: taskq retry; automatic retries of that key (on that site, or all when site is empty) count from here
EV_INTENT = "intent"  # event kind: an operation that takes more than one pass (queue/intents.py) was made or changed state
EV_DEVICE = "device"  # event kind: a device key was made, replaced or revoked (taskq device; key: the device)
# event kind: a command of OP_SELF changed the hub queue, typed on the hub or run for a signed-in machine; one event per key
# given (none: one without a key), not for a dry run. Also one, without a key, for each run (RUN_ID) of another command of scope
# operate or admin (API_COMMANDS) once it has ended. data: OP_DATA
EV_OP = "op"
OP_SELF = ("nice", "stop", "resume", "retry")  # commands that record their own EV_OP events (queue/taskq.py OPS)
# by: who (TASKQ_BY, else <user>@<host>); cmd: the command words; args: the command's arguments; rc: its exit code; run: the run
# it ran in (TASKQ_RUN; absent: typed on the hub)
OP_DATA = ("by", "cmd", "args", "rc", "run")

# ---------------- intents (queue/intents.py; table intent in the hub database) ----------------
INTENT_FIELDS = ("id", "kind", "key", "args", "state", "t", "deadline", "note", "by")  # taskq intents --json rows
INTENT_KEEP = 24 * 3600  # rm and move give up after this long (a stop they made is undone)
RETRY_WORKER = "worker:"  # key prefix of a pueue worker's retry events (then its id)
PROGRESS_TOP = ("version", "rows")  # taskq progress --json
PROGRESS_FIELDS = ("time", "t", "key", "state", "progress", "site", "data")  # a row whenever state, progress or machine changes
PROBLEMS_TOP = ("version", "checked", "problems", "notices")  # taskq problems --json; each problem's fields in OVERVIEW_PROBLEM, each notice's in NOTICE_FIELDS (due ones; --all: every one)


# ---------------- hub API and web console ----------------
# The hub answers reads with documents: named, versioned JSON objects of hub state. One command makes them (taskq hub get,
# monitor/hubapi.py); the file service passes them on over HTTP to callers it knows (sync/web.py); the console page (sync/ui/)
# is one such reader. A document depends only on its name and parameters, never on who asks, and is read from what the hub
# has on disk (as of the last pass); making one connects to no machine. Changes go through runs (below).
API_VERSION = 3               # in the path and in every document; fields are add-only, bump only when one changes or goes
# under a mount: GET <mount><API_PATH> -> API_HELLO; GET <mount><API_PATH><document>?<parameter>=<value>&... -> that document
API_PATH = f"api/v{API_VERSION}/"
API_CACHE = 10                # seconds an answer also serves later requests for the same document and parameters
API_TIMEOUT = 60              # seconds one document may take (it is not made then)
API_WAIT = 10                 # seconds a request waits for a new answer when the document kept may stand in (sync/web.py Documents)
API_STALE = 900               # the oldest a document kept may be to stand in; Age (header): seconds since an answer began to be made
API_BUILDS = 4                # documents made at once; further requests wait
API_KEPT = 64                 # answers kept; past that, the oldest one that is not fresh makes way
API_PARAMS = (8, 512)         # most parameters in one request, longest value in characters
API_NAME = r"[a-z][a-z0-9_]*"  # a document's or a parameter's name
API_HELLO = ("api", "caller")  # api: API_VERSION; caller: API_CALLER
API_CALLER = ("kind", "name", "scope")  # kind: a key of API_CALLERS; scope: a key of API_SCOPES, what the caller may do
API_CALLERS = dict(person="someone the front proxy signed in (the UI_PREFIX mount); name: who, as the proxy names them",
                   device="a machine holding a device key (the DEVICE_PREFIX mount); name: the device's name (taskq device)")
# what a caller may do; each covers the ones before it. A person reads; a device has the scope its key was made with
API_SCOPES = dict(read="read the documents, run the commands of scope read (API_COMMANDS)",
                  operate="also run the commands of scope operate: those that change the hub queue",
                  admin="also run the commands of scope admin: those that run the hub itself")


def covers(scope, need):
    """Whether a caller with scope may do what needs the scope need."""
    order = list(API_SCOPES)
    return scope in order and need in order and order.index(scope) >= order.index(need)


# A refused request: {version, error: {kind, text}}. kind -> HTTP status. taskq hub get prints the same object and exits with
# EXIT api_bad (bad_request) or api_none (not_found); unauthorized, forbidden, not_allowed, failed, busy and timeout come from
# the file service only. Never 502 or 504: Cloudflare in front of the hub puts its own page,
# unsigned, in place of those
API_ERROR = ("version", "error")
API_ERRORS = dict(bad_request=400,  # unknown, repeated or missing parameter, or a malformed request
                  unauthorized=401,  # DEVICE_PREFIX: no device credentials, or ones that do not hold (unsigned; WWW-Authenticate: DEVICE_AUTH)
                  forbidden=403,    # the caller's scope does not cover the command (runs)
                  not_found=404,    # no such document, command or run, or nothing under that parameter
                  not_allowed=405,  # a method the path does not take: a document is read (GET, HEAD), a run is started or stopped (POST)
                  failed=500,       # the document could not be made, or the command not started
                  busy=503,         # a run not started: RUN_MOST were running (nothing ran)
                  timeout=503)      # not made within API_TIMEOUT
# document -> (parameters it needs, parameters it takes, what it is). In every document: times are whole seconds since the
# epoch (null: none); a task's word is a key of TASK_WORDS; a machine is its name in the machine table
API_DOCS = dict(
    index=((), (), "the documents there are (API_INDEX)"),
    summary=((), (), "the hub on one screen: what needs someone, each executor, progress by step, what is due (what taskq status prints; API_SUMMARY)"),
    tasks=((), (), "every task: its word, where it is, its progress, its place in the hub queue (what taskq status --all prints; API_TASKS)"),
    task=(("key",), (), "one task: everything that decides where it is and why (what taskq show prints; API_TASK_PAGE)"),
    ops=((), ("since",), "who changed what: the commands that changed the hub queue since then (whole seconds since the epoch; "
                         "default API_OPS_BACK ago), newest first, at most API_OPS_MOST (API_OPS)"),
)
API_INDEX = ("version", "documents")  # documents: [API_DOC]
API_DOC = ("name", "needs", "takes", "text")
# Runs: a command typed on a signed-in machine, run by the hub (sync/runs.py there, sync/hubclient.py on the machine). Under
# DEVICE_PREFIX + API_PATH, for devices only, every answer signed (DEVICE_SIG), refusals API_ERROR:
#   POST runs                 start one; the body is RUN_START (JSON, at most RUN_BODY bytes) -> API_RUN at once. Refused:
#                             not_found (no such command), bad_request (a command of API_HERE, a global option, malformed, too
#                             long), forbidden (the caller's scope does not cover command_scope), busy (RUN_MOST run: nothing started)
#   GET runs/<id>?out=<n>&err=<n>&wait=<s>
#                             API_RUN with what it printed from those byte offsets on, after waiting up to wait seconds (at most
#                             RUN_WAIT) for more or for its end. Only the device that started it reads it; for others it is not_found
#   POST runs/<id>/stop       (empty body) SIGINT to its processes, then SIGTERM and SIGKILL after RUN_GRACE each -> API_RUN
#                             without text (out and err empty, next 0)
# The hub runs taskq --project <dir> <argv> in a session of its own, for the caller (TASKQ_BY: "device <name>"; TASKQ_RUN: the
# run), without TASKQ_DRY (bin/taskq sets it for read-only commands there as everywhere), stdin from the request (else none),
# COLUMNS from cols. dir: the hub's live project (LIVE) for a command whose tree is live or a request without project; else a
# checkout of that commit, whose origin must be the live project's. A commit not on its origin/main (once fetched) is refused
# for a command of scope operate or admin (bad_request); a read-only one runs in the live project instead, and its project
# says so (pushed false). A run's record is kept RUN_KEEP after it ends; a follow-style one is stopped once its device has not
# read it for RUN_IDLE
API_RUNS = "runs"  # never a document's name
RUN_ID = r"[0-9a-f]{16}"
# argv: [text] the command words, then their arguments (no global options); stdin: text or null; project: {origin, commit}
# (RUN_PROJECT) or null; cols: the terminal's width or null
RUN_START = ("argv", "stdin", "project", "cols")
# origin: as project.origin gives it; commit: 40 or 64 hex; in an answer also pushed: the commit is on origin/main, and behind:
# the commits origin/main has after it (null when not pushed: then the hub ran it in its live project)
RUN_PROJECT = ("origin", "commit", "pushed", "behind")
# argv: as started; by: TASKQ_BY; scope: what it needed; follow: stopped once not read for RUN_IDLE; project: RUN_PROJECT as the
# hub took the request's, null for a request without one or a command whose tree is live; started, ended: epoch seconds; rc: its exit code (128 + n when signal n ended it; null while it runs,
# or lost); state: a key of RUN_STATES; out, err: what it printed from the offsets asked, as text (a character is never cut in
# two; bytes that are not UTF-8 become U+FFFD); next: {out, err} the byte offsets to ask for next; more: there is more to read
# from them already (more than RUN_CHUNK was waiting): a caller reads on, also once the run has ended, until more is false
API_RUN = ("version", "id", "argv", "by", "scope", "follow", "project", "started", "ended", "rc", "state", "out", "err", "next", "more")
RUN_STATES = dict(running="running", stopping="asked to stop, still running", done="ended, rc says how",
                  lost="ended without an exit code (its processes are gone, e.g. the hub's machine restarted)")
RUN_MOST = 6  # runs at once (more are refused as busy)
RUN_WAIT = 20  # seconds a request for a run's output waits for more
RUN_IDLE = 60  # a follow-style run not read this long is stopped
RUN_KEEP = 86400  # a run's dir is kept this long after it ends
RUN_GRACE = (5, 5)  # seconds from SIGINT to SIGTERM, from SIGTERM to SIGKILL
RUN_BODY = 4 << 20
RUN_TEXT = 1 << 20  # most bytes of stdin
RUN_CHUNK = 256 << 10  # most bytes of out, and of err, in one answer
RUN_TREES = 4  # checkouts of commits kept on the hub, the most recently used
RUN_RETRY = 120  # seconds a signed-in machine keeps trying to reach the hub while it follows a run
# in the file service's dir, this account only: RUN_DIR/<id>/ (the request, stdin, out, err, the exit code), RUN_TREES_DIR/<commit>
RUN_DIR = "runs"
RUN_TREES_DIR = "trees"
# command words -> API_COMMAND, for every command of bin/taskq a signed-in machine has the hub run; the others are in API_HERE.
# scope: what it needs (a key of API_SCOPES); raises: {option: scope} options that need more; follow: "always", or options that
# make it run until stopped; stdin: when it reads stdin,
# so that the machine sends it: None (never), "always", "--<option>" (when given), "text:<n>[:<option>,...]" (when given no text after
# its first n arguments; each of its options takes a value except those listed); tree: "commit" (the caller's commit when it sends one) or "live" (the hub's live project)
API_COMMAND = ("scope", "raises", "follow", "stdin", "tree")


def _cmd(scope, tree="commit", raises=None, follow=(), stdin=None):
    return scope, dict(raises or {}), follow, stdin, tree


API_COMMANDS = {
    **{w: _cmd("read") for w in ("status", "problems", "show", "log", "progress", "pueue-status", "site status", "switches",
                                 "hub get")},
    "events": _cmd("read", follow=("-f", "--follow")),
    "intents": _cmd("read", raises={"--drop": "operate"}),
    "wait": _cmd("read", follow="always"),
    **{w: _cmd("operate") for w in ("set", "nice", "stop", "resume", "retry", "rm", "move", "drain", "pause", "hold", "pad off",
                                    "notice clear")},
    "add": _cmd("operate", raises={"--spec-stdin": "admin"}, stdin="--spec-stdin"),
    "note": _cmd("operate", stdin="text:0"),
    "notify": _cmd("operate", stdin="text:0"),
    "notice set": _cmd("operate", stdin="text:1:--push"),
    "plan": _cmd("admin"),
    "hub poke": _cmd("operate"),
    **{w: _cmd("admin", "live") for w in ("queue", "site bundle", "site resend", "site env", "site agent", "site eta", "site setup",
                                          "device add", "device list", "device rm", "self migrate",
                                          "internal stage", "internal fetch", "internal archive", "internal pass", "internal sweep")},
}
# commands (or whole groups) that run where they are typed, never on the hub; API_BARE: commands of API_COMMANDS that do when
# given no arguments
API_HERE = ("exp", "tunnel", "worker", "spec", "check", "pad room", "pueue-add", "path", "machines", "self update",
            "self version", "self test", "dag", "login", "logout", "boot", "env lock", "hub run", "internal digest")
API_BARE = ("site setup",)


def command(argv):
    """A command line without global options -> (its words, the rest, its API_COMMAND as a dict, or None when it runs where it
    is typed); raises KeyError when there is no such command."""
    for n in (2, 1):
        words = " ".join(argv[:n])
        if len(argv) >= n and (words in API_COMMANDS or words in API_HERE):
            rest = list(argv[n:])
            if words in API_HERE or (words in API_BARE and not rest):
                return words, rest, None
            return words, rest, dict(zip(API_COMMAND, API_COMMANDS[words]))
    raise KeyError(" ".join(argv[:2]))


def _given(rest, opts):
    """Options of opts among rest, before a bare --."""
    rest = rest[:rest.index("--")] if "--" in rest else rest
    return [o for o in opts if any(a == o or a.startswith(o + "=") for a in rest)]


def command_scope(c, rest):
    """The scope a command line needs: its API_COMMAND's, or more for an option of raises; read for its help."""
    if _given(rest, ("-h", "--help")):
        return "read"
    need = [c["scope"], *(c["raises"][o] for o in _given(rest, c["raises"]))]
    return max(need, key=list(API_SCOPES).index)


def command_follows(c, rest):
    return c["follow"] == "always" or bool(_given(rest, c["follow"]))


def command_reads_stdin(c, rest):
    s = c["stdin"]
    if s is None or s == "always":
        return s == "always"
    if s.startswith("--"):
        return bool(_given(rest, (s,)))
    _, n, *bare = s.split(":")
    n, bare, i, plain = int(n), set(",".join(bare).split(",")), 0, 0
    while i < len(rest):
        a = rest[i]
        if a == "--":
            plain += len(rest) - i - 1
            break
        if a.startswith("-") and a != "-":
            i += 1 if "=" in a or a in bare else 2
            continue
        plain, i = plain + 1, i + 1
    return plain <= n
# now: when it was made; checked: the last pass; hub: the hub's machine; labels: {machine: label}; queue_ok: the hub queue
# could be read; words: [[word, text]] in display order; window: seconds that soon looks ahead and done / failed look back;
# soon: [API_TASK] expected to finish within it, soonest first; done, failed: how many tasks finished / failed within it
API_SUMMARY = ("version", "now", "checked", "hub", "labels", "queue_ok", "words", "attention", "notices", "machines", "steps", "soon",
               "window", "done", "failed")
# what needs someone: a problem (id as in taskq problems; more: ids of further problems with the same cause), an overdue task
# (overdue:<key>) or an executor without news (stale:<machine>)
API_ATTENTION = ("id", "text", "since", "more")
# an executor. paused: why (null: not paused); read: when relay last read it (null: never); stale: not read within SITE_FRESH;
# count: {word: tasks there} without zeros; slots: slots of its resident workers (null: it has none); jobs: {running, queued}
# at its scheduler (null: it has none); held: [API_HELD] tasks its queue refused (its bundle cannot read their spec), handed back
# until it switches bundles; running: [API_TASK] running or overdue there
API_MACHINE = ("name", "label", "paused", "read", "stale", "count", "slots", "jobs", "held", "running")
API_HELD = ("key", "why", "since")
API_STEP = ("step", "total", "count")  # count: {word: tasks of this step} without zeros; steps with most tasks first
# exp: its experiment (null: none); where: the machine it is on (null: nowhere yet); frac: 0..1 done; eta: estimated finish;
# since: running since; last: latest progress seen; epochs / total: rounds done / in all; nice, rank (1 = first among the
# unfinished) and note are the hub queue's, null for a task not in it
API_TASK = ("key", "exp", "step", "word", "where", "frac", "eta", "since", "last", "epochs", "total", "nice", "rank", "note")
# hub, labels, queue_ok, words: as in API_SUMMARY; tasks: [API_TASK]: experiment table order, then tasks only in the queue
API_TASKS = ("version", "now", "checked", "hub", "labels", "queue_ok", "words", "tasks")
# hub, labels, words: as in API_SUMMARY; task: API_TASK (null for a task the listings leave out); why: the object of taskq show
# --json (its own times are text); page: the text taskq show prints
API_TASK_PAGE = ("version", "now", "hub", "labels", "words", "key", "task", "why", "page")
API_OPS = ("version", "now", "since", "ops")  # ops: [API_OP]
# one command that changed the hub queue (its EV_OP events): t: when; by, cmd, args, rc, run: OP_DATA (run: null when not run in
# one); keys: the tasks it named (none for retry --exp, --all-failed or worker, and for runs of other commands); text: the line
# taskq events shows
API_OP = ("t", "by", "cmd", "args", "rc", "keys", "text", "run")
API_OPS_BACK = 7 * 86400  # the ops document's default reach back
API_OPS_MOST = 500
UI_PREFIX = "/ui/"            # the mount for people: the console page (sync/ui/) and the API. The rest of the file service is transfers and agents
UI_USER_HEADER = "Remote-User"  # who is signed in, set by the front proxy; a request without it is refused
# in the file service's dir: {proxies: [address]}, the front proxies whose requests the UI_PREFIX mount takes. Each pass
# writes it from the hub's ui_proxy (none: removes it); the file service reads it again whenever it changes
UI_FRONT = "serve.front"
# Machines read the API under DEVICE_PREFIX with a device key (sync/devices.py): a secret the hub makes for one device
# (taskq device add) and the device keeps (taskq login, sync/hubclient.py). The secret never travels: each request carries
# Authorization: DEVICE_AUTH <device>:<ts>:<nonce>:<sig>, sig = HMAC-SHA256 of the secret over the lines DEVICE_AUTH + " request",
# device, ts, nonce, method, the request target as sent (path and query), SHA-256 of the body (hex; empty for GET). ts: epoch
# seconds, within DEVICE_SKEW of the hub's clock; nonce: DEVICE_NONCE, never taken twice. Every answer to a request that
# holds carries DEVICE_SIG = HMAC over DEVICE_AUTH + " reply", device, nonce, status, SHA-256 of the body before any
# Content-Encoding, so the device knows the hub answered and nothing in between changed it
DEVICE_PREFIX = "/device/"
DEVICE_AUTH = "taskq-v1"
DEVICE_SIG = "X-Taskq-Sig"
DEVICE_SKEW = 300  # a signed request's time may differ from the hub's clock by this much (also an agent's request time, sync/agent_box.py)
DEVICE_NAME = r"[a-z0-9][a-z0-9_-]{0,31}"
DEVICE_NONCE = r"[0-9a-f]{32}"
DEVICE_UA = "taskq/1"  # User-Agent of a device's requests
# in the file service's dir: DEVICES/<name>.json (DEVICE_FIELDS, readable by this account only; made: epoch seconds, by: who
# made it), DEVICES/<name>.seen (its mtime: the device's last request that held, updated at most every DEVICE_SEEN seconds)
DEVICES = "devices"
DEVICE_FIELDS = ("name", "secret", "scope", "made", "by", "note")
DEVICE_SEEN = 60
DEVICE_KEY = "tq1"  # a device key as taskq device add prints it and taskq login reads it: tq1.<name>.<secret>
DEVICE_LIST = ("version", "devices")  # taskq device list --json; each device DEVICE_ROW (seen: epoch seconds, null: never)
DEVICE_ROW = ("name", "scope", "made", "by", "note", "seen")
# on a device: LOGIN (TASKQ_LOGIN overrides), LOGIN_FIELDS, readable by this account only. url: the hub's file service
# (https, an origin without a path); t: when it was written
LOGIN = "~/.config/taskq/login.json"
LOGIN_FIELDS = ("url", "device", "secret", "t")

# ---------------- for bash ----------------
def sh_vars():
    out = {"TQ_SAFE": SAFE, "TQ_STAGE_DIR_PREFIX": STAGE_DIR_PREFIX, "TQ_TASK_LOGS": TASK_LOGS,
           "TQ_WORKER_LOGS": WORKER_LOGS, "TQ_STALL_LINE": STALL_LINE, "TQ_DONE_LINE": DONE_LINE, "TQ_JSON_MARK": JSON_MARK,
           "TQ_INCOMPLETE": INCOMPLETE, "TQ_STALE_BEAT": STALE_BEAT, "TQ_FRESH_LOG": FRESH_LOG, "TQ_BEAT": BEAT,
           "TQ_GPU_LOG_FILE": GPU_LOG_FILE, "TQ_GPU_LOG_PID": GPU_LOG_PID, "TQ_PROGRESS_FILE": PROGRESS_FILE,
           "TQ_LOG_HEAD_FMT": LOG_HEAD_FMT, "TQ_LOG_ENDED_FMT": LOG_ENDED_FMT, "TQ_LOG_NOT_STARTED_FMT": LOG_NOT_STARTED_FMT,
           "TQ_LOG_GPU_BUSY_FMT": LOG_GPU_BUSY_FMT, "TQ_LOG_UNREADABLE": LOG_UNREADABLE}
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
        print(json.dumps(everything(), ensure_ascii=False, indent=1))
        return 0
    print(__doc__.strip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

"""The Slurm executor type (machines with scheduler="slurm"; interface in executors.py): read job counts per QOS, share slots,
submit GPU worker jobs. plan decides how many to submit (slurm_plan) and start_workers submits them: the job script
queue/worker.sbatch starts worker_start.sh under the root's code/current when the job starts (so it uses that bundle), with partition, cards,
cpus, memory (the table's jobs gpu entry), QOS and time limit (its qos), logs, TASKQ_ROOT and TASKQ_MACHINE on the command
line. run: fn(command) → (exit code, output)."""
import calendar
import os
import re
import secrets
import shlex
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "queue"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cfg  # noqa: E402
cfg.use_config()
import proto  # noqa: E402
import mtab as M  # noqa: E402
import remote as R  # noqa: E402
from proto import alert  # noqa: E402

RESIDENT = False
SUBMIT_CAP = 10  # used when a QOS's submit limit is unreadable

# Job names are random each time (different accounts and jobs may share a name); never identify jobs by name. Each
# machine uses its own set from the table's job_names
_W1 = ("amber azure bold brisk calm clear coral crisp dawn deep dry eager early fair fast fern firm fresh gentle glad gold "
       "grand green grey hazy keen kind late light lime lively lone loyal lucky mellow merry mild misty modest neat noble "
       "pale plain polar proud quick quiet rapid rare ready red rosy round royal ruby rustic sandy sharp shy silent silver "
       "simple sleek slow smooth snowy soft solar solid steady still stout sunny swift tall tidy topaz true vast warm wild wise").split()
_W2 = ("acorn alder anchor apple arch aspen badger basin beacon birch bison bloom brook cabin canyon cedar cliff clover comet "
       "coral crane creek delta dune eagle ember falcon fern finch fjord forest fox garnet glade grove harbor hawk heron hill "
       "island ivy jade lagoon lake lark laurel lynx maple marsh meadow mesa moose moss oak orchid otter owl pebble pine plover "
       "pond prairie quail raven reef ridge river robin sage shore sparrow spruce stone summit swan thicket tide trail tulip "
       "valley willow wren yew").split()


_STARS = ("acrux adhara algol alnair altair antares arcturus atlas bellatrix betelgeuse canopus capella castor deneb diphda "
          "electra enif fomalhaut gacrux hadar hamal izar kochab lyra merak mimosa mira mizar nunki orion pollux procyon rigel "
          "sabik sadr saiph schedar shaula sirius spica suhail thuban vega wezen zosma").split()
STYLES = {
    "pair": lambda: f"{secrets.choice(_W1)}-{secrets.choice(_W2)}",  # <adjective>-<noun>, e.g. late-plover
    "star": lambda: f"{secrets.choice(_STARS)}{secrets.randbelow(90) + 10}",  # <star name><two digits>, e.g. vega27
}


def jobname(style=None):
    """A random job name, by style (a STYLES key; none → pair)."""
    return STYLES[style or "pair"]()


def worker_job(jobname):
    """Whether a job name is one jobname makes (any style): only those jobs of the account are followed (job_ends)."""
    a, _, b = jobname.partition("-")
    return a in _W1 and b in _W2 or jobname[:-2] in _STARS and jobname[-2:].isdigit()


def qos_of(name):
    """{kind: qos} of the machine's jobs kinds that have one (gpu {QOS: (time limit, jobs kept for others)})."""
    return {k: o["qos"] for k, o in (M.machine(name)["jobs"] or {}).items() if (o or {}).get("qos")}


def dur(s):
    """Slurm duration ([days-]hh:mm:ss, mm:ss, mm) → seconds; unlimited or invalid → None."""
    if not s or not re.fullmatch(r"(?:\d+-)?\d+(?::\d+){0,2}", s):
        return None
    days = 0
    has_days = "-" in s
    if has_days:
        d, s = s.split("-", 1)
        days = int(d)
    p = [int(x) for x in s.split(":")]
    if len(p) == 3:
        sec = p[0] * 3600 + p[1] * 60 + p[2]
    elif len(p) == 2:
        sec = (p[0] * 3600 + p[1] * 60) if has_days else (p[0] * 60 + p[1])
    else:
        sec = p[0] * (3600 if has_days else 60)
    return days * 86400 + sec


def usable_limits(qos):
    """QOS a worker can claim in, with their limits in seconds (None for unlimited)."""
    if _qos_bad(qos):
        return {}
    out = {}
    for q, v in qos.items():
        t = v if isinstance(v, str) else v[0]
        seconds = dur(t)
        if t == "UNLIMITED" or seconds == 0:
            out[q] = None
        elif seconds is not None and seconds > proto.MIN_LEFT:
            out[q] = seconds
    return out


def job_hours(name):
    """Longest usable limit in hours, None when unlimited or unknown, zero when every QOS is too short."""
    qos = qos_of(name).get("gpu")
    limits = usable_limits(qos or {}).values()
    return None if not qos or None in limits else max(limits, default=0) / 3600


def _qos_bad(q):
    ok = isinstance(q, dict) and q and all(isinstance(k, str) and (isinstance(v, str) or (isinstance(v, (tuple, list)) and len(v) == 2
                                                                    and isinstance(v[0], str) and isinstance(v[1], int))) for k, v in q.items())
    return None if ok else "gpu qos must be {QOS: time limit or (time limit, jobs kept for others)}"


def check(name, m):
    out = [] if m.get("jobs") else ["a slurm executor needs jobs"]
    q = ((m.get("jobs") or {}).get("gpu") or {}).get("qos")
    if q is not None and _qos_bad(q):
        out.append(f"jobs gpu: {_qos_bad(q)}")
    elif q:
        for key in sorted(q.keys() - usable_limits(q)):
            out.append(f"jobs gpu: QOS {key} needs a valid time limit longer than {proto.MIN_LEFT // 60} minutes")
    if m.get("workers"):
        out.append("a slurm executor does not write workers (it submits jobs from jobs)")
    if m.get("job_names") is not None and m["job_names"] not in STYLES:
        out.append(f"job_names {m['job_names']!r} is not in slurm.STYLES ({sorted(STYLES)})")
    return out


def workers(name, m):
    """One per jobs entry (name and kind are the jobs keys)."""
    return [dict(name=k, id=f"{name}-{k}", kind=k, gpu=None, cpus=o.get("cpus"), mem=o.get("mem"), slots=o.get("slots") or 1)
            for k, o in (m["jobs"] or {}).items() if o.get("qos") is None or usable_limits(o["qos"])]


def status_args(name):
    return {}


def read_status(A):
    user = os.environ.get("USER", "")
    fmt = "%i|%j|%T|%M|%q|%R"
    if A.get("account_only"):
        fmt += "|%N|%C|%m|%b"
    q = subprocess.run(["squeue", "-u", user, "-h", "-o", fmt], capture_output=True, text=True, timeout=60)
    if A.get("account_only") and not q.returncode:
        return dict(user=user, jobs=q.stdout)
    return q.stdout if q.returncode == 0 else None


def parse_status(name, raw):
    """→ squeue: our jobs (squeue)."""
    if isinstance(raw, dict):
        rows = [r for r in squeue(raw["jobs"]) if len(r) >= 6 and r[2].strip()]
        allocations = sorted([r[6], r[0], *r[7:]] for r in rows if len(r) == 10 and r[2] == "RUNNING")
        return dict(squeue=[r[:6] for r in rows], resources=dict(user=raw["user"], nodes=None,
                    nodes_restricted=True, allocations=allocations))
    return dict(squeue=[r for r in squeue(raw) if len(r) >= 6 and r[2].strip()])


def nodes(text):
    """One scontrol -o record per visible node. Memory is MiB, allocations are scheduler reservations."""
    def number(v):
        return int(v) if v and v.isdigit() else None

    def gpu(tres):
        fields = dict(x.split("=", 1) for x in tres.split(",") if "=" in x)
        if "gres/gpu" in fields:
            return number(fields["gres/gpu"])
        typed = [number(v) for k, v in fields.items() if k.startswith("gres/gpu:")]
        return sum(typed) if typed and None not in typed else None

    rows = []
    for line in text.splitlines():
        r = dict(re.findall(r"(?:^|\s)(\w+)=(\S+)", line))
        if "NodeName" not in r:
            continue
        total = gpu(r.get("CfgTRES", ""))
        if total is None:
            counts = re.findall(r"(?:^|,)gpu:(?:[^:,()]+:)?(\d+)(?=[,(]|$)", r.get("Gres", ""))
            if counts:
                total = sum(map(int, counts))
            elif r.get("Gres") == "(null)":
                total = 0
        allocated = gpu(r.get("AllocTRES", ""))
        if allocated is None and (total == 0 or r.get("State") == "IDLE"):
            allocated = 0
        rows.append(dict(name=r["NodeName"], state=r.get("State"), partitions=r.get("Partitions"),
                         cpus=number(r.get("CPUTot")), cpu_alloc=number(r.get("CPUAlloc")), load=r.get("CPULoad"),
                         memory=number(r.get("RealMemory")), mem_alloc=number(r.get("AllocMem")),
                         gpus=total, gpu_alloc=allocated, gres=r.get("Gres")))
    return rows


def resources():
    result = dict(user=os.environ.get("USER"), nodes=None)
    try:
        result["nodes"] = nodes(subprocess.check_output(["scontrol", "show", "nodes", "-o"], text=True, stderr=subprocess.PIPE, timeout=4))
    except subprocess.CalledProcessError as e:
        if "permission denied" in (e.stderr or "").lower():
            result["nodes_restricted"] = True
            if result["user"]:
                # Private node records. Report only the account's running allocations, keeping multi-node jobs together.
                cmd = ["squeue", "-h", "-u", result["user"], "-t", "RUNNING", "-o", "%N|%i|%C|%m|%b"]
                try:
                    raw = subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL, timeout=4)
                    result["allocations"] = sorted(row for row in squeue(raw) if len(row) == 5)
                except (OSError, subprocess.SubprocessError):
                    pass
    except (OSError, subprocess.SubprocessError):
        pass
    return result


def probe(name):
    """One line per GPU QOS "QOS|name|submit limit|our queued and running jobs|of which still queued (not started)"; any
    command failing fails the whole probe (not counted as 0). QOS come from the jobs gpu entry's qos."""
    return "set -e; for q in " + " ".join(usable_limits(qos_of(name)["gpu"])) + "; do lim=$(sacctmgr -nP show qos $q format=maxsubmitpu); " \
        "ids=$(squeue -u $USER -h -r -q $q -o %i); pd=$(squeue -u $USER -h -r -q $q -t PD -o %i); " \
        "echo \"QOS|$q|$lim|$(printf '%s' \"$ids\" | grep -c . || true)|$(printf '%s' \"$pd\" | grep -c . || true)\"; done"


def parse(out):
    """probe's output → dict(counts={QOS: (submit limit or None, our jobs, still queued)}); a QOS line without numbers is
    dropped (that QOS counts as unreadable)."""
    counts = {}
    for ln in out.splitlines():
        p = ln.split("|")
        if len(p) == 5 and p[0] == "QOS" and p[3].isdigit() and p[4].isdigit():
            counts[p[1]] = (int(p[2]) if p[2].isdigit() else None, int(p[3]), int(p[4]))
    return dict(counts=counts)


def status(name, run):
    """parse's result; unreadable → None."""
    rc, out = run(probe(name))
    return None if rc else parse(out)


def squeue(text):
    """The output of `squeue -h -o '%i|%j|%T|%M|%q|%R'` → [[id, name, state, elapsed, QOS, reason], ...]."""
    return [ln.split("|") for ln in text.splitlines() if ln.strip()]


def distribute(qos, counts, room, kind):
    """Submit room more jobs, one QOS at a time in order, each up to its own limit (minus the slots kept for its owner)
    → [(QOS, time per job, how many, worker kind)]."""
    out = []
    for q, v in qos.items():
        t, keep = (v, 0) if isinstance(v, str) else v
        lim, n = counts[q][0], counts[q][1]
        k = min((lim or SUBMIT_CAP) - keep - n, room)
        if k > 0:
            out.append((q, t, k, kind))
            room -= k
    return out


def training(tq):
    """Number of claimed (running) tasks in the queue that need a GPU."""
    from spec import kind_of
    return sum(1 for t in tq["tasks"] if t["state"] == proto.S_CLAIMED and kind_of(t.get("spec") or {}) == "gpu")


def topup_plan(tq, counts, qos, worker=None):
    """-> ([(QOS, time limit per part, parts to add)], why not). counts: {QOS: (queue cap or None, current parts, parts
    still queued)}. When this machine has GPU tasks (prepared but unclaimed, or running), fill each QOS quota so queued
    jobs keep accumulating queue time. How many run at once is up to the cluster QOS; extra jobs wait for running ones
    to finish, by which time that side has its ready tasks prepared; a worker that starts with no task waits IDLE_MAX and
    ends (the slurm plugin in consume.py). If neither exists, add nothing."""
    import refill
    if not tq:
        return [], "cannot read the task queue"
    if tq.get("paused"):
        return [], "task queue refuses claims (on-disk format)"
    if not refill.unclaimed(tq, "gpu", worker) and not training(tq):
        return [], "no GPU tasks in the queue (none prepared, none running)"
    from spec import kind_of, scheduled_seconds
    need = min((scheduled_seconds(t.get("spec") or {}) for t in tq["tasks"]
                if t["state"] in (*refill.UNCLAIMED, proto.S_CLAIMED) and kind_of(t.get("spec") or {}) == "gpu"
                and (not worker or refill.worker_fit(worker, t.get("spec") or {})[0])), default=0)
    limits = usable_limits(qos)
    qos = {q: qos[q] for q, seconds in limits.items() if seconds is None or seconds >= need}
    if not qos and limits:
        return [], "no QOS long enough for these tasks"
    if not qos:
        return [], f"no QOS with more than {proto.MIN_LEFT // 60} minutes to claim"
    if any(q not in counts for q in qos):
        return [], f"cannot read the job count for {next(q for q in qos if q not in counts)}"
    out = distribute(qos, counts, sum((counts[q][0] or SUBMIT_CAP) for q in qos), "gpu")
    return out, "" if out else "all QOS full"


def slurm_plan(tq, st, conf, worker=None):
    """GPU worker jobs a Slurm machine should add -> ([(QOS, time limit, how many, "gpu")], why not). st: status; conf:
    qos_of(machine)."""
    return topup_plan(tq, st["counts"], conf["gpu"], worker) if conf.get("gpu") else ([], "")


def plan(name, rs, run):
    """Jobs kinds with a qos, submitted by slurm_plan → subs [(QOS, time limit, count, kind)]."""
    conf_ = qos_of(name)
    if not conf_.get("gpu"):
        return [], "no jobs kind has a qos in the machine table", {}
    workers = M.workers(name, "gpu")
    if not workers:
        return [], f"no QOS with more than {proto.MIN_LEFT // 60} minutes to claim", {}
    import refill
    tq = rs.get("taskq")
    st = status(name, run)
    if st is None:
        subs, why = [], "cannot read job counts"
    else:
        subs, why = slurm_plan(tq, st, conf_, workers[0])
    stuck = {}
    if (why.startswith("cannot read") and tq and not tq.get("paused")
            and (refill.unclaimed(tq, "gpu", workers[0]) or training(tq))):
        label = M.machine(name)["label"]
        stuck[R.kkey("topup", name, "count-probe")] = alert(f"{label}: {why}; worker submission will retry after the next count read")
    return subs, why, stuck


END_FIELDS = "JobID,State,ExitCode,Submit,End,Elapsed,Reason"
OPEN = ("PENDING", "RUNNING", "REQUEUED", "RESIZING", "SUSPENDED", "COMPLETING", "CONFIGURING", "STAGE_OUT", "SIGNALING")


def job_ends(name, rs, known, run, now):
    """Follow the worker jobs in squeue from pass to pass; read how those that left it ended (one sacct call for all of them)
    → dict(known, ends, running). known: what the last call returned ({} at first), {job id: dict(seen, started, keys, since,
    gone)}, keys being the tasks it held when last seen, since when the worker took each (from the executor's status; left out
    when unknown). ends: [dict(job, state, why, started, before, keys, cut, late)] for each job whose end state sacct gave, or
    that left squeue more than proto.JOB_END_WAIT ago (state None); before: cancelled by someone else before it started; cut:
    "cancel" (cancelled by someone else while running), "limit" (time limit), "preempt", else None; late: the keys whose run
    held the job for less than proto.JOB_LIMIT_FULL of its run time (taken to sacct End, not discovery).
    running: a worker job runs now. squeue unreadable: nothing changes."""
    known = {k: dict(v) for k, v in (known or {}).items()}
    rows = (rs or {}).get("squeue")
    if rows is None:
        return dict(known=known, ends=[], running=False)
    held = {}
    for t in (rs.get("taskq") or {}).get("tasks") or []:
        if t.get("worker") and t.get("state") not in (proto.S_DONE, proto.S_FAILED):
            held.setdefault(str(t["worker"]), []).append(t)
    here = set()
    for r in rows:
        if len(r) < 3 or not worker_job(r[1]):
            continue
        j = known.setdefault(r[0], dict(seen=now, started=False, keys=[]))
        here.add(r[0])
        j.pop("gone", None)
        if r[2] == "RUNNING":
            ts = held.get(r[0]) or []
            j.update(started=True, keys=sorted(t["key"] for t in ts))
            since = {t["key"]: t["since"] for t in ts if isinstance(t.get("since"), (int, float))}
            j.update(since=since) if since else j.pop("since", None)
    for jid, j in known.items():
        if jid not in here:
            j.setdefault("gone", now)
    gone = sorted((k for k, j in known.items() if "gone" in j), key=lambda k: (len(k), k))
    got, uid = {}, None
    if gone:
        ids = ",".join(gone)
        _, out = run(f'export TZ=UTC; echo "UID|$(id -u)"; sacct -X -n -P -j {ids} -o {END_FIELDS} 2>/dev/null'
                     f' || sacct -X -n -P -j {ids} -o {END_FIELDS.rsplit(",", 1)[0]}')
        for ln in out.splitlines():
            f = ln.strip().split("|")
            if f[0] == "UID" and len(f) == 2:
                uid = f[1]
            elif len(f) >= 6 and f[0] in known and f[1].strip():
                got[f[0]] = f
    ends = []
    for jid in gone:
        j, f = known[jid], got.get(jid)
        st = f[1].split()[0].rstrip("+") if f else None
        if st in OPEN or st is None and now - j["gone"] < proto.JOB_END_WAIT:
            continue
        known.pop(jid)
        end = dict(job=jid, keys=j.get("keys") or [], **end_words(f, uid, j), late=late_keys(f, j))
        if end["cut"] == "limit":
            # A shorter QOS cannot establish that this task will not fit a longer one.
            maximum = job_hours(name)
            uncertain = (not maximum or not _when(f[4]) or _secs(f[5]) < maximum * 3600)
            unknown = [k for k in end["keys"] if uncertain or k not in (j.get("since") or {})]
            if unknown:
                end["inconclusive"] = unknown
        ends.append(end)
    return dict(known=known, ends=ends, running=any(r[2] == "RUNNING" for r in rows if len(r) > 2 and worker_job(r[1])))


def late_keys(f, j):
    """Keys of the ended job j (sacct row f) whose run held it for less than proto.JOB_LIMIT_FULL of its run time."""
    ran = _secs(f[5]) if f else 0
    end = _when(f[4]) if f else None
    return sorted(k for k, s in (j.get("since") or {}).items()
                  if ran and end and k in (j.get("keys") or []) and end - s < proto.JOB_LIMIT_FULL * ran)


def _secs(x):
    """sacct's [D-][HH:]MM:SS → seconds, or 0."""
    try:
        d, _, hms = x.rpartition("-")
        p = [int(v) for v in hms.split(":")]
        return (int(d) if d else 0) * 86400 + sum(v * 60 ** i for i, v in enumerate(reversed(p)))
    except ValueError:
        return 0


def _when(x):
    try:
        return calendar.timegm(time.strptime(x, "%Y-%m-%dT%H:%M:%S"))
    except ValueError:
        return None


def end_words(f, uid, j):
    """One sacct row (END_FIELDS split; None: not read) → dict(state, why, started, before, cut): how the job ended in plain words."""
    if f is None:
        return dict(state=None, why="left the queue; how it ended could not be read (sacct)", started=bool(j.get("started")),
                    before=False, cut=None)
    st, _, by = f[1].partition(" by ")
    st = st.strip().rstrip("+")
    by, uid = by.strip(), ("" if uid is None else str(uid)).strip()
    actor_known = re.fullmatch(r"[0-9]+", by) is not None
    owner_known = re.fullmatch(r"[0-9]+", uid) is not None
    ran = _secs(f[5])
    started = bool(j.get("started")) or ran > 0
    took = f"{ran / 3600:.1f} h" if ran >= 3600 else f"{ran // 60} min"
    reason = f[6].strip() if len(f) > 6 and f[6].strip() not in ("", "None") else ""
    own = actor_known and owner_known and int(by) == int(uid)
    who = "you" if own else "the system (root)" if by == "0" else f"user {by}" if actor_known else "someone"
    other = st == "CANCELLED" and actor_known and owner_known and not own
    if st == "CANCELLED" and not started:
        sub, end = _when(f[3]), _when(f[4])
        waited = f" after {round((end - sub) / 60)} min in the queue" if sub and end and end >= sub else ""
        why = f"was cancelled by {who} before it started{waited}" + (f" ({reason})" if reason else "")
    elif st == "CANCELLED":
        why = f"was cancelled by {who} after running {took}"
    else:
        why = dict(TIMEOUT=f"hit its time limit after {took}", PREEMPTED=f"was preempted after {took}", NODE_FAIL="ended: its node failed",
                   BOOT_FAIL="ended: its node failed to boot", OUT_OF_MEMORY="ran out of memory (its memory limit)",
                   DEADLINE="passed its deadline", COMPLETED="ended by itself",
                   FAILED=f"failed (exit code {f[2]})").get(st, f"ended: {st.lower() or 'unknown'}")
    cut = "cancel" if other and started else "limit" if st == "TIMEOUT" else "preempt" if st == "PREEMPTED" else None
    return dict(state=st, why=why, started=started, before=other and not started, cut=cut)


def owns_jobtag(name, tag):
    """A worker writes its Slurm job id."""
    return tag.isdecimal()


def describe(sub):
    return f"submit {sub[2]} {R.wname(sub[3])} to {sub[0]}"


def env_launch(name, m, minutes):
    """The entry's env_job (minutes is added when it has no time limit) in a CPU-partition srun (queue and
    wait, no -I: giving up and resubmitting resets the wait time and schedules worse)."""
    job = m.get("env_job")
    if not job:
        raise ValueError(f"{name}'s entry has no env_job (the CPU partition's srun options)")
    args = shlex.split(job)
    if any(a in ("--gres", "-G") or a.startswith(("--gres=", "--gpus", "-G")) or "gpu" in a.lower() for a in args):
        raise ValueError(f"{name}'s env_job asks for a GPU: {job}")
    timed = any(a in ("-t", "--time") or a.startswith("--time=") for a in args)
    return f"srun {job}" + ("" if timed else f" -t {minutes}")


def worker_cmd(name, w):
    return None


def submit_cmd(name, qos, time_, kind):
    """The command that submits one GPU worker job (run over there): one node and gpu:1 unless the jobs entry says otherwise.
    A job script file, not --wrap: on one cluster every job without a script was cancelled by the system after an hour in the queue.
    A leading ~ in the root is left for the other side to expand (assigned to R first)."""
    m = M.machine(name)
    job = dict(nodes=1, gres="gpu:1") | dict(m["jobs"][kind] or {})
    job.pop("slots", None)
    job.pop("qos", None)
    opts = " ".join(f"--{'cpus-per-task' if k == 'cpus' else k}={shlex.quote(str(v))}" for k, v in job.items() if v is not None)
    logs = f'"$R"/{proto.ROOT["data"]}/{proto.WORKER_LOGS}'
    cur = f'"$R"/{proto.ROOT["current"]}'
    return (f"R={R.q(m['root'].rstrip('/'))}; mkdir -p {logs} && sbatch --parsable -J {jobname(m.get('job_names'))} --qos={shlex.quote(qos)} "
            f"--time={shlex.quote(time_)} --chdir=\"$R\" --output={logs}/%x_%j.out --export=ALL,TASKQ_ROOT=\"$R\",TASKQ_MACHINE={shlex.quote(name)} "
            f"{opts} {cur}/{cfg.bundle_rel('queue', 'worker.sbatch')} {cur}/{cfg.bundle_rel('queue', 'worker_start.sh')}")


def start_workers(name, subs, run):
    """Submit subs (slurm_plan's [(QOS, time limit, how many, kind)], one random name per job from the table's
    job_names) → [dict(qos, time, n=how many, kind, ids, err)]; an error stops that QOS."""
    res = []
    for q, t, n, k in subs:
        ids, err = [], None
        for _ in range(n):
            rc, out, *diagnostic = run(submit_cmd(name, q, t, k))
            info = "\n".join(diagnostic).strip()
            if rc:
                err = (info or out).strip()[-200:]
                break
            ids_found = [line.strip() for line in out.splitlines()
                         if re.fullmatch(r"[0-9]+(?:;[a-zA-Z0-9_.-]+)?", line.strip())]
            if len(ids_found) != 1:
                err = "submission not confirmed: expected one scheduler receipt"
                if info:
                    err += ": " + info[-150:]
                break
            ids.append(ids_found[0])
        res.append(dict(qos=q, time=t, n=n, kind=k, ids=ids, err=err))
    return res


def start(name, subs, run):
    L, msgs, stuck = M.machine(name)["label"], [], {}
    for r in start_workers(name, subs, run):
        k = r["kind"]
        if r["err"] is not None:
            stuck[R.kkey("topup", name, r["qos"], wkind=k)] = alert(f"failed to submit more {R.wname(k)} jobs to {L} {r['qos']}: {r['err']}", qos=r["qos"], kind=k)
        if r["ids"]:
            msgs.append(f"{L} {r['qos']} submitted {len(r['ids'])} {R.wname(k)} jobs {', '.join(r['ids'])} (each {r['time']})")
    return msgs, stuck

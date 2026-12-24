"""The resident executor type (scheduler="resident" in the table; interface in executors.py): one worker per workers entry,
each run as a job named by its worker id in <root>/proto.ROOT["jobs"] (queue/jobs.py, from the bundle in use). The status
script reads that jobs dir (read_status); plan decides which workers to start and start_worker starts them."""
import os
import shlex
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import remote as R  # noqa: E402

sys.path.insert(0, os.path.join(R.CORE, "queue"))
import cfg  # noqa: E402
cfg.use_config()
import mtab as M  # noqa: E402
import proto  # noqa: E402
import schema  # noqa: E402
from proto import ROOT, alert, alert_id  # noqa: E402

RESIDENT = True


def check(name, m):
    return [] if m.get("workers") else ["a resident executor needs workers"]


def workers(name, m):
    """One per workers entry, named gpu<card> or cpu (cpu<n> when there are several CPU workers)."""
    ws = m["workers"] or ()
    ncpu = sum(1 for w in ws if w.get("gpu") is None)
    icpu, out = 0, []
    for w in ws:
        w = schema.defaults(schema.WORKER_FIELDS, w)
        if w["gpu"] is not None:
            wn = "gpu" + str(w["gpu"]).replace(",", "")
        else:
            icpu += 1
            wn = "cpu" if ncpu == 1 else f"cpu{icpu}"
            w["slots"] = 1
        out.append(dict(w, name=wn, id=f"{name}-{wn}", kind="gpu" if w["gpu"] is not None else "cpu"))
    return out


def read_status(A):
    """The jobs in this root's jobs dir (site_ops status runs with TASKQ_ROOT, so cfg.state gives it)."""
    import jobs
    try:
        return jobs.jobs(cfg.state(proto.JOBS), strict=True)
    except (OSError, TypeError, ValueError):
        return None  # keep task observations, but plan must not infer idle workers


def parse_status(name, raw):
    return dict(jobs=raw if isinstance(raw, list) else None)


def resources():
    """Host totals and a short CPU sample. Only device counters, never other users' processes."""
    import csv
    import subprocess

    def cpu():
        with open("/proc/stat") as f:
            ticks = list(map(int, f.readline().split()[1:9]))
        return sum(ticks), sum(ticks[3:5])

    total, idle = cpu()
    started = time.monotonic()
    with open("/proc/meminfo") as f:
        mem = {k.rstrip(":"): int(v) * 1024 for k, v, *_ in map(str.split, f)}
    result = dict(cpus=os.cpu_count(), load=list(os.getloadavg()), memory=mem.get("MemTotal"), available=mem.get("MemAvailable"), gpus=None)
    try:
        output = subprocess.check_output(["nvidia-smi", "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu",
                                          "--format=csv,noheader,nounits"], text=True, stderr=subprocess.DEVNULL, timeout=3)
        result["gpus"] = []
        for row in csv.reader(output.splitlines(), skipinitialspace=True):
            if len(row) == 6:
                util, used, capacity, temp = [int(v) if v.isdigit() else None for v in row[2:]]
                result["gpus"].append(dict(index=row[0], name=row[1], util=util, used=used, total=capacity, temperature=temp))
    except (OSError, subprocess.SubprocessError):
        pass
    time.sleep(max(0, 0.2 - (time.monotonic() - started)))
    end, rest = cpu()
    if end > total:
        result["cpu"] = round(100 * (1 - (rest - idle) / (end - total)), 1)
    return result


def plan(name, rs, run, *, demand):
    """Workers a resident executor should start -> (workers, why none, {problem id: alert}). Each worker's newest job (rs["jobs"],
    queue/jobs.py dicts named by worker id) decides: running, leave it; failed, start it again after each wait of
    proto.WORKER_WAITS (the sub carries retry: why), and once those restarts are used up it is an alert until taskq retry worker;
    none yet, done after its idle time, stopped, or lost to a reboot, nothing to wait for. A worker is started only when no
    drain or pause stops it (demand.closed) and demand (refill.Demand) gives it a staged unclaimed task."""
    if rs.get("jobs") is None:
        return [], "cannot read its workers' jobs", {}
    workers = M.workers(name)
    if demand.closed and len(demand.closed) == len(workers):
        return [], f"drained ({', '.join(dict.fromkeys(demand.closed.values()))})", {}
    subs, why, failed = [], [], {}
    for w in workers:
        if drain := demand.closed.get(w["name"]):
            why.append(f"{w['id']} is drained ({drain})")
            continue
        start, retry, note, problem = startable(name, rs, w)
        failed.update(problem)
        if start is not True:
            if note:
                why.append(note)
            continue
        if not demand.waiting.get(w["name"]):
            why.append(demand.why_none(w) or f"no staged unclaimed {R.kname(w['kind'])}task over there for {w['id']}")
            continue
        subs.append(dict(w, retry=retry) if retry else w)
    return subs, "; ".join(why), failed


def startable(name, rs, w):
    """plan's decision for one worker apart from drains and the task check -> (runs or may start this pass, retry: why, why
    not, {problem id: alert}); start is "running" when its job runs."""
    import events
    L, now = M.machine(name)["label"], time.time()
    j = next((j for j in reversed(rs["jobs"]) if j["name"] == w["id"]), None)
    if j and j["state"] == "running":
        return "running", None, f"{w['id']} is running", {}
    if not (j and j["state"] == "failed"):
        return True, None, "", {}
    last_run = f"its job {j['id']} exited {j['rc']}"
    done, tries = events.retries(proto.RETRY_WORKER + w["id"], name, now), len(proto.WORKER_WAITS)
    if len(done) >= tries:
        return None, None, f"{w['id']} failed ({last_run}), restarts used up", {alert_id("site", name, "worker", w["id"]): alert(
            f"{L} {w['id']} failed: {last_run} after {len(done)} automatic restarts; read taskq jobs log {j['id']} {name},"
            f" then taskq retry worker {name}/{w['name']}", worker=w["id"], start=False, retries=len(done))}
    at = (done[-1] if done else now) + proto.WORKER_WAITS[len(done)]
    if now < at:
        return None, None, f"{w['id']} failed ({last_run}); started again from {time.strftime('%H:%M', time.localtime(at))}", {}
    return True, f"{last_run}; restart {len(done) + 1} of {tries}", "", {}


def cards():
    """[dict(index, total MiB)] of every card on the host, None when nvidia-smi cannot tell: read at each status."""
    import common as C
    rows = C.gpu_query("--query-gpu=index,memory.total", "--format=csv,noheader,nounits", timeout=3)
    return None if rows is None else [dict(index=r[0], total=int(r[1])) for r in rows if len(r) == 2 and r[1].isdecimal()]


def capacity(name, rs):
    """{worker name: dict(gpu_mem=GB, mem=MB)}: card totals in this report (cards), and the RAM its workers measured for their
    claim scans (mem_limit of refill.reports, the largest when several): a card's memory and the host's RAM are fixed hardware,
    while free memory is not evidence."""
    import common as C
    import refill
    gpus = (rs or {}).get("cards")
    total = {str(g.get("index")): g["total"] for g in gpus if isinstance(g, dict) and type(g.get("total")) is int and g["total"] > 0} \
        if isinstance(gpus, list) else {}
    out = {}
    for w in M.workers(name, "gpu"):
        cards = str(w["gpu"]).split(",")
        if all(c in total for c in cards):
            out[w["name"]] = dict(gpu_mem=C.gpu_gb(min(total[c] for c in cards)))
    for w, rows in refill.reports(name, rs).items():
        if mem := max((r["mem_limit"] for r in rows if type(r.get("mem_limit")) is int and r["mem_limit"] > 0), default=None):
            out.setdefault(w, {})["mem"] = mem
    return out


def worker_jobs(name, rs):
    """{worker name: [(worker id, None)] when its job runs or plan would start it (startable), else []}: no allocation end."""
    if rs.get("jobs") is None:
        return None
    return {w["name"]: [(w["id"], None)] if startable(name, rs, w)[0] else [] for w in M.workers(name)}


def describe(w):
    return f"start {w['id']}"


def owns_jobtag(name, tag):
    """A worker writes its worker id, plus -<start time>."""
    return any(tag == w["id"] or tag.startswith(w["id"] + "-") for w in M.workers(name))


def job_ends(name, rs, known, run, now):
    return dict(known={}, ends=[], running=False)


def env_launch(name, m, minutes):
    return None


def jobs_cmd(name, sub, *args):
    """Shell form of queue/jobs.py <sub> <its jobs dir> <args> on that machine, from its bundle in use (args already quoted)."""
    r = R.q(M.machine(name)["root"].rstrip("/"))
    return " ".join(("python3", f"{r}/{ROOT['current']}/{cfg.bundle_rel('queue', 'jobs.py')}", sub, f"{r}/{ROOT['jobs']}") + args)


def worker_cmd(name, w):
    """The command that starts worker w (an mtab.workers item) as job w["id"]. It runs in the environment of the side that
    starts it: the hub's own variables are dropped first (proto.HUB_ONLY_ENV), so a worker on the hub's machine does not take
    the hub's config and queue as its own. exec, so the job's main process is the worker itself and a stop reaches it."""
    c = M.machine(name)
    env = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in {"TASKQ_MACHINE": name, **M.worker_env(w)}.items())
    run = (f'unset {" ".join(proto.HUB_ONLY_ENV)}; R={R.q(c["root"].rstrip("/"))}; REPO=$(readlink -f "$R/{ROOT["current"]}"); '
           f'export TASKQ_ROOT="$R" {env}; exec bash "$REPO/{cfg.bundle_rel("queue", "worker_start.sh")}"')
    return jobs_cmd(name, "start", "--name", shlex.quote(w["id"]), "--", shlex.quote(run))


def start_worker(name, run, w):
    """Start worker w → (ok, output: its job id or why not); one already running counts as started. run: fn(command) → (exit
    code, stdout, stderr), or (exit code, output) for callers without a separate diagnostic stream."""
    rc, out, *diagnostic = run(worker_cmd(name, w))
    return rc in (0, proto.EXIT["job_busy"]), (out + "".join(diagnostic)).strip()[-200:]


def stop_worker(name, run, w):
    """Stop worker w for a drain: SIGTERM to its job's main process (the worker), which stops its trainings, releases its tasks
    and exits 0 → (ok, output); one not running counts as stopped."""
    rc, out = run(jobs_cmd(name, "stop", shlex.quote(w["id"])))
    return rc in (0, proto.EXIT["job_none"]), out.strip()[-200:]


def start(name, subs, run):
    L, msgs, stuck = M.machine(name)["label"], [], {}
    for w in subs:
        ok, out = start_worker(name, run, w)
        if ok:
            msgs.append(f"{L} started {w['id']} ({out if not out.isdigit() else 'job ' + out})" + (f" again: {w['retry']}" if w.get("retry") else ""))
            if w.get("retry"):
                import events
                events.add("relay", f"{L} started {w['id']} again: {w['retry']}", kind=proto.EV_RETRY, key=proto.RETRY_WORKER + w["id"], site=name)
        else:
            stuck[alert_id("site", name, "worker", w["id"])] = alert(f"failed to start {w['id']} on {L}: {out}", worker=w["id"], start=True)
    return msgs, stuck

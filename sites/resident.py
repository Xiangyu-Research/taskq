"""The resident executor type (scheduler="resident" in the table; interface in executors.py): one worker per workers entry,
each run as a job named by its worker id in <root>/proto.ROOT["jobs"] (queue/jobs.py, from the bundle in use). The status
script reads that jobs dir (read_status); refill.resident_plan decides which workers to start and start_worker starts them."""
import os
import shlex
import sys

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
        out.append(dict(w, name=wn, id=f"{name}-{wn}", kind="gpu" if w["gpu"] is not None else "cpu"))
    return out


def status_args(name):
    return {}


def read_status(A):
    """The jobs in this root's jobs dir (site_ops status runs with TASKQ_ROOT, so cfg.state gives it)."""
    import jobs
    return jobs.jobs(cfg.state(proto.JOBS))


def parse_status(name, raw):
    return dict(jobs=raw if isinstance(raw, list) else None)


def plan(name, rs, run):
    import refill
    return refill.resident_plan(name, rs)


def describe(w):
    return f"start {w['id']}"


def env_launch(name, m, minutes):
    return None


def jobs_cmd(name, sub, *args):
    """Shell form of queue/jobs.py <sub> <its jobs dir> <args> on that machine, from its bundle in use (args already quoted)."""
    r = R.q(M.machine(name)["root"].rstrip("/"))
    return " ".join((R.py(name), f"{r}/{ROOT['current']}/{cfg.bundle_rel('queue', 'jobs.py')}", sub, f"{r}/{ROOT['jobs']}") + args)


def worker_cmd(name, w):
    """The command that starts worker w (an mtab.workers item) as job w["id"]. It runs in the environment of the side that
    starts it: the hub's own variables are dropped first (proto.HUB_ONLY_ENV), so a worker on the hub's machine does not take
    the hub's config and queue as its own. exec, so the job's main process is the worker itself and a stop reaches it."""
    c = M.machine(name)
    env = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in {"TASKQ_MACHINE": name, **M.worker_env(w)}.items())
    run = (f'unset {" ".join(proto.HUB_ONLY_ENV)}; R={R.q(c["root"].rstrip("/"))}; REPO=$(readlink -f "$R/{ROOT["current"]}"); '
           f'export TASKQ_ROOT="$R" {env}; exec bash "$REPO/{cfg.bundle_rel("queue", "worker_start.sh")}"')
    return jobs_cmd(name, "start", "--name", shlex.quote(w["id"]), "--", shlex.quote(run))


def digest_cmd(name):
    """One line per job (id, name, state): changes only when a worker starts or ends."""
    return proto.WATCH_EVERY, jobs_cmd(name, "digest")


def start_worker(name, run, w):
    """Start worker w → (ok, output: its job id or why not); one already running counts as started. run: fn(command) → (exit
    code, output)."""
    rc, out = run(worker_cmd(name, w))
    return rc in (0, proto.EXIT["job_busy"]), out.strip()[-200:]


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

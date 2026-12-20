#!/usr/bin/env python3
"""Jobs: commands a machine runs detached from whoever started them, each with its own record in a jobs dir. They replace a
process supervisor: the hub runs its transfers, fetches, backups and env builds as jobs in its state dir, and a resident
executor runs each worker as a job in <root>/proto.ROOT["jobs"].

A job N has flat files in the dir (names in proto.JOB_FILES): N.json (id, name, cmd, cwd, started and the caller's fields, written
before it starts), N.pid (the wrapper's and the command's pid with their start times, from the wrapper), N.log (what the command
prints), N.xfer (latest transfer sample when available), N.stop (a stop was asked: when and which signal), N.rc (exit code and end time, renamed in last). Ids come from a counter
under the dir's lock. A job is in one of proto.JOB_STATES: running, done (exit 0), failed, stopped (ended after a stop was asked) or
lost (no exit code and neither process is there: the machine rebooted, or both were killed). A job started with wake (a dir:
the hub's wake dir for jobs.add) leaves an empty file job.<id>.<nonce> there once N.rc is written, which makes taskq hub run start
a pass.

At most one job of a name is running: start refuses another (Busy), so a worker is never started twice. The wrapper
(jobs.py _run) runs the command with bash in a session of its own, waits for it and writes N.rc; stop signals the command's main
process only (a worker stops its own trainings), stop_all (taskq jobs stop, for the hub's jobs) every process left in that session's
process group, also after the main process ended. Each start prunes ended jobs older than proto.JOB_KEEP, keeping the evidence
for transfer retries and the newest failure of other jobs.

    jobs.py start <dir> --name <name> [--set k=v ...] [--cwd <dir>] -- <command>   start; prints the id
    jobs.py list <dir> [--json]                                                     every job, oldest first
    jobs.py stop <dir> <id|name> [--signal TERM|INT|KILL]
    jobs.py log <dir> <id> [-n <lines>]
    jobs.py rm <dir> <id>                                                           an ended job
"""
import argparse
import fcntl
import json
import os
import secrets
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common as C  # noqa: E402
import proto as P  # noqa: E402

F = P.JOB_FILES
STARTING = 30
START_WAIT = 10
STOP_WAIT = 10
SIGS = dict(TERM=signal.SIGTERM, INT=signal.SIGINT, KILL=signal.SIGKILL)


class Busy(Exception):
    pass


def path(d, jid, what):
    return os.path.join(d, f"{jid}{F[what]}")


def read_json(p, *, strict=False):
    try:
        with open(p) as f:
            result = json.load(f)
        if strict and not isinstance(result, dict):
            raise ValueError("expected a job record object")
        return result
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        if strict:
            raise
        return None


def write_json(p, o):
    C.atomic_write(p, json.dumps(o, ensure_ascii=False))


def transfer_update(event):
    """Single writer in the Hub job. Accumulate batch counters as job totals, independently of log rotation."""
    target = os.environ.get("TASKQ_XFER")
    if not target:
        return
    try:
        filename, started = json.loads(target)
        old = read_json(filename) or {}
        if old.get("started") != started:
            old = {}
        phase = event["phase"]
        if phase not in P.XFER_PHASES or not isinstance(event["channel"], str):
            return
        row = {k: event.get(k) for k in P.XFER_FIELDS}
        if type(row["last"]) not in (int, float) or not 0 < row["last"] < 1e11:
            return
        if phase == "waiting":
            if row["waiting"] not in ("staging", "foreground", "transfer"):
                return
        elif phase != "preparing" or row["batch_started"] is not None:
            if (type(row["batch_started"]) not in (float, int) or not 0 < row["batch_started"] < 1e11
                    or any(type(row[k]) is not int or row[k] < 0 for k in ("moved", "total", "traffic", "round"))
                    or any(row[k] is not None and (type(row[k]) is not int or row[k] < 0) for k in ("speed", "average"))
                    or row["moved"] > row["traffic"] or type(row["receiving"]) is not bool):
                return
        same = row["batch_started"] is not None and old.get("batch_started") == row["batch_started"]
        sent, batches = old.get("sent"), old.get("batches", 0)
        if row["batch_started"] is not None:
            previous = old["traffic"] if same else 0
            if same and (row["traffic"] < previous or row["round"] < old["round"] or old["phase"] in ("finished", "failed")):
                return
            sent = (sent or 0) + row["traffic"] - previous
            batches += phase == "finished"
        write_json(filename, dict(row, started=started, sent=sent, batches=batches))
    except (OSError, TypeError, ValueError, KeyError, AttributeError):
        pass  # progress reporting cannot interrupt the command or its diagnostics


def ticks(pid, *, strict=False):
    """Start time of process pid in clock ticks since boot (tells a reused pid apart), or None when it is not there."""
    st = C.proc_stat(pid, strict=strict)
    return None if not st or st[0] == "Z" else int(st[19])


def alive(pt, *, strict=False):
    if strict and pt is not None and (not isinstance(pt, list) or len(pt) != 2 or not isinstance(pt[0], int) or pt[0] <= 1
                                     or not isinstance(pt[1], int) or pt[1] < 0):
        raise ValueError("unreadable job process identity")
    if not pt or pt[1] is None:
        return False
    return (ticks(pt[0], strict=True) if strict else ticks(pt[0])) == pt[1]


class Lock:
    def __init__(self, d):
        self.p = os.path.join(d, P.JOB_LOCK)

    def __enter__(self):
        self.f = open(self.p, "a")
        fcntl.flock(self.f, fcntl.LOCK_EX)
        return self

    def __exit__(self, *_):
        self.f.close()


def ids(d, *, strict=False):
    try:
        names = os.listdir(d)
    except OSError:
        if strict:
            raise
        return []
    return sorted(int(n[:-len(F["meta"])]) for n in names if n.endswith(F["meta"]) and n[:-len(F["meta"])].isdigit())


def get(d, jid, now=None, *, strict=False, name=None):
    """Unknown process state reserves the name. Strict callers refuse the whole operation."""
    meta = read_json(path(d, jid, "meta"), strict=strict)
    if not isinstance(meta, dict):
        return None
    if strict and not isinstance(meta.get("name"), str):
        raise ValueError(f"job {jid} has no readable name")
    if name is not None and meta["name"] != name:
        return None

    def read(what):
        return read_json(path(d, jid, what), strict=True)

    j = dict(meta, rc=None, ended=None, pid=None, stop=None)
    try:
        rc, stop = read("rc"), read("stop")
        # A terminal record is definitive even when writing the PID file itself failed.
        pids = read_json(path(d, jid, "pid"), strict=rc is None) or {}
        if isinstance(pids, dict) and isinstance(pids.get("main"), list) and pids["main"]:
            j["pid"] = pids["main"][0]
        j["stop"] = (stop or {}).get("t")
        if rc is None:
            if not pids and (now or time.time()) - meta.get("started", 0) < STARTING:
                return dict(j, state="running")
            if pids and not (pids.get("main") and pids.get("wrapper")):
                raise ValueError(f"job {jid} has no readable process identity")
            if alive(pids.get("main"), strict=True) or alive(pids.get("wrapper"), strict=True):
                return dict(j, state="running")
            # A wrapper may finish while we check PID liveness.
            rc, stop = read("rc"), read("stop")
            j["stop"] = (stop or {}).get("t")
            if rc is None:
                if not pids:
                    raise ValueError(f"cannot confirm whether job {jid} ever started")
                # No exit record after a reboot. Preserve an explicit manual stop.
                return dict(j, state="stopped" if stop else "lost", ended=j["stop"])
        if type(rc.get("rc")) is not int or type(rc.get("ended")) not in (int, float):
            raise ValueError(f"job {jid} has no readable exit record")
        state = "stopped" if stop else "done" if rc["rc"] == 0 else "failed"
        return dict(j, state=state, rc=rc["rc"], ended=rc["ended"])
    except (OSError, ValueError, TypeError):
        if strict:
            raise
        return dict(j, state="running", unconfirmed=True)


def jobs(d, now=None, *, strict=False):
    """Oldest first. A new installation may have no job directory yet."""
    try:
        listed = ids(d, strict=strict)
    except FileNotFoundError:
        return []
    return [j for i in listed if (j := get(d, i, now, strict=strict))]


def running(d, name):
    return [j for j in jobs(d) if j["name"] == name and j["state"] == "running"]


def add(step, key, cmd, to, label, **meta):
    """Return the new hub job ID or raise Busy for a running step/key pair. Completion wakes the hub."""
    import cfg
    return start(cfg.state(P.JOBS), f"{step}:{key}", cmd, cwd=cfg.REPO, step=step, key=key, to=to, label=label,
                 wake=cfg.state(P.WAKE), **meta)


def require_idle(d, name):
    """Return the scanned ids only if no job can still be running under this name."""
    try:
        try:
            existing = ids(d, strict=True)
        except FileNotFoundError:
            return []  # the job directory has never been created
        for jid in reversed(existing):
            j = get(d, jid, strict=True, name=name)
            if j and j["state"] == "running":
                raise Busy(f"{name} is already running (job {jid})")
        return existing
    except (OSError, ValueError, TypeError, IndexError) as e:
        raise RuntimeError(f"cannot confirm existing jobs for {name}: {e}") from e


def start(d, name, cmd, cwd=None, env=None, **meta):
    """Start cmd (a bash command line) as job name → its id; meta goes into N.json (wake: see above). Raises Busy when a job of
    that name is running, RuntimeError when the wrapper could not start the command."""
    os.makedirs(d, exist_ok=True)
    with Lock(d):
        nxt = os.path.join(d, P.JOB_NEXT)
        existing = require_idle(d, name)
        try:
            with open(nxt) as f:
                jid = int(f.read().strip())
        except FileNotFoundError:
            jid = 1
        except (OSError, ValueError) as e:
            raise RuntimeError(f"cannot read the next job id: {e}") from e
        jid = max([jid] + [i + 1 for i in existing])
        C.atomic_write(nxt, f"{jid + 1}\n")
        write_json(path(d, jid, "meta"), dict(meta, id=jid, name=name, cmd=cmd, cwd=os.path.abspath(cwd or os.getcwd()), started=time.time()))
    try:
        r = subprocess.run([sys.executable or "python3", os.path.abspath(__file__), "_run", d, str(jid)], env=env, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        r.check_returncode()
    except (OSError, subprocess.CalledProcessError) as e:
        write_json(path(d, jid, "rc"), dict(rc=getattr(e, "returncode", 127), ended=time.time()))
        raise RuntimeError(f"job {jid} ({name}) did not start: wrapper failed ({e})") from e
    deadline = time.monotonic() + START_WAIT
    while True:
        # A fast command may publish both records between reads. The pid record always comes first.
        ended = os.path.exists(path(d, jid, "rc"))
        pids = read_json(path(d, jid, "pid"))
        if isinstance(pids, dict) and pids.get("main") and pids.get("wrapper"):
            break
        if ended and read_json(path(d, jid, "stop")):
            break  # stopped before launch; an intentional cancellation, not a startup failure
        if ended:
            raise RuntimeError(f"job {jid} ({name}) did not start: {tail(d, jid, 3).strip()}")
        if time.monotonic() >= deadline:
            # The detached wrapper might still start. Leave the reservation for a confirmed outcome.
            raise RuntimeError(f"job {jid} ({name}): timed out waiting for the wrapper to report startup")
        time.sleep(0.02)
    prune(d)
    return jid


def run(d, jid):
    """The wrapper: leave the caller (it returns at once, nobody has to reap this), run job jid's command, record both pids,
    wait, write N.rc."""
    if os.fork():
        return 0
    meta = read_json(path(d, jid, "meta"))
    with open(path(d, jid, "log"), "ab") as log:
        try:
            # Serialize the stop check, creation and pid publication. A concurrent
            # stop either prevents launch or sees the process it needs to signal.
            with Lock(d):
                stop = read_json(path(d, jid, "stop"))
                if stop or not meta or time.time() - meta["started"] >= STARTING:
                    rc = 128 + SIGS[stop["signal"]] if stop else 127
                    write_json(path(d, jid, "rc"), dict(rc=rc, ended=time.time()))
                    ended(meta or {}, jid)
                    os._exit(0)
                # Gate the command itself on publication. If the wrapper dies or cannot
                # write the pid, EOF closes the gate without starting an untracked job.
                gate = 'read -r ok && exec bash -c "$1" </dev/null'
                env = os.environ.copy()
                env.pop("TASKQ_XFER", None)
                if meta.get("step") in P.TASK_TRANSFER_STEPS or meta.get("step") == P.BACKUP:
                    env["TASKQ_XFER"] = json.dumps([os.path.abspath(path(d, jid, "xfer")), meta["started"]])
                p = subprocess.Popen(["/bin/sh", "-c", gate, "taskq-launch", meta["cmd"]], cwd=meta.get("cwd") or None, env=env,
                                     stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                try:
                    with p.stdin:
                        write_json(path(d, jid, "pid"), dict(wrapper=[os.getpid(), ticks(os.getpid())], main=[p.pid, ticks(p.pid)]))
                        p.stdin.write(b"go\n")
                except OSError:
                    p.wait()
                    raise
        except OSError as e:
            log.write(f"jobs: cannot start: {e}\n".encode())
            log.close()
            write_json(path(d, jid, "rc"), dict(rc=127, ended=time.time()))
            ended(meta, jid)
            os._exit(0)
        rc = p.wait()
    write_json(path(d, jid, "rc"), dict(rc=128 - rc if rc < 0 else rc, ended=time.time()))
    ended(meta, jid)
    os._exit(0)


def ended(meta, jid):
    if meta.get("wake"):
        try:
            os.makedirs(meta["wake"], exist_ok=True)
            with open(os.path.join(meta["wake"], f"job.{jid}.{secrets.token_hex(4)}"), "w"):
                pass
        except OSError:
            pass


def find(d, which):
    """A job by id (digits) or the newest running job of that name → its dict, or None."""
    if str(which).isdigit():
        return get(d, int(which))
    live = running(d, which)
    return live[-1] if live else None


def stop(d, which, sig="TERM"):
    """Ask job which (id or name) to stop: sig to its command's main process → the job, or None when nothing of that runs."""
    if not os.path.isdir(d):
        return None
    with Lock(d):
        j = find(d, which)
        if not j or j["state"] != "running" or j.get("unconfirmed"):
            return None
        write_json(path(d, j["id"], "stop"), dict(t=time.time(), signal=sig))
        pids = read_json(path(d, j["id"], "pid")) or {}
    if alive(pids.get("main")):
        try:
            os.kill(pids["main"][0], SIGS[sig])
        except ProcessLookupError:
            pass
    return j


def group(pgid):
    """The live (not zombie) processes of process group pgid, from /proc → [pid]."""
    return sorted(p for p, st in C.proc_scan() if st[0] != "Z" and int(st[2]) == pgid)


def stop_all(d, which):
    """Stop job which (id or name) and every process its command started: TERM to its process group (the session the command
    leads; what starts a session of its own, as the file service does, is not in it), KILL to what is left after STOP_WAIT
    seconds. A job that ended with processes of its group still there has those stopped (its state stays). → (the job, the pids
    signalled, the pids killed), or None when nothing of it runs (or its pid is another process's now)."""
    if not os.path.isdir(d):
        return None
    with Lock(d):
        j = find(d, which)
        if not j or j.get("unconfirmed"):
            return None
        main = (read_json(path(d, j["id"], "pid")) or {}).get("main")
        if not main and j["state"] == "running":
            write_json(path(d, j["id"], "stop"), dict(t=time.time(), signal="TERM"))
            return j, [], []
    if not main or not isinstance(main[0], int) or main[0] <= 1:
        return None
    if ticks(main[0]) is not None and not alive(main):
        return None
    pids = group(main[0])
    if not pids:
        return None
    if j["state"] == "running":
        write_json(path(d, j["id"], "stop"), dict(t=time.time(), signal="TERM"))
    try:
        os.killpg(main[0], signal.SIGTERM)
    except ProcessLookupError:
        return j, pids, []
    t0 = time.time()
    while group(main[0]) and time.time() - t0 < STOP_WAIT:
        time.sleep(0.1)
    left = group(main[0])
    if left:
        try:
            os.killpg(main[0], signal.SIGKILL)
        except ProcessLookupError:
            left = []
    return j, pids, left


def remove(d, jid, *, expected=None, now=None):
    """Remove an ended job, or retain it if automatic pruning observed an earlier state."""
    j = get(d, jid, now)
    if not j or j["state"] == "running" or (expected is not None and j != expected):
        return False
    for what in F:
        try:
            os.unlink(path(d, jid, what))
        except FileNotFoundError:
            pass
    return True


def prune(d, now=None):
    """Keep retry evidence while retiring old jobs."""
    from relay_flow import retry_records
    now = now or time.time()
    js = jobs(d, now)
    newest = {j["name"]: j["id"] for j in js}
    keep = retry_records(js)
    for j in js:
        if j["state"] == "running" or now - (j["ended"] or j["started"]) <= P.JOB_KEEP:
            continue
        if j["id"] in keep or (j.get("step") not in P.TASK_TRANSFER_STEPS and j["state"] == "failed" and newest[j["name"]] == j["id"]):
            continue
        remove(d, j["id"], expected=j, now=now)


def tail(d, jid, n=50):
    try:
        with open(path(d, jid, "log"), "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - 200 * n))
            return b"\n".join(f.read().split(b"\n")[-n - 1:]).decode("utf-8", "replace")
    except OSError:
        return ""


def main(argv):
    if argv[:1] == ["_run"] and len(argv) == 3:
        return run(argv[1], int(argv[2]))
    ap = argparse.ArgumentParser(prog="jobs.py", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start")
    s.add_argument("dir")
    s.add_argument("--name", required=True)
    s.add_argument("--cwd")
    s.add_argument("--set", action="append", default=[], metavar="K=V")
    s = sub.add_parser("list")
    s.add_argument("dir")
    s.add_argument("--json", action="store_true")
    s = sub.add_parser("stop")
    s.add_argument("dir")
    s.add_argument("which")
    s.add_argument("--signal", default="TERM", choices=sorted(SIGS))
    s = sub.add_parser("log")
    s.add_argument("dir")
    s.add_argument("id", type=int)
    s.add_argument("-n", type=int, default=50)
    s = sub.add_parser("rm")
    s.add_argument("dir")
    s.add_argument("id", type=int)
    cut = argv.index("--") if "--" in argv else len(argv)
    a, cmd = ap.parse_args(argv[:cut]), argv[cut + 1:]
    d = os.path.expanduser(a.dir)
    if a.cmd == "start":
        if not cmd:
            ap.error("start needs a command after --")
        try:
            print(start(d, a.name, " ".join(cmd), cwd=a.cwd, **dict(kv.split("=", 1) for kv in a.set)))
        except Busy as e:
            print(f"jobs.py: {e}", file=sys.stderr)
            return P.EXIT["job_busy"]
        except RuntimeError as e:
            print(f"jobs.py: {e}", file=sys.stderr)
            return P.EXIT["job_failed"]
    elif a.cmd == "list":
        js = jobs(d)
        if a.json:
            print(json.dumps(js, ensure_ascii=False))
        for j in js if not a.json else ():
            when = time.strftime("%m-%d %H:%M", time.localtime(j["started"]))
            print(f"{j['id']:>5}  {j['state']:<8} {'' if j['rc'] is None else j['rc']:>4}  {when}  {j['name']}")
    elif a.cmd == "stop":
        if not stop(d, a.which, a.signal):
            print(f"jobs.py: nothing running for {a.which}", file=sys.stderr)
            return P.EXIT["job_none"]
    elif a.cmd == "log":
        sys.stdout.write(tail(d, a.id, a.n))
    elif a.cmd == "rm":
        if not remove(d, a.id):
            print(f"jobs.py: job {a.id} is running or gone", file=sys.stderr)
            return P.EXIT["job_none"]
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

#!/usr/bin/env python3
"""Jobs: commands a machine runs detached from whoever started them, each with its own record in a jobs dir. They replace a
process supervisor: the hub runs its transfers, fetches, backups and env builds as jobs in its state dir, and a resident
executor runs each worker as a job in <root>/proto.ROOT["jobs"].

A job N has flat files in the dir (names in proto.JOB_FILES): N.json (id, attempt, name, cmd, cwd, started and the caller's fields, written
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
"""
import argparse
import fcntl
import hashlib
import json
import os
import secrets
import shlex
import signal
import stat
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
    # Only N.json creates a job. The attempt travels with the record across chmod and restore.
    if isinstance(o, dict) and "id" in o and os.path.basename(p) == f"{o['id']}{F['meta']}" and "attempt" not in o:
        o = dict(o, attempt=secrets.token_hex(12))
    C.atomic_write(p, json.dumps(o, ensure_ascii=False), mode=0o600)


def _count(v):
    return v is None or (type(v) is int and v >= 0)


def _files(old, event, at, mono):
    op = event.get("op")
    field = P.XFER_OPS.get(op) if isinstance(op, str) else None
    if not field or event.get("phase") != P.XFER_FILE_PHASE[field]:
        return None
    n, batch = event.get(field), event.get("batch")
    if (type(n) is not int or n < 0 or not all(_count(event.get(k)) for k in P.XFER_COUNTS)
            or batch is not None and type(batch) not in (int, float)):
        return None
    if old is not None and None not in (batch, old.get("batch")) and batch < old["batch"]:
        return None
    within = old is not None and old.get("batch") == batch
    same = within and old["op"] == op
    if within and P.XFER_STAGES.index(field) < P.XFER_STAGES.index(P.XFER_OPS[old["op"]]):
        return None
    if same and n < old["n"]:
        return None
    total = event.get(P.XFER_TOTALS.get(field, ""))
    if total is None and same:
        total = old.get("total")
    if total is not None and n > total:
        return None
    files = dict(op=op, n=n, at=at, channel=event["channel"])
    if batch is not None:
        files["batch"] = batch
    if total is not None:
        files["total"] = total
    for k in ("scanned", "reused", "found"):
        v = event.get(k, old.get(k) if same else None)
        if v is not None:
            files[k] = v
    marks = [m for m in (old.get("marks") or ()) if mono - P.XFER_PACE <= m[0] <= mono] if same else []
    if not marks or mono - marks[-1][0] >= 1:
        marks.append([mono, n])
    t0, n0 = marks[0]
    files["marks"] = marks
    files["rate"] = round((n - n0) / (mono - t0), 1) if mono > t0 else (old.get("rate") if same else None)
    return files


def merge(old, event, at, mono):
    """The job's snapshot after one event, or None when the event is invalid, out of date or changes nothing.
    Pure: no clock, no files."""
    phase = event.get("phase")
    if "outcome" in event:
        if event["outcome"] not in P.XFER_OUTCOMES:
            return None
        return dict(old, outcome=event["outcome"], wait=None, last=at)
    if "body" in event:
        if event["body"] not in P.XFER_BODIES or old.get("sent"):
            return None
        return dict(old, body=event["body"], wait=None, last=at)
    if not isinstance(event.get("channel"), str):
        return None
    wait = old.get("wait")
    if "waited" in event:
        if wait and wait["why"] == event["waited"] and wait["channel"] == event["channel"]:
            return dict(old, wait=None, last=at)
        return None
    new = dict(old, last=at)
    if phase in P.XFER_FILE_PHASE.values():
        if (label := event.get("batch")) is not None:
            if not _number(label):
                return None
            seen = list(old.get("batches") or ())
            if label not in seen:
                seen.append(label)
            event, new["batches"] = dict(event, batch=seen.index(label)), seen
        files = _files(old.get("files"), event, at, mono)
        if files is None:
            return None
        new["files"] = files
        return new
    if phase == "waiting":
        if event.get("waiting") not in P.XFER_WAIT_REASONS:
            return None
        new["wait"] = dict(why=event["waiting"], at=at, channel=event["channel"])
        if type(event.get("receiving")) is bool:
            new["wait"]["receiving"] = event["receiving"]
        return new
    started = event.get("stream_started")
    if wait and wait["channel"] == event["channel"]:
        new["wait"] = None
    if phase not in P.XFER_PHASES:
        return None
    row = {k: event.get(k) for k in ("moved", "traffic", "round", "total", "speed", "average", "receiving", "confirmed", "active_seconds")}
    if (type(started) not in (float, int) or not 0 < started < 1e11
            or any(type(row[k]) is not int or row[k] < 0 for k in ("moved", "traffic", "round"))
            or not all(_count(row[k]) for k in ("total", "speed", "average"))
            or row["moved"] > row["traffic"] or type(row["receiving"]) is not bool):
        return None
    key = str(started)
    streams, durations = dict(old.get("streams") or {}), dict(old.get("stream_seconds") or {})
    previous, number, closed, accepted = streams.get(key, (0, 0, False, 0))
    done = row["confirmed"] if row["confirmed"] is not None else 0
    if not event["channel"] or closed or row["traffic"] < previous or row["round"] < number or type(done) is not int or done < accepted:
        return None
    elapsed = row["active_seconds"]
    if elapsed is not None:
        if type(elapsed) not in (int, float) or not durations.get(key, 0) <= elapsed < 1e11:
            return None
        durations[key] = elapsed
    ended = phase in ("finished", "failed")
    streams[key] = (row["traffic"], row["round"], ended, done)
    delta = row["traffic"] - previous
    sent = (old.get("sent") or 0) + delta
    bins = [list(b) for b in old.get("traffic_bins") or ()]
    if delta:
        lane = [int(at // 60) * 60, event["channel"], row["receiving"]]
        if bins and bins[-1][:3] == lane:
            bins[-1][3] += delta
        else:
            bins.append([*lane, delta])
    if sent:
        new["body"] = None
    new.update(streams=streams, stream_seconds=durations, sent=sent, traffic_bins=bins,
               confirmed=(old.get("confirmed") or 0) + done - accepted)
    if sent and all(not s[0] or durations.get(k) for k, s in streams.items()):
        new["active_seconds"] = sum(durations[k] for k, s in streams.items() if s[0])
        new["average"] = int(sent / new["active_seconds"])
    else:
        new["active_seconds"] = new["average"] = None
    current = old.get("bytes")
    order = list(streams)
    shown = str(current["stream"]) if current else None
    if current is None or shown == key or current["closed"] or shown not in order or order.index(key) > order.index(shown):
        reading = dict(stream=started, round=row["round"], moved=row["moved"], traffic=row["traffic"], confirmed=done,
                       speed=row["speed"] if phase == "copying" else None, at=at, closed=ended, bad=phase == "failed",
                       channel=event["channel"], receiving=row["receiving"])
        if row["total"] is not None:
            reading["total"] = row["total"]
        new["bytes"] = reading
    return new


def _number(value):
    return type(value) in (int, float) and 0 <= value < float("inf")


def covered(sample):
    """Only a complete append-only prefix is usable with a cumulative byte cursor."""
    bins = sample.get("traffic_bins")
    sent = sample.get("sent")
    return (type(sent) is int and sent >= 0 and isinstance(bins, list)
            and all(isinstance(b, list) and len(b) == 4 and type(b[0]) is int and 0 <= b[0] < 1e11
                    and isinstance(b[1], str) and b[1] and type(b[2]) is bool and type(b[3]) is int and b[3] > 0 for b in bins)
            and sum(b[3] for b in bins) == sent)


def valid_sample(s, started):
    """Check the wire document once, before using any optional readings or totals."""
    if (not isinstance(s, dict) or type(s.get("model")) is not int or s["model"] != P.XFER_MODEL
            or not P.valid_stamp(started) or not P.valid_stamp(s.get("started")) or s["started"] != started
            or not P.valid_stamp(s.get("last")) or s["last"] >= 1e11
            or any(s.get(k) is not None and s[k] not in legal for k, legal in (("body", P.XFER_BODIES), ("outcome", P.XFER_OUTCOMES)))
            or any(not _count(s.get(k)) for k in ("confirmed", "average"))
            or s.get("active_seconds") is not None and not _number(s["active_seconds"])):
        return False
    f, b, w = s.get("files"), s.get("bytes"), s.get("wait")
    if any(part is not None and (not isinstance(part, dict) or not P.valid_stamp(part.get("at")) or part["at"] >= 1e11
                                 or not isinstance(part.get("channel"), str)) for part in (f, b, w)):
        return False
    if w and (w.get("why") not in P.XFER_WAIT_REASONS or "receiving" in w and type(w["receiving"]) is not bool):
        return False
    if f and (not isinstance(f.get("op"), str) or f["op"] not in P.XFER_OPS or type(f.get("n")) is not int or f["n"] < 0
              or not all(_count(f.get(k)) for k in ("total", "scanned", "found", "reused", "batch"))
              or f.get("total") is not None and f["n"] > f["total"]
              or f.get("rate") is not None and not _number(f["rate"])):
        return False
    if f:
        marks = f.get("marks", [])
        if (not isinstance(marks, list) or any(not isinstance(m, list) or len(m) != 2 or not _number(m[0])
                                               or type(m[1]) is not int or not 0 <= m[1] <= f["n"] for m in marks)):
            return False
    if "sent" in s or "traffic_bins" in s or b:
        if not covered(s) or s["sent"] and (not b or s.get("body")):
            return False
    if b:
        streams = s.get("streams")
        durations = s.get("stream_seconds", {})
        if (not isinstance(streams, dict) or not isinstance(durations, dict)
                or any(k not in streams or not _number(v) for k, v in durations.items()) or not P.valid_stamp(b.get("stream")) or not b["channel"]
                or not all(type(b.get(k)) is bool for k in ("receiving", "closed", "bad"))
                or not all(type(b.get(k)) is int and b[k] >= 0 for k in ("moved", "traffic", "round", "confirmed"))
                or b["moved"] > b["traffic"] or not _count(b.get("total")) or not _count(b.get("speed"))
                or any(not isinstance(v, (list, tuple)) or len(v) != 4 or type(v[2]) is not bool
                       or not all(type(v[i]) is int and v[i] >= 0 for i in (0, 1, 3)) for v in streams.values())
                or str(b["stream"]) not in streams
                or list(streams[str(b["stream"])]) != [b["traffic"], b["round"], b["closed"], b["confirmed"]]
                or sum(v[0] for v in streams.values()) != s["sent"] or sum(v[3] for v in streams.values()) != s.get("confirmed")):
            return False
    return True


def sample_for(d, job):
    s = read_json(path(d, job["id"], "xfer"))
    return s if valid_sample(s, job["started"]) else {}


def transfer_update(event):
    """Atomic across threads and processes. Never overwrite a different generation or discard an unreadable prefix."""
    target = os.environ.get("TASKQ_XFER")
    if not target:
        return
    try:
        filename, started = json.loads(target)
        with Lock(os.path.dirname(filename)):
            old = read_json(filename, strict=True)
            if old is None:
                old = dict(started=started, model=P.XFER_MODEL, sent=0, traffic_bins=[])
            elif not valid_sample(old, started):
                return
            new = merge(old, event, time.time(), time.monotonic())
            if new is not None and valid_sample(new, started):
                write_json(filename, new)
    except (OSError, TypeError, ValueError, KeyError, AttributeError, OverflowError):
        pass  # progress reporting cannot interrupt the command or its diagnostics


def ticks(pid, *, strict=False):
    """Start time of process pid in clock ticks since boot (tells a reused pid apart), or None when it is not there."""
    st = C.proc_stat(pid, strict=strict)
    return None if not st or st[0] == "Z" else int(st[19])


def _validate_pid(pt):
    if (not isinstance(pt, list) or len(pt) != 2 or type(pt[0]) is not int or pt[0] <= 1
            or type(pt[1]) is not int or pt[1] < 0):
        raise ValueError("unreadable job process identity")


def alive(pt, *, strict=False):
    if strict and pt is not None:
        _validate_pid(pt)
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
    try:
        before = _source(d, jid)
    except FileNotFoundError:
        return None
    meta = read_json(path(d, jid, "meta"), strict=strict)
    if not isinstance(meta, dict):
        return None
    if strict and (type(meta.get("id")) is not int or meta["id"] != jid or not isinstance(meta.get("name"), str)
                   or type(meta.get("started")) not in (int, float) or not 0 <= meta["started"] < 1e11):
        raise ValueError(f"incomplete or mismatched record for job {jid}")
    if name is not None and meta["name"] != name:
        return None

    def read(what):
        return read_json(path(d, jid, what), strict=True)

    if before != _source(d, jid):
        raise ValueError(f"job {jid} changed while reading")
    source = json.dumps([os.path.realpath(d), jid, meta.get("name"), meta.get("started"), *before], separators=(",", ":")).encode()
    j = dict(meta, rc=None, ended=None, pid=None, stop=None, ref=hashlib.sha256(source).hexdigest()[:24])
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
                return outcome(j, stop, None)
        if type(rc.get("rc")) is not int or type(rc.get("ended")) not in (int, float):
            raise ValueError(f"job {jid} has no readable exit record")
        return outcome(j, stop, rc)
    except (OSError, ValueError, TypeError):
        if strict:
            raise
        return dict(j, state="running", unconfirmed=True)


def _source(d, jid):
    st = os.stat(path(d, jid, "meta"), follow_symlinks=False)
    return [st.st_dev, st.st_ino, st.st_ctime_ns, st.st_size]


def transfer_record(d, step, site, key, cmd, placement):
    """Only the process released by this wrapper can use its original private assignment."""
    try:
        filename, started = json.loads(os.environ["TASKQ_XFER"])
        jid = int(os.path.basename(filename).split(".")[0])
        if filename != os.path.abspath(path(d, jid, "xfer")):
            raise ValueError
        with Lock(d):
            pid = os.getpid()
            pids = read_json(path(d, jid, "pid"), strict=True)
            born = ticks(pid, strict=True)
            if not born or not pids or pids.get("main") != [pid, born] or pids.get("source") != _source(d, jid):
                raise ValueError
            with os.fdopen(os.open(path(d, jid, "meta"), os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK)) as f:
                st = os.fstat(f.fileno())
                if (not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or st.st_mode & 0o077 or st.st_nlink != 1
                        or pids["source"] != [st.st_dev, st.st_ino, st.st_ctime_ns, st.st_size]):
                    raise ValueError
                meta = json.load(f)
            if (not isinstance(meta, dict) or meta.get("id") != jid or meta.get("started") != started
                    or meta.get("name") != f"{step}:{key}" or meta.get("step") != step or meta.get("to") != site
                    or meta.get("key") != key or meta.get("placement") != placement or meta.get("cmd") != cmd
                    or any(os.path.lexists(path(d, jid, what)) for what in ("rc", "stop"))):
                raise ValueError
            return meta
    except (KeyError, OSError, TypeError, ValueError, AttributeError):
        raise RuntimeError("cannot verify original Hub transfer job") from None


def attempt(job):
    value = job.get("attempt")
    if not isinstance(value, str) or len(value) != 24 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError(f"job {job['id']} has no verifiable attempt")
    return value


def by_attempt(rows):
    """Refuse ambiguous records before consuming, charging or retiring any of them."""
    records = {}
    for job in rows:
        identity = attempt(job)
        if records.setdefault(identity, job) != job:
            raise ValueError(f"conflicting jobs for attempt {identity}")
    return records


def outcome(job, stop, rc):
    if (stop or {}).get("withdraw"):
        job["withdrawn"] = True
    if "retried" in (rc or stop or {}):
        if (rc or stop)["retried"] != job.get("attempt", job["ref"]):
            raise ValueError(f"job {job['id']} has conflicting retry evidence")
        job["retried"] = True
    if not rc:
        return dict(job, state="stopped" if stop else "lost", ended=job["stop"])
    state = "stopped" if stop else "done" if rc["rc"] == 0 else "failed"
    return dict(job, state=state, rc=rc["rc"], ended=rc["ended"])


def record(d, jid):
    j = get(d, jid, strict=True)
    return (j, j["ref"]) if j else (None, None)


def consume(d, targets):
    """With the jobs lock held, recheck all original attempts before marking their terminal evidence."""
    targets = by_attempt(targets).values()
    for j in targets:
        if get(d, j["id"], strict=True) != j:
            raise ValueError(f"job {j['id']} changed during retry")
    for j in targets:
        p = path(d, j["id"], "rc" if j["rc"] is not None else "stop")
        write_json(p, dict(read_json(p, strict=True), retried=j["attempt"]))


def current(rows, *, claim=None):
    """Keep active jobs and the latest unresolved outcomes for the current assignment."""
    from relay_flow import unresolved
    latest = {j["name"]: j for j in rows if j.get("step") not in P.TASK_TRANSFER_STEPS}
    visible = {id(j) for j in latest.values() if j["state"] in ("failed", "lost")}
    if claim:
        visible.update(id(group[0]) for group in unresolved(rows, claim))
    return [j for j in rows if j["state"] == "running" or id(j) in visible]


def jobs(d, now=None, *, strict=False):
    """Oldest first. A new installation may have no job directory yet."""
    try:
        listed = ids(d, strict=strict)
    except FileNotFoundError:
        return []
    return [j for i in listed if (j := get(d, i, now, strict=strict))]


def hub_jobs():
    """An unreadable job is not evidence its operation finished."""
    import cfg
    try:
        return jobs(cfg.state(P.JOBS), strict=True)
    except (OSError, ValueError, TypeError, KeyError):
        return None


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


def transfer_argv(cmd):
    """Decode one canonical invocation. Never let a second shell reinterpret transfer arguments."""
    if not isinstance(cmd, str):
        return
    try:
        args = shlex.split(cmd)
    except ValueError:
        return
    if shlex.join(args) != cmd or P.inline_credential(args) or "--token" in args:
        return
    if args[:1] == ["exec"]:
        args = args[1:]
    if args and os.path.basename(args[0]) not in ("sh", "bash", "dash", "zsh", "ksh", "env"):
        return args


def start(d, name, cmd, cwd=None, env=None, **meta):
    """Start cmd (a bash command line) as job name → its id; meta goes into N.json (wake: see above). Raises Busy when a job of
    that name is running, RuntimeError when the wrapper could not start the command."""
    meta.pop("attempt", None)
    if meta.get("step") in P.TASK_TRANSFER_STEPS and not transfer_argv(cmd):
        raise RuntimeError("invalid transfer command")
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
        source = _source(d, jid)
    try:
        r = subprocess.run([sys.executable or "python3", os.path.abspath(__file__), "_run", d, str(jid), json.dumps(source)], env=env, stdin=subprocess.DEVNULL,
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
            try:
                reason = (tail(d, jid, 3) or "").strip()
            except (OSError, ValueError) as e:
                reason = str(e)
            raise RuntimeError(f"job {jid} ({name}) did not start: {reason}")
        if time.monotonic() >= deadline:
            # The detached wrapper might still start. Leave the reservation for a confirmed outcome.
            raise RuntimeError(f"job {jid} ({name}): timed out waiting for the wrapper to report startup")
        time.sleep(0.02)
    prune(d)
    return jid


def run(d, jid, source):
    """The wrapper: leave the caller (it returns at once, nobody has to reap this), run job jid's command, record both pids,
    wait, write N.rc."""
    if os.fork():
        return 0
    meta = {}
    with open(path(d, jid, "log"), "ab") as log:
        try:
            # Serialize the stop check, creation and pid publication. A concurrent
            # stop either prevents launch or sees the process it needs to signal.
            with Lock(d):
                if source != _source(d, jid) or any(os.path.isfile(path(d, jid, what)) for what in ("pid", "rc")):
                    os._exit(1)
                meta = read_json(path(d, jid, "meta"), strict=True)
                stop = read_json(path(d, jid, "stop"), strict=True)
                argv = transfer_argv(meta.get("cmd")) if meta.get("step") in P.TASK_TRANSFER_STEPS else ["bash", "-c", meta["cmd"]]
                if stop or not argv or time.time() - meta["started"] >= STARTING:
                    rc = 128 + SIGS[stop["signal"]] if stop else 127
                    write_json(path(d, jid, "rc"), dict(rc=rc, ended=time.time()))
                    ended(meta or {}, jid)
                    os._exit(0)
                # Gate the command itself on publication. If the wrapper dies or cannot
                # write the pid, EOF closes the gate without starting an untracked job.
                gate = 'read -r ok && exec "$@" </dev/null'
                env = os.environ.copy()
                env.pop("TASKQ_XFER", None)
                if meta.get("step") in P.TASK_TRANSFER_STEPS or meta.get("step") == P.BACKUP:
                    env["TASKQ_XFER"] = json.dumps([os.path.abspath(path(d, jid, "xfer")), meta["started"]])
                p = subprocess.Popen(["/bin/sh", "-c", gate, "taskq-launch", *argv], cwd=meta.get("cwd") or None, env=env,
                                     stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                try:
                    with p.stdin:
                        write_json(path(d, jid, "pid"), dict(source=source, wrapper=[os.getpid(), ticks(os.getpid())], main=[p.pid, ticks(p.pid)]))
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


def _members(d, jid, main, previous=None):
    """Only signal the original session. If its leader exited, require a surviving member or an inherited job log."""
    pgid, started = main
    members = {}
    for pid, st in C.proc_scan(strict=True):
        if int(st[2]) != pgid or st[0] == "Z":
            continue
        if int(st[3]) != pgid or pid == pgid and int(st[19]) != started:
            return {}
        members[pid] = int(st[19])
    if not members or pgid in members or previous and previous.items() & members.items():
        return members
    for pid in members:
        for fd in (1, 2):
            try:
                if os.path.samefile(f"/proc/{pid}/fd/{fd}", path(d, jid, "log")):
                    return members
            except (FileNotFoundError, ProcessLookupError):
                pass
    return {}


def stop_all(d, jid, *, expected=None, withdraw=None):
    """Stop the recorded process group, rechecking its identity before escalating a signal."""
    if not os.path.isdir(d):
        return None
    jid = int(jid)
    with Lock(d):
        j, ref = record(d, jid)
        if not j or expected is not None and expected != ref:
            return None
        pids = read_json(path(d, jid, "pid"), strict=True)
        if withdraw and (j["state"] != "running" or j["stop"] is not None):
            return None
        if pids is None and j["state"] == "running":
            if withdraw and not withdraw():
                return None
            write_json(path(d, jid, "stop"), dict(t=time.time(), signal="TERM", withdraw=bool(withdraw)))
            return j, [], []
        if pids is None:
            return None
        main = pids.get("main")
        _validate_pid(main)
        if os.stat(path(d, jid, "pid")).st_mtime_ns < os.stat(path(d, jid, "meta")).st_mtime_ns:
            raise ValueError(f"job {jid} has a stale process record")
        members = _members(d, jid, main)
        if not members or record(d, jid)[1] != ref:
            return None
        if j["state"] == "running":
            if withdraw and not withdraw():
                return None
            write_json(path(d, jid, "stop"), dict(t=time.time(), signal="TERM", withdraw=bool(withdraw)))
        try:
            os.killpg(main[0], signal.SIGTERM)
        except ProcessLookupError:
            return j, sorted(members), []
    deadline = time.monotonic() + STOP_WAIT
    while time.monotonic() < deadline and group(main[0]):
        time.sleep(0.1)
    with Lock(d):
        left = _members(d, jid, main, members)
        if left:
            if record(d, jid)[1] != ref:
                raise ValueError(f"job {jid} changed before KILL")
            try:
                os.killpg(main[0], signal.SIGKILL)
            except ProcessLookupError:
                left = {}
    return j, sorted(members), sorted(left)


def prune(d, now=None):
    """Keep retry evidence while retiring old jobs."""
    from relay_flow import retry_records, channel
    now = now or time.time()
    js = jobs(d, now)
    try:
        by_attempt(js)
    except ValueError as exc:
        print(f"preserving jobs: {exc}", file=sys.stderr)
        return
    newest = {channel(j): j["id"] for j in js if j["state"] not in ("lost", "running")}
    retained = set()
    keep = retry_records(js)
    cursors = None
    for j in js:
        group = channel(j)
        if j["rc"] is None or now - (j["ended"] or j["started"]) <= P.JOB_KEEP:
            if j["state"] in ("failed", "stopped"):
                retained.add(group)
            continue
        # The last request must outlive any older failure it supersedes.
        if j["id"] in keep or (newest.get(group) == j["id"] and (
                group in retained or j.get("step") not in P.TASK_TRANSFER_STEPS and j["state"] == "failed")):
            continue
        # Never destroy an unaccounted tail. Missing, old or truncated samples
        # with a file on disk need inspection, even when retry protection expires.
        sample = None
        if os.path.lexists(path(d, j["id"], "xfer")):
            if cursors is None:
                import cfg
                import db
                import sqlite3
                cursors = {}
                if os.path.realpath(d) == os.path.realpath(cfg.state(P.JOBS)):
                    try:
                        with db.reader() as conn:
                            cursors = db.get_meta(conn, P.TRAFFIC_CURSOR, {}).get("jobs", {})
                    except (OSError, ValueError, sqlite3.Error, AttributeError):
                        return
            sample = sample_for(d, j)
            identity = j["attempt"]
            if not covered(sample) or not isinstance(cursors, dict) or cursors.get(identity) != [sample["sent"], True]:
                retained.add(group)
                continue
        with Lock(d):
            if get(d, j["id"], now, strict=True) != j:
                return
            if os.path.lexists(path(d, j["id"], "xfer")) and (sample is None or sample_for(d, j) != sample):
                return
            for what in F:
                try:
                    os.unlink(path(d, j["id"], what))
                except FileNotFoundError:
                    pass


def tail(d, jid, n=50):
    """An empty log is valid. A missing job, unreadable log or replaced record is not."""
    if n < 1:
        raise ValueError("-n must be positive")
    job, ref = record(d, jid)
    if ref is None:
        return None
    with open(path(d, jid, "log"), "rb") as f:
        f.seek(0, 2)
        if f.seek(max(0, f.tell() - 200 * n)):
            f.readline()
        content = b"\n".join(f.read().split(b"\n")[-n - 1:]).decode("utf-8", "replace")
    if record(d, jid)[1] != ref:
        raise ValueError(f"job {jid} changed while reading the log")
    return "".join(redact(job, line) for line in content.splitlines(keepends=True))


def redact(job, line):
    if "--token" in line or job.get("claim_token") and job["claim_token"] in line:
        return "[redacted]" + ("\n" if line.endswith("\n") else "")
    return line


def main(argv):
    if argv[:1] == ["_run"] and len(argv) == 4:
        return run(argv[1], int(argv[2]), json.loads(argv[3]))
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
        try:
            js = jobs(d, strict=True)
        except (OSError, ValueError, TypeError) as e:
            ap.error(f"cannot read jobs: {e}")
        if a.json:
            print(json.dumps([{k: v for k, v in j.items() if k not in ("cmd", "claim_token", "ref", "attempt")} for j in js], ensure_ascii=False))
        for j in js if not a.json else ():
            when = time.strftime("%m-%d %H:%M", time.localtime(j["started"]))
            print(f"{j['id']:>5}  {j['state']:<8} {'' if j['rc'] is None else j['rc']:>4}  {when}  {j['name']}")
    elif a.cmd == "stop":
        if not stop(d, a.which, a.signal):
            print(f"jobs.py: nothing running for {a.which}", file=sys.stderr)
            return P.EXIT["job_none"]
    elif a.cmd == "log":
        try:
            content = tail(d, a.id, a.n)
            if content is None:
                print(f"jobs.py: no job {a.id}", file=sys.stderr)
                return P.EXIT["job_none"]
            sys.stdout.write(content)
        except (OSError, ValueError, TypeError) as e:
            ap.error(f"cannot read job log: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

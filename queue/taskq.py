#!/usr/bin/env python3
"""Task queue: one queue dir per host; the hub holds the main queue.

Worker calls: next / beat / release / missing. Queue edits: add / set / show / remove / stop / resume / status.
Each task executes one frozen pipeline step.
"""
import argparse
import collections
import fcntl
from contextlib import contextmanager, ExitStack, nullcontext
from functools import lru_cache
import json
import math
import os
import re
import shlex
import shutil
import signal
import socket
import sqlite3
import sys
import threading
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import spec as S  # noqa: E402
import frozen  # noqa: E402
import proto  # noqa: E402
import qstore  # noqa: E402
from common import atomic_write, format_problem, tail_lines  # noqa: E402

TQ = os.path.expanduser(os.environ.get("TASKQ_DIR", cfg.state("taskq", expand=False)))  # TASKQ_DIR: tests and relay sites (relay.py)
Q = proto.QUEUE  # names inside the queue dir
STALE_BEAT = int(os.environ.get("TASKQ_STALE_BEAT", proto.STALE_BEAT))  # a heartbeat older than this is stale (env var for tests only)
FRESH_LOG = int(os.environ.get("TASKQ_FRESH_LOG", proto.FRESH_LOG))    # a part log updated this recently means someone is training
LOCK_WAIT = float(os.environ.get("TASKQ_LOCK_WAIT", proto.LOCK_WAIT))  # retry interval while waiting for the lock (seconds; env var for tests only)
LOCK_DEAD, LOCK_REMOTE, LOCK_MAX = proto.LOCK_DEAD, proto.LOCK_REMOTE, proto.LOCK_MAX  # take a lock dir untouched this long: holder dead / on another host / alive here
LOCK_KEEP = float(os.environ.get("TASKQ_LOCK_KEEP", proto.LOCK_KEEP))  # a holder touches its lock dir this often: only a dead or frozen one goes untouched (env var for tests only)
HALF_CLAIM = proto.HALF_CLAIM  # a claim that only made the dir, no info, is stale after this long
X = proto.EXIT
NOTHING, WAIT, PAUSED = X["nothing"], X["wait"], X["paused"]   # claim exit codes
REFUSED, GONE = X["refused"], X["gone"]  # remove exit codes: refused (assigned, claimed, busy, files unreadable) / gone
LOST = X["lost"]  # beat --strict: some claims are no longer ours
safe = proto.safe
_DB = qstore.hub_db()  # the hub queue in the hub database; None: the queue dir TQ


def ST():
    """This queue's store (qstore.py): the hub database's queue tables, or the queue dir TQ."""
    return _DB or qstore.FileStore(TQ)


def tasks_path():
    return ST().where()


def have_queue():
    return ST().exists()


# ---------------- tasks ----------------
class IncompleteQueue(SystemExit):
    """Incomplete input is never a valid basis for edits or claims."""


def bad_lines(bad):
    more = f" and {len(bad) - 1} more" if len(bad) > 1 else ""
    return f"{tasks_path()}: line {bad[0][0]}{more} cannot be read ({bad[0][1][:80]}); fix or delete it by hand, the queue is not changed until then"


def read_tasks(*, keys=None):
    """The queue's tasks by (nice, order), optionally restricted to a set of keys."""
    store = ST()
    out, bad = store.read_tasks(keys=keys)
    if bad:
        raise IncompleteQueue(bad_lines(bad))
    return sorted(out, key=lambda t: (t["nice"], t["order"], t["key"]))


def write_tasks(tasks):
    """Replace the executor queue only while our lock is still valid and the entire file was readable."""
    if Lock.held:
        Lock.held.check()
    rows = [{k: t.get(k) for k in proto.TASK_FIELDS if k != "spec" or t.get("spec")}
            for t in sorted(tasks, key=lambda t: (t["nice"], t["order"], t["key"]))]
    ST().write_tasks(rows, guard=queue_publish_fence)


class Lock:
    """The queue lock (a dir with an owner file: host, pid, a random token). While held, a thread touches the dir every
    LOCK_KEEP seconds, so a holder that is working never looks stale however long it takes; one that is dead or frozen does
    and is taken over (LOCK_DEAD / LOCK_REMOTE / LOCK_MAX). A frozen holder may wake up later: check() before changing the
    queue stops it from writing what it read back then."""
    held = None  # the lock this process holds

    def __new__(cls, tries=600, *, timeout=None):
        if _DB is not None:
            return _db_lock(_DB, tries, timeout=timeout)
        return super().__new__(cls)

    def __init__(self, tries=600, *, timeout=None):
        self.d = os.path.join(TQ, Q["lock"])
        self.tries = tries
        self.timeout = timeout
        self.me = None
        self.dir_id = None
        self.done = threading.Event()

    @contextmanager
    def registration(self):
        """One permanent, short mutex for creating or recycling the owner directory."""
        fd = os.open(self.d + ".registration", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        finally:
            os.close(fd)

    def __enter__(self):
        os.makedirs(TQ, mode=0o700, exist_ok=True)
        deadline = None if self.timeout is None else time.monotonic() + self.timeout
        for attempt in range(self.tries):
            try:
                with self.registration():
                    if self._register():
                        Lock.held = self
                        return self
            except BlockingIOError:
                pass
            if attempt + 1 == self.tries:
                break
            delay = LOCK_WAIT if deadline is None else min(LOCK_WAIT, deadline - time.monotonic())
            if delay <= 0:
                break
            time.sleep(delay)
            if deadline is not None and time.monotonic() >= deadline:
                break
        raise SystemExit("cannot acquire the queue lock")

    def _register(self):
        try:
            os.mkdir(self.d, mode=0o700)
        except FileExistsError:
            try:
                old = self._ident(self.d)
                age = time.time() - old[1] / 1e9
                if age > {"alive": LOCK_MAX, "remote": LOCK_REMOTE}.get(self._holder(), LOCK_DEAD):
                    with self.fence():
                        if self._ident(self.d) != old:
                            return False
                        stale = f"{self.d}.stale{os.getpid()}"
                        os.rename(self.d, stale)
                        if self._ident(stale) != old:  # an older client took over after our check
                            if not os.path.lexists(self.d):
                                os.rename(stale, self.d)
                        else:
                            shutil.rmtree(stale, ignore_errors=True)
            except (BlockingIOError, FileNotFoundError):
                pass
            return False
        me = f"{socket.gethostname()}\t{os.getpid()}\t{os.urandom(6).hex()}\n"
        fd = os.open(self.d, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            st = os.fstat(fd)
            visible = os.stat(self.d)
            if (st.st_dev, st.st_ino) != (visible.st_dev, visible.st_ino):
                return False
            try:
                def open_owner(_path, flags):
                    return os.open(proto.LOCK_OWNER, flags | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
                with open(os.path.join(self.d, proto.LOCK_OWNER), "w", opener=open_owner) as f:
                    f.write(me)
            except FileExistsError:
                return False  # another registration did not belong to our mkdir
            except OSError:
                st = os.fstat(fd)
                self.dir_id = (st.st_ino, st.st_mtime_ns)
            else:
                self.me = me
            if not self.mine():
                self.me = self.dir_id = None
                return False
            if self.me is not None:
                threading.Thread(target=self._keep, daemon=True).start()
            return True
        finally:
            os.close(fd)

    @contextmanager
    def fence(self):
        """Pin the current lock generation through a short commit or takeover.
        The owner inode is unique to the generation. Never block behind a frozen writer."""
        try:
            fd = os.open(os.path.join(self.d, proto.LOCK_OWNER), os.O_RDWR)
        except FileNotFoundError:
            fd = os.open(self.d, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        finally:
            os.close(fd)

    def _keep(self):
        while not self.done.wait(LOCK_KEEP):
            try:
                fd = os.open(self.d, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    if not self.mine():
                        return
                    os.utime(fd)  # pin the generation, even if the directory is renamed after the check
                finally:
                    os.close(fd)
            except OSError:
                return

    def mine(self):
        """Is the lock still ours (the owner file holds our token; without one, the dir is the one we made)?"""
        try:
            if self.me is not None:
                return open(os.path.join(self.d, proto.LOCK_OWNER)).read() == self.me
            st = os.stat(self.d)
            return (st.st_ino, st.st_mtime_ns) == self.dir_id
        except OSError:
            return False

    def check(self):
        """Call before changing the queue under the lock."""
        if not self.mine():
            raise SystemExit("lost the queue lock (this process stalled and the lock was taken over): nothing more is written")

    @staticmethod
    def _ident(d):
        """Identify a lock: inode (ext4 reuses it quickly), mtime (ns), owner contents."""
        st = os.stat(d)
        try:
            owner = open(os.path.join(d, proto.LOCK_OWNER)).read()
        except OSError:
            owner = None
        return (st.st_ino, st.st_mtime_ns, owner)

    def _holder(self):
        """Holder -> alive (this host, process still there) / remote (another host) / dead (no process, no owner)."""
        try:
            host, pid, _ = open(os.path.join(self.d, proto.LOCK_OWNER)).read().split("\t")
            if host != socket.gethostname():
                return "remote"
            os.kill(int(pid), 0)
        except PermissionError:
            return "alive"
        except (OSError, ValueError):
            return "dead"
        return "alive"

    def __exit__(self, *a):
        Lock.held = None
        self.done.set()
        try:
            with self.fence():
                if not self.mine():
                    return
                p = os.path.join(self.d, proto.LOCK_OWNER)
                if os.path.lexists(p):
                    os.remove(p)
                os.rmdir(self.d)
        except OSError:
            pass


@contextmanager
def queue_publish_fence():
    """Serialize a short filesystem publication with takeover, after payload preparation."""
    lock = Lock.held
    with (lock.fence() if lock else nullcontext()):
        if lock:
            lock.check()
        yield


@contextmanager
def _commit(key, expected):
    """Publish only to the observed claim generation, without a check-to-takeover window."""
    with queue_publish_fence():
        if ST().claim(key) != expected:
            raise SystemExit(f"{key}: claim changed while holding the queue lock; retry")
        yield


@contextmanager
def _db_lock(store, tries, *, timeout=None):
    """Wait for the hub transaction using the queue lock deadline. Never retry the caller's edits."""
    import db
    budget = tries * LOCK_WAIT if timeout is None else max(0, timeout)
    deadline = time.monotonic() + budget
    with ExitStack() as stack:
        while True:
            remaining = max(0, deadline - time.monotonic())
            try:
                conn = store.conn(timeout=remaining)
                before = conn.execute("PRAGMA busy_timeout").fetchone()[0]
                conn.execute(f"PRAGMA busy_timeout={max(0, int(1000 * (deadline - time.monotonic())))}")
                try:
                    stack.enter_context(db.tx(conn))
                finally:
                    conn.execute(f"PRAGMA busy_timeout={before}")
                if budget and time.monotonic() >= deadline:
                    raise SystemExit("cannot acquire the queue lock (deadline expired)")
                break
            except sqlite3.OperationalError as e:
                code = getattr(e, "sqlite_errorcode", None)
                if (code is None or code & 255 not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                        or not budget or time.monotonic() >= deadline):
                    raise SystemExit(f"cannot acquire the queue lock ({e})") from None
                time.sleep(min(LOCK_WAIT, max(0, deadline - time.monotonic())))
        yield


# ---------------- task specs ----------------
def spec_of(t):
    """Validate the frozen row without consulting current defaults or a mutable pipeline."""
    try:
        s = S.from_sent(t.get("spec"), stored=True)
        if s["key"] != t["key"]:
            raise S.SpecError(f"step key {s['key']} does not match the recorded {t['key']}")
        if s.get("plan_id") and t.get("params") != s.get("params"):
            raise S.SpecError("queue metadata differs from its frozen step")
        return s
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        t["bad"] = str(e) if isinstance(e, S.SpecError) else f"{type(e).__name__}: {e}"
        return None


class DiskError(Exception):
    """The data dir cannot be read (disk not mounted, store unreachable): done and log age cannot be judged, so no claiming or assigning."""


def facts(tasks, full=None, *, specs=None):
    """Results and logs in the data dir for these tasks (spec.facts) -> {task name: ...}; tasks with a bad spec are left out.
    full: the keys that get every fact, the others only what state() reads (spec.facts lean); None: every key.
    An executor queue, or the hub when it is the store, uses the local data dir (cfg.data_dir); the hub queue with the store elsewhere uses the store (site_ops facts, same function). Unreadable -> DiskError."""
    items = []
    for t in tasks:
        s = spec_of(t) if specs is None else specs[t["key"]]
        if s is None:
            continue
        if full is None or t["key"] in full:
            ci = claim_info(t["key"]) or {}
            items.append(dict(spec=s, since=t.get("added"), tags=[ci.get("log") or ci.get("worker") or ci.get("assigned")]))
        else:
            items.append(dict(spec=s, since=t.get("added"), tags=[], lean=True))
    root, at = cfg.data_dir(), time.time()
    try:
        if root:
            return S.facts(items if cfg.on_executor() else [dict(it, spec=S.at_store(it["spec"])) for it in items], root)
        if not items:
            return {}
        import relay_remote as RM
        out = RM.store_op("facts", dict(items=[dict(it, spec=S.sendable(it["spec"])) for it in items]), timeout=300)
        for f in out.values():
            f["at"] = at  # this machine's clock, taken before asking (state compares it with release times written here)
        return out
    except (OSError, RuntimeError) as e:
        raise DiskError(f"cannot read data dir {' ' + root if root else '(on the store)'}: {e}") from None


# ---------------- state ----------------
def claim_info(key):
    return ST().claim(key)


def read_tail(path, limit=proto.FAIL_TAIL_LINES):
    """Redacted lines from the latest attempt. A Slurm job may append several attempts to one log."""
    out, left = [], proto.FAIL_TAIL_BYTES
    for ln in reversed(tail_lines(path)):
        ln = ln.rstrip().rsplit("\r", 1)[-1]
        if not ln:
            continue
        header = re.fullmatch(proto.LOG_HEAD, ln)
        ln = proto.log_line(ln)[:proto.FAIL_TAIL_WIDTH]
        left -= len(ln) + 1
        if left < 0:
            break
        out.append(ln)
        if header or len(out) == limit:
            break
    return out[::-1]


def write_fail_tail(key, rec):
    """Replace failtail/<key> with rec (proto.FAIL_TAIL_FIELDS); cannot write -> False."""
    try:
        ST().put("failtail", key, json.dumps({k: rec.get(k) for k in proto.FAIL_TAIL_FIELDS}, ensure_ascii=False))
        return True
    except (OSError, sqlite3.Error):
        return False


def fail_tail(key, *, strict=False):
    """A malformed failure still blocks assignment until the operator clears it."""
    raw = ST().get("failtail", key, strict=strict)
    if raw is None:
        return None
    try:
        rec = json.loads(raw)
        if (not isinstance(rec, dict) or not isinstance(rec.get("lines"), list)
                or any(not isinstance(line, str) for line in rec["lines"])
                or any(rec.get(k) is not None and not isinstance(rec[k], str) for k in ("machine", "why"))):
            raise ValueError("invalid failure record")
        return rec
    except (TypeError, ValueError) as e:
        if strict:
            raise ValueError(f"{key}: invalid failure record") from e
        return None


def tail_reason(tail, width=200):
    """The line of a failure tail that most likely says why: the reason release --failed gave when the worker stopped the task as
    stalled, else the last line that is not the runner's own end, stall or done line; none: that reason."""
    import re
    why = " ".join(((tail or {}).get("why") or "").split())[:width]
    if re.search(dict(proto.FAIL_CLASSES)["stall"], why):
        return why
    skip = [re.compile(proto.LOG_ENDED), re.compile(proto.LOG_STALLED), re.compile(r"^" + proto.LOG_TS + r"(?:\.\d+)?:? ?$")]
    for ln in reversed((tail or {}).get("lines") or []):
        if ln.strip() and not ln.startswith(proto.DONE_LINE) and not any(r.match(ln) for r in skip):
            return " ".join(ln.split())[:width]
    return why


def stamp_time(s):
    """A local "%Y-%m-%d %H:%M:%S" time (failure records, skip records, stall lines) -> epoch seconds; None when unreadable."""
    try:
        return time.mktime(time.strptime(s, "%Y-%m-%d %H:%M:%S"))
    except (ValueError, TypeError):
        return None


def failure_epoch(tail):
    """A failure's exact executor time (its occurred field) -> epoch seconds; None when it has none."""
    t = (tail or {}).get("occurred")
    return float(t) if proto.valid_stamp(t) else None


def same_failure(name, remote, named):
    """remote, read from executor name, is the failure named (the Hub's copy, or the one a taskq retry named). Two incomplete
    records never match."""
    rid = proto.failure_id(remote, name)
    return rid is not None and rid == proto.failure_id(named)


def retry_due(tail, done, machine=None):
    """When the hub runs a failed task again on its executor (proto.RETRY_CLASSES, RETRY_WAITS) -> epoch seconds; None: it needs
    you (a class that is not retried, the waits are used up, or the record has no complete identity). tail: its failure record;
    done: times of its automatic retries; machine: as in proto.failure_id."""
    fid = proto.failure_id(tail, machine)
    if proto.fail_class(tail) not in proto.RETRY_CLASSES or len(done) >= len(proto.RETRY_WAITS) or fid is None:
        return None
    return max([fid[2]] + list(done[-1:])) + proto.RETRY_WAITS[len(done)]


def retry_at(key, tail, assigned, history=None, *, added=None):
    """{executor: when the hub runs key again there} for a failure record the relay copied from that executor, when it is retried
    automatically and key is still assigned there (assigned: its Hub assignment); otherwise {}."""
    m = (tail or {}).get("machine")
    if not m or m != assigned or cfg.on_executor():
        return {}
    if history is None:
        import events
        done = events.retries(key, m, added=added)
    else:
        done = history.get(key, ())
    due = retry_due(tail, done)
    return {m: due} if due else {}


def skipped(key):
    """Executors that released key as unable to run it (skips/) -> set of names."""
    return {w for _, w, _ in skips(key)}


def skip_record(ln):
    """One skips/ line (time, worker[, reason], tab-separated) -> (epoch seconds or None, worker or None, reason)."""
    f = ln.split("\t")
    return stamp_time(f[0]), f[1] if len(f) > 1 else None, f[2] if len(f) > 2 else ""


def skips(key=None):
    """Records in skips/ -> [(timestamp, worker, reason)]: a task this machine cannot run (usually does not fit); only this machine stops claiming it, and it is not a failure. key=None: all tasks."""
    return [r for r in map(skip_record, ST().lines("skips", key)) if r[0] is not None and r[1] is not None]


def stopped_info(key, *, strict=False):
    """Return the public time and reason, never an intent's private ownership stamp."""
    r = ST().get("stopped", key, strict=strict)
    if r is None:
        return None
    if r.startswith("@"):
        owner, _, r = r.partition("\t")
        if not owner[1:].isdecimal() or not r:
            if strict:
                raise ValueError(f"{key}: invalid stop owner")
            return "unreadable stop record"
    return r.strip().replace("\t", " ")


def write_stop(key, why, *, owner=None, source="manual"):
    """Under the queue lock. A manual stop cannot reproduce an intent's stamp."""
    stamp = "" if owner is None else f"@{owner}\t"
    ref = proto.stop_record("intent" if owner is not None else source, time.strftime("%F %T"), why or "")
    record = stamp + ref + "\n"
    ST().put("stopped", key, record)
    return record


def input_info(key, *, strict=False):
    """Missing-input record -> (timestamp, note); None if absent."""
    raw = ST().get("inputs", key, strict=strict)
    if raw is None:
        return None
    try:
        ts, note = raw.rstrip("\n").split("\t", 1)
        when = float(ts)
        if not 0 < when < float("inf"):
            raise ValueError("invalid timestamp")
        time.localtime(when)
        return when, note.replace("\t", " ")
    except (AttributeError, TypeError, ValueError, OSError, OverflowError) as e:
        if strict:
            raise ValueError(f"{key}: invalid input record") from e
        return None


def released_info(key):
    """Last release -> (time, worker, why proto.RELEASE_WHY); None if absent. A worker of a bundle from before self migrate
    writes no reason (it may run for weeks after the switch): counts as an ordinary release."""
    try:
        f = ST().get("released", key).split()
        return float(f[0]), f[1], f[2] if len(f) > 2 else proto.RELEASE_WHY["back"]
    except (AttributeError, ValueError, IndexError):
        return None


_MARK_READS = dict(stopped=stopped_info, inputs=input_info, failtail=fail_tail, released=lambda key, strict: released_info(key))


class Marks:
    """One observation of a task's control records: each is read when a decision first needs it and reused after that, so one
    decision never mixes two versions of a record. An unreadable record reads as None and counts in broken()."""
    __slots__ = ("key", "_seen")

    def __init__(self, key):
        self.key, self._seen = key, {}

    def _read(self, kind):
        if kind not in self._seen:
            try:
                self._seen[kind] = _MARK_READS[kind](self.key, strict=True), False
            except (OSError, ValueError):
                self._seen[kind] = None, True
        return self._seen[kind]

    def broken(self, *kinds):
        return any([self._read(k)[1] for k in kinds])

    stop = property(lambda self: self._read("stopped")[0])
    input = property(lambda self: self._read("inputs")[0])
    fail = property(lambda self: self._read("failtail")[0])
    released = property(lambda self: self._read("released")[0])


class Seen(dict):
    """Marks per task key for one observation."""
    def __missing__(self, key):
        self[key] = m = Marks(key)
        return m


def _mark_released(key, worker, why):
    ST().put("released", key, f"{time.time()} {worker} {proto.RELEASE_WHY[why]}\n")


def recent_failures(window=proto.DRAIN_WINDOW, seen=None):
    """Tasks whose failure record was written in the last window seconds; seen: this observation's Seen."""
    cut = time.time() - window
    seen = Seen() if seen is None else seen
    key = {proto.safe(k): k for k in seen}
    return sum(t is not None and t >= cut for t in (failure_epoch(seen[key.get(n, n)].fail) for n in ST().names("failtail")))


_OBSERVE_CLAIM = object()


CONTROL_ERROR = "queue control record unreadable; retry after storage recovers"


def unreadable(st, f):
    """state() said bad because a control record could not be read, not because the spec is invalid."""
    return st == proto.S_BAD and f is not None


def state(t, f, ci=_OBSERVE_CLAIM, m=None):
    """-> (state, note): done / stopped (taskq.py stop) / input (missing inputs, taskq.py missing) / claimed / busy / failed / free / stale (claim expired, can be claimed again) / bad (spec cannot be resolved, or unreadable()).
    f: facts for the same validated definition, or None if validation failed. m: this observation's Marks."""
    if f is None:
        return "bad", t.get("bad", "")
    if f["done"]:
        return "done", ""
    key = t["key"]
    ci = claim_info(key) if ci is _OBSERVE_CLAIM else ci
    m = Marks(key) if m is None else m
    if m.broken("stopped"):
        return proto.S_BAD, CONTROL_ERROR
    if m.stop is not None:
        owner = (ci or {}).get("assigned") or (ci or {}).get("worker")
        return "stopped", f"stopped ({proto.stop_text(m.stop)})" + (f", job {owner} still holds it and is stopping" if owner else "")
    if m.broken("inputs", "failtail"):
        return proto.S_BAD, CONTROL_ERROR
    inp, ft = m.input, m.fail
    cs = claim_state(key, f["log_age"], ci)
    if inp is not None and (ci is None or cs and cs[0] == "stale"):
        return "input", f"missing inputs ({time.strftime('%m-%d %H:%M', time.localtime(inp[0]))} {inp[1]})"
    age = f["log_age"]
    if cs and cs[0] != "stale":
        return cs
    if age is not None and age < FRESH_LOG:
        rel = m.released and m.released[0]
        if rel is None or f["at"] - age > rel + 5:  # the log moved on after the release (or was never released): someone outside the queue is training
            # (at and age come from the same measurement: time.time() here would drift by however long reading the facts took)
            return "busy", f"part log updated {age / 60:.0f} minutes ago"
    if ft is not None:
        return "failed", f"failed {ft.get('time') or ''}".rstrip() + (f" on {ft['machine']}" if ft.get("machine") else f", job {ft.get('job')}" if ft.get("job") else "")
    return cs or ("free", "")


def claim_state(key, age, ci=_OBSERVE_CLAIM):
    """Claim record (age: seconds since the part log last changed) -> None (absent) / ("claimed", note) (alive) / ("stale", note) (expired, can be claimed again)."""
    ci = claim_info(key) if ci is _OBSERVE_CLAIM else ci
    now = time.time()
    if ci is None:
        # only the dir was made, info was never written (the claiming process was killed): stale after a few minutes, the next claim takes it
        try:
            made = ST().incomplete(key)
        except OSError:
            return "claimed", "claim unreadable; retrying next pass"
        if made is None:
            return None
        if age is not None and age < FRESH_LOG:
            return "claimed", "incomplete claim with a recent log"
        return ("claimed", "being claimed") if proto.claim_alive(None, made, now, half=HALF_CLAIM) else ("stale", "incomplete claim (dir only, no info)")
    if ci.get("assigned"):
        return "claimed", f"assigned to {ci['assigned']}"
    if not proto.known_local_claim(ci):
        return "claimed", "invalid claim; repair the record before reassigning"
    if proto.claim_alive(ci, None, now, age, stale=STALE_BEAT, fresh=FRESH_LOG):
        return "claimed", f"job {ci.get('worker')} @ {ci.get('host')}"
    since = ci.get("since")
    if isinstance(since, (int, float)):
        root = cfg.data_dir()
        if root:
            # Check the live part log after an expired heartbeat, including just
            # before a destructive decision. An older attempt's log does not count.
            checked = time.time()
            try:
                part = S.seg_age(root, key, ci.get("log") or ci["worker"])
            except OSError:
                return "claimed", "cannot verify the current part log; retrying next pass"
            if part is not None and part < FRESH_LOG and checked - part >= since:
                return "claimed", f"current part log of job {ci['worker']} is active"
    return "stale", f"claim by job {ci.get('worker')} expired"


# ---------------- on an executor: claim, heartbeat, release ----------------
def replacement(worker, expected=None):
    try:
        with open(proto.replacement_path(TQ, worker)) as f:
            plan = json.load(f)
        if (expected and proto.digest(plan) == expected and plan["worker"] == worker
                and 0 <= time.time() - plan["issued"] <= proto.WORKER_USAGE_EVERY):
            return plan
    except (OSError, KeyError, ValueError, TypeError):
        pass


def matches_replacement(plan, tasks):
    """Both submissions, priorities and the exact old run must still match. Queue lock held."""
    old, new = plan["old"], plan["new"]
    rows = {t["key"]: t for t in tasks}
    for expected in (old, new):
        t = rows.get(expected["key"])
        if (not proto.same_submission(t, expected["added"]) or t["nice"] != expected["nice"]
                or stopped_info(t["key"], strict=True)):
            return False
    ci = claim_info(old["key"]) or {}
    return (old["nice"] > new["nice"] and ci.get("worker") == plan["worker"] and ci.get("token")
            and proto.digest(ci["token"]) == plan["run"] and proto.known_local_claim(ci)
            and proto.claim_alive(ci, None, time.time(), stale=STALE_BEAT, fresh=FRESH_LOG)
            and ST().no_claim(new["key"]))


def _claim(a, pick):
    """Claim the first free / stale task in order for which pick(t) is not None -> (exit code, pick result)."""
    if not have_queue():
        # not the same as "no tasks" (exit code 10): then every started job would exit at once and queued jobs would all be used up in minutes
        print(f"no {ST().where()}", file=sys.stderr)
        return X["no_queue"], None
    why = format_problem()
    if why:  # the state here is not in this code's on-disk format (self migrate has not reached it): claim nothing, as when paused
        print(why, file=sys.stderr)
        return PAUSED, None
    blocked = None
    busy_ahead = 0  # ahead of us and just stopped (log updated in the last 15 minutes, unclaimed)
    try:  # outside the lock: reading every task's files takes long, and claims are checked again under the lock below
        checked = {t["key"]: t for t in read_tasks()}
        F = facts(list(checked.values()))
    except DiskError as e:  # check the disk first: an unreadable disk is the likely cause of the failure
        print(e, file=sys.stderr)
        return PAUSED, None
    with Lock():
        try:
            if d := drained(a.worker, os.environ.get("TASKQ_CONTROL_WORKER") or None):
                return _err(f"drained: {d.get('why') or 'taskq drain'}", PAUSED), None
        except (OSError, ValueError, RecursionError) as e:
            return _err(f"cannot read executor controls: {e}", PAUSED), None
        tasks = [t for t in read_tasks() if t["key"] in F]  # a task added meanwhile has no facts yet: claimed next time
        M = Seen()
        swap = None
        if request := os.environ.get("TASKQ_REPLACE"):
            swap = replacement(a.worker, request)
            if not swap or not matches_replacement(swap, tasks):
                return NOTHING, None
            old = swap["old"]["key"]
            if checked[old] != find_task(old) or state(checked[old], F[old], m=M[old])[0] != proto.S_CLAIMED:
                return NOTHING, None
        for t in sorted(tasks, key=lambda t: proto.rank(t["nice"], has_progress(t, F[t["key"]], M[t["key"]]), t["order"]) + (t["key"],)):
            if t["key"] in a.exclude or checked[t["key"]] != t:
                continue  # a removed key may have been queued again after we checked the files
            st, note = state(t, F[t["key"]], m=M[t["key"]])
            if unreadable(st, F[t["key"]]) and pick(t) is not None:
                blocked = blocked or t["key"]
            if st == "busy" and pick(t) is not None:
                busy_ahead += 1
            if st not in proto.UNCLAIMED:
                continue
            out = pick(t)
            if out is None:
                if (refused := getattr(a, "refused", None)) is not None:
                    refused.add(t["key"])
                continue
            if busy_ahead >= a.free_slots and time.time() < a.patience_until:
                return WAIT, None  # keep the slot for an earlier task; wait until its log is older than 15 minutes
            if swap:
                if t["key"] != swap["new"]["key"] and t["nice"] >= swap["new"]["nice"]:
                    continue
                if t["key"] != swap["new"]["key"] or st != proto.S_FREE:
                    return NOTHING, None
                sp = spec_of(t)
                if proto.copy_root(sp.get("out"), shared=False):
                    import ws_files as W
                    W.execution(cfg.data_dir(), sp["out"], t["added"])
                    if S.prepare_inputs(sp, cfg.data_dir()):
                        return NOTHING, None
            with _commit(t["key"], claim_info(t["key"])):
                if st == "stale" and (claim_state(t["key"], F[t["key"]]["log_age"]) or ("",))[0] != "stale":
                    continue
                if st == "stale" and not ST().claim_clear(t["key"]):
                    continue
                now = time.time()
                a.claim_key, a.token = t["key"], os.urandom(6).hex()  # set first: a kill while claiming drops the claim (_unclaim)
                info = dict(worker=a.worker, host=socket.gethostname().split(".")[0], since=now, beat=now, token=a.token)
                if getattr(a, "log_tag", None):
                    info["log"] = a.log_tag  # job name in the part log differs from the worker name (outside Slurm)
                if not ST().claim_new(t["key"], info):
                    a.claim_key = None
                    continue
            return 0, out
    if blocked:
        return _err(f"{blocked}: could not read queue control records; retry after storage recovers", PAUSED), None
    return NOTHING, None


def has_progress(t, f, m=None):
    """This task is half-done on this machine: claim it first within the same nice, so released and adopted tasks are not queued behind unstarted ones. Same for training, inference and other steps:
    this machine's data dir has a part log from after the task was added (it ran, then was stopped / hit the time limit / stalled and released),
    no failure record, and the last release was not for missing inputs or skip (a redone task: logs from before `added` do not count). f: on-disk facts (facts(); a
    split hub's saved facts carry the Store's progress instead)."""
    if f is None:
        return False
    if not f["ran"]:
        return bool(f.get("progress"))
    m = Marks(t["key"]) if m is None else m
    rel = m.released
    if rel and rel[2] in (proto.RELEASE_WHY["missing"], proto.RELEASE_WHY["skip"]):
        return False
    return m.fail is None and not m.broken("failtail")


def allocation_fits(deadline, min_left=0):
    """No limit on resident workers or an unknown Slurm limit; otherwise more than min_left must remain."""
    return S.time_fits(deadline - time.time() if deadline else None, min_left)


def cmd_next(a):
    deadline = os.environ.get("TASKQ_ALLOC_END")
    if deadline is not None:
        deadline = int(deadline) if deadline.isdigit() else 0
    try:
        min_left = max(0, float(os.environ.get("TASKQ_MIN_LEFT", proto.MIN_LEFT)))
    except ValueError:
        min_left = proto.MIN_LEFT
    envs = set(e for e in a.envs.split(",") if e)
    me = here()
    if cfg.on_executor() and not cfg.mtab().is_exec(me):
        return _err("cannot identify this executor in the machine table", PAUSED)

    @lru_cache(None)
    def ready(names, versions):
        """Check each pinned environment set once per scan. Launch checks it again."""
        M = cfg.mtab()
        pins = dict(versions)
        if me not in M.MACHINES or M.managed_envs(me, names) != pins.keys():
            return False
        try:
            M.pinned_activation(me, names[0], pins)
        except ValueError:
            return False
        return True

    why = {}

    def pick(t):
        s = spec_of(t)
        if S.kind_of(s) != a.device:
            return None
        names = S.envs_of(s)
        if not {e for e in names if not proto.is_ws_env(e)} <= envs:
            why[t["key"]] = "env"
        elif not allocation_fits(deadline, min_left):
            why[t["key"]] = "time"
        elif (fit := S.compare(s.get("res"), a.mem_mb, a.gpu_mem))[0]:
            why[t["key"]] = "limits"
        elif fit[1]:
            why[t["key"]] = "unproven"
        elif s.get("env_pins") and not ready(tuple(names), tuple(s["env_pins"].items())):
            why[t["key"]] = "env_version"
        else:
            return t
        return None
    a.refused = set()
    sigs = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)

    def on_sig(n, _f):
        raise _Killed(n)
    old = {n: signal.signal(n, on_sig) for n in sigs}
    printed = False
    try:
        rc, out = _claim(a, pick)
        if rc == 0:
            sys.stdout.write(S.claim_reply(out["key"], out["spec"], a.token))
            sys.stdout.flush()
            printed = True
        elif rc == NOTHING and (counts := collections.Counter(why[k] for k in a.refused if k in why)):
            print(proto.NEXT_REFUSED + json.dumps(dict(counts), sort_keys=True), file=sys.stderr)
        return rc
    except IncompleteQueue as e:
        return _err(f"cannot claim from an incomplete queue: {e}", PAUSED)
    except _Killed as e:
        # claimed but stopped before printing: the worker does not know which task it got; drop the claim instead of leaving it to expire
        for n in sigs:
            signal.signal(n, signal.SIG_IGN)
        if not printed and getattr(a, "claim_key", None):
            _unclaim(a)
        signal.signal(e.args[0], signal.SIG_DFL)
        os.kill(os.getpid(), e.args[0])
        raise SystemExit(128 + e.args[0])
    finally:
        for n, h in old.items():
            signal.signal(n, h)


class _Killed(Exception):
    pass


def _unclaim(a):
    try:
        with Lock(tries=40):
            ci = claim_info(a.claim_key)
            if ci and ci.get("token") == getattr(a, "token", None):
                with _commit(a.claim_key, ci):
                    ST().claim_drop(a.claim_key)
    except (SystemExit, OSError):
        pass


class _RefusedLeaseEdit(Exception):
    """Carry an exit code out of a SQLite transaction so a rejected batch rolls back."""


def _edit_leases(keys, token, effect, *, tries=None, timeout=None):
    """Every effect sees its lease under the lock; SQLite batches commit only if all effects accept. Only a lease's own token edits it."""
    if not token:
        return _err("--token is required: give the token printed with this claim", REFUSED)
    lock = Lock() if tries is None else Lock(tries=tries, timeout=timeout)
    try:
        with lock:
            if why := ST().check_keys(keys):
                return _err(why, REFUSED)
            for key in keys:
                if rc := effect(key, claim_info(key)):
                    if _DB is not None:
                        raise _RefusedLeaseEdit(rc)
                    return rc
    except _RefusedLeaseEdit as e:
        return e.args[0]
    except (OSError, sqlite3.Error) as e:
        return _err(f"could not save lease updates: {e}", REFUSED)
    return 0


@contextmanager
def launch_lock():
    """A worker stopping its process group can interrupt this final check. Release the queue before taking TERM."""
    old = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGHUP, signal.SIGINT})
    try:
        with Lock(timeout=proto.STOP_WAIT / 2):
            yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)


def drained(worker, control=None):
    """The executor's drain on this worker (or its whole machine) as the worker reads it; raises when it cannot be read."""
    from types import SimpleNamespace
    archive = os.path.join(HERE, "worker.pyz")
    if os.path.isfile(archive) and archive not in sys.path:
        sys.path.insert(1, archive)
    from consumers import drain
    return drain.entry(SimpleNamespace(W=worker, qdir=TQ, control_worker_id=control))


def cmd_launch_check(a):
    """Return success only when this worker's exact lease is still eligible to start."""
    from types import SimpleNamespace
    try:
        data = json.load(sys.stdin)
        expected = None
        if isinstance(data, list):
            data, expected = data
        if not isinstance(data, dict) or not all(isinstance(data.get(k), str) and data[k] for k in ("worker", "token")):
            return _err("invalid start permit", REFUSED)
        control = data.get("control_worker_id")
        if control is not None and not isinstance(control, str):
            return _err("invalid worker identifier", REFUSED)
        deadline = data.get("alloc_end")
        if deadline is not None and (type(deadline) is not int or deadline < 0):
            return _err("invalid allocation in start permit", REFUSED)
        identity = SimpleNamespace(worker=data["worker"], token=data["token"])
        if S.bad_key(a.key):
            return _err("invalid task name", REFUSED)
        with launch_lock():
            store = ST()
            lease = claim_info(a.key)
            if not proto.owns_lease(lease, identity.worker, identity.token) or lease.get("assigned"):
                return _err("the original execution lease is unavailable", LOST)
            stop = store.get("stopped", a.key, strict=True)
            if stop is not None or format_problem() or drained(identity.worker, control):
                return _err("the task or executor was stopped or drained during preparation", REFUSED)
            if not proto.known_local_claim(lease) or not proto.claim_alive(lease, None, time.time(), stale=STALE_BEAT, fresh=FRESH_LOG):
                return _err("the worker lease could not be confirmed for launch", REFUSED)
            if not allocation_fits(deadline):
                return _err("insufficient allocation time after preparing the task", REFUSED)
            row = find_task(a.key)
            sp = (row or {}).get("spec") or {}
            if proto.copy_root(sp.get("out", ""), shared=False):
                import ws_files as W
                if not expected or not frozen.identical(S.sendable(sp), S.sendable(expected)):
                    return _err("executor definition changed", REFUSED)
                root = os.path.realpath(os.environ["TASKQ_ROOT"])
                W.bound(root, sp["out"], added=row["added"])
                if rc := S.prepare_inputs(sp, cfg.data_dir()):
                    return rc
                print(W.begin(root, sp["out"], row["added"], guard=queue_publish_fence))
            elif expected:
                if proto.copy_root(expected["out"], shared=False):
                    return _err("executor submission missing", REFUSED)
                return S.prepare_inputs(expected, cfg.data_dir())
    except (OSError, ValueError, sqlite3.Error) as e:
        return _err(f"cannot check the queue before launching: {e}", REFUSED)
    return 0


def cmd_finish_run(a):
    """Only the original worker and still-current launch may publish after reaping the session."""
    import ws_files as W
    try:
        permit, nonce = json.load(sys.stdin)
        with launch_lock():
            lease = claim_info(a.key)
            if (not proto.owns_lease(lease, permit["worker"], permit["token"]) or lease.get("assigned")
                    or format_problem() or a.result == "success" and ST().get("stopped", a.key, strict=True) is not None):
                return REFUSED
            row = find_task(a.key)
            if not row:
                return REFUSED
            W.finish(os.path.realpath(os.environ["TASKQ_ROOT"]), row["spec"]["out"], row["added"], nonce,
                     a.result == "success", guard=queue_publish_fence)
    except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
        return REFUSED
    return 0


def cmd_beat(a):
    lost, unknown = [], []

    def beat(key, lease):
        if proto.owns_lease(lease, a.worker, a.token):
            if lease.get("assigned"):
                return  # Hub assignments have no heartbeat or expiry.
            changed = dict(lease, beat=time.time())
            if getattr(a, "idle_since", None):
                changed["idle_since"] = a.idle_since
            else:
                changed.pop("idle_since", None)
            with _commit(key, lease):
                ST().claim_put(key, changed)
        elif lease is not None or ST().no_claim(key):  # unreadable records are not lost
            lost.append(key)
        else:
            unknown.append(key)

    if rc := _edit_leases(a.keys, a.token, beat):
        return rc
    if a.strict and lost:
        print("\n".join(lost))
        return LOST
    if a.strict and unknown:
        return _err("cannot confirm renewal for " + ", ".join(unknown), REFUSED)
    return 0


def unwanted(key, worker):
    """Why this task should not be sent to executor `worker` now, or None: it was stopped here, or it is no longer that executor's
    (released, or claimed by someone else). The hub asks while it moves a task's inputs. Read without the lock: each answer is one
    small file, and a stop that lands just after it is seen by the next pass (the claim is still the executor's)."""
    stop = stopped_info(key)
    if stop is not None:
        return f"stopped ({stop})"
    ci = claim_info(key)
    if ci is None:
        return "no longer claimed" if ST().no_claim(key) else None  # a record that cannot be read does not count as lost
    owner = ci.get("assigned") or ci.get("worker")
    return None if str(owner) == str(worker) else f"claimed by {owner}"


def cmd_release(a):
    if a.lock_wait is not None and (not math.isfinite(a.lock_wait) or a.lock_wait < 0):
        return _err("--lock-wait must be a finite, nonnegative number of seconds", 2)
    tries = math.ceil(min(a.lock_wait, sys.maxsize * LOCK_WAIT) / LOCK_WAIT) + 1 if a.lock_wait is not None else None
    return _edit_leases(a.keys, a.token, lambda key, lease: _release(a, key, lease), tries=tries, timeout=a.lock_wait)


def _finish_lease(key, worker, why="back", *, missing=None):
    if missing is not None:
        ST().put("inputs", key, f"{time.time()}\t{worker}\t{missing}\n")
        why = "missing"
    _mark_released(key, worker, why)
    ST().claim_drop(key)


def failure_decision(site, key, lease, row):
    """Under the Hub writer. A removal freezes both the decision and the identity it can affect."""
    import events
    import switches
    db = _DB.conn() if _DB else None
    tail = fail_tail(key, strict=True)
    current = proto.failure_id(tail)
    if tail is not None and current is None:
        raise ValueError(f"{key}: incomplete failure identity")
    added = (find_task(key) or {}).get("added")
    if not proto.valid_stamp(added):
        raise ValueError(f"{key}: cannot confirm submission")
    removing = "drop_pending" in row or "dropped" in row
    if removing:
        if proto.KEPT_FAILURE not in lease:
            raise ValueError(f"{key}: removal lacks its failure decision")
        kept = lease[proto.KEPT_FAILURE]
        context = row.get("drop_context", {})
        if "drop_context" in row and (not isinstance(context, dict) or not proto.same_submission(context, added)
                                      or "failure" not in context or context.get("synced") != row.get("synced_failure")):
            raise ValueError(f"{key}: removal evidence changed")
        original = context.get("failure", kept)
        if original is not None:
            if not isinstance(original, list) or len(original) != 3 or proto.failure_id(
                    dict(zip(("machine", "job", "occurred"), original))) != tuple(original):
                raise ValueError(f"{key}: invalid original failure")
            original = tuple(original)
        if kept is not None and (not original or original[0] != site or list(original) != kept):
            raise ValueError(f"{key}: invalid failure decision")
        if current and current != original:
            raise ValueError(f"{key}: failure changed during removal")
    else:
        if proto.KEPT_FAILURE in lease and not row:
            raise ValueError(f"{key}: decision without placement, reconcile before release")
        controls = switches.Controls.read(db=db)
        if controls.error:
            raise ValueError(f"{key}: cannot confirm pause")
        original = current
        kept = list(current) if current and current[0] == site and controls.pause(site) else None
    if original:
        asked = events.retry_log({key: site}, added={key: added}, db=db)[key]["asked"]
        if any(proto.failure_id(a) == original for a in asked):
            kept = None
        elif not current:
            raise ValueError(f"{key}: original failure missing without matching retry")
    return kept, dict(added=added, failure=list(current) if current else None, synced=row.get("synced_failure"))


def return_assignment(site, key, lease, note=None, *, removed=None, missing=None):
    """Only Hub assignment exit, called under Lock. removed is the confirmed copy being settled."""
    import events
    import relay_store as store
    if why := assignment_release_block(key):
        return why
    row = {}
    if _DB:
        st = store.load_state("keys", site=site, key=key, connection=_DB.conn())
        row = store.keys_of(st, site).get(key, {})
        if row and store.record(key, row) is None:
            return f"{key}: cannot verify placement"
        if removed is not None:
            if (not removed.same(key, row) or not row.get("dropped")
                    or not proto.same_claim(row, lease["token"])):
                return f"{key}: removal no longer confirmed"
        elif "drop_pending" in row or "dropped" in row:
            return f"{key}: removal still in progress"
    try:
        keep, _ = failure_decision(site, key, lease, row)
    except ValueError as e:
        return str(e)
    with _commit(key, lease):
        if not keep:
            ST().drop("failtail", key)
        _finish_lease(key, site, missing=missing)
        if note:
            event = events._row("relay", note, kind=proto.EV_RETURNED, key=key, site=site)
            if _DB:
                events.record(_DB.conn(), [event])
            else:
                events.add_many([event])


def release_assignment(site, key, token, note=None, *, validate=None):
    try:
        with Lock():
            lease = claim_info(key)
            if not proto.owns_assignment(lease, site, token):
                return "the original assignment is no longer current"
            if why := ST().check_keys([key]) or (validate and validate()):
                return why
            return return_assignment(site, key, lease, note)
    except SystemExit as e:
        return str(e)


def _uncertain_lease(key, lease):
    if lease is None:
        return not ST().no_claim(key)
    return not (lease.get("worker") or lease.get("assigned"))


def assignment_release_block(key):
    """Under the Hub queue lock, keep ownership until publication has ceased."""
    import jobs
    from relay_flow import FETCH
    try:
        jobs.require_idle(cfg.state(proto.JOBS), f"{FETCH.step}:{key}")
    except jobs.Busy:
        return f"{key}: fetch still running, retry release after it finishes"
    except RuntimeError as e:
        return f"{key}: cannot confirm fetch has ended, retry release ({e})"
    return None


def _release(a, key, lease):
    if _uncertain_lease(key, lease):
        return _err(f"{key}: cannot confirm the original claim; retry release", REFUSED)
    if not proto.owns_lease(lease, a.worker, a.token):
        if lease is None and (a.failed or a.skip):
            print(f"{key}: this round's claim is gone (expired and claimed elsewhere, or already released); not recording failure / skip")
        return
    if lease.get("assigned"):
        if a.failed or a.skip:
            return _err(f"{key}: failure and skip require a local worker lease", REFUSED)
        if why := return_assignment(a.worker, key, lease):
            return _err(why, REFUSED)
        return
    tail = _record_tail(key, lease, a) if a.failed else None
    with _commit(key, lease):
        if tail:
            if not write_fail_tail(key, tail):
                return _err(f"{key}: could not save failed run; the lease was not released", REFUSED)
        else:
            ST().drop("failtail", key)
        if a.skip:
            why = a.skip.replace("\t", " ").replace("\n", " ")
            if not any(str(w) == str(a.worker) and r == why for _, w, r in skips(key)):
                ST().add_line("skips", key, f"{time.strftime('%F %T')}\t{a.worker}\t{why}")
        _finish_lease(key, a.worker, "failed" if a.failed else "skip" if a.skip else "back")


def _record_tail(key, ci, a):
    """failtail/<key> for a failed run: release's reason and the end of the part log of this claim (its log tag, else the worker)."""
    log = os.path.basename(proto.task_log(key, ci.get("log") or a.worker))
    try:
        data = cfg.data_dir()
    except Exception:  # noqa: BLE001  no data dir here: the failure is still recorded
        data = ""
    lines = read_tail(os.path.join(data, proto.TASK_LOGS, log)) if data else []
    why = " ".join(proto.log_line(a.failed).split())
    if why == f"exit code {X['run_bad']}" and lines and (m := re.fullmatch(proto.LOG_NOT_STARTED, lines[-1])):
        why += ": " + proto.LOG_NOT_STARTED_FMT % m[2]
    now = time.time()
    return dict(time=time.strftime("%F %T", time.localtime(now)), occurred=now, job=str(a.worker), log=log,
                lines=lines, why=why)


def cmd_missing(a):
    def missing(key, lease):
        if _uncertain_lease(key, lease):
            return _err(f"{key}: cannot confirm the original claim; retry missing", REFUSED)
        if not proto.owns_lease(lease, a.worker, a.token):
            return _err(f"{key} is not claimed by {a.worker}", 1)
        why = (a.why or "").replace("\t", " ").replace("\n", " ")
        if lease.get("assigned"):
            if error := return_assignment(a.worker, key, lease, missing=why):
                return _err(error, REFUSED)
            return
        with _commit(key, lease):
            _finish_lease(key, a.worker, missing=why)

    return _edit_leases([a.key], a.token, missing)


_MARK_EDITS = {"input-ok": "inputs", "forget": "failtail", "resume": "stopped"}


def clear_mark(kind, key):
    """Under the queue lock, remove one control mark."""
    with queue_publish_fence():
        return ST().drop(kind, key)


def cmd_resume(a):
    with Lock():
        if why := ST().check_keys(a.keys):
            return _err(why, REFUSED)
        for key in a.keys:
            print(f"stop undone: {key}" if clear_mark("stopped", key) else f"not stopped: {key}")
    return 0


def _retry_names(tail):
    """The failure a taskq retry asks to clear: the Hub's copy of an executor's failure, which names its attempt."""
    return {f: tail.get(f) for f in proto.RETRY_FAILURE} if tail and tail.get("machine") else None


def cmd_retry(a):
    """Reset the observed failure only. Lock order is jobs, then queue. Never enumerate jobs under the queue lock."""
    if a.keys[:1] == ["worker"]:
        return _retry_workers(a.keys[1:])
    keys = list(dict.fromkeys(a.keys))
    if not keys:
        return _err("nothing to retry (give keys)", GONE)
    sites, summaries, rows = {}, [], []
    central = at_hub()
    def scope():
        return {k: (t.get("added"), claim_info(k) or {}, fail_tail(k, strict=True), ST().lines("skips", k))
                for t in read_tasks(keys=keys) for k in [t["key"]]}

    targets = []
    try:
        if central:
            import events
            import jobs
            from relay_flow import failed, unresolved
            with _DB.read_snapshot() if _DB else Lock():
                original = scope()
            d = cfg.state(proto.JOBS)
            attempts = jobs.jobs(d, strict=True)
            groups = unresolved(attempts, lambda k: original.get(k, (None, {}))[1])
            targets = [j for group in groups for j in group if failed(j)]
        with jobs.Lock(d) if targets else nullcontext(), Lock():
            if why := ST().check_keys(keys):
                return _err(why, REFUSED)
            live = scope()
            if central and original != live:
                return _err("submission, assignment or failure changed during retry", REFUSED)
            have = {k: value[0] for k, value in live.items()}
            named = {k: _retry_names(value[2]) for k, value in live.items()}
            if targets:
                jobs.consume(d, targets)
            if central:
                rows = [events._row("taskq", f"taskq retry {k}: automatic retries count from here", kind=proto.EV_RETRY_CLEAR, key=k,
                                    site=live[k][1].get("assigned"), data=dict(added=have[k], failure=named[k])) for k in have]
                if _DB is not None:
                    events.record(_DB.conn(), rows)
            for k in keys:
                with queue_publish_fence():
                    n = ST().keep_lines("skips", k, lambda ln: False)
                    got = [f"{n[0] - n[1]} skip(s)"] if n and n[0] > n[1] else []
                    if ST().drop("failtail", k):
                        got.append("the failure record")
                summaries.append(f"{k}: removed {', '.join(got)}" if got else
                                 f"{k}: nothing recorded here" + ("" if k in have else " (not in the queue)"))
                site = (claim_info(k) or {}).get("assigned") if k in have else None
                if site:
                    sites.setdefault(site, []).append(k)
    except (OSError, ValueError, sqlite3.Error) as e:
        return _err(f"could not save retry: {e}", REFUSED)
    for summary in summaries:
        print(summary)
    if not central:
        return 0
    if _DB is None:
        events.add_many(rows)
    for j in targets:
        print(f"{j['key']}: reset failed hub job {j['id']} ({j['name']})")
    for k in keys:
        if k in have:
            print(f"{k}: automatic retries count from now")
    for s, ks in sorted(sites.items()):
        if cfg.mtab().is_exec(s):
            for k in ks:
                failure = named.get(k) or {}
                if failure.get("machine") != s:
                    print(f"{k}: assigned to {s}, with no failure from there on the hub; nothing is cleared there")
                elif proto.failure_id(failure) is None:
                    print(f"{k}: the failure from {s} on the hub has no job or no exact executor time, so nothing is cleared"
                          f" there; handle it on {s} by hand")
                else:
                    print(f"{k}: the hub clears the failure recorded on {s} at its next pass")
    return 0


def _retry_workers(targets):
    """taskq retry worker <machine>/<worker>: its failed worker is started again at the next pass that has work for it, with the
    automatic restarts counted from now."""
    if off_hub("retry"):
        return X["no_queue"]
    if not targets:
        return _err("usage: taskq retry worker <machine>/<worker> ...", 2)
    import events
    import machine_name
    M, bad = cfg.mtab(), 0
    for t in targets:
        m, _, wn = t.partition("/")
        try:
            m = machine_name.user_key(m)
        except ValueError as e:
            print(e, file=sys.stderr)
            bad = 1
            continue
        w = next((w for w in M.workers(m) if w["name"] == wn), None) if m in M.MACHINES else None
        if w is None:
            print(f"no worker {t} (as <machine>/<worker>: taskq machines names, workers in machines.py)", file=sys.stderr)
            bad = 1
            continue
        events.add("taskq", f"taskq retry worker {t}: restarts count from here", kind=proto.EV_RETRY_CLEAR, key=proto.RETRY_WORKER + w["id"], site=m)
        print(f"{t}: the next pass starts it again when it has work")
    return bad


def assignment_block(name, spec, fit=None):
    if _DB is None:
        return None
    import switches
    try:
        return switches.assignment_block(_DB.conn(), name, spec, fit)
    except (OSError, sqlite3.Error, ValueError):
        return "current placement controls could not be read"


def take_plan(t, move=None):
    """Selection facts carried from scheduling to the final Hub transaction."""
    return dict(key=t["key"], added=t.get("added"), nice=t["nice"], plan_id=(t.get("spec") or {}).get("plan_id"), move=move)


def _selected(t):
    move = None
    if _DB:
        key = t["key"]
        move = qstore.moves(_DB, {key: t}).get(key)
    return take_plan(t, move)


def take(site, key, token, *, expected):
    """Recheck the planned selection, controls and eligible workers under the Hub lock, then assign."""
    if not isinstance(token, str) or not token:
        return REFUSED, "missing assignment identity"
    if not expected or expected.get("added") is None or expected.get("key") != key:
        return NOTHING, "missing planned submission"
    t = find_task(key)
    if t is None:
        return NOTHING, f"no {key} in the queue"
    try:
        f = facts([t]).get(key)
        with Lock():
            if find_task(key) != t:
                return NOTHING, f"{key}: queue entry changed while checking files"
            ci = claim_info(key)
            mine = proto.owns_assignment(ci, site, token)
            if ci and ci.get("assigned") and not mine:
                return NOTHING, f"{key}: already assigned to {ci['assigned']}"
            st, note = state(t, f, ci)
            if unreadable(st, f):
                return PAUSED, f"{key}: {note}"
            if st in proto.TERMINAL or (not mine and st not in proto.UNCLAIMED):
                return NOTHING, f"{key}: {st} {note}"
            if _selected(t) != expected:
                return NOTHING, f"{key}: submission, priority or move changed after planning"
            if mine:
                return 0, key
            if expected["move"] and expected["move"]["to"] != site:
                return NOTHING, f"{key}: move requires {expected['move']['to']}"
            if site in skipped(key):
                return NOTHING, f"{key}: skipped by {site}"
            import refill
            if not cfg.mtab().is_exec(site):
                return NOTHING, f"{site} is not an executor"
            fit = refill.eligible(site, t["spec"])
            if why := assignment_block(site, t["spec"], fit):
                return PAUSED, f"{key}: not assigning: {why}"
            if fit[1]:
                return NOTHING, f"{key}: {site}: {fit[1]}"
            with _commit(key, ci):
                if ci or st == "stale":
                    ST().claim_clear(key)
                info = dict(assigned=site, since=time.time(), token=token)
                if not ST().claim_new(key, info):
                    return NOTHING, f"{key}: just claimed by someone else"
            return 0, key
    except DiskError as e:
        return NOTHING, str(e)
    except (OSError, sqlite3.Error, ValueError) as e:
        return PAUSED, f"{key}: could not confirm assignment controls: {e}"


# ---------------- add, edit ----------------

def _valid_nice(n):
    return type(n) is int and -(1 << 63) <= n < (1 << 63)


NICE_RANGE = "nice must be a signed 64-bit integer"


def _admit(row, request, current):
    """Queue lock held. A missing binding can only be recovered by the original proof and row."""
    import ws_files as W
    out = row["spec"]["out"]
    if not proto.copy_root(out, shared=False):
        raise ValueError("unmanaged execution copy")
    root = os.path.realpath(os.environ["TASKQ_ROOT"])
    proof = request.get("proof")
    if current is None and not proof:
        raise ValueError("missing initial delivery proof")
    if not proof and (not current or not proto.same_submission(current, request.get("added"))):
        raise ValueError("wrong executor submission")
    owner = W.bound(root, out, proof=proof, added=None if proof else current["added"])
    if "added" in owner and not proto.same_submission(current, owner["added"]):
        raise ValueError("execution copy already admitted")
    if current and "added" not in owner:
        W.save_owner(root, out, dict(owner, added=current["added"]), guard=queue_publish_fence)


def add_tasks(new, *, verify_only=False, partial=False, dry_run=False, receipts=None):
    """Queue frozen steps. A duplicate delivery confirms the exact original definition.
    For advancement, a None error marks a stale selection skipped without raising an alert. A received item with first set (a
    directed move) goes ahead of the queue order.
    """
    import ws
    messages, errors, pending, previous, first = [], {}, {}, {}, set()
    receive = cfg.on_executor()
    if receive != (receipts is not None) or verify_only and not receive:
        raise ValueError("execution copies require verified delivery")
    requests = {}
    for item in new:
        raw = item.get("spec")
        try:
            if not _valid_nice(item.get("nice")):
                raise S.SpecError(NICE_RANGE)
            s = S.from_sent(raw)
            if s.get("recipe") != proto.WS_RECIPE or not s.get("ws") or s.get("exp") is not None:
                raise S.SpecError("only workspace steps are accepted")
        except S.SpecError as e:
            if not (partial or verify_only):
                raise
            key = raw.get("key") if isinstance(raw, dict) else None
            if not isinstance(key, str) or S.bad_key(key):
                key = f"invalid entry {len(errors) + 1}"
            errors[key] = f"{proto.VERIFY_REFUSED}{key}: {e}" if verify_only else str(e)
            continue
        key = s["key"]
        if partial:
            previous[key] = item["predecessor_added"]
        row = dict(key=key, nice=item["nice"], spec=s, params=s["params"], recipe=proto.WS_RECIPE, exp=None)
        if receive:
            requests[key] = item
        if receive and item.get("first"):
            first.add(key)
        if not frozen.identical(pending.setdefault(key, row), row):
            errors[key] = f"{proto.VERIFY_REFUSED if verify_only else 'cannot add: '}{key}: conflicting definitions in this request"
            if not (partial or verify_only):
                return X["spec_refused"], messages, errors
    for key in errors:
        pending.pop(key, None)
    if not pending:
        return (X["spec_refused"] if errors else 0), messages, errors
    with nullcontext() if dry_run else Lock():
        if receive and not have_queue():
            raise DiskError("executor queue unavailable")
        tasks = read_tasks() if not dry_run or have_queue() else []
        have = {t["key"]: t for t in tasks}
        if receive:
            refused = {}
            for key in list(pending):
                if key not in have and not verify_only:
                    _admit(pending[key], requests[key], None)
                    continue
                row = pending.pop(key)
                if key in have and frozen.identical(have[key].get("spec"), row["spec"]):
                    messages.append(f"exists, skipped: {key}")
                    _admit(row, requests[key], have[key])
                    receipts[key] = dict(status="ok", added=have[key]["added"])
                else:
                    why = "not in queue" if key not in have else "different frozen definition"
                    refused[key] = f"{proto.VERIFY_REFUSED}{key}: {why}"
                    receipts[key] = dict(status="absent" if key not in have else "refused", message=why)
            if verify_only or refused or not pending:
                rc = X["spec_refused"] if errors else REFUSED if refused else 0
                return rc, messages, {**refused, **errors}
        order = max((t["order"] for t in tasks), default=0)
        inserted = []
        bad = qstore.collisions([key for key in pending if key not in have], have)
        if bad:
            errors.update({k: "cannot add: " + msg for k, msg in bad.items()})
            if not partial:
                return X["spec_refused"], messages, errors
        for key, row in pending.items():
            if key in bad:
                continue
            s = row["spec"]
            if partial:
                path, step = ws.parse_key(key)
                prev = have.get(ws.step_key(path, step - 1))
                if (key in have or not prev or previous[key] is None or prev.get("added") != previous[key]
                        or (prev.get("spec") or {}).get("plan_id") != s.get("plan_id")
                        or not _DB or ws.advancement(_DB.conn(), prev) != "open"):
                    errors[key] = None
                    continue
                plan = ws.saved(path)
                if not plan or ws.version(plan) != s.get("plan_id"):
                    errors[key] = f"{key}: submitted plan changed before advancement"
                    continue
            if key in have:
                errors[key] = f"{key} already queued"
                return REFUSED, messages, errors
            if not receive and (active := ws.busy(tasks, s["ws"])):
                errors[key] = f"{s['ws']} already has a queued step: {active}"
                if partial:
                    continue
                return REFUSED, messages, errors
            if key in first:
                row["order"] = min((t["order"] for t in tasks), default=order + 1) - 1
            else:
                order += 1
                row["order"] = order
            if not _DB:
                row["added"] = time.time()
            tasks.append(row)
            inserted.append(row)
            verb = "would add" if dry_run else "added"
            messages.append(f"{verb}: {row['nice']:>5} {key} (ws, env {','.join(S.envs_of(s))})")
        if inserted and not dry_run:
            if _DB:
                import events
                import switches
                conn = _DB.conn()
                for row in inserted:
                    row["added"] = events.admission_time(conn, row["key"])
                    step = ws.of_task(row)
                    if step and (identity := ws.parse_key(row["key"])):
                        path, index = identity
                        if step["n"] > index:
                            _DB.put(proto.ADVANCE, row["key"], "open")
                        parent = ws.step_key(path, index - 1)
                        if index > 1 and parent in have:
                            _DB.put(proto.ADVANCE, parent, "used")
                _DB.put_tasks(inserted)
                actor = "advance" if partial else proto.log_line(switches.by())[:160]
                events.record(_DB.conn(), [
                    events._row("taskq", f"{row['key']} queued by {actor}", key=row["key"],
                                t=row["added"], kind=proto.EV_ADVANCED if partial else proto.EV_SUBMITTED,
                                data={"by": actor}) for row in inserted])
            else:
                write_tasks(tasks)
            if receive:
                for t in inserted:
                    _admit(t, requests[t["key"]], t)
                receipts.update({t["key"]: dict(status="ok", added=t["added"]) for t in inserted})
    return (X["spec_refused"] if errors else 0), messages, errors


def _err(msg, rc):
    print(msg, file=sys.stderr)
    return rc


def executor_edits(action, requests):
    """Apply one conditional edit, or verify a batch against one executor queue read."""
    if (_DB or not cfg.on_executor() or not requests or action != "verify" and len(requests) != 1
            or any(S.bad_key(k) for k in requests)):
        raise ValueError("invalid executor queue request")
    if action in ("add", "verify"):
        if any(r["spec"]["key"] != k for k, r in requests.items()):
            raise ValueError("inconsistent task identity")
        rows = {}
        new = [dict(nice=r["nice"] if action == "add" else 0, spec=r["spec"], proof=r.get("proof"), added=r.get("added"), first=action == "add" and r.get("first") is True)
               for r in requests.values()]
        try:
            _, _, errors = add_tasks(new, verify_only=action == "verify", receipts=rows)
        except S.SpecError as e:  # add validates a single step
            return {next(iter(requests)): dict(status="spec_refused", message=str(e))}
        for k, error in errors.items():
            rows.setdefault(k, dict(status="spec_refused", message=error))
        return rows
    (key, args), = requests.items()
    if action == "replace":
        plan = args["plan"]
        with Lock():
            if (plan["old"]["key"] != key or not proto.same_submission(plan["old"], args["added"])
                    or not matches_replacement(plan, read_tasks())):
                return {key: dict(status="refused", message="replacement no longer current")}
            path = proto.replacement_path(TQ, plan["worker"])
            os.makedirs(os.path.dirname(path), exist_ok=True)
            atomic_write(path, json.dumps(dict(plan, issued=time.time())), mode=0o600, guard=queue_publish_fence)
        return {key: dict(status="ok", added=args["added"])}
    return {key: _executor_edit(action, key, **args)}


def _executor_edit(action, key, *, added=None, idle=None, nice=None, failure=None, stopped=None, input_since=None, unchanged=False, keep=None):
    if idle is not None:
        if action not in ("remove", "hold") or len(idle) != 2 or idle[1] not in proto.RESTING:
            raise ValueError("invalid idle check")
        added = idle[0]
    if not proto.valid_stamp(added):
        raise ValueError("invalid executor submission")
    if action in ("remove", "remove-held"):
        if action == "remove-held" and not proto.ready_held(stopped):
            raise ValueError("missing capacity stop")
        rc = remove_keys([key], idle=idle, added=added, held_stop=stopped if action == "remove-held" else None, failure=failure, unchanged=unchanged, keep=keep)
        return dict(status={0: "ok", GONE: "absent", REFUSED: "refused"}[rc], added=added,
                    message="task not removed" if rc == REFUSED else "")
    if action == "hold":
        if idle is None:
            raise ValueError("missing idle check")
        previous = find_task(key)
        if not proto.same_submission(previous, added):
            return dict(status="refused", message="executor submission changed")
        lease = _idle_lease(key)
        observed = facts([dict(previous)]).get(key)
    with Lock():
        if not have_queue():
            raise DiskError("executor queue unavailable")
        tasks = read_tasks()
        task = next((t for t in tasks if t["key"] == key), None)
        if task is None:
            return dict(status="absent", message="task no longer in queue")
        if not proto.same_submission(task, added):
            return dict(status="refused", message="executor submission changed")
        if collisions := qstore.collisions([key], (t["key"] for t in tasks)):
            return dict(status="refused", message=collisions[key])
        if action == "set-nice":
            if not _valid_nice(nice):
                raise ValueError(NICE_RANGE)
            task["nice"] = nice
            write_tasks(tasks)
        elif action == "hold":
            if not still_waiting(keep, tasks) or task != previous or _idle_lease(key) != lease or state(task, observed)[0] != idle[1]:
                return dict(status="refused", message="task no longer idle")
            with queue_publish_fence():
                write_stop(key, proto.READY_HOLD, source=proto.STOP_HOLD)
        elif action == "stop":
            if stopped_info(key, strict=True) is None:
                with queue_publish_fence():
                    write_stop(key, "stopped-from-hub-queue", source="hub")
        else:
            kind, m = _MARK_EDITS[action], Marks(key)
            if action != "resume" and (m.broken("stopped") or m.stop is not None):
                matches = False
            elif action == "input-ok":
                matches = m.input and m.input[0] == input_since and ST().no_claim(key)
            elif action == "forget":
                matches = proto.attempt(failure) is not None and frozen.identical(failure, m.fail)
            else:
                matches = stopped and stopped == m.stop
            if not matches or not clear_mark(kind, key):
                return dict(status="refused", message="executor control changed")
    return dict(status="ok", added=added)


def cmd_set_nice(a):
    """Change nice in this queue (on the hub, the next pass follows it in the queue of the executor each task is assigned to: its
    rnice). -n: only print what would change."""
    if not _valid_nice(a.nice):
        return _err(NICE_RANGE, 2)
    keys = set(a.keys)
    with Lock():
        if _DB:
            have = _DB.set_nice(keys, a.nice, dry_run=a.dry_run)
        else:
            tasks = read_tasks()
            have = {t["key"]: t["nice"] for t in tasks if t["key"] in keys}
            if not a.dry_run:
                for t in tasks:
                    if t["key"] in keys:
                        t["nice"] = a.nice
                write_tasks(tasks)
    for k, old in have.items():
        print(f"{'would set ' if a.dry_run else ''}{k}: {old} -> {a.nice}")
    for k in sorted(keys - have.keys()):
        print(f"not in queue: {k}", file=sys.stderr)
    if at_hub():
        for k in have:
            s = (claim_info(k) or {}).get("assigned")
            if s and cfg.mtab().is_exec(s):
                print(f"{k}: assigned to {s}; the hub {'would set' if a.dry_run else 'sets'} it there at its next pass")
    return 0 if have.keys() >= keys else GONE


RECORDS = ("stopped", "inputs", "released", "failtail", "skips")


def cmd_remove(a):
    return remove_keys(a.keys)


def _idle_lease(key):
    # A worker can claim and release between the two queue reads, even if neither sees its claim.
    released = ST().get("released", key, strict=True)
    if released is not None and released_info(key) is None:
        raise ValueError(f"{key}: invalid release record")
    return claim_info(key), released


class _NotRecorded(Exception):
    pass


def still_waiting(keep, tasks):
    """An excess return requires the retained copies to be claimable under this same lock."""
    if not keep:
        return True
    rows = {t["key"]: t for t in tasks}
    for k, added in keep:
        if (not proto.same_submission(rows.get(k), added) or claim_state(k, None) is not None
                or any(ST().get(mark, k, strict=True) is not None for mark in ("inputs", "stopped", "failtail"))):
            return False
    return True


def remove_keys(requested, *, selected=None, guard=None, on_removed=None, idle=None, added=None, held_stop=None, cancel=False, failure=None, unchanged=False, keep=None):
    """Check files outside the lock and revalidate the whole selection and ownership before deleting. On the Hub each removed
    submission gets its end in the same transaction, or nothing is removed: done when its results are there, cancelled when
    cancel (a user's taskq rm) removes an unfinished one."""
    by = ({k: selected[k] for k in requested} if selected is not None
          else {t["key"]: t for t in read_tasks(keys=requested)})
    if idle is not None or added is not None:
        key, = requested
        if key in by and not proto.same_submission(by[key], idle[0] if idle is not None else added):
            return _err(f"not removed: {key} changed since planning", REFUSED)
    if idle is not None and by:
        key, = by
        lease = _idle_lease(key)
    try:
        F = facts([dict(t) for t in by.values()])
    except DiskError as e:
        return _err(f"not removed: {e}", REFUSED)
    if idle is not None and by:
        # Match the executor progress reported to relay, including completed epochs without a checkpoint.
        run = S.one_task(by[key]["spec"], cfg.data_dir()) if key in F else None
        if unchanged and (lease[0] is not None or proto.digest([lease[1]]) != unchanged
                          or not F.get(key) or F[key].get("ran") is not False):
            return _err(f"not removed: {key} may have run", REFUSED)
        if run and (run["final"] or not unchanged and S.progress_of(run)["epochs"]):
            return _err(f"not removed: {key} has progress", REFUSED)
    try:
        return _remove_locked(requested, by, F, guard, on_removed, idle, held_stop, added, lease if idle is not None and by else None,
                              cancel, failure, unchanged, keep)
    except _NotRecorded as e:
        return _err(f"not removed: cannot record its end ({e})", REFUSED)


def _remove_locked(requested, by, F, guard, on_removed, idle, held_stop, added, lease, cancel, failure, unchanged=False, keep=None):
    with Lock():
        if added is not None and not have_queue():
            raise DiskError("executor queue unavailable")
        tasks = read_tasks(keys=requested if _DB else None)
        current = {t["key"]: t for t in tasks}
        if any(current.get(k) != by.get(k) for k in requested):
            return _err("not removed: queue changed while checking files", REFUSED)
        if guard is not None and not guard(by):
            return GONE
        if guard is None and idle is None:
            for k in requested:
                if k not in by:
                    print(f"not in queue: {k}", file=sys.stderr)
        bad = []
        for k, t in by.items():
            f, ci, m = F.get(k), claim_info(k), Marks(k)
            cs = claim_state(k, f["log_age"] if f else None, ci)
            if ci and ci.get("assigned"):
                bad.append(f"{k}: assigned to {ci['assigned']}, stop it first, remove after it is released")
            elif cs and cs[0] == "claimed":
                bad.append(f"{k}: claimed ({cs[1]}), someone holds it")
            elif failure is not None:
                if (not proto.attempt(failure) or state(t, f, ci, m)[0] != proto.S_FAILED or proto.attempt(m.fail) != proto.attempt(failure)):
                    bad.append(f"{k}: executor failure changed")
            elif held_stop is not None:
                if (ci and (not cs or cs[0] != "stale") or state(t, f, ci, m)[0] != "stopped" or m.stop != held_stop):
                    bad.append(f"{k}: capacity stop changed")
            elif idle is not None:
                if (not still_waiting(keep, tasks) or _idle_lease(k) != lease or state(t, f, ci, m)[0] != idle[1]
                        or (not unchanged and has_progress(t, f, m))):
                    bad.append(f"{k}: no longer idle")
            elif f and state(t, f, ci, m)[0] == "busy":
                bad.append(f"{k}: busy, someone is working on it")
        if bad:
            if guard is None:
                for b in bad:
                    print(f"not removed: {b}", file=sys.stderr)
            return REFUSED
        if not by:
            return GONE
        if _DB:
            import events
            try:
                events.close(_DB.conn(), [(t, "done" if (F.get(k) or {}).get("done") else proto.CANCELLED if cancel else None)
                                          for k, t in by.items()])
            except sqlite3.Error as e:
                raise _NotRecorded(e) from None
        if _DB:
            _DB.remove_tasks(by)
            for k in by:
                _DB.drop(proto.ADVANCE, k)
        else:
            write_tasks([t for t in tasks if t["key"] not in by])
        for k in by:
            with queue_publish_fence():
                ST().forget(k, RECORDS)
        if on_removed:
            on_removed()
    if guard is None:
        for k in by:
            print(f"removed: {k}")
    return 0


def stop_if_assignment(key, site, token, added, why):
    """Stop only the same task generation and assignment within the queue write fence."""
    if not token or not proto.valid_stamp(added):
        return False
    with Lock(), queue_publish_fence():
        task, claim = find_task(key), claim_info(key)
        if not proto.same_submission(task, added) or not proto.owns_assignment(claim, site, token):
            return False
        if stopped_info(key) is not None:
            return False
        return write_stop(key, why, source=proto.STOP_CUT).strip()


def cmd_stop(a):
    with Lock():
        by = _DB.keys(a.keys) if _DB else {t["key"] for t in read_tasks()}
        missing = [k for k in a.keys if k not in by]
        for k in missing:
            print(f"not in queue: {k}", file=sys.stderr)
        if missing:
            return GONE
        for k in a.keys:
            with queue_publish_fence():
                ci = claim_info(k)
                write_stop(k, a.why)
            w = str((ci or {}).get("worker", ""))
            if (ci or {}).get("assigned"):
                print(f"stopped: {k} (assigned to {ci['assigned']}; the hub stops and releases it at its next pass)")
            elif not ci:
                print(f"stopped: {k} (nobody is working on it; it will not be claimed again)")
            elif w.isdigit():
                print(f"stopped: {k} (job {w} stops and releases within {proto.span(proto.STOP_POLL + proto.STOP_WAIT)})")
            else:
                print(f"stopped: {k} (held by {w}; the hub stops and releases it at its next pass)")
    return 0


def find_task(key):
    return next(iter(read_tasks(keys=[key])), None)


def cmd_show(a):
    t = find_task(a.key)
    if t is None:
        return _err(f"no {a.key} in the queue", GONE)
    s = spec_of(t)
    if a.json:
        if s is None:
            return _err(t.get("bad"), 2)
        print(json.dumps(s, ensure_ascii=False))
        return 0
    try:
        st, note = state(t, facts([t])[t["key"]]) if s else ("bad", t.get("bad", ""))
    except DiskError as e:
        st, note = "?", str(e)
    print(f"{t['key']}: nice {t['nice']}, {st} {note}")
    print(f"  run_task.sh --spec {shlex.quote(json.dumps(t['spec'], ensure_ascii=False, separators=(',', ':')))}")
    if s:
        import ws
        if ws.title(t):
            print(f"  {ws.title(t)} of the workspace {s['ws']}")
        import mounted
        for line in mounted.describe(mounted.summary(s)):
            print(line)
        for k in ("env", "cmd", "done"):
            print(f"  {k:6} {s[k]}")
    for ts, w, why in sorted(skips(t["key"]))[-5:]:
        print(f"  skipped {time.strftime('%F %T', time.localtime(ts))} by {w}: {why}")
    ft = fail_tail(t["key"])
    if ft:
        on = f" on {ft['machine']}" if ft.get("machine") else ""
        print(f"  failed {ft.get('time')}{on}, job {ft.get('job')}: {ft.get('why') or '?'}")
        for w, at in sorted(retry_at(t["key"], ft, (claim_info(t["key"]) or {}).get("assigned"), added=t.get("added")).items()):
            print(f"  runs again on {w} from {time.strftime('%F %T', time.localtime(at))} (automatic retry; taskq retry {t['key']} for now)")
        if ft["lines"]:
            print(f"  {proto.TASK_LOGS}/{ft.get('log')}, its last {len(ft['lines'])} lines:")
        for ln in ft["lines"]:
            print(f"    | {ln}")
    return 0


# ---------------- status ----------------
def display_status(full=None):
    """Hub views never contact a remote store. Scheduling always calls local_status with live facts."""
    if cfg.data_dir():
        return local_status(full)
    import db as D
    with D.reader() as db:
        snapshot = D.get_meta(db, "store_status", {})
    status = local_status(full, snapshot=snapshot)
    status["store_at"] = snapshot.get("at")
    return status


def store_status(queue, at):
    """Only the store observations that a split hub needs to display its queue."""
    return dict(at=at, tasks={t["key"]: dict(added=t.get("added"), done=t["state"] == proto.S_DONE,
                                             log_age=t.get("log_age"), progress=t.get("progress"))
                               for t in queue["tasks"] if t.get("spec")})


def _saved_facts(tasks, snapshot):
    now = time.time()
    at = snapshot.get("at", now)
    saved = snapshot.get("tasks", {})
    out = {}
    for t in tasks:
        row = saved.get(t["key"], {})
        if not proto.same_submission(row, t.get("added")):
            row = {}
        age = row.get("log_age")
        out[t["key"]] = dict(at=now, done=row.get("done", False), log_age=None if age is None else age + max(0, now - at),
                             tag_age={}, out_age=None, progress=row.get("progress", False), ran=False)
    return out


def local_status(full=None, *, snapshot=None):
    """Queue and each task's state (taskq status --json). full: the keys that get every field (proto.STATUS_FIELDS); the others get
    their task line with spec, state, note, worker, host, since, assigned and beat, for which the data dir is read only for done
    markers and, when not done, the training log (the hub API); None: every key. Unreadable data dir -> DiskError."""
    if _DB is not None:
        with _DB.status_reads() as tasks:
            return _status(tasks, full, snapshot)
    tasks, bad = ST().read_tasks()
    status = _status(sorted(tasks, key=lambda t: (t["nice"], t["order"], t["key"])), full, snapshot)
    if bad:
        status["unreadable_rows"] = len(bad)
        print(bad_lines(bad), file=sys.stderr)
    return status


def status_rows(tasks, full=(), snapshot=None, seen=None):
    """The same task and lease projection for full status and targeted executor reads; seen: this observation's Seen."""
    specs = {t["key"]: spec_of(t) for t in tasks}
    if snapshot is None:
        F = facts(tasks, full, specs=specs)
    else:
        F = _saved_facts((t for t in tasks if specs[t["key"]] is not None), snapshot)
    out = []
    M = Seen() if seen is None else seen
    failures = {t["key"]: M[t["key"]].fail for t in tasks if (full is None or t["key"] in full) and M[t["key"]].fail is not None}
    history = {}
    # Executor bundles report local failures but have no Hub event log.
    if failures and not cfg.on_executor():
        import events
        history = events.retry_times({k: ft["machine"] for k, ft in failures.items() if ft.get("machine")},
                                     added={t["key"]: t.get("added") for t in tasks if t["key"] in failures})
    for t in tasks:
        f = F.get(t["key"])
        ci = claim_info(t["key"])
        m = M[t["key"]]
        st, note = state(t, f, ci, m)
        row = dict(t, spec=specs[t["key"]], state=st, note=note)
        if st == proto.S_STOPPED:
            row["stopped"] = m.stop
        if st in proto.TERMINAL:
            lease = claim_state(t["key"], f["log_age"] if f else None, ci)
            row["worker_held"] = bool(lease and lease[0] == proto.S_CLAIMED and not (ci or {}).get("assigned"))
        ci = ci or {}
        if unreadable(st, f) or ci.get("assigned") and not ci.get("token"):
            row["control_error"] = True
        row.update(worker=ci.get("worker"), host=ci.get("host"), since=ci.get("since"), assigned=ci.get("assigned"), beat=ci.get("beat"))
        if st == proto.S_CLAIMED and not ci.get("assigned") and not proto.known_local_claim(ci):
            row["claim_confirmed"] = False
        if ci.get("idle_since"):
            row["idle_since"] = ci["idle_since"]
        if ci.get("assigned") and ci.get("token"):
            row["claim_token"] = ci["token"]
            if proto.KEPT_FAILURE in ci:
                row[proto.KEPT_FAILURE] = ci[proto.KEPT_FAILURE]
        out.append(row)
        if full is not None and t["key"] not in full:
            continue
        if st == proto.S_FREE and not _DB and f and not ci:
            # Even a claim released without launching changes this witness.
            row["unstarted"] = False
            if f.get("ran") is False:
                try:
                    row["unstarted"] = proto.digest([_idle_lease(t["key"])[1]])
                except (OSError, ValueError):
                    pass
        if st == proto.S_CLAIMED and not ci.get("assigned") and ci.get("token"):
            row["run_id"] = proto.digest(ci["token"])
        ft = failures.get(t["key"])
        row.update(input_since=(m.input or (None,))[0], log_age=f["log_age"] if f else None,
                   task_log_age=(f["tag_age"].get(str(ci.get("log") or ci.get("worker") or ci.get("assigned"))) if f and ci else None),
                   out_age=f["out_age"] if f and st == "claimed" else None, failures=int(ft is not None),
                   skipped_by=sorted(skipped(t["key"])), progress=has_progress(t, f, m),
                   fail_tail=ft, retry_at=retry_at(t["key"], ft, ci.get("assigned"), history), stall=None)
    return out


def _status(tasks, full, snapshot):
    seen = Seen()
    out = status_rows(tasks, full, snapshot, seen)
    cut = time.time() - 86400
    day = Counter(w for ts, w, _ in skips() if ts >= cut)
    return dict(enabled=ST().enabled(), tasks=out, recent_failures=recent_failures(seen=seen), paused=bool(format_problem()),
                recent_skips=dict(day))


def run(args):
    """taskq.py <args> in this process (argument list or a shell string) -> (exit code, stdout, stderr): the hub's own passes
    edit the hub queue this way (relay, advance)."""
    import contextlib
    import io
    argv = shlex.split(args) if isinstance(args, str) else [str(x) for x in args]
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = main(argv)
        except SystemExit as e:
            rc = e.code if isinstance(e.code, int) or e.code is None else 1
            if not isinstance(e.code, int) and e.code is not None:
                print(e.code, file=sys.stderr)
    return rc or 0, out.getvalue(), err.getvalue()


def queue_host():
    """The uniquely configured Hub, absent in a standalone executor bundle."""
    try:
        return cfg.mtab().hub()
    except LookupError:
        return None


def here():
    return cfg.mtab().whoami()


def at_hub():
    hub = queue_host()
    return hub is not None and not cfg.on_executor() and here() == hub


def configured_hub():
    """A Hub-only write requires a unique configured Hub and a recognized current machine."""
    machines = cfg.mtab()
    hub = machines.hub()
    me = machines.whoami()
    if not me:
        raise LookupError("cannot identify this machine in the TaskQ machine table")
    return hub, me


def off_hub(words):
    """taskq <words> runs on the hub: on another machine say so on stderr -> True; on the hub -> False."""
    via = ("; on the hub's host taskq runs it in the hub's container by itself, except with --here or in a task"
           if words in proto.HUB_COMMANDS else "")
    try:
        hub, me = configured_hub()
    except LookupError as e:
        try:
            hint = f" ({cfg.mtab().hub()})"
        except LookupError:
            hint, via = "", ""
        print(f"taskq {words}: runs on the hub{hint}; {e}{via}", file=sys.stderr)
        return True
    if me == hub:
        return False
    print(f"taskq {words}: runs on the hub ({hub}); this is {me}{via}", file=sys.stderr)
    return True


def public_status():
    """The public status payload for the CLI and executor probes. Claim tokens stay local."""
    if not (have_queue() or at_hub()):
        raise DiskError("cannot read the queue")
    try:
        s = local_status()
    except DiskError as e:
        raise DiskError(f"cannot read queue state: {e}") from e
    for row in s["tasks"]:
        row.pop("claim_token", None)
        row.pop(proto.KEPT_FAILURE, None)
    return {"version": proto.VERSION, **s}


def cmd_status(a):
    try:
        s = public_status()
    except DiskError as e:
        return _err(str(e), 1)
    if a.json:
        S.json_out(s)
        return 0
    print(queue_text(s))
    return 0


def queue_text(s):
    """A queue's status (local_status(), or an executor's read over ssh) as text, the one format of taskq status off the hub and
    taskq site status: the head, one line per task not done (nice, key, env, state, note), counts per state."""
    import ws
    tasks = s["tasks"]
    out = [f"{len(tasks)} tasks" + ("" if s.get("enabled") else "; the queue is off (taskq queue --clear)")
           + ("; claiming refused (on-disk format)" if s.get("paused") else "")]
    n = {}
    for t in tasks:
        n[t["state"]] = n.get(t["state"], 0) + 1
        if t["state"] != proto.S_DONE:
            env = ",".join(S.envs_of(t.get("spec"))) or "?"
            why = tail_reason(t.get("fail_tail"))
            what = ws.title(t)
            out.append((f"  {t['nice']:>5} {t['key']:60} {env:10} {t['state']} {t['note']}".rstrip()
                        + (f"; {what}" if what else "") + (f"; last failure: {why}" if why else "")))
    out.append("; ".join(f"{k} {v}" for k, v in sorted(n.items())))
    return "\n".join(out)


class QueueParser(argparse.ArgumentParser):
    def error(self, message):
        if getattr(self, "private", False):
            message = "invalid worker arguments"
        super().error(message)


@lru_cache(maxsize=4)
def _parser(alias):
    ap = QueueParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    def route(name, handler, *, short=None, hub=False, **opts):
        shown, other = (short, name) if short and alias == short else (name, short)
        p = sub.add_parser(shown, allow_abbrev=False, aliases=[other] if other else [], **opts)
        p.set_defaults(invoke=handler, canonical=name, forwards=hub)
        return p

    p = route("next", cmd_next)
    p.add_argument("--worker", required=True)
    p.add_argument("--free-slots", type=int, default=1)
    p.add_argument("--patience-until", type=float, default=0)
    p.add_argument("--exclude", nargs="*", default=[])
    p.add_argument("--envs", required=True, help="envs available on this machine, comma separated (machines.py in the config dir)")
    p.add_argument("--device", default="gpu", choices=["gpu", "cpu"], help="claim only tasks whose spec has this device")
    p.add_argument("--mem-mb", type=int, help="proven memory per task (MB); tasks with a larger res.mem, or with one when this is not given, are not claimed")
    p.add_argument("--gpu-mem", type=float, help="proven GPU memory (GB); tasks with a larger res.gpu_mem, or with one when this is not given, are not claimed")
    p.add_argument("--log-tag", help="job name in the part log (run_task.sh TASK_JOBTAG), given when it differs from --worker; recorded as log in the claim")
    tok = "required: the token of this lease (the `token` of next's JSON line, or the Hub assignment's); - reads it from the first line of stdin"
    for name, handler in (("beat", cmd_beat), ("release", cmd_release), ("missing", cmd_missing)):
        p = route(name, handler)
        p.add_argument("--worker", required=True)
        p.private = True
        p.add_argument("--token", metavar="-", help=tok)
        if name in ("beat", "release"):
            p.add_argument("keys", nargs="+")
        else:
            p.add_argument("key")
    route("launch-check", cmd_launch_check).add_argument("key")
    finish = route("finish-run", cmd_finish_run)
    finish.add_argument("result", choices=("success", "failed"))
    finish.add_argument("key")
    sub.choices["beat"].add_argument("--idle-since", type=float, help=argparse.SUPPRESS)
    sub.choices["beat"].add_argument("--strict", action="store_true", help=f"some claims are no longer ours: print those keys and exit {LOST}")
    p = sub.choices["release"]
    p.add_argument("--lock-wait", type=float, help="wait at most this many seconds for the lock (default same as other commands; workers use a short one when stopped)")
    p.add_argument("--failed")
    p.add_argument("--skip", help="this machine cannot run it and will not claim it again (recorded in skips/, not a failure)")
    sub.choices["missing"].add_argument("--why", default="")
    route("stop", cmd_stop, hub=True).add_argument("keys", nargs="+")
    route("resume", cmd_resume, hub=True).add_argument("keys", nargs="+")
    sub.choices["stop"].add_argument("--why", default="")
    p = route("retry", cmd_retry, description="let failed or skipped tasks run again: clear their skips and failure record here (the hub's next pass clears it on the executor holding them)")
    p.add_argument("keys", nargs="*")
    p = route("set-nice", cmd_set_nice, short="nice", hub=True,
              description="Change priority. Lower values run first.")
    if alias == "nice":
        p.add_argument("nice", type=int)
    else:
        p.add_argument("--nice", type=int, required=True)
    p.add_argument("-n", "--dry-run", action="store_true", help="only print what would change")
    p.add_argument("keys", nargs="+")
    p = route("remove", cmd_remove, short="rm", hub=True)
    p.add_argument("keys", nargs="+")
    p = route("show", cmd_show, hub=True)
    p.add_argument("--json", action="store_true")
    p.add_argument("key")
    p = route("status", cmd_status, hub=True)
    p.add_argument("--json", action="store_true", help="one line of JSON (prefix proto.JSON_MARK): {version, enabled, tasks, ...} (proto.STATUS_TOP, STATUS_FIELDS; for cross-version reads)")
    return ap, sub


def main(argv):
    if proto.inline_credential(argv):
        return _err("use --token - and send one line on stdin", REFUSED)
    ap, sub = _parser(argv[0] if argv and argv[0] in ("nice", "rm") else None)
    a, extra = ap.parse_known_args(argv)  # parse first: --help and usage errors never touch the queue
    if extra:  # usage lists only this subcommand's arguments
        sub.choices[a.cmd].error(f"unrecognized arguments: {' '.join(extra)}")
    if hasattr(a, "token"):
        try:
            line = sys.stdin.readline(4097) if a.token == "-" else ""
        except (OSError, ValueError):
            line = ""
        if not line.endswith("\n") or not line[:-1] or any(c.isspace() for c in line[:-1]):
            return _err("expected --token - and one credential line on stdin", REFUSED)
        a.token = line[:-1]
    if a.canonical in proto.HUB_EDITS and not os.environ.get("TASKQ_DIR") and cfg.refuse_in_task(a.cmd, TQ):
        return X["no_queue"]
    if a.forwards and not have_queue() and off_hub(a.cmd):
        return X["no_queue"]
    return a.invoke(a)



if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

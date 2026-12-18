#!/usr/bin/env python3
"""Task queue: one queue dir per host; the hub holds the main queue.

Worker calls: next / beat / release / missing. Queue edits: add / set / show / remove / stop / resume / status.
Each task is a recipe plus params; the spec decides env, command, outputs and done.
"""
import argparse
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
import proto  # noqa: E402
import qstore  # noqa: E402
from common import format_problem, tail_lines  # noqa: E402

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
_bad = {}  # tasks file -> its lines that could not be read [(line number, text)], as of the last read_tasks


def bad_lines():
    """A rewrite would discard these lines, so refuse it."""
    bad = _bad.get(tasks_path())
    if not bad:
        return None
    more = f" and {len(bad) - 1} more" if len(bad) > 1 else ""
    return f"{tasks_path()}: line {bad[0][0]}{more} cannot be read ({bad[0][1][:80]}); fix or delete it by hand, the queue is not changed until then"


def read_tasks(*, keys=None):
    """The queue's tasks by (nice, order), optionally restricted to a set of keys."""
    store = ST()
    out, bad = store.read_tasks(keys=keys)
    _bad[store.where()] = bad
    return sorted(out, key=lambda t: (t["nice"], t["order"], t["key"]))


def write_tasks(tasks):
    """Replace the queue only while our lock is still valid and the entire file was readable."""
    if Lock.held:
        Lock.held.check()
    if reason := bad_lines():
        raise SystemExit(reason)
    rows = [{k: t.get(k) for k in proto.TASK_FIELDS if k != "spec" or t.get("spec")}
            for t in sorted(tasks, key=lambda t: (t["nice"], t["order"], t["key"]))]
    store = ST()
    if store.db:
        store.write_tasks(rows)
    else:
        store.write_tasks(rows, guard=queue_publish_fence)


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
_specs = {}


def spec_of(t):
    """Task -> spec; None when it cannot be resolved (error in t["bad"]). A sent spec (executor queue, resolved by the hub) is used as is, without looking up the recipe."""
    frozen = t.get("spec") or t.get("resolved")
    try:
        if _DB and isinstance(frozen, dict):
            s = frozen.copy()
            S.check_sent(s)
        else:
            k = json.dumps(frozen or [t.get("recipe"), t.get("params"), t.get("exp")], sort_keys=True)
            if k not in _specs:
                _specs[k] = _resolve_new(t)
            s = _specs[k]
        if s["key"] != t["key"]:
            raise S.SpecError(f"params resolve to task name {s['key']}, which does not match the recorded {t['key']}")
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
            items.append(dict(spec=s, since=t.get("added"), tags=[ci.get("log") or ci.get("worker")]))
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


def failed(key):
    """Has key a failure record here (failtail/<key>)?"""
    return ST().get("failtail", key) is not None


def read_tail(path, limit=proto.FAIL_TAIL_LINES):
    """Redacted lines for failure records and Hub snapshots."""
    out, left = [], proto.FAIL_TAIL_BYTES
    for ln in reversed(tail_lines(path)):
        ln = ln.rstrip().rsplit("\r", 1)[-1]
        if not ln:
            continue
        ln = proto.log_line(ln)[:proto.FAIL_TAIL_WIDTH]
        left -= len(ln) + 1
        if left < 0:
            break
        out.append(ln)
        if len(out) == limit:
            break
    return out[::-1]


def write_fail_tail(key, rec):
    """Replace failtail/<key> with rec (proto.FAIL_TAIL_FIELDS); cannot write -> False."""
    try:
        ST().put("failtail", key, json.dumps({k: rec.get(k) for k in proto.FAIL_TAIL_FIELDS}, ensure_ascii=False))
        return True
    except (OSError, sqlite3.Error):
        return False


def fail_tail(key):
    """failtail/<key> -> dict (proto.FAIL_TAIL_FIELDS), or None when absent or unreadable."""
    try:
        r = json.loads(ST().get("failtail", key) or "")
    except ValueError:
        return None
    return r if isinstance(r, dict) and isinstance(r.get("lines"), list) else None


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
    """An absolute executor timestamp; old local-only tails leave this unknown."""
    t = (tail or {}).get("occurred")
    return float(t) if type(t) in (int, float) and 0 < t < float("inf") else None


def fail_time(tail):
    """When a failure record was written -> epoch seconds; None when it has no readable time."""
    return failure_epoch(tail) or stamp_time((tail or {}).get("time") or "")


def retry_due(tail, done):
    """When the hub runs a failed task again on its executor (proto.RETRY_CLASSES, RETRY_WAITS) -> epoch seconds; None: it needs
    you (a class that is not retried, or the waits are used up). tail: its failure record; done: times of its automatic retries."""
    at = fail_time(tail)
    if proto.fail_class(tail) not in proto.RETRY_CLASSES or len(done) >= len(proto.RETRY_WAITS) or at is None:
        return None
    return max([at] + list(done[-1:])) + proto.RETRY_WAITS[len(done)]


def retry_at(key, tail, history=None, *, added=None):
    """{executor: when the hub runs key again there} for a failure record the relay copied from that executor, when it is retried
    automatically; otherwise {}."""
    m = (tail or {}).get("machine")
    if not m or cfg.on_executor():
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


def stopped_info(key):
    """Stop record -> "time reason"; None if absent."""
    r = ST().get("stopped", key)
    return None if r is None else r.strip().replace("\t", " ")


def input_info(key):
    """Missing-input record -> (timestamp, note); None if absent."""
    try:
        f = ST().get("inputs", key).rstrip("\n").split("\t")
        return float(f[0]), " ".join(f[1:])
    except (AttributeError, ValueError, IndexError):
        return None


def released_info(key):
    """Last release -> (time, worker, why proto.RELEASE_WHY); None if absent. A worker of a bundle from before self migrate
    writes no reason (it may run for weeks after the switch): counts as an ordinary release."""
    try:
        f = ST().get("released", key).split()
        return float(f[0]), f[1], f[2] if len(f) > 2 else proto.RELEASE_WHY["back"]
    except (AttributeError, ValueError, IndexError):
        return None


def released_at(key):
    r = released_info(key)
    return r and r[0]


def _mark_released(key, worker, why):
    ST().put("released", key, f"{time.time()} {worker} {proto.RELEASE_WHY[why]}\n")


def recent_failures(window=proto.DRAIN_WINDOW):
    """Tasks whose failure record was written in the last window seconds."""
    cut = time.time() - window
    return sum(t is not None and t >= cut for t in (fail_time(fail_tail(name)) for name in ST().names("failtail")))


def recent_stalls(keys):
    """{key: dict(t, why)} for the keys a worker here stopped as stalled and released to run again (consume.py release_stalled):
    the last release is an ordinary one within proto.STALL_WINDOW and the part logs changed within it hold a stall line
    (proto.STALL_LINE), fewer than proto.STALL_FAILS. t: the time the newest such line gives; why: its proto.STALL_WHY text, else
    the rest of the line. Only those keys' logs are read, each only its last proto.FAIL_TAIL_READ bytes: the worker writes the
    line just before it stops the run, and a job does not run that task again."""
    cut = time.time() - proto.STALL_WINDOW
    want = {}
    for k in keys:
        r = released_info(k)
        if r and r[2] == proto.RELEASE_WHY["back"] and r[0] > cut:
            want[k] = safe(k)
    try:
        data = cfg.data_dir() if want else ""
    except Exception:  # noqa: BLE001
        data = ""
    if not data:
        return {}
    logs = {sk: [] for sk in want.values()}
    try:
        with os.scandir(os.path.join(data, proto.TASK_LOGS)) as it:
            for entry in it:
                key, _, _ = entry.name.rpartition(proto.SAFE)
                if key in logs:
                    logs[key].append(entry)
    except OSError:
        return {}
    line = re.compile(proto.LOG_STALLED)
    why = re.compile(proto.STALL_WHY_RX)
    out = {}
    for k, sk in want.items():
        n, last = 0, None
        for e in logs[sk]:
            try:
                if e.stat().st_mtime <= cut:
                    continue
                hits = [ln for ln in tail_lines(e.path) if ln.startswith(proto.STALL_LINE)]
            except OSError:
                continue
            n += len(hits)
            for m in filter(None, map(line.match, hits)):
                t = stamp_time(m.group(1))
                if t is None:
                    continue
                t = int(t)
                if last is None or t >= last["t"]:
                    w = why.search(m.group(2))
                    last = dict(t=t, why=w.group(0) if w else m.group(2).strip())
        if last and n < proto.STALL_FAILS:
            out[k] = last
    return out


_OBSERVE_CLAIM = object()


def state(t, f, ci=_OBSERVE_CLAIM):
    """-> (state, note): done / stopped (taskq.py stop) / input (missing inputs, taskq.py missing) / claimed / busy / failed / free / stale (claim expired, can be claimed again) / bad (spec cannot be resolved).
    f: facts for the same validated definition, or None if validation failed."""
    if f is None:
        return "bad", t.get("bad", "")
    if f["done"]:
        return "done", ""
    key = t["key"]
    ci = claim_info(key) if ci is _OBSERVE_CLAIM else ci
    stop = stopped_info(key)
    if stop is not None:
        return "stopped", f"stopped ({stop})" + (f", job {ci.get('worker')} still holds it and is stopping" if ci else "")
    inp = input_info(key)
    cs = claim_state(key, f["log_age"], ci)
    if inp is not None and (ci is None or cs and cs[0] == "stale"):
        return "input", f"missing inputs ({time.strftime('%m-%d %H:%M', time.localtime(inp[0]))} {inp[1]})"
    age = f["log_age"]
    if cs and cs[0] != "stale":
        return cs
    if age is not None and age < FRESH_LOG:
        rel = released_at(key)
        if rel is None or f["at"] - age > rel + 5:  # the log moved on after the release (or was never released): someone outside the queue is training
            # (at and age come from the same measurement: time.time() here would drift by however long reading the facts took)
            return "busy", f"part log updated {age / 60:.0f} minutes ago"
    if failed(key):
        ft = fail_tail(key) or {}
        return "failed", f"failed {ft.get('time') or ''}".rstrip() + (f" on {ft['machine']}" if ft.get("machine") else f", job {ft.get('job')}" if ft.get("job") else "")
    return cs or ("free", "")


def known_local_claim(ci):
    """A protected incomplete claim prevents reassignment but does not prove running."""
    beat = (ci or {}).get("beat")
    return bool((ci or {}).get("worker") and isinstance(beat, (int, float)) and 0 < beat < float("inf"))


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
    if not known_local_claim(ci):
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
            part = S.seg_age(root, key, ci.get("log") or ci["worker"])
            if part is not None and part < FRESH_LOG and checked - part >= since:
                return "claimed", f"current part log of job {ci['worker']} is active"
    return "stale", f"claim by job {ci.get('worker')} expired"


def unknown_file_controls(key):
    """An empty mark and a failed control-record read carry different meaning for assignment."""
    if _DB is not None:
        return False
    try:
        for kind in ("stopped", "inputs", "failtail"):
            ST().get(kind, key, strict=True)
    except (OSError, ValueError):
        return True
    return False


# ---------------- on an executor: claim, heartbeat, release ----------------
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
        if bad_lines():
            return _err("cannot claim from an incomplete queue", PAUSED), None
        F = facts(list(checked.values()))
    except DiskError as e:  # check the disk first: an unreadable disk is the likely cause of the failure
        print(e, file=sys.stderr)
        return PAUSED, None
    with Lock():
        tasks = read_tasks()  # a task added meanwhile has no facts yet: claimed next time
        if bad_lines():
            return _err("cannot claim from an incomplete queue", PAUSED), None
        for t in sorted((t for t in tasks if t["key"] in F), key=lambda t: (t["nice"], not has_progress(t, F[t["key"]]), t["order"], t["key"])):
            if t["key"] in a.exclude or checked[t["key"]] != t:
                continue  # a replacement with the same key needs its own file checks
            st, _ = state(t, F[t["key"]])
            if st == "busy" and pick(t) is not None:
                busy_ahead += 1
            if st not in ("free", "stale"):
                continue
            out = pick(t)
            if out is None:
                continue
            if unknown_file_controls(t["key"]):
                blocked = blocked or t["key"]
                continue
            if busy_ahead >= a.free_slots and time.time() < a.patience_until:
                return WAIT, None  # keep the slot for an earlier task; wait until its log is older than 15 minutes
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


def has_progress(t, f):
    """This task is half-done on this machine: claim it first within the same nice, so released and adopted tasks are not queued behind unstarted ones. Same for training, inference and other steps:
    the output dir has a checkpoint (the spec's resume), or this machine's data dir has a part log from after the task was added (it ran, then was stopped / hit the time limit / stalled and released),
    no failure record, and the last release was not for missing inputs or skip (a redone task: logs from before `added` do not count). f: on-disk facts (facts())."""
    if f is None:
        return False
    if f["resumable"]:
        return True
    rel = released_info(t["key"])
    if rel and rel[2] in (proto.RELEASE_WHY["missing"], proto.RELEASE_WHY["skip"]):
        return False
    return not failed(t["key"]) and f["ran"]


def run_args(t):
    """run_task.sh arguments: --spec <JSON> when a spec is attached, otherwise <recipe> k=v...."""
    if t.get("spec"):
        return ["--spec", json.dumps(t["spec"], ensure_ascii=False, separators=(",", ":"))]
    return S.kv_args(t["recipe"], t["params"])


def cmd_next(a):
    deadline = os.environ.get("TASKQ_ALLOC_END")
    if deadline is not None:
        deadline = int(deadline) if deadline.isdigit() else 0
    envs = set(e for e in a.envs.split(",") if e)
    me = here()

    def pick(t):
        s = spec_of(t)
        if S.kind_of(s) != a.device or not S.places(s, [me]):
            return None
        if not {e for e in S.envs_of(s) if not proto.is_ws_env(e)} <= envs:
            return None
        if deadline is not None and S.uninterrupted_seconds(s) > max(0, deadline - time.time()):
            return None
        if not S.fits(s.get("res"), a.cpus, a.mem_mb, a.gpu_mem)[0]:
            return None
        return t["key"] + "\n" + " ".join(shlex.quote(x) for x in run_args(t))
    sigs = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)

    def on_sig(n, _f):
        raise _Killed(n)
    old = {n: signal.signal(n, on_sig) for n in sigs}
    printed = False
    try:
        rc, out = _claim(a, pick)
        if rc == 0:
            print(out + "\n" + a.token)  # third line: the token for this claim (beat, release --token)
            sys.stdout.flush()
            printed = True
        return rc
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


def owns(ci, a):
    """Is the claim record from this round of this worker: same worker; with --token the token must match too (a restarted worker with the same name starts a new round)."""
    if not ci or str(ci.get("worker")) != str(a.worker):
        return False
    return not getattr(a, "token", None) or ci.get("token") == a.token


class _RefusedLeaseEdit(Exception):
    """Carry an exit code out of a SQLite transaction so a rejected batch rolls back."""


def _edit_leases(keys, effect, *, tries=None, timeout=None):
    """Every effect sees its lease under the lock; SQLite batches commit only if all effects accept."""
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


def cmd_launch_check(a):
    """Return success only when this worker's exact lease is still eligible to start."""
    from types import SimpleNamespace
    # Bundled executors keep the consumer plugins inside the worker archive.
    archive = os.path.join(HERE, "worker.pyz")
    if os.path.isfile(archive) and archive not in sys.path:
        sys.path.insert(1, archive)
    from consumers import drain
    try:
        data = json.load(sys.stdin)
        if not isinstance(data, dict) or not all(isinstance(data.get(k), str) and data[k] for k in ("worker", "token")):
            return _err("invalid start permit", REFUSED)
        control = data.get("control_worker_id")
        if control is not None and not isinstance(control, str):
            return _err("invalid worker identifier", REFUSED)
        identity = SimpleNamespace(worker=data["worker"], token=data["token"])
        if S.bad_key(a.key):
            return _err("invalid task name", REFUSED)
        with Lock():
            store = ST()
            lease = claim_info(a.key)
            if not owns(lease, identity) or lease.get("assigned"):
                return _err("the original execution lease is unavailable", LOST)
            stop = store.get("stopped", a.key) if store.db else store.get("stopped", a.key, strict=True)
            if stop is not None or format_problem() or drain.entry(SimpleNamespace(W=identity.worker, qdir=TQ, control_worker_id=control)):
                return _err("the task or executor was stopped or drained during preparation", REFUSED)
            if not known_local_claim(lease) or not proto.claim_alive(lease, None, time.time(), stale=STALE_BEAT, fresh=FRESH_LOG):
                return _err("the worker lease could not be confirmed for launch", REFUSED)
    except (OSError, ValueError, sqlite3.Error) as e:
        return _err(f"cannot check the queue before launching: {e}", REFUSED)
    return 0


def cmd_beat(a):
    lost, unknown = [], []

    def beat(key, lease):
        if owns(lease, a):
            changed = dict(lease, beat=time.time())
            if getattr(a, "idle_since", None):
                changed["idle_since"] = a.idle_since
            else:
                changed.pop("idle_since", None)
            with _commit(key, lease):
                ST().claim_put(key, changed)
        elif lease is not None or _no_claim(key):  # unreadable records are not lost
            lost.append(key)
        else:
            unknown.append(key)

    if rc := _edit_leases(a.keys, beat):
        return rc
    if a.strict and lost:
        print("\n".join(lost))
        return LOST
    if a.strict and unknown:
        return _err("cannot confirm renewal for " + ", ".join(unknown), REFUSED)
    return 0


def _no_claim(key):
    return ST().no_claim(key)


def unwanted(key, worker):
    """Why this task should not be sent to executor `worker` now, or None: it was stopped here, or it is no longer that executor's
    (released, or claimed by someone else). The hub asks while it moves a task's inputs. Read without the lock: each answer is one
    small file, and a stop that lands just after it is seen by the next pass (the claim is still the executor's)."""
    stop = stopped_info(key)
    if stop is not None:
        return f"stopped ({stop})"
    ci = claim_info(key)
    if ci is None:
        return "no longer claimed" if _no_claim(key) else None  # a record that cannot be read does not count as lost
    return None if str(ci.get("worker")) == str(worker) else f"claimed by {ci.get('worker')}"


def cmd_release(a):
    if a.lock_wait is not None and (not math.isfinite(a.lock_wait) or a.lock_wait < 0):
        return _err("--lock-wait must be a finite, nonnegative number of seconds", 2)
    tries = math.ceil(min(a.lock_wait, sys.maxsize * LOCK_WAIT) / LOCK_WAIT) + 1 if a.lock_wait is not None else None
    return _edit_leases(a.keys, lambda key, lease: _release(a, key, lease), tries=tries, timeout=a.lock_wait)


def _finish_lease(key, worker, why):
    _mark_released(key, worker, why)
    ST().claim_drop(key)


def _release(a, key, lease):
    owned = owns(lease, a)
    if getattr(a, "token", None) and not owned:
        if lease is None and (a.failed or a.skip):
            print(f"{key}: this round's claim is gone (expired and claimed elsewhere, or already released); not recording failure / skip")
        return
    if owned and lease.get("assigned"):
        import jobs
        if any(j.get("key") == key and j.get("step") == "relay_fetch" and j["state"] in ("starting", "running")
               for j in jobs.jobs(cfg.state(proto.JOBS))):
            return _err(f"{key}: fetch still running, retry release after it finishes", REFUSED)
    tail = _record_tail(key, lease, a) if owned and a.failed else None
    with _commit(key, lease):
        if a.skip:
            ST().add_line("skips", key, f"{time.strftime('%F %T')}\t{a.worker}\t{a.skip}")
        if owned:
            if tail:
                if not write_fail_tail(key, tail):
                    return _err(f"{key}: could not save failed run; the lease was not released", REFUSED)
            else:
                ST().drop("failtail", key)
            _finish_lease(key, a.worker, "failed" if a.failed else "skip" if a.skip else "back")


def _record_tail(key, ci, a):
    """failtail/<key> for a failed run: release's reason and the end of the part log of this claim (its log tag, else the worker)."""
    log = os.path.basename(proto.task_log(key, ci.get("log") or ci["worker"]))
    try:
        data = cfg.data_dir()
    except Exception:  # noqa: BLE001  no data dir here: the failure is still recorded
        data = ""
    lines = read_tail(os.path.join(data, proto.TASK_LOGS, log)) if data else []
    now = time.time()
    return dict(time=time.strftime("%F %T", time.localtime(now)), occurred=now, job=str(a.worker), log=log,
                lines=lines, why=" ".join(a.failed.split()))


def cmd_missing(a):
    def missing(key, lease):
        if not owns(lease, a):
            return _err(f"{key} is not claimed by {a.worker}", 1)
        why = (a.why or "").replace("\t", " ").replace("\n", " ")
        with _commit(key, lease):
            ST().put("inputs", key, f"{time.time()}\t{a.worker}\t{why}\n")
            _finish_lease(key, a.worker, "missing")

    return _edit_leases([a.key], missing)


_MARK_EDITS = {
    "input-ok": ("inputs", "inputs complete: {key}", ""),
    "forget": ("failtail", "{key}: removed the failure record", "{key}: no failure recorded"),
    "resume": ("stopped", "stop undone: {key}", "not stopped: {key}"),
}


def cmd_clear_mark(a):
    kind, cleared, absent = _MARK_EDITS[a.cmd]
    with Lock():
        if why := ST().check_keys(a.keys):
            return _err(why, REFUSED)
        for key in a.keys:
            with queue_publish_fence():
                text = cleared if ST().drop(kind, key) else absent
            if text:
                print(text.format(key=key))
    return 0


def _clear_failures(key):
    return ["the failure record"] if ST().drop("failtail", key) else []


def cmd_retry(a):
    """Let failed or skipped tasks run again: remove their skip lines and failure record here, and on the hub also remove the key's
    failed hub jobs (stage, fetch: the next pass starts them again) and log an EV_RETRY_CLEAR event: the next pass clears a
    failure that ended before it in the queue of the executor each one is assigned to."""
    if a.keys[:1] == ["worker"]:
        return _retry_workers(a.keys[1:])
    keys = list(dict.fromkeys(a.keys))
    if not keys:
        return _err("nothing to retry (give keys)", GONE)
    sites, summaries = {}, []
    central = not cfg.on_executor() and here() == queue_host()
    if central:
        import events
        rows = [events._row("taskq", f"taskq retry {k}: automatic retries count from here",
                            kind=proto.EV_RETRY_CLEAR, key=k) for k in keys]
    try:
        with Lock():
            if why := ST().check_keys(keys):
                return _err(why, REFUSED)
            have = {t["key"] for t in read_tasks(keys=keys)}
            if central and _DB is not None:
                events.record(_DB.conn(), rows)
            for k in keys:
                n = ST().keep_lines("skips", k, lambda ln: False)
                got = ([f"{n[0] - n[1]} skip(s)"] if n and n[0] > n[1] else []) + _clear_failures(k)
                summaries.append(f"{k}: removed {', '.join(got)}" if got else
                                 f"{k}: nothing recorded here" + ("" if k in have else " (not in the queue)"))
                site = (claim_info(k) or {}).get("assigned") if k in have else None
                if site:
                    sites.setdefault(site, []).append(k)
    except (OSError, sqlite3.Error) as e:
        return _err(f"could not save retry: {e}", REFUSED)
    for summary in summaries:
        print(summary)
    if not central:
        return 0
    import jobs
    if _DB is None:
        events.add_many(rows)
    from relay_flow import task_transfer_job
    d = cfg.state(proto.JOBS)
    for j in jobs.jobs(d):
        key = j.get("key")
        if key in keys and task_transfer_job(j, key) and j["state"] in ("failed", "stopped") and jobs.remove(d, j["id"], expected=j):
            print(f"{j['key']}: removed failed hub job {j['id']} ({j['name']}); the next pass starts it again")
    for s, ks in sorted(sites.items()):
        if cfg.mtab().is_exec(s):
            for k in ks:
                print(f"{k}: assigned to {s}; if it failed there, the hub clears that failure at its next pass")
    return 0


def _retry_workers(targets):
    """taskq retry worker <machine>/<worker>: its failed worker is started again at the next pass that has work for it, with the
    automatic restarts counted from now."""
    if off_hub("retry"):
        return X["no_queue"]
    if not targets:
        return _err("usage: taskq retry worker <machine>/<worker> ...", 2)
    import events
    M, bad = cfg.mtab(), 0
    for t in targets:
        m, _, wn = t.partition("/")
        w = next((w for w in M.workers(m) if w["name"] == wn), None) if m in M.MACHINES else None
        if w is None:
            print(f"no worker {t} (as <machine>/<worker>: taskq machines names, workers in machines.py)", file=sys.stderr)
            bad = 1
            continue
        events.add("taskq", f"taskq retry worker {t}: restarts count from here", kind=proto.EV_RETRY_CLEAR, key=proto.RETRY_WORKER + w["id"], site=m)
        print(f"{t}: the next pass starts it again when it has work")
    return bad


def assignment_block(name):
    if _DB is None:
        return None
    import switches
    try:
        return switches.assignment_block(_DB.conn(), name)
    except (OSError, sqlite3.Error):
        return "current placement controls could not be read"


def cmd_take(a):
    """Assign one key to executor a.worker (called by relay.py): no expiry; only free / stale tasks; assigning one that is already its own succeeds again (since unchanged).
    The task's files are read before the lock (they may be on the store); its claim and records are checked again under it."""
    t = find_task(a.key)
    if t is None:
        print(f"no {a.key} in the queue")
        return NOTHING
    try:
        f = facts([t]).get(a.key)
    except DiskError as e:
        print(e)
        return NOTHING
    with Lock():
        if find_task(a.key) != t:
            print(f"{a.key}: queue entry changed while checking files")
            return NOTHING
        ci = claim_info(a.key)
        mine = bool(ci and ci.get("assigned")) and owns(ci, a)
        if not mine and unknown_file_controls(a.key):
            return _err(f"{a.key}: could not read queue control records", PAUSED)
        if not mine and (why := assignment_block(a.worker)):
            return _err(f"{a.key}: not assigning: {why}", PAUSED)
        if ci and ci.get("assigned") and not mine:
            print(f"{a.key}: already assigned to {ci['assigned']}")
            return NOTHING
        st, note = state(t, f, ci)
        if st in ("done", "stopped", "bad") or (not mine and st not in ("free", "stale")):
            print(f"{a.key}: {st} {note}")
            return NOTHING
        with _commit(a.key, ci):
            if mine:
                ST().claim_put(a.key, dict(ci, beat=time.time()))
                print(t["key"])
                return 0
            if ci or st == "stale":
                ST().claim_clear(a.key)
            now = time.time()
            info = dict(worker=a.worker, host=a.worker, since=now, beat=now, assigned=a.worker,
                        token=getattr(a, "token", None) or os.urandom(12).hex())
            if not ST().claim_new(a.key, info):
                print(f"{a.key}: just claimed by someone else")
                return NOTHING
            print(t["key"])
            return 0


# ---------------- add, edit ----------------
same_file = qstore.collisions


def _resolve_new(t):
    if t.get("spec"):
        return S.from_sent(t["spec"])
    if t.get("resolved"):
        return t["resolved"]
    import experiments as E
    return E.resolve_task(t["recipe"], t["params"], t.get("exp"))


def _valid_nice(n):
    return type(n) is int and -(1 << 63) <= n < (1 << 63)


NICE_RANGE = "nice must be a signed 64-bit integer"


def add_tasks(new, *, preflight=False, update_only=False, partial=False, dry_run=False):
    """Add tasks (exp, recipe, params, nice and optional sent spec) -> (exit code, messages, errors by key).
    Resolve and preflight once outside the lock. Advance (partial) keeps valid tasks when others are bad.
    Relay resend (update_only) replaces existing specs only and reports each one it cannot resolve."""
    messages, errors, pairs, delayed = [], {}, [], {}
    for t in new:
        try:
            if not _valid_nice(t.get("nice")):
                raise S.SpecError(NICE_RANGE)
            pairs.append((t, _resolve_new(t)))
        except S.SpecError as e:
            if not (partial or update_only):
                raise
            raw = t.get("spec") or t["params"]
            key = raw.get("key", "?") if isinstance(raw, dict) else "?"
            if not isinstance(key, str) or S.bad_key(key):
                key = f"invalid entry {len(errors) + 1}"
            errors[key] = f"{proto.REPLACE_REFUSED}{key}: {e}" if update_only else str(e)
    by_key, conflicts = {}, set()
    for t, s in pairs:
        key = s["key"]
        prev = by_key.setdefault(key, (t, s))
        if prev[0]["nice"] != t["nice"] or prev[1] != s:
            conflicts.add(key)
            errors[key] = f"{proto.REPLACE_REFUSED if update_only else 'cannot add: '}{key}: conflicting definitions in this request"
    if conflicts and not (partial or update_only):
        return X["spec_refused"], messages, errors
    pairs = [p for p in by_key.values() if p[1]["key"] not in conflicts]
    if preflight:
        specs = [s for _, s in pairs if not s.get("ws")]
        if specs:
            import check
            for k, bad in check.preflight_by_key(specs).items():
                errors[k] = "\n".join("cannot add: " + msg for msg in bad)
            if errors and not partial:
                return REFUSED, messages, errors
            pairs = [(t, s) for t, s in pairs if s["key"] not in errors]
    if not pairs:
        return (X["spec_refused"] if errors else 0), messages, errors
    selected = {s["key"] for t, s in pairs if t.get("exp")} if not update_only else set()
    if selected and _DB:
        import experiments as E
        plan = E.compile_plan(selected, read_tasks() if have_queue() else [])
    with nullcontext() if dry_run else Lock():
        keys = [s["key"] for _, s in pairs]
        exists = not dry_run or have_queue()
        if _DB and exists and not any(s.get("ws") for _, s in pairs):
            checked_keys = dict.fromkeys((*keys, *plan["nodes"])) if selected else keys
            tasks = read_tasks(keys=checked_keys)
            orders = dict(_DB.select("key,ord"))
        else:
            tasks = read_tasks() if exists else []
            orders = {t["key"]: t["order"] for t in tasks}
        order = max(orders.values(), default=0)
        have = {t["key"]: t for t in tasks}
        if selected and _DB:
            import db as D
            old = D.get_meta(_DB.conn(), E.PLAN) if exists else None
            registered = (old or {}).get("nodes", {})
            for key, node in plan["nodes"].items():
                if key not in have or key in registered or node.get("scope") != "source":
                    continue
                current, proposed = spec_of(have[key]), node.get("spec")
                if current is None or proposed is None or _differs(S.sendable(current), S.sendable(proposed)):
                    errors[key] = f"{key}: existing queue entry has a different execution definition; cannot register it as this workflow source"
            if errors:
                return X["spec_refused"], messages, errors
        changed = {}
        inserted = []
        if update_only:
            for _, s in pairs:
                if s["key"] not in have:
                    delayed[s["key"]] = f"not in queue, not replaced: {s['key']}"
            pairs = [(t, s) for t, s in pairs if s["key"] in have]
        bad = same_file([s["key"] for t, s in pairs if not (t.get("spec") and s["key"] in have)], orders)
        if bad:
            errors.update({k: "cannot add: " + msg for k, msg in bad.items()})
            if not partial:
                return X["spec_refused"], messages, errors
        inactive = set()
        if partial and _DB and any(s.get("step") and not s.get("ws") for _, s in pairs):
            # A scheduling pass may have planned this insert before a concurrent rm.
            import experiments as E
            inactive = set((E.saved_plan() or {}).get("external", ()))
        for t, s in pairs:
            if s["key"] in inactive:
                errors[s["key"]] = "not queued: step was removed or is observation-only"
                continue
            if s["key"] in bad:
                continue
            if s["key"] in have:
                old = have[s["key"]]
                if t.get("spec") and old.get("spec") != t["spec"]:
                    was = spec_of(dict(old))
                    outputs_changed = was and (was["out"], was["done"]) != (s["out"], s["done"])
                    if outputs_changed and (claim_state(s["key"], None) or ("",))[0] == "claimed":
                        delayed[s["key"]] = f"{proto.REPLACE_REFUSED}{s['key']}: running, out / done changed, not replaced yet (next resend)"
                        continue
                    old.update(spec=t["spec"], recipe=t["recipe"], params=t["params"])
                    changed[s["key"]] = old
                    if outputs_changed:
                        old["added"] = time.time()  # outputs changed: older logs do not count as half-done for this run
                    messages.append(f"{'would replace spec' if dry_run else 'spec replaced'}: {s['key']}")
                elif not t.get("spec") and not t.get("exp") and _differs(spec_of(old), s):  # name clash with --recipe
                    errors[s["key"]] = f"a task with this name and a different spec exists, not added: {s['key']} (existing {old.get('recipe')} {json.dumps(old.get('params'), ensure_ascii=False)})"
                else:
                    messages.append(f"exists, skipped: {s['key']}")
                continue
            if s.get("ws") and not t.get("spec"):
                import ws
                active = ws.busy(tasks, s["ws"])
                if active:
                    errors[s["key"]] = f"{s['ws']} already has a queued step: {active}"
                    if partial:
                        continue
                    return REFUSED, messages, errors
            order += 1
            row = dict(t, key=s["key"], order=order, added=time.time())
            row.pop("resolved", None)
            if _DB:
                row["spec"] = s
            tasks.append(row)
            inserted.append(row)
            have[s["key"]] = changed[s["key"]] = row
            verb = "would add" if dry_run else "added"
            messages.append(f"{verb}: {t['nice']:>5} {s['key']} ({t['recipe']}, env {','.join(S.envs_of(s))})")
        if selected and _DB:
            E.register_plan(_DB.conn() if have_queue() or not dry_run else None, plan, dry_run)
        if not dry_run:
            if _DB:
                _DB.put_tasks(changed.values())
                if inserted:
                    import events
                    import switches
                    actor = "advance" if partial else proto.log_line(switches.by())[:160]
                    events.record(_DB.conn(), [
                        events._row("taskq", f"{row['key']} queued by {actor}", key=row["key"],
                                    t=row["added"], kind="advanced" if partial else "submitted",
                                    data={"by": actor}) for row in inserted])
            else:
                write_tasks(tasks)
    return (X["spec_refused"] if errors else REFUSED if delayed else 0), messages, {**delayed, **errors}


def _differs(a, b):
    drop = ("exp", "params", "names", "recipe", "archive")
    return a is None or {k: v for k, v in a.items() if k not in drop} != {k: v for k, v in b.items() if k not in drop}


def only_of(items):
    """["seed=1,2", ...] -> {"seed": ["1", "2"]}; absent -> None."""
    out = {}
    for x in items:
        k, sep, v = x.partition("=")
        if not sep or not k or not v:
            raise S.SpecError(f"--only needs param=value[,value...]: {x}")
        out.setdefault(k, []).extend(v.split(","))
    return out or None


def _err(msg, rc):
    print(msg, file=sys.stderr)
    return rc


def add_usage(a):
    """Validate source and filter shape before accessing queue, workflow or stdin."""
    recipe = getattr(a, "recipe", None)
    if a.exp is not None and not a.exp.strip():
        return "--exp requires a nonempty experiment name"
    if recipe is not None and not recipe.strip():
        return "--recipe requires a nonempty recipe name"
    if sum((a.exp is not None, recipe is not None, a.spec_stdin)) != 1:
        return "give exactly one task source: --exp, --recipe or --spec-stdin"
    if getattr(a, "args", ()) and recipe is None:
        return "positional parameters are for --recipe; use --only PARAM=VALUE with --exp"
    if a.only and a.exp is None:
        return "--only is for --exp"
    try:
        only_of(a.only)
    except S.SpecError as e:
        return str(e)
    return None


def cmd_add(a):
    import experiments as E
    try:
        if a.exp is not None:
            e = E.experiment(a.exp)
            if e is None:
                return _err(f"no {a.exp} in the experiment table (have: {', '.join(x['id'] for x in E.load()[0])})", GONE)
            filters = only_of(a.only)
            selected = E.expand(e, filters)
            if filters:
                unmatched = []
                for k, values in filters.items():
                    matched = {str(t["each"][k]) for t in selected}
                    missing = list(dict.fromkeys(v for v in values if v not in matched))
                    if missing:
                        unmatched.append(f"{k}={','.join(missing)}")
                if not selected:
                    raise S.SpecError(f"no tasks in {a.exp} match --only {'; '.join(unmatched)}")
                if unmatched:
                    print(f"warning: --only did not select {'; '.join(unmatched)} in {a.exp}", file=sys.stderr)
            new = [dict(exp=t["exp"], recipe=t["recipe"], params=t["params"], resolved=t["spec"]) for t in selected]
            if a.nice is None:
                a.nice = e.get("nice")
                if a.nice is None:
                    return _err(f"{a.exp} in the experiment table has no nice, pass --nice", 2)
                print(f"using nice {a.nice} from the experiment table")
        elif a.spec_stdin:
            if _DB:
                return _err("--spec-stdin is for executor queues", 2)
            try:
                got = json.loads(sys.stdin.read())
            except ValueError as e:
                raise S.SpecError(f"spec is not JSON: {e}") from None
            got = got if isinstance(got, list) else [got]
            if not all(isinstance(x, dict) for x in got):
                raise S.SpecError("spec must be a JSON object or a list of objects")
            new = [dict(exp=None, recipe=x.get("recipe"), params=x.get("params") or {}, spec=x) for x in got]
        else:
            new = [dict(exp=None, recipe=a.recipe, params=S.parse_kv(a.args))]
        if a.nice is None:
            return _err("pass --nice", 2)
        preflight = not a.spec_stdin and not a.update_only and not cfg.on_executor() and here() == queue_host()
        rc, messages, errors = add_tasks([dict(t, nice=a.nice) for t in new], preflight=preflight, update_only=a.update_only, dry_run=a.dry_run)
        for msg in messages:
            print(msg)
        for msg in errors.values():
            print(msg, file=sys.stderr)
        return rc
    except S.SpecError as e:
        return _err(f"cannot add: {e}", proto.EXIT["spec_refused"])


def cmd_set(a):
    import experiments as E
    try:
        kv = S.parse_kv(a.kv)
    except S.SpecError as e:
        return _err(str(e), 2)
    with Lock():
        tasks = read_tasks(keys=[a.key] if _DB else None)
        t = next((t for t in tasks if t["key"] == a.key), None)
        if t is None:
            return _err(f"no {a.key} in the queue", GONE)
        if t.get("spec") and not _DB:
            return _err(f"{a.key}: spec came from the hub; change the params in the hub queue, then taskq site resend", 2)
        p = dict(t["params"])
        for k, v in kv.items():
            if v == "":
                p.pop(k, None)
            else:
                p[k] = v
        try:
            s = E.resolve_task(t["recipe"], p, t.get("exp"))
        except S.SpecError as e:
            return _err(f"cannot change: {e}", 2)
        if s["key"] != t["key"]:
            return _err(f"after the change the task name would be {s['key']} (claims and results are keyed by task name): use add for a new task, then remove this one", 2)
        if ST().claim_made(a.key) is not None:
            return _err(f"{a.key}: assigned or running, wait for release before changing the definition", REFUSED)
        if _DB:
            was = spec_of(t)
            if was and (was.get("ws") or was.get("step") or t.get("exp")):
                if any(was.get(k) != s.get(k) for k in ("out", "done", "inputs", "step", "ws")):
                    return _err(f"{a.key}: changing dependencies or outputs requires a new submission", REFUSED)
                if "plan_id" in was:
                    s["plan_id"] = was["plan_id"]
            t["spec"] = s
        print(f"{t['key']}: {json.dumps(t['params'], ensure_ascii=False)} -> {json.dumps(p, ensure_ascii=False)}")
        t["params"] = p
        if _DB:
            _DB.put_tasks([t])
        else:
            write_tasks(tasks)
    return 0


def cmd_set_nice(a):
    """Change nice in this queue (on the hub, the next pass follows it in the queue of the executor each task is assigned to: its
    rnice). -n: only print what would change."""
    if not _valid_nice(a.nice):
        return _err(NICE_RANGE, 2)
    keys = set(a.keys)
    with Lock():
        if _DB:
            rows = sorted(_DB.select("key,nice,ord", keys), key=lambda r: r[1:])
            have = {k: nice for k, nice, _ in rows}
            if not a.dry_run:
                _DB.conn().executemany("UPDATE task SET nice=? WHERE key=?", [(a.nice, k) for k in have if have[k] != a.nice])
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
    if here() == queue_host():
        for k in have:
            s = (claim_info(k) or {}).get("assigned")
            if s and cfg.mtab().is_exec(s):
                print(f"{k}: assigned to {s}; the hub {'would set' if a.dry_run else 'sets'} it there at its next pass")
    return 0 if have.keys() >= keys else GONE


RECORDS = ("stopped", "inputs", "released", "failtail")  # records removed together with the task (executor queues also remove skips/)


def cmd_remove(a, guard=None):
    """Remove tasks nobody is working on (for example, move steps queued on a stopped executor back to the hub). Not removed when a live claim exists (any state) or the part log just changed. Removal also deletes the failure record, stop, missing-input and release records and the stale claim (the same key added later is a new task); skips/ are removed only in an executor queue, and kept in the hub queue (a machine that cannot run it may still be able to later).
    Result files are left alone. Exit code 0 removed (keys already absent are skipped); REFUSED not removed; GONE none of them were in the queue (nothing removed).
    The tasks' files are read before the lock (they may be on the store); claims and records are checked under it."""
    by = {t["key"]: t for t in read_tasks(keys=a.keys)}
    try:
        F = facts([dict(t) for t in by.values()])
    except DiskError as e:
        return _err(f"not removed: {e}", REFUSED)
    with Lock():
        tasks = read_tasks(keys=a.keys if _DB else None)
        current = {t["key"]: t for t in tasks}
        if any(current.get(k) != by.get(k) for k in a.keys):
            return _err("not removed: queue changed while checking files", REFUSED)
        if guard is not None and not guard(by):  # a delayed removal must still own this task's stop
            return GONE
        missing = [k for k in a.keys if k not in by]
        bad = []
        for k in a.keys:
            if k in by:
                f = F.get(k)
                ci = claim_info(k)
                cs = claim_state(k, f["log_age"] if f else None, ci)  # stopped or done can still carry a worker
                if ci and ci.get("assigned"):
                    bad.append(f"{k}: assigned to {ci['assigned']}, stop it first, remove after it is released")
                elif cs and cs[0] == "claimed":
                    bad.append(f"{k}: claimed ({cs[1]}), someone holds it")
                elif f and state(by[k], f, ci)[0] == "busy":
                    bad.append(f"{k}: busy, someone is working on it")
        for k in missing:
            print(f"not in queue: {k}", file=sys.stderr)
        for b in bad:
            print(f"not removed: {b}", file=sys.stderr)
        if bad:
            return REFUSED
        keys = by.keys()
        if not keys:
            return GONE
        if _DB:
            import experiments as E
            E.deactivate(_DB.conn(), keys)
            _DB.conn().executemany("DELETE FROM task WHERE key=?", [(k,) for k in keys])
        else:
            write_tasks([t for t in tasks if t["key"] not in keys])
        for k in keys:
            with queue_publish_fence():
                ST().forget(k, RECORDS + (("skips",) if not _DB and by[k].get("spec") else ()))  # only stale claims are left
    if guard is None:
        for k in keys:
            print(f"removed: {k}")
    return 0


def stop_if_assignment(key, site, token, added, why):
    """Stop only the same task generation and assignment within the queue write fence."""
    if not token or not isinstance(added, (int, float)):
        return False
    with Lock(), queue_publish_fence():
        task, claim = find_task(key), claim_info(key)
        if not task or task.get("added") != added or not claim or claim.get("assigned") != site or claim.get("token") != token:
            return False
        if stopped_info(key) is not None:
            return False
        ST().put("stopped", key, f"{time.strftime('%F %T')}\t{why}\n")
        return True


def cmd_stop(a):
    with Lock():
        by = {k for k, in _DB.select("key", a.keys)} if _DB else {t["key"] for t in read_tasks()}
        missing = [k for k in a.keys if k not in by]
        for k in missing:
            print(f"not in queue: {k}", file=sys.stderr)
        if missing:
            return GONE
        for k in a.keys:
            with queue_publish_fence():
                ci = claim_info(k)
                ST().put("stopped", k, f"{time.strftime('%F %T')}\t{a.why or ''}\n")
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
        S.json_out(s)
        return 0
    try:
        st, note = state(t, facts([t])[t["key"]]) if s else ("bad", t.get("bad", ""))
    except DiskError as e:
        st, note = "?", str(e)
    print(f"{t['key']}: nice {t['nice']}, {st} {note}; experiment {t.get('exp') or '(not in the experiment table)'}")
    print(f"  run_task.sh {' '.join(shlex.quote(x) for x in run_args(t))}")
    if s:
        import ws
        if ws.title(t):
            print(f"  {ws.title(t)} of the workspace {s['ws']}")
        for k in ("env", "cmd", "out", "done", "inputs"):
            if k == "cmd" and s.get("ws"):
                for i, c in enumerate(ws.commands_of(s["cmd"]), 1):
                    print(f"  {'cmd' if i == 1 else '':6} {i}. {c}")
                continue
            print(f"  {k:6} {s[k]}")
    for ts, w, why in sorted(skips(t["key"]))[-5:]:
        print(f"  skipped {time.strftime('%F %T', time.localtime(ts))} by {w}: {why}")
    ft = fail_tail(t["key"])
    if ft:
        on = f" on {ft['machine']}" if ft.get("machine") else ""
        print(f"  failed {ft.get('time')}{on}, job {ft.get('job')}: {ft.get('why') or '?'}")
        for w, at in sorted(retry_at(t["key"], ft, added=t.get("added")).items()):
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
    c = D.connect(ro=True)
    try:
        snapshot = D.get_meta(c, "store_status", {})
    finally:
        if c is not None:
            c.close()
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
        if row.get("added") != t.get("added"):
            row = {}
        age = row.get("log_age")
        out[t["key"]] = dict(at=now, done=row.get("done", False), log_age=None if age is None else age + max(0, now - at),
                             tag_age={}, out_age=None, resumable=row.get("progress", False), ran=False)
    return out


def local_status(full=None, *, snapshot=None):
    """Queue and each task's state (taskq status --json). full: the keys that get every field (proto.STATUS_FIELDS); the others get
    their task line with spec, state, note, worker, host, since, assigned and beat, for which the data dir is read only for done
    markers and, when not done, the training log (the hub API); None: every key. Unreadable data dir -> DiskError."""
    if _DB is not None:
        with _DB.status_reads() as tasks:
            return _status(tasks, full, snapshot)
    tasks, bad = ST().read_tasks()
    _bad[tasks_path()] = bad
    status = _status(sorted(tasks, key=lambda t: (t["nice"], t["order"], t["key"])), full, snapshot)
    if bad:
        status["unreadable_rows"] = len(bad)
    return status


def _status(tasks, full, snapshot):
    specs = {t["key"]: spec_of(t) for t in tasks}
    if snapshot is None:
        F = facts(tasks, full, specs=specs)
    else:
        F = _saved_facts((t for t in tasks if specs[t["key"]] is not None), snapshot)
    out = []
    tails = ST().names("failtail")
    failures = {k: fail_tail(k) for k in specs if safe(k) in tails and (full is None or k in full)}
    history = {}
    # Executor bundles report local failures but have no Hub event log.
    if failures and not cfg.on_executor():
        import events
        history = events.retry_times({k: ft["machine"] for k, ft in failures.items() if ft and ft.get("machine")},
                                     added={t["key"]: t.get("added") for t in tasks if t["key"] in failures})
    stalls = recent_stalls([k for k, f in F.items() if not f["done"] and (full is None or k in full)])
    for t in tasks:
        f = F.get(t["key"])
        ci = claim_info(t["key"])
        st, note = state(t, f, ci)
        if st in (proto.S_FREE, proto.S_STALE) and unknown_file_controls(t["key"]):
            st, note = proto.S_BAD, "queue control record unreadable; retry after storage recovers"
        ci = ci or {}
        row = dict(t, spec=specs[t["key"]], state=st, note=note, worker=ci.get("worker"), host=ci.get("host"), since=ci.get("since"),
                   assigned=ci.get("assigned"), beat=ci.get("beat"))
        if st == proto.S_CLAIMED and not ci.get("assigned") and not known_local_claim(ci):
            row["claim_confirmed"] = False
        if ci.get("idle_since"):
            row["idle_since"] = ci["idle_since"]
        row.pop("resolved", None)
        if ci.get("assigned") and ci.get("token"):
            row["claim_token"] = ci["token"]
        out.append(row)
        if full is not None and t["key"] not in full:
            continue
        ft = failures.get(t["key"])
        row.update(input_since=(input_info(t["key"]) or (None,))[0], log_age=f["log_age"] if f else None,
                   task_log_age=(f["tag_age"].get(str(ci.get("log") or ci.get("worker"))) if f and ci else None),
                   out_age=f["out_age"] if f and st == "claimed" else None, failures=int(ft is not None),
                   skipped_by=sorted(skipped(t["key"])), progress=has_progress(t, f),
                   fail_tail=ft, retry_at=retry_at(t["key"], ft, history), stall=stalls.get(t["key"]))
    cut = time.time() - 86400
    day = Counter(w for ts, w, _ in skips() if ts >= cut)
    return dict(enabled=ST().enabled(), tasks=out, recent_failures=recent_failures(), paused=bool(format_problem()),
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
    """Host of the hub queue: hub from machines.py in the config dir; without a hub (a relay site's bundle) this host."""
    M = cfg.mtab()
    try:
        return M.hub()
    except LookupError:
        return here()


def here():
    M = cfg.mtab()
    return os.environ.get("TASKQ_MACHINE") or M.whoami()  # TASKQ_MACHINE for tests only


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
    if not (have_queue() or here() == queue_host()):
        raise DiskError("cannot read the queue")
    try:
        s = local_status()
    except DiskError as e:
        raise DiskError(f"cannot read queue state: {e}") from e
    for row in s["tasks"]:
        row.pop("claim_token", None)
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
    if bad_lines():
        print(bad_lines(), file=sys.stderr)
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


@lru_cache(maxsize=4)
def _parser(alias):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    def route(name, handler, *, short=None, hub=False, **opts):
        shown, other = (short, name) if short and alias == short else (name, short)
        p = sub.add_parser(shown, aliases=[other] if other else [], **opts)
        p.set_defaults(invoke=handler, canonical=name, forwards=hub)
        return p

    p = route("next", cmd_next)
    p.add_argument("--worker", required=True)
    p.add_argument("--free-slots", type=int, default=1)
    p.add_argument("--patience-until", type=float, default=0)
    p.add_argument("--exclude", nargs="*", default=[])
    p.add_argument("--envs", required=True, help="envs available on this machine, comma separated (machines.py in the config dir)")
    p.add_argument("--device", default="gpu", choices=["gpu", "cpu"], help="claim only tasks whose spec has this device")
    p.add_argument("--cpus", type=int, help="CPUs this worker gives each task; tasks with a larger res.cpus are not claimed (no check when omitted)")
    p.add_argument("--mem-mb", type=int, help="memory per task (MB); tasks with a larger res.mem are not claimed")
    p.add_argument("--gpu-mem", type=float, help="GPU memory (GB); tasks with a larger res.gpu_mem are not claimed")
    p.add_argument("--log-tag", help="job name in the part log (run_task.sh TASK_JOBTAG), given when it differs from --worker; recorded as log in the claim")
    tok = "third line printed by next; when given, touch only this round's claim"
    for name, handler in (("beat", cmd_beat), ("release", cmd_release), ("missing", cmd_missing), ("take", cmd_take)):
        p = route(name, handler, hub=name == "take")
        p.add_argument("--worker", required=True)
        p.add_argument("--token", help=tok)
        if name in ("beat", "release"):
            p.add_argument("keys", nargs="+")
        else:
            p.add_argument("key")
    route("launch-check", cmd_launch_check).add_argument("key")
    sub.choices["beat"].add_argument("--idle-since", type=float, help=argparse.SUPPRESS)
    sub.choices["beat"].add_argument("--strict", action="store_true", help=f"some claims are no longer ours: print those keys and exit {LOST}")
    p = sub.choices["release"]
    p.add_argument("--lock-wait", type=float, help="wait at most this many seconds for the lock (default same as other commands; workers use a short one when stopped)")
    p.add_argument("--failed")
    p.add_argument("--skip", help="this machine cannot run it and will not claim it again (recorded in skips/, not a failure)")
    sub.choices["missing"].add_argument("--why", default="")
    for name in ("input-ok", "forget", "resume", "stop"):
        route(name, cmd_stop if name == "stop" else cmd_clear_mark, hub=name in ("resume", "stop")).add_argument("keys", nargs="+")
    sub.choices["stop"].add_argument("--why", default="")
    p = route("retry", cmd_retry, description="let failed or skipped tasks run again: clear their skips and failure record here (the hub's next pass clears it on the executor holding them)")
    p.add_argument("keys", nargs="*")
    submit = alias == "submit"
    p = route("add", cmd_add, short="submit", hub=True)
    p.add_argument("-n", "--dry-run", action="store_true", help="validate and show which tasks would be added without changing the queue")
    p.add_argument("--nice", type=int, help="nice; with --exp, use the table's nice when omitted")
    p.add_argument("--exp", required=submit)
    p.add_argument("--only", action="append", default=[], metavar="PARAM=VALUE[,VALUE...]")
    if submit:
        p.add_argument("file", nargs="?", metavar="workflow.json")
        p.set_defaults(spec_stdin=False, update_only=False)
    else:
        p.add_argument("--recipe")
        p.add_argument("--spec-stdin", action="store_true", help="read resolved specs from stdin (one or a list, the format of spec.py resolve; used by the hub's relay to send tasks)")
        p.add_argument("--update-only", action="store_true", help="only replace existing specs, do not add new ones (relay.py resend)")
        p.add_argument("args", nargs="*", help="--recipe k=v params")
    p = route("set", cmd_set, hub=True)
    p.add_argument("key")
    p.add_argument("kv", nargs="+")
    p = route("set-nice", cmd_set_nice, short="nice", hub=True)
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
    ap, sub = _parser(argv[0] if argv and argv[0] in ("submit", "nice", "rm") else None)
    submit = argv[:1] == ["submit"]
    a, extra = ap.parse_known_args(argv)  # parse first: --help and usage errors never touch the queue
    if extra:  # usage lists only this subcommand's arguments
        sub.choices[a.cmd].error(f"unrecognized arguments: {' '.join(extra)}")
    if a.invoke is cmd_add and (usage := add_usage(a)):
        return _err(usage, 2)
    if submit and a.file:
        active = cfg.workflow_file()
        if not active or os.path.realpath(a.file) != os.path.realpath(active):
            return _err("submit --exp requires the installed workflow.json so queued tasks can resolve it later", 2)
    if a.canonical in proto.HUB_EDITS and not os.environ.get("TASKQ_DIR") and cfg.refuse_in_task(a.cmd, TQ):
        return X["no_queue"]
    if a.forwards and (submit or not have_queue()) and off_hub(a.cmd):
        return X["no_queue"]
    return a.invoke(a)



if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

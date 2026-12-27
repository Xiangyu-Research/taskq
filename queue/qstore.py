"""Where one task queue keeps its records (taskq.py reads and judges them the same way in both):

  FileStore: a queue dir (proto.QUEUE): every executor and a queue named by TASKQ_DIR.
  DbStore:   the hub database's queue tables (db.py): the hub queue.

Only file queues encode task keys as filenames. The database uses original keys.
Only the hub queue has a master switch: the "queue" row in the switch
table (off when its value is "off"); a file queue is always on.
"""
import glob
import json
import os
import shutil
import threading
import time
from contextlib import contextmanager, nullcontext
from types import SimpleNamespace

import frozen
import proto
from common import atomic_write, write_json

Q = proto.QUEUE
safe = proto.safe
COLS = ("key", "ord", "nice", "params", "spec", "added")


def collisions(keys, have):
    """Task keys must remain distinct when encoded for executor files."""
    seen, bad = {}, {}
    requested = set(keys)
    for k in [*have, *keys]:
        name = safe(k)
        other = seen.setdefault(name, k)
        if other != k:
            for item in (k, other):
                if item in requested:
                    bad[item] = f"{k} and {other} both map to file name {name}"
    return bad


def parse_claim(raw):
    try:
        value = json.loads(raw) if raw is not None else None
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


ACTIVE_INTENT = "active"


def intent_rows(db=None, everything=False, key=None, kind=None, state=None, keys=None, bad=None):
    """Intent rows in id order; a row whose args cannot be read is skipped and appended to bad."""
    import db as D
    w, a = [], []
    for col, v in (("state", state or (None if everything else ACTIVE_INTENT)), ("key", key), ("kind", kind)):
        if v is not None:
            w.append(f"{col} = ?")
            a.append(v)
    if keys is not None:
        if not keys:
            return []
        w.append(f"key IN ({', '.join('?' * len(keys))})")
        a.extend(keys)
    out = []
    sql = f"SELECT {', '.join(proto.INTENT_FIELDS)} FROM intent{' WHERE ' + ' AND '.join(w) if w else ''} ORDER BY id"
    with D.reader(db) as conn:
        if conn is None:
            return []
        for r in conn.execute(sql, a):
            d = dict(zip(proto.INTENT_FIELDS, r))
            try:
                d["args"] = json.loads(d["args"] or "{}")
                if not isinstance(d["args"], dict):
                    raise ValueError("args is not an object")
            except ValueError as e:
                if bad is not None:
                    bad.append(dict(id=d["id"], kind=d["kind"], key=d["key"], error=str(e)))
                continue
            out.append(d)
    return out


def intent_current(store, it, hub, *, resuming=False):
    """One active operation still applies to this submission and owns any stop it made."""
    if not proto.same_submission(hub.get(it["key"]), it["args"].get("added")):
        return False
    if resuming or it["kind"] == "rm" or it["args"].get("stop"):
        return owns_stop(store, it)
    return True


def owns_stop(store, it):
    stamp = it["args"].get("stop")
    return bool(stamp) and store.get("stopped", it["key"], strict=True) == stamp


def moves(store, hub, *, resuming=False, bad=None):
    """Active move and directed move intents -> {key: dict(to=executor, restart=bool, direct=bool)} (refill.choose sends those keys
    only there; restart: ignore progress elsewhere; direct: the scheduler's own move)."""
    if not store.db:
        return {}
    key = next(iter(hub)) if hub and len(hub) == 1 else None
    moves = [it for it in intent_rows(store.conn(), key=key, bad=bad) if it["kind"] in ("move", "direct")]
    return {it["key"]: dict(to=it["args"]["to"], restart=bool(it["args"].get("restart")), direct=it["kind"] == "direct",
                            **({"prepared": proto.preparation(it["key"], it["args"]["left"])}
                               if it["kind"] == "direct" and it["args"].get("left") else {}))
            for it in moves if intent_current(store, it, hub, resuming=resuming)}


class Records:
    def check_keys(self, keys):
        """Under the queue lock, refuse ambiguous markers before any changes."""
        if self.db:
            have = self.keys()
        else:
            rows, bad = self.read_tasks()
            if bad:
                raise SystemExit("cannot verify task names: unreadable queue entries")
            have = [t["key"] for t in rows]
        return next(iter(collisions(keys, have).values()), None)

    def keep_lines(self, kind, key, keep):
        """Retain matching lines in one mark and report counts before and after."""
        with self.tx():
            body = self.get(kind, key)
            if body is None:
                return None
            lines = body.splitlines()
            kept = [ln for ln in lines if keep(ln)]
            if kept:
                self.put(kind, key, "".join(ln + "\n" for ln in kept))
            else:
                self.drop(kind, key)
            return len(lines), len(kept)

    def forget(self, key, kinds):
        """Drop one task's records and claim together under the queue lock."""
        with self.tx():
            for kind in kinds:
                self.drop(kind, key)
            self.claim_drop(key)


class FileStore(Records):
    name = staticmethod(safe)
    db = False
    tx = nullcontext  # file edits already hold the directory lock

    def __init__(self, d):
        self.d = d

    def path(self, *a):
        return os.path.join(self.d, *a)

    def where(self):
        return self.path(Q["tasks"])

    def exists(self):
        return os.path.exists(self.where())

    # ---- tasks ----
    def read_tasks(self, *, keys=None):
        """-> (tasks, unreadable lines [(line number, text)])."""
        path = self.where()
        out, bad = [], []
        if os.path.exists(path):
            for n, ln in enumerate(open(path, encoding="utf-8"), 1):
                if ln.startswith("#") or not ln.strip():
                    continue
                try:
                    t = json.loads(ln)
                    t["order"], t["nice"] = int(t["order"]), int(t["nice"])
                    t.setdefault("exp", None)
                    t.setdefault("params", {})
                    if keys is None or t["key"] in keys:
                        out.append(t)
                except (ValueError, KeyError, TypeError):
                    bad.append((n, ln.strip()))
        return out, bad

    def write_tasks(self, recs, *, guard=nullcontext):
        atomic_write(self.where(), "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in recs), mode=0o600, guard=guard)

    # ---- claims ----
    def _cd(self, key):
        return self.path(Q["claims"], safe(key))

    def claim(self, key):
        try:
            with open(os.path.join(self._cd(key), proto.CLAIM_INFO)) as f:
                return parse_claim(f.read())
        except (OSError, ValueError):
            return None

    def incomplete(self, key):
        """Only a confirmed absent info file can be reclaimed as a half-created directory."""
        d = self._cd(key)
        try:
            os.lstat(os.path.join(d, proto.CLAIM_INFO))
        except FileNotFoundError:
            try:
                return os.stat(d).st_mtime
            except FileNotFoundError:
                return None
        raise OSError(f"cannot read the claim for {key}")

    def no_claim(self, key):
        """True: certainly no claim; False: there is one, or the claims cannot be read."""
        try:
            return safe(key) not in os.listdir(self.path(Q["claims"]))
        except OSError:
            return False

    def claim_new(self, key, info):
        """Make the claim unless one exists -> made?"""
        d = self._cd(key)
        try:
            os.makedirs(os.path.dirname(d), mode=0o700, exist_ok=True)
            os.mkdir(d, mode=0o700)
        except FileExistsError:
            return False
        write_json(os.path.join(d, proto.CLAIM_INFO), info, indent=None, mode=0o600)
        return True

    def claim_clear(self, key):
        """Take away a stale claim -> done? (False: it could not be moved away; someone else may be on it)."""
        d = self._cd(key)
        gone = f"{d}.old{os.getpid()}"
        try:
            os.rename(d, gone)
        except OSError:
            return False
        shutil.rmtree(gone, ignore_errors=True)
        return True

    def claim_put(self, key, info):
        write_json(os.path.join(self._cd(key), proto.CLAIM_INFO), info, indent=None, mode=0o600)

    def claim_drop(self, key):
        d = self._cd(key)
        retired = f"{d}.released-{os.getpid()}-{os.urandom(4).hex()}"
        try:
            os.rename(d, retired)
        except FileNotFoundError:
            return
        # The lease is gone once renamed; cleaning its old files is best effort.
        shutil.rmtree(retired, ignore_errors=True)

    # ---- records ----
    def get(self, kind, key, *, strict=False):
        try:
            with open(self.path(Q[kind], safe(key)), encoding="utf-8") as f:
                return f.read()
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            if strict:
                raise
            return None

    def put(self, kind, key, text):
        os.makedirs(self.path(Q[kind]), mode=0o700, exist_ok=True)
        atomic_write(self.path(Q[kind], safe(key)), text, mode=0o600)

    def drop(self, kind, key):
        try:
            os.remove(self.path(Q[kind], safe(key)))
            return True
        except FileNotFoundError:
            return False

    def names(self, kind):
        try:
            return set(os.listdir(self.path(Q[kind])))
        except OSError:
            return set()

    def add_line(self, kind, key, line):
        os.makedirs(self.path(Q[kind]), mode=0o700, exist_ok=True)
        path = self.path(Q[kind], safe(key))
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o600), "a", encoding="utf-8") as f:
            current = os.fstat(f.fileno())
            if current.st_uid != os.getuid():
                raise PermissionError(f"{path}: queue record belongs to a different account")
            if current.st_mode & 0o077:
                os.fchmod(f.fileno(), current.st_mode & 0o600)
            f.write(line + "\n")

    def lines(self, kind, key=None):
        out = []
        for p in glob.glob(self.path(Q[kind], safe(key) if key else "*")):
            out += open(p, encoding="utf-8").read().splitlines()
        return out

    def enabled(self):
        return True


def claim_json(info):
    """Hub assignments persist only their site, token and start time."""
    if info.get("assigned"):
        info = {k: v for k, v in info.items() if k not in ("beat", "worker", "host")}
    return json.dumps(info, ensure_ascii=False)


class DbStore(Records):
    db = True

    @staticmethod
    def name(key):
        return key

    def __init__(self, path=None):
        import db as D
        self.p = path or D.path()
        self._local = threading.local()

    def conn(self, *, timeout=None):
        c = getattr(self._local, "c", None)
        if c is None:
            import db as D
            c = D.connect(create=True, p=self.p, **({"timeout": timeout} if timeout is not None else {}))
            if c is None:
                raise SystemExit(f"cannot open the hub database {self.p}")
            if timeout is not None:
                c.execute("PRAGMA busy_timeout=30000")
            self._local.c = c
        return c

    def q(self, sql, args=()):
        return self.conn().execute(sql, args)

    def tx(self):
        """One write transaction (db.tx: BEGIN IMMEDIATE ... COMMIT, ROLLBACK on error); inside one already, part of it."""
        import db as D
        return D.tx(self.conn())

    def where(self):
        return f"{self.p} (queue tables)"

    def exists(self):
        return os.path.exists(self.p)

    # ---- tasks ----
    def _select(self, columns, keys=None):
        sql = f"SELECT {columns} FROM task"
        if keys is None:
            return self.q(sql)
        return self.q(sql + " WHERE key IN (SELECT value FROM json_each(?))", (json.dumps(list(keys)),))

    def keys(self, keys=None):
        return {k for k, in self._select("key", keys)}

    def set_nice(self, keys, nice, dry_run=False):
        previous = {k: n for n, _, k in sorted(self._select("nice,ord,key", keys))}
        if not dry_run:
            self.conn().executemany("UPDATE task SET nice=? WHERE key=?", ((nice, k) for k, n in previous.items() if n != nice))
        return previous

    def remove_tasks(self, keys):
        self.conn().executemany("DELETE FROM task WHERE key=?", ((k,) for k in keys))

    def read_snapshot(self):
        import db
        return db.snapshot(self.conn())

    def read_tasks(self, *, keys=None, snapshot=False):
        """Only status readers share nested definitions. Reuse exactly matching SQLite rows from the last scan."""
        previous = getattr(self._local, "definitions", {}) if snapshot else {}
        out, current = [], {}
        for row in self._select(",".join(COLS), keys):
            t = previous.get(row)
            if t is None:
                key, o, n, params, spec, added = row
                t = dict(order=o, nice=n, key=key, exp=None, recipe=proto.WS_RECIPE, params=json.loads(params), added=added)
                if spec is not None:
                    t["spec"] = frozen.unpack_task(t, json.loads(spec))
            if snapshot and "spec" in t:
                current[row] = t
                t = t.copy()
            out.append(t)
        if snapshot:
            self._local.definitions = current
        return out, []

    @staticmethod
    def task_row(r):
        if r.get("exp") is not None or r.get("recipe", proto.WS_RECIPE) != proto.WS_RECIPE:
            raise ValueError("only workspace tasks are supported")
        return (r["key"], int(r["order"]), int(r["nice"]),
                json.dumps(r.get("params"), ensure_ascii=False, sort_keys=True),
                frozen.task_json(r) if r.get("spec") else None, r.get("added"))

    def put_tasks(self, recs):
        self.conn().executemany(f"INSERT INTO task({','.join(COLS)}) VALUES({','.join('?' * len(COLS))})",
                                map(self.task_row, recs))

    @contextmanager
    def status_reads(self):
        """Read one consistent queue snapshot. End the read transaction before checking disk or calling the store."""
        with self.read_snapshot():
            tasks, _ = self.read_tasks(snapshot=True)
            claims = {key: (info, t) for key, info, t in self.q("SELECT key, info, t FROM claim")}
            marks = {}
            for kind, key, body in self.q("SELECT kind, key, body FROM mark"):
                marks.setdefault(kind, {})[key] = body
        old = getattr(self._local, "status", None)
        self._local.status = SimpleNamespace(claims=claims, marks=marks)
        try:
            yield sorted(tasks, key=lambda t: (t["nice"], t["order"], t["key"]))
        finally:
            self._local.status = old

    # ---- claims ----
    def _lease(self, key):
        """Read the same claim row in one live query or the pinned queue snapshot."""
        view = getattr(self._local, "status", None)
        return (view.claims.get(key) if view else self.q("SELECT info,t FROM claim WHERE key=?", (key,)).fetchone()) or (None, None)

    def claim(self, key):
        return parse_claim(self._lease(key)[0])

    def incomplete(self, key):
        raw, at = self._lease(key)
        if raw is not None:
            raise OSError(f"cannot read the claim for {key}")
        return at

    def no_claim(self, key):
        return self.q("SELECT 1 FROM claim WHERE key=?", (key,)).fetchone() is None

    def claim_new(self, key, info):
        return self.q("INSERT OR IGNORE INTO claim(key, info, t) VALUES(?,?,?)",
                      (key, claim_json(info), time.time())).rowcount == 1

    def claim_clear(self, key):
        return self.q("DELETE FROM claim WHERE key=?", (key,)).rowcount > 0

    def claim_put(self, key, info):
        self.q("INSERT INTO claim(key, info, t) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET info=excluded.info",
               (key, claim_json(info), time.time()))

    def claim_drop(self, key):
        self.claim_clear(key)

    # ---- records ----
    def get(self, kind, key, *, strict=False):
        view = getattr(self._local, "status", None)
        if view:
            return view.marks.get(kind, {}).get(key)
        r = self.q("SELECT body FROM mark WHERE kind=? AND key=?", (kind, key)).fetchone()
        return r[0] if r else None

    def put(self, kind, key, text):
        self.q("INSERT OR REPLACE INTO mark(kind, key, body) VALUES(?,?,?)", (kind, key, text))

    def drop(self, kind, key):
        return self.q("DELETE FROM mark WHERE kind=? AND key=?", (kind, key)).rowcount > 0

    def names(self, kind):
        view = getattr(self._local, "status", None)
        if view:
            return set(view.marks.get(kind, {}))
        return {r[0] for r in self.q("SELECT key FROM mark WHERE kind=?", (kind,))}

    def add_line(self, kind, key, line):
        self.q("INSERT INTO mark(kind, key, body) VALUES(?,?,?) ON CONFLICT(kind, key) DO UPDATE SET body=body || excluded.body",
               (kind, key, line + "\n"))

    def lines(self, kind, key=None):
        if key:
            return (self.get(kind, key) or "").splitlines()
        view = getattr(self._local, "status", None)
        bodies = view.marks.get(kind, {}).values() if view else (
            body for body, in self.q("SELECT body FROM mark WHERE kind=? ORDER BY key", (kind,)))
        return [line for body in bodies for line in body.splitlines()]

    def enabled(self):
        import switches
        try:
            return self.exists() and switches.queue_off(self.conn()) is None
        except Exception:  # noqa: BLE001
            # A positive status requires a readable, current set of Hub controls.
            return False


def hub_db():
    """The hub queue's DbStore when this process works on the hub queue (no TASKQ_DIR, no executor root, a core with the hub
    database code: an executor's bundle has no db.py); otherwise None (the queue dir). TASKQ_QSTORE=db / files forces either (tests)."""
    force = os.environ.get("TASKQ_QSTORE")
    if force:
        return DbStore() if force == "db" else None
    if os.environ.get("TASKQ_DIR") or os.environ.get("TASKQ_ROOT"):
        return None
    try:
        import db  # noqa: F401
    except ImportError:
        return None
    return DbStore()

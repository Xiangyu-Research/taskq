"""Where one task queue keeps its records (taskq.py reads and judges them the same way in both):

  FileStore: a queue dir (proto.QUEUE): every executor and a queue named by TASKQ_DIR.
  DbStore:   the hub database's queue tables (db.py): the hub queue.

Both keep the same records under the same names (proto.safe(key)): a record file there is a row here, its text the row's
body, so a record reads the same whichever store holds it. Only the hub queue has a master switch: the "queue" row in the switch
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
COLS = ("key", "ord", "nice", "exp", "recipe", "params", "spec", "added")


def collisions(keys, have):
    """Raw task identities must remain distinct in the legacy marker namespace."""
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


class Records:
    def check_keys(self, keys):
        """Under the queue lock, refuse ambiguous markers before any changes."""
        if self.db:
            have = [row[0] for row in self.select("key")]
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
            if self.db:
                self.drop("deferred_spec", key)
            self.claim_drop(key)


class FileStore(Records):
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

    def claim_made(self, key):
        """When the claim was made (its dir), None when there is none."""
        try:
            return os.stat(self._cd(key)).st_mtime
        except OSError:
            return None

    def no_claim(self, key):
        """True: certainly no claim; False: there is one, or the claims cannot be read."""
        try:
            return safe(key) not in os.listdir(self.path(Q["claims"]))
        except OSError:
            return False

    def claim_names(self):
        d = self.path(Q["claims"])
        return set(os.listdir(d)) if os.path.isdir(d) else set()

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
    """On the hub a take names the same executor three times. Keep distinct job and host names intact."""
    if info.get("assigned") and info["assigned"] == info.get("worker") == info.get("host"):
        info = {k: v for k, v in info.items() if k not in ("worker", "host")}
    return json.dumps(info, ensure_ascii=False)


class DbStore(Records):
    db = True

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
    def select(self, columns, keys=None):
        sql = f"SELECT {columns} FROM task"
        if keys is None:
            return self.q(sql)
        return self.q(sql + " WHERE key IN (SELECT value FROM json_each(?))", (json.dumps(list(keys)),))

    @contextmanager
    def read_snapshot(self):
        c = self.conn()
        outer = not c.in_transaction
        if outer:
            c.execute("BEGIN")
        try:
            yield
        finally:
            if outer:
                c.rollback()

    def read_tasks(self, *, keys=None, snapshot=False):
        with self.read_snapshot():
            return self._read_tasks(keys=keys, snapshot=snapshot)

    def _read_tasks(self, *, keys=None, snapshot=False):
        """Only status readers share nested definitions. Reuse exactly matching SQLite rows from the last scan."""
        previous = getattr(self._local, "definitions", {}) if snapshot else {}
        out, missing, current = [], [], {}
        for row in self.select(",".join(COLS), keys):
            t = previous.get(row)
            if t is None:
                key, o, n, exp, recipe, params, spec, added = row
                t = dict(order=o, nice=n, key=key, exp=exp, recipe=recipe, params=json.loads(params), added=added)
                if spec is not None:
                    t["spec"] = frozen.unpack_task(t, json.loads(spec))
                else:
                    missing.append(t)
            if snapshot and "spec" in t:
                current[row] = t
                t = t.copy()
            out.append(t)
        if snapshot:
            self._local.definitions = current
        if missing:
            deferred = dict(self.q("SELECT name,body FROM mark WHERE kind='deferred_spec' AND name IN (SELECT value FROM json_each(?))",
                                   (json.dumps([safe(t["key"]) for t in missing]),)))
            for t in missing:
                if raw := deferred.get(safe(t["key"])):
                    t["resolved"] = json.loads(raw)
        return out, []

    @staticmethod
    def task_row(r):
        return (r["key"], int(r["order"]), int(r["nice"]), r.get("exp"), r.get("recipe"),
                json.dumps(r.get("params"), ensure_ascii=False, sort_keys=True),
                frozen.task_json(r) if r.get("spec") else None, r.get("added"))

    def put_tasks(self, recs):
        self.conn().executemany(f"INSERT OR REPLACE INTO task({','.join(COLS)}) VALUES({','.join('?' * len(COLS))})",
                                map(self.task_row, recs))

    def write_tasks(self, recs):
        """Replace the entire queue, reserved for imports and tests. Edits write only affected keys."""
        with self.tx() as c:
            gone = {k for k, in self.select("key")} - {r["key"] for r in recs}
            c.executemany("DELETE FROM task WHERE key=?", [(k,) for k in gone])
            self.put_tasks(recs)

    @contextmanager
    def status_reads(self):
        """Read one consistent queue snapshot. End the read transaction before checking disk or calling the store."""
        with self.read_snapshot():
            tasks, _ = self.read_tasks(snapshot=True)
            claims = {name: (info, t) for name, info, t in self.q("SELECT name, info, t FROM claim")}
            marks = {}
            for kind, name, body in self.q("SELECT kind, name, body FROM mark"):
                marks.setdefault(kind, {})[name] = body
        old = getattr(self._local, "status", None)
        self._local.status = SimpleNamespace(claims=claims, marks=marks)
        try:
            yield sorted(tasks, key=lambda t: (t["nice"], t["order"]))
        finally:
            self._local.status = old

    # ---- claims ----
    def _lease(self, key):
        """Read the same claim row in one live query or the pinned queue snapshot."""
        name = safe(key)
        view = getattr(self._local, "status", None)
        return (view.claims.get(name) if view else self.q("SELECT info,t FROM claim WHERE name=?", (name,)).fetchone()) or (None, None)

    def claim(self, key):
        raw, _ = self._lease(key)
        info = parse_claim(raw)
        if info and info.get("assigned") and "worker" not in info and "host" not in info:
            info["worker"] = info["host"] = info["assigned"]
        return info

    def incomplete(self, key):
        raw, at = self._lease(key)
        if raw is not None:
            raise OSError(f"cannot read the claim for {key}")
        return at

    def claim_made(self, key):
        return self._lease(key)[1]

    def no_claim(self, key):
        return self.q("SELECT 1 FROM claim WHERE name=?", (safe(key),)).fetchone() is None

    def claim_names(self):
        return {r[0] for r in self.q("SELECT name FROM claim")}

    def claim_new(self, key, info):
        return self.q("INSERT OR IGNORE INTO claim(name, info, t) VALUES(?,?,?)",
                      (safe(key), claim_json(info), time.time())).rowcount == 1

    def claim_clear(self, key):
        with self.tx():
            if not self.q("DELETE FROM claim WHERE name=?", (safe(key),)).rowcount:
                return False
            body = self.get("deferred_spec", key)
            if body:
                row = self.q("SELECT exp, recipe, params FROM task WHERE key=? AND spec IS NULL", (key,)).fetchone()
                if row:
                    t = dict(key=key, exp=row[0], recipe=row[1], params=json.loads(row[2]), spec=json.loads(body))
                    self.q("UPDATE task SET spec=? WHERE key=?", (frozen.task_json(t), key))
                self.drop("deferred_spec", key)
            return True

    def claim_put(self, key, info):
        self.q("INSERT INTO claim(name, info, t) VALUES(?,?,?) ON CONFLICT(name) DO UPDATE SET info=excluded.info",
               (safe(key), claim_json(info), time.time()))

    def claim_drop(self, key):
        self.claim_clear(key)

    # ---- records ----
    def get(self, kind, key):
        view = getattr(self._local, "status", None)
        if view:
            return view.marks.get(kind, {}).get(safe(key))
        r = self.q("SELECT body FROM mark WHERE kind=? AND name=?", (kind, safe(key))).fetchone()
        return r[0] if r else None

    def put(self, kind, key, text):
        self.q("INSERT OR REPLACE INTO mark(kind, name, body) VALUES(?,?,?)", (kind, safe(key), text))

    def drop(self, kind, key):
        return self.q("DELETE FROM mark WHERE kind=? AND name=?", (kind, safe(key))).rowcount > 0

    def names(self, kind):
        view = getattr(self._local, "status", None)
        if view:
            return set(view.marks.get(kind, {}))
        return {r[0] for r in self.q("SELECT name FROM mark WHERE kind=?", (kind,))}

    def add_line(self, kind, key, line):
        self.q("INSERT INTO mark(kind, name, body) VALUES(?,?,?) ON CONFLICT(kind, name) DO UPDATE SET body=body || excluded.body",
               (kind, safe(key), line + "\n"))

    def lines(self, kind, key=None):
        if key:
            return (self.get(kind, key) or "").splitlines()
        view = getattr(self._local, "status", None)
        bodies = view.marks.get(kind, {}).values() if view else (
            body for body, in self.q("SELECT body FROM mark WHERE kind=? ORDER BY name", (kind,)))
        return [line for body in bodies for line in body.splitlines()]

    def enabled(self):
        import switches
        try:
            return not any(r["name"] == "queue" and r["target"] == "" and r["value"] == "off" and switches.live(r)
                           for r in switches.fresh_rows())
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

"""Hub database (proto.DB under the state dir): event log, problems, progress snapshots, results on the
store, and the hub's bookkeeping (hubstate.py: what relay read from each executor, relay's placement records).

Only exists on the hub. Only create=True calls (a real pass, `taskq self migrate --apply`) create it; other calls open an existing file only and return None, so executor bundles never create it. Not used on network filesystems (SQLite locking is unreliable there). A database newer than this code opens read-only; an older one is refused (None, or RuntimeError when creating) until `taskq self migrate --apply` upgrades it (migrate.DB_STEPS). Under TASKQ_DRY (read-only commands, taskq plan) a missing or older one is made or upgraded in a private temp dir, never in place (dry_path).
"""
import atexit
from contextlib import suppress
from pathlib import Path
from functools import lru_cache
import json
import os
import shutil
import sqlite3
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import frozen  # noqa: E402
import proto  # noqa: E402

NETFS = ("nfs", "nfs4", "lustre", "beegfs", "cifs", "smb3", "smbfs", "gpfs", "fuse.sshfs", "9p", "ceph", "glusterfs")
SCHEMA = """
CREATE TABLE log(id INTEGER PRIMARY KEY, t REAL NOT NULL, source TEXT NOT NULL, kind TEXT, level TEXT, key TEXT, site TEXT,
                 msg TEXT NOT NULL, data TEXT, uid TEXT UNIQUE);
CREATE INDEX log_t ON log(t);
CREATE INDEX log_key ON log(key, t);
CREATE INDEX log_source ON log(source, t);
CREATE TABLE problem(id TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE progress(t REAL NOT NULL, key TEXT NOT NULL, state TEXT, progress REAL, site TEXT, data TEXT, PRIMARY KEY(key, t));
CREATE INDEX progress_t ON progress(t);
CREATE TABLE stored(key TEXT PRIMARY KEY);
CREATE TABLE site(name TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE placed(site TEXT NOT NULL, key TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(site, key));
CREATE TABLE linkset(id TEXT PRIMARY KEY, links TEXT NOT NULL);
CREATE TABLE relay(name TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE task(key TEXT PRIMARY KEY, ord INTEGER NOT NULL, nice INTEGER NOT NULL, exp TEXT, recipe TEXT, params TEXT NOT NULL,
                  spec TEXT, added REAL);
CREATE TABLE claim(name TEXT PRIMARY KEY, info TEXT, t REAL NOT NULL);
CREATE TABLE mark(kind TEXT NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(kind, name));
CREATE TABLE switch(name TEXT NOT NULL, target TEXT NOT NULL, value TEXT NOT NULL, t REAL NOT NULL, until REAL, why TEXT, by TEXT,
                    PRIMARY KEY(name, target));
CREATE TABLE intent(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, key TEXT, args TEXT NOT NULL, state TEXT NOT NULL, t REAL NOT NULL,
                    deadline REAL, note TEXT, by TEXT);
CREATE INDEX intent_state ON intent(state);
"""
VERSION = 11


def path():
    return cfg.db_path()


def fstype(p):
    """Filesystem type of p's mount point (longest mount point prefix in /proc/self/mounts); unknown -> ""."""
    p = os.path.realpath(p)
    best, kind = "", ""
    try:
        for ln in open("/proc/self/mounts"):
            f = ln.split()
            if len(f) < 3:
                continue
            mp = f[1].replace("\\040", " ")
            if (p == mp or p.startswith(mp.rstrip("/") + "/")) and len(mp) >= len(best):
                best, kind = mp, f[2]
    except OSError:
        pass
    return kind


def on_netfs(p):
    t = fstype(p)
    return t in NETFS or t.startswith("nfs")


_DRY = {}


def dry_path(p):
    """Read-only commands and dry passes change nothing, not even the schema: no database yet (or an empty one) -> a private
    one in a temp dir; one in an older schema -> a private copy upgraded there (migrate.DB_STEPS; p itself when that fails); made once per process, removed
    at exit, passed to child processes through TASKQ_DB; otherwise p itself."""
    if p in _DRY:
        return _DRY[p]
    q = p
    if not on_netfs(os.path.dirname(p) or "."):
        v = schema_version(p) if os.path.exists(p) else None
        if not v or v < VERSION:
            d = tempfile.mkdtemp(prefix="taskq-dry-")
            atexit.register(shutil.rmtree, d, True)
            q = os.path.join(d, os.path.basename(p))
            if v and not _upgraded_copy(p, q, v):
                q = p
    if q != p and os.path.abspath(p) == os.path.abspath(path()):
        os.environ["TASKQ_DB"] = q
    _DRY[p] = _DRY[q] = q
    return q


def _upgraded_copy(p, q, v):
    import migrate
    if v < migrate.MIN_SCHEMA:
        return False
    src = sqlite3.connect(Path(p).absolute().as_uri() + "?mode=ro", uri=True, timeout=30)
    dst = sqlite3.connect(q, isolation_level=None)
    try:
        src.backup(dst)
        migrate.upgrade_db(dst, lambda x: None)
        return True
    except sqlite3.Error:
        return False
    finally:
        src.close()
        dst.close()


def connect(create=False, ro=False, p=None, timeout=30):
    """-> sqlite3 connection (autocommit; use tx() to write); None when the database is absent (and create is False) or on a network filesystem.
    create=True creates it and applies pending migrations (in a private copy under TASKQ_DRY: dry_path)."""
    p = p or path()
    if os.environ.get("TASKQ_DRY"):
        p = dry_path(p)
    d = os.path.dirname(p) or "."
    if not os.path.exists(p):
        if not create or ro:
            return None
        os.makedirs(d, exist_ok=True)
    if on_netfs(d):
        return None
    if ro:
        db = sqlite3.connect(Path(p).absolute().as_uri() + "?mode=ro", uri=True, timeout=timeout, isolation_level=None)
    else:
        db = sqlite3.connect(p, timeout=timeout, isolation_level=None)
    db.execute(f"PRAGMA busy_timeout={max(0, int(1000 * timeout))}")
    v = user_version(db)
    if v > VERSION and not ro:
        db.close()
        return connect(ro=True, p=p, timeout=timeout)
    if v < VERSION:
        if not create or ro:
            db.close()
            return None
        try:
            migrate(db)
        except BaseException:
            db.close()
            raise
    if not ro:
        try:
            db.execute("PRAGMA journal_mode=WAL")
        except BaseException:
            db.close()
            raise
    return db


def connect_write(p=None):
    """connect(create=True) when the connection can write -> it; else None (a read-only one is closed)."""
    db = connect(create=True, p=p)
    if db is not None and not writable(db):
        db.close()
        return None
    return db


def user_version(db):
    return db.execute("PRAGMA user_version").fetchone()[0]


def schema_version(p):
    """The schema of the existing database file p, read through a read-only connection, whatever its version."""
    c = sqlite3.connect(Path(p).absolute().as_uri() + "?mode=ro", uri=True, timeout=30, isolation_level=None)
    try:
        return user_version(c)
    finally:
        c.close()


def behind(p=None):
    """The database is in a schema older than this code's -> what to tell the user; else None."""
    p = p or path()
    if not os.path.exists(p) or on_netfs(os.path.dirname(p) or "."):
        return None
    v = schema_version(p)
    if 0 < v < VERSION:
        return (f"the hub database {p} is at schema {v}, this taskq needs schema {VERSION}: run `taskq self migrate` on the hub "
                "(it lists the steps; --apply runs them)")
    return None


def migrate(db):
    """Fresh database -> SCHEMA; an older schema -> RuntimeError (nothing changed)."""
    with tx(db):
        cur = user_version(db)
        if cur == VERSION:
            return
        if cur or db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
            raise RuntimeError(f"hub database at schema {cur}, older than this taskq's {VERSION} "
                               "(taskq self migrate lists how to upgrade it)")
        for stmt in SCHEMA.split(";"):
            if stmt.strip():
                db.execute(stmt)
        db.execute(f"PRAGMA user_version={VERSION}")


class tx:
    """with tx(db): ... -> BEGIN IMMEDIATE ... COMMIT (ROLLBACK on error). Inside a transaction already (a hub queue edit,
    qstore.DbStore.tx): part of it, committed or rolled back with it."""

    def __init__(self, db):
        self.db = db
        self.outer = False

    def __enter__(self):
        if not self.db.in_transaction:
            self.db.execute("BEGIN IMMEDIATE")
            self.outer = True
        return self.db

    def __exit__(self, et, e, tb):
        if self.outer:
            if et:
                if self.db.in_transaction:
                    with suppress(sqlite3.Error):
                        self.db.execute("ROLLBACK")
            else:
                try:
                    self.db.execute("COMMIT")
                except sqlite3.Error:
                    if self.db.in_transaction:
                        with suppress(sqlite3.Error):
                            self.db.execute("ROLLBACK")
                    raise
        return False


def writable(db):
    """Read-only connection (mode=ro, or a database newer than this code) -> False."""
    nested = db.in_transaction
    started = False
    try:
        # Start as a writer rather than race to upgrade a read snapshot when
        # concurrent writers are active. Inside a transaction, only unwind ours.
        db.execute("SAVEPOINT taskq_writable" if nested else "BEGIN IMMEDIATE")
        started = True
        db.execute(f"PRAGMA user_version={user_version(db)}")
        return True
    except sqlite3.OperationalError:
        return False
    finally:
        if started and db.in_transaction:
            if nested:
                db.execute("ROLLBACK TO taskq_writable")
                db.execute("RELEASE taskq_writable")
            else:
                db.execute("ROLLBACK")


@lru_cache(maxsize=1)
def _plan(text):
    """Share only read-only experiment plans. Exact bytes invalidate on another writer or transaction rollback."""
    return frozen.unpack_plan(json.loads(text))


def get_meta(db, k, default=None, *, readonly=False):
    if db is None:
        return default
    r = db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    if not r:
        return default
    if readonly and k == frozen.PLAN and r[0] != "null":
        return _plan(r[0])
    value = json.loads(r[0])
    return frozen.unpack_plan(value) if frozen.is_plan(k) and value is not None else value


def compact(db):
    """VACUUM when most of the file is free pages (left by dropped tables or deleted rows; SQLite does not shrink the file by
    itself) -> bytes given back (0 when not needed)."""
    pages, free, size = (db.execute(f"PRAGMA {x}").fetchone()[0] for x in ("page_count", "freelist_count", "page_size"))
    share, least = proto.DB_COMPACT
    if not pages or free < pages * share or free * size < least:
        return 0
    db.execute("VACUUM")
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")  # in WAL mode the file shrinks only once the log is written back
    return (pages - db.execute("PRAGMA page_count").fetchone()[0]) * size


def set_meta(db, k, v):
    if frozen.is_plan(k) and v is not None:
        v = frozen.pack_plan(v)
    db.execute("INSERT INTO meta(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, json.dumps(v, ensure_ascii=False, separators=(",", ":"))))


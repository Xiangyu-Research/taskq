"""Hub bookkeeping kept in the hub database (db.py), each piece with one writer:

    sites      what relay last read from each executor (relay.write_status, one row per executor); taskq status, taskq
               status --all --json, bundle pruning and refill read it
    relay      relay's placement records per executor and task, input file lists and the rest of relay's bookkeeping
               (relay_store.update_state; relay and relay_transfer change it through there)

and poke, the hub loop's one input outside the database (a wake file for taskq hub run).

Only on the hub. Writers create or migrate the database (connect(create=True)) and raise when it cannot be used (network
file system, newer schema); readers return empty values when it is absent.
"""
from contextlib import closing, contextmanager, nullcontext
import json
import os
import sys
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import db as D  # noqa: E402

_TX = threading.local()  # the connection of the update_relay running in this thread (put_files writes through it)


# ---------------- the hub loop ----------------
def poke(kind, words=""):
    """Ask taskq hub run for a pass: kind cmd (a command changed the queue; words: the command) or poke (taskq hub poke); or for
    its git step now: kind git (hubloop.reach) -> the wake file's name. A hub job writes its own when it ends (jobs.py, kind job)."""
    import secrets
    import cfg
    import proto
    d = cfg.state(proto.WAKE)
    os.makedirs(d, exist_ok=True)
    name = ".".join(x for x in (kind, "-".join(str(words).split()), secrets.token_hex(4)) if x)
    with open(os.path.join(d, name), "w"):
        pass
    return name


def _dump(v):
    """Key order kept as written (what is built from a record, such as the specs sent to executors, stays byte for byte the same)."""
    return json.dumps(v, ensure_ascii=False, separators=(",", ":"))


@contextmanager
def _db(write=False):
    """One connection per operation. A callback's file lists belong to its placement transaction."""
    db = getattr(_TX, "db", None)
    if db is not None:
        yield db
        return
    db = D.connect_write() if write else D.connect(ro=True)
    if db is None:
        if write:
            raise RuntimeError(f"cannot write the hub database {D.path()} (on a network file system, or created by a newer taskq)")
        yield None
        return
    with closing(db):
        if not write:
            db.execute("BEGIN")  # placement and relay rows must describe the same snapshot
            yield db
            return
        with D.tx(db):
            _TX.db = db
            try:
                yield db
            finally:
                _TX.db = None


# ---------------- sites ----------------
def sites():
    """-> {executor: what relay last read there (time, label, tasks, seglogs, squeue, bundle, held)}."""
    with _db() as db:
        return {n: json.loads(b) for n, b in db.execute("SELECT name, body FROM site")} if db else {}


def view_sites():
    """Individual records for status displays, with unknown records kept separate.

    Scheduling readers keep using sites(); a failed display row must not become
    affirmative executor state.
    """
    records, errors = {}, {}
    with _db() as db:
        rows = db.execute("SELECT name, body FROM site") if db else ()
        for name, body in rows:
            try:
                records[name] = json.loads(body)
            except (ValueError, TypeError, UnicodeError, RecursionError):
                errors[name] = "site snapshot cannot be decoded"
    return site_views(records, errors)


def site_views(records, errors=None):
    """Validate view shapes without disrupting the valid sites in the same scan."""
    views, opened = {}, dict(errors or {})
    for name, r in records.items():
        at = r.get("time") if isinstance(r, dict) else None
        if not (type(at) in (int, float) and 0 < at < 100_000_000_000):
            opened[name] = "site snapshot time is missing or invalid"
            continue
        r = dict(r)
        tasks = r.get("tasks")
        if tasks is not None and (not isinstance(tasks, dict) or any(not isinstance(f, dict) for f in tasks.values())):
            opened[name] = "site task snapshot is unavailable"
            continue
        if (hold := r.get("held")) is not None and (not isinstance(hold, dict) or any(not isinstance(h, dict) for h in hold.values())):
            r["held"] = {}
            opened[name] = "site held-task details are unavailable"
        if (jobs := r.get("squeue")) is not None and (not isinstance(jobs, list) or any(
                not isinstance(j, (list, tuple)) or len(j) < 6 or not isinstance(j[2], str) or not j[2] for j in jobs)):
            r["squeue"] = None
            opened[name] = "site scheduler job counts are unavailable"
        if (logs := r.get("seglogs")) is not None and (not isinstance(logs, list) or any(
                not isinstance(x, dict) or not isinstance(x.get("name"), str) for x in logs)):
            r["seglogs"] = []
            opened.setdefault(name, "site part-log index is unavailable")
        views[name] = r
    return views, opened


def site_claim_views(views, errors):
    """Mark only unavailable task snapshots, not incomplete job/log extras."""
    return {**{n: {"unavailable": True} for n in errors if n not in views}, **views}


def nodes_restricted(name):
    """Remember a Slurm access denial across passes and bundle changes for this executor."""
    with _db() as db:
        row = db.execute("SELECT body FROM site WHERE name=?", (name,)).fetchone() if db else None
        return bool(row and (json.loads(row[0]).get("resources") or {}).get("nodes_restricted"))


def put_site(name, rec):
    with _db(write=True) as db:
        db.execute("INSERT INTO site(name, body) VALUES(?, ?) ON CONFLICT(name) DO UPDATE SET body=excluded.body", (name, _dump(rec)))


def put_placement(rec):
    """What the last pass's assignment decided (relay.run_all, not a dry run): dict(t, keys={key: why it was not sent}, by_site={key:
    [[executor, reason]]}, sites={executor: why it got nothing}); read by taskq show."""
    with _db(write=True) as db:
        D.set_meta(db, "placement", rec)


def placement():
    with _db() as db:
        return D.get_meta(db, "placement", {}) if db else {}


# ---------------- relay ----------------
def _relay(db, fields, before=None):
    """Read just the requested records. Most scheduling operations never need the large cold input list."""
    where = " WHERE name IN (" + ",".join("?" for _ in fields) + ")" if fields else ""
    st = {}
    for name, body in db.execute("SELECT name, body FROM relay" + where, fields):
        st[name] = json.loads(body)
        if before is not None:
            before["relay", name, ""] = body
    if not fields or "keys" in fields:
        st["keys"] = {}
        for site, key, b in db.execute("SELECT site, key, body FROM placed"):
            st["keys"].setdefault(site, {})[key] = json.loads(b)
            if before is not None:
                before["placed", site, key] = b
    return st


def _rows(st):
    rows = {("relay", n, ""): _dump(v) for n, v in st.items() if n != "keys"}
    rows.update({("placed", site, key): _dump(r) for site, recs in (st.get("keys") or {}).items() for key, r in recs.items()})
    return rows


def relay(*fields):
    """-> relay's bookkeeping as one dict: keys {executor: {task key: record}}, plus last_ok, cold, refused, bundle_since,
    bundle_for."""
    with _db() as db:
        return _relay(db, fields) if db else {}


def update_relay(fn, *fields, connection=None):
    """fn(state) edits relay() in place, in one transaction (other writers wait); only rows that changed are written -> what fn
    returned. File lists no record names stay until sweep_files (the daily upkeep pass)."""
    # A lease check can already hold the Hub's SQLite writer. Do not open a second writer.
    if connection is not None and not connection.in_transaction:
        raise RuntimeError("relay update requires an active queue transaction")
    with (nullcontext(connection) if connection is not None else _db(write=True)) as db:
        before = {}
        st = _relay(db, fields, before)
        out = fn(st)
        if fields and st.keys() - set(fields):
            raise ValueError("relay update changed a field it did not load")
        after = _rows(st)
        removed = before.keys() - after.keys()
        changed = {k: v for k, v in after.items() if before.get(k) != v}
        for table, cols in (("relay", ("name",)), ("placed", ("site", "key"))):
            args = lambda row: row[1:1 + len(cols)]  # noqa: E731  one key encoding for both edits
            where = " AND ".join(f"{c}=?" for c in cols)
            db.executemany(f"DELETE FROM {table} WHERE {where}", (args(row) for row in removed if row[0] == table))
            fields = ",".join(cols)
            bind = ",".join("?" for _ in range(len(cols) + 1))
            db.executemany(f"INSERT INTO {table}({fields},body) VALUES({bind}) ON CONFLICT({fields}) DO UPDATE SET body=excluded.body",
                           ((*args(row), value) for row, value in changed.items() if row[0] == table))
        return out


def sweep_files():
    """Remove the file lists no record names (the daily upkeep pass; it runs only once the state is in this code's format, so
    records written by older code are never read with this code's field names) -> how many were removed."""
    with _db(write=True) as db:
        return db.execute("""DELETE FROM linkset WHERE id NOT IN (
            SELECT json_extract(body, '$.files') AS file_id FROM placed WHERE file_id IS NOT NULL
        )""").rowcount


def put_files(i, rels):
    """Store input file list i in the transaction of the record naming it."""
    with _db(write=True) as db:
        db.execute("INSERT OR IGNORE INTO linkset(id, links) VALUES(?, ?)", (i, _dump(rels)))


def files(i):
    """Input file list i -> [relative path]; unknown -> []."""
    with _db() as db:
        r = db.execute("SELECT links FROM linkset WHERE id=?", (i,)).fetchone() if db else None
        return json.loads(r[0]) if r else []

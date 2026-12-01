"""Hub bookkeeping kept in the hub database (db.py), each piece with one writer:

    sites      what relay last read from each executor (relay.write_status, one row per executor); taskq status, taskq
               status --all --json, bundle pruning and refill read it
    relay      relay's placement records per executor and task, input file lists and the rest of relay's bookkeeping
               (relay_store.update_state; relay and relay_transfer change it through there)

and poke, the hub loop's one input outside the database (a wake file for taskq hub run).

Only on the hub. Writers create or migrate the database (connect(create=True)) and raise when it cannot be used (network
file system, newer schema); readers return empty values when it is absent.
"""
import json
import os
import sys
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import db as D  # noqa: E402

TABLES = ("site", "placed", "linkset", "relay")  # db.SCHEMA 4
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


def _read():
    db = D.connect()
    return db if db is not None and D.has(db, "placed") else (db.close() if db else None)


def _write():
    db = D.connect(create=True)
    if db is None or not D.has(db, "placed") or not D.writable(db):
        if db is not None:
            db.close()
        raise RuntimeError(f"cannot write the hub database {D.path()} (on a network file system, or created by a newer taskq)")
    return db


# ---------------- sites ----------------
def sites():
    """-> {executor: what relay last read there (time, label, tasks, seglogs, squeue, free, bundle, held, envs_ok)}."""
    db = _read()
    if db is None:
        return {}
    try:
        return {n: json.loads(b) for n, b in db.execute("SELECT name, body FROM site")}
    finally:
        db.close()


def put_site(name, rec):
    db = _write()
    try:
        with D.tx(db):
            db.execute("INSERT INTO site(name, body) VALUES(?, ?) ON CONFLICT(name) DO UPDATE SET body=excluded.body", (name, _dump(rec)))
    finally:
        db.close()


def put_placement(rec):
    """What the last pass's assignment decided (relay.run_all, not a dry run): dict(t, keys={key: why it was not sent}, by_site={key:
    [[executor, reason]]}, sites={executor: why it got nothing}); read by taskq show."""
    db = _write()
    try:
        with D.tx(db):
            D.set_meta(db, "placement", rec)
    finally:
        db.close()


def placement():
    db = _read()
    if db is None:
        return {}
    try:
        return D.get_meta(db, "placement") or {}
    finally:
        db.close()


# ---------------- relay ----------------
def _relay(db):
    st = {n: json.loads(b) for n, b in db.execute("SELECT name, body FROM relay")}
    keys = {}
    for site, key, b in db.execute("SELECT site, key, body FROM placed"):
        keys.setdefault(site, {})[key] = json.loads(b)
    st["keys"] = keys
    return st


def _rows(st):
    rows = {("relay", n, ""): _dump(v) for n, v in st.items() if n != "keys"}
    rows.update({("placed", site, key): _dump(r) for site, recs in (st.get("keys") or {}).items() for key, r in recs.items()})
    return rows


def relay():
    """-> relay's bookkeeping as one dict: keys {executor: {task key: record}}, plus last_ok, cold, refused, bundle_since,
    bundle_for."""
    db = _read()
    if db is None:
        return {}
    try:
        return _relay(db)
    finally:
        db.close()


def update_relay(fn):
    """fn(state) edits relay() in place, in one transaction (other writers wait); only rows that changed are written -> what fn
    returned. File lists no record names stay until sweep_files (the daily upkeep pass)."""
    db = _write()
    try:
        with D.tx(db):
            st = _relay(db)
            before = _rows(st)
            _TX.db = db
            try:
                out = fn(st)
            finally:
                _TX.db = None
            after = _rows(st)
            for t, a, b in before.keys() - after.keys():
                if t == "relay":
                    db.execute("DELETE FROM relay WHERE name=?", (a,))
                else:
                    db.execute("DELETE FROM placed WHERE site=? AND key=?", (a, b))
            for (t, a, b), v in after.items():
                if before.get((t, a, b)) == v:
                    continue
                if t == "relay":
                    db.execute("INSERT INTO relay(name, body) VALUES(?, ?) ON CONFLICT(name) DO UPDATE SET body=excluded.body", (a, v))
                else:
                    db.execute("INSERT INTO placed(site, key, body) VALUES(?, ?, ?) ON CONFLICT(site, key) DO UPDATE SET body=excluded.body",
                               (a, b, v))
        return out
    finally:
        db.close()


def sweep_files():
    """Remove the file lists no record names (the daily upkeep pass; it runs only once the state is in this code's format, so
    records written by older code are never read with this code's field names) -> how many were removed."""
    db = _write()
    try:
        with D.tx(db):
            st = _relay(db)
            used = {r.get("files") for recs in (st.get("keys") or {}).values() for r in recs.values()}
            gone = [i for (i,) in db.execute("SELECT id FROM linkset").fetchall() if i not in used]
            db.executemany("DELETE FROM linkset WHERE id=?", [(i,) for i in gone])
        return len(gone)
    finally:
        db.close()


def put_files(i, rels):
    """Store input file list i (inside update_relay's fn, through its transaction; elsewhere in one of its own)."""
    db = getattr(_TX, "db", None)
    if db is not None:
        db.execute("INSERT OR IGNORE INTO linkset(id, links) VALUES(?, ?)", (i, _dump(rels)))
        return
    db = _write()
    try:
        with D.tx(db):
            db.execute("INSERT OR IGNORE INTO linkset(id, links) VALUES(?, ?)", (i, _dump(rels)))
    finally:
        db.close()


def files(i):
    """Input file list i -> [relative path]; unknown -> []."""
    db = getattr(_TX, "db", None) or _read()
    if db is None:
        return []
    try:
        r = db.execute("SELECT links FROM linkset WHERE id=?", (i,)).fetchone()
        return json.loads(r[0]) if r else []
    finally:
        if db is not getattr(_TX, "db", None):
            db.close()

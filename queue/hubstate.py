"""Hub bookkeeping kept in the hub database (db.py), each piece with one writer:

    sites      what relay last read from each executor (relay.write_status, one row per executor); taskq status, taskq
               status --all --json, bundle pruning and refill read it
    relay      relay's placement records per executor and task, shared cache roots and the rest of relay's bookkeeping
               (relay_store.update_state; relay and relay_transfer change it through there)

and poke, the hub loop's one input outside the database (a wake file for taskq hub run).

Only on the hub. Writers create or migrate the database (connect(create=True)) and raise when it cannot be used (network
file system, newer schema); readers return empty values when it is absent.
"""
from contextlib import closing, contextmanager, nullcontext
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import db as D  # noqa: E402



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
    """One connection per operation."""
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
            yield db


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
    return site_views(*site_records())


def site_records():
    """-> ({executor: its stored record}, {executor: why its record cannot be decoded}): one read shared by a pass."""
    with _db() as db:
        return _site_records(db)


def _site_records(db):
    records, errors = {}, {}
    for name, body in db.execute("SELECT name, body FROM site") if db else ():
        try:
            records[name] = json.loads(body)
        except (ValueError, TypeError, UnicodeError, RecursionError):
            errors[name] = "site snapshot cannot be decoded"
    return records, errors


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
        if (stray := r.get("unmatched")) is not None:
            if isinstance(stray, list) and all(isinstance(k, str) for k in stray):
                r["unmatched"] = frozenset(stray)
            else:
                opened[name] = "site unmatched-copy index is unavailable"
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


def site(name):
    """What relay last read on one executor, or None."""
    with _db() as db:
        row = db.execute("SELECT body FROM site WHERE name=?", (name,)).fetchone() if db else None
    try:
        record = json.loads(row[0]) if row else None
        return record if isinstance(record, dict) else None
    except (ValueError, TypeError, RecursionError):
        return None


def nodes_restricted(name):
    """Remember a Slurm access denial across passes and bundle changes for this executor."""
    with _db() as db:
        row = db.execute("SELECT body FROM site WHERE name=?", (name,)).fetchone() if db else None
        return bool(row and (json.loads(row[0]).get("resources") or {}).get("nodes_restricted"))


def put_site(name, rec):
    with _db(write=True) as db:
        db.execute("INSERT INTO site(name, body) VALUES(?, ?) ON CONFLICT(name) DO UPDATE SET body=excluded.body", (name, _dump(rec)))


def _progress_ids(db):
    """Accepted placements in the current format (relay_flow.Copy) that still own the Hub claim. SQL selects the
    candidates and only the fields the judgment reads; inventories stay in SQLite."""
    from relay_flow import Copy, ProgressID
    if db is None:
        return {}
    ids = {}
    fields = ("claim_token", "staged", "accepted", "remote_added", "drop_pending", "drop_if_idle", "drop_if_held", "dropped", "frozen")
    for site, key, added, *values in db.execute(f"""
            SELECT p.site, p.key, t.added, {", ".join(f"p.body -> '$.{f}'" for f in fields)}
              FROM placed p JOIN task t USING(key) JOIN claim c USING(key)
             WHERE json_valid(p.body) AND json_type(p.body,'$.accepted') = 'true'
               AND json_type(p.body,'$.frozen') = 'object'
               AND CASE WHEN json_valid(c.info) THEN
                   json_extract(c.info,'$.assigned') = p.site
                   AND json_extract(c.info,'$.token') = json_extract(p.body,'$.claim_token') END"""):
        rec = {f: json.loads(v) for f, v in zip(fields, values) if v is not None}
        c = Copy.of(key, rec)
        if c is None or c.dropping:
            continue
        identity = ProgressID(placement=c.placement, remote_added=c.remote_added, added=added, definition=c.definition)
        if identity.valid():
            ids.setdefault(site, {})[key] = identity
    return ids


def progress_ids():
    with _db() as db:
        return _progress_ids(db)


def merge_progress(reports):
    """Patch only observations from the exact generation originally requested. Never re-date the site."""
    updated = {}
    with _db(write=True) as db:
        live = _progress_ids(db)
        records, errors = _site_records(db)
        # Views sanitize broken diagnostics but share the validated task dictionaries.
        # Persist only the original records, never display fallbacks.
        views, errors = site_views(records, errors)
        for name, (requested, observed, rows) in reports.items():
            if name not in views or records[name]["time"] > observed:
                continue
            site = records[name]
            tasks = site.get("tasks")
            if not isinstance(tasks, dict) or not isinstance(site.get("tails", {}), dict) or not isinstance(site.get("tail_clipped", []), list):
                continue
            for key, row in rows.items():
                if live.get(name, {}).get(key) != requested[key]:
                    continue
                old = tasks.get(key, {})
                if old.get("observed", 0) > observed:
                    continue
                same = all(old.get(f) == row.get(f) for f in ("claim_token", "worker", "since"))
                if same and old.get("runs") and "runs" in row and not row["runs"]:
                    continue  # an unreadable or temporarily absent training log is not a reset
                if not same:
                    (site.get("tails") or {}).pop(key, None)
                    if key in (site.get("tail_clipped") or ()):
                        site["tail_clipped"].remove(key)
                if old.get("claim_token") != row["claim_token"]:
                    old = {}
                for field in ("debug", "ran", "runs"):
                    if field in old:
                        row.setdefault(field, old[field])
                tasks[key] = dict(row, observed=observed)
                if key in (site.get("unmatched") or ()):
                    site["unmatched"] = [k for k in site["unmatched"] if k != key]
                updated[name] = updated.get(name, 0) + 1
            if name in updated:
                db.execute("UPDATE site SET body=? WHERE name=?", (_dump(site), name))
        if updated:
            views, errors = site_views(records, errors)
    return updated, (views, errors)


def put_placement(rec):
    """Save the last scheduling plan. Each tasks[key] decision belongs to one submission (added)."""
    with _db(write=True) as db:
        D.set_meta(db, "placement", rec)


def placement():
    with _db() as db:
        return D.get_meta(db, "placement", {}) if db else {}


# ---------------- relay ----------------
def _relay(db, fields, site, key, before=None):
    """Read the requested state. Only placements are indexed by (site, key)."""
    if key is not None and site is None:
        raise ValueError("a placement key requires its site")
    st = {}
    metadata = [f for f in fields if f != "keys"]
    if metadata or not fields:
        where = " WHERE name IN (" + ",".join("?" for _ in metadata) + ")" if metadata else ""
        for name, body in db.execute("SELECT name, body FROM relay" + where, metadata):
            st[name] = json.loads(body)
            if before is not None:
                before["relay", name, ""] = body
    if not fields or "keys" in fields:
        st["keys"] = {}
        where, args = "", ()
        if site is not None:
            where, args = (" WHERE site=?", (site,)) if key is None else (" WHERE site=? AND key=?", (site, key))
        for name, task, body in db.execute("SELECT site, key, body FROM placed" + where, args):
            st["keys"].setdefault(name, {})[task] = json.loads(body)
            if before is not None:
                before["placed", name, task] = body
    return st


def relay(*fields, site=None, key=None, connection=None):
    """Return a single snapshot. site and key restrict only the placements under keys."""
    with (nullcontext(connection) if connection is not None else _db()) as db:
        return _relay(db, fields, site, key) if db else {}


def update_relay(fn, *fields, connection=None, site=None, key=None):
    """Edit relay() in one transaction. Use site alone when checking shared roots across placements."""
    # A lease check can already hold the Hub's SQLite writer. Do not open a second writer.
    if connection is not None and not connection.in_transaction:
        raise RuntimeError("relay update requires an active queue transaction")
    with (nullcontext(connection) if connection is not None else _db(write=True)) as db:
        before = {}
        st = _relay(db, fields, site, key, before)
        out = fn(st)
        if fields and st.keys() - set(fields):
            raise ValueError("relay update changed a field it did not load")
        placed = st.get("keys") or {}
        if site is not None and (placed.keys() - {site} or key is not None and placed.get(site, {}).keys() - {key}):
            raise ValueError("relay update changed a placement outside its scope")
        after = {("relay", n, ""): _dump(v) for n, v in st.items() if n != "keys"}
        after.update({("placed", n, k): _dump(r) for n, records in placed.items() for k, r in records.items()})
        for table, name, task in before.keys() - after.keys():
            if table == "relay":
                db.execute("DELETE FROM relay WHERE name=?", (name,))
            else:
                db.execute("DELETE FROM placed WHERE site=? AND key=?", (name, task))
        for (table, name, task), body in after.items():
            if before.get((table, name, task)) == body:
                continue
            if table == "relay":
                db.execute("INSERT INTO relay(name,body) VALUES(?,?) ON CONFLICT(name) DO UPDATE SET body=excluded.body", (name, body))
            else:
                db.execute("INSERT INTO placed(site,key,body) VALUES(?,?,?) ON CONFLICT(site,key) DO UPDATE SET body=excluded.body",
                           (name, task, body))
        return out

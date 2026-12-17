"""Event log: one table (log) in the hub database for scheduler and human events.

    taskq events [...]    taskq note "<text>" [...]    taskq progress [...]
add() never raises: when the database is busy or broken, events go to a spool file next to it and are imported on the next pass (flush()). No database (executors) stores nothing. `taskq events -f` follows it.
Times (--since/--until/--at): "YYYY-MM-DD[ HH:MM[:SS]]" or relative "30m", "2h", "3d".
"""
import argparse
import hashlib
import json
import os
import re
import sys
import time
from contextlib import closing

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto  # noqa: E402
import db as D  # noqa: E402

COLS = ("t", "source", "kind", "level", "key", "site", "msg", "data", "uid")


def spool_path():
    return D.path() + ".spool"


def _row(source, msg, kind=None, level=None, key=None, site=None, data=None, t=None, uid=None):
    return dict(t=time.time() if t is None else float(t), source=source, kind=kind, level=level, key=key, site=site, msg=str(msg),
                data=json.dumps(data, ensure_ascii=False) if data is not None else None, uid=uid)


def _insert(db, rows):
    with D.tx(db):
        db.executemany(f"INSERT OR IGNORE INTO log({','.join(COLS)}) VALUES({','.join('?' * len(COLS))})",
                       [tuple(r[c] for c in COLS) for r in rows])


def record(db, rows):
    """Write control events with their caller's transaction, never to a separate spool."""
    _insert(db, rows)


def add_many(rows, db=None):
    """rows: made by _row(). Never raises."""
    rows = list(rows)
    if not rows:
        return
    own = db is None
    try:
        db = db or D.connect()
        if db is None:
            return
        _insert(db, rows)
    except Exception:  # noqa: BLE001
        try:
            p = spool_path()
            with C.flock(p + ".lock"), open(p, "a+b") as f:
                # A process may have died mid-line. Never join a good event to its partial JSON.
                if f.tell():
                    f.seek(-1, os.SEEK_END)
                    if f.read(1) != b"\n":
                        f.write(b"\n")
                f.writelines((json.dumps(r, ensure_ascii=False) + "\n").encode() for r in rows)
                f.flush()
                os.fsync(f.fileno())
        except OSError:
            pass
    finally:
        if own and db is not None:
            db.close()


def add(source, msg, db=None, **kw):
    add_many([_row(source, msg, **kw)], db)


class KeyedLine(str):
    """A printable execution message carrying its exact task identity into the event log."""

    def __new__(cls, text, key):
        obj = super().__new__(cls, text)
        obj.key = key
        return obj


def lines(source, msgs, db=None, **kw):
    """Several lines of text from one source at the same moment."""
    now = time.time()
    add_many([_row(source, m, t=now, **(dict(kw, key=m.key) if isinstance(m, KeyedLine) else kw)) for m in msgs], db)


def flush(db):
    """Import complete batches, including an older process's interrupted rotations.
    Writers share the short rotation lock, never the lock held for database I/O."""
    p = spool_path()
    directory, name = os.path.dirname(p) or ".", os.path.basename(p)
    with C.flock(p + ".flush"):
        with C.flock(p + ".lock"):
            if os.path.exists(p):
                os.replace(p, f"{p}.{time.time_ns()}{os.getpid()}")
            batches = sorted(n for n in os.listdir(directory) if n.startswith(name + ".") and n[len(name) + 1:].isdigit())
        total = 0
        for batch in batches:
            path = os.path.join(directory, batch)
            rows, invalid = [], False
            with open(path, encoding="utf-8", errors="replace") as f:
                for i, line in enumerate(f):
                    try:
                        row = json.loads(line)
                    except ValueError:
                        invalid = True
                        continue  # partial trailing line from an interrupted writer
                    if not isinstance(row, dict) or any(
                            k not in row or not isinstance(row[k], (str, int, float, type(None))) for k in COLS if k != "uid"):
                        invalid = True
                        continue
                    if not isinstance(row.get("uid"), (str, type(None))):
                        invalid = True
                        continue
                    if not row.get("uid"):
                        # Stable across retries even if a crash follows COMMIT.
                        raw = f"{batch}:{i}:{line}".encode()
                        row["uid"] = "spool:" + hashlib.sha256(raw).hexdigest()
                    rows.append(row)
                    if len(rows) >= 1000:
                        _insert(db, rows)
                        total += len(rows)
                        rows = []
            if rows:
                _insert(db, rows)
                total += len(rows)
            # Keep malformed batches inspectable, but do not block the next batch.
            # On a write failure, the original batch remains for an idempotent retry.
            if invalid:
                os.replace(path, path + ".invalid")
            else:
                os.remove(path)
        return total


# ---------------- read ----------------
def when(s, now=None):
    """'2h' / '3d' / '30m' (that long ago) / 'YYYY-MM-DD[ HH:MM[:SS]]' -> epoch seconds."""
    now = now or time.time()
    if re.fullmatch(r"\d+(?:\.\d+)?[mhd]", s.strip()):
        return now - proto.seconds(s)
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
        try:
            return time.mktime(time.strptime(s.strip(), fmt))
        except ValueError:
            continue
    raise ValueError(f"not a time: {s!r} (YYYY-MM-DD[ HH:MM], or 30m / 2h / 3d)")


def ahead(s, now=None):
    """'2h' / '3d' / '30m' from now, or an absolute time -> epoch seconds."""
    now = now or time.time()
    return now + proto.seconds(s) if re.fullmatch(r"\d+(?:\.\d+)?[mhd]", s.strip()) else when(s, now)


def retries(key, site, now=None, *, added=None):
    """Times of the automatic retries (proto.EV_RETRY) of key on site within proto.RETRY_KEEP since the last taskq retry
    (EV_RETRY_CLEAR) of it, oldest first; no database -> []."""
    return retry_times({key: site}, now, added={key: added})[key]


def retry_times(sites, now=None, *, added=None):
    """{task key: executor} → automatic retry times; one connection, exact indexed keys only."""
    out = {k: [] for k in sites}
    added = added or {}
    if not sites:
        return out
    db = D.connect(ro=True)
    if db is None:
        return out
    with closing(db):
        since = (time.time() if now is None else now) - proto.RETRY_KEEP
        keys = list(sites)
        for offset in range(0, len(keys), 500):
            batch = keys[offset:offset + 500]
            sql = (f"SELECT key, site, kind, t FROM log WHERE key IN ({','.join('?' * len(batch))}) "
                   "AND t>=? AND ((kind=? AND source='relay') OR (kind=? AND source='taskq')) ORDER BY key, t, id")
            for key, site, kind, at in db.execute(sql, [*batch, since, proto.EV_RETRY, proto.EV_RETRY_CLEAR]):
                start = added.get(key)
                if type(start) in (int, float) and at < start:
                    continue
                if kind == proto.EV_RETRY_CLEAR and site in (None, "", sites[key]):
                    out[key].clear()
                elif kind == proto.EV_RETRY and site == sites[key]:
                    out[key].append(at)
        return out


def retried(key, site, since):
    """Whether taskq retry was asked for key on site (an EV_RETRY_CLEAR naming that site, or none) at or after since; no database
    -> False."""
    db = D.connect(ro=True)
    if db is None:
        return False
    with closing(db):
        return any(r.get("key") == key and r.get("site") in (None, "", site) for r in query(db, since=since, key=key, kind=proto.EV_RETRY_CLEAR, source="taskq"))


def _drain_reset(db, site, since):
    for row in query(db, since=since, site=site, source="switch"):
        data = json.loads(row.get("data") or "{}")
        if isinstance(data, dict) and data.get("name") == "drain" and data.get("target") == site:
            since = max(since, row["t"])
    return since


def drain_reset(site, since):
    db = D.connect(ro=True)
    if db is None:
        return since
    with closing(db):
        return _drain_reset(db, site, since)


def failures(site, since):
    """Tasks that failed on site (proto.EV_FAILED) since then and since its drain switch last changed -> {key: the data of its latest
    failure event (why, cls, group)}; no database -> {}."""
    db = D.connect(ro=True)
    if db is None:
        return {}
    with closing(db):
        since = _drain_reset(db, site, since)
        out = {}
        by_time = {}
        for r in query(db, since=since, site=site, kind=proto.EV_FAILED, source="relay"):
            if r.get("key"):
                d = json.loads(r.get("data") or "{}")
                d = d if isinstance(d, dict) else {}
                occurred = d.get("occurred", r["t"])  # legacy persisted observations had receive time only
                if type(occurred) in (int, float) and since <= occurred <= r["t"] + 60 and occurred >= by_time.get(r["key"], since):
                    by_time[r["key"]] = occurred
                    out[r["key"]] = d
        return out


def _select(db, source, terms, order):
    """Build a filtered SQLite read from internal predicates; values always stay separate."""
    if db is None:
        return ()
    active = [(condition, args) for condition, args in terms if args]
    where = " WHERE " + " AND ".join(condition for condition, _ in active) if active else ""
    return db.execute(source + where + " ORDER BY " + order, [v for _, args in active for v in args])


def query(db, since=None, until=None, key=None, site=None, source=None, kind=None, level=None, grep=None, limit=None, after_id=None):
    """-> [row dicts with id], oldest first. key matches the key column; rows without a key match the text."""
    if db is None:
        return []
    terms = [(f"{k}=?", (v,)) for k, v in (("site", site), ("source", source), ("kind", kind), ("level", level)) if v]
    terms += [(k, (v,)) for k, v in (("t>=?", since), ("t<?", until), ("id>?", after_id)) if v is not None]
    if key:
        terms.append(("(key=? OR (key IS NULL AND instr(msg, ?)>0))", (key, key)))
    pat = re.compile(grep) if grep else None
    # Null-key legacy rows may contain prose, not just standalone keys.
    # A separator followed by more text is part of a longer token; sentence commas and periods are fine.
    kpat = re.compile(r"(?<![\w/_.+@,-])" + re.escape(key) + r"(?![\w/_+@-]|[.,](?=\S))") if key else None
    rows = _select(db, f"SELECT id,{','.join(COLS)} FROM log", terms, "t DESC, id DESC")
    out = []
    for r in rows:
        d = dict(zip(("id",) + COLS, r))
        if kpat and d["key"] != key and not kpat.search(d["msg"]):
            continue
        if pat and not pat.search(d["msg"]):
            continue
        out.append(d)
        if limit and len(out) >= limit:
            break
    return out[::-1]


def fmt(d):
    where = " ".join(x for x in (d.get("site"), d.get("key")) if x)
    tag = d["source"] + (f"/{d['kind']}" if d.get("kind") else "")
    lvl = f" [{d['level']}]" if d.get("level") and d["level"] not in ("info",) else ""
    return f"{time.strftime('%F %T', time.localtime(d['t']))}  {tag:16}{lvl} {where + ': ' if where and where not in d['msg'] else ''}{d['msg']}"


def as_json(d):
    out = {k: d.get(k) for k in proto.EVENT_FIELDS}
    out["time"] = time.strftime("%F %T", time.localtime(d["t"]))
    out["data"] = json.loads(d["data"]) if d.get("data") else None
    return out


def site_key(name):
    """--site takes a machine's key or its label; rows store the key. Without a machine table, the name as given."""
    if not name:
        return name
    try:
        cfg.mtab()
        import machine_name
        return machine_name.key(name)
    except Exception:  # noqa: BLE001
        return name


def follow_rows(db, **options):
    """Take the filtered view and unfiltered insert cursor from one short snapshot."""
    if db is None:
        return [], options.get("after_id") or 0
    outer = not db.in_transaction
    if outer:
        db.execute("BEGIN")
    try:
        watermark = db.execute("SELECT coalesce(max(id),0) FROM log").fetchone()[0]
        return query(db, **options), max(watermark, options.get("after_id") or 0)
    finally:
        if outer:
            db.rollback()


def cmd_events(argv):
    ap = argparse.ArgumentParser(prog="taskq events", description="event log: what happened (scheduler, passes, notes)")
    ap.add_argument("--since", help=f"from when (default {proto.span(proto.EVENTS_BACK)} ago; unlimited with -n or --key; 'all' is everything)")
    ap.add_argument("--until", help="to when (same form as --since)")
    ap.add_argument("--key", help="only this task (task name; events without a task name match text that mentions it)")
    ap.add_argument("--site", help="only this machine (name or label)")
    ap.add_argument("--source", help="relay, feed, advance, health, note, ...")
    ap.add_argument("--kind", help="event kind (kind in --json)")
    ap.add_argument("--level", help="info, normal, urgent")
    ap.add_argument("--grep", help="filter text by regex")
    ap.add_argument("-n", type=int, help="only the last N rows")
    ap.add_argument("-f", "--follow", action="store_true", help="keep printing new events")
    ap.add_argument("--json", action="store_true", help="one JSON object per line (proto.EVENT_FIELDS)")
    a = ap.parse_args(argv)
    try:
        since = None if a.since == "all" else when(a.since) if a.since else (None if a.n or a.key else time.time() - proto.EVENTS_BACK)
        until = when(a.until) if a.until else None
        if a.grep:
            re.compile(a.grep)
    except (ValueError, re.error) as e:
        print(f"taskq events: {e}", file=sys.stderr)
        return 2
    db = D.connect(ro=True)
    if db is None:
        print(f"taskq events: no database at {D.path()} (the first pass on the hub creates it)", file=sys.stderr)
        return 1
    q = dict(since=since, until=until, key=a.key, site=site_key(a.site), source=a.source, kind=a.kind, level=a.level, grep=a.grep)
    with closing(db):
        if a.follow:
            rows, last = follow_rows(db, limit=a.n, **q)
        else:
            rows = query(db, limit=a.n, **q)
    show = (lambda d: print(json.dumps(as_json(d), ensure_ascii=False))) if a.json else (lambda d: print(fmt(d)))
    for d in rows:
        show(d)
    if not a.follow:
        return 0
    sys.stdout.flush()
    try:
        while True:
            time.sleep(2)
            conn = D.connect(ro=True)
            if conn is None:
                continue
            with closing(conn):
                new, last = follow_rows(conn, after_id=last, **{**q, "since": None})
            for d in new:
                show(d)
            sys.stdout.flush()
    except KeyboardInterrupt:
        return 0


def cmd_note(argv):
    ap = argparse.ArgumentParser(prog="taskq note", description="record a line in the event log (what happened, what was done)")
    ap.add_argument("text", nargs="*", help="text to record (read from stdin when omitted)")
    ap.add_argument("--key", help="which task (task name)")
    ap.add_argument("--site", help="which machine (name or label)")
    ap.add_argument("--kind", default="note", help="for example incident, fix, change, decision, remark (default note)")
    ap.add_argument("--at", help="when it happened (default now)")
    ap.add_argument("--uid", help="unique id: a second row with the same uid is not recorded (for imports)")
    ap.add_argument("--data", help="JSON object stored with this row (visible in taskq events --json)")
    ap.add_argument("--source", default="note", help=argparse.SUPPRESS)
    a = ap.parse_intermixed_args(argv)  # text on both sides of options (plain parse_args before Python 3.13 rejects the part after)
    text = " ".join(a.text).strip()
    if not a.text and not sys.stdin.isatty():
        text = sys.stdin.read().strip()
    if not text:
        print("taskq note: no text", file=sys.stderr)
        return 2
    try:
        t = when(a.at) if a.at else None
        data = json.loads(a.data) if a.data else None
        if a.data and not isinstance(data, dict):
            raise ValueError("--data must be a JSON object")
        if a.source.casefold() in {"relay", "taskq", "switch"}:
            raise ValueError(f"{a.source!r} is reserved for internal TaskQ records; use a note source")
    except ValueError as e:
        print(f"taskq note: {e}", file=sys.stderr)
        return 2
    if cfg.refuse_in_task("note", D.path()):
        return proto.EXIT["no_queue"]
    db = D.connect()
    if db is None:
        print(f"taskq note: no database at {D.path()} (run on the hub; `taskq self migrate --apply` creates it)", file=sys.stderr)
        return 1
    n = db.total_changes
    _insert(db, [_row(a.source, text, kind=a.kind, key=a.key, site=site_key(a.site), t=t, uid=a.uid, data=data)])
    added = db.total_changes > n
    db.close()
    print("recorded" if added else f"already there (uid {a.uid})")
    return 0


# ---------------- progress snapshots ----------------
def snapshot(db, tasks, t=None):
    """tasks: [dict(key, state, progress, site, data)] -> one row per task whose state, progress, machine or word (data.word,
    taskstate.py) changed. -> rows written."""
    t = time.time() if t is None else t

    def word(d):
        try:
            return (json.loads(d) or {}).get("word") if isinstance(d, str) else (d or {}).get("word")
        except (ValueError, AttributeError):
            return None
    tasks = list(tasks)
    keys = json.dumps(list(dict.fromkeys(x["key"] for x in tasks)))
    last = {k: (s, p, w, word(d)) for k, s, p, w, d in db.execute(
        "SELECT p.key,p.state,p.progress,p.site,p.data FROM json_each(?) k "
        "JOIN progress p ON p.rowid=(SELECT rowid FROM progress WHERE key=k.value ORDER BY t DESC LIMIT 1)",
        (keys,))}
    rows = []
    for x in tasks:
        previous = last.get(x["key"])
        current = (x.get("state"), x.get("progress"), x.get("site"), word(x.get("data")))
        if previous == current:
            continue
        if (previous is not None and previous[1] is not None and previous[2] in x.get("unknown_sources", ())
                and previous[0] == current[0] and previous[3] == current[3]
                and (current[1] is None or current[2] != previous[2] and current[1] <= previous[1])):
            # A failed source read cannot remove its previous observation. Do
            # publish proven state changes and stronger independent evidence.
            continue
        rows.append((t, x["key"], *current[:3], json.dumps(x.get("data"), ensure_ascii=False)))
    with D.tx(db):
        db.executemany("INSERT OR REPLACE INTO progress(t, key, state, progress, site, data) VALUES(?, ?, ?, ?, ?, ?)", rows)
    return len(rows)


def transitions(db, since, states):
    """Tasks that changed into one of states at or after since -> [dict(t, key, state)] oldest first. A task's first record is
    not a change; from no state (not in the hub queue) is."""
    if db is None:
        return []
    marks = ",".join("?" * len(states))
    sql = ("SELECT t, key, state FROM (SELECT t, key, state, LAG(state, 1, ?) OVER (PARTITION BY key ORDER BY t) AS prev FROM progress)"
           f" WHERE t>=? AND state IN ({marks}) AND prev IS NOT ? AND (prev IS NULL OR prev NOT IN ({marks})) ORDER BY t")
    first = "\x00first"
    return [dict(t=t, key=k, state=st) for t, k, st in db.execute(sql, [first, since, *states, first, *states])]


def runs(db, since, moves=None):
    """Stretches each task spent running or overdue (the progress rows' words, taskstate.py) from since on -> [dict(key, start,
    end, done, cut)] oldest first. end: the next row with another word (None: none yet); done: that word is done or coming back;
    cut: the task's first row from since on already said running, so the stretch began earlier."""
    if db is None:
        return []
    W = proto.TASK_WORDS
    on, fin = (W["running"], W["overdue"]), (W["done"], W["back"])
    out, cur, seen = [], {}, set()
    previous = {}
    for t, k, site, w in db.execute("SELECT t, key, site, json_extract(data, '$.word') FROM progress WHERE t>=? ORDER BY key, t", (since,)):
        if moves is not None and k in previous:
            at, machine, before = previous[k]
            if before != w and before in (W["sending"], W["back"]) and w in (*on, W["ready"], W["done"]):
                moves.append((k, machine or site, before, t - at))
        if k not in previous or w != previous[k][2]:
            previous[k] = t, site, w
        r = cur.get(k)
        if w in on and r is None:
            cur[k] = dict(key=k, start=t, end=None, done=False, cut=k not in seen)
            if moves is not None:
                cur[k]["site"] = site
        elif w not in on and r is not None:
            r.update(end=t, done=w in fin)
            out.append(cur.pop(k))
        seen.add(k)
    return sorted(out + list(cur.values()), key=lambda r: r["start"])


def failed_since(db, since):
    """Failures since then -> [dict(t, key, site)] oldest first: a hub queue task that became failed, or a task that failed on an
    executor (proto.EV_FAILED; the hub keeps its claim, so the hub state never says failed)."""
    rows = [dict(t=c["t"], key=c["key"], site=None) for c in transitions(db, since, (proto.S_FAILED,))]
    rows += [dict(t=r["t"], key=r["key"], site=r["site"]) for r in query(db, since=since, kind=proto.EV_FAILED, source="relay") if r.get("key")]
    return sorted(rows, key=lambda r: r["t"])


# ---------------- results on the store (advance checks every step's done files each pass) ----------------
def set_stored(db, keys):
    """Replace the set of task / step keys whose done files are on the store (not being fetched)."""
    with D.tx(db):
        before, after = stored(db), set(keys)
        db.executemany("DELETE FROM stored WHERE key=?", ((k,) for k in before - after))
        db.executemany("INSERT INTO stored(key) VALUES(?)", ((k,) for k in after - before))


def stored(db):
    """-> set of keys whose results were on the store at the last advance (empty before the first one)."""
    return {k for (k,) in db.execute("SELECT key FROM stored")} if db is not None else set()


def progress_rows(db, key=None, since=None):
    terms = (("key=?", (key,) if key else ()), ("t>=?", (since,) if since is not None else ()))
    rows = _select(db, "SELECT t, key, state, progress, site, data FROM progress", terms, "t, key")
    return [dict(time=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)), t=t, key=k, state=state, progress=p, site=site,
                 data=json.loads(data) if data else None) for t, k, state, p, site, data in rows]


def cmd_progress(argv):
    ap = argparse.ArgumentParser(prog="taskq progress", description="task progress over time (one row whenever state, progress or machine changes)")
    ap.add_argument("--key", help="only one task")
    ap.add_argument("--since", help="from when (YYYY-MM-DD[ HH:MM], or 30m / 2h / 3d ago; default all)")
    ap.add_argument("--json", action="store_true", help="one JSON line (proto.PROGRESS_TOP; each row proto.PROGRESS_FIELDS)")
    a = ap.parse_args(argv)
    try:
        since = when(a.since) if a.since else None
    except ValueError as e:
        print(f"taskq progress: {e}", file=sys.stderr)
        return 2
    db = D.connect(ro=True)
    rows = progress_rows(db, a.key, since) if db else []
    if a.json:
        print(json.dumps(dict(version=proto.VERSION, rows=rows), ensure_ascii=False))
        return 0
    for r in rows:
        p = f"{100 * r['progress']:.0f}%" if r["progress"] is not None else "-"
        w = (r["data"] or {}).get("word") if isinstance(r["data"], dict) else None
        print(f"{r['time']}  {r['key']}  {r['state'] or '-'}{f' ({w})' if w else ''}  {p}  {r['site'] or ''}")
    return 0


def main(argv):
    if argv and (handler := {"progress": cmd_progress, "events": cmd_events, "note": cmd_note}.get(argv[0])):
        return handler(argv[1:])
    print(__doc__.strip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

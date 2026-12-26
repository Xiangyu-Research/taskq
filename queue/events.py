"""Event log: one table (log) in the hub database for scheduler and human events.

    taskq events [...]    taskq note "<text>" [...]    taskq progress [...]
add() never raises: when the database is busy or broken, events go to a spool file next to it and are imported on the next pass (flush()). No database (executors) stores nothing. `taskq events -f` follows it.
Times (--since/--until/--at): "YYYY-MM-DD[ HH:MM[:SS]]" or relative "30m", "2h", "3d".
"""
import argparse
import hashlib
import json
import math
import os
import re
import sys
import time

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
    """A printable execution message carrying its exact task identity into the event log. recorded: already written there (by
    the transaction it reports); lines() skips it."""

    def __new__(cls, text, key, kind=None, recorded=False):
        obj = super().__new__(cls, text)
        obj.key, obj.kind, obj.recorded = key, kind, recorded
        return obj


def lines(source, msgs, db=None, **kw):
    """Several lines of text from one source at the same moment."""
    now = time.time()
    add_many([_row(source, m, t=now, **(dict(kw, key=m.key, **({"kind": m.kind} if m.kind else {})) if isinstance(m, KeyedLine) else kw))
              for m in msgs if not getattr(m, "recorded", False)], db)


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
    return {k: v["done"] for k, v in retry_log(sites, now, added=added).items()}


def retry_log(sites, now=None, *, added=None, db=None):
    """{task key: executor} → {key: dict(done=automatic retry times since the last taskq retry, asked=[the failure each taskq
    retry of this submission named])}; one connection, exact indexed keys only. Only the budget is limited to RETRY_KEEP: a retry
    resets it, but only the failure it named, on the submission it named (read back to that submission's entry), may be cleared
    on its behalf."""
    out = {k: dict(done=[], asked=[]) for k in sites}
    added = added or {}
    if not sites:
        return out
    with D.reader(db) as db:
        if db is None:
            return out
        since = (time.time() if now is None else now) - proto.RETRY_KEEP
        keys = list(sites)
        for offset in range(0, len(keys), 500):
            batch = keys[offset:offset + 500]
            starts = [added.get(k) for k in batch]
            asks = min([since, *(a for a in starts if proto.valid_stamp(a))])
            sql = (f"SELECT key, site, kind, t, data FROM log WHERE key IN ({','.join('?' * len(batch))}) "
                   "AND ((kind=? AND source='relay' AND t>=?) OR (kind=? AND source='taskq' AND t>=?)) ORDER BY key, t, id")
            for key, site, kind, at, data in db.execute(sql, [*batch, proto.EV_RETRY, since, proto.EV_RETRY_CLEAR, asks]):
                start = added.get(key)
                if type(start) in (int, float) and at < start:
                    continue
                if kind == proto.EV_RETRY_CLEAR and site in (None, "", sites[key]):
                    out[key]["done"].clear()
                    try:
                        ask = json.loads(data or "null")
                    except ValueError:
                        ask = None
                    if isinstance(ask, dict) and proto.failure_id(ask.get("failure")) is not None and proto.same_submission(ask, start):
                        out[key]["asked"].append(ask["failure"])
                elif kind == proto.EV_RETRY and site == sites[key] and at >= since:
                    out[key]["done"].append(at)
        return out


def _drain_reset(db, site, since):
    for row in query(db, since=since, site=site, source="switch"):
        data = json.loads(row.get("data") or "{}")
        if isinstance(data, dict) and data.get("name") == "drain" and data.get("target") == site:
            since = max(since, row["t"])
    return since


def drain_reset(site, since):
    with D.reader() as db:
        return _drain_reset(db, site, since)


def failures(site, since):
    """Tasks that failed on site (proto.EV_FAILED) since then and since its drain switch last changed -> {key: the data of its latest
    failure event (why, cls, group)}; no database -> {}."""
    with D.reader() as db:
        since = _drain_reset(db, site, since)
        out = {}
        by_time = {}
        for r in query(db, since=since, site=site, kind=proto.EV_FAILED, source="relay"):
            if r.get("key"):
                d = json.loads(r.get("data") or "{}")
                d = d if isinstance(d, dict) else {}
                occurred = d.get("occurred")
                if proto.valid_stamp(occurred) and since <= occurred <= r["t"] + 60 and occurred >= by_time.get(r["key"], since):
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


def timeline(rows):
    """A single redacted event representation for both activity and task history."""
    return [dict(id=r["id"], at=int(r["t"]), source=r["source"], site=r.get("site"), key=r.get("key"),
                 kind=r.get("kind"), level=r.get("level"),
                 message="\n".join(map(proto.log_line, r["msg"].splitlines()))[:1500]) for r in rows]


def query(db, since=None, until=None, key=None, site=None, source=None, kind=None, level=None, grep=None, limit=None, after_id=None, before=None):
    """-> [row dicts with id], oldest first. key matches the key column; rows without a key match the text."""
    if db is None:
        return []
    terms = [(f"{k}=?", (v,)) for k, v in (("site", site), ("source", source), ("kind", kind), ("level", level)) if v]
    terms += [(k, (v,)) for k, v in (("t>=?", since), ("t<?", until), ("id>?", after_id)) if v is not None]
    if before is not None:
        terms.append(("(t,id)<(?,?)", before))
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


def fmt(d, at, msg, key=None):
    where = " ".join(x for x in (d.get("site"), key) if x)
    tag = d["source"] + (f"/{d['kind']}" if d.get("kind") else "")
    lvl = f" [{d['level']}]" if d.get("level") and d["level"] not in ("info",) else ""
    return f"{time.strftime('%F %T', time.localtime(at))}  {tag:16}{lvl} {where + ': ' if where and where not in msg else ''}{msg}"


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
    with D.reader() as db:
        if db is None:
            print(f"taskq events: no database at {D.path()} (the first pass on the hub creates it)", file=sys.stderr)
            return 1
        q = dict(since=since, until=until, key=a.key, site=site_key(a.site), source=a.source, kind=a.kind, level=a.level, grep=a.grep)
        if a.follow:
            rows, last = follow_rows(db, limit=a.n, **q)
        else:
            rows = query(db, limit=a.n, **q)
    show = (lambda d: print(json.dumps(as_json(d), ensure_ascii=False))) if a.json else (lambda d: print(fmt(d, d["t"], d["msg"], d.get("key"))))
    for d in rows:
        show(d)
    if not a.follow:
        return 0
    sys.stdout.flush()
    try:
        while True:
            time.sleep(2)
            with D.reader() as conn:
                if conn is None:
                    continue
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
_WORDS = ",".join(f"'{w}'" for w in proto.TASK_WORDS)


def word_sql(alias=""):
    """SQL: a progress row's word when it is one of proto.TASK_WORDS in a JSON object, else NULL (word_of in Python)."""
    d = f"{alias}.data" if alias else "data"
    return (f"CASE WHEN json_valid({d}) AND json_type({d})='object' AND json_type({d},'$.word')='text' "
            f"AND json_extract({d},'$.word') IN ({_WORDS}) THEN json_extract({d},'$.word') END")


def sample_sql(alias=""):
    """SQL: a progress row is a history sample (sample_word in Python): a non-empty text key, a finite positive Hub entry time
    and a known word."""
    c = f"{alias}." if alias else ""
    return (f"typeof({c}key)='text' AND {c}key!='' AND typeof({c}added) IN ('integer','real') AND {c}added>0 AND {c}added<9e999"
            f" AND {word_sql(alias)} IS NOT NULL")


WORD, SAMPLE = word_sql(), sample_sql()


def observation(data):
    """A progress row's data -> dict ({} for none), or None when it is corrupt."""
    try:
        value = json.loads(data) if data is not None else None
    except (TypeError, ValueError):
        return None
    if value is None:
        return {}
    return value if isinstance(value, dict) else None


def word_of(obs):
    """A sample's word, only one of proto.TASK_WORDS (the rule WORD and SAMPLE apply in SQL); else None."""
    w = obs.get("word") if isinstance(obs, dict) else None
    return w if isinstance(w, str) and w in proto.TASK_WORDS else None


def sample_word(key, added, obs):
    """The word of a history sample (the rule sample_sql applies in SQL); None when the row is not one."""
    return word_of(obs) if isinstance(key, str) and key and proto.valid_stamp(added) else None


def _family(v):
    return (isinstance(v, list) and len(v) == 5 and all(isinstance(x, str) for x in (v[0], v[1], v[2], v[4]))
            and isinstance(v[3], list) and all(isinstance(x, str) for x in v[3]))


def _share(v):
    return type(v) in (int, float) and v == v and abs(v) != float("inf")


def latest_rows(db, identities, batch=300, before=None):
    """[(key, added)] -> each submission's latest sample (before that time, if given) as (t, state, progress, site, word), or None;
    one statement per batch, exact REAL entry times."""
    out = [None] * len(identities)
    for o in range(0, len(identities), batch):
        part = identities[o:o + batch]
        sql = (f"WITH s(i,key,added) AS (VALUES {','.join(['(?,?,?)'] * len(part))}), "
               "r AS (SELECT i, (SELECT q.rowid FROM progress q WHERE q.key=s.key AND q.added=s.added AND "
               f"{sample_sql('q')} AND q.t<? ORDER BY q.t DESC LIMIT 1) AS id FROM s) "
               f"SELECT r.i, p.t, p.state, p.progress, p.site, {word_sql('p')} FROM r JOIN progress p ON p.rowid=r.id")
        args = [v for j, (k, added) in enumerate(part) for v in (o + j, k, added)]
        for i, *row in db.execute(sql, [*args, float("inf") if before is None else before]):
            out[i] = tuple(row)
    return out


def current_submissions(db, keys, batch=500):
    """{key: its entry time in the Hub queue} for those of keys still there."""
    keys = list(dict.fromkeys(keys))
    out = {}
    for o in range(0, len(keys), batch):
        part = keys[o:o + batch]
        out.update(db.execute(f"SELECT key, added FROM task WHERE key IN ({','.join('?' * len(part))})", part))
    return out


def snapshot(db, tasks, t=None):
    """Record each current submission's first sample and its changes in state, progress, site or word. A record that is not a
    sample, names a submission no longer in the Hub queue, or is older than the latest recorded sample is not written."""
    t = time.time() if t is None else t
    tasks = [x for x in tasks if sample_word(x.get("key"), x.get("added"), x.get("data")) is not None]
    rows = []
    with D.tx(db):
        live = current_submissions(db, (x["key"] for x in tasks))
        tasks = [x for x in tasks if proto.same_stamp(live.get(x["key"]), x["added"])]
        latest = latest_rows(db, [(x["key"], x["added"]) for x in tasks])
        for x, previous in zip(tasks, latest):
            current = (x.get("state"), x.get("progress"), x.get("site"), word_of(x["data"]))
            if previous is not None and (previous[0] >= t or previous[1:] == current):
                continue
            if (previous is not None and previous[2] is not None and previous[3] in x.get("unknown_sources", ())
                    and previous[1] == current[0] and previous[4] == current[3]
                    and (current[1] is None or current[2] != previous[3] and current[1] <= previous[2])):
                # A failed source read cannot remove its previous observation. Do
                # publish proven state changes and stronger independent evidence.
                continue
            rows.append((t, x["key"], x["added"], *current[:3], json.dumps(x["data"], ensure_ascii=False)))
        db.executemany("INSERT INTO progress(t,key,added,state,progress,site,data) VALUES(?,?,?,?,?,?,?)", rows)
    return len(rows)


def close(db, removed, t=None):
    """[(task, word)] removed in the caller's transaction -> rows written. Each submission ends once: one last sample with that
    word (done or cancelled), skipped when its history already ended; the time is moved past any sample of the same key."""
    t = time.time() if t is None else t
    rows = []
    for x, word in removed:
        key, added = x["key"], x["added"]
        if word not in proto.ENDED or ended(db, [(key, added)]):
            continue
        last, = db.execute("SELECT MAX(t) FROM progress WHERE key=? AND added=?", (key, added)).fetchone()
        at = t if last is None or last < t else math.nextafter(last, math.inf)
        while db.execute("SELECT 1 FROM progress WHERE key=? AND t=?", (key, at)).fetchone():
            at = math.nextafter(at, math.inf)
        rows.append((at, key, added, json.dumps(dict(word=word, why=proto.CLOSE_WHY[word], closed=True))))
    db.executemany("INSERT INTO progress(t,key,added,state,progress,site,data) VALUES(?,?,?,NULL,NULL,NULL,?)", rows)
    return len(rows)


def admission_time(db, key):
    """Terminal samples reserve the identity even if ordinary queue events are compacted.
    In a collision use the adjacent representable instant, never a future high-water timestamp."""
    at = time.time()
    while db.execute("SELECT 1 FROM progress WHERE key=? AND added=? UNION ALL "
                     "SELECT 1 FROM log WHERE key=? AND t=? AND source='taskq' AND kind IN (?,?) LIMIT 1",
                     (key, at, key, at, proto.EV_SUBMITTED, proto.EV_ADVANCED)).fetchone():
        at = math.nextafter(at, 0)
    return at


def _last_end(db, key, added):
    """Only the last valid observation can close a submission. Its done marker may have disappeared since an earlier pass."""
    row = db.execute(f"SELECT t, data FROM progress WHERE key=? AND added=? AND {SAMPLE} ORDER BY t DESC LIMIT 1",
                     (key, added)).fetchone()
    if row:
        obs = observation(row[1])
        if (word := word_of(obs)) in proto.ENDED:
            # When removal supplies the missing done observation we know the result, but not when it finished.
            return word, None if word == proto.S_DONE and obs.get("closed") is True else row[0]
    return None, None


def ended(db, identities):
    """[(key, added)] -> {(key, added): the word (done or cancelled) its history ended with}, for those that ended."""
    return {identity: word for identity in identities if (word := _last_end(db, *identity)[0])}


def last_submission(db, key):
    """A key no longer queued -> its latest submission (by its queueing record or its samples) as dict(added, t, word): word and
    t are that submission's own end (done or cancelled), or None when none was recorded; None when no submission is known."""
    current = db.execute("SELECT added FROM task WHERE key=?", (key,)).fetchone()
    # Transaction order, independent of wall clock. Removal always closes a public submission.
    last = current or db.execute(f"SELECT added FROM progress WHERE key=? AND {SAMPLE} ORDER BY rowid DESC LIMIT 1",
                                 (key,)).fetchone()
    if not last:
        last = db.execute("SELECT t FROM log WHERE key=? AND source='taskq' AND kind IN (?,?) ORDER BY id DESC LIMIT 1",
                          (key, proto.EV_SUBMITTED, proto.EV_ADVANCED)).fetchone()
    if not last:
        return None
    added, = last
    word, t = _last_end(db, key, added)
    return dict(added=added, t=t, word=word)


def cancellations(db, limit, starts):
    """-> (the latest cancellations, newest first, as dict(key, added, t, latest): latest is whether no later submission of the
    key is known; {window: how many cancellations since its start} for starts {window: epoch})."""
    rows = [dict(key=k, added=added, t=t) for t, k, added in db.execute(
        f"SELECT t, key, added FROM progress WHERE {SAMPLE} AND {WORD}=? ORDER BY t DESC LIMIT ?", (proto.CANCELLED, limit))]
    for r in rows:
        r["latest"] = last_submission(db, r["key"])["added"] == r["added"]
    counts = {w: db.execute(f"SELECT COUNT(*) FROM progress WHERE {SAMPLE} AND {WORD}=? AND t>=?", (proto.CANCELLED, t)).fetchone()[0]
              for w, t in starts.items()}
    return rows, counts


def outcomes(db, since):
    """Completions and failures in the window, including failures reported by an executor."""
    done, failed = [], []
    if db is None:
        return done, failed
    # Look up the previous observation of the same submission, even outside the window.
    # A missing row yields SQL NULL. A recorded NULL state still counts as a prior observation.
    sql = f"""
        SELECT p.t, p.key, p.added, p.state, NULL FROM progress p
        WHERE p.t >= ? AND p.state IN (?, ?) AND {sample_sql('p')} AND (
            SELECT prev.state IS NOT p.state FROM progress prev
            WHERE prev.key=p.key AND prev.added=p.added AND prev.t<p.t AND {sample_sql('prev')}
            ORDER BY prev.t DESC LIMIT 1)
        UNION ALL
        SELECT t, key, NULL, ?, site FROM log
        WHERE t >= ? AND source='relay' AND kind=? AND key!=''
        ORDER BY 1"""
    for t, k, added, state, site in db.execute(sql, (since, proto.S_DONE, proto.S_FAILED, proto.S_FAILED, since, proto.EV_FAILED)):
        if state == proto.S_DONE:
            done.append(dict(t=t, key=k, added=added, state=state))
        else:
            failed.append(dict(t=t, key=k, site=site))
    return done, failed


def runs(db, since):
    """Return run intervals and transfer durations from the same chronological scan.

    Use the progress_t index. Keep each submission's phase start (transfer durations) and its last observation (where a closing
    sample ends a run, since removal is no observed time), even when reports for a reused key interleave. The first interval may
    be cut by the start of the window and must not be used as a complete training time.
    """
    intervals, moves = [], []
    if db is None:
        return intervals, moves
    rows = db.execute(f"SELECT key,added,t,site,data FROM progress WHERE t>=? AND {SAMPLE} ORDER BY t", (since,)).fetchall()
    identities = list(dict.fromkeys((k, added) for k, added, *_ in rows))
    previous, active = {}, {}
    for identity, last in zip(identities, latest_rows(db, identities, before=since)):
        if last is not None:
            t, _, _, site, word = last
            previous[identity] = word, site, t, t
            if word in proto.ACTIVE_WORDS:
                active[identity] = dict(key=identity[0], added=identity[1], start=since, end=None, done=False, cut=True, site=site)
                intervals.append(active[identity])
    for k, added, t, site, data in rows:
        obs = observation(data)
        word = word_of(obs)
        if word is None:
            continue
        identity = k, added
        last = previous.get(identity)
        closed = obs.get("closed") is True
        if last and last[:2] == (word, site) and not closed:
            previous[identity] = (*last[:3], t)
            continue
        if last and last[0] in ("sending", "back") and word in (*proto.ACTIVE_WORDS, "ready", "done") and not closed:
            moves.append((k, last[1] or site, last[0], t - last[2], added))
        if word in proto.ACTIVE_WORDS:
            if identity in active and active[identity]["site"] != site:
                active.pop(identity)["end"] = t
            if identity not in active:
                run = dict(key=k, added=added, start=t, end=None, done=False, cut=last is None, site=site)
                if _family(obs.get("family")):
                    run["family"] = obs["family"]
                if _share(obs.get("gpu_share")):
                    run["gpu_share"] = obs["gpu_share"]
                active[identity] = run
                intervals.append(run)
        elif run := active.pop(identity, None):
            run.update(end=last[3] if closed else t, done=word in ("done", "back"), failed=word in ("failed", "bad", "missing"))
            if run["end"] < run["start"]:
                intervals.remove(run)
        previous[identity] = word, site, t, t
    return intervals, moves


def runtimes(db, keys=None):
    """Current submissions: key -> (seconds its runs lasted up to its last observation, when that was if it still ran then).
    Same rule as runs(), over the whole history."""
    if db is None or keys is not None and not keys:
        return {}
    active = ",".join(f"'{w}'" for w in proto.ACTIVE_WORDS)
    picked = "" if keys is None else f" AND p.key IN ({','.join('?' * len(keys))})"
    rows = db.execute(f"""
        WITH s AS MATERIALIZED (SELECT p.key, p.t, {word_sql('p')} AS word, json_extract(p.data,'$.closed') AS closed
            FROM task JOIN progress p ON p.key=task.key AND p.added=task.added WHERE {sample_sql('p')}{picked})
        SELECT key, SUM(CASE WHEN closed IS NOT 1 THEN gap END), MAX(open) FROM (
            SELECT key, word, LEAD(t) OVER w - t AS gap, LEAD(closed) OVER w AS closed, CASE WHEN LEAD(t) OVER w IS NULL THEN t END AS open
            FROM s WINDOW w AS (PARTITION BY key ORDER BY t))
        WHERE word IN ({active}) GROUP BY key""", list(keys or ()))
    return {k: (seconds or 0, at) for k, seconds, at in rows}


def progress_rows(db, key=None, since=None):
    terms = (("key=?", (key,) if key else ()), ("t>=?", (since,) if since is not None else ()))
    rows = _select(db, "SELECT t, key, state, progress, site, data, added FROM progress", terms, "t, key")
    return [dict(time=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)), t=t, key=k, state=state, progress=p, site=site,
                 data=observation(data) if data else None, added=added) for t, k, state, p, site, data, added in rows]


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
    with D.reader() as db:
        rows = progress_rows(db, a.key, since)
    if a.json:
        print(json.dumps(dict(version=proto.VERSION, rows=rows), ensure_ascii=False))
        return 0
    for r in rows:
        p = f"{100 * r['progress']:.0f}%" if r["progress"] is not None else "-"
        w = proto.TASK_WORDS.get(word_of(r["data"]))
        print(f"{r['time']}  {r['key']}  {r['state'] or '-'}{f' ({w})' if w else ''}  {p}  {r['site'] or ''}")
    return 0


def main(argv):
    if argv and (handler := {"progress": cmd_progress, "events": cmd_events, "note": cmd_note}.get(argv[0])):
        return handler(argv[1:])
    print(__doc__.strip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

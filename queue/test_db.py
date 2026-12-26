#!/usr/bin/env python3
"""Hub database (db.py) and event log (events.py): never created by readers, refused on a network filesystem, spool when it
cannot be written, concurrent writers, only the current schema opens, progress rows only on
change, no sha256 cache in the hub database (it is on the store: site_ops.hashes), the hub bookkeeping (hubstate.py).

    python3 queue/test_db.py
"""
import json
from pathlib import Path
import os
import sqlite3
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture, sample as SA  # noqa: E402
fixture.use()
T = fixture.tmpdir()
os.environ["TASKQ_DB"] = os.path.join(T, "hub", "taskq.db")
sys.path.insert(0, HERE)
import db as D  # noqa: E402
import events as EV  # noqa: E402
import proto  # noqa: E402

ok = fixture.ok


odd = os.path.join(T, "queue #1?.sqlite")
cx = D.connect(create=True, p=odd)
cx.close()
cx = D.connect(ro=True, p=odd)
ok("SQLite read-only opens the literal path containing URI punctuation", D.user_version(cx) == D.VERSION)
cx.close()

cx = sqlite3.connect(":memory:", isolation_level=None)
cx.executescript("PRAGMA foreign_keys=ON; CREATE TABLE parent(id PRIMARY KEY); "
                 "CREATE TABLE child(id REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);")
failed = False
try:
    with D.tx(cx):
        cx.execute("INSERT INTO child VALUES (1)")
except sqlite3.IntegrityError:
    failed = True
ok("A failed commit rolls back and leaves the connection usable",
   failed and not cx.in_transaction and not cx.execute("SELECT * FROM child").fetchall())
with D.tx(cx):
    cx.execute("INSERT INTO parent VALUES (1)")
cx.close()

P = D.path()
ok("readers never create it: connect() and connect(ro=True) → None, no file", D.connect() is None and D.connect(ro=True) is None
   and not os.path.exists(os.path.dirname(P)))
EV.add("relay", "x happened")
ok("events.add without a database: nothing written, no spool (executors)", not os.path.exists(P) and not os.path.exists(EV.spool_path()))

real = D.fstype
D.fstype = lambda p: "nfs4"
ok("network filesystem: refused even with create=True", D.connect(create=True) is None and not os.path.exists(P))
D.fstype = real

db = D.connect(create=True)
ok("create=True: made and migrated", db is not None and db.execute("PRAGMA user_version").fetchone()[0] == D.VERSION
   and db.execute("PRAGMA journal_mode").fetchone()[0] == "wal" and D.writable(db))
with D.reader() as reader:
    ok("read-only connection is not writable", not D.writable(reader))
try:
    reader.execute("SELECT 1")
except sqlite3.ProgrammingError:
    ok("the read scope closes its own connection", True)
else:
    ok("the read scope closes its own connection", False)
with D.tx(db):
    db.execute("CREATE TABLE nested_probe(id)")
    with D.reader(db) as borrowed:
        ok("a borrowed connection sees uncommitted changes", borrowed is db and borrowed.in_transaction)
    ok("writable probe leaves the caller's pending SQLite transaction intact", D.writable(db) and db.in_transaction)
ok("caller can commit independently after the writable probe",
   db.execute("SELECT name FROM sqlite_master WHERE name='nested_probe'").fetchone() == ("nested_probe",))
db.execute("DROP TABLE nested_probe")
_cw = D.connect_write()
ok("connect_write: a writable connection; schema_version reads the file's schema", _cw is not None and D.writable(_cw)
   and D.schema_version(D.path()) == D.VERSION)
_cw.close()

EV.add("relay", "site-a claimed demo/a/0", key="demo/a/0", kind="claim", site="site-a")
EV.lines("advance", ["queued x", "queued y"])
rows = EV.query(db)
ok("add / lines → rows with source, kind, key, site", [(r["source"], r["kind"], r["msg"]) for r in rows] ==
   [("relay", "claim", "site-a claimed demo/a/0"), ("advance", None, "queued x"), ("advance", None, "queued y")])
ok("query by key, source, grep", [r["msg"] for r in EV.query(db, key="demo/a/0")] == ["site-a claimed demo/a/0"]
   and len(EV.query(db, source="advance")) == 2 and [r["msg"] for r in EV.query(db, grep="y$")] == ["queued y"])

ok("--site: the machine's key or label finds rows stored under the key; an unknown name stays as typed",
   EV.site_key("site-slurm2") == EV.site_key("Slurm2") == "site-slurm2" and EV.site_key("NOPE") == "NOPE" and EV.site_key(None) is None
   and [r["msg"] for r in EV.query(db, site=EV.site_key("site-a"))] == ["site-a claimed demo/a/0"])

# spool: a database that cannot be written right now
lk = D.connect()
lk.execute("BEGIN IMMEDIATE")
old_connect = D.connect
D.connect = lambda *a, **k: (lambda c: (c.execute("PRAGMA busy_timeout=100"), c)[1])(old_connect(*a, **k))
EV.add("feed", "while locked")
D.connect = old_connect
lk.execute("ROLLBACK")
ok("locked: the row goes to the spool, nothing raised", os.path.exists(EV.spool_path()) and "while locked" in open(EV.spool_path()).read())
n = EV.flush(db)
ok("flush: spool imported and removed", n == 1 and not os.path.exists(EV.spool_path()) and EV.query(db, grep="while locked"))

# The last writer stopped partway through a row. A later successful append must still be a separate row.
with open(EV.spool_path(), "wb") as f:
    f.write(json.dumps(EV._row("feed", "before break")).encode() + b'\n{"t":')
EV.add("feed", "after break", db=object())
ok("a partial trailing line cannot swallow the next fallback event", EV.flush(db) == 2 and len(EV.query(db, grep=" break$")) == 2)

# A previous Hub died after rotating, and this one is interrupted immediately after COMMIT.
batch = EV.spool_path() + ".100"
with open(batch, "w") as f:
    f.write(json.dumps(EV._row("relay", "replay", kind=proto.EV_RETRY_CLEAR, key="ev/test")) + "\n")
insert = EV._insert


def interrupted(db, rows):
    insert(db, rows)
    raise OSError("interrupted after commit")


with patch.object(EV, "_insert", side_effect=interrupted):
    try:
        EV.flush(db)
        raise AssertionError("expected a simulated interruption")
    except OSError:
        pass
assert os.path.exists(batch)
EV.flush(db)
ok("rotated batches replay exactly once across interruption", not os.path.exists(batch) and len(EV.query(db, key="ev/test")) == 1)

batch = EV.spool_path() + ".102"
later = EV.spool_path() + ".103"
with open(batch, "w") as f:
    for i in range(1005):
        f.write(json.dumps(EV._row("feed", f"bounded-{i}", key="bounded")) + "\n")
        if i == 1:
            f.write(json.dumps({"t": 42, "msg": "incomplete event shape"}) + "\n")
with open(later, "w") as f:
    f.write(json.dumps(EV._row("feed", "next batch", key="bounded")) + "\n")
with patch.object(EV, "_insert", side_effect=[None, sqlite3.OperationalError("fixture interruption")]) as mocked:
    try:
        EV.flush(db)
        raise AssertionError("expected retryable insertion failure")
    except sqlite3.OperationalError:
        pass
    sizes = [len(call.args[1]) for call in mocked.call_args_list]
ok("batch replay keeps failed input and bounds database writes", sizes == [1000, 5] and os.path.exists(batch))
ok("a malformed row does not hide good records or block later batches",
   EV.flush(db) == 1006 and EV.flush(db) == 0 and len(EV.query(db, key="bounded")) == 1006
   and os.path.exists(batch + ".invalid") and not os.path.exists(later))

fallback = ("import sys; sys.path.insert(0, %r); import events as EV\n"
            "for i in range(18): EV.add('relay', 'fallback-%%s-%%d' %% (sys.argv[1], i), db=object())") % HERE
writers = [subprocess.Popen([sys.executable, "-c", fallback, str(i)]) for i in range(2)]
while any(p.poll() is None for p in writers):
    EV.flush(db)
    time.sleep(0.005)
EV.flush(db)
ok("concurrent fallback writers and rotation lose no events", all(p.wait() == 0 for p in writers)
   and len({r["msg"] for r in EV.query(db, grep="^fallback-")}) == 36)

# Advancing the unfiltered high-water mark never replays old rows that the first filter hid.
EV.add("feed", "initial-selected", key="fixture/follow", t=100)
EV.add("feed", "initial-excluded", key="fixture/follow", t=1)
rows, cursor = EV.follow_rows(db, since=99, key="fixture/follow", limit=1)
ok("follow keeps the initial time window and a watermark for even excluded historical rows",
   [r["msg"] for r in rows] == ["initial-selected"] and cursor > rows[0]["id"])
orig_query = EV.query


def query_after_insert(*args, **kwargs):
    EV.add("feed", "inserted while initial snapshot is open", key="fixture/follow", t=101)
    return orig_query(*args, **kwargs)


with patch.object(EV, "query", side_effect=query_after_insert):
    rows, before_insert = EV.follow_rows(db, since=101, key="fixture/follow")
new_rows, after_insert = EV.follow_rows(db, after_id=before_insert, key="fixture/follow")
again, _ = EV.follow_rows(db, after_id=after_insert, key="fixture/follow")
ok("follow startup sees a consistent empty snapshot, then displays a concurrent insert exactly once",
   not rows and before_insert == cursor and [r["msg"] for r in new_rows] == ["inserted while initial snapshot is open"]
   and not again and not db.in_transaction)

# A backlog needs one connection and at most one indexed query per 500 exact keys.
now = time.time()
pairs = {f"bulk/{i}": "here" for i in range(1001)}
EV.add_many([EV._row("relay", "bulk", kind=proto.EV_RETRY, key=k, site="here", t=now) for k in pairs], db)
EV.add("taskq", "bulk/1", db=db, kind=proto.EV_RETRY_CLEAR, site="here", t=now)
EV.add("taskq", "irrelevant", db=db, kind=proto.EV_RETRY_CLEAR, key="bulk/1", site="elsewhere", t=now)
EV.add("taskq", "clear", db=db, kind=proto.EV_RETRY_CLEAR, key="bulk/2", t=now)
queries = []
reader = D.connect(ro=True)
reader.set_trace_callback(queries.append)
with patch.object(D, "connect", return_value=reader) as connect:
    retries = EV.retry_times(pairs, now)
ok("batched retry times use exact keys, the chosen site and one connection for 1001 failures",
   connect.call_count == 1 and len(queries) == 3 and retries["bulk/1"] == [now] and retries["bulk/2"] == []
   and sum(map(len, retries.values())) == 1000)

key, site = "fixture/note-category", "here"
assert EV.cmd_note(["--key", key, "--site", site, "--kind", proto.EV_RETRY, "normal operator note"]) == 0
assert EV.cmd_note(["--key", key, "--site", site, "--kind", proto.EV_FAILED, "historical context"]) == 0
ok("notes can share categories with automation and remain visible without changing retry or failure accounting",
   len(EV.query(db, key=key, source="note")) == 2 and not EV.retries(key, site) and key not in EV.failures(site, now - 10))
EV.add("relay", "ordinary retry", db=db, kind=proto.EV_RETRY, key=key, site=site)
assert EV.cmd_note(["--key", key, "--site", site, "--kind", proto.EV_RETRY_CLEAR, "operator annotation"]) == 0
ok("only a control-produced reset clears a retry budget", len(EV.retries(key, site)) == 1 and not EV.retry_log({key: site})[key]["asked"])
failure = dict(time="2026-12-23 10:00:00", job="w", machine=site, occurred=now - 30)
EV.add("taskq", "ordinary taskq reset", db=db, kind=proto.EV_RETRY_CLEAR, key=key, site=site, data=dict(added=now - 60, failure=failure))
ok("a genuine control reset still applies, and names its failure only for its own submission",
   not EV.retries(key, site) and EV.retry_log({key: site}, added={key: now - 60})[key]["asked"] == [failure]
   and EV.retry_log({key: site}, added={key: now - 61})[key]["asked"] == [])
rc, _, err = fixture.capture(EV.cmd_note, ["--source", "taskq", "annotation"])
ok("note CLI cannot choose a protected producer", rc == 2 and "reserved" in err)
rc, _, err = fixture.capture(EV.cmd_note, ["--data", "[1]", "note"])
ok("note metadata must be an object", rc == 2 and "JSON object" in err)

old_key = "fixture/reused-name"
for when_ in (now - 4, now - 3, now - 2):
    EV.add("relay", "prior retry", db=db, kind=proto.EV_RETRY, key=old_key, site=site, t=when_)
EV.add("relay", "current retry", db=db, kind=proto.EV_RETRY, key=old_key, site=site, t=now, data=dict(added=now-1))
EV.add("relay", "retry on another machine", db=db, kind=proto.EV_RETRY, key=old_key, site="elsewhere", t=now + 1)
ok("retry budget belongs to the current task lifetime and machine; legacy unbounded reader still sees prior entries",
   EV.retries(old_key, site, now, added=now - 1) == [now] and EV.retry_times({old_key: site}, now, added={old_key: now})[old_key] == []
   and len(EV.retries(old_key, site, now)) == 4)

# concurrent writers
code = ("import sys; sys.path.insert(0, %r); import events as EV\n"
        "for i in range(50): EV.add('relay', 'w%%s-%%d' %% (sys.argv[1], i))") % HERE
ps = [subprocess.Popen([sys.executable, "-c", code, str(i)], env=os.environ) for i in range(4)]
rcs = [p.wait(timeout=120) for p in ps]
ok("4 processes × 50 rows at once: all there, no spool", rcs == [0] * 4 and len(EV.query(db, grep="^w[0-9]-")) == 200
   and not os.path.exists(EV.spool_path()))

# notes
r = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), "bin", "taskq"), "note", "fixed", "--key", "demo/c/1", "--kind", "fix",
                    "--uid", "u1", "it"], capture_output=True, text=True, env=os.environ, timeout=60)
r2 = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), "bin", "taskq"), "note", "--uid", "u1", "again"],
                    capture_output=True, text=True, env=os.environ, timeout=60)
ok("taskq note: written with key and kind (text on both sides of options); same uid ignored", r.returncode == 0 and r2.returncode == 0
   and [(x["kind"], x["msg"]) for x in EV.query(db, source="note", key="demo/c/1")] == [("fix", "fixed it")])
r = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), "bin", "taskq"), "events", "--since", "all", "--key", "demo/c/1",
                    "--json"], capture_output=True, text=True, env=os.environ, timeout=60)
js = [json.loads(x) for x in r.stdout.splitlines()]
ok("taskq events --json: one row per line with proto.EVENT_FIELDS", r.returncode == 0 and len(js) == 1
   and tuple(js[0]) == EV.proto.EVENT_FIELDS and js[0]["msg"] == "fixed it")

r = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), "bin", "taskq"), "note", "--kind", "report", "--data", '{"n": 3}',
                    "sent"], capture_output=True, text=True, env=os.environ, timeout=60)
r2 = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), "bin", "taskq"), "note", "--data", "{bad", "x"],
                    capture_output=True, text=True, env=os.environ, timeout=60)
ok("taskq note --data: stored and read back; bad JSON refused", r.returncode == 0 and r2.returncode == 2
   and [json.loads(x["data"]) for x in EV.query(db, source="note", kind="report")] == [{"n": 3}])

# taskq notify: pushes through monitor/push.py and logs a notify event
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
import push as PU  # noqa: E402
sent = []
PU.push = lambda msg, **kw: sent.append((msg, kw))
for invalid in ("null", "[]", "12", '"text"'):
    assert PU.main(["--data", invalid, "hello"]) == 2
ok("notify: non-object data rejected before sending or logging", sent == [] and not EV.query(db, source="notify"))
rc = PU.main(["--title", "T", "--kind", "report", "--data", '{"n": 5}', "hello"])
ev = EV.query(db, source="notify")
ok("taskq notify: pushed with the title, logged as a notify event with --data", rc == 0
   and sent == [("hello", dict(title="T", priority="default", tags=""))] and [(x["kind"], x["msg"]) for x in ev] == [("report", "hello")]
   and json.loads(ev[0]["data"]) == dict(n=5, title="T", priority="default"))

# progress snapshots
t0 = time.time()


def obs(key, state, word, added=1.0, **kw):
    return dict(key=key, added=added, state=state, data=dict(word=word, **kw.pop("data", {})), **kw)


fixture.submitted(db, *((k, 1.0) for k in ("k1", "k2", "a", "b", "c", "r1", "r2", "r3")))
n1 = EV.snapshot(db, [obs("k1", "running", "running", progress=0.1, site="s"), obs("k2", "queued", "pending", progress=None)], t=t0)
n2 = EV.snapshot(db, [obs("k1", "running", "running", progress=0.1, site="s"), obs("k2", "queued", "pending", progress=None)], t=t0 + 1)
n3 = EV.snapshot(db, [obs("k1", "running", "running", progress=0.2, site="s"), obs("k2", "queued", "pending", progress=None)], t=t0 + 2)
ok("progress: a row only when state, progress or site changed", (n1, n2, n3) == (2, 0, 1)
   and [r["progress"] for r in EV.progress_rows(db, key="k1")] == [0.1, 0.2])
w1 = EV.snapshot(db, [obs("k1", "claimed", "sending", progress=0.2, site="s")], t=t0 + 3)
w2 = EV.snapshot(db, [obs("k1", "claimed", "sending", progress=0.2, site="s", data=dict(epochs=3))], t=t0 + 4)
w3 = EV.snapshot(db, [obs("k1", "claimed", "running", progress=0.2, site="s")], t=t0 + 5)
ok("progress: a change of word alone (taskstate: being sent -> running) is a row too; other data alone is not", (w1, w2, w3) == (1, 0, 1))

# changes into done / failed, failures released on executors, results on the store
t1 = t0 + 100
EV.snapshot(db, [obs("a", None, "pending"), obs("b", "free", "pending"), obs("c", "done", "done")], t=t1)
EV.snapshot(db, [obs("a", "done", "done"), obs("b", "done", "done"), obs("c", "done", "done")], t=t1 + 1)
ok("transitions: from not queued (no state) or another state counts, a task's first record does not",
   sorted(c["key"] for c in EV.outcomes(db, t1)[0]) == ["a", "b"])
EV.snapshot(db, [obs("b", "failed", "failed")], t=t1 + 2)
EV.add("relay", "x failed on site-a", kind=proto.EV_FAILED, key="x", site="site-a", db=db, t=t1 + 3)
ok("outcomes: hub queue failures and failures released by an executor, oldest first",
   [(r["key"], r["site"]) for r in EV.outcomes(db, t1)[1]] == [("b", None), ("x", "site-a")])
fixture.submitted(db, ("a", 2.0))
EV.snapshot(db, [obs("b", "done", "done"), obs("a", "done", "done", added=2.0)], t=t1 + 4)
done, failed = EV.outcomes(db, t1 + 2)
ok("the exact boundary includes done to failed, failed to done counts, a reused key starts fresh",
   [(r["key"], r["t"]) for r in done] == [("b", t1 + 4)] and [r["key"] for r in failed] == ["b", "x"])
t2 = t1 + 1000


def snap(t, **words):
    EV.snapshot(db, [dict(key=k, added=1.0, state="claimed", site="s", data=dict(word=w)) for k, w in words.items()], t=t2 + t)


snap(0, r1="running", r2="running", r3="ready")
snap(10, r1="done", r2="overdue", r3="running")
snap(20, r2="back", r3="failed")
snap(30, r3="running")
R = [(r["key"], r["start"] - t2, None if r["end"] is None else r["end"] - t2, r["done"], r["cut"]) for r in EV.runs(db, t2)[0]]
ok("runs: each stretch running or overdue, oldest first; done when it went on to done or coming back, not when it failed; one "
   "still running has no end; cut when its first row already said running",
   R == [("r1", 0, 10, True, True), ("r2", 0, 20, True, True), ("r3", 10, 20, False, False), ("r3", 30, None, False, False)], R)
ok("runs: rows before since are left out, and none for no database", [r["key"] for r in EV.runs(db, t2 + 25)[0]] == ["r3"]
   and EV.runs(None, 0) == ([], []))

# compaction: only when most of the file is free pages
_cp = os.path.join(T, "compact.db")
_c = D.connect(create=True, p=_cp)
ok("compact: a database with no free pages is left alone", D.compact(_c) == 0)
_c.execute("CREATE TABLE big(x BLOB)")
_c.executemany("INSERT INTO big VALUES(?)", [(b"x" * 4000,) for _ in range(3000)])
_c.execute("DROP TABLE big")
_saved = proto.DB_COMPACT
proto.DB_COMPACT = (0.5, 1 << 20)
_n = D.compact(_c)
proto.DB_COMPACT = _saved
ok("compact: mostly free pages (a dropped table) -> VACUUM gives them back, tables kept",
   _n > 10e6 and _c.execute("PRAGMA freelist_count").fetchone()[0] == 0
   and _c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='log'").fetchone())
_c.close()

ok("schema 2: no hash table in the hub database",
   db.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='hash'").fetchone()[0] == 0)

# hub bookkeeping (hubstate.py)
import hubstate as HS  # noqa: E402
HS.put_site("a", dict(time=1, tasks={"k": {"ran": True}}))
HS.put_site("a", dict(time=2, tasks={}))
ok("sites: one row per executor, the last write wins", HS.sites() == {"a": dict(time=2, tasks={})})


def place(st):
    st.setdefault("keys", {}).setdefault("a", {})["k1"] = dict(private="mounted/p", shared=[])
    st["keys"]["a"]["k2"] = dict(private="mounted/q", shared=[])
    st["cold"] = {"a": {"v/w": 1}}
    return "out"


ok("update_relay: returns what fn returned; placements and cold paths share a transaction",
   HS.update_relay(place) == "out" and HS.relay() == dict(keys={"a": {"k1": dict(private="mounted/p", shared=[]), "k2": dict(private="mounted/q", shared=[])}},
                                                         cold={"a": {"v/w": 1}})
)


def bad(st):
    st["keys"]["a"].pop("k2")
    raise RuntimeError("half way")


try:
    HS.update_relay(bad)
except RuntimeError:
    pass
ok("update_relay: fn fails half way -> nothing changes (one transaction)", set(HS.relay()["keys"]["a"]) == {"k1", "k2"})
import relay_store as RS  # noqa: E402

# A receipt must read just its placement, even when another row cannot be decoded.
db.execute("INSERT INTO placed VALUES('b','k1','{')")
ok("a site snapshot includes all local shared-cache users and the requested metadata",
   HS.relay("keys", "cold", site="a") == dict(keys={"a": {"k1": dict(private="mounted/p", shared=[]),
                                                           "k2": dict(private="mounted/q", shared=[])}}, cold={"a": {"v/w": 1}}))
with D.tx(db):
    db.execute("UPDATE placed SET body='{' WHERE site='a' AND key='k2'")
    current = dict(claim_token="token", staged=3, accepted=True, remote_added=2.0, frozen=SA.frozen("k1"))
    db.execute("UPDATE placed SET body=? WHERE site='a' AND key='k1'", (json.dumps(current),))
    RS.fetch_receipt("a", "k1", RS.record("k1", current), connection=db)
    pending = json.loads(db.execute("SELECT body FROM placed WHERE site='a' AND key='k1'").fetchone()[0])
    ok("receipt shares the caller's transaction and cannot see unrelated placement corruption",
       pending["fetch_status"] == "pending" and "fetch_status" not in HS.relay("keys", site="a", key="k1")["keys"]["a"]["k1"])
try:
    RS.fetch_receipt("a", "k1", RS.record("k1", dict(current, staged=2)), confirmed=True)
    raise AssertionError("an old confirmation replaced the current receipt")
except RS.RelayError:
    pass
for outside in ({"b": {"k1": {}}}, {"a": {"k2": {}}}):
    try:
        HS.update_relay(lambda st: st.update(keys=outside), "keys", site="a", key="k1")
        raise AssertionError("scope violation accepted")
    except ValueError:
        pass
ok("scoped writes cannot overwrite a sibling placement or finish a different generation",
   HS.relay("keys", site="a", key="k1") == {"keys": {"a": {"k1": pending}}}
   and db.execute("SELECT COUNT(*) FROM placed WHERE body='{'").fetchone() == (2,))
db.execute("DELETE FROM placed WHERE body='{'")
HS.update_relay(lambda st: st["keys"]["a"].update(k2={}), "keys", site="a")
HS.update_relay(lambda st: st["keys"]["a"].pop("k2"), "keys", site="a", key="k2")
ok("update_relay: a dropped record goes; other records survive",
   set(HS.relay()["keys"]["a"]) == {"k1"})

# Only the serving version is readable.
db.execute("PRAGMA user_version=18")
EV.add("relay", "after newer")
ok("a control event on an unsupported database goes to the spool", "after newer" in open(EV.spool_path()).read())
db.execute(f"PRAGMA user_version={D.VERSION}")

# read-only runs (TASKQ_DRY): no database yet -> a private one, never the real path
NEW = os.path.join(T, "new", "taskq.db")
os.makedirs(os.path.dirname(NEW))
live_db = os.environ["TASKQ_DB"]
os.environ.update(TASKQ_DB=NEW, TASKQ_DRY="1")
cp = D.connect(create=True)
copy = cp.execute("PRAGMA database_list").fetchone()[2]
ok("TASKQ_DRY, no database yet: a private one at this code's schema; the real path is not made",
   copy != NEW and cp.execute("PRAGMA user_version").fetchone()[0] == D.VERSION and not os.path.exists(NEW))
with D.tx(cp):
    D.set_meta(cp, "x", "changed")
ok("TASKQ_DRY: later opens in this process (by the old path too, read-only too) and child processes get the same copy; writes stay in it",
   D.connect(p=NEW, ro=True).execute("PRAGMA database_list").fetchone()[2] == copy and os.environ["TASKQ_DB"] == copy
   and subprocess.run([sys.executable, "-c", f"import sys; sys.path.insert(0, {HERE!r}); import db; print(db.path())"],
                      capture_output=True, text=True).stdout.strip() == copy
   and not os.path.exists(NEW))
os.environ.pop("TASKQ_DRY")
D._DRY.clear()
import hashlib  # noqa: E402
from unittest import TestCase  # noqa: E402

for v in (0, 9, 15, 16, 17, 18, "damaged"):
    p = Path(T, f"test-{v}.sqlite")
    if v == "damaged":
        p.write_bytes(b"broken SQLite")
    else:
        with sqlite3.connect(p) as seed:
            seed.executescript(D.SCHEMA)
            seed.execute("INSERT INTO meta VALUES('sentinel','1')")
            seed.execute(f"PRAGMA user_version={v}")
        seed.close()
    digest = hashlib.sha256(p.read_bytes()).digest()
    for dry in ("", "1"):
        os.environ.update(TASKQ_DRY=dry, TASKQ_DB=str(p))
        for opts in ({}, dict(ro=True), dict(create=True)):
            if v != D.VERSION:
                with TestCase().assertRaises(sqlite3.DatabaseError):
                    D.connect(**opts)
                assert hashlib.sha256(p.read_bytes()).digest() == digest
            else:
                cur = D.connect(**opts)
                assert D.get_meta(cur, "sentinel") == 1
                cur.close()
        assert os.environ["TASKQ_DB"] == str(p)
    if v != "damaged":
        with sqlite3.connect(p) as verify:
            assert verify.execute("SELECT * FROM meta").fetchall() == [("sentinel", "1")]
    ok(f"schema {v}, real and dry, read and write preserve data and reject unsupported inputs", True)
os.environ.pop("TASKQ_DRY")
os.environ["TASKQ_DB"] = live_db
fixture.finish()

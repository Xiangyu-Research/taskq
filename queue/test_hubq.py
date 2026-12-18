#!/usr/bin/env python3
"""The hub queue in the hub database (qstore.DbStore) against the queue dir (qstore.FileStore):
  1. the same taskq.py commands (add, stop, take, beat, release --failed / --skip, missing, nice, resume, retry, input-ok, rm)
     run against a queue dir and against a database leave the same `status --json` (times aside);
  2. a half-made claim (made, info never written) is stale in both after the same time;
  3. hub_db() picks the database on the hub, the queue dir with TASKQ_DIR or an executor root; TASKQ_QSTORE forces either.
    python3 queue/test_hubq.py"""
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir(prefix="tqhubq")
os.environ["HOME"] = os.path.join(T, "home")
os.makedirs(os.environ["HOME"])
DATA = os.path.join(T, "data")
os.makedirs(DATA)
os.environ.update(TASKQ_DATA=DATA, TASKQ_MACHINE="hub", TASKQ_LOCK_WAIT="0.05")
for name in ("TASKQ_DIR", "TASKQ_ROOT", "TASKQ_QSTORE", "TASKQ_STATE"):
    os.environ.pop(name, None)
os.environ["TASKQ_DB"] = os.path.join(T, "hub-fixture.db")
sys.path.insert(0, HERE)
import proto  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402

ok = fixture.ok


def tq(where, *a):
    kind, path = where
    db = taskq.qstore.DbStore(path) if kind == "db" else None
    with patch.object(taskq, "TQ", path), patch.object(taskq, "_DB", db):
        rc, out, err = taskq.run(a)
    return rc, out + err


def status(where):
    rc, out = tq(where, "status", "--json")
    return S.json_in(out) if rc == 0 else out


VARIABLE = ("since", "beat", "input_since", "added", "log_age", "task_log_age", "out_age")


def norm(s):
    if not isinstance(s, dict):
        return s
    s = dict(s)
    tasks = {}
    for t in s.pop("tasks"):
        t = {k: v for k, v in t.items() if k not in VARIABLE}
        t["note"] = re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", "<time>", t.get("note") or "")
        if t.get("fail_tail"):
            t["fail_tail"] = {k: v for k, v in t["fail_tail"].items() if k not in ("time", "occurred")}
        tasks[t["key"]] = t
    s["tasks"] = tasks
    return s


def toy(f):
    return ["add", "--nice", "100", "--recipe", "toy", "ds=D113_delta", "variant=V_save", f"frag={f}"]


def script(where):
    """The same edits on either store -> the keys (k0..k3) and each command's exit code."""
    rcs = [tq(where, *toy(f))[0] for f in range(4)]
    keys = sorted(t["key"] for t in status(where)["tasks"])
    k0, k1, k2, k3 = keys
    steps = [("stop", "--why", "paused by hand", k0),
             ("take", "--worker", "siteA", k1),
             ("beat", "--worker", "siteA", k1),
             ("release", "--worker", "siteA", "--failed", "boom: exit 1", k1),
             ("take", "--worker", "siteB", k2),
             ("release", "--worker", "siteB", "--skip", "no such env here", k2),
             ("take", "--worker", "siteA", k3),
             ("missing", "--worker", "siteA", "--why", "input x not found", k3),
             ("nice", "--nice", "7", k0),
             ("resume", k0),
             ("stop", "--why", "again", k0),
             ("take", "--worker", "siteC", k2),
             ("retry", k2),
             ("input-ok", k3),
             ("take", "--worker", "siteA", k1),
             ("rm", k3)]
    for a in steps:
        rcs.append(tq(where, *a)[0])
    return keys, rcs


# ---- 1. same commands, same status ----
FQ, DB = ("files", os.path.join(T, "q1")), ("db", os.path.join(T, "q1.db"))
kf, rf = script(FQ)
kd, rd = script(DB)
sf, sd = norm(status(FQ)), norm(status(DB))
ok("the same edits on a queue dir and on the database: same exit codes", rf == rd, f"{rf} vs {rd}")
ok("... and the same status --json (times aside)", sf == sd and len(sf["tasks"]) == 3,
   [(k, f, sf["tasks"].get(k, {}).get(f), sd["tasks"].get(k, {}).get(f)) for k in set(sf["tasks"]) | set(sd["tasks"])
    for f in set(sf["tasks"].get(k, {})) | set(sd["tasks"].get(k, {})) if sf["tasks"].get(k, {}).get(f) != sd["tasks"].get(k, {}).get(f)]
   + [(f, sf[f], sd[f]) for f in sf if f != "tasks" and sf[f] != sd.get(f)])
ok("... which really holds each kind of record (stopped, failure with its tail that a later take does not claim, skip undone by retry, claim)",
   sf["tasks"][kf[0]]["state"] == "stopped" and sf["tasks"][kf[1]]["state"] == "failed" and sf["tasks"][kf[1]]["failures"] == 1
   and sf["tasks"][kf[1]]["fail_tail"] and not sf["tasks"][kf[1]]["worker"] and sf["tasks"][kf[2]]["worker"] == "siteC",
   json.dumps(sf, default=str)[:800])
c = sqlite3.connect(DB[1])
kinds = {k for (k,) in c.execute("SELECT DISTINCT kind FROM mark")}
c.close()
ok("the database keeps them as rows of the queue tables", {"stopped", "released", "failtail"} <= kinds and "failures" not in kinds, kinds)

# The final worker gate uses exactly the current claim and control records.
import io  # noqa: E402
for mode, ext in (("files", ""), ("db", ".db")):
    q = (mode, os.path.join(T, "launch-gate-" + mode + ext))
    tq(q, *toy(0))
    st = status(q)["tasks"][0]
    key = st["key"]
    env = st["spec"]["env"]
    rc, out = tq(q, "next", "--worker", "gate-worker", "--envs", ",".join(env) if isinstance(env, list) else env)
    assert rc == 0, out
    token = out.splitlines()[2]

    def gate(tok, control=None):
        with patch.object(sys, "stdin", io.StringIO(json.dumps(dict(worker="gate-worker", token=tok, control_worker_id=control)))):
            return tq(q, "launch-check", "--", key)[0]

    ok("the final launch gate allows only the original active lease",
       gate(token) == 0 and gate("older-fixture-token") == proto.EXIT["lost"])
    tq(q, "stop", key)
    ok("a stop persisted under the queue lock is checked before launch", gate(token) == proto.EXIT["refused"])
    tq(q, "resume", key)
    root = os.path.join(T, "drained-" + mode)
    override_path = os.path.join(root, proto.ROOT["overrides"])
    os.makedirs(os.path.dirname(override_path), exist_ok=True)
    with open(override_path, "w") as f:
        json.dump({"drain": {"gate-worker": {"value": "soft"}}}, f)
    with patch.dict(os.environ, {"TASKQ_ROOT": root}):
        ok("the final launch gate respects a drain that arrives during preparation", gate(token) == proto.EXIT["refused"])
        with open(override_path, "w") as f:
            json.dump({"drain": {"site-gpu": {"value": "soft"}}}, f)
        ok("a logical Slurm drain also applies at launch without blocking unrelated workers",
           gate(token, "site-gpu") == proto.EXIT["refused"] and gate(token, "site-cpu") == 0)

# ---- 2. half-made claim ----
H = ("files", os.path.join(T, "q2"))
HD = ("db", os.path.join(T, "q2.db"))
for w in (H, HD):
    tq(w, *toy(0))
key = status(H)["tasks"][0]["key"]
old = time.time() - 3600
os.makedirs(os.path.join(H[1], proto.QUEUE["claims"], proto.safe(key)))
os.utime(os.path.join(H[1], proto.QUEUE["claims"], proto.safe(key)), (old, old))
c = sqlite3.connect(HD[1])
c.execute("INSERT INTO claim(name, info, t) VALUES(?, NULL, ?)", (proto.safe(key), old))
c.commit()
c.close()
for bad_info in ("not json", "[]", "{}", '{"worker":"job","beat":"invalid"}'):
    info = os.path.join(H[1], proto.QUEUE["claims"], proto.safe(key), proto.CLAIM_INFO)
    with open(info, "w") as f:
        f.write(bad_info)
    os.utime(os.path.dirname(info), (old, old))
    with sqlite3.connect(HD[1]) as conn:
        conn.execute("UPDATE claim SET info=?", (bad_info,))
    ok("neither queue reassigns a malformed old claim as an empty directory",
       all(tq(w, "take", "--worker", "siteZ", key)[0] == 10 for w in (H, HD)))
    ok("protected malformed claim is not reported as a confirmed worker",
       all(status(w)["tasks"][0]["claim_confirmed"] is False for w in (H, HD)))
os.unlink(info)
os.utime(os.path.dirname(info), (old, old))
with sqlite3.connect(HD[1]) as conn:
    conn.execute("UPDATE claim SET info=NULL")
a, b = norm(status(H)), norm(status(HD))
ok("a claim made but never written, an hour old: the same state in both", a == b and a["tasks"][key]["state"] == b["tasks"][key]["state"], (a, b))
ok("... and the next take replaces it in the database", tq(HD, "take", "--worker", "siteZ", key)[0] == 0
   and status(HD)["tasks"][0]["worker"] == "siteZ")

def ordered_priorities(world):
    return [(t["key"], t["nice"], t["order"]) for t in status(world)["tasks"]]


for world in (H, HD):
    before = ordered_priorities(world)
    for value in (str(-(1 << 63) - 1), str(1 << 63)):
        added = tq(world, "add", "--nice", value, "--recipe", "toy", "ds=D141_delta", "variant=V_save", "frag=0")
        preview = tq(world, "nice", "-n", "--nice", value, key)
        edited = tq(world, "nice", "--nice", value, key)
        ok("add, preview, and edit reject an out-of-range priority before changing either backend",
           all(r[0] for r in (added, preview, edited)) and ordered_priorities(world) == before)

import qstore  # noqa: E402
import events  # noqa: E402

# A stopped lock holder may resume with a stale generation in memory. Exercise the
# commit boundary with the same worker name to make the token the only difference.
store = qstore.FileStore(H[1])
worker = dict(token="current", worker="w", since=time.time(), beat=time.time())
store.claim_put(key, worker)
with patch.object(taskq, "_DB", None), patch.object(taskq, "TQ", H[1]):
    with patch.object(qstore, "open", side_effect=PermissionError("retry"), create=True):
        ok("a transient info read failure does not permit reclamation", taskq.claim_state(key, None)[0] == "claimed")
    for op in ("beat", "release", "missing"):
        stale = dict(worker, token="old")
        with patch.object(taskq, "claim_info", return_value=stale):
            try:
                taskq.main([op, "--worker", "w", "--token", "old", key])
            except SystemExit as e:
                assert "claim changed" in str(e), e
            else:
                raise AssertionError("stale generation accepted")
        ok(f"stale {op} cannot modify a successor or its markers",
           store.claim(key) == worker and not store.get("released", key) and not store.get("inputs", key))
    with taskq.Lock() as writer:
        with writer.fence():
            try:
                with taskq.Lock().fence():
                    raise AssertionError("simultaneous claim publication and takeover")
            except BlockingIOError:
                ok("publication and stale-lock takeover exclude each other", True)

claims = qstore.DbStore(HD[1])

# Retry is a single control transaction: no request survives a failed local edit.
retry_store = qstore.DbStore(os.path.join(T, "isolated-retry.sqlite"))
retry_store.add_line("skips", "retry/check", "fixture")
with patch.object(taskq, "_DB", retry_store), patch.object(taskq, "here", return_value=taskq.queue_host()):
    real_keep = retry_store.keep_lines

    def interrupted_keep(*args):
        real_keep(*args)
        raise OSError("fixture write failure")

    with patch.object(retry_store, "keep_lines", side_effect=interrupted_keep):
        rc, out, err = fixture.capture(taskq.main, ["retry", "retry/check"])
    ok("retry failure rolls back both the control request and its local records",
       rc != 0 and not out and "could not save retry" in err and retry_store.lines("skips", "retry/check") == ["fixture"]
       and not events.query(retry_store.conn(), key="retry/check"))
with patch.object(taskq, "_DB", retry_store), patch.object(taskq, "here", return_value=taskq.queue_host()):
    import jobs
    stamp = time.time()
    for k in ("release/first", "release/busy"):
        retry_store.claim_put(k, dict(worker="site-res", assigned="site-res", token="fixture", since=stamp, beat=stamp))
    running = [dict(key="release/busy", step="relay_fetch", state="running")]
    with patch.object(jobs, "jobs", return_value=running):
        rc, out, err = fixture.capture(taskq.main, ["release", "--worker", "site-res", "--token", "fixture",
                                                 "release/first", "release/busy"])
    ok("bulk Hub release with a busy fetch leaves every lease intact",
       rc != 0 and "fetch still running" in err
       and retry_store.claim("release/first") and retry_store.claim("release/busy")
       and not retry_store.get("released", "release/first"))
holder = sqlite3.connect(retry_store.p, isolation_level=None)
holder.execute("BEGIN IMMEDIATE")
budget_start = time.monotonic()
try:
    with patch.object(taskq, "LOCK_WAIT", 0.04):
        with taskq._db_lock(retry_store, 1):
            raise AssertionError("body executed after an expired SQLite lock wait")
except SystemExit as e:
    ok("Hub honors a short lock deadline and preserves the default connection timeout",
       "cannot acquire the queue lock" in str(e) and time.monotonic() - budget_start < 1
       and retry_store.conn().execute("PRAGMA busy_timeout").fetchone() == (30000,))
finally:
    holder.rollback()
    holder.close()
with taskq._db_lock(retry_store, 10):
    ok("a subsequent lock still succeeds using the same connection", retry_store.conn().in_transaction)
retry_store.conn().close()


def saved_claim():
    data, made = claims.q("SELECT info, t FROM claim WHERE name=?", (proto.safe(key),)).fetchone()
    return json.loads(data), made


raw, made = saved_claim()
ok("a hub assignment stores the executor once and keeps its token", raw["assigned"] == "siteZ" and raw["token"]
   and "worker" not in raw and "host" not in raw)
original = dict(raw, worker="siteZ", host="siteZ")
row = status(HD)["tasks"][0]
ok("the claimant sees the same fields via single and batch reads", claims.claim(key) == original and
   all(row[field] == "siteZ" for field in ("worker", "host", "assigned")) and "claim_token" not in row)
claims.q("UPDATE claim SET info='[]'")
ok("invalid claim data does not lose the creation time", claims.claim(key) is None and claims.claim_made(key) == made)
claims.q("UPDATE claim SET info=?", (json.dumps(original),))
ok("an existing assignment is read untouched", claims.claim(key) == original and saved_claim() == (original, made))
assert not tq(HD, "beat", "--worker", "siteZ", key)[0]
renewed, t = saved_claim()
ok("a heartbeat removes only the two duplicate names and updates beat", t == made and renewed == dict(raw, beat=renewed["beat"])
   and renewed["beat"] > raw["beat"])
job = dict(original, worker="job1", host="node")
claims.claim_put(key, job)
ok("distinct worker and host are preserved", saved_claim() == (job, made) and claims.claim(key) == job)
claims.conn().close()

# An off/pause command committed after a scheduler observed enabled cannot admit a new claim.
blocked = ("db", os.path.join(T, "admission-switch.db"))
tq(blocked, *toy(0))
key = status(blocked)["tasks"][0]["key"]
import switches  # noqa: E402
with patch.dict(os.environ, {"TASKQ_DB": blocked[1]}):
    assert switches.queue_off() is None
    switches.put("queue", "", "off", why_="fixture pause")
    rc, why = tq(blocked, "take", "--worker", "site-res", key)
    ok("assignment checks committed queue shutdown inside its write transaction",
       rc == proto.EXIT["paused"] and "fixture pause" in why and not status(blocked)["tasks"][0]["worker"])
    switches.drop("queue")
    switches.put("pause", "site-res", "on", why_="fixture unavailable")
    rc, why = tq(blocked, "take", "--worker", "site-res", key)
    ok("an executor pause rejects new assignments and clearing it restores normal admission",
       rc == proto.EXIT["paused"] and "site-res is paused" in why)
    switches.drop("pause", "site-res")
    with patch.object(switches, "assignment_block", side_effect=sqlite3.OperationalError("fixture read unavailable")):
        rc, why = tq(blocked, "take", "--worker", "site-res", key)
        ok("unreadable current switches hold new assignments rather than assuming they are allowed",
           rc == proto.EXIT["paused"] and "controls could not be read" in why)
    assert tq(blocked, "take", "--worker", "site-res", key)[0] == 0
    switches.put("queue", "", "off")
    ok("queue off does not change an already active assignment", tq(blocked, "beat", "--worker", "site-res", key)[0] == 0)
    switches.drop("queue")

# ---- 3. hub_db() ----
probe = "import qstore; print(type(qstore.hub_db()).__name__)"


def pick(**kw):
    e = {k: v for k, v in os.environ.items() if k not in ("TASKQ_DIR", "TASKQ_ROOT", "TASKQ_QSTORE", "TASKQ_STATE")}
    e["TASKQ_DB"] = os.path.join(T, "sel.db")
    e.update(kw)
    return subprocess.run([sys.executable, "-c", probe], cwd=HERE, env=e, capture_output=True, text=True).stdout.strip()


ok("hub_db(): the database on the hub (none made yet); never with TASKQ_DIR or an executor root; TASKQ_QSTORE forces either",
   (pick(), pick(TASKQ_DIR="/x"), pick(TASKQ_ROOT="/x"), pick(TASKQ_QSTORE="files"), pick(TASKQ_DIR="/x", TASKQ_QSTORE="db"))
   == ("DbStore", "NoneType", "NoneType", "NoneType", "DbStore") and not os.path.exists(os.path.join(T, "sel.db")))

# Full and lean status must not query claims and marks per key.

store = taskq.ST()
assert isinstance(store, taskq.qstore.DbStore) and store.p == os.path.join(T, "hub-fixture.db")
tasks = [dict(key=f"cmd/{i}", order=i, nice=0, recipe="command", added=i,
              params=dict(key=f"cmd/{i}", out=f"out/{i}", done="done", cmd="true", env="base")) for i in range(100)]
store.write_tasks(tasks)
store.add_line("skips", "cmd/1", time.strftime("%F %T") + "\tw1\treason")
for full in (None, ()):
    sql = []
    store.conn().set_trace_callback(sql.append)
    result = taskq.local_status(full)
    store.conn().set_trace_callback(None)
    ok(f"status full={full}: batch reads regardless of task count", len(sql) <= 10 and len(result["tasks"]) == 100
       and all(t["state"] == "free" for t in result["tasks"]), sql[:12])
    if full is None:
        ok("batch reads retain skip records", result["tasks"][1]["skipped_by"] == ["w1"])
store.put("stopped", "cmd/1", "stop")
ok("the next call sees fresh rows", taskq.local_status(())["tasks"][1]["state"] == "stopped")

# A live queue upgrades in place. No claim data or in-flight row may change, even on the second run.

import db as D  # noqa: E402
import experiments as E  # noqa: E402
import jobs  # noqa: E402
import migrate  # noqa: E402

# A valid but older account export can lack an experiment. Its legacy row only kept recipe parameters.
legacy = qstore.DbStore(os.path.join(T, "legacy.db"))
weight = "pretrained/demo/part_0.pth"
entry = dict(id="fine", recipe="toy", params=dict(ds="X9", frag="0", inputs=[weight]),
             after=[dict(name="validate", env="base", device="cpu", cmd="true", out="x/validation", done="ok.txt",
                         inputs=["results/{model}/frag_{frag}/final.ckpt"])])
row = dict(key="X9/V_save/0", recipe="toy", params=dict(ds="X9", frag="0", place=["siteA"]), exp="fine", order=1, nice=7, added=1)
legacy.write_tasks([row])
with patch.object(taskq, "_DB", legacy), patch.dict(os.environ, TASKQ_DB=legacy.p), patch.object(migrate, "snapshot") as backup:
    for table, reason in [(None, "missing"), (dict(entry, params=dict(entry["params"], frag="1")), "changed expansion")]:
        fixture.read_tables(fixture.exp_tables(dict(extra=f"EXPERIMENTS = {[table]!r}")) if table else None)
        assert not E.errors(), E.errors()
        for apply in (False, True):
            try:
                migrate.freeze_tasks(apply)
                message = ""
            except migrate.Stop as err:
                message = str(err)
            ok(f"{reason}, apply={apply}: refuse before writing a partial definition or plan",
               "fine" in message and row["key"] in message and not backup.called and not D.get_meta(legacy.conn(), E.PLAN)
               and not taskq.find_task(row["key"]).get("spec"), message)
    fixture.read_tables(fixture.exp_tables(dict(extra=f"EXPERIMENTS = {[entry]!r}")))
    taskq._specs.clear()
    legacy.write_tasks([dict(row, params=dict(row["params"], inputs=["data/only"]))])
    try:
        migrate.freeze_tasks(True)
        message = ""
    except migrate.Stop as err:
        message = str(err)
    ok("a conflicting input override cannot silently drop the declared weight", "fine" in message and not backup.called)
    # The compiler permits nested historical outputs only between independent queue entries.
    nested = dict(tasks[1], params=dict(tasks[1]["params"], out="out/0/subdir"))
    legacy.write_tasks([row, tasks[0], nested])
    migrate.freeze_tasks(True)
    nodes = D.get_meta(legacy.conn(), E.PLAN)["nodes"]
    ok("first import preserves existing independent jobs with nested output directories", {"cmd/0", "cmd/1"} <= nodes.keys())
    fixture.read_tables(None)
    taskq._specs.clear()
    saved = taskq.spec_of(taskq.find_task(row["key"]))
    ok("restored experiment freezes its weight and validation, preserving the queued placement without the table",
       saved["place"] == ["siteA"] and saved["inputs"] == nodes[row["key"]]["spec"]["inputs"] == [weight] and nodes[row["key"]]["exp"] == "fine"
       and any(node["rule"] == "validate" and row["key"] in node["deps"] for node in nodes.values()))
legacy.conn().close()

db = store.conn()
assert taskq.run(["take", "--worker", "siteA", "--token", "original", "cmd/0"])[0] == 0
held = list(db.execute("SELECT * FROM claim"))
original = db.execute("SELECT * FROM task WHERE key='cmd/0'").fetchone()
with patch.object(migrate, "snapshot") as backup:
    migrate.freeze_tasks(False)
    ok("audit writes nothing", not backup.called and not D.get_meta(db, E.PLAN) and not store.names("deferred_spec"))
    with patch.object(store, "put", side_effect=sqlite3.OperationalError("disk full")):
        try:
            migrate.freeze_tasks(True)
        except sqlite3.OperationalError:
            pass
    ok("a failed migration rolls back the plan and every row", not D.get_meta(db, E.PLAN) and
       db.execute("SELECT count(spec) FROM task").fetchone()[0] == 0 and list(db.execute("SELECT * FROM claim")) == held)
    backup.reset_mock()
    migrate.freeze_tasks(True)
    migrate.freeze_tasks(True)
    ok("one migration, one snapshot, active task and claim retained", backup.call_count == 1 and
       db.execute("SELECT count(spec) FROM task").fetchone()[0] == 99 and list(db.execute("SELECT * FROM claim")) == held and
       db.execute("SELECT * FROM task WHERE key='cmd/0'").fetchone() == original)
with patch.object(E, "resolve_task", side_effect=AssertionError("read the recipe again")):
    taskq._specs.clear()
    ok("both held and waiting tasks read the submitted command", all(taskq.spec_of(t)["cmd"] == "true" for t in taskq.read_tasks()))
bad = taskq.find_task("cmd/1")
bad["spec"]["out"] = "../outside"
ok("a damaged frozen definition cannot escape the data directory", taskq.spec_of(bad) is None and "out" in bad["bad"])
ok("cannot change a held definition", taskq.run(["set", "cmd/0", "cmd=false"])[0] == taskq.REFUSED)
take = ["take", "--worker", "siteA", "--token"]
release = ["release", "--worker", "siteA", "--token"]
ok("a competing assignment cannot renew a different round", taskq.run(take + ["other", "cmd/0"])[0] == taskq.NOTHING)
assert taskq.run(take + ["original", "cmd/0"])[0] == 0
assert taskq.run(release + ["other", "cmd/0"])[0] == 0
ok("renew preserves the token and stale release is harmless", taskq.claim_info("cmd/0")["token"] == "original")
with patch.object(jobs, "jobs", return_value=[dict(step="relay_fetch", key="cmd/0", state="running")]):
    ok("a fetch that is committing the result holds its claim", taskq.run(release + ["original", "cmd/0"])[0] == taskq.REFUSED)
release_client = qstore.DbStore(store.p)
select = store.select
calls = []


def select_and_release(*args, **kwargs):
    yield from select(*args, **kwargs)
    if not calls:
        with patch.object(taskq, "_DB", release_client):
            calls.append(taskq.run(release + ["original", "cmd/0"])[0])


with patch.object(store, "select", side_effect=select_and_release), patch.object(E, "resolve_task", side_effect=AssertionError("read the current recipe")):
    taskq._specs.clear()
    frozen_at_read = taskq.find_task("cmd/0")
    ok("ordinary reads see the frozen definition as a second connection releases the previous claim",
       calls == [0] and taskq.spec_of(frozen_at_read)["cmd"] == "true" and not db.in_transaction)
release_client.conn().close()
ok("the original release promotes only its own frozen definition", not taskq.claim_info("cmd/0")
   and db.execute("SELECT count(spec) FROM task").fetchone()[0] == 100 and not store.names("deferred_spec"))

with patch.object(qstore.frozen, "task_json", wraps=qstore.frozen.task_json) as pack:
    ok("explicit edit refreshes only one task after release", not taskq.run(["set", "cmd/0", "cmd=false"])[0]
       and taskq.find_task("cmd/0")["spec"]["cmd"] == "false" and pack.call_count == 1)
with patch.object(store, "read_tasks", side_effect=AssertionError("loaded unrelated definitions")):
    before = db.total_changes
    assert taskq.run("nice -n --nice 5 cmd/0")[0] == 0 and db.total_changes == before
    ok("partial and repeated nice keys update only the selected priority once",
       taskq.run("nice --nice 4 cmd/0 cmd/0 absent")[0] == taskq.GONE and db.total_changes == before + 1)


def edit_during_scan(tasks):
    assert taskq.run("set cmd/0 cmd=changed")[0] == 0
    return {}


with patch.object(taskq, "facts", edit_during_scan):
    ok("removal refuses a definition replaced during file checks", taskq.run("rm cmd/0")[0] == taskq.REFUSED
       and taskq.find_task("cmd/0")["spec"]["cmd"] == "changed")

with patch.object(taskq, "spec_of", wraps=taskq.spec_of) as resolve:
    rows = taskq.local_status(snapshot={})["tasks"]
    ok("resolve each definition just once per status snapshot", len(rows) == resolve.call_count == 100)


def replace_after_check(tasks):
    key = tasks[0]["key"]
    store.put_tasks([dict(tasks[0], spec=dict(tasks[0]["spec"], out="different"))])
    return {key: dict(done=False, log_age=None, resumable=False, ran=False)}


with patch.object(taskq, "facts", replace_after_check):
    ok("a worker cannot use file checks for a same-key replacement", taskq.run("next --worker w --envs base")[0] == taskq.NOTHING)

# Exercise the public experiment submission path with a fresh hub and one selected source.
new = taskq.qstore.DbStore(os.path.join(T, "submitted.db"))
with patch.object(taskq, "_DB", new):
    assert not new.exists()
    usage_cases = [
        (["add", "--exp", "t0", "frag=0"], "use --only"),
        (["add", "--exp", "t0", "--recipe", "toy"], "exactly one"),
        (["add", "--exp", "t0", "--spec-stdin"], "exactly one"),
        (["add", "--recipe", "toy", "--only", "frag=0"], "--only is for --exp"),
        (["add", "--exp", "t0", "--only", ""], "--only needs"),
        (["submit", "--exp", ""], "nonempty experiment"),
        (["submit", "--exp="], "nonempty experiment"),
    ]
    for args, hint in usage_cases:
        rc, out, err = taskq.run(args)
        ok("usage without selection or mutation: " + repr(args),
           rc == 2 and hint in err and not out and not new.exists(), err)
    submit = ["submit", "--exp", "t0", "--only", "frag=0", "--nice", "17"]
    rc, out, err = taskq.run(submit + ["-n"])
    ok("preview leaves no queue or plan", not rc and "would add" in out and not new.exists(), err)
    rc, out, err = taskq.run(submit)
    assert not rc, (rc, out, err)
    frozen = taskq.read_tasks()
    graph = E.registered_flow(frozen)
    ok("only the selected source enters the queue, other branches are observations", len(frozen) == 1 and
       frozen[0]["nice"] == 17 and "infer/t0_f0" not in graph.external and "infer/t0_f1" in graph.external)
    with patch.object(E, "load", side_effect=AssertionError("read the table again")):
        taskq._specs.clear()
        ok("restarting without a table preserves the step placement and command", taskq.spec_of(frozen[0]) and
           E.registered_flow(frozen).instances["infer/t0_f0"].spec["step_place"] == ["site-slurm", "site-res"])
    rc, out, err = taskq.run(submit)
    ok("same plan submitted twice leaves the original order, nice and timestamp", not rc and taskq.read_tasks() == frozen, err)
    rc, out, err = taskq.run(["submit", "--exp", "t0", "--only", "frag=1", "--nice", "3"])
    ok("explicit submission activates only its own branch", not rc and len(taskq.read_tasks()) == 2 and
       "infer/t0_f1" not in E.registered_flow(taskq.read_tasks()).external, err)

fate_store = taskq.qstore.DbStore(os.path.join(T, "fate-fixture.db"))
with patch.object(taskq, "_DB", fate_store):
    assert taskq.run(toy(0))[0] == 0
    task = taskq.read_tasks()[0]
    key, added = task["key"], task["added"]
    assert taskq.run(["take", "--worker", "site-A", key])[0] == 0
    original = taskq.claim_info(key)["token"]
    ok("ordinary reassignment condition rejects a stop for a different site, generation, or token",
       not taskq.stop_if_assignment(key, "site-B", original, added, "other site") and
       not taskq.stop_if_assignment(key, "site-A", original, added + 1, "other generation") and
       not taskq.stop_if_assignment(key, "site-A", "another-claim", added, "other claim") and taskq.stopped_info(key) is None)
    ok("same-generation Slurm cutoff publishes the stop once without replacing a stop record",
       taskq.stop_if_assignment(key, "site-A", original, added, "normal worker time limit") and
       not taskq.stop_if_assignment(key, "site-A", original, added, "a replay") and
       (taskq.stopped_info(key) or "").endswith("normal worker time limit"))

import stat  # noqa: E402
private_root = os.path.join(T, "private-file-queue")
shared_data_mode = stat.S_IMODE(os.stat(DATA).st_mode)
prev_umask = os.umask(0)
try:
    private = ("file", private_root)
    assert tq(private, *toy(0))[0] == 0
    key = status(private)["tasks"][0]["key"]
    assert tq(private, "take", "--worker", "site-A", key)[0] == 0
    assert tq(private, "beat", "--worker", "site-A", key)[0] == 0
    assert tq(private, "stop", "--why", "normal pause", key)[0] == 0
    files = taskq.qstore.FileStore(private_root)
    files.add_line("skips", key, "synthetic")
    assert tq(private, "set-nice", "--nice", "2", key)[0] == 0
finally:
    os.umask(prev_umask)


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


claim = files._cd(key)
ok("new queue, claim, and stop directories are owner-only even under a permissive process umask",
   all(mode(path) == 0o700 for path in (private_root, os.path.dirname(claim), claim, files.path(proto.QUEUE["stopped"]))))
ok("queue rewrite, heartbeat and control records use owner-only files without touching shared data modes",
   all(mode(path) == 0o600 for path in (files.where(), os.path.join(claim, proto.CLAIM_INFO),
                                       files.path(proto.QUEUE["stopped"], proto.safe(key)), files.path(proto.QUEUE["skips"], proto.safe(key))))
   and mode(DATA) == shared_data_mode)

unknown_root = os.path.join(T, "unknown-file-mark")
unknown_queue = ("file", unknown_root)
assert tq(unknown_queue, *toy(0))[0] == tq(unknown_queue, *toy(1))[0] == 0
owner, peer = sorted(t["key"] for t in status(unknown_queue)["tasks"])
unknown_files = taskq.qstore.FileStore(unknown_root)
marker = unknown_files.path(proto.QUEUE["stopped"], proto.safe(owner))
os.makedirs(marker)
ok("a local unreadable control is visible without guessing whether the task may run",
   any(t["key"] == owner and t["state"] == proto.S_BAD and "unreadable" in t["note"] for t in status(unknown_queue)["tasks"]))
rc, out = tq(unknown_queue, "next", "--worker", "worker-2", "--envs", "base,fixture")
ok("the next worker skips only the task with unknown controls and claims a healthy peer", rc == 0 and out.startswith(peer + "\n")
   and unknown_files.claim(owner) is None, out)
rc, out = tq(unknown_queue, "take", "--worker", "site-res", owner)
ok("one-off take refuses rather than ignoring an unreadable control", rc == taskq.PAUSED and unknown_files.claim(owner) is None)
os.rmdir(marker)
with open(marker, "wb") as f:
    f.write(b"\xff")
rc, out = tq(unknown_queue, "next", "--worker", "worker-2", "--envs", "base,fixture")
ok("with no healthy task eligible, malformed UTF-8 gives a retryable paused result", rc == taskq.PAUSED and unknown_files.claim(owner) is None, out)
os.unlink(marker)
rc, out = tq(unknown_queue, "next", "--worker", "worker-2", "--envs", "base,fixture")
ok("normal reads allow the original task to be claimed after recovery", rc == 0 and out.startswith(owner + "\n"), out)

source_store = taskq.qstore.DbStore(os.path.join(T, "manual-source.db"))
with patch.object(taskq, "_DB", source_store):
    planned_key = next(k for k, x in E.tasks().items() if x["exp"] == "t0" and str(x["params"]["frag"]) == "0")
    args = ["add", "--nice", "0", "--recipe", "command", f"key={planned_key}", "cmd=true", "env=base", "out=fixture/wrong", "done=DIFFERENT"]
    assert taskq.run(args)[0] == 0
    before = taskq.read_tasks()
    rc, out, err = taskq.run(["add", "--exp", "t0", "--only", "frag=0"])
    ok("first registration refuses a same-key queue task producing different results",
       rc == taskq.X["spec_refused"] and "different execution definition" in err and E.saved_plan() is None and taskq.read_tasks() == before,
       (rc, out, err))

    proposal = E.compile_plan([planned_key])["nodes"][planned_key]["spec"]
    with source_store.tx():
        source_store.put_tasks([dict(before[0], recipe=proposal["recipe"], params=proposal["params"], spec=proposal)])
    same = taskq.read_tasks()
    rc, out, err = taskq.run(["add", "--exp", "t0", "--only", "frag=0"])
    ok("a queue entry with the same actual execution definition can register without a duplicate task",
       rc == 0 and taskq.read_tasks() == same and planned_key in E.saved_plan()["nodes"], (rc, out, err))

fixture.finish()

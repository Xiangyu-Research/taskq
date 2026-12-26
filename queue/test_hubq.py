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
import signal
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
from testdata import sample  # noqa: E402
import common as C  # noqa: E402
import taskq  # noqa: E402

ok = fixture.ok


def tq(where, *a):
    kind, path = where
    db = taskq.qstore.DbStore(path) if kind == "db" else None
    with patch.object(taskq, "TQ", path), patch.object(taskq, "_DB", db):
        if isinstance(a[0], dict):
            rc, messages, errors = taskq.add_tasks(list(a))
            return rc, str(messages) + str(errors)
        rc, out, err = taskq.run(a)
    return rc, out + err


def status(where):
    rc, out = tq(where, "status", "--json")
    return C.json_frame(out) if rc == 0 else out


VARIABLE = ("since", "beat", "input_since", "added", "log_age", "task_log_age", "out_age")


def norm(s):
    if not isinstance(s, dict):
        return s
    s = dict(s)
    tasks = {}
    for t in s.pop("tasks"):
        t = {k: v for k, v in t.items() if k not in VARIABLE}
        t["note"] = t.get("note") or ""
        t = {k: re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", "<time>", v) if isinstance(v, str) else v for k, v in t.items()}
        if t.get("fail_tail"):
            t["fail_tail"] = {k: v for k, v in t["fail_tail"].items() if k not in ("time", "occurred")}
        tasks[t["key"]] = t
    s["tasks"] = tasks
    return s


def toy(f):
    return [sample.row(dict(key=f"D113_delta/V_save/{f}", cmd="true", env="base", done="done", out=f"out/{f}"), nice=100)]


def script(where):
    """The same edits on either store -> the keys (k0..k3) and each command's exit code."""
    rcs = [tq(where, *toy(f))[0] for f in range(4)]
    keys = sorted(t["key"] for t in status(where)["tasks"])
    k0, k1, k2, k3 = keys
    def local(worker):
        rc, reply = tq(where, "next", "--worker", worker, "--envs", "base")
        assert not rc, reply
        return json.loads(reply)["token"]
    steps = [("stop", "--why", "paused by hand", k0),
             ("beat", "--worker", "siteA", "--token", "first", k1),
             ("release", "--worker", "siteA", "--token", "first", "--failed", "boom: exit 1", k1),
             ("release", "--worker", "siteB", "--token", "second", "--skip", "no such env here", k2),
             ("take", "--worker", "siteA", "--token", "third", k3),
             ("missing", "--worker", "siteA", "--token", "third", "--why", "input x not found", k3),
             ("nice", "7", k0),
             ("resume", k0),
             ("stop", "--why", "again", k0),
             ("take", "--worker", "siteC", k2),
             ("retry", k2),
             ("input-ok", k3),
             ("take", "--worker", "siteA", k1),
             ("rm", k3)]
    tokens = {}
    for a in steps:
        if a[0] in ("beat", "release"):
            if a[2] not in tokens:
                tokens[a[2]] = local(a[2])
            a = (*a[:4], tokens[a[2]], *a[5:])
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
   and sf["tasks"][kf[1]]["fail_tail"] and not sf["tasks"][kf[1]]["worker"] and sf["tasks"][kf[2]]["assigned"] == "siteC",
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
    token = json.loads(out.splitlines()[0])["token"]

    def gate(tok, control=None):
        with patch.object(sys, "stdin", io.StringIO(json.dumps(dict(worker="gate-worker", token=tok, control_worker_id=control)))):
            return tq(q, "launch-check", "--", key)[0]

    ok("the final launch gate allows only the original active lease",
       gate(token) == 0 and gate("older-fixture-token") == proto.EXIT["lost"])
    if mode == "files":
        interrupt = """
import os, signal, taskq
with taskq.launch_lock():
    os.kill(os.getpid(), signal.SIGTERM)
"""
        child = subprocess.run([sys.executable, "-c", interrupt], cwd=HERE, env=dict(os.environ, TASKQ_DIR=q[1], TASKQ_QSTORE=mode))
        ok("termination during the launch check releases the queue before exiting",
           child.returncode == -signal.SIGTERM and not os.path.exists(os.path.join(q[1], taskq.Q["lock"])))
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
        with open(override_path, "w") as f:
            f.write("{")
        ok("unknown drain controls block launch without losing the lease", gate(token) == proto.EXIT["refused"])
        os.unlink(override_path)
        ok("launch can retry under that lease once controls are readable", gate(token) == 0)
    tq(q, *toy(1))
    beside = os.path.join(os.path.dirname(q[1]), proto.ROOT["overrides"])
    os.makedirs(os.path.dirname(beside), exist_ok=True)
    with open(beside, "w") as f:
        json.dump({"drain": {"site-gpu": {"value": "soft"}}}, f)
    nexts = []
    for control in ("site-gpu", "site-cpu"):
        with patch.dict(os.environ, {"TASKQ_CONTROL_WORKER": control}):
            nexts.append(tq(q, "next", "--worker", "job-77", "--envs", "base")[0])
    os.unlink(beside)
    ok("next's check under the queue lock also applies a logical Slurm drain, named by the worker's template",
       nexts == [proto.EXIT["paused"], 0], nexts)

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
c.execute("INSERT INTO claim(key, info, t) VALUES(?, NULL, ?)", (key, old))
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
   and status(HD)["tasks"][0]["assigned"] == "siteZ")

def ordered_priorities(world):
    return [(t["key"], t["nice"], t["order"]) for t in status(world)["tasks"]]


for world in (H, HD):
    before = ordered_priorities(world)
    for value in (str(-(1 << 63) - 1), str(1 << 63)):
        added = tq(world, "add", "--nice", value, "--recipe", "toy", "ds=D141_delta", "variant=V_save", "frag=0")
        preview = tq(world, "nice", "-n", value, key)
        edited = tq(world, "nice", value, key)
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
        fixture.submitted(retry_store.conn(), (k, stamp - 5))
        retry_store.claim_put(k, dict(worker="site-res", assigned="site-res", token="fixture", since=stamp, beat=stamp))
    def blocked(message):
        rc, _, err = fixture.capture(taskq.main, ["release", "--worker", "site-res", "--token", "fixture",
                                                  "release/first", "release/busy"])
        return (rc != 0 and message in err and retry_store.claim("release/first")
                and retry_store.claim("release/busy") and not retry_store.get("released", "release/first"))

    jobs_dir = os.path.join(T, "fetch-jobs")
    os.mkdir(jobs_dir)
    with patch.object(taskq.cfg, "state", return_value=jobs_dir):
        jobs.write_json(jobs.path(jobs_dir, 1, "meta"), dict(id=1, name="relay_fetch:release/busy", started=stamp))
        ok("bulk Hub release with a busy fetch leaves every lease intact", blocked("fetch still running"))
        with patch.object(jobs, "ids", side_effect=PermissionError("fixture directory unreadable")):
            ok("an unreadable job directory retains all claims", blocked("cannot confirm fetch"))
        jobs.write_json(jobs.path(jobs_dir, 1, "pid"), [])
        ok("an unreadable fetch PID retains all claims", blocked("cannot confirm fetch"))
        jobs.write_json(jobs.path(jobs_dir, 1, "pid"), dict(main=[61023, 123], wrapper=[61024, 123]))
        with patch.object(jobs.C, "proc_stat", side_effect=PermissionError("fixture process unreadable")):
            ok("an unreadable process retains all claims", blocked("cannot confirm fetch"))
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
    data, made = claims.q("SELECT info, t FROM claim WHERE key=?", (key,)).fetchone()
    return json.loads(data), made


raw, made = saved_claim()
ok("a hub assignment stores the executor once and keeps its token",
   set(raw) == {"assigned", "token", "since"} and raw["assigned"] == "siteZ" and raw["token"])
row = status(HD)["tasks"][0]
alias = proto.safe(key)
claims.put("skips", key, "first\n")
claims.put("skips", alias, "second\n")
with claims.status_reads():
    ok("only the assignment identifies the executor, without exposing its token",
       claims.claim(key) == raw and row["assigned"] == "siteZ" and all(row[field] is None for field in ("worker", "host", "beat"))
       and "claim_token" not in row)
    ok("a filename alias cannot inherit another task's assignment or marks in the same snapshot",
       alias != key and claims.claim(alias) is None and claims.lines("skips", key) == ["first"] and claims.lines("skips", alias) == ["second"])
claims.drop("skips", alias)
ok("deleting the alias leaves the original key intact", claims.lines("skips", key) == ["first"] and claims.no_claim(alias))
claims.drop("skips", key)
claims.q("UPDATE claim SET info='[]'")
ok("invalid claim data does not lose the creation time", claims.claim(key) is None and saved_claim() == ([], made))
claims.q("UPDATE claim SET info=?", (json.dumps(raw),))
ok("an existing assignment is read untouched", claims.claim(key) == raw and saved_claim() == (raw, made))
ok("a heartbeat cannot replace the hub assignment or change its start time",
   tq(HD, "beat", "--worker", "siteZ", "--token", raw["token"], key)[0] == 0 and saved_claim() == (raw, made))
for token in ([], ["--token", "superseded"]):
    tq(HD, "release", "--worker", "siteZ", *token, "--skip", "old attempt", key)
    ok("a missing or superseded token cannot release the assignment or publish a skip",
       saved_claim() == (raw, made) and not claims.lines("skips", key) and not claims.get("released", key))
job = dict(worker="job1", host="node", token="local", since=made, beat=time.time())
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
       rc == proto.EXIT["paused"] and "fixture pause" in why and not status(blocked)["tasks"][0]["assigned"])
    switches.drop("queue")
    switches.put("pause", "site-res", "on", why_="fixture unavailable")
    rc, why = tq(blocked, "take", "--worker", "site-res", key)
    ok("an executor pause rejects new assignments and clearing it restores normal admission",
       rc == proto.EXIT["paused"] and "site-res is pausing" in why)
    switches.drop("pause", "site-res")
    with patch.object(switches, "assignment_block", side_effect=sqlite3.OperationalError("fixture read unavailable")):
        rc, why = tq(blocked, "take", "--worker", "site-res", key)
        ok("unreadable current switches hold new assignments rather than assuming they are allowed",
           rc == proto.EXIT["paused"] and "controls could not be read" in why)
    assert tq(blocked, "take", "--worker", "site-res", "--token", "current", key)[0] == 0
    switches.put("queue", "", "off")
    ok("queue off does not change an already active assignment", tq(blocked, "beat", "--worker", "site-res", "--token", "current", key)[0] == 0)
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
tasks = [dict(sample.row(dict(key=f"cmd/{i}", out=f"out/{i}", done="done", cmd="true", env="base"), i), added=i) for i in range(100)]
store.put_tasks(tasks)
try:
    store.put_tasks([dict(tasks[0], nice=42)])
except sqlite3.IntegrityError:
    ok("a duplicate insert cannot replace a frozen task", store.read_tasks(keys=["cmd/0"])[0] == [tasks[0]])
else:
    raise AssertionError("frozen task was replaced")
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

from unittest.mock import patch  # noqa: E402
db = store.conn()
bad = taskq.find_task("cmd/1")
bad["spec"]["out"] = "../outside"
ok("a damaged frozen definition cannot escape the data directory", taskq.spec_of(bad) is None and "out" in bad["bad"])
with patch.object(store, "read_tasks", side_effect=AssertionError("loaded unrelated definitions")):
    before = db.total_changes
    assert taskq.run("nice -n 5 cmd/0")[0] == 0 and db.total_changes == before
    ok("partial and repeated nice keys update only the selected priority once",
       taskq.run("nice 4 cmd/0 cmd/0 absent")[0] == taskq.GONE and db.total_changes == before + 1)


def edit_during_scan(tasks):
    edited = taskq.find_task("cmd/0")
    edited["spec"]["cmd"] = "changed"
    with store.tx():
        store.remove_tasks([edited["key"]])
        store.put_tasks([edited])
    return {}


with patch.object(taskq, "facts", edit_during_scan):
    ok("removal refuses a definition replaced during file checks", taskq.run("rm cmd/0")[0] == taskq.REFUSED
       and taskq.find_task("cmd/0")["spec"]["cmd"] == "changed")

with patch.object(taskq, "spec_of", wraps=taskq.spec_of) as resolve:
    rows = taskq.local_status(snapshot={})["tasks"]
    ok("resolve each definition just once per status snapshot", len(rows) == resolve.call_count == 100)


def replace_after_check(tasks):
    key = tasks[0]["key"]
    with store.tx():
        store.remove_tasks([key])
        store.put_tasks([dict(tasks[0], spec=dict(tasks[0]["spec"], out="different"))])
    return {key: dict(done=False, log_age=None, resumable=False, ran=False)}


with patch.object(taskq, "facts", replace_after_check):
    ok("a worker cannot use file checks for a same-key replacement", taskq.run("next --worker w --envs base")[0] == taskq.NOTHING)

fate_store = taskq.qstore.DbStore(os.path.join(T, "fate-fixture.db"))
with patch.object(taskq, "_DB", fate_store):
    assert taskq.add_tasks(toy(0))[0] == 0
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
    token = taskq.qstore.FileStore(private_root).claim(key)["token"]
    assert tq(private, "beat", "--worker", "site-A", "--token", token, key)[0] == 0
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
ok("the next worker skips only the task with unknown controls and claims a healthy peer", rc == 0 and json.loads(out.splitlines()[0])["key"] == peer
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
ok("normal reads allow the original task to be claimed after recovery", rc == 0 and json.loads(out.splitlines()[0])["key"] == owner, out)


# ---- leases: only the current token edits a lease, on both stores; one call with several keys is judged key by key ----
def snapshot(where):
    kind, path = where
    if kind == "db":
        with sqlite3.connect(path) as c:
            tables = [t for t, in c.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            return {t: sorted(map(repr, c.execute(f"SELECT * FROM {t}"))) for t in tables}
    out = {}
    for dp, dirs, files in os.walk(path):
        dirs[:] = [x for x in dirs if x != proto.QUEUE["lock"]]
        for f in files:
            with open(os.path.join(dp, f), "rb") as fh:
                out[os.path.relpath(os.path.join(dp, f), path)] = fh.read()
    return out


def store_of(where):
    return taskq.qstore.DbStore(where[1]) if where[0] == "db" else taskq.qstore.FileStore(where[1])


def claim_next(where, *exclude):
    rc, out = tq(where, "next", "--worker", "W", "--envs", "base", *(["--exclude", *exclude] if exclude else []))
    return json.loads(out.splitlines()[0])["token"] if rc == 0 else None


def age(where, key, seconds):
    st = store_of(where)
    st.claim_put(key, dict(st.claim(key), beat=time.time() - seconds))


def skip_lines(where, key):
    return store_of(where).lines("skips", key)


for where in (("files", os.path.join(T, "lease-files")), ("db", os.path.join(T, "lease.db"))):
    kind = where[0]
    for f in range(2):
        assert tq(where, *toy(f))[0] == 0
    ka, kb = sorted(t["key"] for t in status(where)["tasks"])
    t1 = claim_next(where, kb)
    age(where, ka, 1800)
    t2 = claim_next(where, kb)
    ok(f"{kind}: same worker name, same task: two leases T1 then T2", t1 and t2 and t1 != t2 and store_of(where).claim(ka)["token"] == t2)
    age(where, ka, 600)
    before = snapshot(where)
    attempts = [("T1", ["--token", t1]), ("no token", []), ("empty token", ["--token", ""]), ("wrong token", ["--token", "not-" + t2]),
                ("other worker", ["--token", t2])]
    ops = [("beat", ["--strict"]), ("beat", []), ("release", []), ("release", ["--failed", "late"]), ("release", ["--skip", "no fit"]),
           ("missing", ["--why", "gone"])]
    for name, who in attempts:
        worker = "V" if name == "other worker" else "W"
        for op, extra in ops:
            rc, out = tq(where, op, "--worker", worker, *who, *extra, ka)
            refused = rc == taskq.REFUSED if name in ("no token", "empty token") else True
            ok(f"{kind}: {name} {op} {' '.join(extra)}: no side effect on T2" + (", refused" if refused and name in ("no token", "empty token") else ""),
               refused and snapshot(where) == before, (rc, out))
    ok(f"{kind}: T2 renews", tq(where, "beat", "--worker", "W", "--token", t2, "--strict", ka)[0] == 0
       and time.time() - store_of(where).claim(ka)["beat"] < 10)
    rc, _ = tq(where, "release", "--worker", "W", "--token", t2, "--failed", "this round failed", ka)
    after = snapshot(where)
    rc2, _ = tq(where, "release", "--worker", "W", "--token", t2, "--failed", "this round failed", ka)
    ok(f"{kind}: T2 releases once; a replay after a lost reply records nothing more",
       rc == rc2 == 0 and store_of(where).claim(ka) is None and store_of(where).get("failtail", ka) and snapshot(where) == after)

    tq(where, "retry", ka)
    ta, tb = claim_next(where, kb), claim_next(where, ka)
    old_b = store_of(where).claim(kb)
    age(where, ka, 600)
    rc, out = tq(where, "beat", "--worker", "W", "--token", ta, "--strict", ka, kb)
    ok(f"{kind}: beat --strict with one key's token over two keys renews that key, reports the other lost and leaves its lease",
       rc == proto.EXIT["lost"] and out.split() == [kb] and time.time() - store_of(where).claim(ka)["beat"] < 10
       and store_of(where).claim(kb) == old_b, (rc, out))
    rc, out = tq(where, "release", "--worker", "W", "--token", ta, "--skip", "no fit", ka, kb)
    ok(f"{kind}: release --skip with one key's token over two keys skips and releases only that key",
       rc == 0 and store_of(where).claim(ka) is None and len(skip_lines(where, ka)) == 1
       and store_of(where).claim(kb) == old_b and not skip_lines(where, kb), (rc, out))

    tq(where, "retry", ka)
    tc = claim_next(where, kb)
    held = store_of(where).claim(ka)
    with patch.object(taskq, "write_fail_tail", return_value=False):
        rc, _ = tq(where, "release", "--worker", "W", "--token", tc, "--failed", "boom", "--skip", "no fit", ka)
    ok(f"{kind}: a failure record that cannot be saved writes no skip and keeps the lease",
       rc == taskq.REFUSED and store_of(where).claim(ka) == held and not skip_lines(where, ka))
    with patch.object(taskq, "_finish_lease", side_effect=OSError("fixture: release write failed")):
        rc, _ = tq(where, "release", "--worker", "W", "--token", tc, "--skip", "no fit", ka)
    left = len(skip_lines(where, ka))
    ok(f"{kind}: a release that fails after the skip keeps the lease", rc == taskq.REFUSED and store_of(where).claim(ka) == held
       and left == (0 if kind == "db" else 1), left)
    rc, _ = tq(where, "release", "--worker", "W", "--token", tc, "--skip", "no fit", ka)
    ok(f"{kind}: the retry releases and leaves one skip line", rc == 0 and store_of(where).claim(ka) is None
       and len(skip_lines(where, ka)) == 1, skip_lines(where, ka))

fixture.finish()

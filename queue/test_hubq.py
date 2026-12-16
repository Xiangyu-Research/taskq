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

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir(prefix="tqhubq")
os.environ["HOME"] = os.path.join(T, "home")
os.makedirs(os.environ["HOME"])
DATA = os.path.join(T, "data")
os.makedirs(DATA)
os.environ.update(TASKQ_DATA=DATA, TASKQ_MACHINE="hub", TASKQ_LOCK_WAIT="0.05")
os.environ.pop("TASKQ_QSTORE", None)
sys.path.insert(0, HERE)
import proto  # noqa: E402
import spec as S  # noqa: E402

ok = fixture.ok


def env_of(where):
    """Environment of a taskq.py run on the hub queue kept in a dir (files) or a database file (db)."""
    kind, p = where
    if kind == "files":
        return dict(os.environ, TASKQ_DIR=p, TASKQ_QSTORE="files")
    return dict(os.environ, TASKQ_DIR=os.path.join(T, "unused_q"), TASKQ_QSTORE="db", TASKQ_DB=p)


def tq(where, *a):
    r = fixture.run(os.path.join(HERE, "taskq.py"), *a, env=env_of(where))
    return r.returncode, r.stdout + r.stderr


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
            t["fail_tail"] = {k: v for k, v in t["fail_tail"].items() if k != "time"}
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
kinds = {k for (k,) in c.execute("SELECT DISTINCT kind FROM mark")} | {k for (k,) in c.execute("SELECT DISTINCT kind FROM line")}
c.close()
ok("the database keeps them as rows of the queue tables", {"stopped", "released", "failtail"} <= kinds and "failures" not in kinds, kinds)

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
a, b = norm(status(H)), norm(status(HD))
ok("a claim made but never written, an hour old: the same state in both", a == b and a["tasks"][key]["state"] == b["tasks"][key]["state"], (a, b))
ok("... and the next take replaces it in the database", tq(HD, "take", "--worker", "siteZ", key)[0] == 0
   and status(HD)["tasks"][0]["worker"] == "siteZ")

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
import taskq  # noqa: E402
store = taskq.ST()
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

fixture.finish()

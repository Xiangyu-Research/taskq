#!/usr/bin/env python3
"""Exercise real schema upgrades, stamp checks, rollback boundaries and active-worker safety."""
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch, Mock

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
from testdata import fixture  # noqa: E402


fixture.use()
T = fixture.tmpdir(prefix="tqm")
HOME = os.environ["HOME"] = os.path.join(T, "home")
os.makedirs(HOME)
os.environ.pop("TASKQ_AGENT_HOME", None)
STATE = os.path.join(HOME, ".taskq", "hub", "state")  # testdata .taskq.toml state
os.environ["TASKQ_DB"] = os.path.join(STATE, "taskq.db")
os.environ.pop("TASKQ_STATE", None)
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import proto  # noqa: E402

import common as C  # noqa: E402
import migrate as MG  # noqa: E402
import db as D  # noqa: E402

F, Q, sf = proto.FORMAT, proto.QUEUE, proto.safe
ok = fixture.ok
SNAPS = os.path.join(STATE, proto.SNAPSHOTS)
HUB_STAMP = os.path.join(STATE, proto.FORMAT_FILE)
DBP = D.path()
ROOTS = {n: os.path.join(T, "roots", n) for n, m in M.MACHINES.items() if m.get("root")}
for n, root in ROOTS.items():
    M.MACHINES[n]["root"] = root


write = fixture.write


def run(*args):
    # Use real stamp reads in temp roots, substituting only the SSH transport.
    def local(name, cmd, timeout):
        r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout, r.stderr
    with patch("common.run_on", local):
        return fixture.capture(MG.main, list(args))


# the format stamp helpers (the check on: TASKQ_FORMAT_ANY=0)
os.environ["TASKQ_FORMAT_ANY"] = "0"
FP = os.path.join(T, "fmt", proto.FORMAT_FILE)
why = C.format_problem(FP)
ok(f"format stamp: none -> format 0, the check says run taskq self migrate ({why})",
   C.format_on_disk(FP) == 0 and "no stamp" in why and "taskq self migrate" in why and not os.path.exists(FP))
ok("format stamp: fresh (nothing from an older taskq) -> stamped with this code's format, fine",
   C.format_problem(FP, fresh=True) is None and Path(FP).read_text() == f"{proto.FORMAT}\n")
write(FP, f"{proto.FORMAT + 1}\n")
why = C.format_problem(FP, fresh=True)
ok(f"format stamp: newer than the code -> says update taskq; fresh never overwrites a stamp ({why})",
   "newer than this taskq" in why and Path(FP).read_text() == f"{proto.FORMAT + 1}\n")
write(FP, "x\n")
ok("format stamp: unreadable -> None, the check says so", C.format_on_disk(FP) is None and "cannot read" in C.format_problem(FP))
os.environ["TASKQ_FORMAT_ANY"] = "1"
ok("format stamp: TASKQ_FORMAT_ANY=1 (tests) turns the check off", C.format_problem(FP) is None)
os.environ["TASKQ_FORMAT_ANY"] = "0"
os.environ["TASKQ_ROOT"] = "/r/x"
ok("format stamp: in a root it is <root>/state/format (proto.ROOT format)", C.format_path() == "/r/x/" + proto.ROOT["format"])
del os.environ["TASKQ_ROOT"]
ok("format stamp: on the hub it is <state dir>/format", C.format_path() == os.path.join(STATE, proto.FORMAT_FILE))
os.environ["TASKQ_FORMAT_ANY"] = "1"


write(HUB_STAMP, f"{F}\n")
for root in ROOTS.values():
    write(os.path.join(root, proto.ROOT["format"]), f"{F}\n")

r = fixture.run(os.path.join(CORE, "bin", "taskq"), "self", "migrate", "--help")
ok("migrate help", not r.returncode and "--apply" in r.stdout and "--list" in r.stdout)
r = fixture.run(os.path.join(CORE, "bin", "taskq"), "self", "migrate", "--apply", "--list")
ok("exclusive modes", r.returncode == 2)

stamp = os.path.join(ROOTS["site-res"], proto.ROOT["format"])
claim = Path(write(os.path.join(ROOTS["site-res"], proto.ROOT["queue"], Q["claims"], "a", proto.CLAIM_INFO), '{"token":"held"}'))
for version, why in [(F + 1, "newer"), (0, "older taskq"), ("bad", "unreadable")]:
    write(stamp, f"{version}\n")
    rc, out, err = run("--apply")
    ok(f"refuse format {version} before writing", rc == 1 and why in out + err and not os.path.exists(DBP), (out, err))
write(stamp, f"{F}\n")
with patch.object(MG, "read_root", return_value="cannot read its root"):
    ok("unreachable root blocks changes", "cannot apply yet" in run()[1] and run("--apply")[0] == 1 and not os.path.exists(DBP))
with MG.pass_lock():
    ok("a scheduling pass blocks changes", run("--apply")[0] == 1 and not os.path.exists(DBP))

made = []
for _ in range(proto.SNAPSHOT_KEEP + 1):
    made.append(os.path.basename(MG.snapshot(STATE, proto.FORMAT, lambda _: None)))
    time.sleep(0.01)
left = sorted(os.listdir(SNAPS))
ok(f"snapshots: only the newest {proto.SNAPSHOT_KEEP} stay, by time not by label, no half-written one ({left})",
   left == sorted(made[-proto.SNAPSHOT_KEEP:]) and not any(x.endswith(proto.TMP) for x in left))


# Retention must never discard the fresh rollback point on a clock correction.
unrelated = Path(SNAPS, "operator-backup")
unrelated.mkdir()
with patch.object(MG.time, "strftime", return_value="20000101-000000"):
    rollback = Path(MG.snapshot(STATE, proto.FORMAT, lambda _: None))
ok("retention keeps the new rollback point and operator data after a clock correction",
   rollback.is_dir() and unrelated.is_dir()
   and (rollback / proto.FORMAT_FILE).read_text() == f"{F}\n")
unrelated.rmdir()


def dbv(v=None):
    """The hub database's schema; with v: set it to v (each time on its own connection, closed after)."""
    c = sqlite3.connect(DBP, isolation_level=None)
    try:
        if v is not None:
            c.execute(f"PRAGMA user_version={v}")
        return c.execute("PRAGMA user_version").fetchone()[0]
    finally:
        c.close()


rc, out, err = run()
ok(f"no hub database yet: listed with the schema --apply makes, nothing made ({out.strip()[-300:]})",
   rc == 0 and f"hub database {DBP}: none yet, --apply brings it to schema {D.VERSION}" in out and not os.path.exists(DBP))
rc, out, err = run("--apply")
ok(f"... --apply makes it, alone ({out.strip()[-300:]} {err.strip()[-300:]})",
   rc == 0 and f"hub database {DBP}: schema {D.VERSION}" in out and dbv() == D.VERSION)
os.remove(DBP)
sqlite3.connect(DBP).close()
rc, out, err = run("--apply")
ok("an existing empty database is initialized like a missing one", rc == 0 and dbv() == D.VERSION, (out, err))
dbv(0)
rc, out, err = run("--apply")
ok("an unversioned database with tables is refused", rc == 1 and "tables with no schema version" in out + err and dbv() == 0)
c9 = sqlite3.connect(DBP, isolation_level=None)
fixture.schema14(c9)
c9.executescript("""
ALTER TABLE stored ADD COLUMN t REAL NOT NULL;
ALTER TABLE mark ADD COLUMN t REAL NOT NULL;
CREATE TABLE line(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, t REAL NOT NULL);
CREATE TABLE notice(name TEXT PRIMARY KEY, text TEXT NOT NULL, since TEXT NOT NULL, at TEXT, push INTEGER NOT NULL DEFAULT 0);
INSERT INTO notice VALUES('board', 'the board is stale', '2026-11-20 10:00:05', NULL, 1);
INSERT INTO notice VALUES('later', 'look at run 2', '2026-11-20 10:00:00', '2026-11-20 12:00:00', 0);
INSERT INTO problem VALUES('notice:board', '{"msg": "the board is stale", "level": "normal", "first": "2026-11-20 10:00", "notified": true}');
INSERT INTO switch VALUES('hold', 'lprob/*', 'on', 0, NULL, '', '');
INSERT INTO switch VALUES('gpu_pad', 'site-slurm', 'off', 0, NULL, '', '');
INSERT INTO switch VALUES('drain', 'site-res', 'on', 0, NULL, '', '');
PRAGMA user_version=9;""")
c9.close()
t9 = Path(DBP).read_bytes()
with patch.dict(MG.DB_STEPS, {11: ("interrupted", Mock(side_effect=sqlite3.OperationalError("interrupted")))}):
    rc, _, err = run("--apply")
    ok("a failure during step 11 rolls all the way back to schema 9",
       rc == 1 and "interrupted" in err and dbv() == 9 and t9 == Path(DBP).read_bytes(), err)
rc, out, err = run()
ok(f"a schema 9 hub database: listed with what --apply would change, nothing changed ({out.strip()[-500:]})",
   rc == 0 and f"schema 9, --apply brings it to schema {D.VERSION}" in out and "2 notices become posted problems (board, later)" in out
   and "2 hold / GPU pad off switches removed" in out and t9 == Path(DBP).read_bytes() and dbv() == 9)
os.environ["TASKQ_DRY"] = "1"
cd = D.connect(create=True)
dry = (cd.execute("PRAGMA user_version").fetchone()[0], sorted(r[0] for r in cd.execute("SELECT id FROM problem")))
cd.close()
dry_p = os.environ["TASKQ_DB"]
del os.environ["TASKQ_DRY"]
os.environ["TASKQ_DB"] = DBP
c9 = sqlite3.connect(DBP)
real_tabs = {r[0] for r in c9.execute("SELECT name FROM sqlite_master WHERE type='table'")}
c9.close()
ok(f"... a read-only command (TASKQ_DRY) reads it through a private copy upgraded to schema {D.VERSION}, the database itself untouched ({dry} {dry_p})",
   dry == (D.VERSION, ["posted:board", "posted:later"]) and dry_p != DBP and dbv() == 9 and "notice" in real_tabs)
n = set(os.listdir(SNAPS))
rc, out, err = run("--apply")
c9 = sqlite3.connect(DBP)
pr = {i: json.loads(b) for i, b in c9.execute("SELECT id, body FROM problem")}
sw = sorted(r[0] for r in c9.execute("SELECT name FROM switch"))
tabs = {r[0] for r in c9.execute("SELECT name FROM sqlite_master WHERE type='table'")}
c9.close()
bd, lt = pr.get("posted:board", {}), pr.get("posted:later", {})
ok(f"... --apply: a snapshot, schema {D.VERSION}, notices are posted problems (text, first, notified, push, --at as its after kept), "
   f"hold and GPU pad switches gone, the notice table dropped ({out.strip()[-300:]} {err.strip()[-300:]} {pr} {sw})",
   rc == 0 and set(os.listdir(SNAPS)) - n and dbv() == D.VERSION and set(pr) == {"posted:board", "posted:later"}
   and bd.get("msg") == "the board is stale" and bd.get("first") == "2026-11-20 10:00" and bd.get("notified") is True
   and bd.get("push") is True and bd.get("posted") == "2026-11-20 10:00:05" and bd.get("after") == 0
   and lt.get("push") is False and lt.get("after") == 120 and lt.get("notified") is False
   and sw == ["drain"] and "notice" not in tabs)
dbv(8)
n = len(os.listdir(SNAPS))
rc, out, err = run("--apply")
ok(f"... one older than MIN_SCHEMA: --apply refuses, no snapshot, its schema left ({out.strip()[-300:]} {err.strip()[-300:]})",
   rc == 1 and "run self migrate of an older taskq first" in out + err and len(os.listdir(SNAPS)) == n and dbv() == 8)
dbv(D.VERSION + 1)
n = len(os.listdir(SNAPS))
rc, out, err = run("--apply")
ok(f"... one newer than this code: --apply refuses, no snapshot, its schema left ({out.strip()[-300:]} {err.strip()[-300:]})",
   rc == 1 and "newer than this code's" in out + err and len(os.listdir(SNAPS)) == n and dbv() == D.VERSION + 1)

dbv(D.VERSION)
before = Path(DBP).read_bytes(), os.listdir(SNAPS)
rc, out, err = run("--apply")
ok("second migration changes nothing", rc == 0 and "nothing to do" in out and before == (Path(DBP).read_bytes(), os.listdir(SNAPS)))
ok("no rewriting of executor claims", claim.read_text() == '{"token":"held"}')

# A filename containing "__" does not say which occurrences encode slashes.
c = sqlite3.connect(":memory:", isolation_level=None)
c.executescript(D.SCHEMA)
fixture.schema14(c)
c.executescript("""
INSERT INTO task VALUES('x__/a',3,1,NULL,'ws','{}',NULL,10);
INSERT INTO claim VALUES('x____a','{"assigned":"s","token":"lease","since":11,"beat":12,"worker":"s","host":"s"}',11);
INSERT INTO placed VALUES('s','x__/a','{"claim_token":"lease","staged":12}');
INSERT INTO mark VALUES('stopped','x____a','reason'),('failed','plan__only','failure'),
                       ('released','past__only','old'),('released','unowned','expired');
INSERT INTO progress(t,key,state) VALUES(9,'x__/a','done'),(11,'x__/a','running'),(10,'past/only','done');
UPDATE progress SET data='{"word":"done, coming back","epochs":4}' WHERE t=11;
INSERT INTO stored VALUES('x__/a');
""")
D.set_meta(c, "ws:/plan", {"steps": [{"key": "plan/only"}]})
before = list(c.iterdump())
MG.db_15(c, print, True)
ok("schema 15 preview checks ownership without writing", list(c.iterdump()) == before)
for sql, reason in [
        ("UPDATE task SET recipe='toy'", "not a workspace task"),
        ("UPDATE task SET exp='other'", "not a workspace task"),
        ("UPDATE meta SET v='{}'", "cannot recover task identities"),
        ("UPDATE claim SET info='{\"assigned\":\"s\"}'", "missing its token"),
        ("UPDATE claim SET name='lost__key'", "no recorded task key"),
        ("INSERT INTO mark VALUES('stopped','lost__key','reason')", "no recorded task key"),
        ("INSERT INTO task VALUES('x/__a',4,1,NULL,'ws','{}',NULL,12)", "ambiguous task keys")]:
    c.execute("SAVEPOINT malformed")
    c.execute(sql)
    error = ""
    try:
        MG.upgrade_db(c, print)
    except MG.Stop as exc:
        error = str(exc)
    ok(f"refuse unsafe migration ({sql})", reason in error and D.user_version(c) == 14, error)
    c.execute("ROLLBACK TO malformed")
    c.execute("RELEASE malformed")
MG.upgrade_db(c, print)
key, raw, at = c.execute("SELECT key,info,t FROM claim").fetchone()
ok("restore raw keys without changing a running assignment or its placement",
   (key, json.loads(raw), at) == ("x__/a", dict(assigned="s", token="lease", since=11), 11)
   and c.execute("SELECT body FROM placed").fetchone()[0] == '{"claim_token":"lease","staged":12}')
ok("bind marks using queue, plan or historical identity and retire only unowned releases",
   set(c.execute("SELECT * FROM mark")) == {("stopped", "x__/a", "reason"), ("failed", "plan/only", "failure"),
                                           ("released", "past/only", "old")})
ok("progress history uses stable codes and retains other metrics",
   json.loads(c.execute("SELECT data FROM progress WHERE t=11").fetchone()[0]) == dict(word="back", epochs=4))
ok("only snapshots of the current submission inherit its added time",
   list(c.execute("SELECT t,added FROM progress ORDER BY t")) == [(9, None), (10, None), (11, 10)])
c.close()

# Schema 16: retired task fields leave Hub tasks and frozen plans; placements keep theirs, so one with a constraining value stops the step.
import frozen  # noqa: E402
c = sqlite3.connect(":memory:", isolation_level=None)
c.executescript(D.SCHEMA)
c.execute("PRAGMA user_version=15")
old = dict(place=None, hours=None, resume=None, resumable=False)
params = dict(ws="/w", step="s1", n=1, place=None)
spec = dict(key="w/1", recipe=proto.WS_RECIPE, exp=None, ws="/w", cmd="true", params=dict(params), res=dict(mem="4G", cpus=2), **old)
task = dict(key="w/1", recipe=proto.WS_RECIPE, exp=None, params=params, spec=spec)
c.execute("INSERT INTO task VALUES(?,?,?,?,?,?)", ("w/1", 1, 0, json.dumps(params), frozen.task_json(task), 5.0))
c.execute("INSERT INTO task VALUES('w/2',2,0,'{}',NULL,6.0)")
D.set_meta(c, "ws:/w", dict(steps=[dict(spec, plan_id="v1")], needs={}))
for held in (dict(hours=4), dict(place=["gpu1"]), dict(resumable=True), dict(res=dict(cpus=2))):
    c.execute("DELETE FROM placed")
    c.execute("INSERT INTO placed VALUES('s','w/2',?)", (json.dumps(dict(frozen=dict(version=1, store=dict(key="w/2", **held)))),))
    before = list(c.iterdump())
    error = ""
    try:
        MG.upgrade_db(c, print)
    except MG.Stop as exc:
        error = str(exc)
    ok(f"schema 16 stops while a placement still carries {sorted(held)} ({error})",
       "w/2 on s" in error and list(c.iterdump()) == before and D.user_version(c) == 15)
listed = os.path.join(T, "listed.db")
c.execute("VACUUM INTO ?", (listed,))
with patch.object(D, "path", return_value=listed):
    rc, out, err = run()
    rc2, out2, err2 = run("--apply")
lc = sqlite3.connect(listed)
ok("schema 16 refusal in the listing: says it cannot apply yet and why, changes nothing; --apply refuses",
   rc == 0 and "cannot apply yet" in out and "w/2 on s" in out and "(listed only, nothing changed)" in out
   and rc2 == 1 and "w/2 on s" in out2 + err2 and D.user_version(lc) == 15 and list(lc.iterdump()) == before, (out, out2, err2))
lc.close()
c.execute("DELETE FROM placed")
spec3 = dict(key="w/3", recipe=proto.WS_RECIPE, exp=None, ws="/w", cmd="true", params=dict(ws="/w", step="s3", n=1), res=dict(mem="4G"), **old)
task3 = dict(key="w/3", recipe=proto.WS_RECIPE, exp=None, params=spec3["params"], spec=spec3)
c.execute("INSERT INTO task VALUES(?,?,?,?,?,?)", ("w/3", 3, 0, json.dumps(spec3["params"]), frozen.task_json(task3), 7.0))
inert = json.dumps(dict(claim_token="lease", frozen=dict(version=1, store=spec3, worker={k: v for k, v in spec3.items() if k != "place"})))
c.execute("INSERT INTO placed VALUES('s','w/2',?)", (json.dumps(dict(frozen=dict(version=1, store=dict(key="w/2")))),))
c.execute("INSERT INTO placed VALUES('s','w/3',?)", (inert,))
task3_before = c.execute("SELECT params,spec FROM task WHERE key='w/3'").fetchone()
said = []
MG.upgrade_db(c, said.append)
ok("schema 16 lets placements whose retired fields are only null or false through, leaving the placement and its Hub task as they were",
   c.execute("SELECT body FROM placed WHERE key='w/3'").fetchone() == (inert,)
   and c.execute("SELECT params,spec FROM task WHERE key='w/3'").fetchone() == task3_before
   and any("1 placed" in m for m in said), said)
params2, raw = c.execute("SELECT params,spec FROM task WHERE key='w/1'").fetchone()
got = frozen.unpack_task(dict(task, params=json.loads(params2)), json.loads(raw))
step = D.get_meta(c, "ws:/w")["steps"][0]
ok("schema 16 strips place, hours, resume and res.cpus fields from Hub tasks, their parameters and frozen plans",
   D.user_version(c) == D.VERSION and json.loads(params2) == dict(ws="/w", step="s1", n=1)
   and got == dict(key="w/1", recipe=proto.WS_RECIPE, exp=None, ws="/w", cmd="true", params=dict(ws="/w", step="s1", n=1), res=dict(mem="4G"))
   and step == dict(key="w/1", recipe=proto.WS_RECIPE, exp=None, ws="/w", cmd="true", params=dict(ws="/w", step="s1", n=1), res=dict(mem="4G"),
                   plan_id="v1")
   and c.execute("SELECT spec FROM task WHERE key='w/2'").fetchone() == (None,))
c.close()

# Schema 17: a pause row from before it (value on: the older meaning, its tasks already handed back and no contact) is kept as it was.
c = sqlite3.connect(":memory:", isolation_level=None)
c.executescript(D.SCHEMA)
c.execute("PRAGMA user_version=16")
c.executemany("INSERT INTO switch VALUES(?,?,?,?,?,?,?)", [("pause", "site-res", "on", 5.0, None, "maint", "u"),
                                                           ("drain", "site-res", "on", 6.0, None, "", "u")])
said = []
MG.DB_STEPS[17][1](c, said.append, True)
ok("schema 17 listing names the earlier pauses and changes nothing",
   "1 earlier pauses kept" in said[0] and "site-res" in said[0] and c.execute("SELECT value FROM switch WHERE name='pause'").fetchone() == ("on",), said)
MG.upgrade_db(c, print)
ok("schema 17 keeps an earlier pause as it was (kept: no contact, nothing brought back), with its time and reason; a drain is untouched",
   D.user_version(c) == 17 and sorted(c.execute("SELECT name,value,t,why FROM switch")) == [("drain", "on", 6.0, ""), ("pause", "kept", 5.0, "maint")])
c.close()

ENVX = {k: v for k, v in os.environ.items() if k not in ("TASKQ_DIR", "TASKQ_STATE", "TASKQ_DATA", "TASKQ_ROOT", "TASKQ_MACHINE")}
ENVX["TASKQ_FORMAT_ANY"] = "0"
WR = os.path.join(T, "wroot")  # an executor root as a worker of this code sees it
os.makedirs(os.path.join(WR, proto.ROOT["data"], proto.TASK_LOGS))
os.makedirs(os.path.join(WR, proto.ROOT["state"]))
write(os.path.join(WR, proto.ROOT["queue"], Q["tasks"]),
      json.dumps(__import__("testdata.sample", fromlist=["row"]).row(dict(key="D9/V/0", env="base", cmd="true", out="run", done="done"))) + "\n")


def worker_next():
    r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", "w1", "--envs", "base,alt,alt2"],
                       env=dict(ENVX, TASKQ_ROOT=WR, TASKQ_MACHINE="site-res"), capture_output=True, text=True, timeout=120)
    return r.returncode, r.stdout + r.stderr


rc, o = worker_next()
ok(f"worker next of this code on a root without a stamp: exit 12 (paused, an exit code it already has), says run taskq self "
   f"migrate, claims nothing ({rc} {o.strip()[-200:]})",
   rc == proto.EXIT["paused"] and "taskq self migrate" in o and not os.path.exists(os.path.join(WR, proto.ROOT["queue"], Q["claims"], sf("D9/V/0"))))
write(os.path.join(WR, proto.ROOT["format"]), f"{proto.FORMAT + 1}\n")
rc, o = worker_next()
ok(f"... on a root in a newer format: also paused, says update taskq ({o.strip()[-120:]})", rc == proto.EXIT["paused"] and "newer" in o)
write(os.path.join(WR, proto.ROOT["format"]), f"{proto.FORMAT}\n")
rc, o = worker_next()
ok(f"... stamped with this code's format: claims ({rc} {o.strip()[-200:]})", rc == 0 and o.startswith('{"key":"D9/V/0",'))

OH = os.path.join(T, "oldhub")  # a hub state dir from before stamps, with its database
OHDB = os.path.join(OH, proto.DB)
os.makedirs(OH)
con = sqlite3.connect(OHDB)
con.executescript(D.SCHEMA)
fixture.schema14(con)
con.commit()
con.close()
with open(OHDB, "rb") as f:
    OHDB_BYTES = f.read()
r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "internal", "pass", "--why", "test"], env=dict(ENVX, TASKQ_STATE=OH, TASKQ_DB=OHDB),
                   capture_output=True, text=True, timeout=300)
with open(OHDB, "rb") as f:
    same = f.read() == OHDB_BYTES
ok(f"a pass on a hub without a stamp: exit 1, says run taskq self migrate, the database untouched (its schema not migrated), "
   f"no queue made, no stamp written ({r.returncode} {r.stderr.strip()[-300:]})",
   r.returncode == 1 and "Scheduling stopped" in r.stderr and "taskq self migrate" in r.stderr and same
   and not os.path.exists(os.path.join(OH, "taskq")) and not os.path.exists(os.path.join(OH, proto.FORMAT_FILE)))
r = subprocess.run([sys.executable, os.path.join(HERE, "relay.py"), "stage", "site-res", "D9/V/0", "--nice", "0"],
                   env=dict(ENVX, TASKQ_STATE=OH, TASKQ_DB=OHDB), capture_output=True, text=True, timeout=300)
ok(f"relay stage (a step a pass queues) on that hub: exit 1, not run ({r.returncode} {r.stderr.strip()[-200:]})",
   r.returncode == 1 and "not run" in r.stderr and "taskq self migrate" in r.stderr)

import relay as RLY  # noqa: E402
BSRC = os.path.dirname(write(os.path.join(T, "bsrc", "x.txt"), "x"))
FRESH = os.path.join(T, "roots", "fresh")
saved = M.MACHINES["hub"]["root"]
M.MACHINES["hub"]["root"] = FRESH
try:
    RLY.deploy("hub", "bfresh", BSRC)
    first = C.format_on_disk(os.path.join(FRESH, proto.ROOT["format"]))
    os.remove(os.path.join(FRESH, proto.ROOT["format"]))
    RLY.deploy("hub", "bfresh2", BSRC)
    again = os.path.exists(os.path.join(FRESH, proto.ROOT["format"]))
finally:
    M.MACHINES["hub"]["root"] = saved
ok(f"relay deploy making a new root stamps it with this code's format; an existing root is left to self migrate ({first} {again})",
   first == proto.FORMAT and not again)

fixture.finish()

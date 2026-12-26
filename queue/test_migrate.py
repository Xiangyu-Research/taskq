#!/usr/bin/env python3
"""Exercise database refusal, stamp checks, rollback boundaries and active-worker safety."""
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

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
sys.path.insert(0, os.path.join(CORE, "monitor"))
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


offline = Path(T, "offline")
stamp7 = offline / proto.ROOT["format"]
write(stamp7, "7\n")
(offline / "data").mkdir()
(offline / "tmp").mkdir()
tasks = offline / proto.ROOT["queue"] / Q["tasks"]
write(tasks, '{"key":"busy","order":1,"nice":0}\n')
for pending in ("queue", "unknown", "claim", "copies"):
    if pending != "queue":
        tasks.write_text("")
        item = {"unknown": offline / "data/mounted/unknown", "claim": offline / "queue" / Q["claims"] / "busy",
                "copies": offline / proto.ROOT["copies"] / "left"}[pending]
        write(item, "evidence")
    try:
        MG.offline(offline, True)
        raise AssertionError(pending)
    except MG.Stop:
        assert stamp7.read_text() == "7\n"
    if pending != "queue":
        item.unlink()
MG.offline(offline, False)
assert stamp7.read_text() == "7\n"
MG.offline(offline, True)
assert stamp7.read_text() == f"{proto.FORMAT}\n"
MG.offline(offline, True)
ok("a drained root is upgraded explicitly, queue and unknown ownership prevent switching", True)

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
for version in (0, 9, 15, 16, 17, 18):
    dbv(version)
    before = Path(DBP).read_bytes(), os.listdir(SNAPS)
    rc, out, err = run()
    apply, _, error = run("--apply")
    ok(f"schema {version}: preview, apply and snapshot retention agree, bytes unchanged",
       (rc == apply == 0 and "nothing to do" in out if version == 17 else rc == apply == 1 and "cannot apply yet" in err)
       and before == (Path(DBP).read_bytes(), os.listdir(SNAPS)), (out, err, error))
Path(DBP).write_bytes(b"corrupt database")
ok("damage never initializes an empty queue", run("--apply")[0] == 1 and Path(DBP).read_bytes() == b"corrupt database")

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
con.execute("PRAGMA user_version=14")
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

def offline_hub(version):
    """Exercise Hub conversion and rollback at the last durable boundary before new work."""
    import shutil
    from contextlib import closing
    import jobs
    import telemetry
    home = Path(T, f"hub-{version}")
    with patch.dict(os.environ, TASKQ_STATE=str(home), TASKQ_DB=str(home / proto.DB), TASKQ_FORMAT_ANY="0"):
        with closing(D.connect(create=True)) as conn:
            fixture.submitted(conn, ("chain@1", 12))
            conn.execute("UPDATE task SET params=?", (json.dumps(dict(ws="/chain", step=1, n=2)),))
            conn.execute("INSERT INTO claim VALUES('chain@1','{}',12)")
            conn.execute("INSERT INTO switch(name,target,value,t) VALUES('pause','site-res','on',9)")
        directory = str(home / proto.JOBS)
        meta = jobs.path(directory, 1, "meta")
        write(meta, json.dumps(dict(id=1, started=10, name="relay_stage:x")))
        rc = jobs.path(directory, 1, "rc")
        jobs.write_json(rc, dict(rc=1, ended=15))
        old = jobs.get(directory, 1)["ref"] if version == 9 else "1:10"
        if version == 9:
            jobs.write_json(rc, dict(rc=1, ended=15, retried=old))
        update = dict(phase="copying", moved=500, traffic=500, total=500, round=1, confirmed=0, stream_started=10,
                      receiving=False, channel="site-res")
        jobs.write_json(jobs.path(directory, 1, "xfer"), jobs.merge(dict(model=proto.XFER_MODEL, started=10), update, 12, 12))
        positions = {old: [500, True]}
        zeros = {}
        stage = [dict(outcome=o) for o in ("deferred", "cancelled", "checked", "refused", "delivered")]
        stage.extend(dict(body=b, outcome="delivered") for b in ("none", "empty"))
        fetch = [dict(outcome=o, body="none") for o in ("published", "partial")]
        for jid, end in enumerate(stage + fetch, 2):
            step = "relay_stage" if jid < 2 + len(stage) else "relay_fetch"
            write(jobs.path(directory, jid, "meta"), json.dumps(dict(id=jid, started=10, step=step,
                  name=f"{step}:k{jid}", key=f"k{jid}", to="site-res", claim_token="fixture")))
            jobs.write_json(jobs.path(directory, jid, "rc"), dict(rc=0, ended=15))
            key = jobs.get(directory, jid)["ref"] if version == 9 else f"{jid}:10"
            positions[key] = [0, True]
            # Format 7 only created the counters when a byte stream was observed.
            snap = dict(started=10, model=2, last=15.03, wait=None, **end)
            if version != 7:
                snap.update(sent=0, traffic_bins=[])
            path = jobs.path(directory, jid, "xfer")
            jobs.write_json(path, snap)
            zeros[path] = snap
        bucket = telemetry.bucket_key(telemetry.HOUR, 15)
        usage = dict(traffic={"hub": {"site-res": 500}})
        with closing(D.connect()) as conn:
            D.set_meta(conn, proto.TRAFFIC_CURSOR, dict(jobs=positions))
            D.set_meta(conn, bucket, usage)
        C.write_format(version)
        MG.offline(None, False)
        assert "attempt" not in jobs.read_json(meta)
        assert all(jobs.read_json(p) == snap for p, snap in zeros.items())
        with D.reader() as conn:
            assert D.get_meta(conn, proto.TRAFFIC_CURSOR)["jobs"] == positions
        try:
            MG.offline(None, True)
        except MG.Stop:
            pass
        else:
            raise AssertionError("live claim allowed")
        assert C.format_on_disk() == version and not (home / proto.SNAPSHOTS).exists()
        with closing(D.connect()) as conn:
            conn.execute("DELETE FROM claim")
        assert C.format_problem()
        path = next(iter(zeros))
        key = next(k for k in positions if k != old)

        def refuse(sample, cursor):
            jobs.write_json(path, sample)
            with closing(D.connect()) as conn:
                D.set_meta(conn, proto.TRAFFIC_CURSOR, dict(jobs=cursor))
            _, report, _ = fixture.capture(MG.offline, None, False)
            assert "'unsettled traffic': [2]" in report, report
            try:
                MG.offline(None, True)
            except MG.Stop:
                pass
            else:
                raise AssertionError("ambiguous counters accepted")
            assert C.format_on_disk() == version and jobs.read_json(path) == sample
            assert not (home / proto.SNAPSHOTS).exists()

        refuse(zeros[path], positions | {key: [123, True]})
        if version == 7:
            refuse(zeros[path], {k: v for k, v in positions.items() if k != key})
            for value in ([0, False], [False, True], [0, 1]):
                refuse(zeros[path], positions | {key: value})
            for invalid in (dict(started=9), dict(model=1), dict(last=9), dict(last=120), dict(outcome=None),
                            dict(sent=0), dict(traffic_bins=[]), dict(bytes={}), dict(streams={"11": [1, 0, True, 1]}),
                            dict(confirmed=1), dict(body="shared", outcome="delivered"),
                            dict(outcome="published", body="none"), dict(outcome="checked", body="none"),
                            dict(outcome="cancelled", body=None)):
                refuse(zeros[path] | invalid, positions)
            terminal = jobs.path(directory, 2, "rc")
            os.unlink(terminal)
            with patch.object(time, "time", return_value=15):
                refuse(zeros[path], positions)
            for rc, end in ((1, 15), (0, 8), (0, 1e12)):
                jobs.write_json(terminal, dict(rc=rc, ended=end))
                refuse(zeros[path], positions)
            jobs.write_json(terminal, dict(rc=0, ended=15))
            meta2 = Path(jobs.path(directory, 2, "meta"))
            raw = meta2.read_bytes()
            jobs.write_json(meta2, dict(json.loads(raw), attempt="a"*24))
            refuse(zeros[path], positions)
            meta2.write_bytes(raw)
        else:
            refuse({k: v for k, v in zeros[path].items() if k not in ("sent", "traffic_bins")}, positions)
        jobs.write_json(path, zeros[path])
        with closing(D.connect()) as conn:
            D.set_meta(conn, proto.TRAFFIC_CURSOR, dict(jobs=positions))
        with patch.object(C, "write_format", side_effect=OSError("power loss")):
            try:
                MG.offline(None, True)
            except OSError as e:
                assert str(e) == "power loss"
            else:
                raise AssertionError("missed interruption")
        original, = (home / proto.SNAPSHOTS).iterdir()
        attempt = jobs.attempt(jobs.get(directory, 1, strict=True))
        before = os.stat(meta)
        normalized = {p: os.stat(p) for p in zeros}
        for p, snap in zeros.items():
            assert jobs.read_json(p) == dict(snap, sent=0, traffic_bins=[])
        with closing(D.connect()) as conn:
            pause = D.get_meta(conn, "pause:site-res")
            assert pause
        assert C.format_on_disk() == version
        MG.offline(None, True)
        MG.offline(None, True)
        assert C.format_on_disk() == F and not C.format_problem()
        assert os.path.samestat(before, os.stat(meta))
        row = jobs.get(directory, 1, strict=True)
        assert jobs.attempt(row) == attempt and bool(row.get("retried")) == (version == 9)
        with closing(D.connect()) as conn:
            assert D.get_meta(conn, "pause:site-res") == pause
            assert all(os.path.samestat(st, os.stat(p)) for p, st in normalized.items())
            rows = jobs.jobs(directory, strict=True)
            expected = {j["attempt"]: [500 if j["id"] == 1 else 0, True] for j in rows}
            assert D.get_meta(conn, proto.TRAFFIC_CURSOR)["jobs"] == expected
            telemetry.record(conn, 16, {}, rows, directory)
            assert D.get_meta(conn, proto.TRAFFIC_CURSOR)["jobs"] == expected
            assert D.get_meta(conn, bucket) == usage
        jobs.prune(directory, now=16 + proto.JOB_KEEP)
        assert jobs.jobs(directory) == [row] and not any(os.path.exists(p) for p in zeros)
        ok(f"format {version} settled traffic survives upgrade, first accounting and pruning", True)
        with closing(D.connect()) as conn:
            assert conn.execute("SELECT * FROM mark").fetchall() == [(proto.ADVANCE, "chain@1", "unverified")]
        for file in (proto.DB, proto.FORMAT_FILE):
            shutil.copy2(original / file, home / file)
        assert C.format_on_disk() == version and C.format_problem()
        with closing(D.connect(ro=True)) as conn:
            assert conn.execute("SELECT key,added FROM task").fetchall() == [("chain@1", 12)]
            assert not conn.execute("SELECT * FROM mark").fetchall()
        ok(f"offline Hub {version}: blocked, interrupted, repeated, restored before first new write", True)


for source_format in (7, 8, 9):
    offline_hub(source_format)

fixture.finish()

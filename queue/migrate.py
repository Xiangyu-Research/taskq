"""taskq self migrate: check every on-disk format and upgrade the hub database.

Changing a root format requires an explicit migration in the release that introduces it.
Current executors only need the format check. No queue or running worker is switched here.
"""
import argparse
import contextlib
import json
import os
import re
from pathlib import Path
import tempfile
import shutil
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import common as C  # noqa: E402

safe = proto.safe


class Stop(Exception):
    """Refuse an unsafe upgrade."""


# ---------------- hub database steps: schema -> (what, fn(db, say, dry)) bringing schema - 1 to it, all in one transaction
# Dry runs report the first pending change without executing it.
def db_10(db, say, dry):
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
    import problems as PR
    rows = db.execute("SELECT name, text, since, at, push FROM notice ORDER BY name").fetchall()
    old = {pid: json.loads(b) for pid, b in db.execute("SELECT id, body FROM problem WHERE id LIKE 'notice:%'")}
    sw = db.execute("SELECT name, target FROM switch WHERE name IN ('hold', 'gpu_pad')").fetchall()
    say(f"{len(rows)} notices become posted problems" + (f" ({', '.join(r[0] for r in rows)})" if rows else "")
        + f"; {len(sw)} hold / GPU pad off switches removed" + (f" ({', '.join(f'{n} {t}' for n, t in sw)})" if sw else ""))
    if dry:
        return
    for name, text, since, at, push in rows:
        o = old.get("notice:" + name, {})
        t = time.mktime(time.strptime(at, "%Y-%m-%d %H:%M:%S")) if at else None
        pid, body = PR.posted_problem(name, text, o.get("first") or since[:16], t, bool(push), since, bool(o.get("notified")))
        db.execute("INSERT OR REPLACE INTO problem(id, body) VALUES(?, ?)", (pid, json.dumps(body, ensure_ascii=False)))
    db.execute("DELETE FROM problem WHERE id LIKE 'notice:%'")
    db.execute("DELETE FROM switch WHERE name IN ('hold', 'gpu_pad')")
    db.execute("DROP TABLE notice")


def db_11(db, say, dry):
    """Keep the existing assignments, their task definitions and deferred records untouched."""
    import db as D
    import frozen
    busy = {name for name, in db.execute("SELECT name FROM claim")}
    plans = [k for k, in db.execute("SELECT k FROM meta") if frozen.is_plan(k)]
    lines = db.execute("SELECT kind,name,body FROM line ORDER BY id").fetchall()
    say(f"compact unclaimed definitions and {len(plans)} plans, keep {len(busy)} claims, merge {len(lines)} lines into marks")
    if dry:
        return

    # Each file-backed skip record is one text file per task. Use the same representation on the hub.
    db.execute("ALTER TABLE stored DROP COLUMN t")
    db.execute("ALTER TABLE mark DROP COLUMN t")
    db.executemany("INSERT INTO mark(kind,name,body) VALUES(?,?,?) ON CONFLICT(kind,name) DO UPDATE SET body=body || excluded.body",
                   [(kind, name, body + "\n") for kind, name, body in lines])
    db.execute("DROP TABLE line")

    rows = db.execute("SELECT key,exp,recipe,params,spec FROM task WHERE spec IS NOT NULL").fetchall()
    for key, exp, recipe, params, spec in rows:
        if safe(key) not in busy:
            task = dict(key=key, exp=exp, recipe=recipe, params=json.loads(params), spec=json.loads(spec))
            db.execute("UPDATE task SET spec=? WHERE key=?", (frozen.task_json(task), key))
    for k in plans:
        D.set_meta(db, k, D.get_meta(db, k))


def submitted_tasks(db):
    import frozen
    for key, recipe, exp, params, raw in db.execute("SELECT key,recipe,exp,params,spec FROM task WHERE spec IS NOT NULL").fetchall():
        t = dict(key=key, recipe=recipe, exp=exp, params=json.loads(params))
        s = frozen.unpack_task(t, json.loads(raw))
        if s and s.get("plan_id"):
            yield dict(t, spec=s)


def db_12(db, say, dry):
    """Convert only Hub definitions. Executor copies, claims and signed placements are immutable."""
    import base64
    import db as D
    import frozen
    import shlex
    import ws

    def convert(s):
        if not s or not s.get("plan_id"):
            return
        marker = shlex.quote(ws.done_rel(s["params"]["step"]))
        end = f" && mkdir -p {proto.WS_DONE} && : > {marker}.part && mv -f {marker}.part {marker}"
        match = re.fullmatch(r'bash -c "\$\(printf %s ([A-Za-z0-9+/=]+) \| base64 -d\)"' + re.escape(end), s["cmd"])
        if not match:
            raise Stop(f"unknown step launcher for {s['key']}; refusing to guess")
        s["cmd"] = base64.b64decode(match[1], validate=True).decode()
        s["params"] = {k: s["params"][k] for k in ("ws", "n", "step", "mounted", "name", "label") if k in s["params"]}

    plans = {k[len(frozen.WS_PREFIX):]: D.get_meta(db, k) for k, in db.execute("SELECT k FROM meta") if frozen.is_plan(k)}
    for path, plan in plans.items():
        for dep, n in plan["needs"].items():
            if dep not in plans or len(plans[dep]["steps"]) != n:
                raise Stop(f"missing or changed prerequisite {dep} for {path}")
            plan["needs"][dep] = ws.version(plans[dep])
        for s in plan["steps"]:
            convert(s)
        if not dry:
            D.set_meta(db, ws.plan_key(path), plan)
    count = 0
    for t in submitted_tasks(db):
        s = t["spec"]
        convert(s)
        s["out_gb"] = proto.OUT_GB  # the copy is now measured at dispatch
        count += 1
        if not dry:
            t["params"] = s["params"]
            db.execute("UPDATE task SET params=?,spec=? WHERE key=?", (json.dumps(t["params"]), frozen.task_json(t), t["key"]))
    say(f"bind prerequisites in {len(plans)} plans and restore literal commands in {count} Hub tasks")


def db_13(db, say, dry):
    """The old template expansion context can still contain an entire encoded launcher."""
    import db as D
    import frozen
    count = 0
    for k, in db.execute("SELECT k FROM meta").fetchall():
        if frozen.is_plan(k):
            plan = D.get_meta(db, k)
            stale = [s for s in plan["steps"] if s.get("plan_id") and "names" in s]
            if stale and not dry:
                for s in stale:
                    del s["names"]
                D.set_meta(db, k, plan)
    for task in submitted_tasks(db):
        if "names" in task["spec"]:
            count += 1
            if not dry:
                del task["spec"]["names"]
                db.execute("UPDATE task SET spec=? WHERE key=?", (frozen.task_json(task), task["key"]))
    say(f"remove obsolete template fields from {count} Hub tasks and their frozen plans")


def db_14(db, say, dry):
    """Collapse old placement paths without changing the signed spec, claim or publication receipts."""
    rows = db.execute("SELECT site,key,body FROM placed").fetchall()
    for site, key, raw in rows:
        row = json.loads(raw)
        spec = row.get("frozen", {}).get("store", {})
        out = spec.get("out")
        if (not out or os.path.dirname(out) != proto.WS_COPIES or row.get("outs") != [out]
                or row.get("cleanup") != [out] or row.get("inputs")):
            raise Stop(f"{site}/{key}: cannot identify private workspace")
        shared = set(row["views"]) | {p for p in row["placed"] if not C.under(p, out)}
        if any(os.path.dirname(p) != proto.WS_COPIES or not os.path.basename(p).startswith("input-") for p in shared):
            raise Stop(f"{site}/{key}: unknown shared path")
        for field in ("recipe", "params", "inputs", "views", "placed", "outs", "cleanup", "files"):
            row.pop(field, None)
        # No measured baseline or full digest exists for an already running copy.
        # Reserve its full growth budget and refuse resends until the next fresh stage.
        row.update(private=out, shared=sorted(shared))
        if not dry:
            db.execute("UPDATE placed SET body=? WHERE site=? AND key=?", (json.dumps(row), site, key))
    if not dry:
        db.execute("DROP TABLE IF EXISTS linkset")
    say(f"compact {len(rows)} placements and retire per-file lists")


def db_15(db, say, dry):
    """Restore exact task keys from recorded identities. A filename alone cannot distinguish '/' from '__'."""
    import frozen
    import qstore

    bad = db.execute("SELECT key FROM task WHERE recipe IS NOT ? OR exp IS NOT NULL LIMIT 1", (proto.WS_RECIPE,)).fetchone()
    if bad:
        raise Stop(f"{bad[0]}: not a workspace task")
    owners = {}

    def record(key):
        owners.setdefault(safe(key), set()).add(key)

    for key, in db.execute("SELECT key FROM task UNION SELECT key FROM placed"):
        record(key)
    for plan, raw in db.execute("SELECT k,v FROM meta WHERE k GLOB ?", (frozen.WS_PREFIX + "*",)):
        try:
            for step in frozen.unpack_plan(json.loads(raw))["steps"]:
                record(step["key"])
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            raise Stop(f"{plan}: cannot recover task identities from frozen plan ({e})") from None
    # Removed tasks can still have release notes. History is authoritative only
    # for names without a live owner or a frozen plan.
    missing = {name for name, in db.execute("SELECT name FROM mark UNION SELECT name FROM claim")} - owners.keys()
    if missing:
        for key, in db.execute("SELECT key FROM stored UNION SELECT key FROM progress UNION SELECT key FROM intent UNION SELECT key FROM log"):
            if key and safe(key) in missing:
                record(key)

    def resolve(kind, name):
        keys = owners.get(name)
        if not keys:
            if kind == "released":
                return None  # historical release note with no remaining task, placement or plan
            raise Stop(f"{kind}/{name}: no recorded task key")
        if len(keys) != 1:
            raise Stop(f"{kind}/{name}: ambiguous task keys {sorted(keys)}")
        return next(iter(keys))

    claims = []
    for name, raw in db.execute("SELECT name,info FROM claim"):
        info = qstore.parse_claim(raw)
        if info and info.get("assigned"):
            if not isinstance(info.get("token"), str) or not info["token"].strip():
                raise Stop(f"{name}: assignment missing its token")
            if any(info.get(k) and info[k] != info["assigned"] for k in ("worker", "host")):
                raise Stop(f"{name}: conflicting assignment identities")
            raw = qstore.claim_json(info)
        claims.append((resolve("claim", name), raw, name))
    marks, retired = [], []
    for kind, name in db.execute("SELECT kind,name FROM mark"):
        key = resolve(kind, name)
        if key is None:
            retired.append((kind, name))
        else:
            marks.append((key, kind, name))
    say(f"restore task keys for {len(claims)} claims and {len(marks)} marks, retire {len(retired)} orphan release notes")
    if dry:
        return
    db.executemany("UPDATE claim SET name=?,info=? WHERE name=?", claims)
    db.executemany("UPDATE mark SET name=? WHERE kind=? AND name=?", marks)
    db.executemany("DELETE FROM mark WHERE kind=? AND name=?", retired)
    db.execute("ALTER TABLE claim RENAME COLUMN name TO key")
    db.execute("ALTER TABLE mark RENAME COLUMN name TO key")
    db.execute("ALTER TABLE task DROP COLUMN exp")
    db.execute("ALTER TABLE task DROP COLUMN recipe")
    db.execute("ALTER TABLE progress ADD COLUMN added REAL")
    db.execute("UPDATE progress SET added=task.added FROM task WHERE progress.key=task.key AND progress.t>=task.added")
    # Historical snapshots recorded human-facing labels. Freeze this translation
    # here so future wording changes cannot change the interpretation of old runs.
    words = {"being sent": "sending", "done, coming back": "back", "missing inputs": "missing",
             "spec unreadable": "bad", "last observation expired": "unobserved", "waiting there": "ready",
             "not sent yet": "pending", "not queued yet": "planned"}
    db.execute("""UPDATE progress SET data=json_set(data,'$.word',words.value)
                  FROM json_each(?) AS words
                  WHERE words.key=CASE WHEN json_valid(data) THEN json_extract(data,'$.word') END""",
               (json.dumps(words),))
    db.execute("DROP TABLE stored")


RETIRED_FIELDS = ("place", "hours", "resume", "resumable")
INERT = (None, False, "", [], {})


def live_retired(s):
    """Retired fields of one definition whose value still constrains something -> {field: value}."""
    if not isinstance(s, dict):
        return {}
    out = {k: s[k] for k in RETIRED_FIELDS if s.get(k) not in INERT}
    for d in (s, s.get("params")):
        if isinstance(d, dict) and isinstance(d.get("res"), dict) and d["res"].get("cpus") not in INERT:
            out["res.cpus"] = d["res"]["cpus"]
    if isinstance(s.get("params"), dict) and s["params"].get("place") not in INERT:
        out["params.place"] = s["params"]["place"]
    return out


def _retire(s):
    """Remove retired fields from one definition in place -> whether any was there."""
    if not isinstance(s, dict):
        return False
    hit = [k for k in RETIRED_FIELDS if k in s]
    for k in hit:
        del s[k]
    for d in (s, s.get("params")):
        if isinstance(d, dict) and isinstance(d.get("res"), dict) and "cpus" in d["res"]:
            del d["res"]["cpus"]
            hit.append("res.cpus")
    p = s.get("params")
    if isinstance(p, dict) and "place" in p:
        del p["place"]
        hit.append("params")
    return bool(hit)


def db_16(db, say, dry):
    """A placement keeps its frozen definition (its executor copy and placement identity depend on it): one with a retired value
    that constrains something is recalled first; one with only null values keeps them, and so does its Hub task."""
    import copy
    import db as D
    import frozen
    held, kept = [], set()
    for site, key, raw in db.execute("SELECT site,key,body FROM placed"):
        copies = [(json.loads(raw).get("frozen") or {}).get(x) for x in ("store", "worker")]
        if any(live_retired(s) for s in copies):
            held.append(f"{key} on {site}")
        elif any(_retire(copy.deepcopy(s)) for s in copies):
            kept.add(key)
    if held:
        raise Stop(f"{len(held)} placements still carry place, hours, resume or res.cpus values ({', '.join(sorted(held)[:5])}): "
                   "move them back to the Hub or let them finish, then migrate")
    count = 0
    for key, params, raw in db.execute("SELECT key,params,spec FROM task").fetchall():
        if key in kept:
            continue
        t = dict(key=key, recipe=proto.WS_RECIPE, exp=None, params=json.loads(params))
        s = None if raw is None else frozen.unpack_task(t, json.loads(raw))
        if _retire(t["params"]) | _retire(s):
            count += 1
            if not dry:
                db.execute("UPDATE task SET params=?,spec=? WHERE key=?",
                           (json.dumps(t["params"], ensure_ascii=False, sort_keys=True),
                            None if s is None else frozen.task_json(dict(t, spec=s)), key))
    plans = 0
    for k, in db.execute("SELECT k FROM meta").fetchall():
        if frozen.is_plan(k):
            plan = D.get_meta(db, k)
            if plan and sum(_retire(step) for step in plan["steps"]):
                plans += 1
                if not dry:
                    D.set_meta(db, k, plan)
    say(f"remove place, hours, resume and res.cpus fields from {count} Hub tasks and {plans} frozen plans; {len(kept)} placed tasks"
        " keep their null ones, as frozen in their placements")


def db_17(db, say, dry):
    """A pause from before this schema already handed its tasks back to the Hub and stopped contact; kept keeps only the no-contact
    part and brings nothing back, until a person renews or clears it."""
    rows = db.execute("SELECT target FROM switch WHERE name='pause' AND value=?", (proto.PAUSE_ON,)).fetchall()
    say(f"{len(rows)} earlier pauses kept as they were, with no contact and nothing brought back until taskq pause renews or --clear lifts"
        f" them" + (f" ({', '.join(t for t, in rows)})" if rows else ""))
    if dry:
        return
    db.execute("UPDATE switch SET value=? WHERE name='pause' AND value=?", (proto.PAUSE_KEPT, proto.PAUSE_ON))


DB_STEPS = {
    17: ("earlier pauses are kept as they were until renewed or cleared", db_17),
    16: ("remove the retired place, hours, resume and res.cpus task fields", db_16),
    15: ("store task keys directly, bind progress to submissions and retire stored results", db_15),
    14: ("store private and shared roots per placement", db_14),
    13: ("remove unused pipeline template data", db_13),
    12: ("bind frozen dependencies to plan versions and store literal commands", db_12),
    10: ("notices become problems posted by hand (taskq problems post); hold and GPU pad off switches go", db_10),
    11: ("compact frozen definitions and plans, merge skip records and remove unused timestamps", db_11),
}
MIN_SCHEMA = 9  # oldest hub database schema upgraded


def upgrade_db(c, say):
    """Run DB_STEPS on connection c from its schema up to db.VERSION, in one transaction."""
    import db as D
    with D.tx(c):
        if not D.user_version(c):
            D.migrate(c)
            return
        for v in range(D.user_version(c) + 1, D.VERSION + 1):
            DB_STEPS[v][1](c, say, False)
            c.execute(f"PRAGMA user_version={v}")


def read_root(name):
    """That machine's root format, read over ssh -> int (0: no stamp), None (no root there yet: relay makes it, stamped), or a
    str saying why it cannot be read."""
    import relay_remote as RM
    import remote as R
    r = R.q(RM.root(name))
    f = f"{r}/{proto.ROOT['format']}"
    rc, out, err = C.run_on(name, f"if [ -e {f} ]; then cat {f}; elif [ -d {r}/{proto.ROOT['queue']} ] || [ -d {r}/{proto.ROOT['code']} ]; "
                                "then echo 0; else echo -; fi", timeout=60)
    s = out.strip()
    if rc:
        return f"cannot read its root ({RM.err_tail(err or out)})"
    if s == "-":
        return None
    try:
        return int(s)
    except ValueError:
        return f"unreadable format stamp {f} ({s[:40]!r})"


def pass_lock():
    """Hold the pass lock (common.pass_lock_path) until this process ends -> the open file; a pass is running -> Stop."""
    f = C.flock(C.pass_lock_path(), wait=False)
    if f is None:
        raise Stop("a scheduling pass is running (stop taskq hub run, wait for it to end) - nothing changed")
    return f


def snapshot(home, v, say):
    """Copy the hub database (sqlite backup: consistent) and the stamp to <home>/snapshots/<time>-format<v>/
    (written under a temp name, renamed when complete); keep the newest proto.SNAPSHOT_KEEP -> its path."""
    import db as D
    base = os.path.join(home, proto.SNAPSHOTS)
    to = os.path.join(base, f"{time.strftime('%Y%m%d-%H%M%S')}-format{v}")
    while os.path.lexists(to):
        to += "+"
    os.makedirs(base, exist_ok=True)
    tmp = tempfile.mkdtemp(prefix=".snapshot-", suffix=proto.TMP, dir=base)
    try:
        p = D.path()
        if os.path.exists(p):
            with contextlib.closing(sqlite3.connect(p)) as src, \
                    contextlib.closing(sqlite3.connect(os.path.join(tmp, os.path.basename(p)))) as dst:
                src.backup(dst)
                if dst.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                    raise Stop("the new rollback snapshot failed integrity checks")
        stamp = C.format_path()
        if os.path.exists(stamp):
            shutil.copy2(stamp, os.path.join(tmp, proto.FORMAT_FILE))
        os.rename(tmp, to)
    finally:
        if os.path.isdir(tmp):
            shutil.rmtree(tmp, ignore_errors=True)
    # Wall clocks can go backwards. Never prune the snapshot just created, and
    # don't touch unrelated directories or another process's temporary files.
    def age(x):
        return os.path.basename(x)[:15], os.stat(x).st_mtime_ns, x
    with os.scandir(base) as entries:
        old = sorted((e.path for e in entries if e.path != to and e.is_dir(follow_symlinks=False)
                      and re.fullmatch(r"[0-9]{8}-[0-9]{6}-format[0-9]+[+]*", e.name)), key=age)
    for x in old[:max(0, len(old) + 1 - proto.SNAPSHOT_KEEP)]:
        shutil.rmtree(x, ignore_errors=True)
    say(f"snapshot of the hub database and stamp: {to} (to undo: stop, copy them back, run the older taskq)")
    return to


def check_format(label, version):
    if isinstance(version, str):
        return f"{label}: {version}"
    if version is None:
        return f"{label}: cannot read the format stamp"
    if version > proto.FORMAT:
        return f"{label}: format {version} is newer than this taskq, update taskq first"
    if version < proto.FORMAT:
        return f"{label}: format {version} needs self migrate of an older taskq first"
    print(f"{label}: format {version}, nothing to do")


def check_schema(path):
    """Describe pending changes without modifying the database. Return whether an upgrade is needed."""
    import db as D
    if D.on_netfs(os.path.dirname(path)):
        raise Stop(f"hub database {path}: on a network filesystem")
    if not os.path.exists(path):
        print(f"hub database {path}: none yet, --apply brings it to schema {D.VERSION}")
        return True
    with contextlib.closing(sqlite3.connect(Path(path).absolute().as_uri() + "?mode=ro", uri=True)) as c:
        v = D.user_version(c)
        if not v and c.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
            raise Stop(f"hub database {path}: tables with no schema version")
        if v > D.VERSION:
            raise Stop(f"hub database {path}: schema {v}, newer than this code's {D.VERSION} (update taskq first)")
        if v and v < MIN_SCHEMA:
            raise Stop(f"hub database {path}: schema {v}, run self migrate of an older taskq first")
        print(f"hub database {path}: schema {v}" + (", nothing to do" if v == D.VERSION else f", --apply brings it to schema {D.VERSION}"))
        if v:
            for step in range(v + 1, D.VERSION + 1):
                desc, fn = DB_STEPS[step]
                print(f"  schema {step}: {desc}")
                if step == v + 1:
                    fn(c, print, True)
        return v != D.VERSION


def migrate_hub(apply):
    import cfg
    import db as D
    import mtab as M
    home, path = cfg.state().rstrip("/"), D.path()
    print(f"this taskq: on-disk format {proto.FORMAT}")
    problems = [check_format(f"hub {home}", C.format_on_disk())]
    for name, machine in M.MACHINES.items():
        if machine.get("root"):
            v = read_root(name)
            if v is None:
                print(f"{M.label(name)}: no root yet")
            else:
                problems.append(check_format(M.label(name), v))
    try:
        needed = check_schema(path)
    except Stop as e:
        problems.append(str(e))
    errors = "; ".join(filter(None, problems))
    if not apply:
        if errors:
            print(f"cannot apply yet: {errors}")
        print("(listed only, nothing changed)")
        return
    if errors:
        raise Stop(f"{errors} - nothing changed")
    if not needed:
        print("nothing to do")
        return
    with pass_lock():
        snapshot(home, proto.FORMAT, print)
        if os.path.exists(path):
            with contextlib.closing(sqlite3.connect(path, timeout=30, isolation_level=None)) as c:
                upgrade_db(c, print)
        D.connect(create=True).close()
        print(f"hub database {path}: schema {D.VERSION}")


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq self migrate", description=__doc__.split("\n")[0])
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--list", action="store_true", help="only list what is pending and what it would change (the default)")
    g.add_argument("--apply", action="store_true", help="run the pending steps (snapshot of the hub state first)")
    a = ap.parse_args(argv)
    import cfg
    cfg.use_config()
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
    try:
        migrate_hub(a.apply)
    except (Stop, ValueError, OSError, sqlite3.Error) as e:
        print(f"taskq self migrate: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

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


DB_STEPS = {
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
    rc, out, err = RM.rsh(name, f"if [ -e {f} ]; then cat {f}; elif [ -d {r}/{proto.ROOT['queue']} ] || [ -d {r}/{proto.ROOT['code']} ]; "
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


def freeze_tasks(apply):
    """One transaction, with no worker commands. Preserve live rows byte for byte through release."""
    import cfg
    import db as D
    import experiments as E
    import frozen
    import taskq
    import ws
    store = taskq.ST()
    if not store.db or not store.exists():
        raise Stop("run --tasks on the hub with its existing database")
    try:
        hub, me = taskq.configured_hub()
    except LookupError as e:
        raise Stop(f"run --tasks on the hub with its existing database: {e}") from None
    if me != hub:
        raise Stop("run --tasks on the hub with its existing database")
    with contextlib.ExitStack() as stack:
        if apply:
            stack.callback(pass_lock().close)
        db = store.conn() if apply else D.connect(ro=True)
        if db is None:
            raise Stop("cannot open the hub queue")
        if not apply:
            stack.callback(db.close)
        tasks = taskq.read_tasks()
        pending = {}
        for t in tasks:
            if not t.get("spec") and not t.get("resolved"):
                sp = taskq.spec_of(t)
                if not sp:
                    raise Stop(f"{t['key']}: {t.get('bad', 'cannot resolve task')}")
                if t.get("exp"):
                    # A changed expansion can leave the old key as an independent source without its consumers.
                    source = E.tasks().get(t["key"])
                    # Preserve per-task placement overrides. Compare resolved dependencies, not raw recipe templates.
                    if (not source or source["exp"] != t["exp"] or source["recipe"] != t["recipe"]
                            or any(source["spec"].get(field) != sp.get(field) for field in ("inputs", "metrics"))):
                        raise Stop(f"{t['key']}: restore the matching definition of experiment {t['exp']} before migrating")
                pending[t["key"]] = dict(t, spec=sp)
        plan = None if D.get_meta(db, E.PLAN) is not None else E.compile_plan(queue_tasks=tasks)
        if plan:
            independent = {t["key"] for t in tasks if not t.get("exp")}
            legacy_sources = {k for k, node in plan["nodes"].items()
                              if k in independent and node["scope"] == "source" and not node["exp"]}
            E.register_plan(db, plan, dry=True, legacy_sources=legacy_sources)
        paths, errors = ws.freeze_existing(tasks, db, dry=True)
        if errors:
            raise Stop(f"{len(errors)} workspace plans unavailable: " + "; ".join(f"{p}: {v}" for p, v in list(errors.items())[:5]))
        claimed = store.claim_names()
        print(f"{len(pending)} tasks ({sum(safe(k) in claimed for k in pending)} held until release), "
              f"{len(paths)} workspaces, {len(plan['nodes']) if plan else 0} experiment nodes")
        if not apply or not (pending or paths or plan):
            return
        snapshot(cfg.state(), proto.FORMAT, print)
        with store.tx():
            if tasks != taskq.read_tasks() or claimed != store.claim_names():
                raise Stop("queue changed during the audit, retry --tasks")
            if plan:
                E.register_plan(db, plan, legacy_sources=legacy_sources)
                db.execute("DELETE FROM meta WHERE k='exp_nice'")
            _, errors = ws.freeze_existing(tasks, db)
            if errors:
                raise Stop(f"workspace changed during the audit: {next(iter(errors.values()))}")
            for key, task in pending.items():
                if safe(key) in claimed:
                    store.put("deferred_spec", key, json.dumps(task["spec"], ensure_ascii=False, sort_keys=True))
                else:
                    db.execute("UPDATE task SET spec=? WHERE key=?", (frozen.task_json(task), key))
        print("saved task definitions, active claims untouched")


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
    ap.add_argument("--tasks", action="store_true", help="freeze the existing hub queue and its dependencies without stopping workers")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--list", action="store_true", help="only list what is pending and what it would change (the default)")
    g.add_argument("--apply", action="store_true", help="run the pending steps (snapshot of the hub state first)")
    a = ap.parse_args(argv)
    import cfg
    cfg.use_config()
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
    try:
        if a.tasks:
            freeze_tasks(a.apply)
        else:
            migrate_hub(a.apply)
    except (Stop, ValueError, OSError, sqlite3.Error) as e:
        print(f"taskq self migrate: {e}", file=sys.stderr)
        return 1
    return 0


def export_main(argv):
    """Snapshot a trusted project into a fresh staging directory. No queue or live account writes."""
    from pathlib import Path
    import cfg
    import experiments as E
    import relay_bundle as B
    import schema

    parser = argparse.ArgumentParser(description="Export the project's experiment data, scripts and plugins. Reads trusted Python tables.")
    parser.add_argument("out", type=Path, help="new directory for workflows/ and plugins/")
    args = parser.parse_args(argv)
    if cfg.standalone():
        parser.error("pass --project DIR before self export")
    if args.out.exists():
        parser.error(f"{args.out} already exists")
    errs = []
    rows = list(E.tables(errs))
    if errs:
        parser.error("\n".join(errs))
    settings = {k: cfg.setting(k) for k in cfg.WORKFLOW_SETTINGS if cfg.setting(k)}
    settings["bundle"] = list(schema.strings(settings.get("bundle")))
    doc = dict(version=1, settings=settings, tables=[t for _, t in rows])
    skip = {rel for rel, _ in rows}
    dirs = [Path(d).resolve() for d in cfg.plugin_dirs()]
    files = {}
    for d in dirs:
        for path in [d / "recipes.py", d / "labels.py", *sorted(d.glob("readers/*.py"))]:
            if not path.is_file() or path.name.startswith((".", "test_")):
                continue
            name = f"plugins/{d.name}/{path.relative_to(d)}"
            if name in files:
                parser.error(f"duplicate plugin file {name}")
            files[name] = (path.read_bytes(), False)
    entries = B.project_entries(None, specs=settings["bundle"])
    scripts = B._load([e for e in entries if e[0] not in skip and e[1].startswith("100") and B._wanted(e[0], e[3])
                       and not any(d in Path(e[5]).resolve().parents for d in dirs)])
    settings["bundle"] = [path for path in settings["bundle"] if B._inside(scripts, os.path.normpath(path)) or path == "."]
    content = json.dumps(doc, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    files.update({"workflows/" + k: v for k, v in scripts.items()})
    files[f"workflows/{proto.WORKFLOW_FILE}"] = (content.encode(), False)
    hits = B.secret_hits({k: (data.decode(errors="replace"),) for k, (data, _) in files.items()})
    if hits:
        parser.error(f"possible secret in {hits[0][0]} line {hits[0][1]}")
    args.out.mkdir(mode=0o700, parents=True)
    for name, (data, executable) in files.items():
        dest = args.out / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        dest.chmod(0o700 if executable else 0o600)
    print(f"{args.out}: {sum(len(t['experiments']) for _, t in rows)} experiments, {len(scripts)} runtime files, {len(dirs)} plugin directories")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

"""taskq self migrate: bring on-disk state to the format this code reads and writes (proto.FORMAT), once per cutover.

    taskq self migrate [--tasks] [--list | --apply]

What it lists and changes: queue/README.md "Format cutovers".

A format change bumps proto.FORMAT and, in the same commit, appends Step(proto.FORMAT, what, hub=..., root=...) to STEPS with
the functions it needs: hub(ctx, say, dry) runs on the hub (ctx: home, the state dir, which holds the hub database), root(ctx, say,
dry) in each root (ctx: root; queue, an executor's queue dir or None; busy, the safe names of its claimed tasks; data, its data
dir and, on the store, the store's). Each only says what it would change when dry, finds nothing to do on state already
rewritten, and raises Stop when it cannot be done.
"""
import argparse
import contextlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import common as C  # noqa: E402

safe = proto.safe
# Oldest format migrated from: the steps up to it are deleted (every place is past them).
MIN_FORMAT = 7


class Stop(Exception):
    """A situation that cannot be handled automatically: change nothing (more), list why."""


class Step:
    """Step to format `to` (from to - 1): hub(ctx, say, dry) on the hub, root(ctx, say, dry) in each root; either may be None.
    dry: say what would change and change nothing. A step that cannot be done raises Stop."""

    def __init__(self, to, what, hub=None, root=None):
        self.to, self.what, self.hub, self.root = to, what, hub, root


def pending(v, where="the state here"):
    """Steps a place in format v still needs, in order; v outside what this code migrates -> Stop."""
    if v is None:
        raise Stop(f"cannot read the format stamp of {where}")
    if v > proto.FORMAT:
        raise Stop(f"{where} is in format {v}, newer than this taskq (format {proto.FORMAT}): update taskq")
    if v < MIN_FORMAT:
        raise Stop(f"{where} is in format {v}: this taskq migrates from format {MIN_FORMAT} on (the older steps are deleted); "
                   "run self migrate of an older taskq first (git log queue/migrate.py)")
    return [s for s in STEPS if v < s.to]


# ---------------- the steps (each format change adds one; MIN_FORMAT moves up once every place is past a step) ----------------
STEPS = []
assert [s.to for s in STEPS] == list(range(MIN_FORMAT + 1, proto.FORMAT + 1)), "one step per format from MIN_FORMAT + 1 to proto.FORMAT"


# ---------------- hub database steps: schema -> (what, fn(db, say, dry)) bringing schema - 1 to it, all in one transaction
# with --apply (dry: say what it would change); like STEPS, deleted once every hub is past them ----------------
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


# ---------------- in a root (inside the new bundle, run through relay_remote.op) ----------------
def this_bundle():
    """The bundle dir this script runs from (<root>/code/<bundle>)."""
    core = os.path.dirname(HERE)
    if not core.endswith("/" + proto.BUNDLE_CORE):
        raise Stop(f"{HERE} is not inside a bundle")
    return core[:-len(proto.BUNDLE_CORE) - 1]


def claimed(Q):
    """Safe names of the tasks claimed in queue dir Q."""
    d = os.path.join(Q, proto.QUEUE["claims"])
    return set(os.listdir(d)) if os.path.isdir(d) else set()


def hold_and_switch(R, Q, name, say):
    """Switch the root's bundle to this one without stopping anything: under the queue lock set the unclaimed tasks aside
    (queue held file: nobody can claim them), record the machine name and switch code/current; then wait SWITCH_HOLD_S so a
    worker of the old bundle that looked at the bundle just before cannot claim a task the steps rewrite (once it sees the
    switch it hands its running tasks to the new bundle before claiming). Already switched more than SWITCH_HOLD_S ago (taskq
    site bundle) -> nothing to do. Running tasks stay claimed and keep running. The held tasks go back in put_back."""
    import taskq
    b = this_bundle()
    if os.path.realpath(os.path.dirname(b)) != os.path.realpath(os.path.join(R, proto.ROOT["code"])):
        raise Stop(f"bundle {b} is not under {R}/{proto.ROOT['code']}")
    tp, hp = os.path.join(Q, proto.QUEUE["tasks"]), os.path.join(Q, proto.QUEUE["held"])
    cur = os.path.join(R, proto.ROOT["current"])
    hold = float(os.environ.get("TASKQ_SWITCH_HOLD") or proto.SWITCH_HOLD_S)
    with taskq.Lock():
        if os.path.realpath(cur) == os.path.realpath(b) and not os.path.exists(hp) and time.time() - os.lstat(cur).st_mtime >= hold:
            return
        if not os.path.exists(hp):  # an interrupted earlier run already set them aside
            busy = claimed(Q)
            tasks = taskq.read_tasks(tp)
            taskq.write_tasks([t for t in tasks if safe(t["key"]) not in busy], hp)
            taskq.write_tasks([t for t in tasks if safe(t["key"]) in busy], tp)
        C.atomic_write(os.path.join(R, proto.ROOT["machine"]), name + "\n")
        C.atomic_link(os.path.basename(b), cur)
    say(f"bundle switched to {os.path.basename(b)}; {len(taskq.read_tasks(hp))} unclaimed tasks set aside for {hold:g} s")
    time.sleep(hold)


def put_back(Q):
    """Held tasks back into the queue (a task of the same name already there wins: released meanwhile). Call under the queue lock."""
    import taskq
    tp, hp = os.path.join(Q, proto.QUEUE["tasks"]), os.path.join(Q, proto.QUEUE["held"])
    if not os.path.exists(hp):
        return
    tasks = taskq.read_tasks(tp)
    have = {t["key"] for t in tasks}
    taskq.write_tasks(tasks + [t for t in taskq.read_tasks(hp) if t["key"] not in have], tp)
    os.remove(hp)


def op_root(A):
    """On this machine (TASKQ_ROOT is its root), from the new bundle: the root steps its stamp still needs, each followed by the
    stamp. A = dict(data: [more data dirs whose part logs belong here: the store's]) -> dict(log, was: format before, now)."""
    import cfg
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
    import mtab as M
    R = os.path.expanduser(os.environ["TASKQ_ROOT"]).rstrip("/")
    p = C.format_path()
    was = C.format_on_disk(p)
    steps = pending(was, R)
    log = []
    if not steps:
        return dict(log=[f"already in format {was}"], was=was, now=was)
    me = M.whoami()
    Q = cfg.state("taskq") if M.is_exec(me) else None
    if Q:
        import taskq
        hold_and_switch(R, Q, me, log.append)
    with taskq.Lock() if Q else contextlib.nullcontext():
        if Q:
            put_back(Q)
        ctx = dict(root=R, queue=Q, busy=claimed(Q) if Q else set(),
                   data=[os.path.join(R, proto.ROOT["data"])] + [os.path.expanduser(x) for x in A.get("data") or []])
        for s in steps:
            if s.root:
                s.root(ctx, log.append, False)
            C.write_format(s.to, p)
            log.append(f"format {s.to}")
    if ctx["busy"]:
        log.append(f"{len(ctx['busy'])} claimed task(s) keep running under their workers: " + ", ".join(sorted(ctx["busy"])[:8]))
    return dict(log=log, was=was, now=steps[-1].to)


def root_main(argv):
    if argv != ["root"]:
        sys.exit("usage: migrate.py root (parameters are JSON on stdin)")
    out, sys.stdout = sys.stdout, sys.stderr
    try:
        res = op_root(json.load(sys.stdin))
    except Stop as e:
        res = dict(stop=str(e))
    finally:
        sys.stdout = out
    print(proto.JSON_MARK + json.dumps(res, ensure_ascii=False), flush=True)


# ---------------- on the hub ----------------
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
    tmp = C.tmp_of(to)
    os.makedirs(tmp)
    p = D.path()
    if os.path.exists(p):  # an ordinary connection: the last one to close removes the -wal / -shm files, a read-only one cannot
        src, dst = sqlite3.connect(p), sqlite3.connect(os.path.join(tmp, os.path.basename(p)))
        try:
            src.backup(dst)
        finally:
            src.close()
            dst.close()
    if os.path.exists(C.format_path()):
        shutil.copy2(C.format_path(), os.path.join(tmp, proto.FORMAT_FILE))
    os.rename(tmp, to)
    def age(x):  # by the time in the name, then mtime: two in the same second must not sort by their format label
        return os.path.basename(x)[:15], os.stat(x).st_mtime_ns, x
    old = sorted((os.path.join(base, f) for f in os.listdir(base) if not f.endswith(proto.TMP)), key=age)
    for x in old[:-proto.SNAPSHOT_KEEP] + [os.path.join(base, f) for f in os.listdir(base) if f.endswith(proto.TMP)]:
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
    if not store.db or not store.exists() or taskq.here() != taskq.queue_host():
        raise Stop("run --tasks on the hub with its existing database")
    with contextlib.ExitStack() as stack:
        if apply:
            stack.callback(pass_lock().close)
        db = store.conn() if apply else stack.enter_context(contextlib.closing(D.connect(ro=True)))
        if db is None:
            raise Stop("cannot open the hub queue")
        tasks = taskq.read_tasks()
        plan = None if D.get_meta(db, E.PLAN) is not None else E.compile_plan(queue_tasks=tasks)
        pending = {}
        for t in tasks:
            if not t.get("spec") and not t.get("resolved"):
                sp = taskq.spec_of(t)
                if not sp:
                    raise Stop(f"{t['key']}: {t.get('bad', 'cannot resolve task')}")
                pending[t["key"]] = dict(t, spec=sp)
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
                E.register_plan(db, plan)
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


def main(argv):
    if argv[:1] == ["root"]:
        return root_main(argv)
    ap = argparse.ArgumentParser(prog="taskq self migrate", description=__doc__.split("\n")[0])
    ap.add_argument("--tasks", action="store_true", help="freeze the existing hub queue and its dependencies without stopping workers")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--list", action="store_true", help="only list what is pending and what it would change (the default)")
    g.add_argument("--apply", action="store_true", help="run the pending steps (snapshot of the hub state first)")
    a = ap.parse_args(argv)
    import cfg
    cfg.use_config()
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
    if a.tasks:
        try:
            freeze_tasks(a.apply)
        except (Stop, ValueError, OSError, sqlite3.Error) as e:
            print(f"taskq self migrate --tasks: {e}", file=sys.stderr)
            return 1
        return 0
    import mtab as M
    import relay_remote as RM
    say = print
    home = cfg.state().rstrip("/")
    ctx = dict(home=home)
    roots = [n for n in M.MACHINES if M.MACHINES[n].get("root")]
    say(f"this taskq: on-disk format {proto.FORMAT} (migrates from format {MIN_FORMAT} on)")
    problems = []
    hub_v = C.format_on_disk()
    try:
        hub_steps = pending(hub_v, f"the hub state dir {home}")
    except Stop as e:
        hub_steps, _ = [], problems.append(str(e))
    say(f"hub {home}: " + (problems[-1] if hub_v is None or not hub_steps and problems else
                           f"format {hub_v}" + (" (no stamp)" if hub_v == 0 else "") + ("" if hub_steps else ", nothing to do")))
    for s in hub_steps:
        say(f"  step {s.to}: {s.what}")
        if s.hub:
            try:
                s.hub(ctx, lambda x: say("    " + x.replace("\n", "\n    ")), True)  # what it would change as the state is now
            except Stop as e:
                problems.append(f"hub step {s.to}: {e}")
                say(f"    cannot be done: {e}")
    import db as D
    dbp, db_todo = D.path(), False
    if D.on_netfs(os.path.dirname(dbp)):
        problems.append(f"hub database {dbp}: on a network filesystem ({D.fstype(os.path.dirname(dbp))}), where it is not used")
        say(problems[-1])
    else:
        db_v = D.schema_version(dbp) if os.path.exists(dbp) else None
        unversioned = False
        if db_v == 0:
            with contextlib.closing(sqlite3.connect(dbp)) as c:
                unversioned = bool(c.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone())
        if unversioned:
            problems.append(f"hub database {dbp}: tables with no schema version; cannot migrate automatically")
            say(problems[-1])
        elif db_v is not None and db_v > D.VERSION:
            problems.append(f"hub database {dbp}: schema {db_v}, newer than this code's {D.VERSION} (update taskq first)")
            say(problems[-1])
        elif db_v and db_v < MIN_SCHEMA:
            problems.append(f"hub database {dbp}: schema {db_v}: this taskq upgrades schema {MIN_SCHEMA} on (run self migrate of an older taskq first)")
            say(problems[-1])
        else:
            db_todo = db_v is None or db_v < D.VERSION
            say(f"hub database {dbp}: " + ("none yet" if db_v is None else f"schema {db_v}")
                + (f", --apply brings it to schema {D.VERSION}" if db_todo else ", nothing to do"))
            if db_v and db_v < D.VERSION:
                c = sqlite3.connect(dbp)
                c.execute("PRAGMA query_only=ON")
                try:
                    for v in range(db_v + 1, D.VERSION + 1):
                        say(f"  schema {v}: {DB_STEPS[v][0]}")
                        if v == db_v + 1:
                            DB_STEPS[v][1](c, lambda x: say("    " + x), True)
                finally:
                    c.close()
    todo = []
    for n in roots:
        v, label = read_root(n), RM.conf(n)["label"]
        if isinstance(v, str):
            problems.append(f"{label}: {v}")
            say(f"{label}: {v}")
            continue
        if v is None:
            say(f"{label}: no root there yet (relay makes it in format {proto.FORMAT})")
            continue
        try:
            steps = pending(v, f"the root of {label}")
        except Stop as e:
            problems.append(str(e))
            say(f"{label}: {e}")
            continue
        say(f"{label}: format {v}" + (" (no stamp)" if v == 0 else "") + ("" if steps else ", nothing to do"))
        for s in steps:
            say(f"  step {s.to}: " + ("its root part, after switching to the new bundle" if s.root else "the stamp only"))
        if steps:
            todo.append(n)
    try:
        if not a.apply:
            say(("cannot apply yet: " + "; ".join(problems) + "\n" if problems else "") + "(listed only, nothing changed; add --apply when ready)")
            return 0
        if problems:
            raise Stop("; ".join(problems) + " - nothing changed")
        if not hub_steps and not todo and not db_todo:
            say(f"everything is in format {proto.FORMAT} already; nothing to do")
            return 0
        lock = pass_lock()  # noqa: F841  held until this process ends
        snapshot(home, hub_v, say)
        if db_todo:
            if os.path.exists(dbp):
                c = sqlite3.connect(dbp, timeout=30, isolation_level=None)
                try:
                    upgrade_db(c, say)
                finally:
                    c.close()
            D.connect(create=True).close()
            say(f"hub database {dbp}: schema {D.VERSION}")
        if todo:
            import relay as RL
            try:
                bid, path = RL.wanted_bundle()
            except Exception as e:  # noqa: BLE001  (relay_bundle.BundleError, git errors)
                raise Stop(f"cannot build the bundle for the roots: {type(e).__name__}: {e} (no root or hub state changed)") from None
            for n in todo:
                done = "places before this one are migrated and stamped; fix this and run again"
                try:
                    RL.deploy(n, bid, path, switch=False)  # beside the one in use: workers do not see it yet
                except (RuntimeError, OSError, subprocess.SubprocessError) as e:
                    raise Stop(f"cannot push bundle {bid} to {n}: {e} ({done})")
                try:
                    res = RM.op(n, "root", dict(data=[M.data()] if n == M.store() else []), timeout=3600, script="migrate.py", bundle=bid)
                except RuntimeError as e:
                    raise Stop(f"{e} (check {n} is reachable; {done})")
                if res.get("stop"):
                    raise Stop(f"{RM.conf(n)['label']}: {res['stop']} ({done})")
                say(f"== {RM.conf(n)['label']}: format {res['was']} -> {res['now']}" + "".join("\n  " + ln for ln in res["log"]))
        for s in hub_steps:
            if s.hub:
                s.hub(ctx, say, False)
            C.write_format(s.to)
            say(f"hub: format {s.to}")
    except Stop as e:
        print(f"taskq self migrate: {e}", file=sys.stderr)
        return 1
    say(f"migration complete, every place in format {proto.FORMAT} ({time.strftime('%F %T')}); start taskq hub run again")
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

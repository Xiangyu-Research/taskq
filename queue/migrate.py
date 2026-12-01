"""taskq self migrate: bring on-disk state to the format this code reads and writes (proto.FORMAT), once per cutover.

    taskq self migrate [--list | --apply]

Every place records the format its state is in (proto.FORMAT_FILE): the hub state dir and each executor and store root; no
stamp is format 0. STEPS holds one numbered one-shot step per format: step N rewrites a place from format N-1 to N (its hub
part on the hub, its root part in each root) and then records N in that place's stamp, so no step runs twice. Steps up to
MIN_FORMAT are deleted once every place is past them; state that old is refused (migrate with an older taskq first). With no
step left (MIN_FORMAT == proto.FORMAT) every place in proto.FORMAT has nothing to do.

A format change bumps proto.FORMAT and, in the same commit, appends Step(proto.FORMAT, what, hub=..., root=...) to STEPS with
the functions it needs: hub(ctx, say, dry) runs on the hub (ctx: home, the state dir, which holds the hub database), root(ctx, say,
dry) in each root (ctx: root; queue, an executor's queue dir or None; busy, the safe names of its claimed tasks; data, its data
dir and, on the store, the store's). Each only says what it would change when dry, finds nothing to do on state already
rewritten, and raises Stop when it cannot be done.

Without --apply (or with --list) it only lists: each place's format (roots read over ssh), the steps each still needs, what
the hub's steps would change and the hub database's schema (db.VERSION; none yet, older, current, or newer than this code,
which stops --apply). Nothing is written anywhere: no bundle built or pushed, no lock taken, no database opened
for writing. With --apply:
  1. hold the pass lock (no scheduling pass runs meanwhile; taskq hub run should be stopped anyway);
  2. snapshot the hub database and the stamp into <state dir>/snapshots/<time>-format<N>/ (the newest
     proto.SNAPSHOT_KEEP stay);
  3. create the hub database or bring its schema to this code's (db.connect(create=True); a real pass does the same);
  4. each root behind: push the new bundle beside the one in use and run `migrate.py root` from it there (relay_remote.op):
     an executor switches to it with its unclaimed tasks set aside for a moment (hold_and_switch; claimed tasks keep running
     under their workers), runs the root steps under the queue lock and records each format reached;
  5. the hub steps, each followed by the hub's stamp.
Every root is read and the hub steps are checked before anything changes: a root that cannot be reached, or a hub step that
cannot be done, stops the run with nothing changed. A run stopped later leaves each place at the last format it reached; run
it again to continue. Run again after a full run, it does nothing.

Until a place is stamped with this code's format, scheduling passes refuse to run and workers of this code claim nothing
there (common.format_problem); workers of older bundles never read the stamp. Cutover: stop taskq hub run, push the code,
(switch executors with taskq site bundle, or let this do it), taskq self migrate --apply, start taskq hub run again.
"""
import argparse
import contextlib
import errno
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import common as C  # noqa: E402

safe = proto.safe
# Oldest format migrated from: the steps up to it are deleted (every place is past them).
MIN_FORMAT = 3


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
# step 4: names of the state it removes, as the taskq that wrote them spelled them
OLD_SMOKE = "_smoke/"
OLD_SMOKE_DIR = "smoke"
OLD_QUEUE_FILES = ("ENABLED", "gpu_pad_DISABLED")
OLD_FAILURES = "failures"
OLD_HUB_FILES = ("logs/advance.log", "logs/feed.log", "logs/health.log", "logs/ledger.log", "logs/refill.log", "logs/relay.log",
                 "health/tick.lock", "last/advance.json", "gpu_pad/DISABLED", "ENABLED")
OLD_HUB_FILES5 = ("health/pueue_seen.json", "pueue-add")
OLD_HUB_FILES6 = ("watch.json",)
OLD_WAKES6 = ("full.", "missed.")
OLD_META6 = ("pass_due",)
OLD_AGENT_WATCH = ("agent-", ".watch.json")
OLD_META = ("queue_store", "tick_steps", "tick_took")
OLD_META_PREFIX = "switches_pushed:"
OLD_RELAY_ROWS = ("orphans_at", "held")
OLD_INTENTS = ("now", "after")
OLD_NOW_STOP = "(taskq now)"
OLD_SKIP_FAILED = "failed on "
# step 7: the content-addressed input path, as format 6 spelled it
OLD_BLOBS = "blobs"
OLD_BLOB_NAME = re.compile(r"[0-9a-f]{64}")
OLD_BLOB_STAT = ".st"
OLD_PINS = "pins"
OLD_HASHES = "hashes.db"
OLD_VIEW_LOCK = "view.lock"
OLD_INCOMPLETE = ".incomplete"
OLD_LINKSET = "linkset"
OLD_VIEWS = "views"
TMP7 = ".format7" + proto.TMP
SWEEP7_S = 600


def params4(p):
    """Task params (or a spec) in format 3 -> 4: relay -> verify (relay "path" was the default: dropped); machines -> place on
    tasks without a step (a step's place is read from the experiment table every pass)."""
    q = dict(p)
    if "relay" in q:
        v = q.pop("relay")
        if v != "path":
            q["verify"] = v
    if "machines" in q:
        v = q.pop("machines")
        if not q.get("step"):
            q["place"] = v
    if isinstance(q.get("params"), dict):
        q["params"] = params4(q["params"])
    return q


def hub4(ctx, say, dry):
    import db as D
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
    import mtab as M
    smoke, ssmoke = OLD_SMOKE, safe(OLD_SMOKE)
    db = D.connect(ro=dry)
    n = dict(smoke=0, params=0, skips=0, failures=0, meta=[], relay=[], intents=0, now_stops=0)
    if db is not None:
        def drop(table, col, val):
            if not dry:
                db.execute(f"DELETE FROM {table} WHERE {col}=?", (val,))

        with D.tx(db) if not dry else contextlib.nullcontext():
            for key, params, spec in db.execute("SELECT key, params, spec FROM task").fetchall():
                if key.startswith(smoke):
                    n["smoke"] += 1
                    drop("task", "key", key)
                    continue
                p, s = json.loads(params), json.loads(spec) if spec else None
                p2, s2 = params4(p), params4(s) if s else s
                if (p2, s2) != (p, s):
                    n["params"] += 1
                    if not dry:
                        db.execute("UPDATE task SET params=?, spec=? WHERE key=?", (json.dumps(p2, ensure_ascii=False),
                                                                                     json.dumps(s2, ensure_ascii=False) if s2 else spec, key))
            for table in ("claim", "mark", "line"):
                for (name,) in db.execute(f"SELECT DISTINCT name FROM {table}").fetchall():
                    if name.startswith(ssmoke):
                        drop(table, "name", name)
            for site, key, body in db.execute("SELECT site, key, body FROM placed").fetchall():
                b = json.loads(body)
                if key.startswith(smoke):
                    if not dry:
                        db.execute("DELETE FROM placed WHERE site=? AND key=?", (site, key))
                elif isinstance(b.get("params"), dict) and params4(b["params"]) != b["params"] and not dry:
                    db.execute("UPDATE placed SET body=? WHERE site=? AND key=?",
                               (json.dumps(dict(b, params=params4(b["params"])), ensure_ascii=False), site, key))
            for table in ("progress", "stored"):
                for (key,) in db.execute(f"SELECT DISTINCT key FROM {table}").fetchall():
                    if key.startswith(smoke):
                        drop(table, "key", key)
            for i, kind, body in db.execute("SELECT id, kind, body FROM line").fetchall():
                if kind == OLD_FAILURES or kind == "skips" and (body.split("\t") + ["", "", ""])[2].startswith(OLD_SKIP_FAILED):
                    n["failures" if kind == OLD_FAILURES else "skips"] += 1
                    drop("line", "id", i)
            for (k,) in db.execute("SELECT k FROM meta").fetchall():
                if k in OLD_META or k.startswith(OLD_META_PREFIX):
                    n["meta"].append(k)
                    drop("meta", "k", k)
            for (name,) in db.execute("SELECT name FROM relay").fetchall():
                if name in OLD_RELAY_ROWS:
                    n["relay"].append(name)
                    drop("relay", "name", name)
            for i, kind in db.execute("SELECT id, kind FROM intent").fetchall():
                if kind in OLD_INTENTS:
                    n["intents"] += 1
                    drop("intent", "id", i)
            for name, body in db.execute("SELECT name, body FROM mark WHERE kind='stopped'").fetchall():
                if OLD_NOW_STOP in body:
                    n["now_stops"] += 1
                    if not dry:
                        db.execute("DELETE FROM mark WHERE kind='stopped' AND name=?", (name,))
        db.close()
    home = ctx["home"]
    files = [f for f in OLD_HUB_FILES if os.path.lexists(os.path.join(home, f))]
    known = {proto.STAGE_LOCK.format(safe(m)) for m in M.MACHINES}
    pre, post = proto.STAGE_LOCK.split("{}")
    rd = os.path.join(home, "relay")
    files += [os.path.join("relay", f) for f in sorted(os.listdir(rd) if os.path.isdir(rd) else [])
              if f.startswith(pre) and f.endswith(post) and f not in known]
    remove_hub_files(home, files, dry)
    say(f"hub queue: {n['smoke']} smoke task(s) removed with their claims, marks and placement records; params of "
        f"{n['params']} task(s) rewritten (relay -> verify, machines -> place)")
    say(f"hub queue: {n['skips']} skip line(s) '{OLD_SKIP_FAILED}...' and {n['failures']} failure line(s) removed (failures are "
        f"recorded once per task now); {n['intents']} now/after intent(s), {n['now_stops']} stop(s) made by taskq now removed")
    say(f"hub database: meta rows removed: {', '.join(n['meta']) or 'none'}; relay rows removed: {', '.join(n['relay']) or 'none'}")
    say(f"hub state dir: files removed: {', '.join(files) or 'none'}")


def remove_hub_files(home, files, dry):
    """Remove these paths under the hub state dir (a dir with its contents) and the dirs they leave empty (when not dry)."""
    if dry:
        return
    for f in files:
        p = os.path.join(home, f)
        if os.path.isdir(p) and not os.path.islink(p):
            shutil.rmtree(p)
        else:
            os.remove(p)
    for d in {os.path.dirname(f) for f in files if os.path.dirname(f)}:
        with contextlib.suppress(OSError):
            os.rmdir(os.path.join(home, d))


def hub5(ctx, say, dry):
    files = [f for f in OLD_HUB_FILES5 if os.path.lexists(os.path.join(ctx["home"], f))]
    remove_hub_files(ctx["home"], files, dry)
    say(f"hub state dir: removed: {', '.join(files) or 'none'}")


def hub6(ctx, say, dry):
    import db as D
    home = ctx["home"]
    wd = os.path.join(home, proto.WAKE)
    files = [f for f in OLD_HUB_FILES6 if os.path.lexists(os.path.join(home, f))]
    files += [os.path.join(proto.WAKE, f) for f in sorted(os.listdir(wd) if os.path.isdir(wd) else []) if f.startswith(OLD_WAKES6)]
    remove_hub_files(home, files, dry)
    meta = []
    db = D.connect(ro=dry)
    if db is not None:
        try:
            with D.tx(db) if not dry else contextlib.nullcontext():
                for (k,) in db.execute("SELECT k FROM meta").fetchall():
                    if k in OLD_META6:
                        meta.append(k)
                        if not dry:
                            db.execute("DELETE FROM meta WHERE k=?", (k,))
        finally:
            db.close()
    say(f"hub database: meta rows removed: {', '.join(meta) or 'none'}")
    say(f"hub state dir: removed: {', '.join(files) or 'none'}")


def root6(ctx, say, dry):
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sync"))
    import agent
    d = os.path.dirname(agent.log_path("x"))
    pre, post = OLD_AGENT_WATCH
    files = sorted(f for f in (os.listdir(d) if os.path.isdir(d) else []) if f.startswith(pre) and f.endswith(post))
    if not dry:
        for f in files:
            with contextlib.suppress(FileNotFoundError):
                os.remove(os.path.join(d, f))
    say(f"agent watch files removed: {', '.join(files) or 'none'}")


def root4(ctx, say, dry):
    Q = ctx["queue"]
    if not Q:
        return
    import taskq
    tasks = taskq.read_tasks()
    smoke = {t["key"] for t in tasks if t["key"].startswith(OLD_SMOKE)}
    run = sorted(k for k in smoke if safe(k) in ctx["busy"])
    if run:
        raise Stop(f"smoke task(s) running here: {', '.join(run)}; wait for them to end (or taskq stop them), then run again")
    ssmoke = safe(OLD_SMOKE)
    per_key = []
    for kind in ("claims", "skips", "inputs", "released", "failtail", "stopped"):
        d = os.path.join(Q, proto.QUEUE[kind])
        per_key += [os.path.join(d, f) for f in (os.listdir(d) if os.path.isdir(d) else []) if f.startswith(ssmoke)]
    files = [os.path.join(Q, f) for f in OLD_QUEUE_FILES if os.path.lexists(os.path.join(Q, f))]
    dirs = [d for d in (os.path.join(Q, OLD_FAILURES), os.path.join(ctx["data"][0], OLD_SMOKE_DIR)) if os.path.isdir(d)]
    if not dry:
        if smoke:
            taskq.write_tasks([t for t in tasks if t["key"] not in smoke])
        for p in per_key + dirs:
            shutil.rmtree(p) if os.path.isdir(p) and not os.path.islink(p) else os.remove(p)
        for p in files:
            os.remove(p)
    say(f"{len(smoke)} smoke task(s) removed ({len(per_key)} records); removed: "
        + (", ".join(os.path.relpath(p, ctx["root"]) for p in files + dirs) or "no old switch files or dirs"))


def size7(n):
    return next((f"{n / f:.1f} {u}" for u, f in (("GB", 1e9), ("MB", 1e6), ("kB", 1e3)) if n >= f), f"{n} B")


def to_file7(p, t, st, copy):
    """Replace symlink p by a hard link of its target t (stat st), or by a copy (temp, fsync, mtime kept) when copy is set or the
    link is refused; one rename, so p is never missing -> whether it copied."""
    tmp = p + TMP7
    if os.path.lexists(tmp):
        os.remove(tmp)
    try:
        if not copy:
            try:
                os.link(t, tmp)
            except OSError as e:
                if e.errno not in (errno.EXDEV, errno.EMLINK, errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP):
                    raise
                copy = True
        if copy:
            with open(t, "rb") as fi, open(tmp, "wb") as fo:
                shutil.copyfileobj(fi, fo, 1 << 22)
                fo.flush()
                os.fsync(fo.fileno())
            if os.path.getsize(tmp) != st.st_size:
                raise OSError(errno.EIO, f"copied {os.path.getsize(tmp)} of {st.st_size} bytes")
            os.chmod(tmp, stat.S_IMODE(st.st_mode))
            os.utime(tmp, ns=(st.st_atime_ns, st.st_mtime_ns))
        os.rename(tmp, p)
    except OSError:
        with contextlib.suppress(OSError):
            os.remove(tmp)
        raise
    return copy


def links7(D, B, R, dry):
    """Every symlink under data dir D resolving to a file in blobs dir B becomes a real file (to_file7). -> counts; keep: (dev,
    inode) of the blobs a dry run would link (they stay in use); markers: the half-built view markers (in dirs two levels deep
    or more, where views are)."""
    pre = tuple({os.path.join(x, OLD_BLOBS) + "/" for x in (R, os.path.realpath(R))} | {os.path.realpath(B) + "/"})
    rb = os.path.realpath(B) + "/"
    n = dict(linked=0, copied=0, copy_bytes=0, other=0, dangling=[], failed=[], keep=set(), markers=[])
    stack = [D] if os.path.isdir(D) else []
    while stack:
        d = stack.pop()
        try:
            ents = list(os.scandir(d))
        except FileNotFoundError:
            continue
        except OSError as e:
            n["failed"].append(f"{os.path.relpath(d, D)}: {e.strerror}")
            continue
        dev = None
        for e in ents:
            if not e.is_symlink():
                if e.is_dir(follow_symlinks=False):
                    stack.append(e.path)
                elif e.name == OLD_INCOMPLETE and os.sep in os.path.relpath(d, D) and e.is_file(follow_symlinks=False):
                    n["markers"].append(e.path)
                continue
            rel = os.path.relpath(e.path, D)
            try:
                t = os.path.normpath(os.path.join(d, os.readlink(e.path)))
            except FileNotFoundError:
                continue
            if not t.startswith(pre):
                t = os.path.realpath(e.path)
                if not t.startswith(rb):
                    n["other"] += 1
                    continue
            try:
                st = os.stat(t)
            except (FileNotFoundError, NotADirectoryError):
                n["dangling"].append(f"{rel} -> {t}")
                continue
            if not stat.S_ISREG(st.st_mode):
                n["other"] += 1
                continue
            if dev is None:
                dev = os.stat(d).st_dev
            copy = st.st_dev != dev
            if not dry:
                try:
                    copy = to_file7(e.path, t, st, copy)
                except OSError as x:
                    n["failed"].append(f"{rel}: {x.strerror or x}")
                    continue
            elif not copy:
                n["keep"].add((st.st_dev, st.st_ino))
            n["copied" if copy else "linked"] += 1
            n["copy_bytes"] += st.st_size if copy else 0
    return n


def sweep7(B, keep, dry, until):
    """Under blobs dir B remove the blob files with one link (no data path uses them; keep: (dev, inode) to leave), every record,
    temp files (other names with a dot) and the dirs left empty, until time.monotonic() passes until -> counts."""
    n = dict(blobs=0, bytes=0, records=0, temps=0, kept=0, kept_bytes=0, cut=False)
    stack = [B] if os.path.isdir(B) else []
    while stack:
        d = stack.pop()
        try:
            ents = list(os.scandir(d))
        except FileNotFoundError:
            continue
        for e in ents:
            if time.monotonic() >= until:
                n["cut"] = True
                return n
            if e.is_dir(follow_symlinks=False):
                stack.append(e.path)
                continue
            if e.name.endswith(OLD_BLOB_STAT):
                kind = "records"
            elif OLD_BLOB_NAME.fullmatch(e.name):
                try:
                    x = e.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(x.st_mode) or x.st_nlink > 1 or (x.st_dev, x.st_ino) in keep:
                    n["kept"] += 1
                    n["kept_bytes"] += x.st_size
                    continue
                kind = "blobs"
                n["bytes"] += x.st_size
            elif "." in e.name:
                kind = "temps"
            else:
                continue
            n[kind] += 1
            if not dry:
                with contextlib.suppress(FileNotFoundError):
                    os.remove(e.path)
        if not dry and d != B:
            with contextlib.suppress(OSError):
                os.rmdir(d)
    return n


def root7(ctx, say, dry):
    R = ctx["root"]
    D, B, S = (os.path.join(R, x) for x in (proto.ROOT["data"], OLD_BLOBS, proto.ROOT["state"]))
    w = "would be " if dry else ""
    n = links7(D, B, R, dry)
    say(f"data: {n['linked']} symlinks into {OLD_BLOBS}/ {w}replaced by a hard link of their blob"
        + (f", {n['copied']} by a copy ({size7(n['copy_bytes'])}, another filesystem)" if n["copied"] else "")
        + f"; {n['other']} symlinks elsewhere left")
    if n["dangling"]:
        say(f"data: {len(n['dangling'])} dangling symlinks into {OLD_BLOBS}/ left: " + "; ".join(n["dangling"][:5]))
    if n["failed"]:
        msg = f"{len(n['failed'])} paths under {D} could not be read or rewritten: " + "; ".join(n["failed"][:5])
        if not dry:
            raise Stop(msg + f" (nothing removed from {OLD_BLOBS}/ yet; fix them, then run again)")
        say("data: " + msg)
    if not dry:
        for p in n["markers"]:
            with contextlib.suppress(FileNotFoundError):
                os.remove(p)
    say(f"data: {len(n['markers'])} half-built view markers ({OLD_INCOMPLETE}) {w}removed")
    old = [os.path.join(S, x) for x in (OLD_PINS, OLD_VIEW_LOCK, *(OLD_HASHES + y for y in ("", "-wal", "-shm", "-journal")))]
    old = [p for p in old if os.path.lexists(p)]
    if not dry:
        for p in old:
            shutil.rmtree(p) if os.path.isdir(p) and not os.path.islink(p) else os.remove(p)
    say(f"state: {w}removed: " + (", ".join(os.path.relpath(p, R) for p in old) or "nothing (none there)"))
    if not os.path.isdir(B):
        say(f"{OLD_BLOBS}: none here")
        return
    s = sweep7(B, n["keep"], dry, time.monotonic() + SWEEP7_S)
    say(f"{OLD_BLOBS}: {s['blobs']} blob files no data path uses {w}removed ({size7(s['bytes'])}), {s['records']} records "
        f"({OLD_BLOB_STAT}) and {s['temps']} temp files {w}removed"
        + (f"; stopped after {SWEEP7_S} s, the rest goes with {B}" if s["cut"] else ""))
    left = "" if s["cut"] else f"{s['kept']} files ({size7(s['kept_bytes'])}) {'would stay' if dry else 'stay'}: hard links of data files; "
    say(f"{OLD_BLOBS}: {left}remove {B} by hand once the trainings started before the cutover have ended")


def hub7(ctx, say, dry):
    import db as D
    import relay_store as ST
    n = dict(sets=0, recs=0, cold=0, used=0, views=False)
    db = D.connect(ro=dry)
    if db is not None:
        def dump(v):
            return json.dumps(v, ensure_ascii=False, separators=(",", ":"))

        try:
            with D.tx(db) if not dry else contextlib.nullcontext():
                for i, body in db.execute("SELECT id, links FROM linkset").fetchall():
                    v = json.loads(body)
                    if isinstance(v, dict):
                        n["sets"] += 1
                        if not dry:
                            db.execute("UPDATE linkset SET links=? WHERE id=?", (dump(sorted(v)), i))
                used = {}
                for site, key, body in db.execute("SELECT site, key, body FROM placed").fetchall():
                    b = json.loads(body)
                    used.setdefault(site, set()).update(*(b.get(f) or [] for f in ("views", "placed", "outs", "cleanup")))
                    if OLD_LINKSET in b:
                        n["recs"] += 1
                        if not dry:
                            db.execute("UPDATE placed SET body=? WHERE site=? AND key=?",
                                       (dump({"files" if k == OLD_LINKSET else k: v for k, v in b.items()}), site, key))
                row = db.execute("SELECT body FROM relay WHERE name=?", (OLD_VIEWS,)).fetchone()
                if row:
                    n["views"] = True
                    c = db.execute("SELECT body FROM relay WHERE name='cold'").fetchone()
                    cold = json.loads(c[0]) if c else {}
                    for m, vs in json.loads(row[0]).items():
                        u = used.get(m, set())
                        anc = ST.ancestors(u)
                        for rel, t in vs.items():
                            if ST.overlaps(rel, u, anc):
                                n["used"] += 1
                            else:
                                n["cold"] += 1
                                cold.setdefault(m, {}).setdefault(rel, t)
                    if not dry:
                        if cold:
                            db.execute("INSERT INTO relay(name, body) VALUES('cold', ?) ON CONFLICT(name) DO UPDATE SET body=excluded.body",
                                       (dump(cold),))
                        db.execute("DELETE FROM relay WHERE name=?", (OLD_VIEWS,))
        finally:
            db.close()
    w = "would be " if dry else ""
    say(f"hub database: {n['sets']} input link sets {w}rewritten to their sorted paths, {n['recs']} key records "
        f"{'would have' if dry else 'had'} {OLD_LINKSET} renamed to files (same id)")
    say("hub database: view registry " + (f"{w}removed: {n['cold']} views no key record uses {w}moved to cold (time kept), "
                                           f"{n['used']} still used by a key record dropped" if n["views"] else "already gone"))


STEPS = [Step(4, "release 2: smoke tasks, executor switch files, per-machine failure records, retired logs and locks removed; "
                 "task params relay -> verify, machines -> place", hub=hub4, root=root4),
         Step(5, "hub jobs and resident workers: the hub's record of seen pueue tasks and its pueue-add scripts removed", hub=hub5),
         Step(6, "hub loop without watches or due times: the hub's watch.json, its meta pass_due and old wake files, the agents' "
                 "watch files removed", hub=hub6, root=root6),
         Step(7, "inputs as plain files by path: each data symlink into the blobs becomes a hard link of its blob; unused blobs, their "
                 "records, pins, view markers, the view lock and the sha256 cache removed; input link sets become path lists, the view "
                 "registry becomes cold paths",
              hub=hub7, root=root7)]
assert [s.to for s in STEPS] == list(range(MIN_FORMAT + 1, proto.FORMAT + 1)), "one step per format from MIN_FORMAT + 1 to proto.FORMAT"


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
        tmp = f"{cur}.tmp.{os.getpid()}"
        if os.path.lexists(tmp):
            os.remove(tmp)
        os.symlink(os.path.basename(b), tmp)
        os.replace(tmp, cur)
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
    """Hold the pass lock (monitor/health.py pass_lock) until this process ends -> the open file; a pass is running -> Stop."""
    import fcntl
    import cfg
    d = cfg.state("health")
    os.makedirs(d, exist_ok=True)
    f = open(os.path.join(d, proto.PASS + ".lock"), "a+")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise Stop("a scheduling pass is running (stop taskq hub run, wait for it to end) - nothing changed") from None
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


def main(argv):
    if argv[:1] == ["root"]:
        return root_main(argv)
    ap = argparse.ArgumentParser(prog="taskq self migrate", description=__doc__.split("\n")[0])
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--list", action="store_true", help="only list what is pending and what it would change (the default)")
    g.add_argument("--apply", action="store_true", help="run the pending steps (snapshot of the hub state first)")
    a = ap.parse_args(argv)
    import cfg
    cfg.use_config()
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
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
        db_v = None
        if os.path.exists(dbp):
            c = sqlite3.connect(dbp)
            c.execute("PRAGMA query_only=ON")
            db_v = c.execute("PRAGMA user_version").fetchone()[0]
            c.close()
        if db_v is not None and db_v > D.VERSION:
            problems.append(f"hub database {dbp}: schema {db_v}, newer than this code's {D.VERSION} (update taskq first)")
            say(problems[-1])
        elif db_v and db_v < D.UPGRADE[0]:
            problems.append(f"hub database {dbp}: schema {db_v}, this taskq brings schema {D.UPGRADE[0]} and newer to {D.VERSION} "
                            "(run self migrate of an older taskq first)")
            say(problems[-1])
        else:
            db_todo = db_v is None or db_v < D.VERSION
            say(f"hub database {dbp}: " + ("none yet" if db_v is None else f"schema {db_v}")
                + (f", --apply brings it to schema {D.VERSION}" if db_todo else ", nothing to do"))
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


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

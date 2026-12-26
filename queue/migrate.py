"""taskq self migrate: check every on-disk format and initialize an empty Hub database.

Changing a root format requires an explicit migration in the release that introduces it.
Current executors only need the format check. No queue or running worker is switched here.
"""
import argparse
import contextlib
import os
import re
import tempfile
import shutil
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import common as C  # noqa: E402



class Stop(Exception):
    """Refuse an unsafe upgrade."""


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
    if version in (7, 8, 9):
        return f"{label}: format {version} requires coordinated offline conversion (see queue/README.md)"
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
    v = D.inspect_schema(path, check=True)
    print(f"hub database {path}: schema {v}" + (", nothing to do" if v else f", --apply brings it to schema {D.VERSION}"))
    return not v


def migrate_hub(apply):
    import cfg
    import db as D
    import mtab as M
    home, path = cfg.state().rstrip("/"), D.path()
    print(f"this taskq: on-disk format {proto.FORMAT}")
    problems = [check_format(f"hub {home}", C.format_on_disk())]
    import switches
    try:
        needed = check_schema(path)
        controls = switches.Controls() if needed else switches.Controls.read()
        if controls.error:
            raise Stop(controls.error)
    except (Stop, sqlite3.Error) as e:
        raise Stop(f"cannot apply yet: {e}") from e
    for name, machine in M.MACHINES.items():
        if machine.get("root"):
            if controls.contact(name):
                problems.append(f"{name}: paused, cannot verify root")
                continue
            v = read_root(name)
            if v is None:
                print(f"{M.label(name)}: no root yet")
            else:
                problems.append(check_format(M.label(name), v))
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
        if not check_schema(path):
            return
        snapshot(home, proto.FORMAT, print)
        D.connect(create=True).close()
        print(f"hub database {path}: schema {D.VERSION}")


def _legacy_attempt(job, version):
    return job["ref"] if version == 9 else proto.digest([job["id"], job["started"]])[:24]


def _zero_traffic_v7(job, sample, position):
    """Format 7 created counters only with the first stream. Accept only a settled, stream-free snapshot."""
    # sample_for already checked the model and the exact job start. In v7
    # even a zero-length stream left additional fields, never just file progress.
    if not sample or sample.keys() - {"started", "model", "last", "wait", "files", "batches", "outcome", "body"}:
        return False
    if (job["state"] != "done"
            or job["attempt"] != _legacy_attempt(job, 7)
            or position != [0, True] or type(position[0]) is not int or position[1] is not True):
        return False
    # The terminal event and exit record can straddle one sampling tick.
    start, end, last = job["started"], job["ended"], sample["last"]
    if (not start <= end <= time.time() + proto.XFER_SAMPLE or not start <= last <= end + proto.XFER_SAMPLE
            or sample.get("wait") is not None or not start <= (sample.get("files") or {}).get("at", last) <= last):
        return False
    # v7 could finish before opening the tunnel (including verification
    # and acknowledgement recovery), or explicitly report no payload.
    if "body" in sample and sample["body"] not in ("none", "empty"):
        return False
    outcome = sample.get("outcome")
    if job.get("step") == proto.TRANSFER_STEPS["fetch"]:
        return outcome in ("published", "partial")
    if job.get("step") == proto.TRANSFER_STEPS["stage"]:
        return outcome in ("deferred", "cancelled", "refused", "delivered") or outcome == "checked" and "body" not in sample
    return False


def offline(root, apply, *, inventories=(), quarantine=()):
    """Local-only, coordinated migration. All old launchers, receivers and schedulers must be stopped externally."""
    import cfg
    import jobs
    from pathlib import Path

    def entries(path):
        if path.is_symlink():
            raise Stop(f"linked control directory {path}")
        try:
            return os.listdir(path)
        except FileNotFoundError:
            return []

    hub = root is None
    home = Path(cfg.state() if hub else root).resolve(strict=True)
    stamp = home / (proto.FORMAT_FILE if hub else proto.ROOT["format"])
    version = C.format_on_disk(stamp)
    if stamp.resolve() != stamp or version not in (7, 8, 9, proto.FORMAT):
        raise Stop(f"{stamp}: offline conversion requires format 7, 8 or 9")
    print(f"local inventory {home} ({version} -> {proto.FORMAT})")
    if version == proto.FORMAT:
        print("already converted")
        return
    if hub and (inventories or quarantine):
        raise Stop("cache options require --offline-root")
    blockers = {}
    zero_samples = {}
    directory = str(home / (proto.JOBS if hub else proto.ROOT["jobs"]))
    attempts = jobs.jobs(directory, strict=True)
    legacy = [j for j in attempts if "attempt" not in j]
    for j in legacy:
        # Freeze the original cursor before rewriting metadata changes its physical reference.
        j["attempt"] = _legacy_attempt(j, version)
    jobs.by_attempt(attempts)
    blockers["live jobs"] = [j["id"] for j in attempts if j["state"] == "running"]
    with (pass_lock() if hub and apply else contextlib.nullcontext()):
        if hub:
            import db
            conn = db.connect(ro=True)
            if conn is None:
                raise Stop("Hub database unavailable")
            with contextlib.closing(conn):
                import ws
                import json
                cursor = db.get_meta(conn, proto.TRAFFIC_CURSOR, {})
                positions = cursor.get("jobs", {})
                blockers["unsettled traffic"] = []
                for j in attempts:
                    old = f'{j["id"]}:{j["started"]}'
                    path = jobs.path(directory, j["id"], "xfer")
                    sample = jobs.sample_for(directory, j) if os.path.lexists(path) else None
                    if version == 7 and _zero_traffic_v7(j, sample, positions.get(old)):
                        sample = dict(sample, sent=0, traffic_bins=[])
                        zero_samples[path] = sample
                    if version < 9 and old in positions:
                        if j["attempt"] in positions:
                            raise Stop(f"conflicting traffic cursors for job {j['id']}")
                        positions[j["attempt"]] = positions.pop(old)
                    if sample is not None and (not jobs.covered(sample) or positions.get(j["attempt"]) != [sample["sent"], True]):
                        blockers["unsettled traffic"].append(j["id"])
                    if j["state"] in ("failed", "stopped"):
                        print("failure evidence", j["id"], j["name"])
                if zero_samples:
                    print("normalize format 7 zero-byte samples", sorted(zero_samples))
                grants = []
                for key, params, added in conn.execute("SELECT key,params,added FROM task"):
                    print("queued", key, added)
                    step = ws.of_task(dict(params=json.loads(params), recipe=proto.WS_RECIPE))
                    if not step or step["step"] >= step["n"]:
                        continue
                    path, i = ws.parse_key(key)
                    child = ws.step_key(path, i+1)
                    parent = conn.execute("SELECT id FROM log WHERE source='taskq' AND key=? AND t=? AND kind IN (?,?)",
                                          (key, added, proto.EV_SUBMITTED, proto.EV_ADVANCED)).fetchall()
                    used = len(parent) == 1 and conn.execute(
                        "SELECT 1 FROM log WHERE source='taskq' AND key=? AND id>? AND kind IN (?,?)",
                        (child, parent[0][0], proto.EV_SUBMITTED, proto.EV_ADVANCED)).fetchone()
                    # Missing old logs cannot prove that a removed child was never submitted.
                    grant = "used" if used else "unverified"
                    print("advancement", key, child, grant)
                    grants.append((proto.ADVANCE, key, grant))
                blockers["controls"] = conn.execute("SELECT id,kind,key FROM intent WHERE state='active'").fetchall()
                print("switches", conn.execute("SELECT name,target FROM switch").fetchall())
                print("site reports (freshness unverified)", conn.execute("SELECT name FROM site").fetchall())
                print("control records", conn.execute("SELECT kind,count(*) FROM mark GROUP BY kind").fetchall())
                blockers["claims"] = conn.execute("SELECT key FROM claim").fetchall()
                blockers["placements"] = conn.execute("SELECT site,key FROM placed").fetchall()
        else:
            import qstore
            store = qstore.FileStore(str(home / proto.ROOT["queue"]))
            if not store.exists() or os.path.realpath(store.where()) != store.where():
                raise Stop("queue missing or linked")
            rows, bad = store.read_tasks()
            blockers["queue"] = [t["key"] for t in rows] + [n for n, _ in bad]
            blockers["claims"] = entries(Path(store.path(proto.QUEUE["claims"])))
            import ws_files
            data = Path(ws_files.data_dir(home))
            shared, unknown = [], []
            for name in entries(data / proto.WS_COPIES):
                path = data / proto.WS_COPIES / name
                if proto.copy_root(proto.WS_COPIES + "/" + name, shared=True) and not path.is_symlink():
                    shared.append(name)
                else:
                    unknown.append(name)
            import mounted
            import delivery
            import site_ops
            import json
            manifests, verified = {}, {}
            for file in inventories:
                inv = mounted.Inventory(json.loads(Path(file).read_text()))
                roots = {b: inv.roots[b] for b in inv.shared}
                diff = delivery.compare(str(data), roots, mounted.Verified(), site_ops)
                for rel in inv.shared:
                    manifests[os.path.basename(rel)] = diff.get(rel, [])
                    verified[os.path.basename(rel)] = inv.roots[rel][1]
            pending = set(quarantine)
            if pending - set(shared):
                raise Stop(f"unknown quarantine targets {pending - set(shared)}")
            print("shared roots", {name: manifests.get(name, "no trusted inventory") for name in shared})
            blockers["unverified shared roots (supply --inventory or --quarantine NAME)"] = [
                n for n in shared if n not in pending and manifests.get(n) != []]
            print("quarantine requests", sorted(pending))
            print("existing quarantine", entries(home / proto.ROOT["quarantine"]))
            blockers["private or unknown roots"] = unknown
            for k in ("copies", "inbox"):
                path = home / proto.ROOT[k]
                blockers[k] = [n for n in entries(path) if k != "inbox" or not (path/n).is_dir() or entries(path/n)]
            for path in (data, home / proto.ROOT["tmp"]):
                print(path, "device", path.stat().st_dev, "free bytes", shutil.disk_usage(path).free)
        print("counts", {k: len(v) for k, v in blockers.items()})
        print("local blockers", blockers)
        print("external processes, scheduler, remote reports and unfinished Store publications require separate checks")
        if not apply:
            return
        if any(blockers.values()):
            raise Stop("finish all outstanding work on the old version before switching")
        if hub:
            snapshot(str(home), version, print)
            for path, sample in zero_samples.items():
                jobs.write_json(path, sample)
        for j in legacy:
            path = jobs.path(directory, j["id"], "meta")
            jobs.write_json(path, dict(jobs.read_json(path, strict=True), attempt=j["attempt"]))
        if legacy or zero_samples:
            C.fsync_paths([directory])
        if hub:
            with contextlib.closing(db.connect()) as conn, db.tx(conn):
                import switches
                for target, in conn.execute("SELECT target FROM switch WHERE name='pause'"):
                    if db.get_meta(conn, "pause:" + target) is None:
                        switches.new_pause(conn, target)
                if positions:
                    db.set_meta(conn, proto.TRAFFIC_CURSOR, cursor)
                conn.executemany("INSERT OR IGNORE INTO mark(kind,key,body) VALUES(?,?,?)", grants)
        else:
            for name in sorted(set(shared) - pending):
                rel = proto.WS_COPIES + "/" + name
                delivery.remember_shared(str(home), rel, str(data / rel), verified[name])
            for name in sorted(pending):
                print("isolated", delivery.quarantine(str(home), str(data / proto.WS_COPIES / name)))
        C.write_format(proto.FORMAT, str(stamp))
        C.fsync_paths([str(stamp.parent)])


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq self migrate", description=__doc__.split("\n")[0])
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--list", action="store_true", help="only list what is pending and what it would change (the default)")
    g.add_argument("--apply", action="store_true", help="initialize an empty database (snapshot of the hub state first)")
    local = ap.add_mutually_exclusive_group()
    local.add_argument("--offline-root", help="inspect a stopped executor or Store root locally, --apply converts format 7, 8 or 9")
    local.add_argument("--offline-hub", action="store_true", help="inspect this stopped Hub locally, --apply converts format 7, 8 or 9")
    ap.add_argument("--inventory", action="append", default=[], help="trusted Store workspace inventory JSON (repeatable)")
    ap.add_argument("--quarantine", action="append", default=[], metavar="NAME", help="isolate this unreferenced shared root after drain")
    a = ap.parse_args(argv)
    import cfg
    cfg.use_config()
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
    try:
        if a.offline_root is not None or a.offline_hub:
            offline(a.offline_root, a.apply, inventories=a.inventory, quarantine=a.quarantine)
        else:
            migrate_hub(a.apply)
    except (Stop, ValueError, OSError, sqlite3.Error) as e:
        print(f"taskq self migrate: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

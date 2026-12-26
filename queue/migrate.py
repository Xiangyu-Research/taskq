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


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq self migrate", description=__doc__.split("\n")[0])
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--list", action="store_true", help="only list what is pending and what it would change (the default)")
    g.add_argument("--apply", action="store_true", help="initialize an empty database (snapshot of the hub state first)")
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

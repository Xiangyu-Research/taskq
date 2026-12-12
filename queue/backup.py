#!/usr/bin/env python3
"""Backups: the dirs in a backup machine's backup_paths (machine table) are copied from the store to <its backup dir>/<their
name> there, again BACKUP_EVERY after the last copy started (queue/README.md "Backups"). Each pass starts the copies that are
due as hub jobs (backup:<machine>); a job runs the store operation backup (site_ops.py, tunnel.mirror).

    taskq internal backup <machine>    copy that machine's backup_paths there now (the hub job runs backup.py run <machine>)
"""
import os
import shlex
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import proto as P  # noqa: E402


def targets(M):
    """Backup machines other than the store with backup_paths → [name]."""
    return [n for n in M.backups() if n != M.store() and M.machine(n).get("backup_paths")]


def what(M, n):
    m = M.machine(n)
    return f"backup of {', '.join(m['backup_paths'])} to {M.label(n)}:{m['backup']}"


def plan(s, now=None):
    """→ (machines whose backup is due, problems {id: alert}). Due: no backup job to it on the hub yet, or the newest one (lost
    ones left out: the hub restarted under them) has ended and started BACKUP_EVERY ago; not while the machine is paused or this
    pass found it unreachable. A newest one that failed or was stopped is a problem until a later one succeeds."""
    M = cfg.mtab()
    now = now or time.time()
    hub = M.hub()
    mine = (s.get("jobs") or {}).get(hub)
    if mine is None:
        return [], {}
    due, stuck = [], {}
    for n in targets(M):
        got = [j for j in mine if j["name"] == f"{P.BACKUP}:{n}" and j["state"] != "lost"]
        j = got[-1] if got else None
        if j and j["state"] == "running":
            continue
        if j and j["state"] in ("failed", "stopped"):
            how = "stopped by hand" if j["state"] == "stopped" else f"exit {j['rc']}"
            stuck[P.alert_id("backup", "failed", n)] = P.alert(
                f"the {what(M, n)} failed ({hub} job {j['id']}, {how}); it runs again {P.span(P.BACKUP_EVERY)} after that one "
                f"started. Its output: taskq jobs log {j['id']}", machine=n, job=j["id"], rc=j["rc"])
        if j and now - j["started"] < P.BACKUP_EVERY:
            continue
        if M.paused(n) or (s.get("ok") or {}).get(n) is False:
            continue
        due.append(n)
    return due, stuck


def run_due(s, dry=False):
    """Start the backups that are due (plan) as hub jobs → (lines for the pass, problems)."""
    import events
    import jobs
    import refill
    M = cfg.mtab()
    due, stuck = plan(s)
    msgs = []
    for n in due:
        doing = what(M, n)
        if dry:
            msgs.append(f"would start the {doing}")
            continue
        cmd = f"python3 {shlex.quote(cfg.local('queue', 'backup.py'))} run {shlex.quote(n)}"
        try:
            jid = refill.add(P.BACKUP, n, cmd, n, doing)
        except jobs.Busy:
            continue
        except Exception as e:  # noqa: BLE001
            stuck[P.alert_id("backup", "start", n)] = P.alert(f"could not start the {doing} on {M.hub()}: {e}"[:300], machine=n)
            continue
        msgs.append(f"started the {doing} ({M.hub()} job {jid})")
    if msgs and not dry:
        events.lines("backup", msgs)
    return msgs, stuck


def main(argv):
    usage = f"usage: taskq internal backup <machine>\n\n{__doc__.strip()}"
    if argv[1:2] and argv[1] in ("-h", "--help"):
        print(usage)
        return 0
    if len(argv) != 2 or argv[0] != "run":
        print(usage, file=sys.stderr)
        return 2
    import common as C
    import relay_remote as RM
    import relay_transfer as RT
    M = cfg.mtab()
    n = argv[1]
    if n not in targets(M):
        print(f"taskq internal backup: {n} is not a backup machine with backup_paths (other than the store): {', '.join(targets(M)) or 'none'}", file=sys.stderr)
        return 2
    why = C.format_problem()
    if why:
        print(f"taskq internal backup: not run: {why}", file=sys.stderr)
        return 1
    m = M.machine(n)
    t0 = time.time()
    try:
        got = RM.store_op("backup", dict(to=n, into=m["backup"], paths=list(m["backup_paths"])), timeout=RT.MOVE_TIMEOUT, say=print)
    except RuntimeError as e:
        print(f"taskq internal backup {n}: {e}", file=sys.stderr)
        return 1
    for r in got:
        print(f"{r['path']}: {r['files']} files ({r['bytes'] / 1e9:.2f} GB) and {r['links']} links copied, {r['same']} files already there")
    print(f"the {what(M, n)} is done ({(time.time() - t0) / 60:.0f} min)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

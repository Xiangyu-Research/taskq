#!/usr/bin/env python3
"""One task's history: each training part (run_task.sh's part logs), event log rows about it, and its hub jobs.

    taskq show <key> --log [--data DIR] [--json]
    taskq log <key> --data DIR [--json]     the same for one data dir (a fixed form scripts read)

Parts: each header line (proto.LOG_HEAD) in <data dir>/logs/tasks/<safe key>__<job>_part<part>.log is one part: job, machine
(by job name), host, part number, env, code, start; later lines give the end (proto.TASKLOG_STATES): done, command ended and
exit code, not started, GPU never free, stopped as stalled; with none, a log updated within FRESH_LOG is still running,
otherwise it has no end record. path is the log's full path; other content in the log (the task's own output) is the user's
to read.
Data dir: --data, else cfg.data_dir(). On the hub, parts trained on executors appear only after the fetch (the fetch brings
this task's part logs). Before fetch, show --log includes the last executor snapshot in text mode.
The fixed JSON and --data forms always describe the specified data directory.
The event log (hub database) and the hub's jobs (stage, fetch, archive; queue/jobs.py) exist only on the hub; elsewhere they
are empty.
--json: one JSON line, fields in proto's TASKLOG_*.
"""
import argparse
import glob
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
from common import open_log  # noqa: E402
import proto  # noqa: E402

HEAD = re.compile(proto.LOG_HEAD)
LINE_TS = re.compile(proto.LOG_LINE_TS)
ENDED = re.compile(proto.LOG_ENDED)
DONE = re.compile(proto.LOG_DONE)
NOT_STARTED = re.compile(proto.LOG_NOT_STARTED)
STALLED = re.compile(proto.LOG_STALLED)


def data_dir(arg=None):
    if arg:
        return os.path.expanduser(arg)
    try:
        return cfg.data_dir()
    except Exception:  # noqa: BLE001
        return ""


def machine_of(job):
    try:
        return cfg.mtab().machine_of_jobtag(job)
    except Exception:  # noqa: BLE001
        return None


def log_files(key, data):
    """Only history looks at ambiguous old filenames; parse verifies the header before showing them."""
    safe = proto.safe(key)
    standard = set(proto.part_files(data, safe, "*.log"))
    stem = glob.escape(os.path.join(data, proto.TASK_LOGS, safe + proto.SAFE))
    older = set(glob.iglob(stem + f"*_{proto.LOG_PART}[0-9]*.log"))
    return sorted(standard | older)


def parse(path, key, now=None):
    """One part log -> [parts] (proto.TASKLOG_ATTEMPT)."""
    out, cur = [], None
    filename = os.path.basename(path)
    safe = proto.safe(key)
    legacy = not proto.is_part_log(filename, safe)
    try:
        log = open(path, errors="replace", opener=open_log)
    except OSError:
        return []
    with log as f:
        for ln in f:
            ln = ln.rstrip("\n")
            m = HEAD.fullmatch(ln)
            if m:
                cur = None
                if m.group(3) != key:
                    continue
                job, part = m.group(1), int(m.group(4))
                job = job[:-len(f"_{part}")] if job.endswith(f"_{part}") else job
                if legacy and filename != f"{safe}{proto.SAFE}{job}_{proto.LOG_PART}{part}.log":
                    continue
                cur = dict(file=filename, path=path, job=job, machine=machine_of(job), host=m.group(2), part=part,
                           env=m.group(5), code=m.group(6), start=m.group(7), end=None, last=m.group(7), state=None, exit=None, note=None)
                out.append(cur)
                continue
            if cur is None:
                continue
            t = LINE_TS.match(ln)
            if t:
                cur["last"] = t.group(1)
            if m := DONE.fullmatch(ln):
                cur.update(state="done", end=m.group(1) or cur["last"], exit=0)
            elif m := STALLED.match(ln):
                cur.update(state="stalled", end=m.group(1), note=m.group(2))
            elif m := ENDED.match(ln):
                rc, rest = int(m.group(2)), m.group(3)
                stopped = rest == "stopped by the worker"
                st = "unreadable" if rest.startswith(proto.LOG_UNREADABLE) else ("ended" if stopped else "not_done" if rc == 0 else "failed")
                cur.update(state=st, end=m.group(1), exit=rc, note=rest if stopped else None)
            elif m := NOT_STARTED.match(ln):
                cur.update(state="not_started", end=m.group(1), note=m.group(2))
    if out and out[-1]["state"] is None:
        try:
            age = (now or time.time()) - os.path.getmtime(path)
        except OSError:
            age = None
        out[-1]["state"] = "running" if age is not None and age < proto.FRESH_LOG else None
    for a in out:
        a["state"] = a["state"] or "ended"
    return out


def attempts(key, data, now=None):
    out = [a for p in log_files(key, data) for a in parse(p, key, now)]
    return sorted(out, key=lambda a: (a["start"], a["part"]))


def events(key):
    """Event log rows about this key (hub database; none elsewhere). A key followed by a letter, digit or / is another task."""
    try:
        import db as D
        import events as EV
        db = D.connect(ro=True)
    except Exception:  # noqa: BLE001
        return []
    if db is None:
        return []
    try:
        return [dict(log=r["source"], time=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["t"])), text=r["msg"])
                for r in EV.query(db, key=key)]
    finally:
        db.close()


def hub_jobs(key):
    """Public transfer job history for this key, oldest first."""
    import jobs
    from relay_flow import task_transfer_job
    return [{k: j.get(k) for k in proto.TASKLOG_JOB}
            for j in jobs.jobs(cfg.state(proto.JOBS)) if task_transfer_job(j, key)]


def collect(key, data, now=None):
    return dict(version=proto.VERSION, key=key, data=data, attempts=attempts(key, data, now) if data else [],
                events=events(key), jobs=hub_jobs(key))


def show(r):
    print(f"task {r['key']} (data dir {r['data'] or 'unknown'}): {len(r['attempts'])} parts")
    for a in r["attempts"]:
        res = proto.TASKLOG_STATES.get(a["state"], a["state"])
        if a["exit"] not in (None, 0):
            res += f" (exit {a['exit']})"
        if a["note"]:
            res += f": {a['note']}"
        where = a["machine"] if a["machine"] and a["machine"] != a["job"] else ""
        print(f"  part {a['part']}  job {a['job']}{f' ({where})' if where else ''} @ {a['host']}  {a['start']} -> {a['end'] or a['last']}  "
              f"{res}  env {a['env']}  code {a['code']}")
    if r["events"]:
        print(f"\n{len(r['events'])} event log rows about it:")
        for e in r["events"]:
            print(f"  {e['time'] or '':19}  {e['log']:8} {e['text']}")
    if r["jobs"]:
        print(f"\n{len(r['jobs'])} hub jobs (output: taskq jobs log <id>):")
        for j in r["jobs"]:
            rc = "" if j["rc"] in (None, 0) else f" {j['rc']}"
            print(f"  {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(j['started']))}  job {j['id']}  {j['state']}{rc}  {j['name']}"
                  + (f"  ({j['label']})" if j.get("label") else ""))


def active_tails(key, sites, now=None):
    """Display only the still-assigned attempt, without querying an executor or exposing the claim."""
    import taskq
    import taskstate as TS

    try:
        ci = taskq.claim_info(key)
        if not ci or not taskq.find_task(key) or taskq.stopped_info(key) is not None:
            return
        latest = taskq.claim_info(key) or {}
    except (OSError, ValueError, sqlite3.DatabaseError, taskq.DiskError):
        return
    identity = lambda c: (c.get("assigned"), c.get("token"), c.get("since"))  # noqa: E731
    if identity(ci) != identity(latest):
        return
    owner = dict(key=key, assigned=ci.get("assigned"), claim_token=ci.get("token"), state=proto.S_CLAIMED)
    site = TS.claim_site(owner)
    snap = TS.claim_snapshot(owner, sites)
    if not snap or snap.get("state") != proto.S_CLAIMED or snap.get("claim_confirmed") is False:
        return
    row = sites[site]
    captured = row.get("time")
    if not isinstance(captured, (int, float)):
        return
    now = now or datetime.now()
    label = "stale snapshot" if TS.stale_observation(row, now) else "snapshot"
    for name, lines in ((row.get("tails") or {}).get(key) or {}).items():
        yield site, name, lines, captured, label
    if key in (row.get("tail_clipped") or ()):
        yield site, "log preview", ["Additional lines did not fit the executor snapshot budget."], captured, label


def run(key, data=None, as_json=False, prog="taskq log"):
    path = data_dir(data)
    if data and not os.path.isdir(path):
        print(f"{prog}: no data dir {path}", file=sys.stderr)
        return 2
    r = collect(key, path)
    if as_json:
        print(json.dumps(r, ensure_ascii=False))
    else:
        show(r)
        if not data:
            try:
                import hubstate
            except ImportError:  # executor bundles have no hub database
                return 0
            for site, name, lines, captured, label in active_tails(key, hubstate.sites()):
                stamp = time.strftime("%F %T", time.localtime(captured))
                print(f"\n{site}  {name}  ({label} {stamp})")
                for line in lines:
                    print(f"  | {line}")
    return 0


def main(argv):
    ap = argparse.ArgumentParser(description="One task's training parts, event log rows about it, and its hub jobs, for one data dir "
                                 "(taskq show <key> --log: the same, by default for this machine's data dir)")
    ap.add_argument("key")
    ap.add_argument("--data", required=True, help="data dir")
    ap.add_argument("--json", action="store_true", help="one JSON line (proto's TASKLOG_*)")
    a = ap.parse_args(argv)
    return run(a.key, a.data, a.json)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

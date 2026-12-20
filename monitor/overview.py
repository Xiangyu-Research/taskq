#!/usr/bin/env python3
"""Result inventory and progress history. Only --inventory probes machines for diagnostics."""
import argparse
import json
import os
import re
import sys
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import hubstate as HS  # noqa: E402
import taskstate as TS  # noqa: E402
import cfg  # noqa: E402
import plain as PL  # noqa: E402
import spec as S  # noqa: E402
import workload  # noqa: E402

M = cfg.mtab()


def best_copy(sources, key):
    """Prefer final results, then epochs, then latest finish. Ties keep the first source."""
    def score(item):
        f = item[1]
        runs = f.get("runs") or []
        return bool(f.get("final")), S.epochs_done(f), max((r.get("end") or "" for r in runs), default="")
    copies = ((src, f) for src in sources if (f := (src.get("tasks") or {}).get(key)))
    return max(copies, key=score, default=({}, None))


def part_index(sources, keys):
    """Index each log once by its longest matching task key, including old job tags containing SAFE."""
    parts, machines = {}, {}
    logs = {s["name"]: s for src in sources for s in src.get("seglogs") or []}
    for name, s in logs.items():
        key = S.part_key(name, keys)
        m = key and re.fullmatch(rf"(.+)_{proto.LOG_PART}(\d+)\.log", name[len(key) + len(proto.SAFE):])
        if not m:
            continue
        job, part = m.groups()
        if job not in machines:
            machines[job] = M.machine_of_jobtag(job)
        c = re.search(proto.LOG_HEAD_CODE, s.get("first") or "")
        parts.setdefault(key, []).append(dict(name=name, job=job, part=int(part), machine=machines[job],
                                              trained=bool(s.get("trained", True)), commit=c.group(1) if c else None))
    return parts


def jobs_view(js):
    """A machine's jobs (queue/jobs.py dicts; None when not read), each with about: plain.label of its label (a worker's: its name)."""
    return None if js is None else [dict(j, about=about(j.get("label") or j["name"])) for j in js]


def about(label):
    """Job label -> plain.label's [experiment, what, short] (intermediate step -> None); unknown -> ["Other", label, None]."""
    try:
        r = PL.label(label or "")
    except Exception:  # noqa: BLE001
        return ["Other", label or "", None]
    return list(r) if r else None


def sources_of(s, sites, now):
    # A Store can also be an executor. Keep both copies even when their labels match.
    srcs = s.get("src") or {}
    sources = [dict(srcs[n], name=n, label=M.label(n), kind="machine", time=None)
               for n in M.MACHINES if n in (s.get("ok") or {}) and n in srcs]
    sources.extend(dict(name=n, label=M.label(n), kind="relay", time=r["time"], tasks=r["tasks"], seglogs=r.get("seglogs"))
                   for n, r in sites.items() if not TS.stale_observation(r, now))
    return sources


def use_copy(task, row):
    """A historical copy can never supply progress for a live or uncertain assignment."""
    return row["word"] not in (TS.UNOBSERVED, TS.STOPPING) and not (task.get("assigned") and row["state"] == proto.S_CLAIMED)


def copy_progress(row, copy):
    return S.progress_of(copy) if copy and (not copy.get("final") or row["state"] == proto.S_DONE) else row


def progress_record(row, pg=None, site=None, suspect=(), *, task=None):
    pg = row if pg is None else pg
    data = dict(epochs=pg["epochs"], total=pg["total"], word=row["word"])
    if task and row["word"] in proto.ACTIVE_WORDS:
        sp = task.get("spec") or task
        data.update(family=workload.family(sp, row["step"]),
                    gpu_share=workload.gpu_share(row["where"], S.kind_of(sp), row.get("worker")))
    return dict(key=row["key"], added=row["added"], state=row["state"], progress=pg["frac"], site=row["where"] or site,
                data=data,
                **({"unknown_sources": suspect} if suspect else {}))


def progress_rows(s, rows, sites):
    """A scheduling pass can also observe historical copies of unassigned work."""
    sources = sources_of(s, sites, s["now"])
    missing = frozenset(s.get("collect") or ())
    incomplete = {}
    for name, observed in (s.get("src") or {}).items():
        if name not in missing:
            for key in set(observed.get("stuck") or ()) | set(observed.get("errors") or ()):
                if key != "@seglogs":
                    incomplete.setdefault(key, set()).add(name)
    for task in s["taskq"][M.hub()]["tasks"]:
        key = task["key"]
        row = rows[key]
        if use_copy(task, row):
            src, copy = best_copy(sources, key)
            yield progress_record(row, copy_progress(row, copy), src.get("name"), missing | incomplete.get(key, set()))
        else:
            yield progress_record(row, task=task)


def build(s, relay=None):
    """Raw result evidence only. An older copy is never a statement about the current claim."""
    now = s.get("now") or datetime.now()
    hub = M.hub()
    q = (s.get("taskq") or {}).get(hub)
    queue = q["tasks"] if TS.queue_readable(q) else []
    seen = [n for n in M.MACHINES if n in (s.get("ok") or {})]
    sites, errors = HS.view_sites() if relay is None else (relay, {})
    sources = sources_of(s, sites, now)
    index = part_index(sources, {proto.safe(t["key"]) for t in queue})
    tasks = []
    for task in queue:
        key = task["key"]
        src, f = best_copy(sources, key)
        copy = None
        if f:
            runs = f.get("runs") or []
            local = src["kind"] == "machine"
            copy = dict(source=src["name"], final=bool(f.get("final")),
                        epochs=S.epochs_done(f),
                        runs=runs, metrics=(f.get("metrics") or {}) if local else {}, debug=f.get("debug") or {},
                        resumable=f.get("resumable") if local else None)
        parts = index.get(proto.safe(key), [])
        tasks.append(dict(key=key, added=task.get("added"), copy=copy, parts=parts,
                          commits=list(dict.fromkeys(p["commit"] for p in parts if p["commit"] and p["trained"]))))
    machines = [dict(name=n, label=M.label(n), scheduler=M.MACHINES[n].get("scheduler"), ok=bool(s["ok"].get(n)), why=(s.get("why") or {}).get(n) or errors.get(n),
                     gpus=(s.get("gpus") or {}).get(n, []), jobs=jobs_view((s.get("jobs") or {}).get(n))) for n in seen]
    src_info = [dict(name=r.get("name"), label=r["label"], kind=r["kind"], time=r.get("time")) for r in sources]
    return dict(version=proto.API_VERSION, now=int(now.timestamp()), hub=hub,
                data=dict(machine=M.store(), path=M.data()),
                queue=dict(enabled=bool(q and q.get("enabled")), readable=TS.queue_readable(q)), sources=src_info, machines=machines,
                tasks=tasks, code=s.get("code") or {})


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq status", description="Probe result copies, part logs and machine diagnostics as JSON")
    ap.add_argument("--inventory", action="store_true", required=True)
    ap.add_argument("--no-remote", action="store_true", help="only this machine, do not connect to others")
    a = ap.parse_args(argv)
    import health
    print(json.dumps(build(health.gather(remote=not a.no_remote)), ensure_ascii=False, separators=(",", ":"), default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

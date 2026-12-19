#!/usr/bin/env python3
"""Summary of everything: hub queue, machines (health.gather, read-only), best copy per task, part logs, problems.

    python3 monitor/overview.py [--json] [--no-remote]     --no-remote: only this machine

--json prints one line of JSON with fields per proto.OVERVIEW_*. Each task: queue, copy, total, progress, eta, parts.
"""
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
import health as H  # noqa: E402
import plain as PL  # noqa: E402
import spec as S  # noqa: E402

M = H.M


def relay_sources(now, st):
    """Executor progress recorded by relay.py on each pass (hubstate.sites) -> {machine: dict(name, label, time, tasks, seglogs)}
    (within proto.SITE_FRESH)."""
    out = {}
    for name, r in st.items():
        if TS.stale_observation(r, now):
            continue
        tasks = {k: dict(f, metrics={}, resumable=None) for k, f in (r.get("tasks") or {}).items()}
        out[name] = dict(name=name, label=r.get("label") or name, time=r.get("time"), tasks=tasks, seglogs=r.get("seglogs") or [])
    return out


def best_copy(sources, key):
    """Prefer final results, then epochs, then latest finish. Ties keep the first source."""
    def score(item):
        f = item[1]
        runs = f.get("runs") or []
        return bool(f.get("final")), max((r.get("epochs_done") or 0 for r in runs), default=0), max((r.get("end") or "" for r in runs), default="")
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


def build(s, relay=None, *, progress_only=False):
    """Build overview or only the progress rows required for the pass, from the same copies and queue."""
    now = s.get("now") or datetime.now()
    hub = M.hub()
    q = (s.get("taskq") or {}).get(hub)
    queue = q["tasks"] if TS.queue_readable(q) else []
    seen = [n for n in M.MACHINES if n in (s.get("ok") or {})]
    if relay is None:
        sites, _site_errors = HS.view_sites()
        relay = relay_sources(now, sites)
    else:
        sites = {r.get("name") or lab: r for lab, r in relay.items()}
        _site_errors = {}

    # Keep machine and relay separate even if both use the same label.
    srcs = s.get("src") or {}
    incomplete = {}
    missing_sources = frozenset(s.get("collect") or ())
    if progress_only:
        for name, observed in srcs.items():
            if name in missing_sources:
                continue
            for key in set(observed.get("stuck") or ()) | set(observed.get("errors") or ()):
                if key != "@seglogs":
                    incomplete.setdefault(key, set()).add(name)
    sources = [dict(srcs[n], name=n, label=M.label(n), kind="machine", time=None) for n in seen if n in srcs]
    sources.extend(dict(r, label=r.get("label") or name, kind="relay") for name, r in relay.items())
    rows = TS.observe(queue, now, sites, (s.get("jobs") or {}).get(hub))
    if not progress_only:
        index = part_index(sources, {proto.safe(k) for k in rows})
    tasks = []
    for x in queue:
        key = x["key"]
        row = rows[key]
        state = row["state"]
        # Only a matching live assignment can supply its current progress. The
        # historical copy remains available separately in the full overview.
        use_copy = row["word"] not in (TS.UNOBSERVED, TS.STOPPING) and not (x.get("assigned") and state == proto.S_CLAIMED)
        src, f = best_copy(sources, key) if use_copy or not progress_only else ({}, None)
        pg = S.progress_of(f) if use_copy and f and (not f.get("final") or state == proto.S_DONE) else row
        total, epochs, eta = pg["total"], pg["epochs"], pg["eta"]
        if progress_only:
            suspect = missing_sources | incomplete.get(key, set()) if use_copy else ()
            site = row["where"] or (src.get("name") if use_copy else None)
            tasks.append(dict(key=key, added=row["added"], state=state, progress=pg["frac"], site=site,
                              data=dict(epochs=epochs, total=total, word=row["word"]),
                              **({"unknown_sources": suspect} if suspect else {})))
            continue
        sp = x.get("spec")
        fields = sp or x
        runs = (f or {}).get("runs") or []
        out = sp.get("out") if sp else None
        parts = index.get(proto.safe(key), [])
        tasks.append(dict(
            key=key, exp=row["exp"], recipe=fields.get("recipe"), params=fields.get("params") or {},
            names=fields.get("names") or {}, out=out,
            queue={k: row[k] if k in ("rank", "state") else x.get(k) for k in proto.OVERVIEW_TASK_QUEUE},
            copy=dict(where=src.get("label"), source=src.get("name"), final=bool(f.get("final")),
                      epochs=epochs if pg is not row else S.progress_of(f)["epochs"],
                      start=min([r["start"] for r in runs if r.get("start")] or [None], key=lambda v: v or ""),
                      last=max((r.get("end") or "" for r in runs), default="") or None, runs=runs, metrics=f.get("metrics") or {}, debug=f.get("debug") or {},
                      resumable=f.get("resumable")) if f else None,
            total=total, progress=pg["frac"], eta=eta.strftime("%Y-%m-%d %H:%M") if eta else None,
            parts=parts, commits=list(dict.fromkeys(p["commit"] for p in parts if p["commit"] and p["trained"])),
            word=proto.TASK_WORDS[row["word"]], where=row["where"], since=row["since"]))
    if progress_only:
        return tasks
    machines = [dict(name=n, label=M.label(n), scheduler=M.MACHINES[n].get("scheduler"), ok=bool(s["ok"].get(n)), why=(s.get("why") or {}).get(n) or _site_errors.get(n),
                     gpus=(s.get("gpus") or {}).get(n, []), jobs=jobs_view((s.get("jobs") or {}).get(n))) for n in seen]
    src_info = [dict(name=r.get("name"), label=r["label"], kind=r["kind"], time=r.get("time")) for r in sources]
    db = H.PR.open_db(write=False)
    try:
        probs, checked = H.PR.problems(db)
    finally:
        if db is not None:
            db.close()
    health = dict(checked=checked, problems=H.PR.problem_rows(probs, everything=True))
    return dict(version=proto.OVERVIEW_VERSION, now=now.strftime("%Y-%m-%d %H:%M:%S"), hub=hub,
                data=dict(machine=M.store(), path=M.data()),
                queue=dict(enabled=bool(q and q.get("enabled")), readable=TS.queue_readable(q)), sources=src_info, machines=machines,
                tasks=tasks, health=health, code=s.get("code") or {})


def text(o):
    """For people: one line per machine, one per task."""
    q = o["queue"]
    lines = [f"{o['now']}, hub {o['hub']}, hub queue {'unreadable' if not q['readable'] else 'enabled' if q['enabled'] else 'disabled'}"]
    for m in o["machines"]:
        health = ("reachable" if m["ok"] else "unreachable") + (f" ({m['why']})" if m.get("why") else "")
        g = ", ".join(f"GPU {x['gpu']} {x['util']}%" for x in m["gpus"]) or "-"
        lines.append(f"  {m['label']:<10} {health}  {g}")
    lines.append(f"{'key':<44} {'state':<8} {'progress':>8}  {'where':<10} eta")
    for t in o["tasks"]:
        st = t["word"]
        p = f"{100 * t['progress']:.0f}%" if t["progress"] is not None else "-"
        lines.append(f"{t['key']:<44} {st:<8} {p:>8}  {t['where'] or (t['copy'] or {}).get('where') or '-':<10} {t['eta'] or ''}")
    ps = [p for p in o["health"]["problems"] if p.get("active")]
    if ps:
        lines.append(f"Problems ({len(ps)}):")
        lines += [f"  {p['id']}: {p['msg']}" for p in ps]
    return "\n".join(lines)


def main(argv):
    ap = argparse.ArgumentParser(description="Summary of the hub queue, machines and each task (read-only)")
    ap.add_argument("--json", action="store_true", help="one line of JSON (fields per proto.OVERVIEW_*)")
    ap.add_argument("--no-remote", action="store_true", help="only this machine, do not connect to others")
    a = ap.parse_args(argv)
    o = build(H.gather(remote=not a.no_remote, gpu="summary"))
    if a.json:
        print(json.dumps(o, ensure_ascii=False, separators=(",", ":"), default=str))
    else:
        print(text(o))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

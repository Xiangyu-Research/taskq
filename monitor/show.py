#!/usr/bin/env python3
"""taskq show: one task on one page, everything that decides where it is and why it is or is not running; reads only.

    taskq show <key> [--json]                       the page (on the hub)
    taskq show <key> --spec [--json]                its spec and state in the queue here (--json: the resolved spec)
    taskq show <key> --log [--data DIR] [--json]    its history: training parts, event log rows, its hub jobs (queue/tasklog.py)

The page: its word (as taskq status shows it), a workspace step's workspace, step and commands, where it is claimed and since
when, stop and missing-input marks, failures that count toward the retry limit and when an executor may take it again, why the
last pass sent it to no executor (each executor's reason, from the assignment that pass recorded), switches that touch it (hub
queue off, pause or drain of the executors it can go to), operations under way on it (taskq intents), its last 10
events, the last failure's log tail, and one suggested next command. Exit code 4 when the key is neither in the hub queue nor in
the queue.
"""
import argparse
import json
import os
import shlex
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402


def hm(t):
    if isinstance(t, str):
        try:
            t = float(t)
        except ValueError:
            return t
    return time.strftime("%m-%d %H:%M", time.localtime(t)) if t else "?"


def queue_view(key, *, strict=False):
    """Read the hub queue once; a failed observation isn't an empty queue."""
    import taskq
    import taskstate as TS
    try:
        snapshot = taskq.display_status((key,))
    except taskq.DiskError:
        if strict:
            raise
        return [], False
    ok = TS.queue_readable(snapshot)
    return ((snapshot or {}).get("tasks") or []) if ok else [], ok


def event_preview(event, key, limit=240):
    """The detail page already names the task; keep room for actual event context."""
    import events
    msg = " ".join(event["msg"].split())
    if len(key) > 48 and key in msg:
        msg = msg.replace(key, "this task", 1)
    line = events.fmt(dict(event, key=None, msg=msg))
    return line if len(line) <= limit else line[:limit - 1] + "…"


def gather(key, q=None, rows=None, *, queue_ok=True):
    """-> dict with every part taskq show prints, or None when the key is unknown (neither in the hub queue nor the queue).
    q: the hub queue's tasks when already read (taskq.local_status, with every field for key); rows: taskstate.compute of q when
    already made."""
    import events
    import hubstate as HS
    import intents as I
    import problems as PR
    import refill
    import switches
    import taskq
    import taskstate as TS
    if q is None:
        q, queue_ok = queue_view(key)
    x = next((t for t in q if t["key"] == key), None)
    db = PR.open_db(write=False)
    if rows is None:
        rows = TS.compute(q, HS.site_claim_views(*HS.view_sites()), events.stored(db) if db else set(), datetime.now())
    w = rows.get(key)
    if x is None and w is None:
        return None
    word = TS.WORD_NAME.get(w["word"], w["word"]) if w else "not_queued"
    out = dict(key=key, word=word, text=P.TASK_WORDS.get(word, word), where=(w or {}).get("where"), frac=(w or {}).get("frac"),
               eta=(w or {}).get("eta").strftime("%m-%d %H:%M") if (w or {}).get("eta") else None, queued=x is not None)
    places, pool = [], []
    if x is not None:
        sp = x.get("spec")
        try:
            pool, limits = refill.destinations(sp) if sp else ([], {})
            places = list(refill.static_options(sp)) if sp else []
            if not places:
                if not sp:
                    out["places_reason"] = "the task specification is unavailable"
                elif pool:
                    out["places_reason"] = "no candidate meets the configured worker resources and environment requirements"
                elif limits:
                    out["places_reason"] = "no candidate can run within its configured job time limit"
                else:
                    out["places_reason"] = "no executor matches the task's configured placement and worker kind"
        except Exception:  # noqa: BLE001
            places = []
            out["places_reason"] = "configured targets could not be resolved"
        ci = {k: x.get(k) for k in ("worker", "host", "assigned", "since", "beat")}
        import ws
        w = ws.of_task(x)
        if w:
            import mounted
            out["ws"] = dict(mounts=mounted.summary(sp or x), path=w["ws"], title=ws.title(x), cmds=[sp["cmd"]] if sp and sp.get("cmd") else [])
        out.update(nice=x.get("nice"), exp=x.get("exp"), state=x.get("state"), note=x.get("note"), claim=ci if ci["worker"] or ci["assigned"] else None,
                   stopped=taskq.stopped_info(key) or None, input_since=x.get("input_since"), failures=x.get("failures") or 0,
                   skipped_by=x.get("skipped_by") or [], retry_at={n: hm(t) for n, t in (x.get("retry_at") or {}).items()},
                   fail_tail=x.get("fail_tail"), places=places)
        pl = HS.placement()
        if pl:
            out["placement"] = dict(time=hm(pl.get("t")), kind=(pl.get("blocked") or {}).get(key), why=(pl.get("keys") or {}).get(key), wait=(pl.get("waits") or {}).get(key),
                                    by_site=(pl.get("by_site") or {}).get(key) or [],
                                    sites={n: r for n, r in (pl.get("sites") or {}).items() if n in pool and r})
        out["in_use"] = {n: r[key].get("why") for n, r in (HS.relay("in_use").get("in_use") or {}).items() if key in r}
    machines = set(places) | {(out.get("claim") or {}).get("assigned")} - {None}
    out["switches"] = [dict(name=r["name"], target=r["target"], value=r.get("value"), why=switches.why(r)) for r in switches.rows()
                       if r["name"] == "queue" or (r["name"] in ("pause", "drain") and r["target"].split("/")[0] in machines)]
    out["intents"] = [dict(id=r["id"], kind=r["kind"], key=r["key"], note=r["note"]) for r in I.rows(key=key)]
    if out.get("fail_tail"):
        out["failure_class"] = P.fail_class(out["fail_tail"])
    recent = events.query(db, key=key, limit=10) if db else []
    out["events"] = [event_preview(d, key) for d in recent]
    out["timeline"] = [dict(at=int(d["t"]), source=d["source"], kind=d.get("kind"), level=d.get("level"),
                            site=d.get("site"), message=d["msg"][:4096]) for d in recent]
    if not queue_ok and word == "not_queued":
        out["text"] = "hub queue unavailable; task state is not confirmed"
    out["next"] = suggest(out, queue_ok=queue_ok)
    return out


def suggest(o, *, queue_ok=True):
    k, w = o["key"], o["word"]
    if not o["queued"]:
        if w == "done":
            return None
        return ("taskq status --all shows the last known state" if queue_ok else
                "retry when the hub queue is available; it is not possible to confirm whether the task is queued")
    if w == "stopped" or o.get("stopped"):
        return f"taskq resume {k}"
    if w == "failed" and o.get("retry_at"):
        return f"nothing: it runs again by itself (taskq retry {k} runs it now)"
    if w in ("failed", "bad"):
        return f"fix the cause shown above, then taskq retry {k}" + (f" (or taskq move {k} --to <executor>)" if o.get("claim") else "")
    if w == "missing":
        return f"its inputs are not there yet (taskq show {k} --spec lists them); it starts once they appear"
    if w in ("running", "overdue"):
        return f"taskq show {k} --log"
    if w == "pending":
        if any(s["name"] == "queue" for s in o["switches"]):
            return "the hub is not dispatching pending tasks; taskq queue shows the maintenance switch"
        p = o.get("placement") or {}
        if p.get("kind") == "skipped":
            return f"every executor it can go to released it as unable to run it: inspect the per-executor reasons with taskq show {k} --spec, fix them, then taskq retry {k}"
        if p.get("wait"):
            return "check the wait above; it is sent automatically once that clears"
        if p.get("kind") == "full":
            return f"taskq nice --nice <N> {k} with N below the tasks ahead sends it first once an executor has room"
        return "free space or lower this step's out_gb" if p.get("kind") == "noroom" else None
    return None


def show(o):
    lines = [f"{o['key']}: {o['text']}" + (f" on {o['where']}" if o.get("where") else "")
             + (f", {round(o['frac'] * 100)}%" if o.get("frac") is not None else "") + (f", expected {o['eta']}" if o.get("eta") else "")]
    if o["queued"]:
        lines.append(f"  hub queue: {o['state']}, nice {o['nice']}, experiment {o.get('exp') or '(none)'}"
                     + (f"; {o['note']}" if o.get("note") else ""))
        w = o.get("ws")
        if w:
            lines.append(f"  workspace {w['path']}: {w['title']}")
            import mounted
            lines.extend(mounted.describe(w["mounts"]))
            lines += [f"    {i}. {c}" for i, c in enumerate(w["cmds"], 1)]
        c = o.get("claim")
        if c:
            by = c.get("assigned") or c.get("host") or "?"
            lines.append(f"  claimed by {by}" + (f" worker {c['worker']}" if c.get("worker") and c["worker"] != by else "")
                         + (f" since {hm(c['since'])}" if c.get("since") else ""))
        for n, why in sorted((o.get("in_use") or {}).items()):
            lines.append(f"  held on {n}: {why}")
        if o.get("stopped"):
            lines.append(f"  stopped: {o['stopped'].strip()}")
        if o.get("input_since"):
            lines.append(f"  waiting for inputs since {o['input_since']}")
        lines.append(f"  can go to: {', '.join(o['places']) or o.get('places_reason', 'no configured targets to show')}")
        ft = o.get("fail_tail")
        if ft:
            lines.append(f"  failed {ft.get('time') or ''}" + (f" on {ft['machine']}" if ft.get("machine") else "")
                         + f" ({P.fail_class(ft)})" + (f": {ft['why']}" if ft.get("why") else ""))
        if o.get("skipped_by"):
            lines.append(f"  skipped by: {', '.join(o['skipped_by'])} (released as unable to run it)")
        for n, t in sorted((o.get("retry_at") or {}).items()):
            lines.append(f"  runs again on {n} from {t} (automatic retry; taskq retry {o['key']} for now)")
        p = o.get("placement")
        if not p and o["word"] == "pending":
            lines.append("  last assignment: not recorded yet (each pass records it)")
        if p and o["word"] == "pending":
            lines.append(f"  last assignment ({p['time']}): " + (p["why"] or "the pass recorded no decision for this task"))
            lines += [f"    {n}: {r}" for n, r in p.get("by_site") or []]
            lines += [f"    {n} got nothing that pass: {r}" for n, r in sorted((p.get("sites") or {}).items())
                      if n not in {s for s, _ in p.get("by_site") or []}]
    for s in o["switches"]:
        lines.append(f"  switch {s['name']} {s['target'] or ''} {s.get('value') or ''} ({s['why']})".replace("  (", " ("))
    for it in o["intents"]:
        lines.append(f"  under way: {it['kind']} {it['key']} (taskq intents, id {it['id']}): {it['note']}")
    ft = o.get("fail_tail")
    if ft and ft.get("lines"):
        lines.append("  the end of its log:")
        lines += [f"    | {ln}" for ln in ft["lines"][-8:]]
    if o["events"]:
        lines.append("  recent events:")
        lines += [f"    {e}" for e in o["events"]]
        if any(e.endswith("…") for e in o["events"]):
            lines.append(f"    full events: taskq events --key {shlex.quote(o['key'])}")
    if o.get("next"):
        lines.append(f"  next: {o['next']}")
    return "\n".join(lines)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq show", description=__doc__.split("\n\n")[0])
    ap.add_argument("key")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--spec", action="store_true", help="its spec and state in the queue here: run_task.sh line, env, cmd, mounts, done, "
                   "failure and skip records, the end of the last failed run's log (--json: the resolved spec)")
    g.add_argument("--log", action="store_true", help="its history: each training part (part logs), event log rows about it, its hub "
                   "jobs (--json: proto TASKLOG_*)")
    ap.add_argument("--data", help="with --log: the data dir (default: this machine's)")
    ap.add_argument("--json", action="store_true", help="one line of JSON")
    a = ap.parse_args(argv)
    if a.data and not a.log:
        ap.error("--data goes with --log")
    if a.log:
        import tasklog
        return tasklog.run(a.key, a.data, a.json, "taskq show")
    import taskq
    if a.spec:
        return taskq.main(["show", a.key, *(["--json"] if a.json else [])])
    if taskq.off_hub("show"):
        return P.EXIT["no_queue"]
    try:
        q, observed = queue_view(a.key, strict=True)
    except taskq.DiskError:
        print(f"{a.key}: cannot read the local Hub queue; check storage availability and try again", file=sys.stderr)
        return P.EXIT["api_read"]
    o = gather(a.key, q, queue_ok=observed)
    if o is None:
        if not observed:
            print(f"{a.key}: hub queue unavailable; cannot confirm whether this task exists", file=sys.stderr)
            return P.EXIT["api_read"]
        print(f"{a.key}: not in the hub queue", file=sys.stderr)
        return taskq.GONE
    if a.json:
        print(P.JSON_MARK + json.dumps(dict(version=P.VERSION, why=o), ensure_ascii=False, default=str))
    else:
        print(show(o))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

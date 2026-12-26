#!/usr/bin/env python3
"""taskq show: task status, its current blocker and what to do next.

    taskq show KEY [--details] [--json]           include diagnostics with --details, or all fields with --json
    taskq show KEY --spec [--json]                local spec and state
    taskq show KEY --log [--data DIR] [--json]    training parts, events and related jobs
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
from taskstate import snapshot, view  # noqa: E402


def hm(t):
    if isinstance(t, str):
        try:
            t = float(t)
        except ValueError:
            return t
    return time.strftime("%m-%d %H:%M", time.localtime(t)) if t else "?"


def queue_view(key):
    """Read the hub queue once, distinguishing a failed read from an empty queue."""
    import taskq
    import taskstate as TS
    snapshot = taskq.display_status((key,))
    if not TS.queue_readable(snapshot):
        raise taskq.DiskError("hub queue unavailable")
    return snapshot["tasks"]


def event_preview(event, key, limit=240):
    """The detail page already names the task; keep room for actual event context."""
    import events
    msg = " ".join(event["message"].split())
    if len(key) > 48 and key in msg:
        msg = msg.replace(key, "this task", 1)
    line = events.fmt(event, event["at"], msg)
    return line if len(line) <= limit else line[:limit - 1] + "…"


def gone(key, last):
    """A key no longer queued, from its latest submission's own end: cancelled, done and then removed, or removed with no end
    recorded (never an older submission's)."""
    word = last["word"] if last["word"] in P.ENDED else None
    return dict(key=key, word=word or "unknown", text=P.TASK_WORDS[word] if word else "removed from the queue; no end recorded",
                main=P.TASK_MAIN.get(word), queued=False, added=last["added"], ended=last["t"])


def last_submission(key):
    import db as D
    import events
    with D.reader() as db:
        return events.last_submission(db, key) if db is not None else None


@view
def gather(key, q=None, rows=None, *, detail=True):
    """The selected queue task or None. The Hub API supplies an already projected snapshot."""
    import events
    import hubstate as HS
    import db as D
    import refill
    import relay_store as ST
    import switches
    import taskq
    store = taskq.ST()
    has_db = store.db and store.exists()
    if q is None:
        q = queue_view(key)
    x = next((t for t in q if t["key"] == key), None)
    if x is None:
        return None
    intents = [dict(id=r["id"], kind=r["kind"], key=key, note=r["note"], owns_stop=bool(r["args"].get("stop")))
               for r in taskq.qstore.intent_rows(store.conn() if has_db else None, key=key) if taskq.qstore.intent_current(store, r, {key: x})]
    if rows is None:
        import summary
        now = datetime.now()
        rows = summary.display_rows(summary.observations(dict(tasks=list(q))), now)
    row = rows[key]
    word = row["word"]
    out = dict(key=key, word=word, text=P.TASK_WORDS[word], main=row["main"], control=row["control"], transfer=row["transfer"],
               where=row["where"], frac=row["frac"],
               eta=row["eta"], eta_source=row.get("eta_source") or ("progress" if row["eta"] else None), queued=True)
    sp = x.get("spec")
    places = []
    if not sp:
        out["places_reason"] = dict(code="no_spec")
    else:
        try:
            workers, rejected = refill.static_options(sp)
            places = list(workers)
            if not places:
                rows = [(n, r.reason) for n, r in rejected.items()]
                out["places_reason"] = dict(code="sites", by_site=rows) if rows else dict(code="no_executors")
        except Exception:  # noqa: BLE001
            out["places_reason"] = dict(code="targets")
    ci = {k: x.get(k) for k in ("worker", "host", "assigned", "since", "beat")}
    import ws
    w = ws.of_task(x) if detail else None
    if w:
        import mounted
        out["ws"] = dict(mounts=mounted.summary(sp or x), path=w["ws"], title=ws.title(x), cmds=[sp["cmd"]] if sp and sp.get("cmd") else [])
    note = x.get("note") if row["state"] == x["state"] or x.get("control_error") else None
    out.update(nice=x.get("nice"), exp=x.get("exp"), state=row["state"], note=note, claim=ci if ci["worker"] or ci["assigned"] else None,
               stopped=x.get("stopped") or None, control_error=bool(x.get("control_error")), intents=intents, input_since=x.get("input_since"), failures=x.get("failures") or 0,
               skipped_by=x.get("skipped_by") or [], retry_at=x.get("retry_at") or {},
               fail_tail=x.get("fail_tail"), places=places)
    if "placement" in row:
        out["placement"] = row["placement"]
    out["in_use"] = {}
    for n, waits in HS.relay("in_use").get("in_use", {}).items():
        if key in waits and (users := ST.in_use_by(HS.relay("keys", "in_use", site=n), n, key)):
            out["in_use"][n] = ST.hold_reason(users, refill.M.label(n))
    machines = set(places) | {(out.get("claim") or {}).get("assigned")} - {None}
    out["switches"] = [dict(name=r["name"], target=r["target"], value=r.get("value"), why=switches.why(r)) for r in switches.rows()
                       if r["name"] == "queue" or (r["name"] in ("pause", "drain") and r["target"].split("/")[0] in machines)]
    if ft := out.get("fail_tail"):
        out["failure_class"] = P.fail_class(ft)
        out["fail_tail"] = dict(ft, lines=[P.log_line(line) for line in ft.get("lines") or []] if detail else [],
                                why=P.log_line(ft["why"]) if ft.get("why") else None)
    recent = []
    if detail:
        with D.reader() as db:
            recent = events.query(db, key=key, since=x.get("added"), limit=10)
    out["timeline"] = events.timeline(recent)
    out["brief"] = brief(out, x, q, rows, time.time())
    out["action"], out["next"] = suggest(out)
    return out


def ahead(x, q, rows):
    """Other unassigned tasks of the same device that the last pass also kept waiting for a ready slot on one of this task's
    targets, and that rank before it."""
    mine = (rows[x["key"]].get("placement") or {})
    targets, kind = set(mine.get("targets") or ()), (x.get("spec") or {}).get("device")
    n = 0
    for t in q:
        p = (rows.get(t["key"]) or {}).get("placement") or {}
        if (t["key"] != x["key"] and p.get("kind") in ("full", "displacing") and targets & set(p.get("targets") or ())
                and (t.get("spec") or {}).get("device") == kind and (t.get("nice"), t.get("order")) < (x.get("nice"), x.get("order"))):
            n += 1
    return n


def brief(o, x, q, rows, now):
    """The one actionable explanation, as a structured reason (queue/reasons.py renders it; the console translates it), or None
    when the placement's own reason already says it."""
    p = o.get("placement")
    if p and not P.plan_fresh(p, now):
        return dict(code="stale_plan", at=p.get("time"))
    if site := site_wait(o):
        return dict(code="wait_site", site=site, reason=next((r for n, r in p.get("by_site") or () if n == site), None))
    if o["word"] not in ("pending", "dependencies") or not p or p.get("kind") != "full":
        return None
    full = [(n, r) for n, r in p.get("by_site") or () if r.get("code") == "full" and "limit" in r]
    if not full or len(full) != len(p.get("by_site") or ()):
        return None
    return dict(code="full_all", device=full[0][1]["device"], sites=[[n, r["occupied"], r["limit"]] for n, r in full],
                ahead=ahead(x, q, rows), yields=max((r["yields"] for _, r in full if r.get("yields") is not None), default=None))


def action(o):
    """State determines the operation. Both clients can label it without parsing prose."""
    w = o["word"]
    if o.get("control_error"):
        return None
    if w == "stopped" and any(it["owns_stop"] for it in o.get("intents", ())):
        return None
    if stale(o) and (w in ("pending", "dependencies") and not any(s["name"] == "queue" for s in o["switches"]) or site_wait(o)):
        return None
    if w in ("stopped", "failed") and site_wait(o):
        return "wait_site"
    if w == "stopped":
        return "resume"
    if w == "bad":
        return "wait_resend" if (o.get("claim") or {}).get("assigned") else "resubmit"
    if w == "failed" and (o.get("places_reason") or {}).get("code") == "no_spec":
        return "resubmit"
    if w == "failed" and o.get("retry_at"):
        return "wait_retry"
    if w == "failed":
        return "retry"
    if w == "missing":
        return "check_inputs"
    if w in P.ACTIVE_WORDS:
        return "log"
    if w in ("pending", "dependencies"):
        if any(s["name"] == "queue" for s in o["switches"]):
            return "switches"
        if (b := o.get("brief") or {}).get("code") == "full_all":
            return "nice" if b["ahead"] or b["yields"] is not None else None
        return {"skipped": "check_skips", "noroom": "space"}.get((o.get("placement") or {}).get("kind"))
    return None


def stale(o):
    return (o.get("brief") or {}).get("code") == "stale_plan"


def site_wait(o):
    """The hub planned to continue the claimed copy itself and its executor refused for now."""
    p = o.get("placement") or {}
    return p.get("op") == "wait" and p.get("kind") != "place" and (p.get("claim") or {}).get("site")


def suggest(o):
    k = shlex.quote(o["key"])
    op = action(o)
    return op, {
        "resume": f"taskq resume {k}",
        "wait_site": f"nothing: the hub continues it on {site_wait(o)} by itself once that executor accepts work again",
        "wait_retry": f"nothing: it runs again by itself (taskq retry {k} runs it now)",
        "wait_resend": "nothing: the executor could not read it, so the hub takes it back and sends it again at its next pass",
        "resubmit": "its definition on the hub is missing or invalid, so retry cannot run it; fix it and submit its workspace or file again",
        "retry": f"fix the cause shown above, then taskq retry {k}" + (f" (or taskq move {k} --to <executor>)" if o.get("claim") else ""),
        "check_inputs": f"its inputs are not there yet (taskq show {k} --spec lists them); it starts once they appear",
        "log": f"taskq show {k} --log",
        "switches": "the hub is not dispatching pending tasks; taskq switches shows the maintenance switch",
        "check_skips": f"inspect each executor's skip reason with taskq show {k} --spec, fix it, then taskq retry {k}",
        "nice": (f"taskq nice <N> {k} with N below {o['brief']['yields']} lets it take a slot a less urgent waiting copy holds"
                 if (o.get("brief") or {}).get("yields") is not None else
                 f"taskq nice <N> {k} with a lower N puts it before the {o['brief']['ahead']} waiting ahead of it for the next free slot")
        if op == "nice" else None,
        "space": "free disk space on an eligible executor",
    }.get(op)


def show(o, *, detail=False):
    import reasons
    head = [P.TASK_MAINS[o["main"]][0]] if o.get("main") and P.TASK_MAINS[o["main"]][0] != o["text"] else []
    head += [P.TASK_CONTROLS[o["control"]]] if o.get("control") and o["control"] != o["word"] else []
    lines = [f"{o['key']}: {', '.join([*head, o['text']])}" + (f" ({o['transfer']})" if o.get("transfer") else "")
             + (f" on {o['where']}" if o.get("where") else "")
             + (f", {round(o['frac'] * 100)}%" if o.get("frac") is not None else "") + (f", expected {hm(o['eta'])}" if o.get("eta") else "")]
    if o.get("eta_source") == "history":
        lines[0] += f" ({o['eta_source']})"
    if not detail:
        ft = o.get("fail_tail") or {}
        why = brief = reasons.text(o["brief"]) if o.get("brief") else None
        if o["word"] in ("pending", "dependencies") and not why:
            why = reasons.summary(o["placement"]) if o.get("placement") else reasons.text(o.get("places_reason"))
            why = why or "last assignment: not recorded for this task"
        if o["word"] in ("failed", "bad"):
            why = ft.get("why") or o.get("failure_class")
        if reason := o.get("stopped") or why or o.get("note"):
            lines.append("  " + reason.strip())
        if brief and brief != reason:
            lines.append("  " + brief)
        for it in o.get("intents", ()):
            lines.append(f"  under way: {it['kind']} ({it['note']})")
        if o.get("next"):
            lines.append(f"  next: {o['next']}")
        return "\n".join(lines)
    lines.append(f"  hub queue: {o['state']}, nice {o['nice']}"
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
        lines.append(f"  stop request: {o['stopped'].strip()}")
    if o.get("input_since"):
        lines.append(f"  waiting for inputs since {o['input_since']}")
    lines.append(f"  configured matches: {', '.join(o['places']) or reasons.text(o['places_reason'])}")
    ft = o.get("fail_tail")
    if ft:
        lines.append(f"  failed {ft.get('time') or ''}" + (f" on {ft['machine']}" if ft.get("machine") else "")
                     + f" ({P.fail_class(ft)})" + (f": {ft['why']}" if ft.get("why") else ""))
    if o.get("skipped_by"):
        lines.append(f"  skipped by: {', '.join(o['skipped_by'])} (released as unable to run it)")
    for n, t in sorted((o.get("retry_at") or {}).items()):
        lines.append(f"  runs again on {n} from {hm(t)} (automatic retry; taskq retry {o['key']} for now)")
    p = o.get("placement")
    if p and stale(o):
        lines.append(f"  last assignment: {reasons.text(o['brief'])}")
    elif p and site_wait(o):
        lines.append(f"  last assignment ({hm(p['time'])}): {p['claim']['site']} cannot take it back yet")
        lines += [f"    {n}: {reasons.text(r)}" for n, r in p.get("by_site", ())]
    if o["word"] in ("pending", "dependencies") and not (p and stale(o)):
        if p:
            lines.append(f"  last assignment ({hm(p['time'])}): {reasons.text(p.get('why'))}".rstrip())
            lines += [f"    {n}: {reasons.text(r)}" for n, r in p.get("by_site", ())]
        else:
            lines.append("  last assignment: not recorded for this task")
    for s in o["switches"]:
        lines.append(f"  switch {s['name']} {s['target'] or ''} {s.get('value') or ''} ({s['why']})".replace("  (", " ("))
    for it in o["intents"]:
        lines.append(f"  under way: {it['kind']} {it['key']} (taskq intents, id {it['id']}): {it['note']}")
    ft = o.get("fail_tail")
    if ft and ft.get("lines"):
        lines.append("  the end of its log:")
        lines += [f"    | {ln}" for ln in ft["lines"][-8:]]
    if o["timeline"]:
        previews = [event_preview(e, o["key"]) for e in o["timeline"]]
        lines.append("  recent events:")
        lines += [f"    {e}" for e in previews]
        if any(e.endswith("…") for e in previews):
            lines.append(f"    full events: taskq events --key {shlex.quote(o['key'])}")
    if o.get("next"):
        lines.append(f"  next: {o['next']}")
    return "\n".join(lines)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq show", description=__doc__.split("\n\n")[0])
    ap.add_argument("key")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--details", action="store_true", help="scheduling, execution and recent event details")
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
        with snapshot():
            o = gather(a.key, detail=a.details or a.json)
            last = last_submission(a.key) if o is None else None
    except taskq.DiskError:
        print(f"{a.key}: cannot read the local Hub queue; check storage availability and try again", file=sys.stderr)
        return P.EXIT["api_read"]
    if o is None:
        if last:
            o = gone(a.key, last)
            end = f"ended {o['text']} at {hm(o['ended'])}" if o["ended"] is not None else o["text"]
            print(f"{a.key}: not in the hub queue; its last submission ({hm(o['added'])}) {end}", file=sys.stderr)
        else:
            print(f"{a.key}: not in the hub queue", file=sys.stderr)
        return taskq.GONE
    if a.json:
        print(json.dumps(dict(version=P.API_VERSION, why=o), ensure_ascii=False, default=str))
    else:
        print(show(o, detail=a.details))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

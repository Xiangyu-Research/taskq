#!/usr/bin/env python3
"""taskq status on the hub, for people: one screen answering "is it fine, what needs me, what runs where, when are results due".

    taskq status               the summary
    taskq status --all         every task, grouped by state, each group by machine
    taskq status <word>...     one machine (name or label), or the tasks whose key contains every word

Reads only what is on the hub: the hub queue, executor state recorded by relay.py each round (hubstate.sites), problems,
notices and progress snapshots in the hub database. Nothing connects to other machines, so the numbers are as of the last
health round (shown at the top). This file reads and builds; the hub API's summary and tasks documents are made from what it
builds (monitor/hubapi.py), and the text is drawn from those documents (monitor/views.py), as on a machine signed in to the hub
(taskq login). --json output stays with taskq status --json (the queue) and taskq status --all --json (overview).
"""
import os
import sys
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
import notice as NT  # noqa: E402
import hubstate as HS  # noqa: E402

M = cfg.mtab()
X = cfg.executors()
P = proto

import taskstate as TS  # noqa: E402
import views  # noqa: E402
from taskstate import OVERDUE, RUNNING, ORDER  # noqa: E402


def label(n):
    return (M.MACHINES.get(n) or {}).get("label", n)


def when(ts, now):
    return views.when(ts, now.timestamp())


# ---------------- reading ----------------
def read_local(now, full=()):
    """Everything the summary uses, from this machine only -> dict(queue, relay, problems, checked, notices, changes, failed, stored);
    notices: {name: dict(text, since, at)} of the due ones; queue: taskq.local_status(full), every field only for the keys in full."""
    import taskq
    try:
        queue = taskq.local_status(full)
    except taskq.DiskError:
        queue = None
    relay = HS.sites()
    db = NT.open_db(write=False)
    probs, checked = NT.problems(db) if db else ({}, None)
    import events
    since = now.timestamp() - P.SUMMARY_WINDOW
    return dict(queue=queue, relay=relay, problems=NT.problem_rows(probs), checked=checked, notices=NT.notices(db) if db else {},
                changes=events.transitions(db, since, (P.S_DONE,)) if db else [], failed=events.failed_since(db, since) if db else [],
                stored=events.stored(db) if db else set())


# ---------------- building ----------------
def held_why(h, r, now):
    """One entry of what the send gate holds on an executor (r: that executor's record) -> why, in words."""
    why = h.get("why")
    if why == P.HELD["bundle"] and h.get("bundle"):
        since = f", since {when(h['since'], now)}" if h.get("since") else ""
        if h["bundle"] == r.get("bundle"):
            why = f"{why}: the current bundle {h['bundle']} cannot run it; needs a new bundle{since}"
        else:
            why = f"{why}: waits for the workers still on the older bundle {h['bundle']} to switch at their next claim{since}"
    return why


def slot_plan(n, now):
    """Machine with resident workers (pueue) -> (slots of workers inside their hours now, slots outside them, their windows as written, in that machine's
    time zone when it differs from here)."""
    t = now.timestamp()
    on = off = 0
    wins = []
    for w in M.workers(n):
        if M.working(n, w, t):
            on += w.get("slots") or 1
        else:
            off += w.get("slots") or 1
            wins.append(M.in_hours(w["hours"], M.now_at(n, t))[1])
    tz = M.now_at(n, t).utcoffset() != datetime.fromtimestamp(t).astimezone().utcoffset()
    return on, off, " / ".join(dict.fromkeys(wins)) + (f" ({label(n)} time)" if wins and tz else "")


def build(d, now):
    """read_local() -> dict(now, checked, queue_ok, attention, notices, machines, tasks, steps, soon, done, failed). attention:
    [dict(id, text, since, more)]; notices: names; machines: [dict(name, label, paused, read, age, stale, count, slots, later,
    windows, jobs, held, running)] with held [dict(key, why, since)] and running the task rows; tasks: taskstate.compute."""
    q = d["queue"]
    qt = {t["key"]: t for t in (q or {}).get("tasks") or [] if not P.is_smoke(t["key"])}
    relay = d["relay"]
    tasks = TS.compute(list(qt.values()), relay, d.get("stored", ()), now)
    machines = []
    attention, by_cause = [], {}
    for p in d["problems"]:
        if P.alert_type(p["id"]) == "notice":  # due notices are listed under Notes
            continue
        c = p.get("cause") or p["id"]
        if c in by_cause:
            by_cause[c]["more"].append(p["id"])
            continue
        by_cause[c] = dict(id=p["id"], text=p["plain"] or p["msg"], since=p.get("first"), more=[])
        attention.append(by_cause[c])
    for a in attention:
        if a["more"]:
            a["text"] += f" (+{len(a['more'])} more with the same cause)"
    for n in M.executors():
        r = relay.get(n) if isinstance(relay.get(n), dict) else {}
        age = now.timestamp() - (r.get("time") or 0)
        held = r.get("held") or {}
        for k in qt:
            t = tasks.get(k)
            if t and t["where"] == n and t["word"] == OVERDUE:
                last = f", last progress {t['last']:%m-%d %H:%M}" if t["last"] else ""
                attention.append(dict(id=f"overdue:{k}", since=None,
                                      text=f"{k} on {label(n)}: past its estimated finish ({t['eta']:%m-%d %H:%M}){last}"))
        mine = [t for t in tasks.values() if t["where"] == n]
        count = {w: sum(t["word"] == w for t in mine) for w in ORDER}
        slots, later, wins = slot_plan(n, now) if getattr(X.get(M.MACHINES[n].get("scheduler")), "RESIDENT", False) else (None, 0, "")
        jobs = [j[2] for j in r.get("squeue") or []]
        machines.append(dict(name=n, label=label(n), paused=M.paused(n), read=r.get("time"), age=age if r else None,
                             stale=not r or age >= proto.SITE_FRESH,
                             count=count, slots=slots, later=later, windows=wins,
                             jobs=(jobs.count("RUNNING"), jobs.count("PENDING")) if r.get("squeue") is not None else None,
                             held=[dict(key=k, why=held_why(h, r, now), since=h.get("since")) for k, h in sorted(held.items())],
                             running=[t for t in mine if t["word"] in (RUNNING, OVERDUE)]))
        if r and age >= proto.SITE_FRESH and not M.paused(n):  # a paused machine is not read (policy.py PAUSE)
            attention.append(dict(id=f"stale:{n}", since=None,
                                  text=f"no news from {label(n)} for {views.ago(age)} (last recorded {when(r['time'], now)})"))
    steps = {}
    for t in tasks.values():
        s = steps.setdefault(t["step"], dict(total=0, **{w: 0 for w in ORDER}))
        s["total"] += 1
        s[t["word"]] += 1
    soon = sorted((t for t in tasks.values() if t["eta"] and 0 <= t["eta"].timestamp() - now.timestamp() <= P.SUMMARY_WINDOW),
                  key=lambda t: t["eta"])
    ch = [c for c in d["changes"] if not P.is_smoke(c["key"])]
    failed = {c["key"] for c in d.get("failed") or [] if not P.is_smoke(c["key"])}
    return dict(now=now, checked=d["checked"], queue_ok=q is not None, attention=attention, notices=sorted(d["notices"]), machines=machines,
                tasks=tasks, steps=steps, soon=soon, done=sum(c["state"] == P.S_DONE for c in ch), failed=len(failed))


def main(argv):
    import argparse
    import hubapi
    ap = argparse.ArgumentParser(prog="taskq status", description="The summary (hub); --all: every task; <word>: a machine or matching tasks")
    ap.add_argument("--all", action="store_true", help="every task, grouped by state")
    ap.add_argument("words", nargs="*", help="a machine name or label, or words every listed key must contain")
    a = ap.parse_args(argv)
    now = datetime.now()
    d = read_local(now)
    docs = dict(summary=hubapi.summary, tasks=hubapi.tasks)
    text, rc = views.status(lambda name: docs[name](now, d), a.all, a.words)
    print(text)
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

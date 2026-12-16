#!/usr/bin/env python3
"""taskq status on the hub, for people: one screen answering "is it fine, what needs me, what runs where, when are results due".

    taskq status               the summary
    taskq status --all         every task, grouped by state, each group by machine
    taskq status <word>...     the tasks whose key contains every word

Reads only what is on the hub: the hub queue, executor state recorded by relay.py each pass (hubstate.sites), problems
and progress snapshots in the hub database. Nothing connects to other machines, so the numbers are as of the last
pass (shown at the top). This file reads and builds; the hub API's summary and tasks documents are made from what it
builds (monitor/hubapi.py), and the text is drawn from those documents (monitor/views.py). --json output stays with taskq status --json (the queue) and taskq status --all --json (overview).
"""
import os
import statistics
import sys
from collections import defaultdict
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import events  # noqa: E402
import proto  # noqa: E402
import problems as PR  # noqa: E402
import hubstate as HS  # noqa: E402

M = cfg.mtab()
X = cfg.executors()
P = proto

import taskstate as TS  # noqa: E402
import views  # noqa: E402
from taskstate import OVERDUE, RUNNING, ORDER  # noqa: E402


# ---------------- reading ----------------
def read_local(now, full=(), *, history=True):
    """Everything the summary uses, from this machine only -> dict(queue, relay, problems, checked, changes, failed, stored, runs);
    queue: taskq.display_status(full), every field only for the keys in full; runs: events.runs within SUMMARY_RUNS."""
    import taskq
    try:
        queue = taskq.display_status(full)
    except taskq.DiskError:
        queue = None
    db = PR.open_db(write=False)
    data = dict(queue=queue, relay=HS.sites(), stored=events.stored(db))
    if not history:
        return dict(data, checked=PR.D.get_meta(db, "checked"))
    probs, checked = PR.problems(db)
    since = now.timestamp() - P.SUMMARY_WINDOW
    return dict(data, problems=PR.problem_rows(probs), checked=checked,
                changes=events.transitions(db, since, (P.S_DONE,)), failed=events.failed_since(db, since),
                runs=events.runs(db, now.timestamp() - P.SUMMARY_RUNS))


def task_rows(d, now):
    return TS.compute((d["queue"] or {}).get("tasks") or [], d["relay"], d.get("stored", ()), now)


# ---------------- building ----------------
def held_why(h, now):
    """A task an executor's queue refused (relay_transfer.refuse) -> why, in words."""
    since = f", since {views.when(h['since'], now.timestamp())}" if h.get("since") else ""
    return f"its bundle {h.get('bundle')} cannot read the spec ({h.get('err')}); waits for its next bundle{since}"


def finish(tasks, runs, now):
    """When every task left is expected done (proto.API_FINISH; eta a datetime). A step's typical run time is the median of its
    runs (events.runs) that ended done, not cut; the pace counts the running seconds within SUMMARY_PACE, a run with no end
    only while its task is still running."""
    t0 = now.timestamp()
    by = {}
    for r in runs:
        t = tasks.get(r["key"])
        if t and r["done"] and not r["cut"]:
            by.setdefault(t["step"], []).append(r["end"] - r["start"])
    typical = {s: statistics.median(v) for s, v in by.items()}
    busy = 0.0
    for r in runs:
        end = r["end"] if r["end"] is not None else t0 if (tasks.get(r["key"]) or {}).get("word") in (RUNNING, OVERDUE) else None
        if end is not None:
            busy += max(0.0, min(end, t0) - max(r["start"], t0 - P.SUMMARY_PACE))
    pace = busy / (P.SUMMARY_PACE / 86400)
    work, n, unknown, stuck = 0.0, 0, 0, 0
    for t in tasks.values():
        w = t["word"]
        if w in (TS.DONE, TS.BACK):
            continue
        if w in (TS.FAILED, TS.MISSING, TS.STOPPED, TS.BAD):
            stuck += 1
            continue
        live = w in (RUNNING, OVERDUE)
        if live and t["eta"] and t["eta"].timestamp() > t0:
            work += t["eta"].timestamp() - t0
        elif t["step"] in typical:
            work += typical[t["step"]] * (1 - ((t["frac"] or 0) if live else 0))
        else:
            unknown += 1
            continue
        n += 1
    eta = datetime.fromtimestamp(t0 + work / pace * 86400) if n and pace else None
    return dict(eta=eta, work=round(work), pace=round(pace), over=P.SUMMARY_PACE, tasks=n, unknown=unknown, stuck=stuck)


def build(d, now):
    """read_local() -> dict(now, checked, queue_ok, attention, machines, tasks, steps, soon, done, failed, finish). attention:
    [dict(id, text, since, more)]; machines: [dict(name, label, paused, read, age, stale, count, slots, jobs,
    held, running)] with held [dict(key, why, since)] and running the task rows; tasks: taskstate.compute."""
    q = d["queue"]
    relay = d["relay"]
    tasks = task_rows(d, now)
    by_machine = defaultdict(list)
    for t in tasks.values():
        if t["where"]:
            by_machine[t["where"]].append(t)
    machines = []
    attention, by_cause = [], {}
    if q and "store_at" in q:
        at = q["store_at"]
        if not at or now.timestamp() - at >= P.SITE_FRESH:
            when = views.when(at, now.timestamp()) if at else "never"
            attention.append(dict(id="stale:store", text=f"Store results last checked: {when}", since=None, more=[]))
    for p in d["problems"]:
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
        mine, count = by_machine[n], dict.fromkeys(ORDER, 0)
        for t in mine:
            count[t["word"]] += 1
            if t["word"] == OVERDUE:
                k = t["key"]
                last = f", last progress {t['last']:%m-%d %H:%M}" if t["last"] else ""
                attention.append(dict(id=f"overdue:{k}", since=None,
                                      text=f"{k} on {M.label(n)}: past its estimated finish ({t['eta']:%m-%d %H:%M}){last}"))
        slots = sum(w.get("slots") or 1 for w in M.workers(n)) if getattr(X.get(M.MACHINES[n].get("scheduler")), "RESIDENT", False) else None
        jobs = [j[2] for j in r.get("squeue") or []]
        machines.append(dict(name=n, label=M.label(n), paused=M.paused(n), read=r.get("time"), age=age if r else None,
                             stale=not r or age >= proto.SITE_FRESH,
                             count=count, slots=slots,
                             jobs=(jobs.count("RUNNING"), jobs.count("PENDING")) if r.get("squeue") is not None else None,
                             held=[dict(key=k, why=held_why(h, now), since=h.get("since")) for k, h in sorted(held.items())],
                             running=[t for t in mine if t["word"] in (RUNNING, OVERDUE)]))
        if r and age >= proto.SITE_FRESH and not M.paused(n):  # a paused machine is not read (taskq pause)
            attention.append(dict(id=f"stale:{n}", since=None,
                                  text=f"no news from {M.label(n)} for {views.ago(age)} (last recorded {views.when(r['time'], now.timestamp())})"))
    steps = {}
    for t in tasks.values():
        s = steps.setdefault(t["step"], dict(total=0, **{w: 0 for w in ORDER}))
        s["total"] += 1
        s[t["word"]] += 1
    soon = sorted((t for t in tasks.values() if t["eta"] and 0 <= t["eta"].timestamp() - now.timestamp() <= P.SUMMARY_WINDOW),
                  key=lambda t: t["eta"])
    ch = d["changes"]
    failed = {c["key"] for c in d.get("failed") or []}
    return dict(now=now, checked=d["checked"], queue_ok=q is not None, attention=attention, machines=machines,
                tasks=tasks, steps=steps, soon=soon, done=sum(c["state"] == P.S_DONE for c in ch), failed=len(failed),
                finish=finish(tasks, d.get("runs") or [], now))


def main(argv):
    import argparse
    import hubapi
    ap = argparse.ArgumentParser(prog="taskq status", description="The summary (hub); --all: every task; <words>: matching tasks")
    ap.add_argument("--all", action="store_true", help="every task, grouped by state")
    ap.add_argument("words", nargs="*", help="the tasks whose key or label holds every word: their counts (per dir of workspaces), then the tasks")
    a = ap.parse_args(argv)
    now = datetime.now()
    text, rc = views.status(lambda name: hubapi.DOCS[name](now), a.all, a.words)
    print(text)
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

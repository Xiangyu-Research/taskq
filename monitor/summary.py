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
import bisect
import os
import sqlite3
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
P = proto

import switches  # noqa: E402
import taskstate as TS  # noqa: E402
import views  # noqa: E402
from taskstate import OVERDUE, RUNNING, ORDER  # noqa: E402


# ---------------- reading ----------------
def read_local(now, full=(), *, history=True, queue=None, hub_jobs=None):
    """Everything the summary uses, from this machine only -> dict(queue, relay, problems, checked, changes, failed, runs);
    queue: taskq.display_status(full), every field only for the keys in full; runs: events.runs within SUMMARY_RUNS."""
    import taskq
    if queue is None:
        try:
            queue = taskq.display_status(full)
        except taskq.DiskError:
            queue = None
    if not TS.queue_readable(queue):
        queue = None
    relay, site_errors = HS.view_sites()
    db = PR.open_db(write=False)
    data = dict(queue=queue, relay=relay, site_errors=site_errors, hub_jobs=hub_jobs)
    try:
        if not history:
            return dict(data, checked=PR.D.get_meta(db, "checked"))
        moves = []
        probs, checked = PR.problems(db)
        since = now.timestamp() - P.SUMMARY_WINDOW
        return dict(data, problems=PR.problem_rows(probs), saved_problems=probs, checked=checked,
                    changes=events.transitions(db, since, (P.S_DONE,)), failed=events.failed_since(db, since),
                    runs=events.runs(db, now.timestamp() - P.SUMMARY_RUNS, moves), moves=moves)
    finally:
        if db is not None:
            db.close()


def task_rows(d, now):
    queue = (d["queue"] or {}).get("tasks") or []
    if d.get("jobs_unavailable"):
        # Missing evidence is no proof that an assigned result reached the store.
        pending = {t["key"] for t in queue if t.get("assigned") and t.get("state") == P.S_DONE}
        return TS.compute(queue, d["relay"], now, pending=pending)
    return TS.observe(queue, now, d["relay"], d.get("hub_jobs"))


# ---------------- building ----------------
def held_why(h, now):
    """A task an executor's queue refused (relay_transfer.refuse) -> why, in words."""
    since = f", since {views.when(h['since'], now.timestamp())}" if h.get("since") else ""
    return f"its bundle {h.get('bundle')} cannot read the spec ({h.get('err')}); waits for its next bundle{since}"


class TransferCalendar:
    """One serial link. Look up a gap without reserving it until the worker is chosen."""

    def __init__(self):
        self.busy = []

    def gap(self, start, seconds):
        if seconds:
            i = bisect.bisect_left(self.busy, (start,))
            if i:
                start = max(start, self.busy[i - 1][1])
            while i < len(self.busy) and start + seconds > self.busy[i][0]:
                start = self.busy[i][1]
                i += 1
        return start, start + seconds

    def reserve(self, window):
        """Commit a gap returned by gap(), merging touching intervals to keep dense schedules short."""
        a, b = window
        if a != b:
            i = j = bisect.bisect_left(self.busy, (a,))
            if i and self.busy[i - 1][1] == a:
                i -= 1
                a = self.busy[i][0]
            if j < len(self.busy) and self.busy[j][0] == b:
                b = self.busy[j][1]
                j += 1
            self.busy[i:j] = [(a, b)]
        return window[1]


BLOCKED = (TS.FAILED, TS.MISSING, TS.STOPPED, TS.BAD)


def forecast(tasks, queue, speeds, moves, durations):
    """Schedule queued work only. Give active runs and returning results the first available slots."""
    import refill
    pending = [t for t in queue if t["key"] in durations or tasks[t["key"]]["word"] == TS.BACK]
    if not pending:
        return 0, 0, 0
    options = {}
    timing = defaultdict(list)
    for k, site, action, seconds, added in moves:
        if k in tasks and tasks[k].get("added") == added:
            timing[tasks[k]["step"], site, action].append(seconds)
    typical = {key: statistics.median(v) for key, v in timing.items()}
    workers = {n: M.workers(n) for n in M.executors() if not M.paused(n)}
    slots = {(n, w["name"]): [0] * w["slots"] for n, ws in workers.items() for w in ws}
    links = defaultdict(TransferCalendar)

    # local_status already orders the queue by (nice, order, key).
    pending.sort(key=lambda row: tasks[row["key"]]["word"] not in (RUNNING, OVERDUE, TS.BACK))
    ends, work = [], 0
    for row in pending:
        k, sp = row["key"], row.get("spec") or {}
        t = tasks[k]
        w, step = t["word"], t["step"]
        where = t.get("where")
        if w == TS.BACK:
            duration = typical.get((step, where, TS.BACK))
            if duration:
                ends.append(links[where].reserve(links[where].gap(0, duration)))
            continue
        choices = []
        live = w in (RUNNING, OVERDUE)
        if live and where in workers:
            # A running job still occupies its slot even if new assignments are now ineligible.
            candidates = {where: [w["name"] for w in workers[where] if w["kind"] == refill.kind_of(sp)
                                  and refill.worker_fit(w, sp)[0]]}
        else:
            candidates = refill.static_options(sp, options)[0]
        for n, fits in candidates.items():
            if n not in workers or (where and where != n):
                continue
            seconds = durations[k]
            if not live:
                seconds = speeds.get((step, n), seconds)
            if not seconds:
                continue
            sending = 0 if live or w == TS.READY else typical.get((step, n, TS.SENDING), 0)
            window = links[n].gap(0, sending)
            if live and fits and all(min(slots[n, wid]) > 0 for wid in fits):
                slots[n, fits[0]].append(0)  # more live jobs than the configured worker templates
            for wid in fits:
                end = max(window[1], min(slots[n, wid])) + seconds
                choices.append((end, n, wid, window, seconds))
        if not choices:
            continue
        end, n, wid, window, seconds = min(choices)
        work += seconds
        links[n].reserve(window)
        pool = slots[n, wid]
        pool[pool.index(min(pool))] = end
        ends.append(links[n].reserve(links[n].gap(end, typical.get((step, n, TS.BACK), 0))))
    return max(ends, default=0), len(ends), work


def finish(tasks, runs, now, queue, moves):
    """Estimate remaining work from complete runs of current submissions. Pace measures observed running seconds."""
    t0 = now.timestamp()
    by_step, by_site = defaultdict(list), defaultdict(list)
    busy = 0.0
    for r in runs:
        t = tasks.get(r["key"])
        current = t and t.get("added") == r.get("added")
        end = r["end"]
        if end is None:
            if not current or t["word"] not in (RUNNING, OVERDUE):
                continue
            end = t0
        busy += max(0.0, min(end, t0) - max(r["start"], t0 - P.SUMMARY_PACE))
        if current and r["done"] and not r["cut"]:
            by_step[t["step"]].append(end - r["start"])
            by_site[t["step"], r.get("site")].append(end - r["start"])
    typical = {step: statistics.median(v) for step, v in by_step.items()}
    speeds = {key: statistics.median(v) for key, v in by_site.items()}
    durations = {}
    left = stuck = 0
    for key, t in tasks.items():
        w = t["word"]
        if w == TS.DONE:
            continue
        if w in BLOCKED:
            stuck += 1
            continue
        left += 1
        if w in (TS.BACK, TS.UNOBSERVED, TS.STOPPING):
            continue
        live = w in (RUNNING, OVERDUE)
        if live and t["eta"] and t["eta"].timestamp() > t0:
            durations[key] = t["eta"].timestamp() - t0
        elif t["step"] in typical:
            durations[key] = typical[t["step"]] * (1 - ((t["frac"] or 0) if live else 0))
    delay, n, work = forecast(tasks, queue, speeds, moves, durations)
    return dict(eta=datetime.fromtimestamp(t0 + delay) if delay else None, work=round(work),
                pace=round(busy * 86400 / P.SUMMARY_PACE), over=P.SUMMARY_PACE, tasks=n, unknown=left - n, stuck=stuck)


def build(d, now):
    """read_local() -> dict(now, checked, queue_ok, attention, machines, tasks, steps, soon, done, failed, finish). attention:
    [dict(id, text, since, more)]; machines: [dict(name, label, paused, read, age, stale, count, slots, jobs,
    held, running)] with held [dict(key, why, since)] and running the task rows; tasks: taskstate.compute."""
    q = d["queue"]
    relay, site_errors = (d["relay"], d["site_errors"]) if "site_errors" in d else HS.site_views(d["relay"])
    queue_ok = TS.queue_readable(q)
    tasks = task_rows(dict(d, relay=relay), now)
    by_machine = defaultdict(list)
    for t in tasks.values():
        if t["where"]:
            by_machine[t["where"]].append(t)
    machines = []
    attention, by_cause = [], {}
    # A drain can affect one worker only. With no reliable per-worker occupancy
    # summary, never present an unschedulable slot as free.
    try:
        controls = switches.rows(now.timestamp())
    except (sqlite3.Error, OSError, ValueError):
        controls = None
        attention.append(dict(id="switches", text="Cannot confirm Hub switches", since=None, more=[]))
    pauses, drains = {}, defaultdict(list)
    for r in controls or ():
        if r["name"] == "pause":
            pauses[r["target"]] = switches.why(r)
        elif r["name"] == "drain":
            drains[r["target"].partition("/")[0]].append(dict(
                target=r["target"], why=r["why"], until=r["until"], value=r["value"], scheduled=r.get("by") == P.WINDOW_BY))
    for n, reason in sorted(site_errors.items()):
        if n in M.MACHINES and n not in pauses:
            attention.append(dict(id=f"siteview:{n}", text=f"{M.label(n)}: {reason}", since=None, more=[]))
    if q and "store_at" in q:
        at = q["store_at"]
        if not at or now.timestamp() - at >= P.SITE_FRESH:
            when = views.when(at, now.timestamp()) if at else "never"
            attention.append(dict(id="stale:store", text=f"Store results last checked: {when}", since=None, more=[]))
    for p in d["problems"]:
        # A delivered reboot notice stays in the event log. Ongoing faults still need attention.
        if p.get("type") == "boot" and p.get("kind") == "event" and p.get("notified"):
            continue
        by_cause.setdefault(p.get("cause") or p["id"], []).append(p)
    for entries in by_cause.values():
        p, *others = sorted(entries, key=lambda x: proto.alert_order(x["id"], x.get("level"), x.get("first")))
        text = p["plain"] or p["msg"]
        if others:
            text += f" (+{len(others)} more with the same cause)"
        attention.append(dict(id=p["id"], text=text, since=p.get("first"), more=[x["id"] for x in others]))
    for n in M.executors():
        r = relay.get(n) if isinstance(relay.get(n), dict) else {}
        age = now.timestamp() - (r.get("time") or 0)
        held = r.get("held") or {}
        mine, count = by_machine[n], dict.fromkeys(ORDER, 0)
        for t in mine:
            count[t["word"]] += 1
            idle = (r.get("tasks") or {}).get(t["key"], {}).get("idle_since")
            if idle and t["word"] in (RUNNING, OVERDUE):
                attention.append(dict(id="idle:" + t["key"], since=idle, more=[],
                                      text=f"{t['key']} on {M.label(n)}: no activity observed for {int((now.timestamp()-idle)/60)} min. Still running."))
            if t["word"] == OVERDUE:
                k = t["key"]
                last = f", last progress {t['last']:%m-%d %H:%M}" if t["last"] else ""
                attention.append(dict(id=f"overdue:{k}", since=None,
                                      text=f"{k} on {M.label(n)}: past its estimated finish ({t['eta']:%m-%d %H:%M}){last}"))
        slots = sum(w["slots"] for w in M.workers(n)) if M.resident(n) else None
        squeue = r.get("squeue")
        jobs = [j[2] for j in squeue or []]
        stale = TS.stale_observation(r, now)
        known = queue_ok and controls is not None and not (
            stale or n in pauses or drains[n] or count[TS.UNOBSERVED] or count[TS.STOPPING])
        running = [t for t in mine if t["word"] in (RUNNING, OVERDUE)]
        machines.append(dict(name=n, label=M.label(n), paused=pauses.get(n), drains=drains[n], read=r.get("time"), age=age if r else None,
                             stale=stale, free_slots=slots - len(running) if known and slots and slots >= len(running) else None,
                             count=count, slots=slots, scheduler=M.MACHINES[n].get("scheduler"),
                             resources=r.get("resources"), free=r.get("free"), squeue=squeue,
                             jobs=(jobs.count("RUNNING"), jobs.count("PENDING")) if squeue is not None else None,
                             held=[dict(key=k, why=held_why(h, now), since=h.get("since")) for k, h in sorted(held.items())],
                             running=running))
        if r and age >= proto.SITE_FRESH and n not in pauses:  # a paused machine is not read (taskq pause)
            attention.append(dict(id=f"stale:{n}", since=None,
                                  text=f"no news from {M.label(n)} for {views.ago(age)} (last recorded {views.when(r['time'], now.timestamp())})"))
    steps = {}
    for t in tasks.values():
        s = steps.setdefault(t["step"], dict(total=0, **{w: 0 for w in ORDER}))
        s["total"] += 1
        s[t["word"]] += 1
    soon = sorted((t for t in tasks.values() if t["eta"] and 0 < t["eta"].timestamp() - now.timestamp() <= P.SUMMARY_WINDOW),
                  key=lambda t: t["eta"])
    # Keep only the last finish of a still-completed submission. Retry, reuse and a
    # pending publication must agree across the count, graph and destination list.
    completed = {}
    for c in d["changes"]:
        t = tasks.get(c["key"])
        if (t and t["added"] == c["added"] and t["word"] == TS.DONE and c["state"] == P.S_DONE
                and now.timestamp() - P.SUMMARY_WINDOW < c["t"] <= now.timestamp()):
            completed[c["key"]] = c["t"]
    failed = {c["key"] for c in d.get("failed") or []}
    return dict(now=now, checked=d["checked"], queue_ok=queue_ok, attention=attention, machines=machines,
                controls_until=min((r["until"] for r in controls or () if r["until"]), default=None),
                tasks=tasks, steps=steps, soon=soon, completed=completed, done=len(completed), failed=len(failed),
                finish=finish(tasks, d.get("runs") or [], now, (q or {}).get("tasks") or [], d.get("moves") or []))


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

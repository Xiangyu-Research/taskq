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
def read_local(now, full=(), *, history=True, snapshot=None):
    """Everything the summary uses, from this machine only -> dict(queue, relay, problems, checked, changes, failed, stored, runs);
    queue: taskq.display_status(full), every field only for the keys in full; runs: events.runs within SUMMARY_RUNS."""
    import taskq
    try:
        # At the end of a pass, include new claims without scanning the store's result files a second time.
        queue = taskq.display_status(full) if snapshot is None else taskq.local_status(full, snapshot=snapshot)
    except taskq.DiskError:
        queue = None
    if not TS.queue_readable(queue):
        queue = None
    db = PR.open_db(write=False)
    relay, site_errors = HS.view_sites()
    data = dict(queue=queue, relay=relay, site_errors=site_errors, stored=events.stored(db))
    if not history:
        return dict(data, checked=PR.D.get_meta(db, "checked"))
    import experiments
    moves = []
    plan = dict(experiments.saved_plan() or {}, stored=data["stored"])
    probs, checked = PR.problems(db)
    since = now.timestamp() - P.SUMMARY_WINDOW
    return dict(data, problems=PR.problem_rows(probs), checked=checked,
                changes=events.transitions(db, since, (P.S_DONE,)), failed=events.failed_since(db, since),
                runs=events.runs(db, now.timestamp() - P.SUMMARY_RUNS, moves), moves=moves, plan=plan)


def task_rows(d, now):
    return TS.compute((d["queue"] or {}).get("tasks") or [], d["relay"], d.get("stored", ()), now)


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


def forecast(tasks, queue, plan, runs, moves, now, durations, typical_runs=None):
    """List scheduling over compatible worker slots, with one transfer calendar per machine."""
    import heapq
    import refill
    nodes = plan.get("nodes", {})
    rows = {t["key"]: t for t in queue}
    specs = {k: t.get("spec") or nodes.get(k, {}).get("spec") or {} for k, t in rows.items()}
    for k, node in nodes.items():
        specs.setdefault(k, node.get("spec") or {})
    pending = {k: t for k, t in tasks.items() if t["word"] != TS.DONE}
    external = set(plan.get("external", ()))
    stored = set(plan.get("stored", ()))
    options = {}
    for k in nodes.keys() - rows.keys() - external:
        node = nodes[k]
        if node["step"] and k not in tasks and k not in stored:
            pending[k] = dict(word=TS.NOT_QUEUED, step=node["rule"])
    samples, timing = defaultdict(list), defaultdict(list)
    for r in runs:
        if r["done"] and not r["cut"] and r["key"] in tasks:
            samples[tasks[r["key"]]["step"], r.get("site")].append(r["end"] - r["start"])
    for k, site, action, seconds in moves:
        if k in tasks:
            timing[tasks[k]["step"], site, action].append(seconds)
    speeds = {key: statistics.median(v) for key, v in samples.items()}
    typical = {key: statistics.median(v) for key, v in timing.items()}
    workers = {n: M.workers(n) for n in M.executors() if not M.paused(n)}
    slots = {(n, w["name"]): [0] * (1 if w["kind"] == "cpu" else w["slots"]) for n, ws in workers.items() for w in ws}
    links = defaultdict(TransferCalendar)

    ready, users, deps, ends = [], defaultdict(list), {}, {}
    def offer(k):
        word = pending[k]["word"]
        if word in (TS.FAILED, TS.STOPPED, TS.BAD, TS.MISSING) or (word == TS.NOT_QUEUED and k in external):
            return
        item = rows.get(k) or nodes.get(k, {}).get("step") or {}
        heapq.heappush(ready, (word not in (RUNNING, OVERDUE, TS.BACK), item.get("nice", 0), item.get("order", 0), k))

    for k, t in pending.items():
        # An absent dependency is not a finished one: external nodes are observations
        # only, never implicit work that this forecast may schedule on its own.
        deps[k] = set()
        if t["word"] == TS.NOT_QUEUED:
            for d in nodes.get(k, {}).get("deps", []):
                if d in pending or (d not in stored and (d in external or tasks.get(d, {}).get("word") != TS.DONE)):
                    deps[k].add(d)
        for d in deps[k]:
            users[d].append(k)
        if not deps[k]:
            offer(k)
    while ready:
        *_, k = heapq.heappop(ready)
        t, sp = pending[k], specs.get(k, {})
        w, step = t["word"], t["step"]
        start = max((ends[d] for d in deps[k]), default=0)
        where = t.get("where")
        if w == TS.BACK:
            duration = typical.get((step, where, TS.BACK))
            if not duration:
                continue
            ends[k] = links[where].reserve(links[where].gap(0, duration))
        else:
            choices = []
            if w == P.TASK_WORDS["unobserved"]:
                continue
            live = w in (RUNNING, OVERDUE)
            candidates = ({where: refill.eligible(where, sp)[0]} if live and where in workers
                          else refill.static_options(sp, options))
            for n, fits in candidates.items():
                if n not in workers or (where and where != n):
                    continue
                seconds = durations.get(k)
                if not live:
                    seconds = speeds.get((step, n), seconds or (typical_runs or {}).get(step))
                if not seconds:
                    continue
                sending = 0 if live or w == TS.READY else typical.get((step, n, TS.SENDING), 0)
                window = links[n].gap(start, sending)
                if live and fits and all(min(slots[n, wid]) > 0 for wid in fits):
                    slots[n, fits[0]].append(0)  # more live jobs than the configured worker templates
                for wid in fits:
                    end = max(window[1], min(slots[n, wid])) + seconds
                    choices.append((end, n, wid, window))
            if not choices:
                continue
            end, n, wid, window = min(choices)
            links[n].reserve(window)
            pool = slots[n, wid]
            pool[pool.index(min(pool))] = end
            ends[k] = links[n].reserve(links[n].gap(end, typical.get((step, n, TS.BACK), 0)))
        for user in users[k]:
            if all(d in ends for d in deps[user]):
                offer(user)
    return max(ends.values(), default=0), len(ends), len(pending)


def finish(tasks, runs, now, data=None):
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
    durations = {}
    work, n, unknown, stuck = 0.0, 0, 0, 0
    for key, t in tasks.items():
        w = t["word"]
        if w in (TS.DONE, TS.BACK):
            continue
        if w in (TS.FAILED, TS.MISSING, TS.STOPPED, TS.BAD):
            stuck += 1
            continue
        if w == P.TASK_WORDS["unobserved"]:
            unknown += 1
            continue
        live = w in (RUNNING, OVERDUE)
        if live and t["eta"] and t["eta"].timestamp() > t0:
            durations[key] = t["eta"].timestamp() - t0
        elif t["step"] in typical:
            durations[key] = typical[t["step"]] * (1 - ((t["frac"] or 0) if live else 0))
        else:
            unknown += 1
            continue
        work += durations[key]
        n += 1
    if data and data.get("plan") is not None:
        delay, n, total = forecast(tasks, (data["queue"] or {}).get("tasks", []), data["plan"], runs, data["moves"], now, durations, typical)
        unknown = total - n - stuck
        eta = datetime.fromtimestamp(t0 + delay) if delay else None
    else:
        eta = datetime.fromtimestamp(t0 + work / pace * 86400) if n and pace else None
    return dict(eta=eta, work=round(work), pace=round(pace), over=P.SUMMARY_PACE, tasks=n, unknown=unknown, stuck=stuck)


def build(d, now):
    """read_local() -> dict(now, checked, queue_ok, attention, machines, tasks, steps, soon, done, failed, finish). attention:
    [dict(id, text, since, more)]; machines: [dict(name, label, paused, read, age, stale, count, slots, jobs,
    held, running)] with held [dict(key, why, since)] and running the task rows; tasks: taskstate.compute."""
    q = d["queue"]
    relay, site_errors = HS.site_views(d["relay"], d.get("site_errors"))
    tasks = task_rows(dict(d, relay=HS.site_claim_views(relay, site_errors)), now)
    by_machine = defaultdict(list)
    for t in tasks.values():
        if t["where"]:
            by_machine[t["where"]].append(t)
    machines = []
    attention, by_cause = [], {}
    for n, reason in sorted(site_errors.items()):
        if n in M.MACHINES and not M.paused(n):
            attention.append(dict(id=f"siteview:{n}", text=f"{M.label(n)}: {reason}", since=None, more=[]))
    if q and "store_at" in q:
        at = q["store_at"]
        if not at or now.timestamp() - at >= P.SITE_FRESH:
            when = views.when(at, now.timestamp()) if at else "never"
            attention.append(dict(id="stale:store", text=f"Store results last checked: {when}", since=None, more=[]))
    for p in d["problems"]:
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
        slots = sum(w.get("slots") or 1 for w in M.workers(n)) if getattr(X.get(M.MACHINES[n].get("scheduler")), "RESIDENT", False) else None
        squeue = r.get("squeue")
        jobs = [j[2] for j in squeue or []]
        machines.append(dict(name=n, label=M.label(n), paused=M.paused(n), read=r.get("time"), age=age if r else None,
                             stale=not r or age >= proto.SITE_FRESH,
                             count=count, slots=slots, scheduler=M.MACHINES[n].get("scheduler"),
                             resources=r.get("resources"), free=r.get("free"), squeue=squeue,
                             jobs=(jobs.count("RUNNING"), jobs.count("PENDING")) if squeue is not None else None,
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
    return dict(now=now, checked=d["checked"], queue_ok=TS.queue_readable(q), attention=attention, machines=machines,
                tasks=tasks, steps=steps, soon=soon, done=sum(c["state"] == P.S_DONE for c in ch), failed=len(failed),
                finish=finish(tasks, d.get("runs") or [], now, d))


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

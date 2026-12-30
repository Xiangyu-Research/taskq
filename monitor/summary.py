#!/usr/bin/env python3
"""taskq status on the hub, for people: one screen answering "is it fine, what needs me, what runs where, when are results due".

    taskq status               the summary
    taskq status --all         every task, grouped by state, each group by machine
    taskq status <word>...     the tasks whose key contains every word

Reads only what is on the hub: the hub queue, executor state recorded by relay.py each pass (hubstate.sites), problems
and progress snapshots in the hub database. Nothing connects to other machines, so the numbers are as of the last
pass (shown at the top). This file reads and builds; the hub API's summary and tasks documents are made from what it
builds (monitor/hubapi.py), and the text is drawn from those documents (monitor/views.py). taskq status --all --json reads the tasks document directly.
"""
import bisect
import os
import sqlite3
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import events  # noqa: E402
import db as D  # noqa: E402
import proto as P  # noqa: E402
import problems as PR  # noqa: E402
import hubstate as HS  # noqa: E402
import spec as S  # noqa: E402

M = cfg.mtab()

import switches  # noqa: E402
import taskstate as TS  # noqa: E402
import views  # noqa: E402
import workload  # noqa: E402
import telemetry  # noqa: E402


# ---------------- reading ----------------
def observations(queue, hub_jobs=..., *, sites=None):
    """One queue and the corresponding validated executor readings for all views of a pass."""
    relay, site_errors = HS.view_sites() if sites is None else sites
    return dict(queue=queue if TS.queue_readable(queue) else None, relay=relay, site_errors=site_errors, hub_jobs=hub_jobs)


@TS.view
def read_local(now, full=(), *, history=True):
    """Read the local queue and executor observations. Only selected tasks need full diagnostics."""
    import taskq
    try:
        queue = taskq.display_status(full)
    except taskq.DiskError:
        queue = None
    return with_history(observations(queue), now, history=history)


def with_history(data, now, *, history=True):
    """Read history after recording the current transitions, without reloading the queue or sites."""
    with D.reader() as db:
        if not history:
            return dict(data, checked=D.get_meta(db, "checked"))
        runs, moves = events.runs(db, now.timestamp() - P.SUMMARY_RUNS)
        probs, checked = PR.problems(db)
        changes, failed = events.outcomes(db, now.timestamp() - P.SUMMARY_WINDOW)
        return dict(data, problems=PR.problem_rows(probs), saved_problems=probs, checked=checked,
                    changes=changes, failed=failed,
                    runs=runs, moves=moves)


def task_rows(d, now):
    queue = (d["queue"] or {}).get("tasks") or []
    if d.get("jobs_unavailable"):
        # Missing evidence is no proof that an assigned result reached the store.
        pending = {t["key"] for t in queue if t.get("assigned") and t.get("state") == P.S_DONE}
        return TS.observe(queue, now, d["relay"], [], pending=pending)
    return TS.observe(queue, now, d["relay"], d.get("hub_jobs", ...))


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


def slot_end(window, now, start, seconds):
    """Offset after consuming running seconds within recurring local worker hours."""
    hours = window if isinstance(window, switches.Hours) else switches.Hours(window)
    at = now + start
    while seconds > 0:
        at = hours.next_open(at)
        end = hours.boundary(at)
        if end is None or end >= at + seconds:
            break
        seconds -= end - at
        at = end
    return at + seconds - now


def allocated_slots(runs, tasks, now, replicas):
    """Typical occupied slots on busy days, so Slurm queue gaps count without extrapolating idle days."""
    result = {}
    for site, jobs in (replicas or {}).items():
        workers = M.workers(site)
        if len(workers) != 1 or not jobs:
            continue
        capacity = jobs * workers[0]["slots"]
        days = [0.] * (P.SUMMARY_PACE // 86400)
        for r in runs:
            if r.get("site") != site:
                continue
            if r["end"] is None:
                task = tasks.get(r["key"])
                if not task or task.get("added") != r.get("added") or task["word"] not in P.ACTIVE_WORDS:
                    continue
            for i in range(len(days)):
                until = now - i * 86400
                days[i] += max(0, min(r["end"] or now, until) - max(r["start"], until - 86400)) / 86400
        loaded = [slots for slots in days if slots >= capacity / 2]
        if len(loaded) >= 3:
            result[site] = min(capacity, statistics.median(loaded))
    return result


HUMAN = ("skipped", "progress", "place", "error", "envfail", "noroom")
UNPROVEN = ("failed_step", "held", "unqueued", "error")


def upstream(t, keys, words, now):
    """The keys a pending task waits for, from its last pass decision: [] when free to start (also once every upstream step it
    named has finished), the upstream steps still queued (running or returning results) otherwise; None when that decision is
    not current (proto.plan_fresh) or gives no finish to wait for (needs someone, or an upstream without evidence)."""
    import ws as WS
    decision = t.get("placement") or {}
    if not P.plan_fresh(decision, now):
        return None
    why = decision.get("why") or {}
    if decision.get("kind") in HUMAN or why.get("code") in UNPROVEN:
        return None
    if why.get("code") in ("workspace", "mount"):
        return [why["owner"]] if why.get("owner") in keys else None
    if why.get("code") != "dependencies":
        return []
    out = []
    for item in why.get("items") or ():
        if item.get("code") in UNPROVEN:
            return None
        if item.get("code") in ("waiting", "publishing"):
            out += [k for k in keys if (WS.parse_key(k) or (None,))[0] == item.get("path") and words[k] != TS.DONE]
    return out


def forecast(tasks, queue, speeds, moves, durations, *, capacity, groups=None, now=0, occupied=None, paused=(), hardware=None, controls=()):
    """Schedule queued work on the targets the last pass allowed and on credible worker slots only. capacity: {executor:
    {worker: [offsets from now at which a worker job of that template can take work]}}; an executor missing from it has no
    credible capacity (unknown), an empty list is known zero. A running task is estimated to its own end; its slot serves the
    next task only when capacity shows it open. paused: executors whose pause (any state, unknown included) stops their
    running tasks, which get no finish there. A task waiting for others starts after their finish."""
    pending = [t for t in queue if t["key"] in durations or tasks[t["key"]]["word"] == TS.BACK]
    if not pending:
        return 0, 0, 0
    groups = groups or {k: t["step"] for k, t in tasks.items()}
    timing = defaultdict(list)
    for k, site, action, seconds, added in moves:
        if k in tasks and tasks[k].get("added") == added:
            timing[groups[k], site, action].append(seconds)
    typical = {key: statistics.median(v) for key, v in timing.items()}
    import refill
    workers = {n: M.workers(n) for n in M.executors()}
    slots = {(n, w): sorted(max(0, o) for o in offsets for _ in range(next(x["slots"] for x in workers[n] if x["name"] == w)))
             for n, by in capacity.items() if n in workers for w, offsets in by.items() if any(x["name"] == w for x in workers[n])}
    snapshot = switches.Controls(controls or (), now=now)
    windows = {(n, w["name"]): snapshot.hours(f"{n}/{w['name']}", w.get("window")) for n, ws in workers.items() for w in ws}
    links = defaultdict(TransferCalendar)
    keys = {t["key"] for t in queue}
    words = {k: tasks[k]["word"] for k in keys}

    # local_status already orders the queue by (nice, order, key).
    priority = {**dict.fromkeys((*P.ACTIVE_WORDS, TS.BACK), 0), TS.READY: 1, TS.SENDING: 2}
    pending.sort(key=lambda row: priority.get(tasks[row["key"]]["word"], 3))
    finished, excluded, work, queued = {}, set(), 0, Counter()

    def place(row, after):
        nonlocal work
        k, sp = row["key"], row.get("spec") or {}
        t = tasks[k]
        w, step = t["word"], groups[k]
        where = t.get("where")
        if w == TS.BACK:
            duration = typical.get((step, where, TS.BACK))
            return links[where].reserve(links[where].gap(0, duration)) if duration else None
        choices = []
        live = w in P.ACTIVE_WORDS
        if live:
            if where not in workers or where in paused or not durations[k]:
                return None
            assigned = [worker["name"] for worker in workers[where] if worker["id"] == t.get("worker")]
            fits = assigned or [worker["name"] for worker in workers[where] if worker["kind"] == S.kind_of(sp)]
            candidates = {where: [wid for wid in fits if slots.get((where, wid)) and min(slots[where, wid]) <= 0]}
            if not candidates[where]:
                work += durations[k]
                if later := [slots[where, wid] for wid in fits if slots.get((where, wid))]:
                    pool = min(later, key=min)
                    pool[pool.index(min(pool))] = max(min(pool), durations[k])
                return links[where].reserve(links[where].gap(durations[k], typical.get((step, where, TS.BACK), 0)))
        else:
            targets = [where] if where else (t.get("placement") or {}).get("targets") or ()
            candidates = {}
            for n in targets:
                if n not in workers or n in paused:
                    continue
                fits, reason = refill.eligible(n, sp, capacity=(hardware or {}).get(n))
                if not reason:
                    candidates[n] = [x["name"] for x in workers[n] if x["name"] in fits
                                     and (not t.get("worker") or x.get("id") == t["worker"])]
        for n, fits in candidates.items():
            seconds = durations[k]
            if not live:
                seconds = speeds.get((step, n), seconds)
            if not seconds:
                continue
            sending = 0 if live or w == TS.READY else typical.get((step, n, TS.SENDING), 0)
            window = links[n].gap(after, sending)
            for wid in fits:
                if not slots.get((n, wid)):
                    continue
                start = max(window[1], min(slots[n, wid]))
                end = slot_end(windows.get((n, wid)), now, start, seconds)
                choices.append((end, n, wid, window, seconds))
        if not choices:
            return None
        end, n, wid, window, seconds = min(choices)
        work += seconds
        if not live:
            queued[n] += seconds
        links[n].reserve(window)
        pool = slots[n, wid]
        pool[pool.index(min(pool))] = end
        return links[n].reserve(links[n].gap(end, typical.get((step, n, TS.BACK), 0)))

    waiting = {row["key"]: upstream(tasks[row["key"]], keys, words, now) if tasks[row["key"]]["word"] in (TS.PENDING, TS.DEPENDENCIES)
               else [] for row in pending}
    left = list(pending)
    while left:
        later = []
        for row in left:
            k, ups = row["key"], waiting[row["key"]]
            if ups is None or any(u in excluded or u not in finished and u not in waiting for u in ups):
                excluded.add(k)
            elif all(u in finished for u in ups):
                end = place(row, max((finished[u] for u in ups), default=0))
                if end is None:
                    excluded.add(k)
                else:
                    finished[k] = end
            else:
                later.append(row)
        if len(later) == len(left):
            excluded.update(row["key"] for row in later)
            break
        left = later
    # For a sustained backlog the busiest site cannot finish earlier than its observed throughput.
    pace = max((queued[n] / slots for n, slots in (occupied or {}).items()), default=0)
    return max(pace, max(finished.values(), default=0)), len(finished), work


def estimates(tasks, queue, now, runs):
    """Attach estimates to copies and return the same durations for the queue simulation."""
    t0 = now.timestamp()
    groups, typical, speeds, own = workload.timings(tasks, queue, runs)
    rows = tasks.copy()
    durations = {}
    for row in queue:
        key = row["key"]
        t = tasks.get(key)
        if not t or t["word"] in (*BLOCKED, TS.DONE, TS.BACK, TS.UNOBSERVED, TS.STOPPING):
            continue
        group = groups[key]
        seconds = speeds.get((group, t.get("where")), typical.get(group))
        if t["word"] not in P.ACTIVE_WORDS:
            if seconds:
                durations[key] = seconds
                if group in own:
                    rows[key] = dict(t, left=seconds)
            continue
        if t["eta"]:
            if t["eta"] > t0:
                durations[key] = t["eta"] - t0
            continue
        if not seconds or t["frac"] == 1:
            continue
        remaining = seconds * (1 - (t["frac"] or 0))
        since = t.get("since")
        if since and since <= t0:
            # Anchor to the observation, never to page refresh. Old work on a
            # resumed task reduces the amount left, not the current run's speed.
            at = max(since, t.get("last") or 0)
            eta = at + remaining
            rows[key] = dict(t, eta=eta, eta_source="history")
            if eta > t0:
                durations[key] = eta - t0
        else:
            durations[key] = remaining
    return rows, (groups, speeds, durations)


def display_rows(d, now):
    """Standalone lists and details need timing history only for waiting tasks and missing live estimates."""
    rows = task_rows(d, now)
    if not any(t["word"] in P.TASK_MAINS["waiting"][1] or t["word"] == TS.RUNNING and t["since"] and not t["eta"] and t["frac"] != 1 for t in rows.values()):
        return rows
    runs = d.get("runs")
    if runs is None:
        with D.reader() as db:
            runs, _ = events.runs(db, now.timestamp() - P.SUMMARY_RUNS)
    return estimates(rows, d["queue"]["tasks"], now, runs)[0]


def finish(tasks, runs, now, queue, moves, *, capacity, timing=None, paused=(), queue_ok=True, hardware=None, controls=()):
    """Use the same remaining work as the task rows, plus slot and transfer scheduling; an unreadable hub queue (queue_ok false)
    leaves the state unknown."""
    t0 = now.timestamp()
    groups, speeds, durations = timing or estimates(tasks, queue, now, runs=runs)[1]
    busy = 0.0
    for r in runs:
        t = tasks.get(r["key"])
        end = r["end"]
        if end is None:
            if not t or t.get("added") != r.get("added") or t["word"] not in P.ACTIVE_WORDS:
                continue
            end = t0
        busy += max(0.0, min(end, t0) - max(r["start"], t0 - P.SUMMARY_PACE))
    stuck = sum(t["word"] in BLOCKED for t in tasks.values())
    left = sum(t["word"] != TS.DONE for t in tasks.values()) - stuck
    replicas = {n: min(sum(o <= 0 for o in offsets) for offsets in by.values()) for n, by in capacity.items()
                if by and M.MACHINES[n].get("scheduler") == "slurm"}
    occupied = allocated_slots(runs, tasks, t0, replicas)
    delay, n, work = forecast(tasks, queue, speeds, moves, durations, groups=groups, now=t0, capacity=capacity, occupied=occupied,
                              paused=paused, hardware=hardware, controls=controls)
    return dict(eta=t0 + delay if delay else None, work=round(work),
                pace=round(busy * 86400 / P.SUMMARY_PACE), over=P.SUMMARY_PACE, tasks=n, unknown=left - n, stuck=stuck,
                state="unknown" if left or not queue_ok else "stuck" if stuck else "done", partial=bool(n and (left - n or stuck)))


def capacity(site, enabled, known):
    """(open slots, free slots) of a resident executor's row: the slots of the workers open now (enabled), and the free slots the
    last pass found on them (site["idle"], refill.idle); free is None when unknown or while its queue refuses claims (the row
    shows site["refusing"] instead)."""
    if enabled is None:
        return None, None
    opened, idle = sum(w["slots"] for w in enabled), site.get("idle")
    if not known or not opened or site.get("refusing") or not isinstance(idle, dict):
        return opened, None
    return opened, sum(len(idle.get(w["name"]) or ()) for w in enabled)


def machine_state(n, *, paused, pause, stale, queue_ok, slots, open_slots, refusing, drains, count, held):
    """One of proto.MACHINE_STATES for machine n's row: whether it takes work, from the pass's own facts (refill's drain projection
    and claim refusal, the open slots); unreadable switches (pause proto.PAUSE_UNKNOWN) leave it unknown."""
    import refill
    if pause == P.PAUSE_UNKNOWN:
        return "unknown"
    if paused:
        return "paused"
    if stale:
        return "stale"
    if not queue_ok or slots and open_slots is None:
        return "unknown"
    if refusing:
        return "refusing"
    if open_slots == 0 or refill.blocked(n, [w["name"] for w in M.workers(n)], drains):
        return "drained"
    if refill.closures(n, drains) or open_slots is not None and open_slots < slots:
        return "partial"
    if count[TS.UNOBSERVED] or count[TS.STOPPING] or held:
        return "unobserved"
    return "ok"


def machine_figures(*, paused, stale, queue_ok, jobs, open_slots, slots, free_slots, refusing, running, count, held, resources):
    """The machine row's shown figures, from the same facts as machine_state: running and ready counts, capacity, whether to check
    it, and each GPU's state."""
    known = queue_ok and not stale
    if jobs is not None:
        cap = None if stale or paused else dict(running=jobs[0], queued=jobs[1])
    else:
        cap = dict(open=open_slots, slots=slots, free=free_slots) if known and not paused and open_slots is not None and not refusing else None
    if resources and isinstance(resources.get("gpus"), list):
        resources = dict(resources, gpus=[dict(g, state="stale" if stale else "paused" if paused else None if g.get("enabled") is None
                                               else "ok" if g["enabled"] else "drained") if isinstance(g, dict) else g
                                          for g in resources["gpus"]])
    return dict(running_count=len(running) if known else None, running_partial=bool(count[TS.UNOBSERVED] or count[TS.STOPPING]) if known else None,
                ready_count=count[TS.READY] if known else None, capacity=cap,
                needs_check=bool(paused or stale or held), resources=resources)


def credible_capacity(machines, relay, controls, now):
    """{executor: {worker: [offsets from now when a worker job can take work]}} from this pass's records only (no remote
    calls), from when refill.openings says each worker takes work again (working hours aside: slot_end applies them; a
    pause, or a drain without an end: never, so absent): a resident template once its job runs or its executor would start
    it (the executor type's worker_jobs from the recorded worker jobs); a Slurm template its observed workers of that device now and, for
    gpu (the only template taskq submits worker jobs for), its pending worker jobs from their predicted start (taskq site
    eta). A stale executor, unread worker jobs or unreadable switches prove nothing (absent)."""
    if controls is None:
        return {}
    import executors as EX
    import refill
    import slurm
    import slurm_eta
    drains, out = switches.Controls(controls, now=now).drains(), {}
    for m in machines:
        n = m["name"]
        if m["stale"]:
            continue
        opening = refill.openings(n, drains, now, windows=False)
        templates = [w for w in M.workers(n) if opening[w["name"]] is not None]
        if m["scheduler"] == "slurm":
            # squeue includes other jobs of this account. Only observed workers and taskq's own pending worker jobs count.
            reports = telemetry.worker_reports(relay[n])
            kinds = {w["kind"] for w in M.workers(n)}
            unreported = {str(t["worker"]) for t in m["running"] if t.get("worker")} - reports.keys()
            if len(kinds) == 1:
                seen = Counter({next(iter(kinds)): len(reports) + len(unreported)})
            else:
                seen = Counter("gpu" if r.get("gpus") else "cpu" for r in reports.values())
            pending = [str(j[0]) for j in m["squeue"] or () if j[2] == "PENDING" and slurm.worker_job(str(j[1]))]
            starts = slurm_eta.latest(n, now) if pending else {}
            queued = sorted(starts[j] - now for j in pending if type(starts.get(j)) in (int, float))
            jobs = {w["name"]: [0] * seen[w["kind"]] + (queued if w["kind"] == "gpu" else []) for w in templates}
        else:
            live = EX.of(n).worker_jobs(n, dict(jobs=(relay.get(n) or {}).get("worker_jobs")))
            if live is None:
                continue
            jobs = {w["name"]: [0] * len(live.get(w["name"], ())) for w in templates}
        out[n] = {w: [max(o, opening[w] - now) for o in offsets] for w, offsets in jobs.items()}
    return out


def build(d, now, *, tasks=None):
    """read_local() -> dict(now, checked, queue_ok, attention, machines, tasks, steps, soon, done, failed, finish). attention:
    [dict(id, text, since, more)]; machines: [dict(name, label, paused, pause, read, age, stale, count, slots, jobs,
    held, running)] with held [dict(key, why, since)] and running the task rows; tasks: taskstate.compute."""
    q = d["queue"]
    relay, site_errors = (d["relay"], d["site_errors"]) if "site_errors" in d else HS.site_views(d["relay"])
    queue_ok = TS.queue_readable(q)
    if tasks is None:
        tasks = task_rows(dict(d, relay=relay), now)
    tasks, timing = estimates(tasks, (q or {}).get("tasks") or [], now, runs=d.get("runs") or [])
    by_machine = defaultdict(list)
    for t in tasks.values():
        if t["where"]:
            by_machine[t["where"]].append(t)
    machines = []
    attention = []
    try:
        controls = switches.rows(now.timestamp())
    except (sqlite3.Error, OSError, ValueError):
        controls = None
        attention.append(dict(id="switches", text="Cannot confirm Hub switches", since=None, more=[]))
    pauses, states, drains = {}, {}, defaultdict(list)
    closing = switches.Controls(controls or (), now=now.timestamp()).drains()
    quiet = P.PAUSE_STATE[P.PAUSE_DONE]
    if controls is None:
        pauses = dict.fromkeys(M.MACHINES, "cannot confirm Hub switches")
        states = dict.fromkeys(M.MACHINES, P.PAUSE_UNKNOWN)
    for r in controls or ():
        if r["name"] == "pause":
            pauses[r["target"]], states[r["target"]] = switches.why(r), switches.state(r)
        elif r["name"] == "drain":
            drains[r["target"].partition("/")[0]].append(dict(
                target=r["target"], why=r["why"], until=r["until"], value=r["value"], scheduled=r.get("by") == P.WINDOW_BY))
    for n, reason in sorted(site_errors.items()):
        if n in M.MACHINES and states.get(n) != quiet:
            attention.append(dict(id=f"siteview:{n}", text=f"{M.label(n)}: {reason}", since=None, more=[]))
    if q and "store_at" in q:
        at = q["store_at"]
        if not at or now.timestamp() - at >= P.SITE_FRESH:
            when = views.when(at, now.timestamp()) if at else "never"
            attention.append(dict(id="stale:store", text=f"Store results last checked: {when}", since=None, more=[]))
    visible = ((p["id"], p) for p in d["problems"]
               if not (p.get("type") == "boot" and p.get("kind") == "event" and p.get("notified")))
    for _, entries in PR.grouped(visible):
        p, *others = [row for _, row in entries]
        text = p["plain"] or p["msg"]
        if others:
            text += f" (+{len(others)} more with the same cause)"
        attention.append(dict(id=p["id"], text=text, since=p.get("first"), more=[x["id"] for x in others]))
    for n in M.executors():
        r = relay.get(n) if isinstance(relay.get(n), dict) else {}
        age = now.timestamp() - (r.get("time") or 0)
        held = r.get("held") or {}
        mine, count = by_machine[n], Counter()
        for t in mine:
            count[t["word"]] += 1
            idle = (r.get("tasks") or {}).get(t["key"], {}).get("idle_since")
            if idle and t["word"] in P.ACTIVE_WORDS:
                attention.append(dict(id="idle:" + t["key"], since=idle, more=[],
                                      text=f"{t['key']} on {M.label(n)}: no activity observed for {int((now.timestamp()-idle)/60)} min. Still running."))
            if t["word"] == TS.OVERDUE:
                k = t["key"]
                last = f", last progress {datetime.fromtimestamp(t['last']):%m-%d %H:%M}" if t["last"] else ""
                attention.append(dict(id=f"overdue:{k}", since=None,
                                      text=f"{k} on {M.label(n)}: past its estimated finish ({datetime.fromtimestamp(t['eta']):%m-%d %H:%M}){last}"))
        slots = sum(w["slots"] for w in M.workers(n)) if M.resident(n) else None
        squeue = r.get("squeue")
        jobs = [j[2] for j in squeue or []]
        stale = TS.stale_observation(r, now)
        running = [t for t in mine if t["word"] in P.ACTIVE_WORDS]
        known = queue_ok and controls is not None and not (stale or n in pauses or count[TS.UNOBSERVED] or count[TS.STOPPING])
        enabled = telemetry.enabled_workers(n, controls, now.timestamp()) if slots and controls is not None else None
        open_slots, free_slots = capacity(r, enabled, known)
        resources = r.get("resources") if isinstance(r.get("resources"), dict) else None
        gpu = None
        if not stale and states.get(n) != quiet and controls is not None:
            _, gpu, cards = telemetry.usage(n, r, enabled or [])
            if cards:
                resources = dict(resources or {}, gpus=cards)
        refusing = None if stale else r.get("refusing")
        state = machine_state(n, paused=n in pauses, pause=states.get(n), stale=stale, queue_ok=queue_ok, slots=slots, open_slots=open_slots,
                              refusing=refusing, drains=closing, count=count, held=held)
        jobs = (jobs.count("RUNNING"), jobs.count("PENDING")) if squeue is not None else None
        figures = machine_figures(paused=n in pauses, stale=stale, queue_ok=queue_ok, jobs=jobs, open_slots=open_slots, slots=slots,
                                  free_slots=free_slots, refusing=refusing, running=running, count=count, held=held, resources=resources)
        machines.append(dict(name=n, label=M.label(n), paused=pauses.get(n), pause=states.get(n), drains=drains[n], read=r.get("time"), age=age if r else None,
                             stale=stale, free_slots=free_slots, open_slots=open_slots, gpu=None if n in pauses else gpu, refusing=refusing,
                             state=state, count=count, slots=slots, scheduler=M.MACHINES[n].get("scheduler"),
                             **figures, free=r.get("free"), squeue=squeue, jobs=jobs,
                             held=[dict(key=k, why=held_why(h, now), since=h.get("since")) for k, h in sorted(held.items())],
                             running=running))
        if r and age >= P.SITE_FRESH and states.get(n) != quiet:
            attention.append(dict(id=f"stale:{n}", since=None,
                                  text=f"no news from {M.label(n)} for {views.ago(age)} (last recorded {views.when(r['time'], now.timestamp())})"))
    steps = defaultdict(Counter)
    for t in tasks.values():
        steps[t["step"]][t["word"]] += 1
    soon = sorted((t for t in tasks.values() if t["eta"] and 0 < t["eta"] - now.timestamp() <= P.SUMMARY_WINDOW),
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
    import refill
    pools = credible_capacity(machines, relay, controls, now.timestamp())
    return dict(now=now, checked=d["checked"], queue_ok=queue_ok, attention=attention, machines=machines,
                controls_until=min((r["until"] for r in controls or () if r["until"]), default=None),
                tasks=tasks, steps=steps, soon=soon, completed=completed, done=len(completed), failed=len(failed),
                finish=finish(tasks, d.get("runs") or [], now, (q or {}).get("tasks") or [], d.get("moves") or [], capacity=pools, timing=timing,
                              paused=set(states), queue_ok=queue_ok, controls=controls, hardware={n: refill.capacity(n, relay.get(n)) for n in pools}))


@TS.view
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

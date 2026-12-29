"""Project Hub queue rows and relay observations into the shared status, rank and progress for Hub views.
The caller supplies keys whose Store publication is still pending. Scheduling always uses the original queue.
"""
import os
import sys
from collections import Counter
from contextlib import nullcontext
from functools import wraps

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto as P  # noqa: E402
import spec as S  # noqa: E402
import ws as WS  # noqa: E402

# Internal rows, history and API filters use codes. Render labels only when formatting output.
OVERDUE, RUNNING, SENDING, READY, BACK = "overdue", "running", "sending", "ready", "back"
DEPENDENCIES = "dependencies"
FAILED, MISSING, STOPPED, BAD, PENDING, DONE, CANCELLED = "failed", "missing", "stopped", "bad", "pending", "done", "cancelled"
STOPPING, UNOBSERVED = P.S_STOPPING, P.S_UNOBSERVED
# hub queue state -> word; claimed by a worker on the hub itself, or unclaimed but its log still changing (busy), it is running
HUB_WORDS = {P.S_FAILED: FAILED, P.S_INPUT: MISSING, P.S_STOPPED: STOPPED, P.S_BAD: BAD, P.S_DONE: DONE,
             P.S_FREE: PENDING, P.S_STALE: PENDING, P.S_BUSY: RUNNING, P.S_CLAIMED: RUNNING, P.S_STOPPING: STOPPING}
SITE_WORDS = {**HUB_WORDS, P.S_FREE: READY, P.S_STALE: READY, P.S_DONE: BACK}


def snapshot():
    import taskq
    store = taskq.ST()
    return store.read_snapshot() if store.db and store.exists() else nullcontext()


def view(fn):
    """A local Hub query owns one queue and control snapshot, including nested projections."""
    @wraps(fn)
    def read(*args, **kwargs):
        with snapshot():
            return fn(*args, **kwargs)
    return read


def dir_rows(dirs):
    """Workspace dirs, one per task -> {dir: (row, group)}, both relative to the common parent of the dirs and ending in "/".
    Rows start one level below that parent; the row with most tasks is split into the level below it while the rows stay
    within proto.SUMMARY_DIRS. group: the dir's parent, or its row when that is deeper."""
    n = Counter(dirs)
    if not n:
        return {}
    base = os.path.commonpath([os.path.dirname(d) for d in n])
    parts = {d: tuple(os.path.relpath(d, base).split(os.sep)) for d in n}
    cut = dict.fromkeys(n, 1)
    while True:
        row = {d: parts[d][:cut[d]] for d in n}
        rows = Counter()
        for d in n:
            rows[row[d]] += n[d]
        deeper = {row[d] for d in n if len(parts[d]) > cut[d]}
        if not deeper:
            break
        r = min(deeper, key=lambda r: (-rows[r], r))
        inside = [d for d in n if row[d] == r]
        if len(rows) - 1 + len({parts[d][:len(r) + 1] for d in inside}) > P.SUMMARY_DIRS:
            break
        for d in inside:
            cut[d] = min(len(r) + 1, len(parts[d]))
    return {d: ("/".join(parts[d][:cut[d]]) + "/", "/".join(parts[d][:max(cut[d], len(parts[d]) - 1)]) + "/") for d in n}


def queue_readable(queue):
    """A complete queue can be empty; missing observations are not an empty queue."""
    return isinstance(queue, dict) and isinstance(queue.get("tasks"), list) and not queue.get("unreadable_rows")


def claim_site(task):
    """Executor owning the current hub claim, if any."""
    name = (task or {}).get("assigned")
    if isinstance(name, str) and task.get("state") == P.S_CLAIMED and cfg.mtab().is_exec(name):
        return name
    return None


def stale_observation(site, now, key=None):
    """An absent task list proves nothing. A fresh, explicitly empty one does (relay_store.observed)."""
    import relay_store as ST
    return ST.observed(site, key, 0, now.timestamp())[0] == ST.UNKNOWN


def claim_snapshot(task, sites, now=None):
    """Use only this assignment. Task logs may also request an explicitly labelled stale observation."""
    site = sites.get(claim_site(task))
    if not isinstance(site, dict) or now is not None and stale_observation(site, now, task["key"]):
        return None
    tasks = site.get("tasks")
    f = tasks.get(task["key"]) if isinstance(tasks, dict) else None
    return f if P.same_claim(f, task.get("claim_token")) else None


def task_tails(site, key):
    """Older executor snapshots can also contain a shared GPU pad log."""
    safe = P.safe(key)
    return {name: lines for name, lines in ((site.get("tails") or {}).get(key) or {}).items()
            if P.is_part_log(name, safe)}


def effective_state(t, now):
    """A hold protects a task even while a stop, completion or read error is being resolved."""
    state = t.get("state")
    if not isinstance(state, str) or state not in P.STATES or t.get("control_error") or t.get("claim_confirmed") is False:
        return P.S_UNOBSERVED
    if state in (P.S_STOPPED, P.S_DONE, P.S_BAD):
        held = P.worker_holds(t, now.timestamp())
        if state == P.S_STOPPED and (held or t.get("assigned")):
            return P.S_STOPPING
        if held and not t.get("assigned"):
            return P.S_CLAIMED if state == P.S_DONE and t.get("worker") else P.S_UNOBSERVED
    return state


def transfer_jobs(queue, hub_jobs):
    """The running Hub send or fetch job of each task's current claim -> {key: job}. Its step gives the direction."""
    by = {}
    for j in hub_jobs or ():
        if isinstance(j, dict) and j.get("state") == "running" and j.get("step") in P.TASK_TRANSFERS and isinstance(j.get("key"), str):
            by.setdefault(j["key"], []).append(j)
    out = {}
    for x in queue:
        for j in by.get(x["key"], ()):
            if (x.get("assigned") and j.get("to") == x["assigned"] and P.same_claim(j, x.get("claim_token"))
                    and ("added" not in j or P.same_submission(x, j["added"]))):
                out[x["key"]] = j
    return out


def controls(queue):
    """Current submission's operations -> {key: (control code, requested destination)}."""
    import taskq
    if not queue or not taskq.ST().db:
        return {}
    hub = {x["key"]: x for x in queue}
    return {it["key"]: ("cancelling", None) if it["kind"] == "rm" else ("moving", it["args"].get("to"))
            for it in taskq.qstore.intent_rows(keys=list(hub))
            if it["key"] in hub and taskq.qstore.intent_current(taskq.ST(), it, hub)}


def observe(queue, now, sites=None, hub_jobs=...,  *, pending=None, control=None):
    """Read any missing Hub observations once, then project the supplied queue or selected tasks."""
    import hubstate as HS
    placement = HS.placement() if any(t.get("state") in P.UNCLAIMED or t.get("assigned") for t in queue) else {}
    control = controls(queue) if control is None else control
    if not any(t.get("assigned") for t in queue):
        return compute(queue, {}, now, placement=placement, control=control)
    if sites is None:
        sites, _ = HS.view_sites()
    if hub_jobs is ...:
        import jobs
        hub_jobs = jobs.hub_jobs()
    if pending is None:
        import relay_store as ST
        pending = ST.pending_publications(queue, hub_jobs, sites=sites, now=now.timestamp())
    return compute(queue, sites, now, pending=pending, placement=placement, hub_jobs=hub_jobs, control=control)


def classify(row, job, operation):
    """Main state, control overlay and transfer direction of one projected row (proto.TASK_MAINS)."""
    word = row["word"]
    main = P.TASK_MAIN.get(word)
    control, target = operation or (None, None)
    # Once released, a move only limits placement. Keep the actual wait reason
    # and never count the requested destination as an executor holding the task.
    row["target"] = target if word in (PENDING, DEPENDENCIES) else None
    if row["target"]:
        control = None
    if job and (main == "waiting" or row["cause"] == "publication"):
        main = "transferring"
    row["transfer"] = P.TASK_TRANSFERS[job["step"]] if main == "transferring" else None
    if word == STOPPING:
        control = control or "stopping"
        main = row["evidence"]
    row["main"], row["control"] = main, control


def outcome(decision, at):
    """A pass decision as it reads after that pass: a chosen executor the task is still not claimed or running on is an
    intent that did not take effect (not_taken), never a success."""
    row = dict(decision, time=at)
    if decision.get("op") in ("take", "admit", "direct"):
        row["why"] = dict(code="not_taken", site=decision.get("site"))
    return row


def compute(queue, sites, now, *, pending=(), placement=None, hub_jobs=(), control=None):
    tasks, dirs = {}, {}
    decisions = (placement or {}).get("tasks", {})
    moving = transfer_jobs(queue, hub_jobs)
    control = control or {}
    rank = 0
    for x in queue:
        k = x["key"]
        sp = x.get("spec") or x
        state = effective_state(x, now)
        word = HUB_WORDS.get(state, UNOBSERVED)
        assigned = x.get("assigned")
        f, site, cause = None, None, None
        if state == P.S_DONE and k in pending:
            state, word, cause = P.S_CLAIMED, UNOBSERVED, "publication"
        elif state == P.S_CLAIMED and assigned:
            import relay_store as ST
            site = sites.get(claim_site(x))
            seen = ST.observed(site, k, x.get("since") or 0, now.timestamp())[0] if x.get("claim_token") else ST.UNKNOWN
            if seen == ST.UNKNOWN:
                word, cause = UNOBSERVED, "stale"
            elif seen == ST.CONFLICT:
                word, cause = UNOBSERVED, "unmatched"
            elif seen == ST.ABSENT:
                word = SENDING
            else:
                f = claim_snapshot(x, sites)
                word = SITE_WORDS.get(effective_state(f, now), UNOBSERVED) if f else UNOBSERVED
                if word == STOPPED and f.get("ready_hold"):
                    word = BACK
                if word == BACK:
                    cause = "partial" if f.get("state") == P.S_STOPPED else "results"
                elif word == UNOBSERVED:
                    cause = "unconfirmed" if f else "claim"
        elif word == UNOBSERVED:
            cause = "unknown"
        evidence = None
        if word == STOPPING:
            g = claim_snapshot(dict(x, state=P.S_CLAIMED), sites, now) if assigned else None
            base = SITE_WORDS.get(effective_state(g, now)) if g else RUNNING if not assigned and x.get("worker") else None
            evidence = P.TASK_MAIN.get(base) if P.TASK_MAIN.get(base) in ("waiting", "running") else None
        if word != DONE:
            rank += 1
        if w := WS.of_task(sp):
            dirs[k] = os.path.normpath("/" + str(w["ws"]).lstrip("/"))
        where = assigned if state in (P.S_CLAIMED, P.S_STOPPING, P.S_UNOBSERVED) else None
        row = tasks[k] = dict(key=k, exp=x.get("exp"), added=x.get("added"), state=state, rank=rank if word != DONE else None,
                              step=sp.get("step") or sp.get("recipe") or "?", title=WS.title(sp), group=None, word=word,
                              where=where or (x.get("host") if word in (RUNNING, STOPPING) else None),
                              since=None, frac=1.0 if word == DONE else None, eta=None, last=None, epochs=None, total=None)
        if word == PENDING:
            decision = decisions.get(k)
            # Only the latest pass for this submission, and not one about a copy it no longer has, explains an unassigned task.
            if (P.same_submission(decision, row["added"]) and not decision.get("claim")
                    and (decision.get("why") is None or isinstance(decision["why"], dict))):
                row["placement"] = outcome(decision, placement.get("t"))
                reason = decision.get("why") or {}
                if (state == P.S_FREE and decision.get("op") == "wait" and reason.get("code") == "dependencies"
                        and P.plan_fresh(row["placement"], now.timestamp())):
                    row["word"] = DEPENDENCIES
        elif word in (STOPPED, FAILED) and state == P.S_CLAIMED and assigned:
            decision = decisions.get(k)
            if (P.same_submission(decision, row["added"]) and decision.get("claim") == dict(site=assigned, since=x.get("since"))
                    and (decision.get("why") is None or isinstance(decision["why"], dict))):
                row["placement"] = outcome(decision, placement.get("t"))
        row["cause"], row["evidence"] = cause, evidence
        if f or word == UNOBSERVED and isinstance(site, dict):
            row["observed"] = (f or {}).get("observed", site.get("time"))
        if f and word == BACK:
            pg = S.progress_of(f)
            row.update(frac=pg["frac"], epochs=pg["epochs"], total=pg["total"])
        if f and word == RUNNING:
            row["worker"] = f.get("worker")
            pg = S.progress_of(f)
            if f.get("runs") and f["runs"][-1].get("phase"):
                row["phase"] = f["runs"][-1]["phase"]
            row.update(since=f.get("since"), frac=pg["frac"], eta=pg["eta"], last=pg["last"] if not f.get("final") else None,
                       epochs=pg["epochs"], total=pg["total"])
            if row["eta"] and row["eta"] < now.timestamp() - P.SUMMARY_OVERDUE:
                row["word"] = OVERDUE
        classify(row, moving.get(k), control.get(k))
        row.pop("evidence", None)
    rows = dir_rows(list(dirs.values()))
    for k, d in dirs.items():
        tasks[k]["step"], tasks[k]["group"] = rows[d]
    return tasks

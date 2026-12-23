"""Project Hub queue rows and relay observations into the shared status, rank and progress for Hub views.
The caller supplies keys whose Store publication is still pending. Scheduling always uses the original queue.
"""
import os
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto as P  # noqa: E402
import spec as S  # noqa: E402
import ws as WS  # noqa: E402

# Internal rows, history and API filters use codes. Render labels only when formatting output.
OVERDUE, RUNNING, SENDING, READY, BACK = "overdue", "running", "sending", "ready", "back"
DEPENDENCIES = "dependencies"
FAILED, MISSING, STOPPED, BAD, PENDING, DONE = "failed", "missing", "stopped", "bad", "pending", "done"
STOPPING, UNOBSERVED = P.S_STOPPING, P.S_UNOBSERVED
# hub queue state -> word; claimed by a worker on the hub itself, or unclaimed but its log still changing (busy), it is running
HUB_WORDS = {P.S_FAILED: FAILED, P.S_INPUT: MISSING, P.S_STOPPED: STOPPED, P.S_BAD: BAD, P.S_DONE: DONE,
             P.S_FREE: PENDING, P.S_STALE: PENDING, P.S_BUSY: RUNNING, P.S_CLAIMED: RUNNING, P.S_STOPPING: STOPPING}
SITE_WORDS = {**HUB_WORDS, P.S_FREE: READY, P.S_STALE: READY, P.S_DONE: BACK}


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
    """An absent task list proves nothing. A fresh, explicitly empty one does."""
    if not isinstance(site, dict) or site.get("unavailable") or not isinstance(site.get("tasks"), dict):
        return True
    task = site["tasks"].get(key) if key is not None else None
    seen = task.get("observed", site.get("time")) if isinstance(task, dict) else site.get("time")
    return type(seen) not in (int, float) or not 0 < seen < 100_000_000_000 or abs(now.timestamp() - seen) >= P.SITE_FRESH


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


def observe(queue, now, sites=None, hub_jobs=None, *, pending=None):
    """Read any missing Hub observations once, then project the supplied queue or selected tasks."""
    import hubstate as HS
    placement = HS.placement() if any(t.get("state") in P.UNCLAIMED for t in queue) else {}
    if not any(t.get("assigned") for t in queue):
        return compute(queue, {}, now, placement=placement)
    if sites is None:
        sites, _ = HS.view_sites()
    if pending is None:
        import relay_store as ST
        pending = ST.pending_publications(queue, hub_jobs, sites=sites)
    return compute(queue, sites, now, pending=pending, placement=placement)


def compute(queue, sites, now, *, pending=(), placement=None):
    tasks, dirs = {}, {}
    decisions = (placement or {}).get("tasks", {})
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
            site = sites.get(claim_site(x))
            if not x.get("claim_token") or stale_observation(site, now, k):
                word, cause = UNOBSERVED, "stale"
            elif k not in site["tasks"]:
                word, cause = (UNOBSERVED, "unmatched") if k in (site.get("unmatched") or ()) else (SENDING, None)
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
            # Only the latest pass for this submission can explain an unassigned task.
            if P.same_submission(decision, row["added"]) and (decision.get("why") is None or isinstance(decision["why"], dict)):
                row["placement"] = dict(decision, time=placement.get("t"))
                reason = decision.get("why") or {}
                if state == P.S_FREE and decision.get("op") == "wait" and reason.get("code") == "dependencies":
                    row["word"] = DEPENDENCIES
        row["cause"] = cause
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
    rows = dir_rows(list(dirs.values()))
    for k, d in dirs.items():
        tasks[k]["step"], tasks[k]["group"] = rows[d]
    return tasks

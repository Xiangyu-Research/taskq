"""Where each task is, in plain words (proto.TASK_WORDS): the one rule taskq status, taskq status --all --json and the progress
snapshot each pass use.

    compute(queue, sites, stored, now) -> {key: dict(key, exp, step, title, group, word, where, since, frac, eta, last, epochs,
                                                     total)}

queue: hub queue tasks (taskq.local_status()["tasks"]); sites: what relay last read on each executor (hubstate.sites); stored:
keys whose results are on the store (events.stored). A task claimed for an executor gets its word from what that executor
reported: not there yet -> being sent, claimed there -> running (overdue when past its
estimated finish by proto.SUMMARY_OVERDUE), done there -> coming back, otherwise ready. Any other task's word follows its
hub queue state; not in the queue -> done when its results are on the store, otherwise not queued yet. Progress (frac, eta,
last, epochs, total) is spec.progress_of on the executor's record. A workspace step's title is "<label>, step i/n" (ws.title), its
step a row of dirs holding workspaces and its group the dir holding its workspace (dir_rows); other tasks have no title or group.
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

W = P.TASK_WORDS
OVERDUE, RUNNING, SENDING, READY, BACK = W["overdue"], W["running"], W["sending"], W["ready"], W["back"]
FAILED, MISSING, STOPPED, BAD, PENDING, NOT_QUEUED, DONE = (W["failed"], W["missing"], W["stopped"], W["bad"], W["pending"],
                                                            W["not_queued"], W["done"])
ORDER = tuple(W.values())
WORD_NAME = {text: name for name, text in W.items()}
# hub queue state -> word; claimed by a worker on the hub itself, or unclaimed but its log still changing (busy), it is running
HUB_WORDS = {P.S_FAILED: FAILED, P.S_INPUT: MISSING, P.S_STOPPED: STOPPED, P.S_BAD: BAD, P.S_DONE: DONE,
             P.S_FREE: PENDING, P.S_STALE: PENDING, P.S_BUSY: RUNNING, P.S_CLAIMED: RUNNING}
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


def ranks(queue):
    """Hub queue tasks -> {key: position among the unfinished ones, 1-based}."""
    return {t["key"]: i + 1 for i, t in enumerate(t for t in queue if t.get("state") != P.S_DONE)}


def queue_readable(queue):
    """A complete queue can be empty; missing observations are not an empty queue."""
    return isinstance(queue, dict) and isinstance(queue.get("tasks"), list) and not queue.get("unreadable_rows")


def claim_site(task):
    """Executor owning the current hub claim, if any."""
    name = (task or {}).get("assigned")
    if name and task.get("state") == P.S_CLAIMED and cfg.mtab().is_exec(name):
        return name
    return None


def stale_observation(site, now):
    if isinstance(site, dict) and site.get("unavailable"):
        return True
    seen = (site or {}).get("time") if isinstance(site, dict) else None
    return isinstance(seen, (int, float)) and now.timestamp() - seen >= P.SITE_FRESH


def claim_snapshot(task, sites, now=None):
    """Read only the assigned executor's matching generation. Two legacy rows may both lack tokens."""
    site = sites.get(claim_site(task))
    if not isinstance(site, dict) or now is not None and stale_observation(site, now):
        return None
    snapshot = (site.get("tasks") or {}).get(task["key"])
    if snapshot and snapshot.get("claim_token") == task.get("claim_token"):
        return snapshot
    return None


def compute(queue, sites, stored, now, definitions=None):
    qt = {t["key"]: t for t in queue or []}
    tasks, dirs = {}, {}
    if definitions is None:
        definitions = S.all_tasks(list(qt.values()))
    for t in definitions:
        k = t["key"]
        x = qt.get(k) or {}
        sp = x.get("spec") or t["spec"] or x
        word = HUB_WORDS.get(x.get("state"), NOT_QUEUED) if x else DONE if k in stored else NOT_QUEUED
        if x.get("state") == P.S_CLAIMED and (x.get("claim_confirmed") is False or x.get("assigned") and not claim_site(x)):
            word = W["unobserved"]
        w = WS.of_task(sp)
        if w:
            dirs[k] = os.path.normpath("/" + str(w["ws"]).lstrip("/"))
        tasks[k] = dict(key=k, exp=x.get("exp") or t.get("exp"),
                        step=sp.get("step") or sp.get("recipe") or "?", title=WS.title(sp), group=None, word=word,
                        where=(x.get("assigned") or x.get("host")) if word == RUNNING else None, since=None, frac=None, eta=None,
                        last=None, epochs=None, total=None)
        assigned = claim_site(x)
        if not assigned:
            continue
        row = tasks[k]
        if stale_observation(sites.get(assigned), now):
            row["word"] = W["unobserved"]
            continue
        f = claim_snapshot(x, sites, now)
        row["word"] = SITE_WORDS.get(f.get("state"), READY) if f else SENDING
        if row["word"] == RUNNING and f.get("claim_confirmed") is False:
            row["word"] = W["unobserved"]
        if row["word"] == RUNNING:
            pg = S.progress_of(f)
            if f.get("runs") and f["runs"][-1].get("phase"):
                row["phase"] = f["runs"][-1]["phase"]
            row.update(since=f.get("since"), frac=pg["frac"], eta=pg["eta"], last=pg["last"] if not f.get("final") else None,
                       epochs=pg["epochs"], total=pg["total"])
            if row["eta"] and row["eta"].timestamp() < now.timestamp() - P.SUMMARY_OVERDUE:
                row["word"] = OVERDUE
    rows = dir_rows(list(dirs.values()))
    for k, d in dirs.items():
        tasks[k]["step"], tasks[k]["group"] = rows[d]
    return tasks

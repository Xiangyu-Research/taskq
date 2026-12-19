#!/usr/bin/env python3
"""Advance frozen workspace pipelines once their previous step has returned."""
import os
import sqlite3
import sys
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
from proto import alert_id  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "monitor"))
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import common as C  # noqa: E402
import relay_store as ST  # noqa: E402
from relay_flow import FETCH  # noqa: E402
import taskstate as TS  # noqa: E402
import ws  # noqa: E402


def plan(s):
    queue = (s.get("taskq") or {}).get(M.hub())
    if not TS.queue_readable(queue):
        return [], {}
    tasks = queue["tasks"]
    jobs = (s.get("jobs") or {}).get(M.hub()) or ()
    keys = {t["key"] for t in tasks}
    # A fetch for a task no longer queued can still be writing the successor's files.
    keys.update(j.get("key") for j in jobs if j.get("step") == FETCH.step and j.get("state") == "running")
    busy, candidates = set(), []
    now = datetime.now()
    for t in tasks:
        w = ws.of_task(t)
        if not w:
            continue
        if TS.effective_state(t, now) != proto.S_DONE:
            busy.add(w["ws"])
        elif w["step"] < w["n"]:
            path, i = ws.parse_key(t["key"])
            key = ws.key_of(path, i+1)
            if key not in keys:
                candidates.append((w["ws"], key, t))
    if not candidates:
        return [], {}
    try:
        placed = ST.load_state("keys")
        busy.update(ws.staged_dirs(ws.blocking_keys(tasks, jobs, placed)))
    except (RuntimeError, OSError, sqlite3.DatabaseError, ValueError) as e:
        return [], {alert_id("advance", "store"): f"cannot verify published results ({e})"}
    todo, stuck = [], {}
    for root, key, prev in candidates:
        if root in busy:
            continue
        try:
            step = ws.next_spec(prev)
        except (ws.WsError, OSError) as e:
            stuck[alert_id("ws", "pipeline", prev["key"])] = f"{root}: {key} not queued: {e}"
            continue
        busy.add(root)
        todo.append(dict(nice=prev["nice"], spec=step, predecessor_added=prev.get("added")))
    return todo, stuck


def run(s, dry=False, say=None):
    pending, stuck = plan(s)
    live = cfg.auto("advance") and not dry
    did, lines = [], []
    import taskq
    errors = taskq.add_tasks(pending, partial=True, dry_run=not live)[2] if pending else {}
    for t in pending:
        k = t["spec"]["key"]
        if k in errors and errors[k] is None:
            continue  # The selection changed after planning. Reconsider next pass.
        what = ws.describe(t["nice"], t["spec"])
        if k in errors:
            out = errors[k][-200:]
            lines.append(f"error {k}: {out}")
            stuck[alert_id("advance", "add", k)] = f"{k}: adding to the queue failed ({out})"
        elif live:
            did.append(k)
            lines.append(f"queued {what}")
        else:
            did.append(f"would queue {k}")
            lines.append(f"would queue {what}")
    if say is not None:
        say += lines
    if not dry:
        log(lines, stuck, live)
    return did, stuck


def log(lines, stuck, live):
    """Write the event log (source advance): skip a repeat of the last lines (same "would queue", "not queued", stuck)."""
    acted = ("queued ",)
    cur = dict(lines=[ln for ln in lines if not ln.startswith(acted)], stuck=sorted(stuck))
    out = [ln for ln in lines if ln.startswith(acted)]
    if C.changed("advance", cur):
        out += cur["lines"] + [f"stuck {stuck[k]}" for k in cur["stuck"]]
        if not out:
            out = ["nothing to queue"]
    if out:
        import events
        events.lines("advance", out, kind=None if live else "dry")

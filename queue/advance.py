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
from proto import alert, alert_id  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "monitor"))
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import common as C  # noqa: E402
import db as D  # noqa: E402
import relay_store as ST  # noqa: E402
from relay_flow import FETCH  # noqa: E402
import taskstate as TS  # noqa: E402
import ws  # noqa: E402


def plan(s):
    queue = (s.get("taskq") or {}).get(M.hub())
    if not TS.queue_readable(queue):
        s.setdefault("unknown", set()).add(("advance", None))
        return [], {}
    tasks = queue["tasks"]
    jobs = (s.get("jobs") or {}).get(M.hub()) or ()
    keys = {t["key"] for t in tasks}
    # A fetch for a task no longer queued can still be writing the successor's files.
    keys.update(j.get("key") for j in jobs if j.get("step") == FETCH.step and j.get("state") == "running")
    busy, candidates = {}, []
    now = datetime.now()
    for t in tasks:
        w = ws.of_task(t)
        if not w:
            continue
        if TS.effective_state(t, now) != proto.S_DONE:
            busy[w["ws"]] = None
        elif w["step"] < w["n"]:
            path, i = ws.parse_key(t["key"])
            key = ws.key_of(path, i+1)
            if key not in keys:
                candidates.append((w["ws"], key, t))
    stuck = {}
    if candidates:
        allowed = []
        with D.reader() as db:
            for root, key, parent in candidates:
                grant = ws.advancement(db, parent) if db else None
                if grant == "open":
                    allowed.append((root, key, parent))
                elif grant not in ("used", "retired"):
                    stuck[alert_id("ws", "pipeline", parent["key"])] = f"{key}: cannot verify advancement of {parent['key']}"
        candidates = allowed
    if not candidates:
        return [], stuck
    try:
        placed = ST.load_state("keys")
        held = ws.staged_dirs(ws.blocking_keys(tasks, jobs, placed))
    except (RuntimeError, OSError, sqlite3.DatabaseError, ValueError) as e:
        s.setdefault("unknown", set()).add(("advance", None))
        return [], {alert_id("advance", "store"): f"cannot verify published results ({e})"}
    busy = {**held, **busy}
    todo = []
    for root, key, prev in candidates:
        if root in busy:
            if (owner := busy[root]) is not None:
                stuck[alert_id("ws", "held", key)] = alert(f"{root}: {key} not queued yet: {held_why(owner, placed)}", after=60, key=key, owner=owner)
            continue
        try:
            step = ws.next_spec(prev)
        except (ws.WsError, OSError) as e:
            stuck[alert_id("ws", "pipeline", prev["key"])] = f"{root}: {key} not queued: {e}"
            continue
        busy[root] = None
        todo.append(dict(nice=prev["nice"], spec=step, predecessor_added=prev.get("added")))
    return todo, stuck


def held_why(owner, placed):
    """Why a done step's workspace cannot be written again: its executor copy (or its removal) or its unpublished results."""
    for name, recs in (placed.get("keys") or {}).items():
        if owner in recs:
            if recs[owner].get("dropped") or recs[owner].get("drop_pending"):
                return f"removing the copy of {owner} on {M.label(name)} is not confirmed yet; it finishes once {M.label(name)} answers"
            return f"the copy of {owner} on {M.label(name)} is not retired yet; it is removed once {M.label(name)} answers"
    return f"the results of {owner} are not confirmed as published yet (a fetch, its receipt or an executor report still holds them)"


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
        out += cur["lines"] + [f"stuck {v['msg'] if isinstance(v := stuck[k], dict) else v}" for k in cur["stuck"]]
        if not out:
            out = ["nothing to queue"]
    if out:
        import events
        events.lines("advance", out, kind=None if live else "dry")

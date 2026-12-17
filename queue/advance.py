#!/usr/bin/env python3
"""One advancement pass for registered workflows and workspaces.
Queue steps whose prerequisites are complete. Explicit reruns invalidate an older done file.
Delete temporary files only once every known user has finished and been fetched.
"""
import glob
import os
import sqlite3
import sys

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
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import experiments as E  # noqa: E402
import ws  # noqa: E402
from flow.graph import Graph  # noqa: E402
from flow.model import SOURCE, WORKSPACE, Instance  # noqa: E402

NOTES = []  # why nothing was queued this pass (written to the event log, not reported as a problem)
STORED = None  # keys whose results are on the store, from the last plan() that could read the store (run() saves it in taskq.db)


def done_items(inst):
    """Instance -> one store done item: dict(out=main dir, done=[[alternative, ...], ...])."""
    return dict(out=inst.outputs[0], done=proto.done_items(inst.spec["done"]))


def fetching(s, tasks):
    """Publication failures protect their dependents and upstream scratch data."""
    placed = ST.load_state("keys") if any(t.get("assigned") or t.get("worker") for t in tasks) else {}
    return ST.uncertain_results(tasks, (s.get("jobs") or {}).get(M.hub()), placed)


def done_files(i):
    """Every literal done alternative, escaped for the store's probe and rm glob interface."""
    items = done_items(i)
    return [glob.escape(f"{items['out']}/{a}") for d in items["done"] for a in d]


def plan(s):
    """Which registered steps can be added, recomputed or cleaned up, and which checks failed."""
    global STORED
    NOTES.clear()
    STORED = None
    hub = M.hub()
    mq = (s.get("taskq") or {}).get(hub)
    if not mq or mq.get("unreadable_rows"):
        return [], {}
    flow = E.registered_flow(mq["tasks"])
    stuck = {}
    g = Graph(flow)
    inst = flow.instances
    queued = {t["key"]: t for t in mq["tasks"]}
    try:
        moving = fetching(s, mq["tasks"])
        miss = RM.store_op("done", dict(items={k: done_items(i) for k, i in inst.items()})) if inst else {}
    except (RuntimeError, OSError, sqlite3.DatabaseError, ValueError) as e:
        return [], {alert_id("advance", "store"): f"cannot check results on the store ({e}), not queueing this pass"}
    done = {k for k, m in miss.items() if not m and k not in moving}
    uncertain = (inst.keys() - miss.keys()) | (moving & inst.keys())
    reruns = {}  # instance id -> done files to delete
    cand = [i for i in inst.values() if i.step and i.step["rerun"] and i.id in done and i.id not in flow.external
            and (queued.get(i.id) or {}).get("state") in (None, proto.S_DONE)
            and not (queued.get(i.id) or {}).get("worker")
            and not (queued.get(i.id) or {}).get("claim_token")]
    if cand:
        files = {i.id: done_files(i) for i in cand}
        try:
            markers = sorted({p for i in cand for p in files[i.id]})
            pr = RM.store_op("probe", dict(pats=sorted({p for i in cand for p in i.inputs + files[i.id]}), identify=markers))
        except RuntimeError as e:
            pr = {}
            NOTES.append(f"cannot check modification times on the store ({e}), holding affected steps this pass")
        for i in cand:
            if (any("newest" not in pr.get(p, {}) for p in i.inputs + files[i.id])
                    or any("identity" not in pr.get(p, {}) for p in files[i.id])):
                uncertain.add(i.id)
    # A downstream marker cannot certify that an uncertain input is current.
    # Do not resubmit that input either: the next probe may find it complete.
    held, preserve = g.selection(uncertain) if uncertain else (set(), set())
    if held:
        done.difference_update(held)
        NOTES.append(f"waiting for store checks: {', '.join(sorted(uncertain))}")
    if cand:
        def newest(paths):
            return max((pr[p]["newest"] or 0 for p in paths), default=0)

        for i in cand:
            if i.id not in held and newest(i.inputs) > newest(files[i.id]) and g.ancestors(i.id) <= done:
                done.discard(i.id)
                reruns[i.id] = {p: pr[p]["identity"] for p in files[i.id]}
    if inst:
        STORED = set(done)

    # A workspace owns its directory until its last copy has been removed. Keep that lock
    # separate from the normal prerequisite check so two plans cannot share a writable copy.
    order = [inst[k] for k in g.order() if inst[k].scope != SOURCE and k not in flow.external]
    busy, staged = set(), None
    for t in queued.values():
        w = ws.of_task(t)
        if not w:
            continue
        if t["state"] == proto.S_DONE and t["key"] not in moving:
            done.add(t["key"])
        else:
            busy.add(w["ws"])
        if w["step"] < w["n"]:
            path, step = ws.parse_key(t["key"])
            order.append(Instance(ws.key_of(path, step + 1), WORKSPACE, proto.WS_RECIPE, deps=[t["key"]]))

    todo = []
    for i in order:
        k = i.id
        if k in held or k in done or k in moving or (k in queued and k not in reruns) or not done.issuperset(i.deps):
            continue
        if k in reruns:
            todo.append(dict(op="rerun", id=k, files=list(reruns[k]), expected=reruns[k]))
        if i.scope == WORKSPACE:
            prev = queued[i.deps[0]]
            root = prev["params"]["ws"]
            if staged is None:
                staged = ws.staged_dirs(ws.relay_keys())
            if root in busy or root in staged:
                continue
            try:
                i.spec = ws.next_spec(prev)
            except ws.WsError as e:
                stuck[alert_id("ws", "pipeline", prev["key"])] = f"{root}: {k} not queued: {e}"
                continue
            busy.add(root)
            nice = prev["nice"]
        else:
            nice = queued.get(i.task, {}).get("nice", i.step["nice"])
        todo.append(dict(op="add", id=k, nice=nice, params=i.spec["params"], resolved=i.spec, queued=k in queued))
    for i in inst.values():
        if i.id in preserve or i.id in flow.external or not (i.step and i.step.get("temp")) or i.id not in done:
            continue
        users = g.users.get(i.id, [])
        if users and all(u in done for u in users) and (not reruns or reruns.keys().isdisjoint(g.descendants(i.id))):
            pats = [f"{i.outputs[0]}/{t}" for t in i.step["temp"]]
            todo.append(dict(op="temp", id=i.id, pats=pats))
    temp = sorted({p for t in todo if t["op"] == "temp" for p in t["pats"]})
    if temp:  # temp files already deleted: nothing to do (neither listed by taskq plan nor sent to the store again)
        try:
            left = RM.store_op("probe", dict(pats=temp))
            todo = [t for t in todo if t["op"] != "temp" or (all(p in left for p in t["pats"]) and any(left[p].get("n") for p in t["pats"]))]
        except RuntimeError as e:
            NOTES.append(f"cannot count temp files on the store ({e}), keeping them this pass")
            todo = [t for t in todo if t["op"] != "temp"]
    return todo, stuck


def add_steps(steps):
    """Preflight all due steps and insert the valid ones in a single queue edit -> errors by key."""
    import taskq
    tasks = [dict(nice=t["nice"], recipe=(t.get("resolved") or {}).get("recipe", "command"),
                  params=t["params"], resolved=t.get("resolved"), exp=None) for t in steps]
    return taskq.add_tasks(tasks, preflight=True, partial=True)[2]


def run(s, dry=False, tq=None, store=None, say=None, *, invalidated=None):
    """Called by health.py -> (list of what was done ("would ..." when only looking), stuck {problem id: explanation});
    say: a list that receives the lines for people (taskq plan prints them). invalidated receives task keys whose
    previously observed result marker may no longer be current, including after an ambiguous deletion."""
    store = store or RM.store_op
    todo, stuck = plan(s)
    live = cfg.auto("advance") and not dry
    did, lines, pending, failed = [], [], [], set()
    for t in todo:
        if t["op"] == "rerun":
            what = f"{t['id']}: delete the done files on the store and redo ({', '.join(t['files'])})"
            if live:
                try:
                    pats = t["files"]
                    if invalidated is not None:
                        invalidated.add(t["id"])
                    store("rm_if", dict(expected=t["expected"]))
                    left = store("probe", dict(pats=pats))
                    if any(left.get(p, {}).get("n") != 0 for p in pats):
                        raise RuntimeError("done files still present or not verified")
                    lines.append(f"redid {what}")
                except RuntimeError as e:
                    failed.add(t["id"])
                    stuck[alert_id("advance", "rerun", t["id"])] = f"{t['id']}: deleting done files failed ({e})"
            else:
                lines.append(f"would redo {what}")
            continue
        if t["op"] == "temp":
            what = f"temp files of {t['id']}: {', '.join(t['pats'])}"
            if live:
                try:
                    r = store("rm", dict(pats=t["pats"]))
                    if r["n"]:
                        lines.append(f"deleted {what}: {r['n']} files, {r['bytes'] / 1e9:.1f} GB")
                    if r.get("dirs"):
                        stuck[alert_id("advance", "temp", t["id"])] = (f"{what}: {r['dirs']} matching directories still hold files and were "
                                                                       "left (temp deletes files only: write dir/** for everything under a dir)")
                except RuntimeError as e:
                    stuck[alert_id("advance", "temp", t["id"])] = f"deleting {what} failed ({e})"
            else:
                lines.append(f"would delete {what}")
            continue
        if t["queued"] or t["id"] in failed:
            continue  # a redo already in the queue can be claimed again once the done files are gone
        pending.append(t)
    errors = (tq or add_steps)(pending) if live and pending else {}
    for t in pending:
        k = t["id"]
        what = (ws.describe(t["nice"], t["params"]) if t["params"].get("ws")
                else f"{k} (nice {t['nice']}): {t['params']['cmd']}")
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
    lines += [f"not queued: {x}" for x in NOTES]
    if say is not None:
        say += lines
    if not dry:
        log(lines, stuck, live)
        save_stored()
    return did, stuck


def save_stored():
    """taskq status shows tasks whose results are on the store as done even when they are not in the queue (events.stored)."""
    if STORED is None:
        return
    import db as D
    import events
    db = D.connect()
    if db is not None:
        try:
            events.set_stored(db, STORED)
        finally:
            db.close()


def log(lines, stuck, live):
    """Write the event log (source advance): skip a repeat of the last lines (same "would queue", "not queued", stuck)."""
    acted = ("queued ", "redid ", "deleted ")
    cur = dict(lines=[ln for ln in lines if not ln.startswith(acted)], stuck=sorted(stuck))
    out = [ln for ln in lines if ln.startswith(acted)]
    if C.changed("advance", cur):
        out += cur["lines"] + [f"stuck {stuck[k]}" for k in cur["stuck"]]
        if not out:
            out = ["nothing to queue"]
    if out:
        import events
        events.lines("advance", out, kind=None if live else "dry")

#!/usr/bin/env python3
"""Downstream steps (a step's after, group_after, FINAL) on the hub: each pass calls run.

The order comes from flow/compile.py. Each pass: queue instances whose dependencies are done; rerun a step when an input
is newer than its done file; delete temp files once every user is done and fetched.
With advance off in .taskq.toml's [auto] only what would be queued is written. An error in the experiment table holds back only the instances it
concerns and those after them (flow.blocked); it is reported as advance:flow. taskq plan shows what this pass would do (health.py -n).
"""
import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
import schema  # noqa: E402
from proto import alert_id  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "monitor"))
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
import common as C  # noqa: E402
import relay_remote as RM  # noqa: E402
from flow import compile as FC  # noqa: E402
from flow.graph import Graph  # noqa: E402
from flow.model import SOURCE  # noqa: E402

NOTES = []  # why nothing was queued this pass (written to the event log, not reported as a problem)
STORED = None  # keys whose results are on the store, from the last plan() that could read the store (run() saves it in taskq.db)


def done_items(inst):
    """Instance -> one store done item: dict(out=main dir, done=[[alternative, ...], ...])."""
    if inst.scope == SOURCE:
        o = S.outputs(inst.spec)
        return dict(out=o["outs"][0], done=o["done"])
    return dict(out=inst.outputs[0], done=proto.done_items(inst.step["done"]))


def fetching(s):
    """Keys of tasks whose results are being fetched into the store (a relay_fetch hub job running): not done until fetched."""
    return {j["key"] for j in (s.get("jobs") or {}).get(M.hub()) or [] if j.get("step") == "relay_fetch" and j["state"] == "running"}


def done_files(i):
    """Every literal done alternative, escaped for the store's probe and rm glob interface."""
    return [glob.escape(f"{i.outputs[0]}/{a}") for d in proto.done_items(i.step["done"]) for a in d]


def queue_params(i):
    """Step instance -> parameters for the queue (recipe command). cmd and inputs_cmd were filled by flow/compile.py; {data} is
    left for the executor to expand."""
    st = i.step
    p = dict(key=i.id, step=st["name"], cmd=st["cmd"], env=st["env"] if len(st["env"]) > 1 else st["env"][0],
             out=i.outputs[0], done=list(st["done"]), inputs=list(i.inputs), device=st["device"],
             fetch=dict(exclude=[], extra=[], also=i.outputs[1:]))
    if st.get("res"):
        p["res"] = dict(st["res"])
    if st.get("out_gb") is not None:
        p["out_gb"] = st["out_gb"]
    if st.get("inputs_cmd"):
        p["inputs_cmd"] = st["inputs_cmd"]
    if st.get("verify"):
        p["verify"] = st["verify"]
    p.update({k: st[k] for k in schema.TIME_KEYS if st.get(k) is not None and st.get(k) is not False})
    return p


def flow_alert(flow):
    """The experiment table's errors (flow.errors) -> the advance:flow report: what is wrong and which steps wait for it."""
    errs, steps = flow.errors, [k for k in flow.blocked if k not in flow.instances or flow.instances[k].scope != SOURCE]
    more = f" (and {len(errs) - 5} more)" if len(errs) > 5 else ""
    who = (f"; {len(steps)} steps with an error or after one are not queued ({', '.join(steps[:5])}{' ...' if len(steps) > 5 else ''})"
           if steps else "")
    return (f"The experiment table has errors: {'; '.join(errs[:5])}{more}. Entries with errors are left out{who}; "
            "the other steps are queued as usual")


def plan(s):
    """-> (todo [dict(op=add|rerun|temp, id, ...)], stuck {problem id: explanation}). Steps an experiment table error blocks
    (flow.blocked) are not queued, rerun or cleaned up; the rest are, and the errors are reported (advance:flow)."""
    global STORED
    NOTES.clear()
    STORED = None
    hub = M.hub()
    mq = (s.get("taskq") or {}).get(hub)
    if not mq:
        return [], {}
    flow = FC.build(queue_tasks=mq["tasks"])
    stuck = {alert_id("advance", "flow"): flow_alert(flow)} if flow.errors else {}
    g = Graph(flow)
    inst = flow.instances
    queued = {t["key"]: t for t in mq["tasks"]}
    moving = fetching(s)
    try:
        miss = RM.store_op("done", dict(items={k: done_items(i) for k, i in inst.items()}))
    except RuntimeError as e:
        return [], dict(stuck, **{alert_id("advance", "store"): f"cannot check results on the store ({e}), not queueing this pass"})
    done = {k for k, m in miss.items() if not m and k not in moving}
    reruns = {}  # instance id -> done files to delete
    cand = [i for i in inst.values() if i.step and i.step["rerun"] and i.id in done and i.id not in flow.blocked
            and (queued.get(i.id) or {}).get("state") in (None, proto.S_DONE)]
    if cand:
        files = {i.id: done_files(i) for i in cand}
        try:
            pr = RM.store_op("probe", dict(pats=sorted({p for i in cand for p in i.inputs + files[i.id]})))
        except RuntimeError as e:
            pr = {}
            NOTES.append(f"cannot check modification times on the store ({e}), not checking for reruns this pass")
        newest = lambda ps: max((pr[p]["newest"] or 0 for p in ps if p in pr), default=0)  # noqa: E731
        for i in cand:
            if pr and newest(i.inputs) > newest(files[i.id]) and g.ancestors(i.id) <= done:
                done.discard(i.id)
                reruns[i.id] = files[i.id]
    STORED = set(done)
    todo, held = [], []
    for k in g.order():
        i = inst[k]
        if i.scope == SOURCE or k in done:
            continue
        wait = [d for d in i.deps if d not in done]
        if wait or k in moving:  # results still being fetched: not done, do not queue again
            continue
        if k in queued and k not in reruns:
            continue
        if k in flow.blocked:
            held.append(k)
            continue
        if k in reruns:
            todo.append(dict(op="rerun", id=k, files=reruns[k]))
        todo.append(dict(op="add", id=k, nice=i.step["nice"], params=queue_params(i), queued=k in queued))
    if held:
        NOTES.append(f"{len(held)} steps are due but blocked by an error in the experiment table: "
                     + "; ".join(f"{k} ({flow.blocked[k]})" for k in held[:5]) + (" ..." if len(held) > 5 else ""))
    if flow.partial:
        NOTES.append("entries are left out of the experiment table or have inputs that cannot be filled: no temp files are deleted "
                     "until that is fixed (a step reading them may be among those entries)")
    for i in inst.values():
        if flow.partial or not (i.step and i.step.get("temp")) or i.id not in done or i.id in flow.blocked:
            continue
        users = g.users.get(i.id, [])
        if users and all(u in done for u in users) and not g.descendants(i.id) & set(reruns):
            pats = [f"{i.outputs[0]}/{t}" for t in i.step["temp"]]
            todo.append(dict(op="temp", id=i.id, pats=pats))
    temp = sorted({p for t in todo if t["op"] == "temp" for p in t["pats"]})
    if temp:  # temp files already deleted: nothing to do (neither listed by taskq plan nor sent to the store again)
        try:
            left = RM.store_op("probe", dict(pats=temp))
            todo = [t for t in todo if t["op"] != "temp" or any((left.get(p) or {}).get("n", 1) for p in t["pats"])]
        except RuntimeError as e:
            NOTES.append(f"cannot count temp files on the store ({e}), trying to delete them all")
    return todo, stuck


def add_steps(steps):
    """Preflight all due steps and insert the valid ones in a single queue edit -> errors by key."""
    import taskq
    tasks = [dict(nice=t["nice"], recipe="command", params=t["params"], exp=None) for t in steps]
    return taskq.add_tasks(tasks, preflight=True, partial=True)[2]


def sync(dry=False, say=None, now=None):
    """Follow nice changes in the experiment table: when an experiment's nice differs from the one seen at the last pass, its tasks in
    the hub queue still at the old nice get the new one (a nice changed by hand differs and is left alone; an assigned task follows on
    its executor through relay's rnice). The first pass only records the table's values (meta exp_nice). -> keys changed (or that
    would change, dry)."""
    import db as D
    import events
    import experiments as E
    import taskq
    db = D.connect(ro=dry, create=not dry)
    if db is None:
        return []
    try:
        table = {e["id"]: e["nice"] for e in E.load()[0]}
    except Exception:  # noqa: BLE001  an unreadable table is reported by plan
        return []
    seen = D.get_meta(db, "exp_nice")
    moves = {i: (seen[i], n) for i, n in table.items() if isinstance(seen, dict) and i in seen and seen[i] != n}
    out = []
    if moves:
        with taskq.Lock():
            tasks = taskq.read_tasks()
            for t in tasks:
                m = moves.get(t.get("exp"))
                if m and t["nice"] == m[0]:
                    t["nice"] = m[1]
                    out.append((t["key"], t["exp"], m))
            if out and not dry:
                taskq.write_tasks(tasks)
    for k, i, (old, new) in out:
        msg = f"{k}: nice {old} -> {new} (experiment {i} in the table)"
        if say is not None:
            say.append(("would set " if dry else "set ") + msg)
        if not dry:
            events.add("advance", msg, kind="nice", key=k, data=dict(exp=i, old=old, new=new))
    if not dry and seen != table:
        with D.tx(db):
            D.set_meta(db, "exp_nice", table)
    return [k for k, _, _ in out]


def run(s, dry=False, tq=None, store=None, say=None):
    """Called by health.py -> (list of what was done ("would ..." when only looking), stuck {problem id: explanation});
    say: a list that receives the lines for people (taskq plan prints them)."""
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
                    store("rm", dict(pats=pats))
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
        what = f"{k} (nice {t['nice']}): {t['params']['cmd']}"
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

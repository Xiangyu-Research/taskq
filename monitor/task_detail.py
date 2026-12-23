"""Read-only projections of the Hub's submitted plans. No table expansion, live probes or dispatch."""
import json
import db as D
import frozen
import proto as P
import spec
import ws


def stage_title(sp):
    """Human-readable pipeline and step names from the submitted spec."""
    w = ws.of_task(sp)
    if not w:
        return None
    parts = [w["label"], w["name"]]
    if w["n"] > 1:
        parts.append(f'{w["step"]}/{w["n"]}')
    return " · ".join(str(p) for p in parts if p)


def node(sp, deps):
    return dict(key=sp["key"], rule=sp["params"].get("name"), deps=deps, spec=sp)


def pipeline(db, key, detail):
    """Decode only this frozen plan. Adjacent plans are needed only on expansion."""
    parsed = ws.parse_key(key)
    if not parsed or not (plan := D.get_meta(db, frozen.WS_PREFIX + parsed[0])):
        return [], False
    path, _ = parsed
    downstream = db.execute("""
        SELECT m.v FROM meta m JOIN json_each(m.v,'$.needs') dep
        WHERE substr(m.k,1,?)=? AND dep.key=? AND dep.value=?""",
        (len(frozen.WS_PREFIX), frozen.WS_PREFIX, path, plan["steps"][0].get("plan_id")))
    needs = plan["needs"]
    result, deps = [], []
    if detail:
        for parent, version in needs.items():
            parent_plan = D.get_meta(db, frozen.WS_PREFIX + parent)
            if parent_plan and ws.version(parent_plan) == version:
                step = parent_plan["steps"][-1]
                deps.append(step["key"])
                result.append(dict(node(step, []), own=False))
    for i, sp in enumerate(plan["steps"], 1):
        step = node(sp, deps)
        result.append(dict(step, own=True, rule=step["rule"] or f"Step {i}"))
        deps = [sp["key"]]
    if not detail:
        return result, bool(needs or downstream.fetchone())
    for raw, in downstream:
        child = frozen.unpack_plan(json.loads(raw))["steps"][0]
        result.append(dict(node(child, deps), own=False))
    return result, bool(needs or not result[-1]["own"])


def actors(db):
    if db is None:
        return {}
    return {(k, t): (kind, actor) for k, t, kind, actor in db.execute(
        "SELECT l.key,l.t,l.kind,json_extract(l.data,'$.by') FROM log l JOIN task ON task.key=l.key AND task.added=l.t "
        "WHERE source='taskq' AND kind IN (?,?) AND json_valid(l.data)", (P.EV_SUBMITTED, P.EV_ADVANCED)) if isinstance(actor, str)}


def progress(db, key, added):
    """One line per transition. Never show a previous task's runs after key reuse."""
    if not db or added is None:
        return []
    import events
    rows = db.execute(f"""
        SELECT t, site, word FROM (
          SELECT t, site, word, lag(word) OVER (ORDER BY t) AS prev, lag(site) OVER (ORDER BY t) AS old_site
          FROM (SELECT t,site,{events.WORD} AS word FROM progress
                WHERE key=? AND added=? AND {events.SAMPLE}))
        WHERE word IS NOT prev OR site IS NOT old_site ORDER BY t DESC LIMIT 32""", (key, added))
    return [dict(at=int(t), site=site, word=word) for t, site, word in rows]


def changes(db, key, added):
    """Oldest first; a machine only while the task is on it, so the time between two machines reads as waiting."""
    import taskstate as TS
    placed = (TS.SENDING, TS.READY, TS.RUNNING, TS.OVERDUE, TS.BACK, TS.STOPPING, TS.UNOBSERVED)
    return [dict(c, site=c["site"] if c["word"] in placed else None) for c in reversed(progress(db, key, added))]


def detail(db, key, queue, row_for, *, full):
    nodes, linked = pipeline(db, key, full)
    origins = actors(db) if full and nodes else {}
    result, selected = [], None
    for n in nodes:
        k = n["key"]
        current = (queue.get(k, {}).get("spec") or {}).get("plan_id")
        if current and current != n["spec"].get("plan_id"):
            continue
        if k == key and n["own"]:
            selected = n
        row = row_for(k) or {}
        added = queue.get(k, {}).get("added")
        origin, actor = origins.get((k, added), (None, None))
        result.append(dict(key=k, own=n["own"], known=True, step=n["rule"],
                           title=row.get("stage_title") or stage_title(n["spec"]),
                           word=row.get("word") or "planned", cause=row.get("cause"), where=row.get("where"), frac=row.get("frac"),
                           device=n["spec"].get("device"), origin=origin, actor=actor, deps=n["deps"],
                           changes=changes(db, k, added) if full and added is not None else None))
    return (dict(nodes=result, has_links=linked), selected) if selected else (None, {})


def execution(t, node, d, now):
    import taskstate as TS
    sp = t.get("spec") or node.get("spec") or {}
    snapshot = TS.claim_snapshot(t, d["relay"], now) if t else None
    site = d["relay"].get(TS.claim_site(t), {}) if snapshot else {}
    tails = TS.task_tails(site, t["key"]) if snapshot else {}
    try:
        environments = spec.envs_of(sp)
    except spec.SpecError:
        environments = []
    import mounted
    mounts = mounted.summary(sp)
    return dict(mounts=mounts, device=sp.get("device"), environments=environments, resources=sp.get("res"),
                outputs=[m["source"] for m in mounts["rw"]],
                done=sp.get("done"), inputs=len(mounts["ro"]), worker=(snapshot or {}).get("worker"),
                added=t.get("added"),
                logs={name: [P.log_line(line) for line in lines] for name, lines in tails.items()},
                clipped=t.get("key") in (site.get("tail_clipped") or []))

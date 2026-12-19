"""Read-only projections of the Hub's submitted plans. No table expansion, live probes or dispatch."""
import json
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


def workspace_nodes(db):
    """Edges point to the last required step of each linked pipeline, then to the previous step."""
    if db is None:
        return
    plans = {name[len(frozen.WS_PREFIX):]: frozen.unpack_plan(json.loads(raw))
             for name, raw in db.execute("SELECT k,v FROM meta WHERE substr(k,1,?)=?", (len(frozen.WS_PREFIX), frozen.WS_PREFIX))}
    for path, plan in plans.items():
        deps = [ws.step_key(p, len(plans[p]["steps"])) for p, version in plan["needs"].items()
                if p in plans and ws.version(plans[p]) == version]
        for i, sp in enumerate(plan["steps"], 1):
            key = sp["key"]
            yield key, dict(id=key, rule=sp["params"].get("name") or f"Step {i}", scope="workspace",
                            deps=deps, spec=sp, path=path, number=i)
            deps = [key]


def actors(db):
    if db is None:
        return {}
    return {(k, t): (kind, actor) for k, t, kind, actor in db.execute(
        "SELECT l.key,l.t,l.kind,json_extract(l.data,'$.by') FROM log l JOIN task ON task.key=l.key AND task.added=l.t "
        "WHERE source='taskq' AND kind IN ('submitted','advanced') AND json_valid(l.data)") if isinstance(actor, str)}


def progress(db, key, since):
    """One line per transition. Never show a previous task's runs after key reuse."""
    if not db or not since:
        return []
    rows = db.execute("""
        SELECT t, site, word FROM (
          SELECT t, site, word, lag(word) OVER (ORDER BY t) AS prev, lag(site) OVER (ORDER BY t) AS old_site
          FROM (SELECT t,site,json_extract(data,'$.word') AS word FROM progress
                WHERE key=? AND t>=? AND json_valid(data)))
        WHERE word IS NOT prev OR site IS NOT old_site ORDER BY t DESC LIMIT 32""", (key, since))
    return [dict(at=int(t), site=site, word=word) for t, site, word in rows if word]


def detail(db, key, queue, rows, stored):
    """Only the selected pipeline and its direct workspace boundaries. Never read mutable TOML."""
    nodes = {}
    for k, node in workspace_nodes(db):
        current = (queue.get(k, {}).get("spec") or {}).get("plan_id")
        if not current or current == node["spec"].get("plan_id"):
            nodes[k] = node
    if key not in nodes:
        return None, {}
    path = nodes[key]["path"]
    steps = [k for k, n in nodes.items() if n["path"] == path]
    upstream = nodes[steps[0]]["deps"]
    downstream = [k for k,n in nodes.items() if steps[-1] in n["deps"]]
    origins = actors(db)
    result = []
    for k in dict.fromkeys(upstream + steps + downstream):
        node = nodes.get(k, {})
        row = rows.get(k, {})
        added = queue.get(k, {}).get("added")
        origin, actor = origins.get((k, added), (None, None))
        word = row.get("word")
        if not word or word == "not_queued":
            word = "done" if k in stored else "planned" if node else "unknown"
        result.append(dict(key=k, own=k in steps, known=k in nodes or k in queue, step=node.get("rule"),
                           title=row.get("stage_title") or stage_title(node.get("spec")),
                           word=word, where=row.get("where"), frac=row.get("frac"), last_site=row.get("last_site"),
                           device=node.get("spec", {}).get("device"), origin=origin, actor=actor, deps=node.get("deps", [])))
    return dict(nodes=result), nodes[key]


def execution(t, node, d, now):
    import taskstate as TS
    sp = t.get("spec") or node.get("spec") or {}
    snapshot = TS.claim_snapshot(t, d["relay"], now) if t else None
    site = d["relay"].get(TS.claim_site(t), {}) if snapshot else {}
    tails = (site.get("tails") or {}).get(t.get("key"), {}) if snapshot else {}
    try:
        environments = spec.envs_of(sp)
    except spec.SpecError:
        environments = []
    import mounted
    mounts = mounted.summary(sp)
    return dict(mounts=mounts, device=sp.get("device"), environments=environments, resources=sp.get("res"),
                outputs=[m["source"] for m in mounts["rw"]],
                done=sp.get("done"), inputs=len(mounts["ro"]), worker=(snapshot or {}).get("worker"),
                added=int(t["added"]) if t.get("added") else None,
                logs={name: [P.log_line(line) for line in lines] for name, lines in tails.items()},
                clipped=t.get("key") in (site.get("tail_clipped") or []))

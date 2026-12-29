"""Read-only projections of the Hub's submitted plans. No table expansion, live probes or dispatch."""
import json
import frozen
import proto as P
import spec
import ws


NODE_ROW = ("cause", "where", "last_site", "frac", "epochs", "total", "phase", "since", "last", "finished", "eta", "eta_source",
            "main", "control", "transfer", "ran", "ran_since", "left", "target")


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


def plans(db):
    """Every submitted plan by its pipeline path."""
    if db is None:
        return {}
    rows = db.execute("SELECT substr(k,?),v FROM meta WHERE substr(k,1,?)=?", (len(frozen.WS_PREFIX) + 1, len(frozen.WS_PREFIX), frozen.WS_PREFIX))
    return {path: frozen.unpack_plan(json.loads(raw)) for path, raw in rows}


def lineage(found):
    """-> (path: its direct prerequisites, path: the chain it belongs to). A prerequisite of another prerequisite is not direct. A chain
    is a run of pipelines that each follow exactly one other and are the only one to do so."""
    known = {p: {n for n, v in plan["needs"].items() if n in found and ws.version(found[n]) == v} for p, plan in found.items()}
    above = {}

    def ancestors(path):
        if path not in above:
            above[path] = set()
            above[path] = known[path].union(*(ancestors(n) for n in known[path]))
        return above[path]

    direct = {p: needs.difference(*(ancestors(n) for n in needs)) if needs else set() for p, needs in known.items()}
    followers = {}
    for path, needs in direct.items():
        if len(needs) == 1 and len(known[path]) == len(found[path]["needs"]):
            followers.setdefault(next(iter(needs)), []).append(path)
    after = {p: f[0] for p, f in followers.items() if len(f) == 1}
    chains = {}
    for path in found.keys() - set(after.values()):
        chain = [path]
        while chain[-1] in after:
            chain.append(after[chain[-1]])
        chains.update(dict.fromkeys(chain, tuple(chain)))
    return direct, chains


def stages(found, chains):
    """Step key -> (chain, stage, stages, plan version)."""
    result = {}
    for chain in set(chains.values()):
        steps = [(s["key"], ws.version(found[p])) for p in chain for s in found[p]["steps"]]
        result.update((k, (chain[0], i, len(steps), version)) for i, (k, version) in enumerate(steps, 1))
    return result


def pipeline(found, key, detail):
    """This pipeline's steps; in detail its whole chain, with the last step before it and the first ones after it."""
    parsed = ws.parse_key(key)
    if not parsed or parsed[0] not in found:
        return [], False
    path = parsed[0]
    linked = bool(found[path]["needs"]) or any(p["needs"].get(path) == ws.version(found[path]) for p in found.values())
    direct, chains = lineage(found)
    chain = chains[path] if detail else (path,)
    result, deps = [], []
    if detail:
        for parent in sorted(direct[chain[0]]):
            step = found[parent]["steps"][-1]
            deps.append(step["key"])
            result.append(dict(node(step, []), own=False))
    last = {}
    for p in chain:
        for i, sp in enumerate(found[p]["steps"], 1):
            step = node(sp, deps)
            result.append(dict(step, own=True, rule=step["rule"] or f"Step {i}"))
            deps = [sp["key"]]
        last[p] = deps[0]
    if detail:
        for child in sorted(found.keys() - set(chain)):
            if near := [last[p] for p in chain if p in direct[child]]:
                result.append(dict(node(found[child]["steps"][0], near), own=False))
    return result, linked


def actors(db):
    if db is None:
        return {}
    return {(k, t): (kind, actor) for k, t, kind, actor in db.execute(
        "SELECT l.key,l.t,l.kind,json_extract(l.data,'$.by') FROM log l JOIN task ON task.key=l.key AND task.added=l.t "
        "WHERE source='taskq' AND kind IN (?,?) AND json_valid(l.data)", (P.EV_SUBMITTED, P.EV_ADVANCED)) if isinstance(actor, str)}


def progress(db, key, added):
    """All transitions for this submission, including its first placement after many retries."""
    if not db or added is None:
        return []
    import events
    rows = db.execute(f"""
        SELECT t, site, word, last, closed_at FROM (
          SELECT t, site, word, lag(word) OVER w AS prev, lag(site) OVER w AS old_site,
                 max(t) OVER () AS last, CASE WHEN closed THEN lag(t) OVER w END AS closed_at
          FROM (SELECT t,site,{events.WORD} AS word,json_extract(data,'$.closed') AS closed FROM progress
                WHERE key=? AND added=? AND {events.SAMPLE})
          WINDOW w AS (ORDER BY t))
        WHERE word IS NOT prev OR site IS NOT old_site ORDER BY t DESC""", (key, added))
    result = []
    until = None
    for t, site, word, last, closed_at in rows:
        change = dict(at=int(t), site=site, word=word)
        if not result:
            change["observed"] = int(last)
        if until is not None:  # Removal closes a run at its last observation, as in events.runtimes.
            change["until"] = int(until)
        result.append(change)
        until = closed_at
    return result


def changes(db, key, added):
    """Oldest first; a machine only while the task is on it, so the time between two machines reads as waiting."""
    import taskstate as TS
    placed = (TS.SENDING, TS.READY, TS.RUNNING, TS.OVERDUE, TS.BACK, TS.STOPPING, TS.UNOBSERVED)
    return [dict(c, site=c["site"] if c["word"] in placed else None) for c in reversed(progress(db, key, added))]


def schedule(db, key, added, transitions):
    """Current submission only. Controls are context, never transitions or evidence of a stopped run."""
    import events
    if db is None or added is None:
        return []
    records = events.timeline(events.query(db, key=key, since=added))
    if not transitions:
        return records
    controls = db.execute("""
        SELECT t, id, kind, site, json_extract(data,'$.name') FROM log
        WHERE source='switch' AND t>=? AND kind IN ('set','cleared','expired')
          AND json_valid(data) AND json_extract(data,'$.name') IN ('queue','pause')
        ORDER BY t,id""", (added,))
    index = -1
    for t, number, kind, site, name in controls:
        while index + 1 < len(transitions) and transitions[index + 1]["at"] <= t:
            index += 1
        if index < 0:
            continue
        state = transitions[index]
        if state.get("until") is not None and t >= state["until"]:
            continue
        if ((name == "queue" and state["word"] == "pending")
                or (name == "pause" and site and state["site"] == site and state["word"] not in P.ENDED)):
            records.append(dict(at=int(t), id=number, source="switch", control=name, kind=kind, site=site))
    return sorted(records, key=lambda e: (e["at"], e["id"]))


def detail(db, key, queue, plan, row_for, *, full):
    nodes, linked = plan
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
        transitions = changes(db, k, added) if full and added is not None else None
        result.append(dict({f: row.get(f) for f in NODE_ROW}, key=k, own=n["own"], known=True, step=n["rule"],
                           title=row.get("stage_title") or stage_title(n["spec"]),
                           word=row.get("word") or "planned",
                           device=n["spec"].get("device"), origin=origin, actor=actor, deps=n["deps"],
                           changes=transitions))
        if full and n["own"]:
            result[-1]["schedule"] = schedule(db, k, added, transitions)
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

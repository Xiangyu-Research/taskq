"""Read-only projections of the Hub's submitted plans. No table expansion, live probes or dispatch."""
import json
from collections import Counter, defaultdict

import cfg
import frozen
import proto as P
import spec
import ws
from flow.graph import Graph
from flow.model import Flow, Instance


def labels():
    """Optional current display names only. Depend solely on the saved plan for identity and edges."""
    titles, steps = {}, {}
    try:
        for table in cfg.workflow().get("tables", []):
            for e in table.get("experiments", []):
                meta = e.get("meta") or {}
                title = " · ".join(x for x in (meta.get("exp"), meta.get("label")) if isinstance(x, str))
                if title:
                    titles[e["id"]] = title
                for st in e.get("after", []) + e.get("group_after", []):
                    if isinstance(st.get("label"), str):
                        steps[e["id"], st["name"]] = st["label"]
    except (ValueError, AttributeError, KeyError, TypeError, OSError):
        return {}, {}
    return titles, steps


def workspace_nodes(db):
    """Edges point to the last required step of each linked pipeline, then to the previous step."""
    if db is None:
        return
    for name, raw in db.execute("SELECT k,v FROM meta WHERE substr(k,1,?)=?", (len(frozen.WS_PREFIX), frozen.WS_PREFIX)):
        plan = frozen.unpack_plan(json.loads(raw))
        path = name[len(frozen.WS_PREFIX):]
        deps = [f"{p.lstrip('/')}{P.WS_SEP}{n}" for p, n in plan["needs"].items() if n]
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


class Catalog:
    """A task can be a future node, a queue row, or both. Keep observed-only dependencies out of totals."""
    def __init__(self, plan, db, queue, rows, stored):
        self.nodes = dict(plan.get("nodes", {}))
        self.external = set(plan.get("external", ()))
        self.queue = {r["key"]: r for r in queue}
        self.rows, self.stored = rows, stored
        self.origins = actors(db)
        self.titles, self.steps = labels()
        for k, node in workspace_nodes(db):
            queued = self.queue.get(k, {})
            old = (queued.get("spec") or {}).get("plan_id")
            if not old or old == node["spec"].get("plan_id"):
                self.nodes[k] = node
        for k, t in self.queue.items():
            # Older workspace entries may predate saved plans. Link only steps with recorded evidence.
            w = ws.of_task(t)
            if w and k not in self.nodes:
                path, i = ws.step_source(w["ws"], t["params"]["step"])
                prev = f"{path.lstrip('/')}{P.WS_SEP}{i - 1}"
                self.nodes[k] = dict(id=k, rule=w["name"] or f"Step {i}", scope="workspace", path=path,
                                     deps=[prev] if prev in self.queue else [], spec=t.get("spec"))
            self.nodes.setdefault(k, dict(id=k, rule=t.get("recipe"), spec=t.get("spec"), scope="single", exp=t.get("exp")))
        self.groups = defaultdict(list)
        self.group = {}
        for k, node in self.nodes.items():
            group = ("Workspace", node["path"]) if node.get("path") else (
                ("Experiment", node["exp"]) if node.get("exp") else
                ("Aggregate" if node["scope"] == "global" else "Standalone", k))
            self.groups[group].append(k)
            self.group[k] = group

    def word(self, k):
        if k in self.rows and (k in self.queue or self.rows[k]["word"] != "not_queued"):
            return self.rows[k]["word"]
        if k in self.stored:
            return "done"
        if k in self.external:
            return "observed"
        return "planned" if k in self.nodes else "unknown"

    def summary(self, group):
        keys = self.groups[group]
        active = [k for k in keys if k not in self.external]
        counts = Counter(map(self.word, active))
        running = [k for k in active if self.word(k) in ("running", "overdue")]
        owners = set()
        for k in active:
            kind, actor = self.origins.get((k, self.queue.get(k, {}).get("added")), (None, None))
            if kind == "submitted":
                owners.add(actor)
        added = [self.queue[k]["added"] for k in active if self.queue.get(k, {}).get("added")]
        title = self.titles.get(group[1]) if group[0] == "Experiment" else None
        if group[0] == "Workspace":
            title = ((self.nodes[keys[0]].get("spec") or {}).get("params") or {}).get("label")
        return dict(kind=group[0], name=group[1], title=title, key=(active or keys)[0],
                    total=len(active), counts=dict(counts), observers=len(keys) - len(active),
                    machines=sorted({self.rows[k]["where"] for k in running if self.rows[k].get("where")}),
                    current=list(dict.fromkeys(self.steps.get((group[1], self.nodes[k].get("rule")), self.nodes[k].get("rule")) for k in running)),
                    authors=sorted(owners), first=int(min(added)) if added else None, latest=int(max(added)) if added else None)

    def detail(self, key, db=None):
        group = self.group.get(key)
        if not group:
            return None
        graph = Graph(Flow({k: Instance(k, n["scope"], n.get("rule"), deps=n.get("deps", []))
                            for k, n in self.nodes.items()}))
        own = set(self.groups[group])
        linked = own.union(*(graph.users.get(k, ()) for k in own))
        linked.update(d for k in own for d in graph.inst[k].deps)
        order = [k for k in graph.order() if k in linked]
        order.extend(sorted(linked - self.nodes.keys()))
        result = []
        for k in order:
            n, row = self.nodes.get(k, {}), self.rows.get(k, {})
            sp = n.get("spec") or {}
            added = self.queue.get(k, {}).get("added")
            origin, actor = self.origins.get((k, added), (None, None))
            last_site = None
            if db and added and k in own and self.word(k) == "done":
                prior = db.execute("SELECT site FROM progress WHERE key=? AND t>=? AND site!=? AND state=? "
                                   "ORDER BY t DESC LIMIT 1", (k, added, cfg.mtab().hub(), P.S_CLAIMED)).fetchone()
                last_site = prior[0] if prior else None
            result.append(dict(key=k, own=k in own, known=k in self.nodes, scope=n.get("scope"), step=n.get("rule"),
                               title=self.steps.get((n.get("exp"), n.get("rule"))), last_site=last_site,
                               word=self.word(k), where=row.get("where"), frac=row.get("frac"), eta=row.get("eta"),
                               device=sp.get("device"), root=n.get("task"), external=k in self.external,
                               added=int(added) if added else None, origin=origin, actor=actor,
                               deps=graph.direct(k) if k in self.nodes else [], requires=n.get("deps", [])))
        return dict(self.summary(group), nodes=result)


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
    return dict(device=sp.get("device"), environments=environments, resources=sp.get("res"),
                outputs=node.get("outputs") or ([sp["out"]] if sp.get("out") else []),
                done=sp.get("done"), inputs=len(sp.get("inputs") or []), worker=(snapshot or {}).get("worker"),
                added=int(t["added"]) if t.get("added") else None,
                logs={name: [P.log_line(line) for line in lines] for name, lines in tails.items()},
                clipped=t.get("key") in (site.get("tail_clipped") or []))

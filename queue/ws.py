"""Pipeline identity, frozen workspace steps and sequential advancement.
Only rw mounts persist between steps. A returned success marker unlocks the next step.
"""
import hashlib
import os
import re

import frozen
import proto as P
import ws_files as W


def source(path):
    """Pipeline identity: a real directory for pipeline.toml, the real filename for any other TOML."""
    return os.path.dirname(path) if os.path.basename(path) == P.WS_FILE and not os.path.isdir(path) else path


def pipeline(path):
    return path if path.endswith(".toml") and not os.path.isdir(path) else os.path.join(path, P.WS_FILE)


def directory(path):
    return os.path.dirname(pipeline(path))


def step_id(path, step):
    """The step token travels with the copy in sent.json. Keep the original number for pipeline.toml."""
    name = os.path.basename(pipeline(path))
    return step if name == P.WS_FILE else f"{name}{P.WS_SEP}{step}"


def key_of(path, step):
    """Pipeline identity and step (from 1) -> task key."""
    return step_key(source(path), step)


def step_key(identity, step):
    """Build a key from an already frozen identity, including on a remote worker."""
    return f"{identity.lstrip('/')}{P.WS_SEP}{step}"


def parse_key(key):
    """Task key -> (pipeline identity, step), or None when it is not a workspace step's key."""
    path, sep, step = (key or "").rpartition(P.WS_SEP)
    if not sep or not path or not step.isdigit() or int(step) < 1:
        return None
    return "/" + path, int(step)


def done_rel(step):
    """The done marker of a step, relative to the workspace dir (and to its copy)."""
    return f"{P.WS_DONE}/{step}"


def complete(params):
    return W.complete(params["ws"], done_rel(params["step"]))


class WsError(ValueError):
    """A workspace that cannot be queued: the one-line reason."""


_BAD_PATH = re.compile(r"[\s\x00-\x1f\x7f*?\[{}]")


def store_data():
    """The store's data dir as the hub sees it (real path)."""
    import cfg
    M = cfg.mtab()
    return os.path.realpath(M.expand(M.data()))


def validate_identity(path, data=None):
    """Validate workspace identity without reading definitions or writing environment locks."""
    import spec as S
    path = source(path)
    root, f = directory(path), pipeline(path)
    if _BAD_PATH.search(path) or "|" in os.path.basename(f):
        raise WsError(f"{path!r}: no whitespace, control characters, *, ?, [ or braces in a workspace's path or | in its pipeline name")
    why = S.bad_key(key_of(path, 1))
    if why:
        raise WsError(f"{path} cannot be a task name: {why}")
    data = store_data() if data is None else data
    if root == data or os.path.dirname(root) == data:
        raise WsError(f"{root} is the store's data dir or directly in it: put the workspace at least one dir further down")


def plan_key(path):
    return frozen.WS_PREFIX + path


def saved(path, db=None):
    """One plan per absolute pipeline identity. No plan yet for a dependency that has never been submitted."""
    import db as D
    if db is None:
        import taskq
        store = taskq.ST()
        db = store.conn() if store.db and store.exists() else None
    with D.reader(db) as conn:
        return D.get_meta(conn, plan_key(path))


def version(plan):
    """All steps of one frozen plan share the same version."""
    return plan["steps"][0]["plan_id"]


def waits_of(path, read, expected_version=None):
    plan = read(path)
    if not plan:
        raise WsError(f"missing submitted plan for {path}")
    if expected_version and expected_version != version(plan):
        raise WsError(f"submitted plan changed for {path}")
    for dep, expected in plan["needs"].items():
        upstream = read(dep)
        if not upstream or not expected or version(upstream) != expected:
            raise WsError(f"missing or changed prerequisite {dep} for {path}")
        yield dep, len(upstream["steps"])


def left(d, n, tasks, relay, failed):
    """Done markers and removal of the final copy determine whether a prerequisite is satisfied."""
    k = len(done_steps(d, n))
    bad = sorted(t["key"] for t in tasks if t["key"] in failed or t.get("state") in (P.S_FAILED, P.S_BAD) or t.get("bad"))
    status = dict(path=d, done=k, total=n)
    if bad and k < n:
        return dict(code="failed_step", step=parse_key(bad[0])[1], key=bad[0], **status)
    if k < n:
        return dict(code="waiting" if tasks else "unqueued", **status)
    if any((parse_key(r) or ("",))[0] == d for r in relay):
        return dict(code="publishing", **status)
    return None


class MountIndex:
    """Only concurrent readers can share a Store source or a subtree of one."""
    def __init__(self):
        self.exact, self.below = {}, {}

    def add(self, owner, spec):
        for m in self.mounts(spec):
            source = m["source"]
            self.exact.setdefault(source, set()).add((owner, m["mode"]))
            for parent in W.parents(source.lstrip("/")):
                self.below.setdefault("/" + parent, set()).add((owner, m["mode"]))

    @staticmethod
    def mounts(sp):
        return ((sp.get("params") or {}).get("mounted") or {}).get("mounts", ())

    def conflicts(self, owner, spec):
        for m in self.mounts(spec):
            source = m["source"]
            uses = self.exact.get(source, set()) | self.below.get(source, set())
            for parent in W.parents(source.lstrip("/")):
                uses.update(self.exact.get("/" + parent, ()))
            for other, mode in uses:
                if owner != other and "rw" in (m["mode"], mode):
                    yield other, source


class Facts:
    """One pass's frozen workspace facts: the dirs and Store sources held by staged or claimed steps, plans and done markers, read
    once. waits(key) is why a step cannot go whatever else this pass decides; exclusive() hands out this pass's new ownership.
    tasks: the hub queue's tasks; relay: keys with a relay record; failed: keys failed on an executor."""

    def __init__(self, tasks, relay, failed=()):
        from functools import cache
        self.read, self.relay, self.failed = cache(saved), relay, set(failed)
        self.by, self.memo, self.frozen = {}, {}, {}
        self.versions = {t["key"]: (t.get("spec") or {}).get("plan_id") for t in tasks}
        self.specs = {t["key"]: t.get("spec") or t for t in tasks}
        # Removing an old done marker can make two steps runnable. Only one copy may own sent.json.
        self.active = staged_dirs(relay)
        for t in tasks:
            x = parse_key(t["key"])
            if x:
                self.by.setdefault(x[0], []).append(t)
                if t.get("state") in (P.S_CLAIMED, P.S_BUSY) and t.get("recipe") == P.WS_RECIPE:
                    self.active.setdefault(directory(x[0]), t["key"])
        self.sources = MountIndex()
        for key in self.active.values():
            if key in self.specs:
                self.sources.add(key, self.specs[key])
            elif (plan := self.read(parse_key(key)[0])):
                self.sources.add(key, plan["steps"][0])

    def spec(self, key):
        return self.specs.get(key) or (self.read(parse_key(key)[0]) or {}).get("steps", [{}])[0]

    def waits(self, key):
        if key not in self.frozen:
            self.frozen[key] = self._waits(key)
        return self.frozen[key]

    def _waits(self, key):
        path = parse_key(key)[0]
        root = directory(path)
        if root in self.active and self.active[root] != key:
            return dict(code="workspace", owner=self.active[root], path=root)
        try:
            why = []
            for d, n in waits_of(path, self.read, self.versions.get(key)):
                if (d, n) not in self.memo:
                    self.memo[d, n] = left(d, n, self.by.get(d, []), self.relay, self.failed)
                if self.memo[d, n]:
                    why.append(self.memo[d, n])
            if why:
                return dict(code="dependencies", items=why)
            if conflict := next(self.sources.conflicts(key, self.spec(key)), None):
                return dict(code="mount", owner=conflict[0], path=conflict[1])
        except (OSError, WsError, KeyError, TypeError, IndexError, AttributeError) as e:
            return dict(code="held", detail=str(e))
        return None

    def exclusive(self):
        return Exclusive(self)


class Exclusive:
    """Workspace dirs and Store sources granted in one decision order, on top of a pass's Facts."""

    def __init__(self, facts):
        self.facts, self.dirs, self.sources = facts, {}, MountIndex()

    def conflict(self, key):
        root = directory(parse_key(key)[0])
        if self.dirs.get(root, key) != key:
            return dict(code="workspace", owner=self.dirs[root], path=root)
        if conflict := next(self.sources.conflicts(key, self.facts.spec(key)), None):
            return dict(code="mount", owner=conflict[0], path=conflict[1])
        return None

    def grant(self, key):
        self.dirs.setdefault(directory(parse_key(key)[0]), key)
        self.sources.add(key, self.facts.spec(key))


def wait_reasons(keys, tasks, relay, failed=()):
    """Workspace steps (task keys) -> {key: why it is not sent}, ownership granted in the order given (Facts)."""
    facts = Facts(tasks, relay, failed)
    granted, out = facts.exclusive(), {}
    for key in keys:
        if why := facts.waits(key) or granted.conflict(key):
            out[key] = why
        else:
            granted.grant(key)
    return out


def mounted_copy(key):
    return f"{P.WS_COPIES}/{hashlib.sha256(key.encode()).hexdigest()}"


def done_steps(path, n):
    """Steps (from 1) whose done marker is in the workspace dir."""
    root = directory(path)
    return [i for i in range(1, n + 1) if W.complete(root, done_rel(step_id(path, i)))]


def step_source(root, token):
    """Reverse step_id using just the directory and the persisted token, even if the file has moved."""
    name, sep, i = str(token).rpartition(P.WS_SEP)
    if sep and (not name.endswith(".toml") or "/" in name) or not i.isdecimal() or int(i) <= 0:
        raise ValueError("invalid workspace step")
    return os.path.join(root, name) if name else root, int(i)


def busy(tasks, root):
    """Recheck under the hub queue lock, so concurrent submissions cannot write the same workspace."""
    for t in tasks:
        p = t.get("params") or {}
        if t.get("recipe") == P.WS_RECIPE and p.get("ws") == root and not complete(p):
            return t["key"]
    return None


def of_task(t):
    """A hub queue task -> dict(ws, step, n, label, name) when it is a workspace step, else None."""
    p = (t or {}).get("params") or {}
    if (t or {}).get("recipe") != P.WS_RECIPE or not p.get("ws"):
        return None
    try:
        _, i = step_source(p["ws"], p["step"])
        n = int(p["n"])
    except (KeyError, TypeError, ValueError):
        return None
    return dict(ws=p["ws"], step=i, n=n, label=p.get("label") or os.path.basename(p["ws"]), name=p.get("name"))


def title(t):
    """A workspace step task -> "<label>, step i/n[ (name)]" for people; None for any other task."""
    x = of_task(t)
    return f"{x['label']}, step {x['step']}/{x['n']}" + (f" ({x['name']})" if x["name"] else "") if x else None


def describe(nice, spec):
    """Render the same frozen step for submission and automatic advancement."""
    import spec as S
    w = of_task(spec)
    env = ",".join(S.envs_of(spec))
    bits = [f"step {w['step']}/{w['n']}" + (f" ({w['name']})" if w["name"] else ""), spec["device"],
            f"env {env}" if env else "no env"]
    if spec.get("res"):
        bits.append("res " + ",".join(f"{n}={v}" for n, v in spec["res"].items()))
    return f"{spec['key']} (nice {nice}): {', '.join(bits)}; " + spec["cmd"]


def relay_keys(placements=None):
    if placements is None:
        import relay_store as ST
        placements = ST.load_state("keys")
    return {key for site in (placements.get("keys") or {}).values() for key in site}


def blocking_keys(tasks, jobs, placements, sites=None, now=None):
    """A workspace is not reusable until its copy is gone and publication is confirmed: every placed key, and every Hub-done
    assignment without a placement that the executor reports (sites: hubstate.view_sites, read only when needed) do not clear."""
    import relay_store as ST
    placed = relay_keys(placements)
    missing = [t for t in tasks if t["key"] not in placed]
    return placed | ST.pending_publications(missing, jobs, placements=placements, sites=sites, now=now)


def staged_dirs(keys):
    return {directory(x[0]): key for key in keys if (x := parse_key(key))}


def next_spec(t):
    """Get the successor of a completed workspace task without consulting the submitted files."""
    path, i = parse_key(t["key"])
    root = t["params"]["ws"]
    marker = done_rel(t["params"]["step"])
    if not complete(t["params"]):
        raise WsError(f"{marker} is not in the workspace")
    plan = saved(path)
    if not plan or i >= len(plan["steps"]):
        raise WsError(f"missing submitted plan for {path} step {i + 1}: restore its saved pipeline from backup")
    import spec as S
    try:
        sp = S.from_sent(plan["steps"][i])
    except S.SpecError as e:
        raise WsError(f"invalid submitted step {i + 1}: {e}") from None
    version = (t.get("spec") or {}).get("plan_id")
    if (not version or version != sp.get("plan_id") or sp["key"] != key_of(path, i + 1)
            or sp["ws"] != root or sp["params"]["n"] != len(plan["steps"]) or t["params"]["n"] != len(plan["steps"])):
        raise WsError(f"submitted plan changed for {path}, refusing to mix versions")
    list(waits_of(path, saved))
    return sp

#!/usr/bin/env python3
"""How tasks are sent to executors (choose, Site); queue/relay.py calls this each pass. How many workers to start is each executor
type's plan (sites/executors.py), given the type-neutral demand computed here. The rules are described in queue/README.md.
Step preferences are frozen at submission. Available workers and job limits come from the current machine table.
"""
from functools import cache, lru_cache
import os
import sys
from typing import NamedTuple

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto  # noqa: E402
from reasons import text  # noqa: E402
from budget import out_gb  # noqa: E402
from proto import UNCLAIMED  # noqa: E402
cfg.use_config()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "sites"))
import envs as EV  # noqa: E402
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
from spec import kind_of  # noqa: E402


class Why(NamedTuple):
    """Why an executor did not take a task: kind for policy, structured facts for display."""
    kind: str
    reason: dict

    def __str__(self):
        return text(self.reason)


def worker_fit(w, sp, capacity=None):
    """Only reject known shortfalls in the resources available per slot. capacity: what this worker is proven to offer
    (refill.capacity: mem, gpu_mem; unproven: the items its workers keep refusing as not proven, unproven_stalls), {} or None when
    nothing is. An item the hub proves itself stays proven."""
    cap, res = capacity or {}, sp.get("res") or {}
    slots = w["slots"]
    measured = C.slot_memory_mb(cap.get("mem"), slots)
    mem = [m for m in (C.slot_memory_mb(C.memory_mb(w.get("mem")) or None, slots), measured) if m is not None]
    short, _ = S.compare(res, min(mem, default=None), cap.get("gpu_mem"))
    if unknown := set(cap.get("unproven") or ()):
        need = dict(mem=C.memory_mb(res.get("mem")), gpu_mem=res.get("gpu_mem"))
        short += [(k, need[k], None) for k in S.compare(res, measured, cap.get("gpu_mem"))[1]
                  if k in unknown and k not in {x[0] for x in short}]
    return not short, short


def env_short(name, sp, base_of=None):
    """The static environment comparison: why executor name cannot provide sp's environments, or None."""
    have = M.machine(name).get("envs") or {}
    for env in S.envs_of(sp):
        if proto.is_ws_env(env):
            base = (base_of or EV.base_of)(env)
            if base and not M.is_spec(have.get(base)):
                return Why("env", dict(code="managed_base", env=env, base=base))
        elif env not in have:
            return Why("env", dict(code="env_absent", env=env))
    return None


def eligible(name, sp, *, base_of=None, capacity=None):
    """Return matching worker names, or the first static reason the executor cannot take this spec."""
    if name not in M.MACHINES:
        return [], Why("worker", dict(code="unknown_site"))
    kind = kind_of(sp)
    if not kind:
        return [], Why("worker", dict(code="no_device"))
    fits, short = [], {}
    for w in M.workers(name, kind):
        ok, why = worker_fit(w, sp, (capacity or {}).get(w["name"]))
        if ok:
            fits.append(w["name"])
        else:
            short[w["name"]] = why
    if not fits:
        return [], Why("worker", dict(code="limits", workers=short) if short else dict(code="no_worker", device=kind))
    if why := env_short(name, sp, base_of):
        return [], why
    return fits, None


def capacity(name, rs):
    """{worker name: what this pass proves it offers}: the hardware its executor type proves from the report (sites/executors.py
    capacity), and the items its workers keep refusing as unproven (unproven_stalls). The one input of worker_fit."""
    import executors as EX
    if rs is None:
        return {}
    read = getattr(EX.of(name), "capacity", None)
    out = {w: dict(c) for w, c in (read(name, rs) if read else {}).items()}
    for w, items in unproven_stalls(name, rs).items():
        out.setdefault(w, {})["unproven"] = tuple(sorted(items))
    return out


def static_options(sp, memo=None, *, base_of=None, capacity=None):
    """Matching workers and rejection reasons in machine order. capacity: {executor: {worker: proven hardware}} of this pass.
    Cache only within this pass."""
    capacity = capacity or {}
    if memo is not None:
        key = (kind_of(sp), tuple(S.envs_of(sp)), tuple(sorted((sp.get("res") or {}).items())),
               tuple(sorted((n, tuple(sorted((w, tuple(sorted(c.items()))) for w, c in v.items()))) for n, v in capacity.items() if v)))
        if key in memo:
            return memo[key]
    workers, rejected = {}, {}
    if base_of is None:
        base_of = cache(EV.base_of)
    for name in M.executors():
        fits, why = eligible(name, sp, base_of=base_of, capacity=capacity.get(name))
        if why:
            rejected[name] = why
        else:
            workers[name] = fits
    if memo is not None:
        memo[key] = workers, rejected
    return workers, rejected


def store_progress(s, key):
    """Whether the Store holds results or progress of this task (results returned by a partial return or a fetch): True, False,
    or None when the Store observation of this pass cannot say."""
    if not s.get("src") or s.get("collect"):
        return None
    found = False
    for d in s["src"].values():
        if not isinstance(d.get("tasks"), dict) or key in (d.get("stuck") or []) or key in (d.get("errors") or {}):
            return None
        found = found or site_progress((d.get("tasks") or {}).get(key))
    return found


def progress(s, key):
    """Reason a free task cannot be sent now because of what the Store holds, or None. Progress on the Store travels with the
    task to whichever executor it is sent to (staging sends the writable outputs), so it only ranks the task; results already
    complete there, or a Store that cannot be read this pass, keep it back."""
    found = store_progress(s, key)
    if found is None:
        return dict(code="store_unknown")
    if found:
        for d in s["src"].values():
            if ((d.get("tasks") or {}).get(key) or {}).get("final"):
                return dict(code="store_done")
    return None


def site_progress(f):
    """One task's state on an executor (relay.site_view / status.json tasks[key]) -> whether it has progress: done,
    finished epochs, or that side says it ran (ran: ran, released, did not fail,
    taskq.has_progress)."""
    return bool(f) and bool(f.get("final") or f.get("ran")
                            or S.epochs_done(f) > 0)


def holders(fresh, stored):
    """Half-done tasks on each executor -> {key: [executors]}: per-executor task views {executor: {key: site_view item}}
    read this pass (fresh), and what relay read at the last pass for the rest (stored: hubstate.site_records(); a stored
    record that cannot be decoded stops the judgment unless fresh replaces it). A paused executor's stored report still
    counts until its tasks are back; machines no longer executors do not count (their tasks are opened up to others to start over)."""
    records, errors = stored
    if bad := sorted(set(errors) - fresh.keys()):
        raise ValueError(f"stored executor records cannot be read: {', '.join(bad)}")
    views = {n: (d or {}).get("tasks") or {} for n, d in records.items()}
    views.update(fresh)
    out = {}
    for name, tasks in views.items():
        if M.is_exec(name):
            for key, f in (tasks or {}).items():
                if site_progress(f):
                    out.setdefault(key, []).append(name)
    return out


def priority(t, held):
    return proto.rank(t["nice"], t["key"] in held, t["order"])


class Ready:
    """One executor's ready slots of one device kind this pass: the limit and who holds each slot, in classes that do not
    overlap. waiting: confirmed copies the executor can hand out; inbound: copies whose transfer is running; protected:
    assignments whose copy is not confirmed yet (never sent, still to verify, or in conflict); reserved: free slots kept for
    tasks back at the Hub on a directed move to this executor; chosen: selected this pass.
    retractable copies (waiting ones, and inbound ones marked transfer) can be withdrawn, lowest rank first: the excess of waiting
    copies over a lowered limit, and one for each strictly more urgent task that finds the slots full (displace). A withdrawn
    copy keeps its slot until the withdrawal is confirmed. promised: copies a directed move out of another executor counts on
    (promise); each is offered to one source only and stays until that task is back at the Hub and displaces it."""

    def __init__(self, device, limit, waiting=(), inbound=(), protected=(), retractable=()):
        self.device, self.limit = device, limit
        self.waiting, self.inbound, self.protected, self.chosen = list(waiting), list(inbound), list(protected), []
        self.reserved, self.promised = [], []
        over = max(0, self.used - limit)
        ranked = sorted(retractable, key=lambda x: proto.rank(x["nice"], x["hold"], x["order"]), reverse=True)
        self.excess = [x for x in ranked if not x.get("transfer")][:over]
        self.pool = [x for x in ranked if x not in self.excess]

    @property
    def used(self):
        return len(self.waiting) + len(self.inbound) + len(self.protected) + len(self.reserved) + len(self.chosen)

    @property
    def free(self):
        return max(0, self.limit - self.used)

    def reserve(self, key):
        if self.free:
            self.reserved.append(key)

    def release(self, key):
        if key in self.reserved:
            self.reserved.remove(key)

    def victim(self, nice):
        """The copy a task of this nice would displace: the lowest-ranked retractable one, only when strictly less urgent."""
        return self.pool[0] if self.pool and self.pool[0]["nice"] > nice else None

    def room(self, nice):
        """A task of this nice gets a slot here: one is free, or it would displace a copy (victim)."""
        return bool(self.free) or self.victim(nice) is not None

    def displace(self, victim, by):
        self.pool.remove(victim)
        self.excess.append(dict(victim, by=by))

    def promise(self, victim, by):
        self.pool.remove(victim)
        self.promised.append(dict(victim, by=by))

    def full(self):
        return Why("full", dict(code="full", device=self.device, occupied=self.used, limit=self.limit,
                                yields=self.pool[0]["nice"] if self.pool else None))


class Site:
    """Live observations and remaining capacity for one executor in one pass. slots: {device kind: Ready}; cached: input paths
    already on the executor; writers: copies on this disk whose concurrent writes cannot be ruled out (budget.Disk); accepts: the
    add request features its bundle reports (proto.ADD_FEATURES)."""

    def __init__(self, name, slots, cached=(), envs=(), root=(None, 0.0), keep=0, refused=None, busy=False, drained=None,
                 ws=None, reserved=0, writers=(), refusing=None, accepts=(), capacity=None):
        self.name, self.slots, self.cached, self.envs, self.refusing = name, slots, set(cached), set(envs), refusing
        self.capacity = capacity or {}
        self.accepts = set(accepts)
        self.root, self.keep, self.busy, self.reserved, self.writers = root, keep, busy, reserved, list(writers)
        self.refused = refused or {}
        self.drained, self.ws = drained or {}, ws or {}
        self.held = set()

    def env_wait(self, missing, base_of):
        """Build missing workspace environments only on a site with their managed bases ready."""
        ES = proto.ENV_STATE
        todo = []
        for env in sorted(missing):
            if not proto.is_ws_env(env):
                return Why("env", dict(code="env_not_ready", env=env))
            state = self.ws.get(env, ES["unobserved"])
            if state in (ES["failed"], ES["nospace"]):
                return Why("envfail", dict(code="env_failed", env=env, state=state))
            if state == ES["building"]:
                continue
            if state not in (ES["missing"], ES["stopped"], ES["changed"]):
                return Why("env", dict(code="env_state", env=env, state=state))
            base = base_of(env)
            if base and base not in self.envs:
                return Why("env", dict(code="base_not_ready", env=env, base=base))
            todo.append(env)
        why = dict(code="env_start" if todo else "env_building", envs=sorted(missing))
        return dict(op="envbuild", site=self.name, envs=todo, why=why)

    def trial(self, task, workers, missing, disk, inventory, base_of, *, candidate=None, displace=False):
        """Read-only: why task cannot go here, or the offer (victim: the copy it would displace when the slots are full and
        displace is set, the disk quote, a build to request) that commit carries out."""
        sp = task["spec"]
        kind = kind_of(sp)
        if not kind:
            return Why("worker", dict(code="no_device"))
        if kind not in self.slots:
            return Why("worker", dict(code="no_worker", device=kind))
        if self.refusing:
            return Why("refusing", self.refusing)
        if all(w in self.drained for w in workers):
            return Why("drained", dict(code="drained", device=kind, detail=self.drained[workers[0]]))
        if reason := self.refused.get(task["key"]):
            return Why("block", reason)
        build = self.env_wait(missing, base_of) if missing else None
        if isinstance(build, Why):
            return build
        slots = self.slots[kind]
        if not (slots.free or displace and slots.room(task["nice"])):
            return slots.full()
        victim = None if slots.free else slots.victim(task["nice"])
        sends = candidate.inputs if candidate is not None else "new"
        quote = None
        if sends and task["key"] not in self.held:
            if why := disk.blocked(task["key"], *([victim["key"]] if victim else [])):
                return Why("disk", why)
            files = inventory()
            if isinstance(files, Why):
                return files
            private, shared = files
            quote = disk.quote(private if sends in ("new", "all") else 0, shared, self.cached, out_gb(sp) if sends == "new" else 0)
            if quote.reason:
                return Why(*quote.reason)
        return victim, quote, build

    def hold(self, task, offer, disk):
        """Keep this executor's place for a directed move until its task is taken here: its disk quote, charged once a pass (held:
        its own trial then charges nothing), and the copy it was promised (Ready.promise), or else a free ready slot."""
        victim, quote, _ = offer
        slots = self.slots[kind_of(task["spec"])]
        if quote is not None:
            disk.reserve(quote, self.cached)
            self.held.add(task["key"])
        if victim is not None:
            slots.promise(victim, task["key"])
        else:
            slots.reserve(task["key"])

    def commit(self, task, offer, disk, *, candidate=None):
        """Carry out a trial's offer: request its build, or charge the disk what this choice adds (a new task its inputs and
        outputs, an existing copy only the inputs it still has to send) and then withdraw its victim and wait for that slot, or
        take one ready slot."""
        victim, quote, build = offer
        slots = self.slots[kind_of(task["spec"])]
        if build:
            return build
        if quote is not None:
            disk.reserve(quote, self.cached)
        if victim is not None:
            slots.displace(victim, task["key"])
            return Why("displacing", dict(code="displacing", key=victim["key"], site=self.name, device=slots.device))
        slots.chosen.append(task["key"])
        if candidate is not None:
            return dict(op="admit", site=self.name, action=candidate)
        return dict(op="take", site=self.name)


def wait(kind, why=None, reasons=(), **details):
    by_site = [(n, r.reason) for n, r in reasons]
    return dict(op="envbuild" if kind == "envbuild" else "wait", kind=kind, why=why, by_site=by_site, **details)


def failures(reasons):
    kinds = {r.kind for _, r in reasons}
    return wait(kinds.pop() if len(kinds) == 1 else "mixed", reasons=reasons)


def targets(task, workers, rejected, *, origin=None, move=None, held=()):
    """The one filter order shared by dispatch, move checks, stranded handling and forecasts: an existing copy stays at its
    origin, a move goes to its target, progress keeps a task on the executors holding it, then executors that skipped it drop
    out. workers, rejected: static_options. → (allowed executors in machine order, None) or ([], the wait decision naming
    every excluded executor)."""
    sp = task["spec"]
    opts = list(workers)
    if origin is not None:
        if origin not in workers:
            return [], failures([(origin, rejected.get(origin) or Why("place", dict(code="unknown_site")))])
        opts = [origin]
    elif move:
        target = move["to"]
        if target not in workers:
            reason = rejected.get(target) or Why("place", dict(code="unknown_site"))
            return [], wait(reason.kind, dict(code="moved", site=target), [(target, reason)])
        opts = [target]
    if held:
        opts = [n for n in opts if n in held]
        if not opts:
            return [], wait("progress", dict(code="progress", sites=list(held)), [(n, rejected[n]) for n in held if n in rejected])
    if not opts:
        reasons = [(n, r) for n, r in rejected.items() if r.kind != "place"]
        if not reasons:
            return [], wait("place", dict(code="no_match", device=kind_of(sp)))
        return [], failures(reasons)
    skipped = task.get("skipped_by") or ()
    allowed = [n for n in opts if n not in skipped]
    if not allowed:
        why = Why("skipped", dict(code="skipped"))
        return [], wait("skipped", dict(code="all_skipped", sites=opts), [(n, why) for n in opts])
    return allowed, None


ROOM = {"full", "displacing", "envbuild", "unavailable"}


def inventory(sp, inputs=None):
    """A task's input inventory for Site.trial, read once when first needed: (private bytes, shared paths), or the Why."""
    import mounted
    import ws

    @cache
    def read():
        if not sp.get("plan_id"):
            return 0, {}
        try:
            return mounted.export(sp, ws.store_data(), inputs=inputs or mounted.readonly, measure=True)
        except (OSError, ValueError) as e:
            return Why("input", dict(code="inventory", detail=str(e)))
    return read


def choose(tasks, sites, held=None, only=None, *, candidates=None, routes=None, base_of=None, movers=None, starts=None,
           exclusive=None, disks=None, inputs=None):
    """One decision per participant, in the order given (the caller sorts once by priority): new tasks take, existing copies
    (candidates: {key: relay_flow.Candidate}) are admitted at their origin with their own action. The caller excludes
    restarted copies from held. routes, base_of: the pass's static_options memo and env base lookup.
    movers: {key: dict(frm, ahead, free, progress, entry)}, copies that cannot start soon where they are (frm; ahead: the
    keys of copies there claimed before it; free: worker slots there that fit it; entry: its retractable Ready entry, None for a
    claim never sent): each takes a slot on another executor that can start it sooner (directed move, op "direct"; on a full one
    it is promised one less urgent copy there (Ready.promise; relay.reserve_pinned renews it each pass until the task is back),
    no other source or candidate gets that copy, and it displaces it only once it is back at the Hub and placed there), and a copy
    that has none gets no decision (a never-sent one is then placed like any candidate). starts(name, task, progress) -> (free worker slots there that fit it and
    no task already bound there this pass takes, copies and bound tasks there that start before it if it arrived first in that queue). disks, inputs: the pass's budget.disks and input cache, shared with relay.reserve_pinned. exclusive: the pass's ws.Exclusive; a workspace step free at the Hub
    gets its dir and Store sources when placed or waiting for room on an executor (ROOM), and one that conflicts waits."""
    import budget
    import mounted
    held, only, candidates, movers = held or {}, only or {}, candidates or {}, movers or {}
    moved = set()
    disks = budget.disks(sites.values()) if disks is None else disks
    # Only immutable input scans and configuration are shared across tasks.
    inputs = inputs or lru_cache(maxsize=32)(mounted.readonly)
    base_of = base_of or cache(EV.base_of)
    routes = {} if routes is None else routes
    proven = {n: site.capacity for n, site in sites.items()}

    def inventory_of(sp):
        return inventory(sp, inputs)

    def direct(task, mover):
        sp, frm, entry = task["spec"], mover["frm"], mover.get("entry")
        kind, envs = kind_of(sp), set(S.envs_of(sp))
        here = sites[frm].slots.get(kind)
        if entry is not None and (here is None or entry not in here.pool):
            return None
        behind = len(mover["ahead"] - moved)
        if mover["free"] > behind:
            return None
        workers, rejected = static_options(sp, routes, base_of=base_of, capacity=proven)
        allowed, _ = targets(task, {n: w for n, w in workers.items() if n != frm}, rejected)
        better = []
        for n in allowed:
            if n in sites and kind in sites[n].slots and not envs - sites[n].envs and "first" in sites[n].accepts:
                free, ahead = starts(n, task, mover["progress"])
                if free > ahead or ahead == 0 and behind > 0:
                    better.append((free <= ahead, n))
        inventory = inventory_of(sp)
        for later, n in sorted(better, key=lambda x: x[0]):
            site = sites[n]
            offer = site.trial(task, workers[n], set(), disks[site.root[0]], inventory, base_of, displace=True)
            if isinstance(offer, Why):
                continue
            if offer[0] is not None:
                site.hold(task, offer, disks[site.root[0]])
            else:
                site.commit(task, offer, disks[site.root[0]])
            if entry is not None:
                here.pool.remove(entry)
            moved.add(task["key"])
            return dict(op="direct", site=n, frm=frm, targets=[n], **({"victim": offer[0]["key"]} if offer[0] is not None else {}),
                        why=dict(code="direct_first" if later else "direct_idle", frm=frm, site=n, device=kind))
        return None

    def one(task):
        key = task["key"]
        mover = movers.get(key)
        if mover is None:
            return place(task)
        return direct(task, mover) or (place(task) if key in candidates else None)

    def unreserve(task):
        for site in sites.values():
            if (r := site.slots.get(kind_of(task["spec"]))) is not None:
                r.release(task["key"])

    def place(task):
        key, sp = task["key"], task["spec"]
        unreserve(task)
        candidate = candidates.get(key)
        workers, rejected = static_options(sp, routes, base_of=base_of, capacity=proven)
        allowed, decision = targets(task, workers, rejected, origin=candidate.site if candidate is not None else None,
                                    move=only.get(key), held=held.get(key, ()))
        if decision is not None:
            return dict(decision, targets=[])
        return dict(fit(task, allowed, workers, candidate), targets=allowed)

    def fit(task, allowed, workers, candidate):
        sp = task["spec"]
        inventory = inventory_of(sp)

        # Stable ties use machine order.
        kind, envs = kind_of(sp), set(S.envs_of(sp))
        missing = {n: envs - sites[n].envs for n in allowed if n in sites}
        reasons = []

        def preference(n):
            slots = sites[n].slots.get(kind)
            return bool(missing[n]), not (slots and slots.free)

        def attempt(n, displace=False):
            site = sites[n]
            offer = site.trial(task, workers[n], missing[n], disks[site.root[0]], inventory, base_of, candidate=candidate,
                               displace=displace)
            return offer if isinstance(offer, Why) else site.commit(task, offer, disks[site.root[0]], candidate=candidate)

        for n in sorted(missing, key=preference):
            result = attempt(n)
            if isinstance(result, Why):
                reasons.append((n, result))
                continue
            if result["op"] == "envbuild":
                reasons.append((n, Why("envbuild", result["why"])))
                return wait("envbuild", reasons=reasons, site=n, envs=result["envs"])
            return result
        room.add(task["key"])
        for i, (n, why) in enumerate(reasons):
            if why.kind == "full":
                result = attempt(n, displace=True)
                if isinstance(result, Why) and result.kind == "displacing":
                    reasons[i] = (n, result)
                    return wait("displacing", result.reason, reasons)
        # An offline candidate can still take the task later. Never infer a permanent disk shortage from a partial view.
        reasons.extend((n, Why("unavailable", dict(code="unavailable"))) for n in allowed if n not in sites)
        if not any(r.kind in ROOM for _, r in reasons):
            room.discard(task["key"])
        return failures(reasons)

    decisions, room = {}, set()
    for task in tasks:
        key = task["key"]
        try:
            guarded = exclusive is not None and task.get("recipe") == proto.WS_RECIPE and key not in candidates and key not in movers
            if guarded and (why := exclusive.conflict(key)):
                unreserve(task)
                decisions[key] = dict(op="wait", kind="workspace", why=why)
                continue
            if (decision := one(task)) is not None:
                decisions[key] = decision
                if guarded and (decision["op"] in ("take", "envbuild") or key in room):
                    exclusive.grant(key)
        except Exception as e:  # noqa: BLE001  a bad spec must not stop the rest of the queue
            decisions[task["key"]] = dict(op="error", why=dict(code="error", detail=f"{type(e).__name__}: {e}"[:300]))
    return decisions


# ---------------- worker demand ----------------
def claim_refusal(rs):
    """Why an executor's own queue cannot hand out work now (its report), or None."""
    tq = (rs or {}).get("taskq") or {}
    if tq.get("unreadable_rows"):
        return dict(code="unreadable_rows", rows=tq["unreadable_rows"])
    if tq.get("paused"):
        return dict(code="claims_refused")
    return None


def closures(name, drains, *, windows=True):
    """{worker name: [the drains in force on it or its machine]} for each worker one stops claiming new work (drains:
    switches.Controls.drains, a pause's hard drain included); windows=False leaves out a window's own drain."""
    out = {}
    for w in M.workers(name):
        rows = [d for d in (drains.get(f"{name}/{w['name']}"), drains.get(name)) if d and (windows or d.get("by") != proto.WINDOW_BY)]
        if rows:
            out[w["name"]] = rows
    return out


def worker_drains(name, drains):
    """Worker name → why it claims no new work, from the strictest drain on it (closures)."""
    import switches
    return {w: switches.why(proto.strictest_drain(rows)) for w, rows in closures(name, drains).items()}


def openings(name, drains, now, *, windows=True):
    """{worker name: when it may claim new work again as far as controls go}: now when nothing stops it, else the latest end of
    the drains on it, None when one has no end; a pause's drain has none, so a pause never opens by the clock."""
    shut = closures(name, drains, windows=windows)
    return {w["name"]: max((d.get("until") for d in shut.get(w["name"], ())), default=now)
            if all(d.get("until") for d in shut.get(w["name"], ())) else None for w in M.workers(name)}


def blocked(name, workers, drains):
    """The strictest drain on each of workers (names) when a drain or pause stops every one of them (closures), else []; with no
    workers, the machine's own drain."""
    if not workers:
        return [d] if (d := drains.get(name)) else []
    shut = closures(name, drains)
    return [proto.strictest_drain(shut[w]) for w in workers] if all(w in shut for w in workers) else []


def holder(t):
    """The worker id a queue row ties up a slot of: a claimed or busy row, or a finished one its worker still holds (worker_held)."""
    if isinstance(t, dict) and t.get("worker") and (t.get("state") in (proto.S_CLAIMED, proto.S_BUSY) or t.get("worker_held")):
        return str(t["worker"])
    return None


def held_slots(rows):
    """{worker id: slots its queue rows tie up} (holder)."""
    import collections
    return collections.Counter(h for t in rows if (h := holder(t)))


def free_slots(name, jobs, rows, open_now):
    """{worker name: [allocation end per task slot free now]}: each job of jobs (the executor type's worker_jobs) less the slots
    rows tie up (held_slots), on the workers named in open_now."""
    held = held_slots(rows)
    return {w["name"]: [end for job, end in jobs[w["name"]] for _ in range(max(0, w["slots"] - held[str(job)]))]
            if w["name"] in open_now else [] for w in M.workers(name) if w["name"] in jobs}


def idle(name, rs, drains, now):
    """free_slots of the pass: rs's worker jobs and queue rows, on the workers nothing stops from claiming now (openings); None
    when the jobs, the queue or its claims cannot be read."""
    import executors as EX
    jobs, rows = EX.of(name).worker_jobs(name, rs), (rs.get("taskq") or {}).get("tasks")
    if jobs is None or rows is None or claim_refusal(rs):
        return None
    return free_slots(name, jobs, rows, {w for w, at in openings(name, drains, now).items() if at is not None and at <= now})


def reports(name, rs):
    """{worker name: its workers' current usage reports}: at most proto.WORKER_USAGE_FRESH older than the executor's clock, with
    their claim scan's result known (consume.Worker note_refused); a stale or unscanned report proves nothing. A report goes to
    the template its job runs as the hub reads it (worker_jobs); a job the hub has not read (its report is newer than the job
    listing, or the listing failed) can only go to every template of its device."""
    import executors as EX
    at, ws, out = (rs or {}).get("now"), M.workers(name), {}
    if type(at) not in (float, int):
        return out
    jobs = EX.of(name).worker_jobs(name, rs) or {}
    runs = {str(job): w for w, js in jobs.items() for job, _ in js}
    for r in rs.get("worker_usage") or ():
        if not isinstance(r, dict) or not isinstance(r.get("refused"), dict) or type(r.get("sampled")) not in (int, float) \
                or type(r.get("scanned")) not in (int, float) or not at - proto.WORKER_USAGE_FRESH <= r["scanned"] <= r["sampled"] <= at:
            continue
        job = r.get("worker")
        if not isinstance(job, str) or not job.strip() or job not in runs and "gpus" not in r and not any(w["id"] == job for w in ws):
            continue
        for w in [runs[job]] if job in runs else [w["name"] for w in ws if w["id"] == job] \
                or [w["name"] for w in ws if w["kind"] == ("gpu" if r.get("gpus") else "cpu")]:
            out.setdefault(w, []).append(r)
    return out


def unproven_stalls(name, rs):
    """{worker name: items}: whose workers keep refusing tasks as unproven, a current report (reports) whose latest claim scan,
    itself no older than proto.WORKER_USAGE_FRESH and at least one report interval after the worker last ran out of tasks,
    refused most as unproven. items: what that report leaves unproven (mem without mem_limit, gpu_mem without gpu_total)."""
    at, out = (rs or {}).get("now"), {}
    for w, rows in reports(name, rs).items():
        for r in rows:
            since, scanned = r.get("idle_since"), r.get("scanned")
            if r["refused"].get("code") == "unproven" and type(since) in (int, float) and type(scanned) in (int, float) \
                    and scanned >= at - proto.WORKER_USAGE_FRESH and scanned - since >= proto.WORKER_USAGE_EVERY:
                out.setdefault(w, set()).update(k for k, v in (("mem", r.get("mem_limit")), ("gpu_mem", r.get("gpu_total")))
                                                if not (type(v) is int and v > 0))
    return {w: items for w, items in out.items() if items}


class Demand(NamedTuple):
    """The one match between an executor's authorized queue rows and its worker templates, shared by every executor type.
    waiting / active: {worker name: [keys]} of unclaimed rows it could claim now / claimed rows it runs (successor demand); a
    key may appear under several workers. refused: {worker name: {code: count}} of unclaimed rows of its device it could not
    claim. refusing: the queue's own claim refusal (claim_refusal). closed: {worker name: why} of workers a drain or pause stops
    from claiming new work (worker_drains), which wait for nothing."""
    waiting: dict
    active: dict
    refused: dict
    refusing: dict = None
    closed: dict = {}

    def why_none(self, w):
        """Why worker w has nothing to claim, in words naming the most common refusal."""
        counts = self.refused.get(w["name"]) or {}
        if not counts:
            return None
        code, n = max(counts.items(), key=lambda kv: (kv[1], kv[0]))
        return f"{n} staged {'' if w['kind'] == 'gpu' else w['kind'].upper() + ' '}task{'s' if n > 1 else ''} {proto.MISFIT[code]} {w['id']}"


def task_fit(name, sp, w, *, markers=None, now=0, active=False, capacity=None, base_of=None):
    """Whether worker template w of executor name can claim sp → None, or the refusal code (proto.MISFIT); "device" for another
    device. A running row only needs the device and the resources proven (its successor needs the same worker)."""
    if kind_of(sp) != w["kind"]:
        return "device"
    if active:
        capacity = {k: v for k, v in (capacity or {}).items() if k != "unproven"}
    fits, short = worker_fit(w, sp, capacity)
    if not fits:
        return "unproven" if all(have is None for *_, have in short) else "limits"
    if active:
        return None
    if env_short(name, sp, base_of):
        return "env"
    if pins := sp.get("env_pins"):
        if M.managed_envs(name, S.envs_of(sp)) != pins.keys():
            return "env_version"
        if any(M.marker_state((markers or {}).get(e), digest, now) != proto.ENV_STATE["ok"] for e, digest in pins.items()):
            return "env_version"
    return None


def demand(name, rs, *, drains, capacity=None, base_of=None):
    """Match each claimable or running row of rs's queue against each worker template of name once → Demand. drains: the
    pass's (switches.Controls.drains); capacity: {worker name: what it is proven to offer} (refill.capacity). Rows the Hub has not
    authorized are the caller's check."""
    waiting, active, refused = {}, {}, {}
    closed = worker_drains(name, drains)
    if refusing := claim_refusal(rs):
        return Demand(waiting, active, refused, refusing, closed)
    tq = rs.get("taskq") or {}
    markers, now = rs.get("envs_st") or {}, rs.get("now") or 0
    workers = M.workers(name)
    base_of = base_of or cache(EV.base_of)
    for t in tq.get("tasks", ()):
        running = t["state"] == proto.S_CLAIMED and t.get("claim_confirmed", True)
        if t.get("control_error") or (not running and t["state"] not in UNCLAIMED):
            continue
        sp = t.get("spec") or {}
        for w in workers:
            if not running and w["name"] in closed:
                continue
            code = task_fit(name, sp, w, markers=markers, now=now, active=running, capacity=(capacity or {}).get(w["name"]),
                            base_of=base_of)
            if code is None:
                (active if running else waiting).setdefault(w["name"], []).append(t.get("key"))
            elif code != "device" and not running:
                c = refused.setdefault(w["name"], {})
                c[code] = c.get(code, 0) + 1
    return Demand(waiting, active, refused, None, closed)

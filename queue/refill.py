#!/usr/bin/env python3
"""How tasks are sent to executors (choose, Site); queue/relay.py calls this each pass. How many workers to start is each executor
type's plan (sites/executors.py), which may use the type-neutral worker_tasks here. The rules are described in queue/README.md.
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


def worker_fit(w, sp):
    """Only reject known shortfalls in the resources available per slot."""
    slots = w["slots"]
    mb = C.memory_mb(w.get("mem"))
    return S.fits(sp.get("res"), C.slot_cpus(w.get("cpus"), slots), C.slot_memory_mb(mb or None, slots))


def job_hours(name):
    """Hours one worker job of executor name may run at most (its executor type's job_hours); None = no limit known."""
    import executors as X
    try:
        f = getattr(X.of(name), "job_hours", None)
    except LookupError:
        return None
    return f(name) if f else None


def eligible(name, sp, *, base_of=None):
    """Return matching worker names, or the first static reason the executor cannot take this spec."""
    if name not in M.MACHINES:
        return [], Why("worker", dict(code="unknown_site"))
    if not S.places(sp, [name]):
        return [], Why("place", dict(code="place"))
    kind = kind_of(sp)
    fits, short = [], {}
    for w in M.workers(name, kind):
        ok, why = worker_fit(w, sp)
        if ok:
            fits.append(w["name"])
        else:
            short[w["name"]] = why
    if not fits:
        return [], Why("worker", dict(code="limits", workers=short) if short else dict(code="no_worker", device=kind))
    seconds = S.scheduled_seconds(sp)
    if seconds and (limit := job_hours(name)) is not None and seconds > limit * 3600:
        return [], Why("time", dict(code="time", hours=float(sp["hours"]), site=name, limit=limit))
    have = M.machine(name).get("envs") or {}
    for env in S.envs_of(sp):
        if proto.is_ws_env(env):
            base = (base_of or EV.base_of)(env)
            if base and not M.is_spec(have.get(base)):
                return [], Why("env", dict(code="managed_base", env=env, base=base))
        elif env not in have:
            return [], Why("env", dict(code="env_absent", env=env))
    return fits, None


def static_options(sp, memo=None, *, base_of=None):
    """Matching workers and rejection reasons in machine order. Cache only within this pass."""
    if memo is not None:
        place = sp.get("place")
        key = (kind_of(sp), tuple(place) if isinstance(place, list) else place, S.scheduled_seconds(sp),
               tuple(S.envs_of(sp)), tuple(sorted((sp.get("res") or {}).items())))
        if key in memo:
            return memo[key]
    workers, rejected = {}, {}
    if base_of is None:
        base_of = cache(EV.base_of)
    for name in M.executors():
        fits, why = eligible(name, sp, base_of=base_of)
        if why:
            rejected[name] = why
        else:
            workers[name] = fits
    if memo is not None:
        memo[key] = workers, rejected
    return workers, rejected


def progress(s, key):
    """Reason to protect the Store copy, or None when it is safe to start fresh."""
    if not s.get("src") or s.get("collect"):
        return dict(code="store_unknown")
    for d in s["src"].values():
        if not isinstance(d.get("tasks"), dict) or key in (d.get("stuck") or []) or key in (d.get("errors") or {}):
            return dict(code="store_unknown")
        if site_progress((d.get("tasks") or {}).get(key)):
            return dict(code="store_progress")
    return None


def site_progress(f):
    """One task's state on an executor (relay.site_view / status.json tasks[key]) -> whether it has progress: done,
    finished epochs, a checkpoint (the spec's resume), or that side says it ran (ran: ran, released, did not fail,
    taskq.has_progress)."""
    return bool(f) and bool(f.get("final") or f.get("resumable") or f.get("ran")
                            or S.epochs_done(f) > 0)


def holders(fresh=None):
    """Half-done tasks on each executor -> {key: [executors]}: per-executor task views {executor: {key: site_view item}}
    read this pass (fresh), and what relay read at the last pass for the rest (hubstate.sites); paused (taskq pause) or
    non-executor machines do not count (their tasks are opened up to others to start over)."""
    import hubstate as HS
    views = {n: (d or {}).get("tasks") or {} for n, d in HS.sites().items()}
    views.update(fresh or {})
    out = {}
    for name, tasks in views.items():
        if M.is_exec(name) and not M.paused(name):
            for key, f in (tasks or {}).items():
                if site_progress(f):
                    out.setdefault(key, []).append(name)
    return out


class ReadyQueue:
    """One worker kind. Fixed reservations and running work cannot be displaced.
    Existing copies win ties. Every admission consumes a vacancy or one distinct victim.
    """

    def __init__(self, room, idle):
        ranked = sorted(idle, key=lambda x: (x["nice"], not x.get("hold"), x.get("order", 0)), reverse=True)
        excess = max(0, -room)
        self.excess = ranked[:excess]
        self.idle = ranked[excess:]
        self.free = max(0, room)

    def preference(self):
        """Prefer free space, then replacing the lowest priority across sites."""
        if self.free:
            return (0, 0)
        return (1, -self.idle[0]["nice"]) if self.idle else (2, 0)

    def options(self, task):
        if self.free:
            return []
        return [old for old in self.idle if old["nice"] > task["nice"]]

    def admit(self, victim):
        if victim is None:
            assert self.free > 0
            self.free -= 1
            return {}
        self.idle.remove(victim)
        return dict(swap=victim["key"], hold=bool(victim.get("hold")))


class Site:
    """Live observations and remaining capacity for one executor in one pass."""

    def __init__(self, name, room, ready=(), envs=(), root=(None, 0.0), keep=0, refused=None, idle=None, busy=False, drained=None,
                 ws=None, reserved=0, staging=False):
        self.name, self.ready, self.envs = name, set(ready), set(envs)
        self.queues = {k: ReadyQueue(count, (idle or {}).get(k, ())) for k, count in room.items()}
        self.root, self.keep, self.busy, self.reserved = root, keep, busy, reserved
        self.staging_inputs = staging
        self.refused = refused or {}
        self.drained, self.ws = drained or {}, ws or {}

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

    def fit(self, task, workers, missing, disk, inventory, base_of, *, assigned):
        """Reject with a reason, request a build, or reserve one slot and the task's disk allowance."""
        sp = task["spec"]
        kind = kind_of(sp)
        if kind not in self.queues:
            return Why("worker", dict(code="no_worker", device=kind))
        if all(w in self.drained for w in workers):
            return Why("drained", dict(code="drained", device=kind, detail=self.drained[workers[0]]))
        if reason := self.refused.get(task["key"]):
            return Why("block", reason)
        build = self.env_wait(missing, base_of) if missing else None
        if isinstance(build, Why):
            return build
        queue = self.queues[kind]
        swaps = queue.options(task)
        if not queue.free and not swaps:
            return Why("full", dict(code="full"))
        if assigned:
            # The existing copy already reserves disk. Only its original site
            # may activate it, subject to the same worker and Ready checks.
            return build or dict(op="admit", site=self.name, **queue.admit(swaps[0] if swaps else None))
        if disk.staging:
            return Why("disk", dict(code="staging"))
        files = inventory()
        if isinstance(files, Why):
            return files
        quote = disk.quote(*files, self.ready, out_gb(sp), swaps)
        if quote.reason:
            return Why(*quote.reason)
        if build:
            return build

        disk.reserve(quote, self.ready)
        return dict(op="take", site=self.name, **queue.admit(quote.swap))


def priority(t, held):
    return t["nice"], t["key"] not in held, t["order"]


def choose(tasks, sites, held=None, only=None, *, admissions=None):
    """One decision per task in priority order. The caller excludes restarted copies from held before sorting."""
    import budget
    import mounted
    import ws
    held, only, admissions = held or {}, only or {}, admissions or {}
    disks = budget.disks(sites.values())
    # Only immutable input scans and configuration are shared across tasks.
    inputs = lru_cache(maxsize=32)(mounted.readonly)
    base_of = cache(EV.base_of)
    routes = {}

    def wait(kind, why=None, reasons=(), **details):
        by_site = [(n, r.reason) for n, r in reasons]
        op = "envbuild" if kind == "envbuild" else "wait"
        return dict(op=op, kind=kind, why=why, by_site=by_site, **details)

    def one(task):
        key, sp = task["key"], task["spec"]
        workers, rejected = static_options(sp, routes, base_of=base_of)
        opts = list(workers)
        if assigned := admissions.get(key):
            if assigned not in workers:
                return failures([(assigned, rejected[assigned])])
            opts = [assigned]
        elif move := only.get(key):
            target = move["to"]
            if target not in workers:
                reason = rejected.get(target) or Why("place", dict(code="unknown_site"))
                return wait(reason.kind, dict(code="moved", site=target), [(target, reason)])
            opts = [target]
        if progress := held.get(key):
            opts = [n for n in opts if n in progress]
            if not opts:
                return wait("progress", dict(code="progress", sites=progress),
                            [(n, rejected[n]) for n in progress if n in rejected])
        if not opts:
            reasons = [(n, r) for n, r in rejected.items() if r.kind != "place"]
            if not reasons:
                return wait("place", dict(code="no_match", device=kind_of(sp)))
            return failures(reasons)

        skipped = task.get("skipped_by") or ()
        candidates = [n for n in opts if n not in skipped]
        if not candidates:
            skipped = Why("skipped", dict(code="skipped"))
            return wait("skipped", dict(code="all_skipped", sites=opts), [(n, skipped) for n in opts])

        @cache
        def inventory():
            if not sp.get("plan_id"):
                return 0, {}
            try:
                return mounted.export(sp, ws.store_data(), inputs=inputs, measure=True)
            except (OSError, ValueError) as e:
                return Why("input", dict(code="inventory", detail=str(e)))

        # Stable ties use machine order. Prefer a free slot to displacing a prepared task.
        kind, envs = kind_of(sp), set(S.envs_of(sp))
        missing = {n: envs - sites[n].envs for n in candidates if n in sites}
        reasons = []

        def preference(n):
            queue = sites[n].queues.get(kind)
            return bool(missing[n]), queue.preference() if queue else (2, 0)

        for n in sorted(missing, key=preference):
            site = sites[n]
            result = site.fit(task, workers[n], missing[n], disks[site.root[0]], inventory, base_of, assigned=assigned is not None)
            if isinstance(result, Why):
                reasons.append((n, result))
                continue
            if result["op"] == "envbuild":
                reasons.append((n, Why("envbuild", result["why"])))
                return wait("envbuild", reasons=reasons, site=n, envs=result["envs"])
            return result
        # An offline candidate can still take the task later. Never infer a permanent disk shortage from a partial view.
        reasons.extend((n, Why("unavailable", dict(code="unavailable"))) for n in candidates if n not in sites)
        return failures(reasons)

    def failures(reasons):
        kinds = {r.kind for _, r in reasons}
        return wait(kinds.pop() if len(kinds) == 1 else "mixed", reasons=reasons)

    decisions = {}
    for task in sorted(tasks, key=lambda t: priority(t, held)):
        try:
            decisions[task["key"]] = one(task)
        except Exception as e:  # noqa: BLE001  a bad spec must not stop the rest of the queue
            decisions[task["key"]] = dict(op="error", why=dict(code="error", detail=f"{type(e).__name__}: {e}"[:300]))
    return decisions


# ---------------- worker demand ----------------
def worker_drains(name, drains=None):
    """Worker name → reason, from the same site and worker controls as placement."""
    import switches
    if drains is None:
        drains = {r["target"]: r for r in switches.rows() if r["name"] == "drain"}
    return {w["name"]: switches.why(d) for w in M.workers(name)
            if (d := drains.get(f"{name}/{w['name']}") or drains.get(name))}


def worker_tasks(name, rs, worker, *, running=False):
    """Yield specs this worker can claim. Slurm can also queue successors for active jobs."""
    tq = rs.get("taskq") or {}
    if tq.get("paused") or tq.get("unreadable_rows"):
        return
    declared = M.machine(name).get("envs") or {}
    markers = rs.get("envs_st") or {}
    for t in tq.get("tasks", ()):
        active = running and t["state"] == proto.S_CLAIMED and t.get("claim_confirmed", True)
        if t.get("control_error") or (not active and t["state"] not in UNCLAIMED):
            continue
        sp = t.get("spec") or {}
        if kind_of(sp) != worker["kind"] or not worker_fit(worker, sp)[0] or not S.places(sp, [name]):
            continue
        if active:
            yield sp
            continue
        names = S.envs_of(sp)
        if any(e not in declared and not proto.is_ws_env(e) for e in names):
            continue
        # The staged pins, not today's spec, determine what taskq next can claim.
        if pins := sp.get("env_pins"):
            if M.managed_envs(name, names) != pins.keys():
                continue
            if any(M.marker_state(markers.get(e), digest, rs.get("now") or 0) != proto.ENV_STATE["ok"]
                   for e, digest in pins.items()):
                continue
        yield sp

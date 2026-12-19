#!/usr/bin/env python3
"""How tasks are sent to executors (choose, Site); queue/relay.py calls this each pass. How many workers to start is each executor
type's plan (sites/executors.py), which may use the type-neutral counts here (unclaimed). The rules are described in queue/README.md.
Step preferences are frozen at submission. Available workers and job limits come from the current machine table.
"""
from functools import cache, lru_cache
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto  # noqa: E402
from proto import UNCLAIMED  # noqa: E402
cfg.use_config()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
from spec import kind_of  # noqa: E402


class Why:
    """Why an executor did not take a task: kind for decisions, text for display (as it reads in messages)."""
    __slots__ = ("kind", "text")

    def __init__(self, kind, text):
        self.kind, self.text = kind, text

    def __str__(self):
        return self.text


def out_gb(sp):
    """GB to reserve for one task's output: the spec's out_gb, else proto.OUT_GB."""
    v = sp.get("out_gb")
    return float(v) if v is not None else float(proto.OUT_GB)


def places(sp):
    """Submitted step preference, restricted to allowed executors still offering this kind of worker."""
    kind = kind_of(sp)
    return S.places(sp, [n for n in M.executors() if kind in M.kinds(n)])


def worker_fit(w, sp):
    """Only reject known shortfalls. CPU workers always run one task, as in consume.Worker."""
    slots = 1 if w["kind"] == "cpu" else w["slots"]
    mb = S.mem_mb(w.get("mem"))
    return S.fits(sp.get("res"), C.slot_cpus(w.get("cpus"), slots), mb // slots if mb else None)


def eligible(name, sp):
    """Worker names that can claim sp and, if none, why each is ruled out."""
    fits, short = [], []
    for w in M.workers(name, kind_of(sp)):
        ok, why = worker_fit(w, sp)
        if ok:
            fits.append(w["name"])
        else:
            short.append(f"{w['name']}: {why}")
    return fits, "" if fits else "; ".join(short)


def job_hours(name):
    """Hours one worker job of executor name may run at most (its executor type's job_hours); None = no limit known."""
    import executors as X
    try:
        f = getattr(X.of(name), "job_hours", None)
    except (KeyError, LookupError):
        return None
    return f(name) if f else None


def destinations(sp):
    """Return the candidates in preference order and the job limits that disqualified other machines.
    A checkpoint pattern allows scheduling across jobs. Actual progress still needs a checkpoint on disk."""
    names = places(sp)
    seconds = S.scheduled_seconds(sp)
    if not seconds:
        return names, {}
    limits = {n: limit for n in names if (limit := job_hours(n)) is not None and seconds > limit * 3600}
    return [n for n in names if n not in limits], limits


def environment(name, sp, available):
    """Missing workspace builds, and any environment that this machine cannot supply."""
    miss = set(S.envs_of(sp)) - set(available)
    ws = {e for e in miss if proto.is_ws_env(e)}
    if miss - ws:
        return ws, f"env {', '.join(sorted(miss - ws))} not ready"
    have = (M.MACHINES.get(name) or {}).get("envs") or {}
    for e in sorted(ws):
        base = M.spec_base(e)
        if base and base not in have:
            return ws, f"env {e} builds on {base}, which is not among its envs"
    return ws, ""


def routing_key(sp):
    """Static constraints that affect destinations. No per-pass state belongs in this key."""
    return (kind_of(sp), tuple(sp["place"]) if sp.get("place") is not None else None,
            S.uninterrupted_seconds(sp))


def static_options(sp, memo=None):
    """Sites -> matching workers under configuration alone. Never infer live capacity from this."""
    key = (routing_key(sp), tuple(S.envs_of(sp)), tuple(sorted((sp.get("res") or {}).items())))
    if memo is not None and key in memo:
        return memo[key]
    result = {}
    for n in destinations(sp)[0]:
        fits, _ = eligible(n, sp)
        if fits and not environment(n, sp, M.machine(n).get("envs") or {})[1]:
            result[n] = fits
    if memo is not None:
        memo[key] = result
    return result


def long_why(sp, lims):
    """Explain a job limit rejection."""
    return (f"needs about {float(sp['hours']):g} h plus worker startup time, longer than one job may run on " + ", ".join(f"{n} ({lim:g} h)" for n, lim in lims.items())
            + "; set resumable = true if it continues from its own checkpoint")


def progress(s, key):
    """Whether the collected state on the store shows progress for this task (done, some epochs, or a checkpoint: the
    spec's resume) on any machine collected. A task whose files could not be read (recorded in stuck while collecting, the
    store hung) or failed to read (errors) counts as having progress: do not hand it out as new."""
    for d in (s.get("src") or {}).values():
        if key in (d.get("stuck") or []) or key in (d.get("errors") or {}):
            return True
        if site_progress((d.get("tasks") or {}).get(key)):
            return True
    return False


def site_progress(f):
    """One task's state on an executor (relay.site_view / status.json tasks[key]) -> whether it has progress: done,
    finished epochs, a checkpoint (the spec's resume), or that side says it ran (ran: ran, released, did not fail,
    taskq.has_progress)."""
    return bool(f) and bool(f.get("final") or f.get("resumable") or f.get("ran")
                            or any((r.get("epochs_done") or 0) > 0 for r in f.get("runs") or []))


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


class Site:
    """One executor's remaining room for this pass (relay.py builds it from that side's state).
    room {kind: free slots}; ready: inputs already there (relative to the data dir);
    envs: built envs; root: (disk id, GB free) of the root, which holds inputs and outputs. Executors on one disk share
    their budget. reserved: GB still needed by existing tasks. keep: GB that must stay free after inputs and outputs (the second
    item of machines.py budget); block(key, spec) -> why this executor will not take it this pass; idle {kind: [dict(key, nice, out=its out_gb)]}:
    prepared but unclaimed tasks with no progress, the one most worth yielding first; when full, yield one per kind
    to make room for a more important task; busy: this executor holds tasks of its own (queued, running or not yet fetched),
    whose space comes back when they finish, so too little space is a wait ("disk"), not "noroom" (waiting will not help);
    drained {worker name: why}: workers drained there, which take no task;
    ws {env: dict(state, why)}: envs made from workspace env files there (envs.ws_view), which any
    executor may take: one not ready is built there (builds) before a task needing it is sent, unless its build failed."""

    def __init__(self, name, room, ready=(), envs=(), root=(None, 0.0), keep=0, block=None, idle=None, busy=False, drained=None,
                 ws=None, reserved=0, pending_inputs=(), staging=False):
        self.name, self.room, self.ready, self.envs = name, dict(room), set(ready), set(envs)
        self.ws, self.builds = dict(ws or {}), set()
        self.root, self.keep, self.busy, self.reserved = root, keep, busy, reserved
        self.pending_inputs, self.staging_inputs, self.pending_disk = set(pending_inputs), staging, False
        self.block, self.idle = block, {k: list(v) for k, v in (idle or {}).items()}
        self.drained = dict(drained or {})
        self.take, self.swaps = [], []

    def env_wait(self, ws):
        """Envs made from workspace env files that are not ready here → Why: a failed build (envfail), else building or to be
        built (envbuild, recorded in builds)."""
        ES = proto.ENV_STATE
        st = {e: self.ws.get(e) or {} for e in sorted(ws)}
        bad = {e: d.get("why") or d.get("state") for e, d in st.items() if d.get("state") in (ES["failed"], ES["nospace"])}
        if bad:
            return Why("envfail", "; ".join(f"env {e} failed to build here: {w}" for e, w in bad.items()))
        todo = {e for e, d in st.items() if d.get("state") != ES["building"]}
        self.builds |= todo
        return Why("envbuild", f"env {', '.join(st)} " + ("not built here yet, building it" if todo else "being built here") + " (taskq jobs)")

    def fit(self, t, sp, sizes, planned, inventory):
        """Can t go to this executor -> None (yes, and record it) or Why (why not). sizes {input: GB or None}; planned {disk:
        GB already planned this pass}; only the direct replacement can borrow an existing reservation."""
        k = kind_of(sp)
        if k not in self.room:
            return Why("worker", f"no {k} worker")
        if self.drained or sp.get("res"):
            names, why = eligible(self.name, sp)
            if not names:
                return Why("worker", why or f"no {k} worker")
            if all(w in self.drained for w in names):
                return Why("drained", f"matching {k} workers drained ({self.drained[names[0]]})")
        ws, issue = environment(self.name, sp, self.envs)
        if issue:
            return Why("env", issue)
        swaps = []
        if self.room[k] <= 0:
            swaps = [x for x in self.idle.get(k, []) if x["nice"] > t["nice"]]
            if not swaps:
                return Why("full", "full")
        send = [p for p in sp.get("inputs") or [] if p not in self.ready]
        if any(sizes.get(p) is None for p in send):
            return Why("input", f"input not on the store: {next(p for p in send if sizes.get(p) is None)}")
        gb, out = sum(sizes[p] for p in send), out_gb(sp)
        if self.staging_inputs and gb + out > 0:
            return Why("disk", "waiting for pending input transfers on this disk before reserving more space")
        if sp.get("plan_id"):
            try:
                private, shared = inventory()
            except (OSError, ValueError) as e:
                return Why("input", f"cannot inventory workspace: {e}")
            send.extend(p for p in shared if p not in self.ready)
            gb += (private + sum(n for p, n in shared.items() if p not in self.ready)) / 1e9
        left = self.root[1] - planned.get(self.root[0], 0.0) - out - gb
        swap = next((x for x in swaps if left + x["out"] >= self.keep), None)
        back = swap["out"] if swap else 0.0
        left += back
        if swaps and swap is None:
            left += max(x["out"] for x in swaps)  # report the best attainable remaining space
        if left < self.keep:
            return Why("disk" if self.busy or self.pending_disk else "noroom", f"no room (after {gb:.0f} GB input and {out:.0f} GB output, {left:.0f} GB left, "
                                  f"need to keep {self.keep:.0f} GB)")
        why = self.block(t["key"], sp) if self.block else None
        if why:
            return Why("block", why)
        if ws:
            return self.env_wait(ws)
        # The drop can be refused after planning. Its output allowance may help the direct replacement
        # fit, but the unused portion cannot be spent by another task or another executor yet.
        planned[self.root[0]] = planned.get(self.root[0], 0.0) + max(0.0, out - back) + gb
        if swap:
            self.idle[k] = []  # one swap per kind per pass
            self.swaps.append((swap, t))
        else:
            self.room[k] -= 1
        self.ready |= set(send)
        self.take.append(t)
        return None


def priority(t, held):
    return t["nice"], t["key"] not in held, t["order"]


def choose(tasks, sites, held=None, sizes=None, only=None):
    """Tasks in the queue that can be sent (unclaimed, parseable, accepted by the plugin) -> pick an executor for each
    and record it in sites[name].take / swaps. held: holders() result; sizes: {input: GB
    or None} (measured on the store, data_sizes); only: {key: dict(to=executor, restart=bool)} from taskq move (intents.only):
    that key goes only there (restart: progress elsewhere does not tie it). Order: nice, then half-done within the same nice, then
    queue order. All tasks consume the same ready capacity.
    Executors that have its workspace-file envs built come first; the first other one it fits on builds them (Site.env_wait) and it waits.
    -> dict(why={key: why it was not sent this pass} (text for display),
    by_site={key: [(executor, that executor's reason)]} (the same reasons as data),
    blocked={key: common reason code when all options failed for the same reason},
    errors={key: error} (its spec or a plugin raised: that task is not sent, the others go on))."""
    held, sizes, only = held or {}, sizes or {}, only or {}
    planned, why, by_site, blocked, errors = {}, {}, {}, {}, {}

    # Use one free-space reading (the lower one if they differ) and the stricter reserve for a shared disk.
    disks = {}
    for site in sites.values():
        disks.setdefault(site.root[0], []).append(site)
    for disk, group in disks.items():
        free = min(s.root[1] for s in group)
        keep = max(s.keep for s in group)
        # A pending copy may span passes. Until it is accepted remotely, charge its full
        # input size (even if the free-space snapshot already reflects a partial write).
        reserve = [sizes.get(p) for s in group for p in s.pending_inputs]
        planned[disk] = sum(s.reserved for s in group) + sum(x for x in reserve if x is not None)
        staging_inputs = any(s.staging_inputs for s in group) or any(x is None for x in reserve)
        for site in group:
            site.root, site.keep, site.staging_inputs, site.pending_disk = (disk, free), keep, staging_inputs, bool(reserve)

    import mounted
    import ws
    # Share readonly scans within this pass only. Never retain a task's writable inventory.
    inputs = lru_cache(maxsize=32)(mounted.readonly)
    routes, unavailable = {}, {}

    def one(t):
        key, sp = t["key"], t["spec"]
        k = kind_of(sp)
        route = routing_key(sp)
        if route not in routes:
            routes[route] = destinations(sp)
        opts, limits = routes[route]
        if not opts:
            why[key] = long_why(sp, limits) if limits else f"no executor can take it (its place and {kind_of(sp)} workers do not intersect)"
            return
        o = only.get(key)
        if o:
            if o["to"] not in opts:
                why[key] = f"moved to {o['to']}, which cannot take it (its place and {kind_of(sp)} workers allow {', '.join(opts)})"
                return
            opts = [o["to"]]
        skipped = t.get("skipped_by")
        if skipped and set(opts).issubset(skipped):
            blocked[key] = "skipped"
            by_site[key] = [(n, "skipped") for n in opts]
            why[key] = f"every executor it can go to ({', '.join(opts)}) released and skipped it"
            return
        if skipped:
            opts = [n for n in opts if n not in skipped]
        hs = None if o and o.get("restart") else held.get(key)
        if hs:  # half-done goes only to the executor with progress (when it is paused and no longer an executor, holders drops it and it may start over elsewhere)
            opts = [n for n in opts if n in hs]
        live = [n for n in opts if n in sites]
        if not live:
            why[key] = f"candidates {', '.join(opts) or ', '.join(hs or [])} are all unavailable this pass (unreachable or off)"
            return
        data, envs = sp.get("inputs") or [], tuple(S.envs_of(sp))
        wse = {e for e in envs if proto.is_ws_env(e)}
        live.sort(key=lambda n: (not wse <= sites[n].envs, not all(p in sites[n].ready for p in data)))
        # A pass only consumes room and swaps. Identical requests refused before input checks stay refused.
        request = (tuple(live), k, envs, tuple((sp.get("res") or {}).items()), t["nice"])
        if request in unavailable:
            why[key], reasons, blocked[key] = unavailable[request]
            by_site[key] = reasons.copy()
            return
        @cache
        def inventory():
            ex = mounted.export(sp, ws.store_data(), inputs=inputs)
            return ex["private_bytes"], ex["shared_bytes"]

        fails = []
        for n in live:
            r = sites[n].fit(t, sp, sizes, planned, inventory)
            if r is None:
                return
            fails.append((n, r))
            if r.kind == "envbuild":
                break
        why[key] = "; ".join(f"{n}: {r}" for n, r in fails)
        by_site[key] = [(n, str(r)) for n, r in fails]
        if len({r.kind for _, r in fails}) == 1:
            blocked[key] = fails[0][1].kind
            if blocked[key] in ("full", "worker", "drained", "env"):
                unavailable[request] = why[key], by_site[key], blocked[key]

    for t in sorted(tasks, key=lambda t: priority(t, held)):
        try:
            one(t)
        except Exception as e:  # noqa: BLE001  e.g. out_gb="big", a plugin raising: only this task is not sent
            errors[t["key"]] = f"{type(e).__name__}: {e}"[:300]
            why[t["key"]] = f"error: {errors[t['key']]}"
    return dict(why=why, by_site=by_site, blocked=blocked, errors=errors)


def data_sizes(paths, probe):
    """Inputs (relative to the data dir, may contain wildcards) on the store -> {path: GB or None (missing, wildcard
    matches nothing)}. probe(pats) -> site_ops probe result on the store (with size; symlinks count by content, hard
    links once, as after transfer)."""
    paths = sorted(set(paths))
    if not paths:
        return {}
    got = probe(paths)
    return {p: (got[p]["size"] / 1e9 if got.get(p) and got[p]["n"] and got[p]["size"] is not None else None) for p in paths}


# ---------------- hub jobs ----------------
def add(step, key, cmd, to, label, **meta):
    """Start cmd on the hub as the job f"{step}:{key}" in cfg.state(proto.JOBS) (queue/jobs.py; at most one runs per step and
    key) → its id; its end wakes taskq hub run (a file in its wake dir). to: the machine it is for; label: what it does, in
    words; meta: more fields for the job's record. jobs.Busy when that one runs already."""
    import jobs
    return jobs.start(cfg.state(proto.JOBS), f"{step}:{key}", cmd, cwd=cfg.REPO, step=step, key=key, to=to, label=label,
                      wake=cfg.state(proto.WAKE), **meta)


# ---------------- worker counts ----------------
def unclaimed(tq, device, worker=None):
    """Number of unclaimed (free / stale) tasks in the queue whose device is this one."""
    return sum(1 for t in tq["tasks"] if t["state"] in UNCLAIMED and kind_of(t.get("spec") or {}) == device
               and (worker is None or worker_fit(worker, t.get("spec") or {})[0]))

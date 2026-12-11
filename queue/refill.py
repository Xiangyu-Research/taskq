#!/usr/bin/env python3
"""How tasks are sent to executors (choose, Site) and how workers are topped up (resident_plan; Slurm: topup_plan, slurm_plan);
queue/relay.py calls this each pass. The rules are described in queue/README.md; places come from the experiment table's step
place (read again every pass), Slurm job limits from each jobs kind's qos in the machine table.
"""
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
import switches  # noqa: E402
from proto import S_CLAIMED, UNCLAIMED  # noqa: E402
cfg.use_config()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import experiments as E  # noqa: E402
import slurm as SL  # noqa: E402
import remote as R  # noqa: E402
import spec as S  # noqa: E402

class Why:
    """Why an executor did not take a task: kind for decisions, text for display (as it reads in messages)."""
    __slots__ = ("kind", "text")

    def __init__(self, kind, text):
        self.kind, self.text = kind, text

    def __str__(self):
        return self.text



def kind_of(sp):
    return sp.get("device") or "gpu"


def out_gb(sp):
    """GB to reserve for one task's output: the spec's out_gb, else proto.OUT_GB."""
    v = sp.get("out_gb")
    return float(v) if v is not None else float(proto.OUT_GB)


def places(sp):
    """Executors this task may go to, in preference order: its step's place in the experiment table, read now (None = executors
    with this worker kind, in machine-table order), intersected with the spec's place (None = no limit). A step missing from
    tables with errors -> SpecError."""
    have = [n for n in M.executors() if kind_of(sp) in M.kinds(n)]
    p = E.place_of(sp["step"]) if sp.get("step") else None
    out = have if p is None else [n for n in p if n in have]
    lim = sp.get("place")
    return [n for n in out if lim is None or n in lim]


def job_hours(name):
    """Hours one worker job of executor name may run at most (its executor type's job_hours); None = no limit known."""
    import executors as X
    try:
        f = getattr(X.of(name), "job_hours", None)
    except (KeyError, LookupError):
        return None
    return f(name) if f else None


def too_long(sp, names):
    """Executors among names where one job may run for less than the spec's hours -> {name: that limit in hours}; empty when the
    spec has no hours or is resumable (resumable, or resume set)."""
    h = sp.get("hours")
    if not h or sp.get("resumable") or sp.get("resume"):
        return {}
    lims = {n: job_hours(n) for n in names}
    return {n: lim for n, lim in lims.items() if lim is not None and float(h) > lim}


def long_why(sp, lims):
    """too_long's result -> why the task does not go there, for people."""
    return (f"needs about {float(sp['hours']):g} h, longer than one job may run on " + ", ".join(f"{n} ({lim:g} h)" for n, lim in lims.items())
            + "; set resumable = true if it continues from its own checkpoint")


def progress(s, key):
    """Whether the collected state on the store shows progress for this task (done, some epochs, or a checkpoint: the
    spec's resume) on any machine collected. A task whose files could not be read (recorded in stuck while collecting, the
    store hung) or failed to read (errors) counts as having progress: do not hand it out as new."""
    for d in (s.get("src") or {}).values():
        if key in (d.get("stuck") or []) or key in (d.get("errors") or {}):
            return True
        f = (d.get("tasks") or {}).get(key)
        if f and (f.get("final") or f.get("resumable") or any((r.get("epochs_done") or 0) > 0 for r in f.get("runs") or [])):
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
    room {kind: free slots} (nice < 0 does not take one, see left and load); ready: inputs already there (relative to the data dir);
    envs: built envs; root: (disk id, GB free) of the root, which holds inputs and outputs (executors on one disk share
    the budget); its free space already has each task's out_gb deducted
    and the outputs it has written added back; keep: GB that must stay free after inputs and outputs (the second
    item of machines.py budget); block(key, spec) -> why this executor will not take it this pass; idle {kind: [dict(key, nice, out=its out_gb)]}:
    prepared but unclaimed tasks with no progress, the one most worth yielding first; when full, yield one per kind
    to make room for a more important task; busy: this executor holds tasks of its own (queued, running or not yet fetched),
    whose space comes back when they finish, so too little space is a wait ("disk"), not "noroom" (waiting will not help);
    drained {kind: why}: kinds drained there (taskq drain on the machine, or on every worker of that kind), which take no task;
    cap {kind: the machine's ready}; ws {env: dict(state, why)}: envs made from workspace env files there (envs.ws_view), which any
    executor may take: one not ready is built there (builds) before a task needing it is sent, unless its build failed."""

    def __init__(self, name, room, ready=(), envs=(), root=(None, 0.0), keep=0, block=None, idle=None, busy=False, drained=None, cap=None,
                 ws=None):
        self.name, self.room, self.ready, self.envs = name, dict(room), set(ready), set(envs)
        self.ws, self.builds = dict(ws or {}), set()
        self.root, self.keep, self.busy = root, keep, busy
        self.block, self.idle = block, {k: list(v) for k, v in (idle or {}).items()}
        self.drained, self.cap = dict(drained or {}), dict(cap or {})
        self.take, self.swaps, self.urgent = [], [], {}  # tasks taken this pass; [(yielded, swapped in)]; {kind: nice < 0 tasks taken}

    def left(self, k):
        """Free slots of kind k after this pass's nice < 0 tasks (which leave room for nice >= 0 tasks unchanged)."""
        return self.room.get(k, 0) - self.urgent.get(k, 0)

    def load(self, k):
        """Tasks of kind k beyond its free slots per ready slot: lower = less loaded."""
        return -self.left(k) / max(self.cap.get(k, 1), 1)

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

    def fit(self, t, sp, sizes, planned):
        """Can t go to this executor -> None (yes, and record it) or Why (why not). sizes {input: GB or None}; planned {disk:
        GB already planned this pass}; space reserved for yielded tasks is added back."""
        k = kind_of(sp)
        if k not in self.room:
            return Why("worker", f"no {k} worker")
        if k in self.drained:
            return Why("drained", f"{k} workers drained ({self.drained[k]})")
        envs = S.envs_of(sp)
        miss = set(envs) - self.envs
        ws = {e for e in miss if proto.is_ws_env(e)}
        if not envs or miss - ws:
            return Why("env", f"env {', '.join(sorted(miss - ws)) or '(not set)'} not ready")
        have = (M.MACHINES.get(self.name) or {}).get("envs") or {}
        nob = sorted(e for e in ws if M.spec_base(e) and M.spec_base(e) not in have)
        if nob:
            return Why("env", f"env {nob[0]} builds on {M.spec_base(nob[0])}, which is not among its envs")
        swap = None
        if t["nice"] >= 0 and self.room[k] <= 0:
            swap = next((x for x in self.idle.get(k, []) if x["nice"] > t["nice"]), None)
            if swap is None:
                return Why("full", "full")
        send = [p for p in sp.get("inputs") or [] if p not in self.ready]
        if any(sizes.get(p) is None for p in send):
            return Why("input", f"input not on the store: {next(p for p in send if sizes.get(p) is None)}")
        gb, out = sum(sizes[p] for p in send), out_gb(sp)
        back = swap["out"] if swap else 0.0
        left = self.root[1] - planned.get(self.root[0], 0.0) + back - out - gb
        if left < self.keep:
            return Why("disk" if self.busy else "noroom", f"no room (after {gb:.0f} GB input and {out:.0f} GB output, {left + self.keep:.0f} GB left, "
                                  f"need to keep {self.keep:.0f} GB)")
        why = self.block(t["key"], sp) if self.block else None
        if why:
            return Why("block", why)
        if ws:
            return self.env_wait(ws)
        planned[self.root[0]] = planned.get(self.root[0], 0.0) - back + out + gb
        if swap:
            self.idle[k] = []  # one swap per kind per pass
            self.swaps.append((swap, t))
        elif t["nice"] >= 0:
            self.room[k] -= 1
        else:
            self.urgent[k] = self.urgent.get(k, 0) + 1
        self.ready |= set(send)
        self.take.append(t)
        return None


def choose(tasks, sites, specs, held=None, sizes=None, only=None):
    """Tasks in the queue that can be sent (unclaimed, parseable, accepted by the plugin) -> pick an executor for each
    and record it in sites[name].take / swaps. specs {key: (recipe, spec)}; held: holders() result; sizes: {input: GB
    or None} (measured on the store, data_sizes); only: {key: dict(to=executor, restart=bool)} from taskq move (intents.only):
    that key goes only there (restart: progress elsewhere does not tie it). Order: nice, then half-done within the same nice, then
    queue order. A task with nice < 0 needs no free slot but goes to an executor with one first (Site.left), else to the least
    loaded (Site.load), so a batch of them spreads over the executors instead of piling onto the first.
    Executors that have its workspace-file envs built come first; the first other one it fits on builds them (Site.env_wait) and it waits.
    -> dict(why={key: why it was not sent this pass} (text for display),
    by_site={key: [(executor, that executor's reason)]} (the same reasons as data),
    nowhere=[keys whose every candidate released it as unable to run it (skips; taskq retry clears them)],
    noroom=[keys that fit on none of this pass's available executors] (not full: waiting will not help, free space or
    lower out_gb),
    errors={key: error} (its spec or a plugin raised: that task is not sent, the others go on))."""
    held, sizes, only, planned, why, by_site, nowhere, noroom, errors = held or {}, sizes or {}, only or {}, {}, {}, {}, [], [], {}

    def one(t):
        rec, sp = specs[t["key"]]
        opts = places(sp)
        if not opts:
            why[t["key"]] = f"no executor can take it (its place and {kind_of(sp)} workers do not intersect)"
            return
        long_ = too_long(sp, opts)
        if long_ and set(opts) <= set(long_):
            why[t["key"]] = long_why(sp, long_)
            return
        opts = [n for n in opts if n not in long_]
        o = only.get(t["key"])
        if o:
            if o["to"] not in opts:
                why[t["key"]] = f"moved to {o['to']}, which cannot take it (its place and {kind_of(sp)} workers allow {', '.join(opts)})"
                return
            opts = [o["to"]]
        skipped = set(t.get("skipped_by") or [])
        if set(opts) <= skipped:
            nowhere.append(t["key"])
            return
        opts = [n for n in opts if n not in skipped]
        hs = None if o and o.get("restart") else held.get(t["key"])
        if hs:  # half-done goes only to the executor with progress (when it is paused and no longer an executor, holders drops it and it may start over elsewhere)
            opts = [n for n in opts if n in hs]
        live = [n for n in opts if n in sites]
        if not live:
            why[t["key"]] = f"candidates {', '.join(opts) or ', '.join(hs or [])} are all unavailable this pass (unreachable or off)"
            return
        data, wse = sp.get("inputs") or [], {e for e in S.envs_of(sp) if proto.is_ws_env(e)}
        live.sort(key=lambda n: (not wse <= sites[n].envs, not all(p in sites[n].ready for p in data)))  # envs and inputs already there first; the rest by preference
        if t["nice"] < 0:
            k = kind_of(sp)
            live.sort(key=lambda n: (sites[n].left(k) <= 0, max(sites[n].load(k), 0.0)))
        fails, sent = [], False
        for n in live:
            r = sites[n].fit(t, sp, sizes, planned)
            sent = r is None
            if sent:
                break
            fails.append((n, r))
            if r.kind == "envbuild":
                break
        if not sent:
            why[t["key"]] = "; ".join(f"{n}: {r}" for n, r in fails)
            by_site[t["key"]] = [(n, str(r)) for n, r in fails]
            if all(r.kind == "noroom" for _, r in fails):
                noroom.append(t["key"])

    for t in sorted(tasks, key=lambda t: (t["nice"], t["key"] not in held, t["order"])):
        try:
            one(t)
        except Exception as e:  # noqa: BLE001  e.g. out_gb="big", a plugin raising: only this task is not sent
            errors[t["key"]] = f"{type(e).__name__}: {e}"[:300]
            why[t["key"]] = f"error: {errors[t['key']]}"
    return dict(why=why, by_site=by_site, nowhere=nowhere, noroom=noroom, errors=errors)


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


# ---------------- Slurm top-up ----------------
def unclaimed(tq, device):
    """Number of unclaimed (free / stale) tasks in the queue whose device is this one."""
    return sum(1 for t in tq["tasks"] if t["state"] in UNCLAIMED and (t.get("spec") or {}).get("device", "gpu") == device)


def training(tq):
    """Number of claimed (running) tasks in the queue that need a GPU."""
    return sum(1 for t in tq["tasks"] if t["state"] == S_CLAIMED and (t.get("spec") or {}).get("device", "gpu") == "gpu")


def topup_plan(tq, counts, qos):
    """-> ([(QOS, time limit per part, parts to add)], why not). counts: {QOS: (queue cap or None, current parts, parts
    still queued)}. When this machine has GPU tasks (prepared but unclaimed, or running), fill each QOS quota so queued
    jobs keep accumulating queue time. How many run at once is up to the cluster QOS; extra jobs wait for running ones
    to finish, by which time that side has its ready tasks prepared; a worker that starts with no task waits IDLE_MAX and
    ends (the slurm plugin in consume.py). If neither exists, add nothing."""
    if not tq:
        return [], "cannot read the task queue"
    if tq.get("paused"):
        return [], "task queue refuses claims (on-disk format)"
    if not unclaimed(tq, "gpu") and not training(tq):
        return [], "no GPU tasks in the queue (none prepared, none running)"
    if any(q not in counts for q in qos):
        return [], f"cannot read the job count for {next(q for q in qos if q not in counts)}"
    out = SL.distribute(qos, counts, sum((counts[q][0] or SL.SUBMIT_CAP) for q in qos), "gpu")
    return out, "" if out else "all QOS full"


def slurm_plan(tq, st, conf):
    """GPU worker jobs a Slurm machine should add -> ([(QOS, time limit, how many, "gpu")], why not). st: sites/slurm.py
    status; conf: sites/slurm.py's qos_of(machine)."""
    return topup_plan(tq, st["counts"], conf["gpu"]) if conf.get("gpu") else ([], "")


def resident_plan(name, rs):
    """Workers a resident executor should start -> (workers, why none, {problem id: alert}). Each worker's newest job (rs["jobs"],
    queue/jobs.py dicts named by worker id) decides: running, leave it; failed, start it again after each wait of
    proto.WORKER_WAITS (the sub carries retry: why), and once those restarts are used up it is an alert until taskq retry worker;
    none yet, done after its idle time, stopped, or lost to a reboot, nothing to wait for. A worker is started only when it is
    not drained and a staged unclaimed task of its kind is there."""
    if rs.get("jobs") is None:
        return [], "cannot read its workers' jobs", {}
    import events
    L, subs, why, failed, now = M.machine(name)["label"], [], [], {}, time.time()
    last = {j["name"]: j for j in rs["jobs"]}
    for w in M.workers(name):
        j, retry = last.get(w["id"]), None
        if j and j["state"] == "running":
            why.append(f"{w['id']} is running")
            continue
        if switches.drained(name, w["name"]):
            why.append(f"{w['id']} is drained ({switches.why(switches.drained(name, w['name']))})")
            continue
        if j and j["state"] == "failed":
            last_run = f"its job {j['id']} exited {j['rc']}"
            done, tries = events.retries(proto.RETRY_WORKER + w["id"], name, now), len(proto.WORKER_WAITS)
            if len(done) >= tries:
                failed[proto.alert_id("site", name, "worker", w["id"])] = proto.alert(
                    f"{L} {w['id']} failed: {last_run} after {len(done)} automatic restarts; read taskq jobs log {j['id']} {name},"
                    f" then taskq retry worker {name}/{w['name']}", worker=w["id"], start=False, retries=len(done))
                why.append(f"{w['id']} failed ({last_run}), restarts used up")
                continue
            at = (done[-1] if done else now) + proto.WORKER_WAITS[len(done)]
            if now < at:
                why.append(f"{w['id']} failed ({last_run}); started again from {time.strftime('%H:%M', time.localtime(at))}")
                continue
            retry = f"{last_run}; restart {len(done) + 1} of {tries}"
        if not unclaimed(rs["taskq"], w["kind"]):
            why.append(f"no staged unclaimed {R.kname(w['kind'])}task over there for {w['id']}")
            continue
        subs.append(dict(w, retry=retry) if retry else w)
    return subs, "; ".join(why), failed

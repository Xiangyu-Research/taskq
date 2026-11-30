#!/usr/bin/env python3
"""How tasks are sent to executors (choose, Site) and how workers are topped up (pueue_plan; Slurm: topup_plan, cpu_plan, slurm_plan);
queue/relay.py calls this each round. The rules are described in queue/README.md; places come from the experiment table's step
place (read again every round), Slurm job limits from each jobs kind's qos in the machine table.
"""
import os
import re
import shlex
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
import pueue as PQ  # noqa: E402
import remote as R  # noqa: E402
import spec as S  # noqa: E402
import common as C  # noqa: E402

class Why:
    """Why an executor did not take a task: kind for decisions, text for display (as it reads in messages)."""
    __slots__ = ("kind", "text")

    def __init__(self, kind, text):
        self.kind, self.text = kind, text

    def __str__(self):
        return self.text

_ENTRY = cfg.setting("entry")  # main loop entry point (relative to the hub repo)
KICK = _ENTRY and (_ENTRY if _ENTRY.startswith(("/", "~")) else M.MACHINES[M.hub()]["repo"] + "/" + _ENTRY)  # kick and the timer share one lock; wait at most 5 minutes


def info(tq, key):
    """A queued task -> dict(recipe, params, spec) (spec as parsed by taskq.py; {} when it cannot be parsed)."""
    t = next((t for t in (tq or {}).get("tasks", []) if t["key"] == key), {})
    return dict(recipe=t.get("recipe"), params=t.get("params") or {}, spec=t.get("spec") or {})


def kind_of(sp):
    return sp.get("device") or "gpu"


def out_gb(sp):
    """GB to reserve for one task's output: the spec's out_gb, else proto.OUT_GB."""
    v = sp.get("out_gb")
    return float(v) if v is not None else float(proto.OUT_GB)


def places(recipe, sp):
    """Executors this task may go to, in preference order: its step's place in the experiment table, read now (None = executors
    with this worker kind, in machine-table order), intersected with the spec's place (None = no limit). A step missing from
    tables with errors -> SpecError."""
    have = [n for n in M.executors() if kind_of(sp) in M.kinds(n)]
    p = E.place_of(sp["step"]) if sp.get("step") else None
    out = have if p is None else [n for n in p if n in have]
    lim = sp.get("place")
    return [n for n in out if lim is None or n in lim]


def progress(s, key, host=None):
    """Whether the collected state on the store shows progress for this task (done, some epochs, or a checkpoint: the
    spec's resume). host=None looks at every machine collected. A task whose files could not be read (recorded in stuck
    while collecting, the store hung) or failed to read (errors) counts as having progress: do not hand it out as new."""
    for h, d in (s.get("src") or {}).items():
        if host not in (None, h):
            continue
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


def holders(views, usable):
    """Per-executor task views {executor: {key: site_view item}} -> {key: [executors with progress that are usable now]}
    (usable(name): is an executor, not paused)."""
    out = {}
    for name, tasks in views.items():
        if usable(name):
            for key, f in (tasks or {}).items():
                if site_progress(f):
                    out.setdefault(key, []).append(name)
    return out


class Site:
    """One executor's remaining room for this round (relay.py builds it from that side's state).
    room {kind: free slots} (nice < 0 does not take one); ready: inputs already there (relative to the data dir);
    envs: built envs; root, blob: (disk id, GB free) for the root (outputs) and blobs (inputs), the same id when on
    one disk, and executors on one disk share the budget; root's free space already has each task's out_gb deducted
    and the outputs it has written added back; keep: GB that must stay free after inputs and outputs (the second
    item of machines.py budget); block(key, spec) -> why this executor will not take it this round (bundle cannot
    run it, smoke gate); took(key, spec): tell the gate it was taken; idle {kind: [dict(key, nice, out=its out_gb)]}:
    prepared but unclaimed tasks with no progress, the one most worth yielding first; when full, yield one per kind
    to make room for a more important task; busy: this executor holds tasks of its own (queued, running or not yet fetched),
    whose space comes back when they finish, so too little space is a wait ("disk"), not "noroom" (waiting will not help)."""

    def __init__(self, name, room, ready=(), envs=(), root=(None, 0.0), blob=None, keep=0, block=None, took=None, idle=None,
                 busy=False):
        self.name, self.room, self.ready, self.envs = name, dict(room), set(ready), set(envs)
        self.root, self.blob, self.keep, self.busy = root, blob or root, keep, busy
        self.block, self._took, self.idle = block, took, {k: list(v) for k, v in (idle or {}).items()}
        self.take, self.swaps = [], []  # tasks taken this round; [(yielded, swapped in)]

    def fit(self, t, sp, sizes, planned):
        """Can t go to this executor -> None (yes, and record it) or Why (why not). sizes {input: GB or None}; planned {disk:
        GB already planned this round}; space reserved for yielded tasks is added back."""
        k = kind_of(sp)
        if k not in self.room:
            return Why("worker", f"no {k} worker")
        envs = S.envs_of(sp)
        if not envs or not set(envs) <= self.envs:
            return Why("env", f"env {', '.join(sorted(set(envs) - self.envs)) or '(not set)'} not ready")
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
        same = self.blob[0] == self.root[0]
        left = self.root[1] - planned.get(self.root[0], 0.0) + back - out - (gb if same else 0.0)
        bleft = left if same else self.blob[1] - planned.get(self.blob[0], 0.0) - gb
        if min(left, bleft) < self.keep:
            return Why("disk" if self.busy else "noroom", f"no room (after {gb:.0f} GB input and {out:.0f} GB output, {min(left, bleft) + self.keep:.0f} GB left, "
                                  f"need to keep {self.keep:.0f} GB)")
        why = self.block(t["key"], sp) if self.block else None
        if why:
            return Why("block", why)
        planned[self.root[0]] = planned.get(self.root[0], 0.0) - back + out + (gb if same else 0.0)
        if not same:
            planned[self.blob[0]] = planned.get(self.blob[0], 0.0) + gb
        if swap:
            self.idle[k] = []  # one swap per kind per round
            self.swaps.append((swap, t))
        elif t["nice"] >= 0:
            self.room[k] -= 1
        self.ready |= set(send)
        self.take.append(t)
        if self._took:
            self._took(t["key"], sp)
        return None


def choose(tasks, sites, specs, held=None, sizes=None, only=None):
    """Tasks in the queue that can be sent (unclaimed, parseable, accepted by the plugin) -> pick an executor for each
    and record it in sites[name].take / swaps. specs {key: (recipe, spec)}; held: holders() result; sizes: {input: GB
    or None} (measured on the store, data_sizes); only: {key: dict(to=executor, restart=bool)} from taskq move / now --on (intents.only):
    that key goes only there (restart: progress elsewhere does not tie it). Order: nice, then half-done within the same nice, then
    queue order.
    -> dict(why={key: why it was not sent this round} (text for display),
    by_site={key: [(executor, that executor's reason)]} (the same reasons as data),
    nowhere=[keys whose every candidate skipped it for good (no failure skip that expires: retry_at)],
    noroom=[keys that fit on none of this round's available executors] (not full: waiting will not help, free space or
    lower out_gb),
    errors={key: error} (its spec or a plugin raised: that task is not sent, the others go on))."""
    held, sizes, only, planned, why, by_site, nowhere, noroom, errors = held or {}, sizes or {}, only or {}, {}, {}, {}, [], [], {}

    def one(t):
        rec, sp = specs[t["key"]]
        opts = places(rec, sp)
        if not opts:
            why[t["key"]] = f"no executor can take it (its place and {kind_of(sp)} workers do not intersect)"
            return
        o = only.get(t["key"])
        if o:
            if o["to"] not in opts:
                why[t["key"]] = f"moved to {o['to']}, which cannot take it (its place and {kind_of(sp)} workers allow {', '.join(opts)})"
                return
            opts = [o["to"]]
        skipped = set(t.get("skipped_by") or [])
        if set(opts) <= skipped:
            at = {n: v for n, v in (t.get("retry_at") or {}).items() if n in opts}
            if at:
                n = min(at, key=at.get)
                why[t["key"]] = f"every executor it can go to failed it; {n} may take it again at {time.strftime('%m-%d %H:%M', time.localtime(at[n]))}"
            else:
                nowhere.append(t["key"])
            return
        opts = [n for n in opts if n not in skipped]
        hs = None if o and o.get("restart") else held.get(t["key"])
        if hs:  # half-done goes only to the executor with progress (when it is paused and no longer an executor, holders drops it and it may start over elsewhere)
            opts = [n for n in opts if n in hs]
        live = [n for n in opts if n in sites]
        if not live:
            why[t["key"]] = f"candidates {', '.join(opts) or ', '.join(hs or [])} are all unavailable this round (unreachable or off)"
            return
        data = sp.get("inputs") or []
        live.sort(key=lambda n: not all(p in sites[n].ready for p in data))  # inputs already there first; the rest by preference
        fails = []
        for n in live:
            r = sites[n].fit(t, sp, sizes, planned)
            if r is None:
                break
            fails.append((n, r))
        else:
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


# ---------------- running ----------------
def sh(cmd, host=None, timeout=300):
    """Run a shell command on the hub (host=None) or another machine -> (exit code, output)."""
    rc, out, err = C.run(cmd, host, timeout)
    return rc, (out + err).strip()


def q(name, args, run=sh):
    """Add a task with queue/q on a pueue machine -> job id."""
    m = M.MACHINES[name]
    qp = shlex.quote(cfg.local("queue", "q")) if m["ssh"] is None else cfg.rel("queue", "q")  # local: absolute path in the core
    rc, out = run(f"cd {m['repo']} && {qp} {args}", m["ssh"])
    # with -p it prints only the job id, without it "New task added (id 118)." (accept both)
    hit = re.fullmatch(r"(?:New task added \(id )?(\d+)\)?\.?", out.strip().splitlines()[-1].strip()) if out.strip() else None
    if rc or not hit:
        raise RuntimeError(f"failed to add a task on {name}: {out[-200:]}")
    return int(hit.group(1))


def add(name, label, step, key, args, run=sh, **rec):
    """Record the task first (queue/common.py), then add it on that machine -> job id."""
    r = C.new_record(name, label, step, key, **rec)
    tid = q(name, args, run)
    C.set_record_id(r, tid)
    return tid


def then_check(cmd, label):
    """Command for one of the core's own pueue jobs (transfer data, fetch, archive) -> run a health check right after
    it finishes (successfully), without waiting for the next round; it shares the timer's lock, and this task counts
    as done in that check (health.py reads TASKQ_TASK_DONE). A check error does not fail the task. Without an entry
    (the entry setting) the command is returned as is."""
    return f"{cmd}{KICK_SEP}{shlex.quote(label)} bash {KICK} kick || true; }}" if KICK else cmd


KICK_SEP = " && { TASKQ_TASK_DONE="


# ---------------- Slurm top-up ----------------
def unclaimed(tq, device):
    """Number of unclaimed (free / stale) tasks in the queue whose device is this one."""
    return sum(1 for t in tq["tasks"] if t["state"] in UNCLAIMED and info(tq, t["key"])["spec"].get("device", "gpu") == device)


def training(tq):
    """Number of claimed (running) tasks in the queue that need a GPU."""
    return sum(1 for t in tq["tasks"] if t["state"] == S_CLAIMED and info(tq, t["key"])["spec"].get("device", "gpu") == "gpu")


def topup_plan(tq, counts, qos):
    """-> ([(QOS, time limit per part, parts to add)], why not). counts: {QOS: (queue cap or None, current parts, parts
    still queued)}. When this machine has GPU tasks (prepared but unclaimed, or running), fill each QOS quota so queued
    jobs keep accumulating queue time. How many run at once is up to the cluster QOS; extra jobs wait for running ones
    to finish, by which time that side has its ready tasks prepared; a worker that starts with no task waits IDLE_MAX and
    ends (the slurm plugin in consume.py). If neither exists, add nothing."""
    if not tq:
        return [], "cannot read the task queue"
    if not tq.get("enabled"):
        return [], "task queue is disabled"
    if tq.get("paused"):
        return [], "task queue paused after too many failures"
    if not unclaimed(tq, "gpu") and not training(tq):
        return [], "no GPU tasks in the queue (none prepared, none running)"
    if any(q not in counts for q in qos):
        return [], f"cannot read the job count for {next(q for q in qos if q not in counts)}"
    out = SL.distribute(qos, counts, sum((counts[q][0] or SL.SUBMIT_CAP) for q in qos), "gpu")
    return out, "" if out else "all QOS full"


def cpu_plan(tq, have, conf, free=None):
    """Worker jobs for CPU-only tasks -> ([(QOS, time limit, how many, "cpu")], why not). have: our queued and running
    CPU worker jobs; free: submit slots left (None = cannot read, add none)."""
    q, t, most = conf
    if not tq or not tq.get("enabled") or tq.get("paused"):
        return [], "task queue disabled or paused"
    if have is None or free is None:
        return [], "cannot read job counts"
    if not unclaimed(tq, "cpu"):
        return [], "no unclaimed CPU-only tasks"
    n = min(min(unclaimed(tq, "cpu"), most) - have, free)
    return ([(q, t, n, "cpu")], "") if n > 0 else ([], f"{have} already" if free > 0 else "no submit slots left")


def slurm_plan(tq, st, conf):
    """Worker jobs a Slurm machine should add -> ([(QOS, time limit, how many, worker kind)], why not). st: sites/slurm.py
    status; conf: sites/slurm.py's qos_of(machine) (gpu tops up GPU workers, cpu tops up CPU workers)."""
    subs, why = topup_plan(tq, st["counts"], conf["gpu"]) if conf.get("gpu") else ([], "")
    if conf.get("cpu"):
        csub, cwhy = cpu_plan(tq, st["cpu"], conf["cpu"], st["free"])
        subs += csub
        why = why if csub else "; ".join(x for x in (why, f"CPU: {cwhy}") if x)
    return subs, why


def pueue_plan(name, rs):
    """Workers a pueue machine should start -> (workers, why none, {problem id: alert}): each machines.py worker when it is inside
    its hours window, none is alive, it is not drained, and there is a staged unclaimed task of its kind. A previous one that
    failed is started again after the RETRY worker wait (the worker carries retry: why); once those restarts are used up it is
    an alert (pueue task id, state) until taskq retry worker."""
    if rs.get("jobs") is None:
        return [], "cannot read pueue", {}
    import events
    L, subs, why, failed, now = M.machine(name)["label"], [], [], {}, time.time()
    for w in M.workers(name):
        mine = PQ.tasks_of(w, rs["jobs"])
        retry = None
        if mine and mine[-1][2] == "Done" and mine[-1][3] not in ("Success", "Killed"):
            tid, state = mine[-1][0], mine[-1][3]
            done, tries = events.retries(proto.RETRY_WORKER + w["id"], name, now), proto.RETRY["worker"][3]
            at = done[-1] + proto.retry_wait("worker", len(done)) if done else now
            if len(done) >= tries:
                failed[proto.alert_id("site", name, "worker", w["id"])] = proto.alert(
                    f"{L} previous {w['id']} (pueue task {tid}) failed ({state}) after {len(done)} automatic restarts; check the pueue log over there,"
                    f" then taskq retry worker {name}/{w['name']}", worker=w["id"], start=False, retries=len(done))
                why.append(f"previous {w['id']} (pueue task {tid}) failed ({state}), restarts used up")
                continue
            if now < at:
                why.append(f"previous {w['id']} (pueue task {tid}) failed ({state}); started again from {time.strftime('%H:%M', time.localtime(at))}")
                continue
            retry = f"pueue task {tid} failed ({state}); restart {len(done) + 1} of {tries}"
        if any(j[2] != "Done" for j in mine):
            why.append(f"{w['id']} is running")
        elif switches.drained(name, w["name"]):
            why.append(f"{w['id']} is drained ({switches.why(switches.drained(name, w['name']))})")
        elif not M.working(name, w):
            why.append(f"{w['id']} is outside its hours window")
        elif not unclaimed(rs["taskq"], w["kind"]):
            why.append(f"no staged unclaimed {R.kname(w['kind'])}task over there for {w['id']}")  # an idle worker exits after 30 minutes; start one when work appears
        else:
            subs.append(dict(w, retry=retry) if retry else w)
    return subs, "; ".join(why), failed

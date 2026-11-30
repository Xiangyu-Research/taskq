#!/usr/bin/env python3
"""Tests for relay.py: per-check decisions (plan, assign, topup) with fake hub and remote state; the order results are moved
into the data dir (site_ops.place); an end-to-end run with a local store and a fake remote (site-slurm2, fake ssh and srun,
tunnel on 127.0.0.1); and single site_ops operations (view, list, ingest, drop with reference counting). Config is a copy of
testdata/ with temp roots and data dirs; bundled Python files are checked with the local bundle_check env, or the current Python.
Run: python3 queue/test_relay.py"""
import contextlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg as _cfg  # noqa: E402  core root and project repo root
QR = _cfg.rel("queue")  # queue/ under the repo root (scripts/taskq/queue when nested, queue in a standalone checkout)
BQ = _cfg.bundle_rel("queue")  # scheduler queue/ inside a bundle (always scripts/taskq/queue)
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402

fixture.use()
STATE_DIR = fixture.tmpdir(prefix="test_relay_state_")
os.environ["TASKQ_STATE"] = STATE_DIR  # local state (queue, jobs, ...) in a temp dir
import test_names as TN  # noqa: E402  (creates temp dir TN.TMP; TN.ROOT is the store data dir)

T = TN.TMP
HROOT = os.path.join(T, "hub_root")  # store (hub) root: store operations run the bundle here
RROOT = os.path.join(T, "remote")  # site-slurm2 root
CONDA = os.path.join(T, "conda")
CONF = os.path.join(T, "config")
shutil.copytree(fixture.CONFIG, CONF, ignore=shutil.ignore_patterns("__pycache__"))
with open(os.path.join(CONF, "machines.py")) as f:
    mt = re.sub(r"^FAKE = .*$", f"FAKE = {fixture.FIX!r}", f.read(), count=1, flags=re.M)
with open(os.path.join(CONF, "machines.py"), "w") as f:
    f.write(mt + f'\nMACHINES["hub"].update(root={HROOT!r}, data={TN.ROOT!r}, conda=({CONDA!r}, "base0"))\n'
            f'MACHINES["site-slurm2"].update(root={RROOT!r}, conda=({CONDA!r}, "pt"), transfer_job="-p test")\n')
os.environ["TASKQ_CONFIG"] = CONF

FAKE = os.path.join(T, "fake_ssh")
BIN = os.path.join(T, "bin")
os.makedirs(BIN)
PORT = fixture.free_port(14000, 20000)  # not from bind(0): see fixture.free_port
os.environ.update(RELAY_SSH=FAKE, TUNNEL_SSH=FAKE, TUNNEL_URL=f"http://127.0.0.1:{PORT}", TUNNEL_BIND=f"127.0.0.1:{PORT}",
                  TUNNEL_POLL="0.1", TUNNEL_LOCK=os.path.join(T, "lock"),
                  TASKQ_LAST=os.path.join(T, "last"),
                  PATH=BIN + ":" + os.environ["PATH"])

import cfg  # noqa: E402

cfg.use_config()
AUTO = cfg.settings()["auto"]
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
import mtab as M  # noqa: E402
import proto  # noqa: E402
import spec as S  # noqa: E402
import relay  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import relay_transfer as RT  # noqa: E402
import relay_bundle  # noqa: E402
import site_ops as SO  # noqa: E402
import hubstate as HS  # noqa: E402
import db as HDB  # noqa: E402

assert M.machine("hub")["root"] == HROOT and M.data() == TN.ROOT, "the copied config was not used"
NAME = "site-slurm2"
UNSET = " ".join(f"-u {v}" for v in proto.HUB_ONLY_ENV)
with open(FAKE, "w") as f:  # fake ssh: skip -o, answer -O check (down while the master_down file exists), run the rest locally (hub-only vars removed, as after a login)
    f.write(f'#!/bin/bash\nwhile [[ $1 == -o ]]; do shift 2; done\n[[ $1 == -O ]] && {{ [[ -e {T}/master_down ]] && exit 255; exit 0; }}\n'
            f'shift\ncd / && exec env {UNSET} bash -c "$*"\n')
os.chmod(FAKE, 0o755)
with open(os.path.join(BIN, "srun"), "w") as f:  # fake srun: skip options and run from the python3 / bash argument on
    f.write(f"#!{sys.executable}\nimport os,sys\na=sys.argv[1:]\n"
            f"open({os.path.join(T, 'srun_args')!r},'a').write(' '.join(a)+chr(10))\n"
            f"if os.path.exists({os.path.join(T, 'no_slot')!r}):\n    sys.stderr.write('srun: error: Unable to allocate resources: Immediate')\n    sys.exit(1)\n"
            "i=next(i for i,x in enumerate(a) if x.endswith('python3') or x=='bash')\nos.execvp(a[i],a[i:])\n")
os.chmod(os.path.join(BIN, "srun"), 0o755)
os.makedirs(os.path.join(CONDA, "bin"))
os.symlink(relay_bundle.check_python() or sys.executable, os.path.join(CONDA, "bin", "python3"))
Q = "hub"  # machine holding the hub queue (taskq.queue_host())
assert relay.taskq.queue_host() == Q


@contextlib.contextmanager
def sites_as(rows):
    """What relay last read on each executor (hubstate.sites) is exactly rows inside the block; put back after."""
    def put(d):
        db = HDB.connect(create=True)
        with HDB.tx(db):
            db.execute("DELETE FROM site")
        db.close()
        for n, r in d.items():
            HS.put_site(n, r)
    old = HS.sites()
    put(rows)
    try:
        yield
    finally:
        put(old)


def ok(msg):
    print("PASS:" + msg)


@contextlib.contextmanager
def patched(obj, **kw):
    """Temporarily replace attributes on obj and restore them on exit."""
    old = {k: getattr(obj, k) for k in kw}
    for k, v in kw.items():
        setattr(obj, k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            setattr(obj, k, v)


def paused_as(*names):
    """Machines names count as paused (taskq pause)."""
    return patched(M, paused=lambda n, t=None: "test" if n in names else None)


def jobs_qos(name, **qos):
    """name's jobs with these kinds' qos replaced (None removes it)."""
    j = {k: dict(v) for k, v in M.MACHINES[name]["jobs"].items()}
    for k, q in qos.items():
        if q is None:
            j[k].pop("qos", None)
        else:
            j[k]["qos"] = q
    return j


@contextlib.contextmanager
def mpatch(name, **kw):
    """Temporarily change machine table entry name (a None value removes that field)."""
    m0 = dict(M.MACHINES[name])
    M.MACHINES[name].update({k: v for k, v in kw.items() if v is not None})
    for k in [k for k, v in kw.items() if v is None]:
        M.MACHINES[name].pop(k, None)
    try:
        yield
    finally:
        M.MACHINES[name].clear()
        M.MACHINES[name].update(m0)


@contextlib.contextmanager
def pdict(d, **kw):
    """Temporarily change a dict (the auto setting)."""
    d0 = dict(d)
    d.update(kw)
    try:
        yield
    finally:
        d.clear()
        d.update(d0)


# ---------------- 1. decisions ----------------
def test_resident_worker():
    g1, g0, cw = M.workers("site-res")
    assert (g1["id"], g0["id"], cw["id"], cw["kind"]) == ("site-res-gpu1", "site-res-gpu0", "site-res-cpu", "cpu"), (g1, g0, cw)
    wj = lambda w, state, id=3, rc=None: dict(id=id, name=w["id"], state=state, rc=rc, started=time.time() - 600, ended=None)  # noqa: E731
    ids = lambda subs: [w["id"] for w in subs]  # noqa: E731
    ready = dict(tasks=[dict(key="a/x/0", state="free"), dict(key="a/x/1", state="claimed")])
    none = dict(tasks=[dict(key="a/x/1", state="claimed")])
    nocpu = f"no staged unclaimed CPU task over there for {cw['id']}"
    assert relay.topup("site-res", dict(jobs=None, taskq=ready)) == ([], "cannot read its workers' jobs", {})
    subs, why, _ = relay.topup("site-res", dict(jobs=[], taskq=ready))
    assert ids(subs) == [g1["id"], g0["id"]] and why == nocpu, (subs, why)
    subs, why, _ = relay.topup("site-res", dict(jobs=[wj(g1, "running")], taskq=ready))
    assert ids(subs) == [g0["id"]] and why == f"{g1['id']} is running; {nocpu}", (subs, why)
    for state in ("stopped", "lost", "done"):
        subs, why, failed = relay.topup("site-res", dict(jobs=[wj(g1, state, rc=0), dict(wj(g0, "running"), name="other")], taskq=ready))
        assert ids(subs) == [g1["id"], g0["id"]] and not subs[0].get("retry") and not failed, (state, subs, why)
    subs, _, _ = relay.topup("site-res", dict(jobs=[wj(g1, "failed", id=2, rc=1), wj(g1, "running", id=4)], taskq=ready))
    assert ids(subs) == [g0["id"]], subs
    import events
    gone = [wj(g1, "failed", rc=1)]
    with patched(events, retries=lambda k, site, now=None: []):
        subs, why, failed = relay.topup("site-res", dict(jobs=gone, taskq=ready))
    assert ids(subs) == [g1["id"], g0["id"]] and subs[0]["retry"] == "its job 3 exited 1; restart 1 of 3" and not failed, (subs, why, failed)
    with patched(events, retries=lambda k, site, now=None: [time.time() - 60] if k == proto.RETRY_WORKER + g1["id"] else []):
        subs, why, failed = relay.topup("site-res", dict(jobs=gone, taskq=ready))
    assert ids(subs) == [g0["id"]] and why.startswith(f"{g1['id']} failed (its job 3 exited 1); started again from") and not failed, (subs, why)
    with patched(events, retries=lambda k, site, now=None: [time.time() - 3 * 86400 + 60] * 3):
        subs, why, failed = relay.topup("site-res", dict(jobs=gone, taskq=ready))
    fid = f"site:site-res:worker:{g1['id']}"
    assert ids(subs) == [g0["id"]] and list(failed) == [fid] and failed[fid]["data"] == dict(worker=g1["id"], start=False, retries=3) \
        and "after 3 automatic restarts" in failed[fid]["msg"] and "taskq jobs log 3 site-res" in failed[fid]["msg"] \
        and f"taskq retry worker site-res/{g1['name']}" in failed[fid]["msg"], failed
    ok("resident executor (site-res): each worker in the machine table is judged by its newest job; start one only when none runs (stopped, lost or done:"
       " nothing to wait for); a failed one is started again after the WORKER_WAITS wait (carrying why), and once those restarts are used up it is"
       " an alert pointing at taskq jobs log and taskq retry worker")
    gpu_none = "; ".join(f"no staged unclaimed task over there for {w['id']}" for w in (g1, g0))
    assert relay.topup("site-res", dict(jobs=[], taskq=none)) == ([], f"{gpu_none}; {nocpu}", {})
    assert relay.topup("site-res", dict(jobs=[wj(g1, "done", rc=0)], taskq=none)) == ([], f"{gpu_none}; {nocpu}", {})
    ok("resident executor: no worker is started without such a staged task (an idle exit is not a failure), and one starts when work appears")
    cpu = dict(tasks=[dict(key="e/x/0", state="free", spec=dict(device="cpu")), dict(key="a/x/1", state="claimed")])
    subs, why, _ = relay.topup("site-res", dict(jobs=[], taskq=cpu))
    assert ids(subs) == [cw["id"]] and why == gpu_none, (subs, why)
    with patched(events, retries=lambda k, site, now=None: [time.time()] * 3):
        subs, why, _ = relay.topup("site-res", dict(jobs=[wj(cw, "failed", id=5, rc=1)], taskq=dict(tasks=cpu["tasks"] + ready["tasks"][:1])))
    assert ids(subs) == [g1["id"], g0["id"]] and why == f"{cw['id']} failed (its job 5 exited 1), restarts used up", (subs, why)
    ok("resident executor: a CPU worker only looks at pure CPU tasks")


def test_slurm_topup_ready():
    two = dict(enabled=True, tasks=[dict(key="a/x/0", state="free"), dict(key="a/x/1", state="free"), dict(key="a/x/2", state="claimed")])
    probe = lambda out: (lambda name, cmd: (0, out, ""))  # noqa: E731
    q = next(iter(M.machine(NAME)["jobs"]["gpu"]["qos"]))
    keep = M.machine(NAME)["jobs"]["gpu"]["qos"][q][1]
    subs, _, _ = relay.topup(NAME, dict(taskq=two), run=probe(f"QOS|{q}|10|0|0\n"))
    assert [n for _, _, n, _ in subs] == [10 - keep] and subs[0][3] == "gpu", subs
    subs, why, _ = relay.topup(NAME, dict(taskq=two), run=probe(f"QOS|{q}|10|{10 - keep}|2\n"))
    assert subs == [] and "full" in why
    subs, why, _ = relay.topup(NAME, dict(taskq=dict(enabled=True, tasks=[])), run=probe(f"QOS|{q}|10|0|0\n"))
    assert subs == [] and "no GPU tasks in the queue" in why
    assert relay.topup(NAME, dict(taskq=two), run=lambda n, c: (1, "", "ssh down")) == ([], "cannot read job counts", {})
    ok("Slurm executor (site-slurm2): with tasks, fill the quota (to build queue time); submit nothing when full, without tasks, or when job counts cannot be read")
    cpu = dict(enabled=True, tasks=[dict(key="e/x/0", state="free", spec=dict(device="cpu"))])
    subs, why, _ = relay.topup(NAME, dict(taskq=cpu), run=probe(f"QOS|{q}|10|0|0\n"))
    assert subs == [] and "CPU" not in why, (subs, why)
    with mpatch("site-slurm", jobs=jobs_qos("site-slurm", gpu={"long": ("3-00:00:00", 0)})):
        subs, why, _ = relay.topup("site-slurm", dict(taskq=cpu), run=probe("QOS|long|10|0|0\nCPU|0\nALL|10|3\n"))
        assert subs == [("normal", "08:00:00", 1, "cpu")], (subs, why)
        subs, why, _ = relay.topup("site-slurm", dict(taskq=dict(two, tasks=two["tasks"] + cpu["tasks"])), run=probe("QOS|long|10|0|0\nCPU|1\nALL|10|3\n"))
        assert subs == [("long", "3-00:00:00", 10, "gpu")] and "CPU: 1 already" in why, (subs, why)
    with mpatch("site-slurm", jobs=jobs_qos("site-slurm", cpu=None)):
        subs, why, _ = relay.topup("site-slurm", dict(taskq=cpu), run=probe("QOS|long|10|0|0\n"))
        assert subs == [] and "CPU" not in why, (subs, why)
    with mpatch(NAME, jobs=jobs_qos(NAME, gpu=None)):
        assert relay.topup(NAME, dict(taskq=two), run=probe("")) == ([], "no jobs kind has a qos in the machine table", {})
    ok("Slurm executor: a cpu jobs kind with a qos (site-slurm) submits CPU workers for pure CPU tasks; without that qos it does not; "
       "a machine whose jobs kinds have no qos submits nothing")


def mtask(key, state="claimed", worker=NAME, nice=5, since=1000.0, order=1, inputs=None, **kw):
    return dict(dict(key=key, state=state, worker=worker, nice=nice, order=order, since=since, note="",
                     spec=dict(env="base", inputs=inputs or [f"prepared/{key.split('/')[0]}"], device="gpu", place=None),
                     skipped_by=[]), **kw)


def rtask(key, state, worker=None):
    return dict(key=key, state=state, worker=worker, nice=5, order=1, note="", failures=0, spec=dict(out=f"out/{key}"))


def record(k, **kw):
    return dict(dict(recipe="toy", params={}, inputs=[f"prepared/{k.split('/')[0]}"], views=[f"prepared/{k.split('/')[0]}"],
                     outs=[f"out/{k}"]), **kw)


def hjob(step, key, state, id=7, started=2000.0, rc=None, ended=None):
    """A hub job (queue/jobs.py dict) of step for key; an ended one ended now unless ended is given."""
    return dict(id=id, name=f"{step}:{key}", step=step, key=key, to=NAME, label=step, cmd="true", cwd="/", pid=None, started=started,
                state=state, rc=dict(done=0, failed=1, stopped=143).get(state) if rc is None else rc,
                ended=None if state in ("running", "lost") else time.time() if ended is None else ended,
                stop=started + 30 if state == "stopped" else None)


def S0(mt, hub_jobs=()):
    return dict(taskq={Q: dict(enabled=True, tasks=mt)}, jobs={M.hub(): list(hub_jobs)}, ok={M.hub(): True},
                src={n: dict(tasks={}) for n in M.executors()})


def keymap(*keys, name=NAME):
    return dict(keys={name: {k: record(k) for k in keys}})


def ops(acts):
    return sorted((a["op"], a["key"]) for a in acts)


def RS(*ts, **kw):
    """Remote state (remote_status result): ts are tasks in the remote queue."""
    return dict(dict(taskq=dict(tasks=list(ts), paused=kw.pop("paused", False)), tasks=kw.pop("tasks", {}), free=500e9, out_used=0,
                     envs_ok={}, bundle=None), **kw)


def test_plan():
    K = A = "D1_x/tr/0"
    st = keymap(K)

    acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "claimed", "123")), st)
    assert ops(acts) == [("beat", K)] and not stuck, acts
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("beat", K)], acts
    ok("queued and running over there → only beat")
    acts, _ = relay.plan(S0([mtask(K, nice=-101)]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("beat", K), ("rnice", K)] and [a for a in acts if a["op"] == "rnice"][0]["nice"] == -101, acts
    acts, _ = relay.plan(S0([mtask(K, nice=-101)]), NAME, RS(rtask(A, "done")), st)
    assert "rnice" not in [a["op"] for a in acts], acts
    calls = []
    old_rtq = RM.rtq
    RM.rtq = lambda name, args, timeout=180, input=None: calls.append(args) or (0, "")
    try:
        msgs = relay.execute(NAME, [dict(op="rnice", key=K, rkey=A, nice=-101)], S0([mtask(K)]))
    finally:
        RM.rtq = old_rtq
    assert calls == [f"set-nice --nice -101 -- {A}"] and "nice -101" in msgs[0], (calls, msgs)
    calls.clear()
    RM.rtq = lambda name, args, timeout=180, input=None: calls.append(args) or (0, "")
    try:
        with patched(relay, hub_nice=lambda k: -102):
            msgs = relay.execute(NAME, [dict(op="rnice", key=K, rkey=A, nice=-101)], S0([mtask(K)]))
    finally:
        RM.rtq = old_rtq
    assert calls == [] and "after this pass read it" in msgs[0], (calls, msgs)
    ok("the hub queue's nice changed after the check read it (taskq nice set it over there meanwhile) → not set back")
    with patched(relay.taskq, read_tasks=lambda: [dict(key=K, nice=-3)]):
        assert relay.hub_nice(K) == -3 and relay.hub_nice("other") is None
    with patched(relay.taskq, read_tasks=lambda: (_ for _ in ()).throw(SystemExit("bad lines"))):
        assert relay.hub_nice(K) is None
    ok("hub_nice: the hub queue as it is now; not there or unreadable → None (rnice goes ahead as planned)")
    ok("nice changed in the hub queue → follow over there (set-nice); done ones are not changed")

    sj = lambda state, **kw: hjob("relay_stage", K, state, **kw)  # noqa: E731
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("stage", K)], acts
    acts, stuck = relay.plan(S0([mtask(K)], [sj("running")]), NAME, RS(), {})
    assert ops(acts) == [("beat", K)] and not stuck, acts
    acts, stuck = relay.plan(S0([mtask(K)], [sj("failed")]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("stage", K)] and not stuck, (acts, stuck)
    f3 = [sj("failed", id=i) for i in (5, 6, 7)]
    acts, stuck = relay.plan(S0([mtask(K)], f3), NAME, RS(), {})
    msg = stuck.get(f"relaystage:{K}", {}).get("msg", "")
    assert ops(acts) == [("beat", K)] and "exit 1" in msg and "taskq jobs log 7;" in msg and f"taskq retry {K} " in msg, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K)], [sj("stopped")]), NAME, RS(), {})
    assert ops(acts) == [("beat", K)] and "stopped by hand" in stuck[f"relaystage:{K}"]["msg"], (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K)], [sj("failed", started=10.0)]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("stage", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K)], f3), NAME, RS(), dict(bundle_since=3000.0))
    assert ops(acts) == [("beat", K), ("stage", K)] and not stuck, (acts, stuck)
    for js in ([sj("lost")], [sj("failed", id=5), sj("failed", id=6), sj("lost")]):
        acts, stuck = relay.plan(S0([mtask(K)], js), NAME, RS(), {})
        assert ops(acts) == [("beat", K), ("stage", K)] and not stuck, (js, acts, stuck)
    ok("not staged yet → start staging; staging → wait; failure → start again, after 3 or when stopped by hand → alert (taskq jobs log, taskq retry) "
       "and keep the claim; jobs from before the claim do not count; failures before the code last changed (bundle_since) do not count; "
       "a lost job (the hub restarted under it) → start again at once, not counted as a failure")
    now = time.time()
    ns = lambda ended: sj("failed", rc=relay.NOSLOT_RC, started=now - 1800, ended=ended)  # noqa: E731
    acts, stuck = relay.plan(S0([mtask(K, since=now - 3600)], [ns(now - proto.STAGE_RETRY - 60)]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("stage", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K, since=now - 3600)], [ns(now - 60)]), NAME, RS(), {})
    assert ops(acts) == [("beat", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K, since=now - 4 * 3600)], [ns(now - proto.STAGE_RETRY - 60)]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("stage", K)] and f"site:{NAME}:stage" in stuck, (acts, stuck)
    ok("staging found no slot (exit stage_later) → staged again STAGE_RETRY after it ended, without alerting; alert only after 3 hours of claims without a slot")

    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("beat", K), ("fetch", K)], acts
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(dict(rtask(A, "done", "123"), beat=time.time() - 60)), st)
    assert ops(acts) == [("beat", K)], acts
    ok("done marker exists and the worker still claims it (the command is still writing results) → only beat, no fetch")
    for kw in (dict(beat=time.time() - 3600), dict(beat=time.time() - 3600, task_log_age=3600), dict()):
        acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(dict(rtask(A, "done", "123"), **kw)), st)
        assert ops(acts) == [("beat", K), ("fetch", K)], (kw, acts)
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(dict(rtask(A, "done", "123"), beat=time.time() - 3600, task_log_age=30)), st)
    assert ops(acts) == [("beat", K)], acts
    ok("done marker with an expired claim (worker died without releasing) → fetch as usual; old heartbeat but the log is still being written → still claimed")
    fj = lambda state, id=8, **kw: hjob("relay_fetch", K, state, id=id, **kw)  # noqa: E731
    acts, stuck = relay.plan(S0([mtask(K)], [fj("running")]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("beat", K)] and not stuck, acts
    acts, stuck = relay.plan(S0([mtask(K)], [fj("failed")]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("beat", K), ("fetch", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K)], [fj("failed", id=i) for i in (8, 9, 10)]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("beat", K)] and f"relayfetch:{K}" in stuck, (acts, stuck)
    ok("done over there → start one fetch; fetching → wait; failure → start again, alert after 3")

    acts, _ = relay.plan(S0([mtask(K, "done")]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("drop", K), ("release", K)], acts
    fdone = [fj("done")]
    acts, _ = relay.plan(S0([mtask(K, "done")], fdone), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("drop", K), ("release", K)], acts
    acts, stuck = relay.plan(S0([mtask(K, "done")], [fj("running")]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("beat", K)] and not stuck, acts
    acts, stuck = relay.plan(S0([mtask(K, "done")], [fj("failed")]), NAME, RS(rtask(A, "done")), st)
    assert ops(acts) == [("beat", K)] and f"relayfetch:{K}" in stuck, (acts, stuck)
    ok("hub queue says done (the store has it) → release and drop the remote task and results; fetch/archive still running → wait; failure → alert without dropping")

    import common as C
    old_lookup, old_down = RT.lookup, C.backup_down
    RT.lookup = lambda k: dict(archive=True)
    aj = lambda state: hjob("relay_archive", K, state, id=9)  # noqa: E731
    try:
        C.backup_down = lambda ok=None: "site-slurm checks paused (down)"
        acts, stuck = relay.plan(S0([mtask(K, "done")], [fj("failed")]), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("beat", K)] and f"relayfetch:{K}" in stuck, (acts, stuck)
        acts, stuck = relay.plan(S0([mtask(K, "done")], fdone), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("drop", K), ("release", K)] and not stuck, (acts, stuck)
        assert "not archived" in [a for a in acts if a["op"] == "release"][0]["why"], acts
        C.backup_down = lambda ok=None: "site-slurm unreachable this time" if ok is not None else None
        acts, stuck = relay.plan(S0([mtask(K, "done")], fdone), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("beat", K), ("drop", K)] and not stuck, (acts, stuck)
        C.backup_down = lambda ok=None: None
        acts, stuck = relay.plan(S0([mtask(K, "done")], fdone), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("archive", K), ("beat", K), ("drop", K)] and not stuck, (acts, stuck)
        acts, stuck = relay.plan(S0([mtask(K, "done")], fdone + [aj("running")]), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("beat", K)] and not stuck, (acts, stuck)
        acts, _ = relay.plan(S0([mtask(K, "done")], fdone + [aj("done")]), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("drop", K), ("release", K)], acts
        assert ", archived" in [a for a in acts if a["op"] == "release"][0]["why"], acts
        acts, stuck = relay.plan(S0([mtask(K, "done")], fdone + [aj("failed")]), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [("beat", K), ("drop", K)] and f"relayfetch:{K}" in stuck, (acts, stuck)
    finally:
        RT.lookup, C.backup_down = old_lookup, old_down
    ok("tasks to archive: once the store has them, drop the remote ones; when the backup machine is usable, queue archive separately (relay_archive) and release only after it succeeds; archive failure → alert and keep the claim; "
       "backup machine paused → release without archive; only unreachable this time → wait; a separate fetch failure → alert")

    import events
    quiet = dict(retries=lambda k, site, now=None: [], failed_keys=lambda site, since: set())
    with patched(relay.events, **quiet):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "failed")), st)
        al = stuck.get(f"site:{NAME}:fail:{K}") or {}
        assert ops(acts) == [("beat", K)] and al["data"]["cls"] == "error" and f"taskq retry {K}" in al["msg"] and f"taskq move {K} --to" in al["msg"], (acts, stuck)
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "bad")), st)
        rel = [a for a in acts if a["op"] == "release"]
        assert ops(acts) == [("drop", K), ("release", K)] and not rel[0].get("skip") and not rel[0].get("failed") and not stuck, (acts, stuck)
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "claimed", "123"), paused=True), st)
        assert not [i for i in stuck if i.startswith(f"site:{NAME}:fail")], stuck
    ok("remote FAIL of a class not in RETRY_CLASSES (error here): keep the claim and alert site:<name>:fail:<key> at once (taskq retry, taskq move);"
       " bad (its queue cannot read the spec): hand back without a failure and drop; a queue refusing claims raises no failure alert")

    nf = lambda acts: [o for o in ops(acts) if o[0] != "failtail"]  # noqa: E731

    def failed_at(ago, lines=("Traceback", "RuntimeError: CUDA out of memory")):
        return dict(rtask(A, "failed"), fail_tail=dict(time=time.strftime("%F %T", time.localtime(time.time() - ago)), lines=list(lines)))
    first = proto.RETRY_WAITS[0]
    with patched(relay.events, **quiet):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(first + 60)), st)
        assert nf(acts) == [("beat", K), ("forget", K)] and not stuck and "(oom)" in acts[-1]["why"] and "retry 1 of 3" in acts[-1]["why"], (acts, stuck)
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(first - 60)), st)
        assert nf(acts) == [("beat", K)] and not stuck, (acts, stuck)
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(first + 60, ("Traceback", "FileNotFoundError: x"))), st)
        assert nf(acts) == [("beat", K)] and stuck[f"site:{NAME}:fail:{K}"]["data"]["cls"] == "missing", (acts, stuck)
        killed = dict(failed_at(first + 60, ()), fail_tail=dict(failed_at(first + 60)["fail_tail"], lines=[], why="killed by SIGTERM (exit code 143)"))
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(killed), st)
        assert nf(acts) == [("beat", K), ("forget", K)] and "(killed)" in acts[-1]["why"], (acts, stuck)
    with patched(relay.events, retries=lambda k, site, now=None: [time.time() - 600], failed_keys=lambda site, since: set()):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(10 * 3600)), st)
    assert nf(acts) == [("beat", K)] and not stuck, (acts, stuck)
    t3 = [time.time() - 9 * 3600, time.time() - 6 * 3600, time.time() - 3 * 3600]
    with patched(relay.events, retries=lambda k, site, now=None: t3, failed_keys=lambda site, since: set()):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(first + 60)), st)
    al = stuck.get(f"site:{NAME}:fail:{K}") or {}
    assert nf(acts) == [("beat", K)] and "after 3 automatic retries" in al.get("msg", "") and al["data"]["cls"] == "oom" \
        and f"taskq retry {K}" in al["msg"], (acts, stuck)
    sent, logged, dropped = [], [], []
    fg = [dict(op="forget", key=K, rkey=A, why="w")]
    hubq = type("Q", (), dict(drop=lambda self, kind, k: dropped.append((kind, k))))()
    with patched(relay.RM, rtq=lambda n, args, **kw: sent.append(args) or (0, "")), patched(events, add=lambda *a, **kw: logged.append(kw)), \
            patched(relay.taskq, ST=lambda: hubq):
        msgs = relay.execute(NAME, fg, S0([]))
    assert sent == [f"forget -- {A}"] and [(kw["kind"], kw["key"], kw["site"]) for kw in logged] == [(proto.EV_RETRY, K, NAME)] \
        and dropped == [("failtail", K)], (sent, logged, dropped, msgs)
    ok("remote FAIL of a class in RETRY_CLASSES (oom; killed, also from the reason): after each RETRY_WAITS wait from the failure or the last"
       " retry, forget there, drop the hub's copy of the failure record and log a retry event; before the wait nothing; missing: alert at once;"
       " after the last retry an alert naming the class and taskq retry")

    why = "RuntimeError: CUDA out of memory"
    tail = dict(time="2026-11-27 08:00:00", job="w9", log="x.log", machine=None,
                lines=["step 1", why, "2026-11-27 08:00:00 " + proto.LOG_ENDED_FMT % (1, "after 3 s")])
    rf = dict(rtask(A, "failed"), fail_tail=tail)
    with patched(relay.events, **quiet):
        acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
        ft = [a for a in acts if a["op"] == "failtail"]
        assert ops(acts) == [("beat", K), ("failtail", K), ("forget", K)] and ft[0]["tail"]["machine"] == NAME and ft[0]["tail"]["lines"] == tail["lines"], acts
        acts, _ = relay.plan(S0([dict(mtask(K), fail_tail=dict(tail, machine=NAME))]), NAME, RS(rf), st)
        assert "failtail" not in [a["op"] for a in acts], acts
    with patched(relay.events, retries=lambda k, site, now=None: [time.time() - 3600 * 9] * 3, failed_keys=lambda site, since: set()):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
    al = stuck[f"site:{NAME}:fail:{K}"]
    assert ops(acts) == [("beat", K), ("failtail", K)] and why in al["msg"] and f"taskq show {K}" in al["msg"] and al["data"]["why"] == why, (acts, al)
    import plain
    assert f"({why})" in plain.problem(f"site:{NAME}:fail:{K}", al), plain.problem(f"site:{NAME}:fail:{K}", al)
    wrote, logged = [], []
    with patched(relay.taskq, write_fail_tail=lambda k, r: wrote.append((k, r)) or True), patched(events, add=lambda *a, **kw: logged.append((a, kw))):
        relay.execute(NAME, ft, S0([]))
    assert wrote == [(K, ft[0]["tail"])] and [kw["kind"] for _, kw in logged] == [proto.EV_FAILED] and logged[0][1]["data"] == dict(why=why, cls="oom") \
        and logged[0][0][1].endswith(why), (wrote, logged)
    logged = []
    with patched(relay.taskq, write_fail_tail=lambda k, r: False), patched(events, add=lambda *a, **kw: logged.append((a, kw))):
        msgs = relay.execute(NAME, ft, S0([]))
    assert not logged and any("could not record" in m for m in msgs), (logged, msgs)
    txt = relay.taskq.queue_text(dict(enabled=True, tasks=[dict(rf, spec=None, nice=0, failures=1)]))
    assert f"; last failure: {why}" in txt, txt
    ok("a failure over there: its record (the end of its log) is copied into the hub queue once (failtail) and logged as a failure event when"
       " the copy is written; named in the alert and site status")

    put, pushed = [], []
    many = dict(retries=lambda k, site, now=None: [], failed_keys=lambda site, since: {"x/1", "x/2"})
    with patched(relay.events, **many), patched(relay.switches, get=lambda *a, **kw: None):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
    dr = [a for a in acts if a["op"] == "drain"]
    assert dr and dr[0]["key"] == NAME and dr[0]["why"].startswith("3 different tasks failed here") and K in dr[0]["why"] \
        and f"site:{NAME}:drained" in stuck, (acts, stuck)
    with patched(relay.events, retries=lambda k, site, now=None: [], failed_keys=lambda site, since: {"x/1"}), patched(relay.switches, get=lambda *a, **kw: None):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
    assert "drain" not in [a["op"] for a in acts] and f"site:{NAME}:drained" not in stuck, (acts, stuck)
    for by, shown in ((proto.DRAIN_BY, True), ("someone", False)):
        with patched(relay.events, **many), patched(relay.switches, get=lambda *a, **kw: dict(by=by, why="w")):
            acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
        assert "drain" not in [a["op"] for a in acts] and (f"site:{NAME}:drained" in stuck) == shown, (by, acts, stuck)
    with patched(relay.switches, put=lambda *a, **kw: put.append((a, kw))), patched(relay, push_switches=lambda *a, **kw: pushed.append(kw) or (["pushed"], {})):
        msgs = relay.execute(NAME, [dict(op="drain", key=NAME, why="w")], S0([]))
    assert put == [(("drain", NAME, "soft"), dict(why_="w", who=proto.DRAIN_BY))] and pushed == [dict(now=True)] and "pushed" in msgs, (put, pushed, msgs)
    txt = plain.problem(f"site:{NAME}:drained", dict(msg="m", data={}))
    assert f"taskq drain {NAME} --clear" in txt, txt
    ok("DRAIN_FAILS different tasks failing on one executor within DRAIN_WINDOW (this pass's included): a soft drain switch by the relay with"
       " the reason, pushed at once, and a pushed problem site:<name>:drained while that drain stands; fewer, or already drained: no new drain")

    ri = dict(rtask(A, "input"), input_since=5000.0)
    acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(ri), st)
    assert ops(acts) == [("beat", K), ("restage", K)] and not stuck, acts
    rj = lambda state, id=9, started=6000.0: hjob("relay_stage", K, state, id=id, started=started)  # noqa: E731
    acts, stuck = relay.plan(S0([mtask(K)], [rj("running")]), NAME, RS(ri), st)
    assert ops(acts) == [("beat", K)] and not stuck, acts
    acts, stuck = relay.plan(S0([mtask(K)], [rj("failed")]), NAME, RS(ri), st)
    assert ops(acts) == [("beat", K), ("restage", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K)], [rj("failed", id=i) for i in (9, 10, 11)]), NAME, RS(ri), st)
    assert ops(acts) == [("beat", K)] and f"relaystage:{K}" in stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K)], [rj("failed", started=1500.0)]), NAME, RS(ri), st)
    assert ops(acts) == [("beat", K), ("restage", K)] and not stuck, (acts, stuck)
    added = []
    msgs = relay.execute(NAME, [dict(op="restage", key=K)], S0([mtask(K)]), run_add=lambda *a: added.append(a) or 77)
    step, k_, cmd, to, label = added[0]
    assert (step, k_, to) == ("relay_stage", K, NAME) and "relay.py stage" in cmd and "--no-add" in cmd and "--nice" not in cmd \
        and "restage" in label and "restage" in msgs[0] and f"{M.hub()} job 77" in msgs[0], (added, msgs)
    ok("remote side reports missing inputs → start a restage as a hub job (stage --no-add: only missing ones, clear the marker); restaging → wait; "
       "failure → start again, alert after 3; jobs from before the marker do not count")

    def busy(*a):
        raise relay.jobs.Busy("running")
    st_ = {}
    msgs = relay.execute(NAME, [dict(op="fetch", key=K)], S0([mtask(K)]), run_add=busy, stuck=st_)
    assert not st_ and "it was running already" in msgs[0], (st_, msgs)
    ok("a hub job of that step and key already running → said so, no alert")

    def fail_add(*a, **k):
        raise RuntimeError("adding a hub task FAIL: git fetch failed")
    st_ = {}
    msgs = relay.execute(NAME, [dict(op="restage", key=K), dict(op="fetch", key=K)], S0([mtask(K)]), run_add=fail_add, stuck=st_)
    assert set(st_) == {f"relayadd:{NAME}:relay_stage:{K}", f"relayadd:{NAME}:relay_fetch:{K}"} and len(msgs) == 2 and all("failed" in m for m in msgs), (st_, msgs)
    import plain
    assert "Could not queue" in plain.problem(next(iter(st_)), dict(msg=st_[next(iter(st_))]["msg"], data=st_[next(iter(st_))]["data"])), st_
    ok("failing to queue staging or fetch on the hub → alert relayadd (retried next pass) and keep running later actions")

    acts, _ = relay.plan(S0([mtask(K, "stopped")]), NAME, RS(rtask(A, "claimed", "123")), st)
    assert ops(acts) == [("beat", K), ("rstop", K)], acts
    acts, _ = relay.plan(S0([mtask(K, "stopped")]), NAME, RS(rtask(A, "stopped", "123")), st)
    assert ops(acts) == [("beat", K)], acts
    acts, _ = relay.plan(S0([mtask(K, "stopped")]), NAME, RS(rtask(A, "stopped")), st)
    assert ops(acts) == [("release", K)], acts
    acts, _ = relay.plan(S0([mtask(K, "stopped", worker=None)]), NAME, RS(rtask(A, "stopped")), st)
    assert ops(acts) == [], acts
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(rtask(A, "stopped")), st)
    assert ops(acts) == [("beat", K), ("rresume", K)], acts
    ok("stopped in the hub queue → stop over there and release once it no longer claims it; claimed again → resume over there")
    acts, _ = relay.plan(S0([mtask(K, "stopped")]), NAME, RS(), {})
    assert ops(acts) == [("release", K)], acts
    acts, stuck = relay.plan(S0([mtask(K, "stopped")], [sj("running")]), NAME, RS(), {})
    assert ops(acts) == [("beat", K)] and not stuck, (acts, stuck)
    for done in (sj("done"), sj("failed", rc=relay.NOSLOT_RC), sj("failed"), sj("stopped"), sj("lost")):
        acts, stuck = relay.plan(S0([mtask(K, "stopped")], [done]), NAME, RS(), {})
        assert ops(acts) == [("release", K)] and not stuck, (done, acts, stuck)
    acts, _ = relay.plan(S0([mtask(K, "stopped")], [sj("running")]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("beat", K), ("rstop", K)], acts
    ok("stopped in the hub queue while its staging runs → keep the claim (a task the staging still adds is then stopped from here); "
       "staging ended and nothing over there → release; added over there after all → stop it there")

    acts, _ = relay.plan(S0([mtask(K, "free", worker=None)]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("rstop", K)], acts
    acts, _ = relay.plan(S0([mtask(K, "done", worker=None)]), NAME, RS(rtask(A, "stopped")), st)
    assert ops(acts) == [("drop", K)], acts
    acts, _ = relay.plan(S0([mtask(K, "free", worker=None)]), NAME, RS(rtask(A, "stopped")), st)
    assert ops(acts) == [("drop", K)], acts
    acts, _ = relay.plan(S0([mtask(K, "free", worker=None)]), NAME, RS(rtask(A, "stopped"), tasks={A: dict(final=False, resumable=True)}), st)
    assert ops(acts) == [], acts
    acts, stuck = relay.plan(S0([]), NAME, RS(rtask("D999_zz/tr/0", "free")), st)
    assert ops(acts) == [] and list(stuck) == [f"site:{NAME}:orphan:D999_zz/tr/0"], stuck
    acts, stuck = relay.plan(S0([mtask(K, "claimed", "other")]), NAME, RS(rtask(A, "claimed", "123")), st)
    assert ops(acts) == [] and list(stuck) == [f"site:{NAME}:orphan:{K}"], stuck
    ok("present over there but not assigned to it: do not let it run; drop when the hub queue is done, or resumed unassigned while the remote side has no progress; unmapped or running ones alert site:<name>:orphan")

    for state in ("free", "stopped"):
        acts, stuck = relay.plan(S0([mtask(K, "claimed", "other")]), NAME, RS(rtask(A, state)), st)
        assert ops(acts) == [("drop", K)] and acts[0]["rkey"] == A and not acts[0].get("gone") and not stuck, (state, acts)
    acts, _ = relay.plan(S0([mtask(K, "claimed", "other")]), NAME, RS(), st)
    assert ops(acts) == [], acts
    dst = dict(keys={NAME: {K: dict(st["keys"][NAME][K], dropped=1.0)}})
    for mt in ([mtask(K, "claimed", "other")], [mtask(K, "done", "other")], []):
        acts, _ = relay.plan(S0(mt), NAME, RS(), dst)
        assert ops(acts) == [("drop", K)] and acts[0].get("gone") and acts[0]["rkey"] == K, (mt, acts)
    ok("reassigned to another executor in the hub queue (stopped over there too) → drop the remote task and results; remote task dropped but paths left (dropped) → remove only the paths")

    sst = dict(keys={NAME: {K: dict(st["keys"][NAME][K], staged=1500.0)}})
    for mt in ([mtask(K, "claimed", "other")], [mtask(K, "free", worker=None)], [mtask(K, "stopped", worker=None)], []):
        acts, stuck = relay.plan(S0(mt), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == [("fetch", K)] and not stuck, (mt, acts, stuck)
        acts, stuck = relay.plan(S0(mt, [fj("running", id=9)]), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == [] and not stuck, (mt, acts, stuck)
        acts, stuck = relay.plan(S0(mt, [fj("done", id=9, started=10.0)]), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == [("fetch", K)] and not stuck, (mt, acts, stuck)  # a fetch from before this staging is not this run's
        acts, stuck = relay.plan(S0(mt, [fj("done", id=9)]), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == ([] if mt else [("drop", K)]) and not stuck, (mt, acts, stuck)
        acts, stuck = relay.plan(S0(mt, [fj("failed", id=i) for i in (7, 8, 9)]), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == [] and list(stuck) == [f"relayfetch:{K}"] and "its results stay on" in stuck[f"relayfetch:{K}"]["msg"], (mt, acts, stuck)
        acts, stuck = relay.plan(S0(mt), NAME, RS(dict(rtask(A, "done", "123"), beat=time.time())), sst)
        assert ops(acts) == [] and not stuck, (mt, acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K, "done", "other")]), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("drop", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K, "claimed", "other")], [fj("done", id=9, ended=time.time() - proto.FETCH_LATE - 60)]), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [] and "still does not see it as done" in stuck[f"relayfetch:{K}"]["msg"], (acts, stuck)
    ok("finished over there but no longer assigned to it in the hub queue (released, reassigned or removed): fetch first, drop only once the "
       "store has the results (hub queue shows done; removed from the queue: its fetch succeeded); a failed fetch keeps them and alerts; "
       "a worker still holding it is left to finish writing")

    acts, stuck = relay.plan(S0([mtask(K)]), NAME, None, dict(st, last_ok={NAME: time.time() - 3 * 3600}))
    assert ops(acts) == [("beat", K)] and f"site:{NAME}:down" in stuck, stuck
    acts, stuck = relay.plan(S0([mtask(K)]), NAME, None, dict(st, last_ok={NAME: time.time() - 600}))
    assert ops(acts) == [("beat", K)] and not stuck
    ok("unreachable: only renew hub claims; alert after 2 hours")




def test_assign():
    """Assign every unclaimed hub task to executors in one pass (relay.assign → refill.choose): each machine's room comes from
    its remote state (site_for), and input sizes are measured on the store."""
    K, K2, K3, K5, K0 = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0", "D5_d/tr/0", "D6_e/tr/0"
    st, st2 = keymap(K), keymap(K, K5)
    cands = [mtask(K2, "free", None, nice=3, order=2), mtask(K3, "free", None, nice=4, order=3)]
    probed = []

    def probe(what, data, **kw):
        assert what == "probe" and data["size"], (what, data)
        probed.append(sorted(data["pats"]))
        return {p: dict(n=0 if "nowhere" in p else 1, newest=None, size=None if "nowhere" in p else 10e9) for p in data["pats"]}

    def run(mt, ctxs):
        stuck = {}
        out, why = relay.assign(S0(mt), {n: dict(rs=rs, st=c) for n, (rs, c) in ctxs.items()}, stuck, {})
        return {n: [(a["op"], a["key"]) for a in v] for n, v in out.items()}, why, stuck
    with sites_as({}), patched(relay.RM, store_op=probe):
        out, why, _ = run([mtask(K)] + cands, {NAME: (RS(rtask(K, "claimed", "1")), st)})
        assert out == {NAME: [("take", K2), ("take", K3)]}, (out, why)
        assert probed[-1] == ["prepared/D2_y", "prepared/D3_z"], probed  # do not measure what is already over there (D1_x)
        bad = dict(cands[0], spec=dict(cands[0]["spec"], out_gb="big"))
        out, why, stuck = run([mtask(K), bad, cands[1]], {NAME: (RS(rtask(K, "claimed", "1")), st)})
        assert out == {NAME: [("take", K3)]} and "ValueError" in stuck.get(proto.alert_id("relaytask", K2), {}).get("msg", ""), (out, stuck)
        real_progress = relay.refill.progress
        with patched(relay.refill, progress=lambda s, k: 1 / 0 if k == K2 else real_progress(s, k)):
            out, why, stuck = run([mtask(K)] + cands[:2], {NAME: (RS(rtask(K, "claimed", "1")), st)})
        assert out == {NAME: [("take", K3)]} and "ZeroDivisionError" in stuck.get(proto.alert_id("relaytask", K2), {}).get("msg", ""), (out, stuck)
        ok("assignment: one task's bad spec (out_gb='big') or one raising while it is read only keeps that task back (alert relaytask:<key>); the others are assigned")
        ok("assignment: claim up to the machine's ready by nice, only resolvable recipes")
        out, why, _ = run([mtask(K), cands[0], dict(cands[1], nice=6)], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: [("take", K2)]}, (out, why)
        out, why, _ = run([mtask(K), mtask(K5)] + [dict(t, nice=t["nice"] + 3) for t in cands], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: []} and "full" in why[NAME], (out, why)
        tight = dict(RS(rtask(K, "claimed", "1")), free=(30 + 10 + 10 + 10 - 5) * 1e9)  # one task reserves 10 GB; another needs 10+10, leaving under 30
        out, why, _ = run([mtask(K)] + cands, {NAME: (tight, st)})
        assert out == {NAME: []} and "no room" in why[NAME], (out, why)
        out, why, _ = run([mtask(K), mtask(K2, "free", None, nice=3, inputs=["prepared/nowhere"])], {NAME: (RS(rtask(K, "claimed", "1")), st)})
        assert out == {NAME: []} and "input not on the store: prepared/nowhere" in why[NAME], (out, why)
        ok("assignment: claim only while fewer than ready are reserved over there (including not yet staged); do not assign when full, out of room or inputs are missing on the store; record the reason in why")
        full = [mtask(K), mtask(K5), mtask(K0, "free", None, nice=-100, order=5)] + [dict(t, nice=t["nice"] + 3) for t in cands]
        out, _, _ = run(full, {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: [("take", K0)]}, out
        out, _, _ = run([mtask(K), mtask(K0, "free", None, nice=-100, order=5)] + cands[:1], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: [("take", K0), ("take", K2)]}, out
        ok("nice < 0 (post-training inference) takes no ready slot: claim it even when full, first")

        late = [mtask(K2, "free", None, nice=6), mtask(K3, "free", None, nice=7)]
        out, why, _ = run([mtask(K), mtask(K5, nice=6)] + late, {NAME: (RS(rtask(K, "stopped"), rtask(K5, "free")), st2)})
        assert out == {NAME: []} and "full" in why[NAME], (out, why)
        ok("stopped over there and about to resume also counts as reserved")
        one = [mtask(K2, "free", None, nice=3)]
        out, _, _ = run([mtask(K), mtask(K5, nice=6)] + one, {NAME: (RS(rtask(K, "free"), rtask(K5, "free")), st2)})
        assert out == {NAME: [("drop", K5), ("release", K5), ("take", K2)]}, out
        out, _, _ = run([mtask(K), mtask(K5, nice=6)] + one, {NAME: (RS(rtask(K, "claimed", "1"), rtask(K5, "free")), st2)})
        assert out == {NAME: [("take", K2)]}, out
        for f in (dict(runs=[dict(epochs_done=300)]), dict(resumable=True, runs=[])):  # half-done: hit the time limit and the worker released it
            out, _, _ = run([mtask(K), mtask(K5, nice=6)] + one, {NAME: (RS(rtask(K, "free"), rtask(K5, "free"), tasks={K5: f}), st2)})
            assert out == {NAME: [("drop", K), ("release", K), ("take", K2)]}, (f, out)  # swap in the one without progress
        out, _, _ = run([mtask(K), mtask(K5, nice=6)] + cands, {NAME: (RS(rtask(K, "free"), rtask(K5, "free")), st2)})
        assert out == {NAME: [("drop", K5), ("release", K5), ("take", K2)]}, out  # only one swap per kind per pass
        out, _, _ = run([mtask(K), mtask(K5, nice=6)] + [mtask(K2, "free", None, nice=6)], {NAME: (RS(rtask(K, "free"), rtask(K5, "free")), st2)})
        assert out == {NAME: []}, out
        out, _, _ = run([mtask(K), mtask(K5, nice=6)] + one, {NAME: (RS(rtask(K, "free", "9"), rtask(K5, "free", "9")), st2)})
        assert out == {NAME: []}, out
        out, _, _ = run([mtask(K), mtask(K5, nice=6)] + one, {NAME: (dict(RS(rtask(K, "free"), rtask(K5, "free")), free=45e9), st2)})
        assert out == {NAME: []}, out
        ok("full and a higher-priority hub task exists: release a staged unclaimed one (drop remotely first, then release) and swap it in; never swap a running or claimed one, the same nice, or one with progress (released at the time limit); no swap without room; one per kind per pass")

        E1, E2 = "D7_f/ev/0", "D8_g/ev/0"
        ctask = lambda key, nice=3: dict(mtask(key, "free", None, nice=nice), spec=dict(mtask(key)["spec"], device="cpu"))  # noqa: E731
        out, why, _ = run([mtask(K), ctask(E1), ctask(E2, 4)], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: []} and "no task in the queue can go to it" in why[NAME], (out, why)
        out, why, _ = run([mtask(K), ctask(E1), ctask(E2, 4)] + cands, {NAME: (RS(rtask(K, "free")), st), "site-slurm": (RS(), {})})
        assert out == {NAME: [], "site-slurm": [("take", E1), ("take", K2), ("take", E2), ("take", K3)]}, out
        ok("pure CPU tasks go only to machines with a CPU worker (site-slurm); GPU and CPU each reserve ready slots independently")

        both = lambda a=None, b=None: {NAME: (a or RS(), {}), "site-slurm": (b or RS(), {})}  # noqa: E731
        out, _, _ = run(cands[:1], both())
        assert out == {NAME: [], "site-slurm": [("take", K2)]}, out
        out, why, _ = run(cands[:1], both(b=RS(free=40e9)))
        assert out == {NAME: [("take", K2)], "site-slurm": []}, out
        out, _, _ = run(cands[:1], {NAME: (RS(), keymap("D2_y/ev/9")), "site-slurm": (RS(), {})})
        assert out == {NAME: [("take", K2)], "site-slurm": []}, out
        out, _, _ = run([dict(cands[0], skipped_by=["site-slurm"])], both())
        assert out == {NAME: [("take", K2)], "site-slurm": []}, out
        out, why, stuck = run([dict(cands[0], skipped_by=["site-res", "site-slurm", NAME])], both())
        assert out == {NAME: [], "site-slurm": []} and list(stuck) == [f"tqblocked:{K2}"], (out, stuck)
        ok("several machines can take it: follow the step's place preference (absent = machine table order); skip one without room; prefer the machine that already has the inputs; "
           "never go to one that skipped it (skipped_by); if all possible ones skipped it → alert tqblocked and assign nothing")

        with mpatch(NAME, ssh="fake-shared"), mpatch("site-slurm", ssh="fake-shared"):
            small = RS(free=(30 + 10 + 10 + 5) * 1e9, dev=7)  # one task (inputs 10 + outputs 10) fits, two do not
            out, why, _ = run(cands[:2], {NAME: (small, {}), "site-slurm": (dict(small), {})})
            assert out == {NAME: [], "site-slurm": [("take", K2)]} and K3 not in str(out), (out, why)
            out, _, _ = run(cands[:2], {NAME: (small, {}), "site-slurm": (dict(small, dev=8), {})})
            assert out == {NAME: [("take", K3)], "site-slurm": [("take", K2)]}, out
        ok("machines on the same disk (same ssh, same disk id): deduct what this pass already planned together; different disks count separately")

        on = (rtask(K, "claimed", "1"), rtask("D9_h/tr/0", "done"), rtask("D9_h/tr/1", "claimed", "2"))
        OUT = proto.OUT_GB
        sep = RS(*on, free=(3 * OUT + 35) * 1e9, out_used=12e9, dev=1, blob_dev=2, blob_free=500e9)
        out, _, _ = run([mtask(K)] + cands, {NAME: (sep, st)})
        assert out == {NAME: [("take", K2)]}, out  # 3×OUT+35+12 free; after reserving OUT for each of the 3 remote tasks 47 is left: one claim (reserve OUT) leaves 37, the second 27 < 30
        out, why, _ = run([mtask(K)] + cands, {NAME: (dict(sep, out_used=0), st)})
        assert out == {NAME: []} and "no room" in why[NAME], (out, why)
        out, why, _ = run([mtask(K)] + cands, {NAME: (dict(sep, free=500e9, blob_free=45e9), st)})
        assert out == {NAME: [("take", K2)]}, (out, why)  # inputs are checked on the blob disk: 45 − 10 leaves 35, the second 25
        same = RS(*on, free=(3 * OUT + 55) * 1e9, dev=1, blob_dev=1, blob_free=500e9)
        out, _, _ = run([mtask(K)] + cands, {NAME: (same, st)})
        assert out == {NAME: [("take", K2)]}, out  # same disk: inputs are deducted here too, 55 − 20 leaves 35, the second 15
        out, _, _ = run([mtask(K)] + cands, {NAME: (dict(same, blob_dev=2), st)})
        assert out == {NAME: [("take", K2), ("take", K3)]}, out
        ok("reserve out_gb (default proto.OUT_GB) for every remote task (done but not fetched, and claimed this pass) and add back what they already wrote; "
           "when blobs are on another disk, check inputs there; on the same disk, deduct together")

        out, why, _ = run([mtask(K)] + cands, {NAME: (None, st)})
        assert out == {} and why[NAME] == "unreachable", (out, why)
        ok("no assignment to unreachable machines")


def test_refcount():
    """Dropping a task removes only paths no other task uses: several parts of one dataset share a view, and inference inputs
    live under training outputs."""
    keys = {"t0": dict(views=["pre/X"], outs=["res/X/tr/frag_0"]),
            "t1": dict(views=["pre/X"], outs=["res/X/tr/frag_1"]),
            "inf": dict(placed=["res/X/tr/frag_0/final.ckpt", "res/X/tr/dataset.json", "raw/A/img/a.dat"],
                        outs=["pred/X/tr/frag_0"]),
            "ev": dict(placed=["pred/X/tr/frag_0/a.dat", "raw/A/gt/a.dat"], outs=["an/X/frag_0/eval"])}
    P = lambda k: ST.paths_of(keys[k])  # noqa: E731
    assert ST.droppable(keys, "t0", P("t0")) == []
    assert ST.droppable(keys, "t1", P("t1")) == ["res/X/tr/frag_1"]
    assert ST.droppable(keys, "inf", P("inf")) == ["raw/A/img/a.dat", "res/X/tr/dataset.json"]
    assert ST.droppable(keys, "ev", P("ev")) == ["an/X/frag_0/eval", "raw/A/gt/a.dat"]
    k2 = {k: v for k, v in keys.items() if k not in ("t1", "inf")}
    assert ST.droppable(k2, "t0", P("t0")) == ["pre/X", "res/X/tr/frag_0"]
    assert ST.overlaps("a/b", {"a/b/c"}, ST.ancestors({"a/b/c"})) and ST.overlaps("a/b/c/d", {"a/b"}, set())
    assert not ST.overlaps("a/bc", {"a/b"}, ST.ancestors({"a/b"}))
    ok("reference counting: shared views and outputs holding other tasks' inputs are kept; a shared name prefix alone does not count")

    seen = []
    with patched(RM, op=lambda name, what, data=None, **kw: (seen.append((what, data)), 1)[1], rtq=lambda name, cmd: (0, "")), \
            patched(ST, load_state=lambda: dict(keys={NAME: keys}), update_state=lambda fn: None):
        msgs = relay.execute(NAME, [dict(op="drop", key="inf", rkey="inf")], S0([]))
    assert seen == [("drop", dict(paths=["raw/A/img/a.dat", "res/X/tr/dataset.json"], logs="inf"))], (seen, msgs)
    ok("drop removes only the paths computed as removable, plus its own log")


def test_drop_refused():
    """When the remote side refuses to drop a task (someone is running it), remove no results and do not release in the hub
    queue; a task dropped last time without its results is cleaned as usual."""
    K = "D1_x/tr/0"
    seen, central = [], []
    acts = [dict(op="drop", key=K, rkey=K), dict(op="release", key=K, why="test")]
    rop = lambda name, what, data=None, **kw: (seen.append((what, data)), 1)[1]  # noqa: E731
    with patched(RM, op=rop), patched(relay.taskq, run=lambda args, timeout=300: (central.append(args), (0, "", ""))[1]):
        try:
            for r in [(relay.taskq.REFUSED, f"not dropping: {K}: claimed, someone is working on it"), (1, f"not in the queue: {K}"), (1, "Traceback"), None]:
                seen.clear()
                central.clear()
                with patched(RM, rtq=lambda name, cmd, r=r: r):
                    msgs = relay.execute(NAME, acts, S0([]))
                assert not seen, (r, seen)
                assert not central, (r, central, msgs)
            with patched(RM, rtq=lambda name, cmd: (relay.taskq.GONE, "")):
                msgs = relay.execute(NAME, acts, S0([]))
            assert seen and central, (seen, central, msgs)
            central.clear()
            ST.update_state(lambda st: st.setdefault("keys", {}).setdefault(NAME, {}).__setitem__(K, record(K)))

            def broken(name, what, data=None, **kw):
                raise RuntimeError("ssh down")
            with patched(RM, rtq=lambda name, cmd: (0, ""), op=broken):
                msgs = relay.execute(NAME, acts, S0([]))
            assert central and any("will retry next pass" in m for m in msgs), (central, msgs)
            st = ST.load_state()
            assert st["keys"][NAME][K].get("dropped"), st
            acts2, _ = relay.plan(S0([]), NAME, RS(), st)
            assert [(a["op"], a["key"], a.get("gone")) for a in acts2] == [("drop", K, True)], acts2
            seen.clear()
            relay.execute(NAME, acts2, S0([]))
            assert [w for w, _ in seen] == ["drop"] and K not in ST.load_state()["keys"].get(NAME, {}), (seen, ST.load_state())
        finally:
            ST.update_state(lambda st: st.get("keys", {}).get(NAME, {}).pop(K, None))
    ok("remote refuses to drop (exit 3), or another failure/unreachable → remove no results and do not release; task already dropped (exit 4) → clean results as usual; "
       "task dropped but paths left → release as usual, record dropped, remove paths next pass")


def test_plan_task_error():
    """One task raising while planning (a plugin, a bad record) only affects that task: its actions are rolled back, it keeps
    its claim (beat) and gets its own alert; the other tasks are planned as usual."""
    K, K2 = "D1_x/tr/0", "D2_y/tr/0"
    real_io = relay.io_job
    with patched(relay, io_job=lambda s, step, key, since=0: 1 / 0 if key == K else real_io(s, step, key, since)):
        acts, stuck = relay.plan(S0([mtask(K), mtask(K2)]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("beat", K2), ("stage", K2)], acts
    assert "ZeroDivisionError" in stuck[proto.alert_id("site", NAME, "error", K)]["msg"], stuck
    ok("plan: a task raising keeps its claim (beat only) with its own alert site:<machine>:error:<key>; the others are planned as usual")


def test_hub_jobs():
    """End to end with real hub jobs (queue/jobs.py in the test state dir): a failed fetch is started again, a running one is
    waited for and not started twice, a lost one (the hub restarted under it) does not count, one stopped by hand alerts;
    taskq jobs lists them and shows a job's output."""
    J = relay.jobs
    d, K = cfg.state(proto.JOBS), "D1_x/tr/0"
    st, rs = keymap(K), RS(rtask(K, "done"))
    s = lambda: S0([mtask(K, since=time.time() - 60)], J.jobs(d))  # noqa: E731

    def ended(jid):
        t0 = time.time()
        while J.get(d, jid)["state"] == "running" and time.time() - t0 < 20:
            time.sleep(0.05)
        return J.get(d, jid)
    j1 = ended(relay.refill.add("relay_fetch", K, "echo pulled; exit 1", NAME, f"fetch of {K}"))
    assert j1["state"] == "failed" and j1["rc"] == 1 and (j1["step"], j1["key"], j1["to"]) == ("relay_fetch", K, NAME), j1
    acts, stuck = relay.plan(s(), NAME, rs, st)
    assert ops(acts) == [("beat", K), ("fetch", K)] and not stuck, (acts, stuck)
    j2 = relay.refill.add("relay_fetch", K, "sleep 30", NAME, f"fetch of {K}")
    try:
        acts, stuck = relay.plan(s(), NAME, rs, st)
        assert ops(acts) == [("beat", K)] and not stuck, (acts, stuck)
        msgs = relay.execute(NAME, [dict(op="fetch", key=K)], S0([mtask(K)]))
        assert "it was running already" in msgs[0], msgs
    finally:
        pids = J.read_json(J.path(d, j2, "pid"))
        for w in ("wrapper", "main"):
            try:
                os.kill(pids[w][0], signal.SIGKILL)
            except ProcessLookupError:
                pass
    t0 = time.time()
    while J.get(d, j2)["state"] != "lost" and time.time() - t0 < 20:
        time.sleep(0.05)
    assert J.get(d, j2)["state"] == "lost", J.get(d, j2)
    acts, stuck = relay.plan(s(), NAME, rs, st)
    assert ops(acts) == [("beat", K), ("fetch", K)] and not stuck, (acts, stuck)
    j3 = relay.refill.add("relay_fetch", K, "sleep 30", NAME, f"fetch of {K}")
    assert J.stop(d, j3)
    assert ended(j3)["state"] == "stopped", J.get(d, j3)
    acts, stuck = relay.plan(s(), NAME, rs, st)
    assert ops(acts) == [("beat", K)] and "stopped by hand" in stuck[f"relayfetch:{K}"]["msg"], (acts, stuck)
    ok("real hub jobs: a failed fetch → start again; running → wait, starting it again says it was running already; "
       "lost (killed with its wrapper) → left out, start again; stopped by hand → alert, no retry")

    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out):
        assert relay.main(["jobs"]) == 0
        assert relay.main(["jobs", "log", str(j1["id"])]) == 0
    lines = out.getvalue().splitlines()
    assert any(f"relay_fetch:{K}" in x and f"fetch of {K}" in x and "failed 1" in x and x.split()[0] == str(j1["id"]) for x in lines), lines
    assert any("lost" in x for x in lines) and any("stopped 143" in x for x in lines) and lines[-1] == "pulled", lines
    with contextlib.redirect_stderr(err):
        assert relay.main(["jobs", "log", "999"]) == proto.EXIT["job_none"]
        assert relay.main(["jobs", NAME]) == proto.EXIT["gone"]
    ok("taskq jobs: the hub's jobs with state, exit code, name and what they do; jobs log <id> shows its output; "
       "an unknown id or a machine without jobs exits with its code")


def test_refused():
    """A spec the executor's queue refuses (add exits 2: the bundle it runs cannot read it): the task is handed back without
    counting a failure, and that executor does not take it again until it runs another bundle."""
    K, K2 = "D1_x/tr/0", "D2_y/tr/0"
    rf = {NAME: {K: dict(bundle="b1", err="the spec is missing fields res", since=1000.0)}}
    st = dict(keymap(K), refused=rf)
    acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(bundle="b1"), st)
    rel = [a for a in acts if a["op"] == "release"]
    assert [(a["op"], a["key"], a.get("gone")) for a in acts] == [("drop", K, True), ("release", K, None)] and not stuck, (acts, stuck)
    assert not rel[0].get("skip") and not rel[0].get("failed") and "refused its spec" in rel[0]["why"], rel
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(bundle="b1"), dict(refused=rf))
    assert ops(acts) == [("release", K)], acts
    acts, _ = relay.plan(S0([mtask(K)]), NAME, RS(bundle="b2"), st)
    assert ops(acts) == [("beat", K), ("stage", K)], acts
    ok("plan: refused by the bundle it runs now → drop what was staged and release with no failure; it runs another bundle now → stage again")

    site, why = relay.site_for(NAME, RS(bundle="b1"), st, dict(tasks=[]))
    assert why is None and "refused this spec" in site.block(K, {}) and site.block(K2, {}) is None, why
    site, _ = relay.site_for(NAME, RS(bundle="b2"), st, dict(tasks=[]))
    assert site.block(K, {}) is None
    ok("assign: an executor does not take a task its queue refused while it runs the same bundle")

    st2 = dict(refused={NAME: {K: dict(bundle="b1"), K2: dict(bundle="b2")}, "other": {K: dict(bundle="b1")}})
    RT.keep_refused(st2, NAME, "b2")
    RT.keep_refused({}, NAME, "b2")
    assert st2["refused"] == {NAME: {K2: dict(bundle="b2")}, "other": {K: dict(bundle="b1")}}, st2
    ok("a bundle switch forgets that executor's refusals made with other bundles")


def test_beat_lost():
    """The hub claim is no longer its (beat --strict exit 13): leave these keys alone this pass (no stage, fetch, drop or
    release); everything else proceeds."""
    K, K2 = "D1_x/tr/0", "D1_x/tr/1"
    calls, removed = [], []

    def central(args, timeout=300):
        calls.append(list(args) if not isinstance(args, str) else args.split())
        if calls[-1][0] == "beat":
            return relay.taskq.LOST, K + "\n", ""
        return 0, "", ""
    acts = [dict(op="beat", key=K), dict(op="beat", key=K2), dict(op="drop", key=K, rkey=K), dict(op="release", key=K, why="x"),
            dict(op="drop", key=K2, rkey=K2), dict(op="release", key=K2, why="x")]
    with patched(relay.taskq, run=central), patched(RT, drop_remote=lambda name, k, rk, gone=False: removed.append(k)):
        msgs = relay.execute(NAME, acts, S0([]))
    assert calls[0][:2] == ["beat", "--strict"] and set(calls[0][-2:]) == {K, K2}, calls
    assert removed == [K2] and [c for c in calls if c[0] == "release"] == [["release", "--worker", NAME, "--", K2]], (removed, calls)
    assert any("no longer holds the claim" in m and K in m for m in msgs), msgs
    ok("relay renews with beat --strict: keys whose claim it no longer holds are left alone this pass; others proceed")


def test_fresh_site():
    """First time on a new machine: reachable but no bundle in the root (status fails) → deploy first, then read status; when
    deploying fails, treat it as unreachable this pass. With an old bundle, a failed switch (push error, timeout or build
    error) also counts as unreachable: only beat."""
    W = "site-res"
    s = {"ok": {M.hub(): True}, "taskq": {Q: {"tasks": []}}}
    # cur: remote code/current when status cannot be read ("" = none; "b0" = old bundle cannot run the new status script; "b1" = already new; None = unreachable)
    for fail, old, cur in ((None, False, ""), ("rt", False, ""), ("rt", True, ""), ("timeout", True, ""), ("build", True, ""),
                           (None, False, "b0"), ("rt", False, "b0"), ("same", False, "b1"), ("down", False, None)):
        calls = []
        seq = [{"bundle": "b0", "jobs": [], "squeue": None}] if old else [None, {"bundle": "b1", "jobs": [], "squeue": None}]

        def wanted():
            if fail == "build":
                raise RuntimeError("build failed")
            return "b1", "/nonexistent"

        def dep(n, b, p, claims=None):
            if fail == "rt":
                raise RuntimeError("push failed")
            if fail == "timeout":
                raise subprocess.TimeoutExpired("ssh", 600)
            calls.append(("deploy", n, b))
        with patched(relay.RM, current_bundle=lambda n: calls.append(("cur",)) or cur), \
                patched(relay, remote_status=lambda n: seq.pop(0) if seq else None,
                     wanted_bundle=wanted, deploy=dep, write_status=lambda n, rs, st: calls.append(("status", rs.get("bundle"))),
                     plan=lambda s, n, rs, st: calls.append(("plan", rs and rs.get("bundle"))) or ([], {})), \
                patched(ST, update_state=lambda fn: None, load_state=lambda: {}, gc=lambda *a, **kw: None):
            c = relay.prepare(s, W, False)
        assert (("cur",) in calls) == (not old), calls
        calls = [x for x in calls if x != ("cur",)]
        if fail:
            assert calls == [("plan", None)] and c["rs"] is None, (fail, old, cur, calls)
        else:
            assert calls == [("deploy", W, "b1"), ("status", "b1"), ("plan", "b1")] and c["rs"]["bundle"] == "b1", (cur, calls)
    ok("a new machine with no bundle deploys first, then reads status; a failed deploy (new machine or bundle switch) counts as unreachable this pass")
    ok("status unreadable with an old remote bundle (it cannot run the new status script) → try one switch and read again; already new but unreachable → no deploy, treat as unreachable")


def test_log_site():
    import events
    seen, asked = [], []
    with patched(events, lines=lambda src, msgs, **kw: seen.append((src, msgs, kw))), \
            patched(relay, topup=lambda n, rs: ([], "", {}), execute=lambda *a, **k: [], submit=lambda n, subs: (["submitted"], {})):
        relay.finish({}, NAME, dict(rs={}, acts=[], stuck={}, notes=["a note"]), [], "", False)
    assert seen == [("relay", ["a note", "submitted"], {"site": NAME})], seen
    ok("a machine's relay lines go to the event log with its key in the site field")
    with patched(relay, remote_status=lambda n: asked.append(n)), contextlib.redirect_stderr(io.StringIO()):
        assert relay.main(["status", M.machine(NAME)["label"]]) == 1 and asked == [NAME], asked
    ok("taskq site status takes the machine's label as well as its key")
    err = io.StringIO()

    def no_push(*a, **k):
        raise RuntimeError("could not push bundle b2 to the machine: unreachable")
    with patched(relay, remote_status=lambda n: None, bundle=no_push), contextlib.redirect_stderr(err):
        rc = relay.main(["bundle", NAME])
    assert rc == 1 and err.getvalue().count("\n") == 1 and "unreachable" in err.getvalue(), (rc, err.getvalue())
    ok("taskq site bundle: a push that fails is one line and exit 1 (taskq site setup <name> stops on it)")


def test_paused():
    """Executors paused (taskq pause): do not read, assign or submit jobs this pass; open their half-done tasks to other
    executors."""
    seen = []
    s = {"ok": {M.hub(): True}, "taskq": {Q: {"enabled": True, "tasks": []}}}
    ctx = lambda n: dict(rs={}, st={}, acts=[], stuck={}, notes=[])  # noqa: E731
    with paused_as(NAME), \
            patched(relay, prepare=lambda s, n, dry: (seen.append(n), ctx(n))[1],
                    assign=lambda s, ctxs, stuck, placed=None: (seen.append(("assign", sorted(ctxs))), ({}, {}))[1],
                    finish=lambda s, n, c, more, why, dry: (seen.append(("finish", n)), ([], {}))[1]):
        relay.run_all(s, dry=True)
        assert NAME not in seen and ("assign", sorted(n for n in M.executors() if n != NAME)) in seen, seen
        assert ("finish", NAME) not in seen and ("finish", "site-res") in seen, seen
    ok("paused executors (taskq pause): no read, assignment or job submission")


def test_held_by():
    """Half-done tasks return to their original machine: use what was read this pass and at the last pass for the rest; open
    them up when that machine is paused or not an executor."""
    other = next(n for n in M.executors() if n != NAME)
    with sites_as({other: {"tasks": {"h/x": {"resumable": True}, "h/y": {}}}, NAME: {"tasks": {"h/old": {"ran": True}}},
                   "gone-site": {"tasks": {"h/z": {"ran": True}}}}):
        with patched(relay, site_view=lambda n, rs, st: {"h/me": {"ran": True}}):
            h = relay.held_all({NAME: dict(rs={}, st={})})
            assert h == {"h/x": [other], "h/me": [NAME]}, h
            with paused_as(other):
                assert relay.held_all({NAME: dict(rs={}, st={})}) == {"h/me": [NAME]}
            assert relay.held_all({NAME: dict(rs=None, st={})}) == {"h/x": [other], "h/old": [NAME]}
    ok("half-done tasks return to their original machine: use this pass's read (or the last one when unreadable); open them up when the machine is paused or gone from the table")


def test_tilde_root():
    """A root written as ~/...: leave the leading ~ for the remote side to expand and quote the rest."""
    with mpatch(NAME, root="~/st/t 123"), mpatch("site-res", root="~/pq"):
        p = RM.prefix(NAME)
        assert p == f"cd ~/'st/t 123'/code/current && TASKQ_ROOT=~/'st/t 123' TASKQ_MACHINE={NAME}", p
        c = relay.EX.get("slurm").submit_cmd(NAME, "long", "1:00:00", "gpu")
        assert c.startswith("R=~/'st/t 123'; ") and '"~' not in c and '--chdir="$R"' in c, c
        w = relay.EX.of("site-res").worker_cmd("site-res", M.workers("site-res")[0])
        assert "R=~/pq;" in w and '"~' not in w, w
        assert RM.root(NAME) == "~/st/t 123"
    ok("root ~/...: the ~ is unquoted in commands (expanded remotely), including job submission and worker start commands")


def test_adapters_in_relay():
    """All scheduler reads and writes go through the executor types in sites/ (resident.py, slurm.py)."""
    g1 = M.workers("site-res")[0]
    raw = [dict(id=3, name=g1["id"], state="done", rc=0, started=1000.0, ended=2000.0)]
    rs = relay.parse_sched("site-res", dict(sched_raw=raw, taskq={}))
    assert rs["squeue"] is None and rs["jobs"] == raw, rs
    assert relay.parse_sched("site-res", dict(sched_raw=None))["jobs"] is None
    rs = relay.parse_sched(NAME, dict(sched_raw="101|w|RUNNING|1:00|long|n1\n"))
    assert rs["jobs"] is None and rs["squeue"] == [["101", "w", "RUNNING", "1:00", "long", "n1"]]
    seen = []
    with patched(RM, rsh=lambda name, cmd, input=None, timeout=300: (seen.append((name, cmd)), (0, "4870\n", ""))[1]):
        msgs, stuck = relay.submit(NAME, [("long", "1:00:00", 2, "gpu")])
        assert not stuck and len(seen) == 2 and all(re.search(r"sbatch --parsable -J \S+ --qos=long --time=1:00:00 --chdir=", c) for _, c in seen), seen
        assert all(c.startswith(f"R={relay.R.q(RM.root(NAME))}; ") for _, c in seen), seen
        seen.clear()
        msgs, stuck = relay.submit("site-slurm", [("normal", "08:00:00", 1, "cpu")])
        assert not stuck and len(seen) == 1 and "--qos=normal --time=08:00:00" in seen[0][1] and "cpu_worker.sbatch" in seen[0][1] \
            and "CPU worker" in msgs[0], (seen, msgs)
        seen.clear()
        cw = M.workers("site-res")[2]
        msgs, stuck = relay.submit("site-res", [g1, cw])
        assert not stuck and len(seen) == 2 and all(re.search(rf"/jobs\.py start \S+ --name {re.escape(w['id'])} -- ", c) for w, (_, c) in zip((g1, cw), seen)) \
            and "job 4870" in msgs[0], (seen, msgs)
    with patched(RM, rsh=lambda name, cmd, input=None, timeout=300: (0 if "jobs.py" not in cmd else proto.EXIT["job_busy"], "", "already running")):
        msgs, stuck = relay.submit("site-res", [g1])
        assert not stuck and g1["id"] in msgs[0], (msgs, stuck)
    with patched(RM, rsh=lambda name, cmd, input=None, timeout=300: (1, "boom", "")):
        _, stuck = relay.submit("site-res", [g1, cw])
        assert list(stuck) == [f"site:site-res:worker:{g1['id']}", f"site:site-res:worker:{cw['id']}"], stuck
        _, stuck = relay.submit(NAME, [("long", "1:00:00", 1, "gpu")])
        assert list(stuck) == [f"topup:{NAME}:long"], stuck
        _, stuck = relay.submit("site-slurm", [("normal", "08:00:00", 1, "cpu")])
        assert list(stuck) == ["topup:site-slurm:normal:cpu"], stuck
    ok("relay: one ssh reads raw output and the hub parses it with adapters (this machine's worker groups); starting workers and submitting jobs use adapters; "
       "one already running counts as started; alert ids: resident by worker, Slurm GPU unchanged and CPU with :cpu")


# ---------------- 2. order when moving fetched results into the data dir ----------------
@contextlib.contextmanager
def spy_replace(D, fail_at=None):
    """Record paths moved under D (os.replace targets; symlinks are also built at a temp name then moved); fail on the fail_at-th."""
    seen, real = [], os.replace

    def spy(a, b):
        if os.path.commonpath([os.path.abspath(b), D]) == D:
            seen.append(os.path.relpath(b, D))
            if len(seen) == fail_at:
                raise OSError("disk full")
        real(a, b)
    SO.os.replace = spy
    try:
        yield seen
    finally:
        SO.os.replace = real


def test_place():
    src, D = os.path.join(T, "place_src"), os.path.join(T, "place_dst")
    sp = dict(key="X/tr/0", out="results/X/tr/frag_0", done=["check/summary.json", "final.ckpt|ARCHIVED"], fetch=dict(extra=["*.json"]))
    written = ["results/X/tr/frag_0/check/a.dat", "results/X/tr/plans.json",
               "logs/tasks/X__tr__0__1_part1.log", "results/X/tr/frag_0/final.ckpt",
               "results/X/tr/frag_0/check/summary.json"]
    for w in written:
        TN.wb(os.path.join(src, w), b"new")
    TN.wb(os.path.join(D, "results/X/tr/plans.json"), b"old")
    with spy_replace(D, fail_at=3) as seen:  # the first marker after 2 regular files
        try:
            SO.place(src, D, written, sp)
            raise AssertionError("expected a failure")
        except OSError:
            pass
    assert not os.path.exists(os.path.join(D, sp["out"], "check/summary.json"))
    assert not os.path.exists(os.path.join(D, sp["out"], "final.ckpt"))
    SO.place(src, D, [w for w in written if os.path.exists(os.path.join(src, w))], sp)
    assert open(os.path.join(D, "results/X/tr/plans.json"), "rb").read() == b"old"
    assert seen[:2] == ["results/X/tr/frag_0/check/a.dat", "logs/tasks/X__tr__0__1_part1.log"], seen
    assert os.path.exists(os.path.join(D, sp["out"], "check/summary.json"))
    ok("fetch: done markers move last (a mid-way failure is not done), and existing JSON in the parent is not overwritten")

    src, D = os.path.join(T, "place2_src"), os.path.join(T, "place2_dst")
    sp = dict(key="m/0", out="preds/m/frag_0", done=["DONE"], fetch=dict(extra=[]))
    written = ["preds/m/frag_0/DONE", "preds/m/frag_0/MANIFEST.json", "preds/m/frag_0/c1.dat", "preds/m/note.txt"]
    for w in written:
        TN.wb(os.path.join(src, w), b"n")
    syncs, real_sync = [], SO.C.fsync_paths

    def spy_sync(ps):
        syncs.append((len(seen), [os.path.relpath(p, D) for p in ps]))
        real_sync(ps)
    SO.C.fsync_paths = spy_sync
    try:
        with spy_replace(D) as seen:
            SO.place(src, D, written, sp)
    finally:
        SO.C.fsync_paths = real_sync
    assert seen == ["preds/m/frag_0/c1.dat", "preds/m/note.txt", "preds/m/frag_0/MANIFEST.json", "preds/m/frag_0/DONE"], seen
    ok("fetch: MANIFEST.json moves before done markers and after regular files")
    assert [n for n, _ in syncs] == [2, 4], syncs
    assert {"preds/m/frag_0/c1.dat", "preds/m/note.txt", "preds/m/frag_0", "preds/m", "preds", "."} <= set(syncs[0][1]), syncs
    assert "preds/m/frag_0" in syncs[1][1], syncs
    ok("fetch: data files and their dirs are flushed to disk before the first marker moves in, the markers' dirs after "
       "(after a power cut a marker never points at missing data)")

    src, D = os.path.join(T, "place3_src"), os.path.join(T, "place3_dst")
    sp = dict(key="o/0", out="o/f0", done=["first.flag", "second.flag|alt.flag", "third.flag"], fetch=dict(extra=[]))
    written = ["o/f0/first.flag", "o/f0/second.flag", "o/f0/third.flag", "o/f0/x.dat"]
    for w in written:
        TN.wb(os.path.join(src, w), b"n")
    TN.wb(os.path.join(D, "prepared/D1/a.dat"), b"in")
    with spy_replace(D) as seen:
        SO.place(src, D, written, sp, links=[("o/f0/sub/in.dat", "prepared/D1/a.dat"), ("o/f0/last", "o/f0/x.dat")])
    assert seen == ["o/f0/x.dat", "o/f0/sub/in.dat", "o/f0/last", "o/f0/third.flag", "o/f0/second.flag", "o/f0/first.flag"], seen
    assert os.readlink(os.path.join(D, "o/f0/sub/in.dat")) == "../../../prepared/D1/a.dat" and os.readlink(os.path.join(D, "o/f0/last")) == "x.dat"
    assert open(os.path.join(D, "o/f0/sub/in.dat"), "rb").read() == b"in"
    ok("fetch: done items are placed in reverse with the first last; output symlinks are written relative and placed after regular files, before markers")


# ---------------- 3. end to end ----------------
def walk(d):
    return sorted((os.path.relpath(os.path.join(dp, f), d), os.readlink(os.path.join(dp, f)) if os.path.islink(os.path.join(dp, f)) else None)
                  for dp, _, fs in os.walk(d) for f in fs)


def nblobs():
    return sum(1 for _, _, fs in os.walk(os.path.join(RROOT, "blobs")) for f in fs if not f.endswith(proto.BLOB_STAT))


def test_e2e():
    TN.setup()
    sp = S.resolve("toy", dict(ds=TN.DS, frag="0"))
    RT.lookup = lambda k: sp
    relay.taskq.ST().claim_new(sp["key"], dict(worker=NAME))
    bid, path = relay_bundle.build(None, os.path.join(T, "bundles"))

    def lacks():
        try:
            RM.op(NAME, "no_such_op", {})
        except RM.OldBundle as e:
            return e.bundle, str(e)
    before = lacks()
    for n in (Q, NAME):
        relay.deploy(n, bid, path)
    after = lacks()
    assert before[0] is None and "no bundle in use yet" in before[1] and after[0] == bid and f"bundle {bid} " in after[1], (before, after)
    ok("an operation before any bundle is pushed says there is no bundle yet; one the bundle lacks names that bundle")
    assert relay.RM.current_bundle(Q) == bid
    rs = relay.remote_status(NAME)
    assert rs and rs["bundle"] == bid and rs["taskq"]["enabled"] and rs["taskq"]["tasks"] == [], rs
    ok(f"bundle {bid} pushed to the store (hub root) and the executor, current switched; the remote queue is enabled and empty")

    assert M.machine(NAME).get("ssh_master")
    open(os.path.join(T, "master_down"), "w").close()
    assert relay.remote_status(NAME) is None
    os.remove(os.path.join(T, "master_down"))
    assert relay.remote_status(NAME)["bundle"] == bid
    ok("ssh_master: a down master connection counts as unreachable without opening another; when up, read as usual")

    agent_check = os.path.join(T, "fake_xssh_check")
    with open(agent_check, "w") as f:
        f.write(f'#!/bin/bash\necho "$*" >> {T}/xssh_checks\n[[ ! -e {T}/agent_silent ]]\n')
    os.chmod(agent_check, 0o755)
    xs, RM.C.XSSH = RM.C.XSSH, agent_check
    M.MACHINES[NAME]["agent"] = True
    try:
        up = RM.unreachable(NAME)
        open(os.path.join(T, "agent_silent"), "w").close()
        silent = RM.unreachable(NAME)
        with paused_as(NAME):
            paused = RM.unreachable(NAME)
    finally:
        RM.C.XSSH = xs
        M.MACHINES[NAME].pop("agent")
        os.remove(os.path.join(T, "agent_silent"))
    checks = open(os.path.join(T, "xssh_checks")).read().splitlines()
    assert up is None and silent == "its agent has not called lately" and paused == "paused" \
        and checks == [f"--machine {NAME} -O check"] * 2, (up, silent, paused, checks)
    ok("unreachable: an agent machine is checked through its agent (xssh --machine -O check), not its ssh; paused: not checked at all")

    if os.path.exists(os.path.join(T, "srun_args")):
        os.remove(os.path.join(T, "srun_args"))
    assert RM.op(NAME, "missing", ["ab" * 32], job="-p cpu -t 10") == ["ab" * 32]
    sa = open(os.path.join(T, "srun_args")).read()
    assert f"-I{RM.proto.JOB_WAIT} -p cpu -t 10 -J " in sa and " bash -c " in sa, sa
    open(os.path.join(T, "no_slot"), "w").close()
    try:
        RM.op(NAME, "missing", [], job="-p cpu")
        raise AssertionError("expected NoSlot")
    except RM.NoSlot:
        pass
    finally:
        os.remove(os.path.join(T, "no_slot"))
    ok("transfer_job: ingest runs in an srun CPU job (-I waits in the queue); no slot → NoSlot (no staging this time)")

    said = []
    os.remove(os.path.join(T, "srun_args"))
    assert RT.stage(NAME, sp["key"], nice=5, say=said.append) == sp["key"]
    assert "-p test -J " in open(os.path.join(T, "srun_args")).read()  # ingest uses the machine table transfer_job
    pre = os.path.join(RROOT, "data", "prepared", TN.DS)
    links = [os.path.join(dp, f) for dp, _, fs in os.walk(pre) for f in fs]
    assert links and all(os.path.islink(p) and os.path.isfile(p) for p in links), links
    assert all(os.path.realpath(p).startswith(os.path.join(RROOT, "blobs") + "/") for p in links)
    got = sorted({os.path.realpath(p) for p in links})
    assert all(open(b + proto.BLOB_STAT).read() == SO.stamp(b) for b in got), got  # recorded while receiving: missing / view compare stats, read nothing
    assert any("tunnel transfer" in x or "missing over there" in x for x in said), said
    assert not os.path.exists(os.path.join(pre, proto.INCOMPLETE))
    gt = sorted(os.listdir(os.path.join(pre, "gt")))
    assert gt == sorted(c + ".dat" for c in TN.CASES), gt
    assert open(os.path.join(pre, "gt", TN.CASES[0] + ".dat"), "rb").read() == b"gt" + TN.CASES[0].encode()
    blobs = nblobs()
    rs = relay.remote_status(NAME)
    assert [(t["key"], t["state"]) for t in rs["taskq"]["tasks"]] == [(sp["key"], "free")], rs["taskq"]["tasks"]
    k = ST.keys_of(ST.load_state(), NAME)[sp["key"]]
    assert k["views"] == [f"prepared/{TN.DS}"] and k["outs"] == [sp["out"]] and k["params"] == sp["params"], k
    lk = ST.links_of(k)
    assert "links" not in k and lk and all(SO.HASH_RE.fullmatch(h) for h in lk.values()) and ST.links_id(lk) == k["linkset"], k
    db = HDB.connect()
    assert [i for (i,) in db.execute("SELECT id FROM linkset")] == [k["linkset"]]
    db.close()
    assert os.path.isfile(os.path.join(HROOT, proto.ROOT["hashes"])) and not os.path.exists(os.path.join(TN.ROOT, ".relay_in"))
    ok(f"staging: {blobs} files stored by content, symlinks at the same paths as the store, key and params unchanged, added to the remote queue; sha256 cached in the store state/hashes.db; input links kept in a link set named by the key record")

    rq = os.path.join(RROOT, "queue", "tasks.jsonl")
    recs = [json.loads(x) for x in open(rq) if x.strip()]
    want = S.sendable(S.resolve(sp["recipe"], sp["params"]))
    assert len(recs) == 1 and recs[0]["spec"] == want and recs[0]["recipe"] == sp["recipe"] and recs[0]["params"] == sp["params"], recs
    assert not {"place", "after", "names", "exp"} & set(recs[0]["spec"]), recs[0]["spec"]
    ok("remote queue records carry the hub-resolved spec (without place/after/names/exp), and keep the recipe and params")

    with open(rq + ".new", "w") as f:
        f.write(json.dumps(dict(recs[0], spec=dict(recs[0]["spec"], env="old")), ensure_ascii=False) + "\n")
    os.replace(rq + ".new", rq)
    RT.resend(NAME, say=lambda m: None)
    recs = [json.loads(x) for x in open(rq) if x.strip()]
    assert len(recs) == 1 and recs[0]["spec"] == want, recs
    ok("resend: replace remote queue specs with the current resolution, add no new tasks")

    sp2 = S.resolve("toy", dict(sp["params"], code="other/code"))  # taskq set on the hub after staging, same key
    RT.lookup = lambda k: sp2
    said = []
    RT.resend(NAME, say=said.append)
    recs = [json.loads(x) for x in open(rq) if x.strip()]
    assert len(recs) == 1 and recs[0]["spec"] == S.sendable(S.resolve("toy", sp2["params"])) and recs[0]["spec"] != want, (recs, said)
    assert ST.keys_of(ST.load_state(), NAME)[sp["key"]]["params"] == sp2["params"]

    def gone(k):
        raise RT.Gone(k)
    RT.lookup = gone
    RT.resend(NAME, say=lambda m: None)
    assert [json.loads(x) for x in open(rq) if x.strip()][0]["spec"] == recs[0]["spec"]
    RT.lookup = lambda k: sp
    real_op = RM.store_op
    RM.store_op = lambda what, data, **kw: dict(real_op(what, data, **kw), views=["prepared/other"])
    said.clear()
    try:
        RT.resend(NAME, say=said.append)
    finally:
        RM.store_op = real_op
    assert [json.loads(x) for x in open(rq) if x.strip()][0]["spec"] == recs[0]["spec"] and any("inputs changed" in m for m in said), said
    RM.store_op = lambda what, data, **kw: (lambda r: dict(r, files=r["files"][:-1]))(real_op(what, data, **kw))
    said.clear()
    try:
        RT.resend(NAME, say=said.append)
    finally:
        RM.store_op = real_op
    assert [json.loads(x) for x in open(rq) if x.strip()][0]["spec"] == recs[0]["spec"] and any("since staging (links)" in m for m in said), said
    RT.resend(NAME, say=lambda m: None)
    assert [json.loads(x) for x in open(rq) if x.strip()][0]["spec"] == want
    ok("resend: takes the hub's current params (taskq set after staging) and records them; key gone from the hub → the recorded params; inputs changed since staging → not replaced")

    said.clear()
    assert RT.stage(NAME, sp["key"], nice=5, say=said.append) == sp["key"] and nblobs() == blobs
    assert any("0 missing over there" in m for m in said), said
    recs = [json.loads(x) for x in open(rq) if x.strip()]
    assert len(recs) == 1, recs
    ok("staging again: no retransfer and no duplicate add")

    sp3 = S.resolve("toy", dict(ds=TN.DS, frag="1"))
    relay.taskq.ST().claim_new(sp3["key"], dict(worker=NAME))
    RT.lookup = lambda k: sp3 if k == sp3["key"] else sp
    real_sendable = S.sendable
    try:
        with patched(S, sendable=lambda x: {k: v for k, v in real_sendable(x).items() if k != "res"}):
            assert RT.stage(NAME, sp3["key"], nice=5, say=said.append) is None
        rf = RT.refused(ST.load_state(), NAME)
        assert list(rf) == [sp3["key"]] and rf[sp3["key"]]["bundle"] == bid and "res" in rf[sp3["key"]]["err"], rf
        assert [json.loads(x)["key"] for x in open(rq) if x.strip()] == [sp["key"]]
        rs = relay.remote_status(NAME)
        acts, stuck = relay.plan(S0([mtask(sp3["key"])]), NAME, rs, ST.load_state())
        assert [(a["op"], a.get("gone")) for a in acts if a["key"] == sp3["key"]] == [("drop", True), ("release", None)] and not stuck, (acts, stuck)
        relay.write_status(NAME, rs, ST.load_state())
        assert list(HS.sites()[NAME]["held"]) == [sp3["key"]], HS.sites()[NAME]["held"]
    finally:
        RT.lookup = lambda k: sp
        ST.update_state(lambda st: (st["keys"][NAME].pop(sp3["key"], None), st.pop("refused", None)))
        relay.taskq.ST().claim_drop(sp3["key"])
    ok("a spec the executor's queue cannot read (add exits 2): staging records the refusal with the bundle it runs and succeeds; "
       "plan hands the task back (drop what was staged, release without a failure); the machine's held list shows it")

    def rnice():
        return {r["key"]: r["nice"] for r in (json.loads(x) for x in open(rq) if x.strip())}
    before = open(rq).read()
    lines = RM.push_nice(NAME, [sp["key"], "D9_none/tr/0"], -7, dry=True)
    assert open(rq).read() == before and lines == [f"would set {sp['key']} on Slurm2: 5 -> -7",
                                                   "D9_none/tr/0 on Slurm2: not in its queue yet, staging sends it with nice -7"], lines
    assert RM.push_nice(NAME, [sp["key"]], -7) == [f"{sp['key']} on Slurm2: 5 -> -7"] and rnice() == {sp["key"]: -7}
    after = [json.loads(x) for x in open(rq) if x.strip()]
    assert [dict(r, nice=5) for r in after] == [json.loads(x) for x in before.splitlines() if x.strip()], after
    assert RM.push_nice(NAME, [sp["key"]], -7) == [f"{sp['key']} on Slurm2: already -7"]
    open(os.path.join(T, "master_down"), "w").close()
    try:
        assert "not contacted" in RM.push_nice(NAME, [sp["key"]], 5)[0] and rnice() == {sp["key"]: -7}
    finally:
        os.remove(os.path.join(T, "master_down"))
    with patched(RM, rtq=lambda name, args, timeout=180, input=None: (0, proto.JSON_MARK + json.dumps(dict(version=proto.VERSION, tasks=[
            dict(key="a/b/0", state="done", nice=1), dict(key="a/b/1", state="claimed", nice=1)])))):
        lines = RM.push_nice(NAME, ["a/b/0", "a/b/1"], 2, dry=True)
    assert lines == ["a/b/0 on Slurm2: done there, left at 1",
                     "would set a/b/1 on Slurm2: 1 -> 2 (running there: it keeps running, only the stored nice changes)"], lines
    assert RM.push_nice(NAME, [sp["key"]], 5) == [f"{sp['key']} on Slurm2: -7 -> 5"] and rnice() == {sp["key"]: 5}
    ok("push_nice (taskq nice on the hub): -n changes nothing; otherwise only that key's nice in the executor queue (rest of the record as it was); "
       "not sent yet, done there, or already that nice: left as is; running: only the stored nice; ssh master down: not contacted")

    D = os.path.join(RROOT, "data")
    rout = os.path.join(D, sp["out"])
    for c in TN.CASES[:2]:
        TN.wb(os.path.join(rout, "check", c + ".dat"), b"p")
    TN.wj(os.path.join(rout, "check", "summary.json"), dict(metric_per_case=[{}, {}]))
    TN.wb(os.path.join(rout, "final.ckpt"), b"ck")
    TN.wb(os.path.join(rout, "latest.ckpt"), b"latest")
    TN.wb(os.path.join(rout, "debug.json"), b"{}")
    TN.wj(os.path.join(os.path.dirname(rout), "plans.json"), {})
    g0 = os.path.join(pre, "gt", TN.CASES[0] + ".dat")
    os.makedirs(os.path.join(rout, "refs"))
    os.symlink(os.path.realpath(g0), os.path.join(rout, "refs", "blob.dat"))  # an unpacked input (points straight at a blob)
    os.symlink(os.path.relpath(g0, os.path.join(rout, "refs")), os.path.join(rout, "refs", "view.dat"))  # an input in a view
    os.symlink("../final.ckpt", os.path.join(rout, "refs", "best.ckpt"))  # one in the outputs
    log = S.safe(sp["key"]) + "__12345_part1.log"
    TN.wb(os.path.join(D, "logs", "tasks", log), b"log")
    out = os.path.join(TN.ROOT, sp["out"])
    inbox = os.path.join(TN.ROOT, proto.RELAY_INBOX, S.safe(sp["key"]))
    os.environ["TUNNEL_TEST_BADMD5"] = sp["out"] + "/final.ckpt"
    try:
        RT.fetch(NAME, sp["key"], say=lambda m: None)
        raise AssertionError("a file that was not fetched should fail")
    except RT.RelayError as e:  # a failed store pull is also RelayError; the site_ops line survives (tunnel progress may follow it)
        assert "pull: " in str(e) and ("not fetched" in str(e) or "do not match" in str(e)), e
    finally:
        del os.environ["TUNNEL_TEST_BADMD5"]
    assert not os.path.exists(out) and os.path.isfile(os.path.join(inbox, sp["out"], "check", "summary.json"))
    sj = os.path.join(inbox, sp["out"], "check", "summary.json")
    TN.wb(sj, b"x" * os.path.getsize(sj))  # same size, different mtime
    TN.wb(os.path.join(inbox, sp["out"], "check", "old.dat"), b"old")
    TN.wb(os.path.join(inbox, sp["out"], "debug.json.tunnelpart"), b"{")
    said.clear()
    RT.fetch(NAME, sp["key"], say=said.append)
    assert any("tunnel transfer of 2 files" in m for m in said), said
    assert not os.path.exists(os.path.join(out, "check", "old.dat")) and not os.path.exists(os.path.join(out, "debug.json.tunnelpart"))
    assert json.load(open(os.path.join(out, "check", "summary.json"))) == dict(metric_per_case=[{}, {}])
    ok("fetch interrupted (previous run failed on a missing file, nothing placed on the store): retry fetches only missing files and size/mtime mismatches; old or partial files do not mix into results")
    assert sorted(f for f in os.listdir(os.path.join(out, "check")) if f.endswith(".dat")) == sorted(c + ".dat" for c in TN.CASES[:2])
    assert not os.path.exists(os.path.join(out, "latest.ckpt"))
    assert open(os.path.join(out, "final.ckpt"), "rb").read() == b"ck"
    assert os.path.exists(os.path.join(os.path.dirname(out), "plans.json"))
    assert not os.listdir(os.path.join(TN.ROOT, proto.RELAY_INBOX))
    logs = os.listdir(os.path.join(TN.ROOT, "logs", "tasks"))
    assert logs == [log], logs
    ok("fetch: same relative paths, latest.ckpt not fetched, parent json and part logs included, temp dirs removed")
    gin = os.path.join(TN.ROOT, "prepared", TN.DS, "gt", TN.CASES[0] + ".dat")
    for f in ("blob.dat", "view.dat"):
        p = os.path.join(out, "refs", f)
        assert os.readlink(p) == os.path.relpath(gin, os.path.dirname(p)) and os.path.samefile(p, gin), (f, os.readlink(p))
    assert os.readlink(os.path.join(out, "refs", "best.ckpt")) == "../final.ckpt"
    ok("fetch with symlinks: links to inputs (straight to a blob or into a view) become relative links to that input on the store; output links stay as is")

    RT.lookup = gone
    try:
        shutil.rmtree(out)
        RT.fetch(NAME, sp["key"], say=lambda m: None)
        assert open(os.path.join(out, "final.ckpt"), "rb").read() == b"ck" and not os.listdir(os.path.join(TN.ROOT, proto.RELAY_INBOX))
        try:
            RT.fetch(NAME, "D999_zz/tr/0", say=lambda m: None)
            raise AssertionError("a key with no record should not be fetched")
        except RT.Gone:
            pass
    finally:
        RT.lookup = lambda k: sp
    ok("fetch of a key gone from the hub queue and the experiment table: fetched by the recipe and params it was sent with; no staging record either → Gone")

    relay.write_status(NAME, relay.remote_status(NAME), ST.load_state())
    st = HS.sites()[NAME]
    assert sp["key"] in st["tasks"] and st["tasks"][sp["key"]]["final"], st
    assert [x["name"] for x in st["seglogs"]] == [log] and log.startswith(proto.safe(sp["key"]) + proto.SAFE), st["seglogs"]
    ok("the task is in what relay read there (hubstate.sites), with its part logs over there (taskq status --all --json parts)")
    return pre


def test_e2e_path(pre):
    """A generic task under a different name: it shares the remote side with the training view above, and staging touches
    only its own views; a partial fetch is not done."""
    before = walk(pre)
    sp = TN.path_setup()
    RT.lookup = lambda k: sp
    rk = RT.stage(NAME, sp["key"], add=False, say=lambda m: None)
    k = ST.keys_of(ST.load_state(), NAME)[sp["key"]]
    D = os.path.join(RROOT, "data")
    assert rk == sp["key"] and k["views"] == ["proj/inputs/cohortA"], k
    assert set(k["outs"]) == {sp["out"], "proj/analysis/thing/shared"}, k
    assert "proj/lists/cases.txt" in k["placed"] and "raw/Set/c1/c1-seg.dat" in k["placed"] and not any("t1" in os.path.basename(x) for x in k["placed"]), k
    assert open(os.path.join(D, "proj/inputs/cohortA", "y_0000.dat"), "rb").read() == b"yy"
    assert open(os.path.join(D, "proj/inputs/cohortA", "a", "x_0000.dat"), "rb").read() == b"xa"
    assert open(os.path.join(D, "raw/Set/c2/c2-seg.dat"), "rb").read() == b"sc2"
    assert not os.path.exists(os.path.join(D, "proj/inputs/cohortA", proto.INCOMPLETE))
    assert walk(pre) == before, "the training view was modified"
    TN.wb(os.path.join(D, "proj/inputs/cohortA", "stray.txt"), b"?")
    blob = next(os.path.join(dp, f) for dp, _, fs in os.walk(os.path.join(RROOT, "blobs")) for f in fs if not f.endswith(proto.BLOB_STAT))
    os.symlink(blob, os.path.join(D, "proj/inputs/cohortA", "stale"))
    RT.stage(NAME, sp["key"], add=False, say=lambda m: None)
    assert not os.path.lexists(os.path.join(D, "proj/inputs/cohortA", "stale"))
    assert os.path.exists(os.path.join(D, "proj/inputs/cohortA", "stray.txt"))  # not a link into blobs: leave it alone
    os.remove(os.path.join(D, "proj/inputs/cohortA", "stray.txt"))
    ok("generic plugin staging: dirs are views; files and expanded globs go to the same paths; only extra links into blobs are removed from a view; the training view is untouched")

    TN.wb(os.path.join(D, sp["out"], "a.csv"), b"1")
    TN.wb(os.path.join(D, os.path.dirname(sp["out"]), "plans.json"), b"{}")
    log = S.safe(sp["key"]) + "__9_part1.log"
    TN.wb(os.path.join(D, "logs", "tasks", log), b"log")
    try:
        RT.fetch(NAME, sp["key"], say=lambda m: None)
        raise AssertionError("missing .done should report not done")
    except relay.RelayError as e:
        assert "not done" in str(e), e
    assert not os.path.exists(os.path.join(TN.ROOT, sp["out"]))
    os.symlink("/etc/hostname", os.path.join(D, sp["out"], "outside"))
    TN.wb(os.path.join(D, sp["out"], ".done"), b"")
    try:
        RT.fetch(NAME, sp["key"], say=lambda m: None)
        raise AssertionError("a link outside the data dir should fail")
    except relay.RelayError as e:
        assert "pointing elsewhere" in str(e) and "outside" in str(e), e
    assert not os.path.exists(os.path.join(TN.ROOT, sp["out"]))
    os.remove(os.path.join(D, sp["out"], "outside"))
    RT.fetch(NAME, sp["key"], say=lambda m: None)
    out = os.path.join(TN.ROOT, sp["out"])
    assert sorted(os.listdir(out)) == [".done", "a.csv"], os.listdir(out)
    assert os.path.exists(os.path.join(TN.ROOT, "proj/analysis/thing/plans.json"))
    assert os.path.exists(os.path.join(TN.ROOT, "logs", "tasks", log))
    ok("generic plugin fetch: no fetch when not done or when outputs link outside the data dir; once done, results, parent files and part logs go to the store")

    keys = ST.keys_of(ST.load_state(), NAME)
    tk = next(r for r in keys if r != sp["key"])
    assert ST.droppable(keys, sp["key"], ST.paths_of(keys[sp["key"]])) == sorted(ST.paths_of(keys[sp["key"]]))
    RT.drop_remote(NAME, sp["key"], sp["key"], gone=True)
    assert not os.path.lexists(os.path.join(D, "raw/Set/c1/c1-seg.dat")) and not os.path.exists(os.path.join(D, "proj/inputs"))
    assert not os.path.exists(os.path.join(D, sp["out"])) and os.listdir(pre) and sp["key"] not in ST.keys_of(ST.load_state(), NAME)
    assert not [f for f in os.listdir(os.path.join(D, "logs", "tasks")) if f.startswith(S.safe(sp["key"]))]
    ok(f"drop: its exclusive inputs, outputs and logs are removed, empty parents removed; another task's ({tk}) views are untouched")

    for bad in ("/etc", "a/../../x", "in"):
        try:
            ST.safe_rel(bad)
            raise AssertionError(bad)
        except relay.RelayError:
            pass
    ok("paths to remove or build stay inside the data dir and are at least two levels deep")


def other_disk(R):
    """A temp dir not on R's disk (/dev/shm); None when unavailable."""
    if not os.path.isdir("/dev/shm"):
        return None
    d = tempfile.mkdtemp(prefix="test_relay_", dir="/dev/shm")
    if os.stat(d).st_dev == os.stat(R).st_dev:
        shutil.rmtree(d)
        return None
    return d


def test_outputs_used():
    """Status out_used: only the queued tasks' out dirs (hard links once, symlinks not counted); other results in the data dir,
    missing and bad paths are ignored."""
    D = tempfile.mkdtemp(dir=T)

    def put(rel, n):
        p = os.path.join(D, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(b"x" * n)
        return os.lstat(p).st_blocks * 512
    a = put("res/a/f0/ck.pth", 300_000) + put("res/a/f0/sub/log.txt", 10_000)
    b = put("pred/b/f1/x.nii.gz", 200_000)
    put("res/old/f0/ck.pth", 5_000_000)
    os.link(os.path.join(D, "pred/b/f1/x.nii.gz"), os.path.join(D, "pred/b/f1/y.nii.gz"))
    os.symlink(os.path.join(D, "res/old/f0/ck.pth"), os.path.join(D, "res/a/f0/view.pth"))
    specs = [dict(out="res/a/f0"), dict(out="pred/b/f1"), dict(out="res/a/f0"), dict(out="gone/f9"), dict(out="../x"), dict(out=None), {}]
    assert SO.outputs_used(D, specs) == a + b, (SO.outputs_used(D, specs), a, b)
    assert SO.outputs_used(D, []) == 0
    shutil.rmtree(D)
    ok("status out_used: walks only the queued tasks' out dirs (hard links once, symlinks not counted); other results, missing and bad paths ignored")


def test_status_blob_disk():
    """Status: blobs on another disk → blob_free is the free space on that disk."""
    B0 = os.path.join(RROOT, "blobs")
    shm = other_disk(RROOT)
    if not shm:
        print("SKIP: no other disk available (/dev/shm)")
        return
    arg = {}
    saved = B0 + ".save"
    os.rename(B0, saved)
    try:
        os.makedirs(os.path.join(shm, "xx"))
        with open(os.path.join(shm, "xx", "xx1"), "wb") as f:
            f.write(b"x" * 3_000_000)
        os.symlink(shm, B0)
        f0 = shutil.disk_usage(shm).free  # other processes write to /dev/shm too: bracket the reading
        st = RM.op(NAME, "status", arg)
        f1 = shutil.disk_usage(shm).free
        assert min(f0, f1) - 1e6 < st["blob_free"] < max(f0, f1) + 1e6 and st["blob_dev"] != st["dev"] and st["sched_raw"] is None, (st, f0, f1)
    finally:
        os.remove(B0)
        os.rename(saved, B0)
        shutil.rmtree(shm)
    ok("status: blobs on another disk → blob_free is the free space on that disk")


def test_env_remote():
    """End to end (fake ssh): status reads env marker files; a pre-build space check writes .building / .failed;
    ensure_blobs puts store files into blobs."""
    EV = relay.EV
    with mpatch(NAME, envs={"base": ("spec", "cu128")}):
        h = EV.vhash("base", "cu128")
        r = EV.mark(NAME, "base", h, "reserve", need=1)
        sd = os.path.join(RROOT, proto.ROOT["envs_ok"])
        assert r["ok"] and open(os.path.join(sd, "base.building")).read().split()[0] == h, r
        rs = relay.remote_status(NAME)
        assert rs["envs_st"]["base"]["building"].startswith(h) and not rs["envs_st"]["base"]["active"] and rs["now"] > 0, rs["envs_st"]
        EV.mark(NAME, "base", h, "clear")
        assert not os.path.exists(os.path.join(sd, "base.building"))
        r = EV.mark(NAME, "base", h, "reserve", need=10 ** 18)
        fl = open(os.path.join(sd, "base.failed")).read().split()
        assert not r["ok"] and fl[0] == h and fl[2] == "nospace" and not os.path.exists(os.path.join(sd, "base.building")), (r, fl)
        rs = relay.remote_status(NAME)
        st = EV.classify(rs["envs_st"], {"base": "cu128"}, rs["now"])
        assert st == {"base": "no space"}, st
        os.remove(os.path.join(sd, "base.failed"))
    ok("remote side: writes .building or .failed nospace based on required space; status reads it back")
    src = os.path.join(T, "envblob.bin")
    open(src, "wb").write(b"wheel-bytes")
    hh = SO.hashes(HROOT, [src])[src]
    assert hh == relay.C.sha256(src) and SO.hashes(HROOT, [src]) == {src: hh}
    said = []
    got = RT.ensure_blobs(NAME, {hh: [None, os.path.getsize(src), src]}, say=said.append)
    assert got == {hh: f"{RM.root(NAME)}/{proto.blob(hh)}"} and open(os.path.join(RROOT, proto.blob(hh)), "rb").read() == b"wheel-bytes"
    said.clear()
    assert RT.ensure_blobs(NAME, {hh: [None, os.path.getsize(src), src]}, say=said.append) == got
    assert any("0 missing over there" in m for m in said), said
    ok("ensure_blobs: puts store files into remote blobs, transfers nothing already present, returns remote paths")


def test_env_auto():
    """Auto-build envs from their spec: an unbuilt one starts a hub job (base env first, one at a time per machine); do not
    start another while one runs on the hub or is being built remotely; with the switch off, only log; no space or a broken build
    alerts site:<machine>:env:<env>; a down master connection is not contacted."""
    EV = relay.EV
    adds, logs = [], []
    hub = M.hub()
    now = 2_000_000_000
    s = {"jobs": {hub: []}}
    with patched(relay.refill, add=lambda step, k, cmd, to, label: adds.append((step, k, cmd, to, label)) or 77), \
            patched(relay, log=lambda lines, name: logs.extend(lines)), mpatch(NAME, envs={"base": ("spec", "cu128"), "alt": "spec"}), \
            pdict(AUTO, envs=True):
        st = {}
        msgs = relay.env_builds(s, NAME, {}, now, False, st)
        assert len(adds) == 1 and not st, (adds, st)
        step, k, cmd, to, label = adds[0]
        assert step == proto.ENV_BUILD and k == f"{NAME}:base" and to == NAME and "base" in label, adds
        assert f"envs_cli.py env {NAME} base --variant cu128" in cmd, cmd
        assert msgs and "base" in msgs[0] and f"{hub} job 77" in msgs[0], msgs
        ok("not built: start taskq site env as a hub job (base env first, variants per entry), one at a time")
        adds.clear()
        relay.env_builds({"jobs": {hub: [dict(name=f"{proto.ENV_BUILD}:{NAME}:base", state="running")]}}, NAME, {}, now, False, {})
        hb = EV.vhash("base", "cu128")
        relay.env_builds(s, NAME, {"base": dict(building=f"{hb} {now - 60}")}, now, False, {})
        assert adds == [], adds

        def busy(*a):
            raise relay.jobs.Busy("running")
        with patched(relay.refill, add=busy):
            st = {}
            assert relay.env_builds(s, NAME, {}, now, False, st) == [] and not st, st
        ok("a build of that machine running on the hub, or remote .building is fresh: do not start another; one started meanwhile: nothing to report")
        relay.env_builds(s, NAME, {"base": dict(ok=hb, active=True)}, now, False, {})
        assert len(adds) == 1 and adds[0][1] == f"{NAME}:alt" and "--variant default" in adds[0][2], adds
        adds.clear()
        ok("build the venv on top of the base env only after the base env is ready")
        st = {}
        relay.env_builds(s, NAME, {"base": dict(failed=f"{hb} {now - 60} nospace 5000000000 1000000000")}, now, False, st)
        a = st.get(f"site:{NAME}:env:base")
        assert adds == [] and a and a["data"]["state"] == "no space" and "5.0 GB" in a["msg"], st
        st = {}
        relay.env_builds(s, NAME, {"base": dict(failed=f"{hb} {now - 60} rc 1", log="...\npip broke\n")}, now, False, st)
        assert adds == [] and "pip broke" in st[f"site:{NAME}:env:base"]["msg"], st
        ok("no space or broken build: do not start again, alert site:<machine>:env:<env> (with required/free space and the last log lines)")
        AUTO["envs"] = False
        st = {}
        relay.env_builds(s, NAME, {}, now, False, st)
        relay.env_builds(s, NAME, {}, now, False, st)
        assert adds == [] and not st and len([x for x in logs if "(switch off)" in x]) == 1, logs
        assert relay.env_builds(s, NAME, {}, now, True, {}) and adds == []
        ok("envs off in [auto]: no builds, no alerts, log once to the event log; dry only says what would be built")
        AUTO["envs"] = True
        M.MACHINES[NAME]["envs"] = {"base": ("spec", "cu128")}
        ts = {"ok": {hub: True}, "taskq": {Q: {"tasks": []}}, "jobs": {hub: []}}
        with patched(relay, remote_status=lambda n: dict(envs_st={}, now=now, bundle="bX"), wanted_bundle=lambda: ("bX", "/nonexistent"),
                     write_status=lambda *a: None, plan=lambda *a: ([], {})), patched(ST, gc=lambda *a, **kw: None):
            relay.prepare(ts, NAME, False)
        assert [x[1] for x in adds] == [f"{NAME}:base"], adds
        adds.clear()
        calls = []
        with patched(relay, remote_status=lambda n: dict(envs_st={}, now=now, bundle="bX"), wanted_bundle=lambda: ("bX", "/nonexistent"),
                     write_status=lambda *a: None, plan=lambda *a: ([], {})), \
                patched(ST, gc=lambda *a, **kw: calls.append(kw["orphans"]) or dict(freed=0, removed_views=[], removed_blobs=0, free=0)):
            store = M.store()
            relay.prepare(ts, store, False)
            relay.prepare(ts, NAME, False) if NAME != store else None
            assert calls and not any(calls), calls
        adds.clear()
        ok("a pass never sweeps the store's blobs for orphans (prepare's cleanup skips it; taskq internal sweep does it)")
        open(os.path.join(T, "master_down"), "w").close()
        try:
            c = relay.prepare(ts, NAME, False)
            assert c["rs"] is None and adds == []
            assert EV.read_rows(NAME, ["base"]) is None
        finally:
            os.remove(os.path.join(T, "master_down"))
        ok("each pass also builds envs while reading status (even without tasks using them); with the ssh master down: unreadable, no build, no new connection")


def test_run_lines():
    """Stream stderr while running: every line goes to say and into the returned stderr (no racing with the stdout reader);
    stdin is fed and stdout is complete; timeout → 124."""
    prog = ("import sys\nd = sys.stdin.read()\nfor i in range(3000):\n    print(f'progress {i}', file=sys.stderr, flush=True)\n"
            "print('pull: last line', file=sys.stderr)\nprint(d * 2)\nsys.exit(3)\n")
    for _ in range(5):
        said = []
        rc, out, err = RM.run_lines([sys.executable, "-c", prog], "ab", 60, said.append)
        lines = err.splitlines()
        assert rc == 3 and out == "abab\n" and len(lines) == 3001 and lines[-1] == "pull: last line" and said == lines, (rc, out, len(lines))
    rc, out, err = RM.run_lines([sys.executable, "-c", "import time; time.sleep(30)"], "", 1, lambda m: None)
    assert rc == 124 and "timed out after 1 s" in err, (rc, err)
    ok("run_lines: no stderr line is lost (say gets the same as the return value), stdin is fed, stdout is complete; timeout → 124")


def test_err_tail():
    """Remote failure output: when the error line is pushed out of the last 300 chars by later progress, put it in front;
    when it is in the tail, return only the tail."""
    prog = "\n".join(f"tunnel: {i} MB/s" for i in range(100))
    tb = "Traceback (most recent call last):\n  File \"x.py\", line 1\nFileNotFoundError: [Errno 2] no a.dat"
    for text, want in ((tb + "\n" + prog, "FileNotFoundError: [Errno 2] no a.dat"), ("pull: 3 files were not fetched\n" + prog, "pull: 3 files were not fetched"),
                       ("错误: disk full\n" + prog, "错误: disk full"), ("srun: error: node gone\n" + prog, "srun: error: node gone")):
        got = RM.err_tail(text, own=("pull: ",))
        assert got.startswith(want + " …… ") and got.endswith(prog[-100:]) and len(got) <= len(want) + 306, got
    assert RM.err_tail(prog) == prog[-300:] and RM.err_tail("x\n" + tb) == ("x\n" + tb)[-300:]
    assert not RM.err_tail("pull: not fetched\n" + prog).startswith("pull:")  # not this operation's prefix: do not match
    ok("remote failure output: the last error line (last Traceback line, Chinese word for error, <program>: error, site_ops <op>:) is put in front when progress pushes it out, then the tail")

    def op_fail(*a, **kw):
        raise RuntimeError("site_ops failed on that machine (1): x")
    with patched(RT, lookup=lambda k: dict(key=k, out="out/k", done=[], recipe="toy", params={})), \
            patched(ST, keys_of=lambda st, n: {"k": dict(outs=["out/k"])}), \
            patched(RM, op=lambda *a, **kw: dict(done=True, bad=[], items=[], links=[]), store_op=op_fail):
        try:
            RT.fetch(NAME, "k", say=lambda m: None)
            raise AssertionError("a failed store pull should raise RelayError")
        except RT.RelayError as e:
            assert "to the store" in str(e) and "site_ops failed" in str(e), e
    with patched(RT, lookup=lambda k: dict(key=k, out="out/k", done=[], recipe="toy", params={})), \
            patched(ST, keys_of=lambda st, n: {"k": dict(outs=["out/k"])}), patched(RM, op=op_fail):
        try:
            RT.fetch(NAME, "k", say=lambda m: None)
            raise AssertionError("failing to list remote outputs should raise RelayError")
        except RT.RelayError as e:
            assert "could not list outputs of k" in str(e), e
    ok("fetch: failing to list remotely or pull on the store raises RelayError (like not done or no record), so callers handle one error")


# ---------------- 4. single site_ops operations ----------------
def run_op(what, R, data, wait=True):
    """Run one site_ops.py operation locally (root R) → (exit code, result, stderr); wait=False → the process."""
    argv = [sys.executable, os.path.join(HERE, "site_ops.py"), what]
    env = dict(os.environ, TASKQ_ROOT=R)
    if not wait:
        p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        p.stdin.write(json.dumps(data))
        p.stdin.close()
        return p
    r = subprocess.run(argv, input=json.dumps(data), capture_output=True, text=True, env=env)
    return r.returncode, S.json_in(r.stdout), r.stderr


def put_blob(R, body):
    """Put a blob into R's blobs (record size and mtime, as after ingest) → sha256."""
    import hashlib
    h = hashlib.sha256(body).hexdigest()
    p = os.path.join(R, proto.blob(h))
    TN.wb(p, body)
    SO.record(R, h)
    return h


def blocked_on_lock(pid):
    """This process is waiting for a lock in /proc/locks (a "->" line)."""
    with open("/proc/locks") as f:
        return any(ln.split()[1] == "->" and ln.split()[5] == str(pid) for ln in f if len(ln.split()) > 5)


def test_view_lock():
    """Only one view builds over there at a time (two parts of one dataset building views at once would delete each other's
    .incomplete)."""
    import fcntl
    R = fixture.tmpdir(dir=T, prefix="vl_")
    os.makedirs(os.path.join(R, "state"))
    lk = open(os.path.join(R, proto.ROOT["view_lock"]), "w")
    fcntl.flock(lk, fcntl.LOCK_EX)
    p = run_op("view", R, dict(views=["prepared/D1"], links={}, texts={"prepared/D1/a.json": "e30="}), wait=False)
    t0 = time.time()
    while p.poll() is None and time.time() - t0 < 30 and not blocked_on_lock(p.pid):
        time.sleep(0.05)
    waited = p.poll() is None and blocked_on_lock(p.pid)
    fcntl.flock(lk, fcntl.LOCK_UN)
    lk.close()
    p.wait(timeout=30)
    d = os.path.join(R, "data", "prepared/D1")
    assert waited and p.returncode == 0 and open(os.path.join(d, "a.json")).read() == "{}" and not os.path.exists(os.path.join(d, proto.INCOMPLETE))
    ok("view build: waits for the lock while another builds, then removes .incomplete")


def test_view_no_overwrite():
    """A view never overwrites a real file: another real file at a path (output written over there) → fail, leave the file
    alone, keep .incomplete (not built); if it is the blob itself (same inode, previous step's output ingested on the same disk)
    → leave it and build as usual. Missing blob → exit without placing anything."""
    R = fixture.tmpdir(dir=T, prefix="vo_")
    D = os.path.join(R, "data")
    h, h2 = put_blob(R, b"input-a"), put_blob(R, b"input-b")
    links = {"prepared/D1/a.dat": h}
    assert run_op("view", R, dict(views=["prepared/D1"], links=links, texts={}))[:2] == (0, 1)
    TN.wb(os.path.join(D, "prepared/D1/out.dat"), b"real output")
    rc, _, err = run_op("view", R, dict(views=["prepared/D1", "prepared/D2"], links=dict(links, **{"prepared/D1/out.dat": h2, "prepared/D2/b.dat": h2}),
                                        texts={}))
    assert rc != 0 and "not overwriting" in err and "out.dat" in err, (rc, err)
    assert open(os.path.join(D, "prepared/D1/out.dat"), "rb").read() == b"real output" and not os.path.islink(os.path.join(D, "prepared/D1/out.dat"))
    assert os.path.exists(os.path.join(D, "prepared/D1", proto.INCOMPLETE))
    assert sorted(os.listdir(os.path.join(D, "prepared/D2"))) == ["b.dat"], os.listdir(os.path.join(D, "prepared/D2"))
    shutil.rmtree(os.path.join(D, "prepared/D2"))
    os.remove(os.path.join(D, "prepared/D1/out.dat"))
    os.link(os.path.join(R, proto.blob(h2)), os.path.join(D, "prepared/D1/out.dat"))
    assert run_op("view", R, dict(views=["prepared/D1"], links=dict(links, **{"prepared/D1/out.dat": h2}), texts={}))[0] == 0
    assert not os.path.islink(os.path.join(D, "prepared/D1/out.dat")) and not os.path.exists(os.path.join(D, "prepared/D1", proto.INCOMPLETE))
    ok("a view does not overwrite real files: another real file there → fail, leave it, that view is not built (keeps .incomplete), while other views in the same run build and "
       "lose .incomplete; if it is the blob itself (hard link) → leave it")
    os.remove(os.path.join(D, "prepared/D1/out.dat"))
    TN.wb(os.path.join(D, "prepared/D1/out.dat"), b"input-b")
    assert run_op("view", R, dict(views=["prepared/D1"], links=dict(links, **{"prepared/D1/out.dat": h2}), texts={}))[0] == 0
    assert not os.path.islink(os.path.join(D, "prepared/D1/out.dat")) and not os.path.exists(os.path.join(D, "prepared/D1", proto.INCOMPLETE))
    ok("a real file with the blob's content (another task's copy of a shared input) → leave it and build")

    before = walk(os.path.join(D, "prepared/D1"))
    rc, _, err = run_op("view", R, dict(views=["prepared/D1"], links=dict(links, **{"prepared/D1/b.dat": "cd" + "0" * 62}),
                                        texts={"prepared/D1/x.json": "e30="}))
    assert rc != 0 and "missing blob" in err, (rc, err)
    assert walk(os.path.join(D, "prepared/D1")) == before, walk(os.path.join(D, "prepared/D1"))
    ok("view build with a missing blob: exit without writing .incomplete or changing the old view (restage rebuilds it)")


def test_export_plugin_error():
    """A recipe's pick raises during export on the store (cannot read a file): report one line (pick name, error) without a
    traceback."""
    R, D = fixture.tmpdir(dir=T, prefix="ex_"), fixture.tmpdir(dir=T, prefix="exd_")
    rc, res, err = run_op("export", R, dict(spec=S.resolve("toy", dict(ds="D404_none", frag="0")), data=D))
    assert rc != 0 and res is None and "Traceback" not in err and len(err.strip().splitlines()) == 1, (rc, err)
    assert "pick toy failed: FileNotFoundError" in err and "dataset.json" in err, err
    ok("export when a pick cannot read a file: one line (pick name, error), no traceback")


def test_list():
    """List results before fetching: the done decision (string, a|b, missing item, empty done); symlinks become logical
    paths; an unreadable subdir → error."""
    R = fixture.tmpdir(dir=T, prefix="ls_")
    D = os.path.join(R, "data")
    out = os.path.join(D, "out", "k")
    os.makedirs(os.path.join(out, "check"))
    os.makedirs(os.path.join(out, "part"))
    open(os.path.join(out, "check", "DONE"), "w").close()
    open(os.path.join(out, "part", "a"), "w").close()
    spec = dict(key="k", out="out/k", done=["check/DONE"])

    def run(outs, s=spec, links=None):
        o = S.outputs(s)
        return run_op("list", R, dict(out=s["out"], done=o["done"], exclude=o["exclude"], extra=o["extra"], outs=outs, key="k", links=links or {}))
    rc, res, err = run(["out/k", "out/none"])
    assert rc == 0 and res["done"] and sorted(i[0] for i in res["items"]) == ["out/k/check/DONE", "out/k/part/a"], (rc, res, err)
    for done, want in (("check/DONE", True), (["x|check/DONE"], True), (["check/DONE", "x"], False), ([], True)):
        res = run(["out/k"], dict(spec, done=done))[1]
        assert res["done"] is want, (done, res)
    ok("list before fetch: the done decision matches spec.is_done (string, a|b, missing item, empty done); missing output dirs are skipped")

    h, h2 = put_blob(R, b"in"), put_blob(R, b"stray")
    TN.wb(os.path.join(D, "prepared/D1/a.dat"), b"")
    os.remove(os.path.join(D, "prepared/D1/a.dat"))
    os.symlink(os.path.join(R, proto.blob(h)), os.path.join(D, "prepared/D1/a.dat"))
    os.symlink(os.path.join(R, proto.blob(h)), os.path.join(out, "l_blob"))
    os.symlink("../../prepared/D1/a.dat", os.path.join(out, "l_view"))
    os.symlink("check/DONE", os.path.join(out, "l_own"))
    os.symlink("part", os.path.join(out, "l_dir"))
    os.symlink(os.path.join(R, proto.blob(h2)), os.path.join(out, "l_stray"))
    os.symlink("/etc/hostname", os.path.join(out, "l_out"))
    os.symlink("/etc/hostname", os.path.join(out, "l_skip.tmp"))  # excluded names (exclude, half-written): skip links too, not bad
    os.symlink("part", os.path.join(out, "x_dir"))
    rc, res, err = run(["out/k"], dict(spec, fetch=dict(exclude=["x_*"])), links={"prepared/D1/a.dat": h})
    assert rc == 0 and sorted(res["links"]) == [["out/k/l_blob", "prepared/D1/a.dat"], ["out/k/l_dir", "out/k/part"],
                                                 ["out/k/l_own", "out/k/check/DONE"], ["out/k/l_view", "prepared/D1/a.dat"]], (res, err)
    assert sorted(res["bad"]) == ["out/k/l_out", "out/k/l_stray"] and not any(i[0].startswith("out/k/l_") for i in res["items"]), res
    for f in ("l_blob", "l_view", "l_own", "l_dir", "l_stray", "l_out", "l_skip.tmp", "x_dir"):
        os.remove(os.path.join(out, f))
    ok("list before fetch: output symlinks become logical paths (blob links map back through this task's views to the input path; data-dir links by path); "
       "other blobs and paths outside the data dir → bad; excluded or half-written names are filtered first and their links not fetched")

    if os.geteuid() == 0:  # root reads a mode-0 dir anyway
        print("SKIP: list before fetch: unreadable subdir (running as root)")
    else:
        os.chmod(os.path.join(out, "part"), 0)
        try:
            rc, res, err = run(["out/k"])
        finally:
            os.chmod(os.path.join(out, "part"), 0o755)
        assert rc != 0 and res is None, (rc, res, err)
        ok("list before fetch: unreadable subdir → error (no fetch, not done)")


def test_logs_exact():
    """Fetch and drop only take this task's own part logs: key a/b does not take a/b/c's."""
    R = fixture.tmpdir(dir=T, prefix="lg_")
    L = os.path.join(R, "data", proto.TASK_LOGS)
    os.makedirs(L)
    mine = ["X__tr__123_part1.log", "X__tr__w7e2837_part2.log", "X__tr__gpuhost-202611041200_part1.log"]
    other = ["X__tr__0__123_part1.log", "X__tr__0__w7e2837_part1.log", "X__trx__1_part1.log"]
    for f in mine + other:
        open(os.path.join(L, f), "w").close()
    os.makedirs(os.path.join(R, "data", "out", "X"))
    rc, res, err = run_op("list", R, dict(out="out/X", done=[], exclude=[], extra=[], outs=["out/X"], key="X/tr"))
    assert rc == 0 and sorted(os.path.basename(i[0]) for i in res["items"]) == sorted(mine), (rc, res, err)
    rc, n, err = run_op("drop", R, dict(paths=[], logs=S.safe("X/tr")))
    assert rc == 0 and sorted(os.listdir(L)) == sorted(other), (rc, err, os.listdir(L))
    ok("part logs are recognized as <key>__<job>_part<N>.log: logs of a key that extends the prefix (a/b and a/b/c) are not fetched or removed")


def test_ingest():
    """Ingest into blobs: same disk with matching size and sha256 → hard link in and record; when blobs are on another disk, do
    not read the source or compute sha256, just skip. When a hard-link source was modified in place the blob changed too:
    missing notices it, drops the record and blob (source untouched), and a later ingest checks the new content."""
    import hashlib
    body = os.urandom(5000)
    h = hashlib.sha256(body).hexdigest()
    R = fixture.tmpdir(dir=T, prefix="ing_")
    src = os.path.join(R, "data", "res", "ck.pth")
    TN.wb(src, body)
    srcs = [os.path.join(R, "data")]
    assert run_op("ingest", R, dict(srcs=srcs, files={h: ["res/ck.pth", 4999]}))[:2] == (0, [])
    assert run_op("ingest", R, dict(srcs=srcs, files={"ab" * 32: ["res/ck.pth", 5000]}))[:2] == (0, [])
    assert run_op("ingest", R, dict(srcs=srcs, files={h: [None, 5000]}))[:2] == (0, [])
    rc, got, err = run_op("ingest", R, dict(srcs=srcs, files={h: ["res/ck.pth", 5000]}))
    b = os.path.join(R, proto.blob(h))
    assert rc == 0 and got == [h] and os.path.samefile(b, src) and os.path.isfile(b + proto.BLOB_STAT), (rc, got, err)
    assert run_op("missing", R, [h])[:2] == (0, [])
    ok("ingest: same disk with matching size and sha256 is hard-linked in and size/mtime recorded; size or sha256 mismatches and missing relative paths are not taken")

    with open(src, "r+b") as f:  # modify the source in place (same size): the blob is the same inode and changes too
        f.write(b"Z" * 10)
    rc, miss, err = run_op("missing", R, [h])
    assert rc == 0 and miss == [h] and "dropping it to re-ingest" in err, (rc, miss, err)
    assert not os.path.lexists(b) and not os.path.lexists(b + proto.BLOB_STAT) and open(src, "rb").read(10) == b"Z" * 10
    assert run_op("ingest", R, dict(srcs=srcs, files={h: ["res/ck.pth", 5000]}))[:2] == (0, [])  # content no longer matches h: skip (the store resends)
    TN.wb(src, body)
    assert run_op("ingest", R, dict(srcs=srcs, files={h: ["res/ck.pth", 5000]}))[:2] == (0, [h])
    assert run_op("missing", R, [h])[:2] == (0, []) and open(b, "rb").read() == body
    ok("a hard-link source modified in place: missing notices it and drops the blob and record (source untouched); mismatched content is not taken, matching content is ingested again")

    os.remove(b + proto.BLOB_STAT)  # a blob from before records existed: missing does not hash it, ingest checks and records it
    assert run_op("missing", R, [h])[:2] == (0, [h]) and os.path.isfile(b)
    assert run_op("ingest", R, dict(srcs=[], files={h: [None, 5000]}))[:2] == (0, [h]) and os.path.isfile(b + proto.BLOB_STAT)
    assert run_op("missing", R, [h])[:2] == (0, [])
    os.remove(b + proto.BLOB_STAT)
    with open(b, "r+b") as f:
        f.write(b"Y" * 10)
    assert run_op("ingest", R, dict(srcs=[], files={h: [None, 5000]}))[:2] == (0, []) and not os.path.lexists(b)
    ok("a blob without a record: missing reports it without hashing; ingest checks it and records it, or drops it on a mismatch")

    R2 = fixture.tmpdir(dir=T, prefix="ing2_")
    shm = other_disk(R2)
    if not shm:
        print("SKIP: no other disk available (/dev/shm)")
        return
    try:
        os.symlink(shm, os.path.join(R2, "blobs"))
        src2 = os.path.join(R2, "data", "res", "ck.pth")
        TN.wb(src2, body)
        os.chmod(src2, 0)  # reading it fails
        try:
            rc, got, err = run_op("ingest", R2, dict(srcs=[os.path.join(R2, "data")], files={h: ["res/ck.pth", 5000]}))
        finally:
            os.chmod(src2, 0o644)
        assert rc == 0 and got == [] and not os.listdir(shm), (rc, got, err)
    finally:
        shutil.rmtree(shm)
    ok("ingest: with blobs on another disk, do not read the source or compute sha256, just skip (the store sends it)")


def test_bundle_since():
    """A new bundle (the code changed) records bundle_since; the same bundle rebuilt (pruned dir) does not move it."""
    built = iter([("b1", T), ("b1", T), ("b2", T)])
    saved = ST.load_state()
    try:
        ST.update_state(lambda x: (x.pop("bundle_for", None), x.pop("bundle_since", None)))
        with patched(relay.RB, build=lambda *a, **kw: next(built), OUT="/nonexistent"):
            relay.wanted_bundle()
            t1 = ST.load_state().get("bundle_since")
            relay.wanted_bundle()  # same bundle rebuilt (dir gone)
            t2 = ST.load_state().get("bundle_since")
            time.sleep(0.01)
            relay.wanted_bundle()
            t3 = ST.load_state().get("bundle_since")
    finally:
        ST.update_state(lambda x: (x.clear(), x.update(saved)))
    assert t1 and t2 == t1 and t3 > t1, (t1, t2, t3)
    ok("bundle_since moves only when the wanted bundle changes")


def test_parallel_same_target():
    """Two stagings sending the same new file to one executor at once (hub processes, here threads): blob work for one executor
    runs one at a time, so the file is pushed once and the second finds it there (no "changed since ingest", no second push
    replacing a blob under the first one's view)."""
    import threading
    src = os.path.join(T, "shared.bin")
    open(src, "wb").write(os.urandom(4096))
    hh = relay.C.sha256(src)
    files = {hh: [None, os.path.getsize(src), src]}
    calls, real, got, errs = [], RM.op, [], []

    def op(name, what, data=None, **kw):
        calls.append(("start", what, threading.get_ident()))
        if what == "push":
            time.sleep(0.5)  # a slow transfer: the other staging would ask "missing" in the meantime
        try:
            return real(name, what, data, **kw)
        finally:
            calls.append(("end", what, threading.get_ident()))

    def one():
        try:
            got.append(RT.ensure_blobs(NAME, files, say=lambda m: None))
        except Exception as e:  # noqa: BLE001
            errs.append(e)
    with patched(RM, op=op):
        ths = [threading.Thread(target=one) for _ in range(2)]
        for t in ths:
            t.start()
        for t in ths:
            t.join()
    pushes = [c for c in calls if c[:2] == ("start", "push")]
    first_end = next(i for i, c in enumerate(calls) if c[:2] == ("end", "push"))
    later = [c for c in calls[first_end:] if c[:2] == ("start", "missing")]
    assert not errs and len(got) == 2 and got[0] == got[1], (errs, got)
    assert len(pushes) == 1 and len(later) == 1 and later[0][2] != pushes[0][2], calls
    assert open(os.path.join(RROOT, proto.blob(hh)), "rb").read() == open(src, "rb").read()
    with RT.target_lock(NAME), RT.target_lock(NAME):  # nested in one thread: no self-deadlock
        pass
    ok("two stagings sending the same file to one executor at once: one at a time, pushed once, both get the blob")


def test_pin_refresh():
    """While staging, rewrite the pin periodically (remote cleanup honours pins for 12 hours) and clear it when done."""
    import threading
    pins = []
    done = threading.Event()
    ex = dict(params={}, views=[], outs=[], cleanup=[], texts={}, files=[["a/b.dat", "h1", 1, "a/b.dat", "/x/b.dat"]])
    with patched(RT, PIN_EVERY=0.05, lookup=lambda key: {}, unwanted=lambda *a: False,
                 _stage=lambda *a: (time.sleep(0.4), done.set(), "k")[2]), \
            patched(RM, op=lambda name, what, data=None, **kw: pins.append(data["hashes"]) if what == "pin" else None,
                    store_op=lambda what, data, **kw: ex if what == "export" else None):
        assert RT.stage(NAME, "k", 0) == "k"
    assert done.is_set() and len(pins) >= 4 and all(p == ["h1"] for p in pins[:-1]) and pins[-1] is None, pins
    n = len(pins)
    time.sleep(0.2)
    assert len(pins) == n, "no more writes after staging ends"
    ok("the pin is rewritten while staging, cleared when done and not written again")


# ---------------- 5. pushing bundles ----------------
def test_deploy_cleanup():
    """Prune old bundles: keep current, the newest 3, anything touched within 4 days (a running worker touches its bundle
    every loop), and anything touched since an hour before the earliest claim among tasks still claimed (after a worker
    switches bundles, tasks it carries on still use the bundle from claim time); claims=None (unknown) keeps all old bundles;
    temp files left by interrupted deploys are removed after a day."""
    src = os.path.join(T, "dk_src")
    TN.wb(os.path.join(src, "f"), b"x")
    old = time.time() - 10 * 86400
    assert relay.claim_times(None) is None and relay.claim_times(dict(bundle="x")) is None
    assert relay.claim_times(dict(taskq=dict(tasks=[dict(since=5.0), dict(since=None), dict()]))) == [5.0]
    for touched, claims, want in ((None, [], {"n", "c", "d"}), ("a", [], {"n", "c", "d", "a"}), (None, [old + 1800], {"n", "c", "d", "a"}),
                                  (None, [time.time() - 600], {"n", "c", "d"}), (None, None, {"n", "a", "b", "c", "d"})):
        r = fixture.tmpdir(dir=T, prefix="dk_")
        with mpatch(NAME, root=r):
            for i, d in enumerate("abcd"):
                os.makedirs(os.path.join(r, "code", d, BQ))
                t = old - 2 * 86400 * i if d in "ab" else time.time() - 3600 * (4 - i)
                t = time.time() - 86400 if d == touched else t
                os.utime(os.path.join(r, "code", d), (t, t))
            for d, t in (("a.tmp.1", old), ("a.tmp.1.tar", old), ("a.tmp.2", time.time())):
                os.makedirs(os.path.join(r, "code", d)) if not d.endswith(".tar") else open(os.path.join(r, "code", d), "w").close()
                os.utime(os.path.join(r, "code", d), (t, t))
            relay.deploy(NAME, "n", src, claims)
            got = set(os.listdir(os.path.join(r, "code"))) - {"current"}
            assert got == want | {"a.tmp.2"} and os.readlink(os.path.join(r, "code", "current")) == "n", (touched, claims, got)
    ok("prune: keep current, the newest 3, anything touched within 4 days, and anything touched since an hour before the earliest claim (old bundles for tasks carried on after a switch); "
       "keep all when claims are unknown; remove temp files from interrupted deploys after a day")


def test_deploy_safety():
    """Push bundles: a partial transfer installs nothing and leaves current alone; re-pushing an existing old bundle does not
    delete it in the same run; concurrent pushes leave current pointing at a complete bundle."""
    import tarfile
    import threading
    src = os.path.join(T, "ds_src")
    n_files = 200
    for i in range(n_files):
        TN.wb(os.path.join(src, "d", f"f{i}"), os.urandom(4096))
    full = lambda r, b: sum(len(fs) for _, _, fs in os.walk(os.path.join(r, "code", b)))  # noqa: E731
    tb = subprocess.run(["tar", "-C", src, "-cf", "-", "."], capture_output=True, check=True).stdout
    at = tarfile.open(fileobj=io.BytesIO(tb)).getmembers()[100].offset  # break between two files: tar does not complain
    cut = os.path.join(T, "cut_ssh")
    with open(cut, "w") as f:
        f.write(f"#!/bin/bash\nhead -c {at} | {FAKE} \"$@\"\n")
    os.chmod(cut, 0o755)
    r = fixture.tmpdir(dir=T, prefix="ds_")
    with mpatch(NAME, root=r):
        relay.deploy(NAME, "good", src)
        os.environ["RELAY_SSH"] = cut
        try:
            relay.deploy(NAME, "half", src)
            raise AssertionError("a partial transfer should fail")
        except RuntimeError:
            pass
        finally:
            os.environ["RELAY_SSH"] = FAKE
        assert os.readlink(os.path.join(r, "code", "current")) == "good" and not os.path.exists(os.path.join(r, "code", "half")), \
            os.listdir(os.path.join(r, "code"))
        ok("push bundle: partial transfer → fail, install nothing, leave current alone")

        old = time.time() - 10 * 86400
        for i, d in enumerate("abcd"):
            os.makedirs(os.path.join(r, "code", d))
            t = old if d == "a" else time.time() - 600 * (4 - i)
            os.utime(os.path.join(r, "code", d), (t, t))
        relay.deploy(NAME, "a", src)
        assert os.readlink(os.path.join(r, "code", "current")) == "a" and os.path.isdir(os.path.join(r, "code", "a")), \
            os.listdir(os.path.join(r, "code"))
        ok("re-push an old bundle already over there (rollback): switch to it and do not prune it in the same run")

    r = fixture.tmpdir(dir=T, prefix="ds_")
    with mpatch(NAME, root=r):
        errs = []

        def go(b):
            try:
                relay.deploy(NAME, b, src)
            except Exception as e:  # noqa: BLE001
                errs.append(e)
        for _ in range(3):
            th = [threading.Thread(target=go, args=(b,)) for b in ("x", "x", "y", "y")]
            [t.start() for t in th]
            [t.join() for t in th]
            cur = os.readlink(os.path.join(r, "code", "current"))
            assert not errs and full(r, cur) == n_files and all(full(r, b) == n_files for b in "xy"), (errs, cur, full(r, cur))
    ok("concurrent pushes (same and different bundles): all complete, current points at a complete bundle")


def test_site_status_format():
    """taskq site status prints an executor's queue in the one format of taskq status --queue (taskq.queue_text)."""
    import taskq
    sp = dict(env="e1")
    rs = dict(taskq=dict(enabled=True, tasks=[dict(key="a/b", nice=3, state="claimed", note="", spec=sp),
                                             dict(key="a/c", nice=0, state="done", note="", spec=sp)]),
              free=5e9, bundle="b1", squeue=[["1", "a", "RUNNING", "1:00", "q", "n1"], ["2", "b", "PENDING", "0:00", "q", "(Priority)"],
                                             ["3", "c", "PENDING", "0:00", "q", "(Priority)"]])
    saved = relay.remote_status
    buf = io.StringIO()
    try:
        relay.remote_status = lambda name: rs
        with contextlib.redirect_stdout(buf):
            assert relay.main(["status", M.executors()[0]]) == 0
    finally:
        relay.remote_status = saved
    out = buf.getvalue()
    assert out.startswith(taskq.queue_text(rs["taskq"]) + "\n"), out
    lines = taskq.queue_text(rs["taskq"]).splitlines()
    assert lines[0] == "2 tasks" and len(lines) == 3 and "a/b" in lines[1] and "a/c" not in out, lines
    assert lines[2] == "claimed 1; done 1", lines
    assert "5 GB free; code b1; jobs 1 running, 2 queued (Priority 2)" in out, out


if __name__ == "__main__":
    test_drop_refused()
    test_beat_lost()
    test_refcount()
    test_fresh_site()
    test_paused()
    test_log_site()
    test_held_by()
    test_plan()
    test_plan_task_error()
    test_hub_jobs()
    test_refused()
    test_assign()
    test_resident_worker()
    test_slurm_topup_ready()
    test_tilde_root()
    test_adapters_in_relay()
    test_place()
    test_run_lines()
    test_err_tail()
    test_e2e_path(test_e2e())
    test_outputs_used()
    test_status_blob_disk()
    test_env_remote()
    test_env_auto()
    test_view_lock()
    test_view_no_overwrite()
    test_export_plugin_error()
    test_list()
    test_logs_exact()
    test_ingest()
    test_pin_refresh()
    test_parallel_same_target()
    test_bundle_since()
    test_deploy_cleanup()
    test_deploy_safety()
    test_site_status_format()
    shutil.rmtree(T)
    shutil.rmtree(STATE_DIR)
    print("all passed")

#!/usr/bin/env python3
"""Tests for relay.py: per-check decisions (plan, assign, topup) with fake hub and remote state; the order results are moved
into the data dir (site_ops.place); an end-to-end run with a local store and a fake remote (site-slurm2, fake ssh, tunnel on
127.0.0.1); and single site_ops operations (place, list, drop with reference counting). Config is a copy of
testdata/ with temp roots and data dirs; bundled Python files are checked with the current Python.
Run: python3 queue/test_relay.py"""
import contextlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch
import io
import json
import os
import shlex
import types
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg as _cfg  # noqa: E402  core root and project repo root
QR = _cfg.rel("queue")  # queue/ under the repo root (scripts/taskq/queue when nested, queue in a standalone checkout)
BQ = _cfg.bundle_rel("queue")  # scheduler queue/ inside a bundle (always scripts/taskq/queue)
from testdata import fixture  # noqa: E402
import proto  # noqa: E402

fixture.use()
STATE_DIR = fixture.tmpdir(prefix="test_relay_state_")
os.environ["TASKQ_STATE"] = STATE_DIR  # local state (queue, jobs, ...) in a temp dir
import test_names as TN  # noqa: E402  (creates temp dir TN.TMP; TN.ROOT is the store data dir)

T = TN.TMP
HROOT = os.path.join(T, "hub_root")  # store (hub) root: store operations run the bundle here
RROOT = os.path.join(T, "remote")  # site-slurm2 root
CONF = os.path.join(T, "config")
shutil.copytree(fixture.CONFIG, CONF, ignore=shutil.ignore_patterns("__pycache__"))
with open(os.path.join(CONF, "machines.py")) as f:
    mt = re.sub(r"^FAKE = .*$", f"FAKE = {fixture.FIX!r}", f.read(), count=1, flags=re.M)
with open(os.path.join(CONF, "machines.py"), "w") as f:
    f.write(mt + f'\nMACHINES["hub"].update(root={HROOT!r}, data={TN.ROOT!r})\n'
            f'MACHINES["site-slurm2"].update(root={RROOT!r})\n')
os.environ["TASKQ_CONFIG"] = CONF


def fake_ssh(name, script):
    path = Path(T, name)
    path.write_text("#!/bin/bash\n" + script + "\n")
    path.chmod(0o755)
    return str(path)


# Skip -o, answer -O check (down while master_down exists), run locally without hub-only vars, as after a login.
UNSET = " ".join(f"-u {v}" for v in proto.HUB_ONLY_ENV)
FAKE = fake_ssh("fake_ssh", f'''while [[ $1 == -o ]]; do shift 2; done
[[ $1 == -O ]] && {{ [[ -e {T}/master_down ]] && exit 255; exit 0; }}
shift
cd / && exec env {UNSET} bash -c "$*"''')
BIN = os.path.join(T, "bin")
os.makedirs(BIN)
PORT = fixture.free_port(14000, 20000)  # not from bind(0): see fixture.free_port
os.environ.update(TASKQ_SSH=FAKE, TASKQ_REAL_SSH=FAKE, TUNNEL_URL=f"http://127.0.0.1:{PORT}", TUNNEL_BIND=f"127.0.0.1:{PORT}",
                  TUNNEL_POLL="0.1", TUNNEL_LOCK=os.path.join(T, "lock"),
                  TASKQ_LAST=os.path.join(T, "last"),
                  PATH=BIN + ":" + os.environ["PATH"])

import cfg  # noqa: E402

cfg.use_config()
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
import relay  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import relay_transfer as RT  # noqa: E402
import relay_bundle  # noqa: E402
import site_ops as SO  # noqa: E402
import common as C  # noqa: E402
import hubstate as HS  # noqa: E402
import db as HDB  # noqa: E402

assert M.machine("hub")["root"] == HROOT and M.data() == TN.ROOT, "the copied config was not used"
NAME = "site-slurm2"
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


ok = fixture.passed
raises = TestCase().assertRaises
raises_regex = TestCase().assertRaisesRegex
patched = patch.multiple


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


def mpatch(name, **kw):
    return patch.dict(M.MACHINES[name], kw)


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
    with patched(events, retries=lambda k, site, now=None, **kwargs: []):
        subs, why, failed = relay.topup("site-res", dict(jobs=gone, taskq=ready))
    assert ids(subs) == [g1["id"], g0["id"]] and subs[0]["retry"] == "its job 3 exited 1; restart 1 of 3" and not failed, (subs, why, failed)
    with patched(events, retries=lambda k, site, now=None, **kwargs: [time.time() - 60] if k == proto.RETRY_WORKER + g1["id"] else []):
        subs, why, failed = relay.topup("site-res", dict(jobs=gone, taskq=ready))
    assert ids(subs) == [g0["id"]] and why.startswith(f"{g1['id']} failed (its job 3 exited 1); started again from") and not failed, (subs, why)
    with patched(events, retries=lambda k, site, now=None, **kwargs: [time.time() - 3 * 86400 + 60] * 3):
        subs, why, failed = relay.topup("site-res", dict(jobs=gone, taskq=ready))
    fid = f"site:site-res:worker:{g1['id']}"
    assert ids(subs) == [g0["id"]] and list(failed) == [fid] and failed[fid]["data"] == dict(worker=g1["id"], start=False, retries=3) \
        and "after 3 automatic restarts" in failed[fid]["msg"] and "taskq jobs log 3 site-res" in failed[fid]["msg"] \
        and f"taskq retry worker site-res/{g1['name']}" in failed[fid]["msg"], failed
    ok("resident executor (site-res): each worker in the machine table is judged by its newest job; start one only when none runs (stopped, lost or done:"
       " nothing to wait for); a failed one is started again after the WORKER_WAITS wait (carrying why), and once those restarts are used up it is"
       " an alert pointing at taskq jobs log and taskq retry worker")
    gpu_none = "; ".join(f"no staged unclaimed task over there for {w['id']}" for w in (g1, g0))
    for jobs in ([], [wj(g1, "done", rc=0)]):
        assert relay.topup("site-res", dict(jobs=jobs, taskq=none)) == ([], f"{gpu_none}; {nocpu}", {})
    ok("resident executor: no worker is started without such a staged task (an idle exit is not a failure), and one starts when work appears")
    cpu = dict(tasks=[dict(key="e/x/0", state="free", spec=dict(device="cpu")), dict(key="a/x/1", state="claimed")])
    subs, why, _ = relay.topup("site-res", dict(jobs=[], taskq=cpu))
    assert ids(subs) == [cw["id"]] and why == gpu_none, (subs, why)
    with patched(events, retries=lambda k, site, now=None, **kwargs: [time.time()] * 3):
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
    subs, why, alerts = relay.topup(NAME, dict(taskq=two), run=lambda n, c: (1, "", "ssh down"))
    assert not subs and why == "cannot read job counts" and f"topup:{NAME}:count-probe" in alerts
    subs, why, alerts = relay.topup(NAME, dict(taskq=two), run=probe("QOS|other|10|0|0\n"))
    assert not subs and "cannot read the job count" in why and f"topup:{NAME}:count-probe" in alerts
    assert relay.topup(NAME, dict(taskq=two), run=probe(f"QOS|{q}|10|0|0\n"))[2] == {}
    assert relay.topup(NAME, dict(taskq=dict(tasks=[])), run=probe(""))[2] == {}
    ok("Slurm executor (site-slurm2): with tasks, fill the quota (to build queue time); submit nothing when full, without tasks, or when job counts cannot be read")
    limits = jobs_qos(NAME, gpu={q: ("3-00:00:00", 1)})
    with mpatch(NAME, jobs=limits):
        for spec, submits in [(dict(hours=72), False), (dict(hours=71), True), (dict(hours=72, resumable=True), True)]:
            tq = dict(tasks=[dict(key="e/x/0", state="free", spec=spec)])
            subs, why, _ = relay.topup(NAME, dict(taskq=tq), run=probe(f"QOS|{q}|10|0|0\n"))
            assert bool(subs) == submits, (spec, subs, why)
    ok("Slurm top-up includes startup time in the finite job limit but preserves resumable jobs")
    cpu = dict(enabled=True, tasks=[dict(key="e/x/0", state="free", spec=dict(device="cpu"))])
    subs, why, _ = relay.topup(NAME, dict(taskq=cpu), run=probe(f"QOS|{q}|10|0|0\n"))
    assert subs == [] and "CPU" not in why, (subs, why)
    with mpatch(NAME, jobs=jobs_qos(NAME, gpu=None)):
        assert relay.topup(NAME, dict(taskq=two), run=probe("")) == ([], "no jobs kind has a qos in the machine table", {})
    ok("Slurm executor: pure CPU tasks submit no jobs; a machine whose jobs gpu entry has no qos submits nothing")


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

    def probe(remote, worker=None, *, jobs=(), **fields):
        return relay.plan(S0([mtask(K)], jobs), NAME, RS(dict(rtask(A, remote, worker), **fields)), st)

    for state, worker in (("claimed", "123"), ("free", None)):
        acts, stuck = probe(state, worker)
        assert ops(acts) == [("beat", K)] and not stuck, (state, acts, stuck)
    ok("queued and running over there → only beat")
    acts, _ = relay.plan(S0([mtask(K, nice=-101)]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("beat", K), ("rnice", K)] and [a for a in acts if a["op"] == "rnice"][0]["nice"] == -101, acts
    acts, _ = relay.plan(S0([mtask(K, nice=-101)]), NAME, RS(rtask(A, "done")), st)
    assert "rnice" not in [a["op"] for a in acts], acts
    calls = []
    with patched(RM, rtq=lambda name, args: calls.append(args) or (0, "")):
        msgs = relay.execute(NAME, [dict(op="rnice", key=K, nice=-101)], S0([mtask(K)]))
    assert calls == [f"set-nice --nice -101 -- {A}"] and "nice -101" in msgs[0], (calls, msgs)
    ok("nice changed in the hub queue → follow over there (set-nice); done ones are not changed")

    def sj(state, **kw):
        return hjob("relay_stage", K, state, **kw)

    def fj(state, id=8, **kw):
        return hjob("relay_fetch", K, state, id=id, **kw)

    # Staging, restaging and fetching have the same retry policy and independent start times.
    for op, job, remote in (("stage", sj, RS()), ("restage", sj, RS(dict(rtask(K, "input"), input_since=1500.0))),
                            ("fetch", fj, RS(rtask(A, "done")))):
        err = f"relay{'fetch' if op == 'fetch' else 'stage'}:{K}"
        for history, retry, alert in [
            ([], True, False), ([job("running")], False, False), ([job("failed")], True, False),
            ([job("lost")], True, False), ([job("failed"), job("failed"), job("lost")], True, False),
            ([job("failed", started=10)], True, False),
            ([job("failed", id=i) for i in (5, 6, 7)], False, True),
            ([job("stopped")], False, True),
        ]:
            acts, stuck = relay.plan(S0([mtask(K)], history), NAME, remote, st if op != "stage" else {})
            assert ops(acts) == [("beat", K)] + ([(op, K)] if retry else []), (op, history, acts)
            assert set(stuck) == ({err} if alert else set()), (history, stuck)
            if alert:
                msg = stuck[err]["msg"]
                if history[-1]["state"] == "stopped":
                    assert "stopped by hand" in msg, msg
                else:
                    assert "exit 1" in msg and "taskq jobs log 7;" in msg and f"taskq retry {K} " in msg, msg
        ok(f"{op}: wait, retry after loss or failure, alert after three failures or manual stop")
    for jobs, state in (([sj("failed", started=1300) for _ in range(3)], st),
                        ([sj("failed") for _ in range(3)], dict(st, bundle_since=3000))):
        acts, stuck = relay.plan(S0([mtask(K)], jobs), NAME, RS(dict(rtask(K, "input"), input_since=1500)), state)
        assert ops(acts) == [("beat", K), ("restage", K)] and not stuck, (acts, stuck)
    ok("ignore errors before the missing-input marker or the latest bundle switch")

    now = time.time()
    for worker, fields, fetch in [
        (None, {}, True),
        ("123", dict(beat=now - 60), False),
        ("123", dict(beat=now - 3600), True),
        ("123", dict(beat=now - 3600, task_log_age=3600), True),
        ("123", {}, True),
        ("123", dict(beat=now - 3600, task_log_age=30), False),
    ]:
        acts, _ = probe("done", worker, **fields)
        assert ops(acts) == [("beat", K)] + ([("fetch", K)] if fetch else []), (worker, fields, acts)
    ok("done marker exists and the worker still claims it (the command is still writing results) → only beat, no fetch")
    ok("done marker with an expired claim (worker died without releasing) → fetch as usual; old heartbeat but the log is still being written → still claimed")
    for fetch, moves, error in [
        (None, "drop release", False),
        ("done", "drop release", False),
        ("running", "beat", False),
        ("failed", "beat", True),
    ]:
        jobs = [fj(fetch)] if fetch else []
        done = mtask(K, "done", spec=dict(archive=True))
        acts, stuck = relay.plan(S0([done], jobs), NAME, RS(rtask(A, "done")), st)
        assert ops(acts) == [(op, K) for op in moves.split()], (fetch, acts)
        assert set(stuck) == ({f"relayfetch:{K}"} if error else set()), stuck
    ok("legacy task flags cannot trigger a backup or bypass an active or failed fetch")

    state = dict(keys={NAME: {K: dict(claim_token="current", staged=1000)}})
    t = mtask(K, "done", claim_token="current", spec=dict(ws="/fixture/workspace"))
    failed_fetch = hjob("relay_fetch", K, "failed", ended=time.time() - proto.XFER_WAITS[0] - 5)
    failed_fetch["claim_token"] = "current"
    acts, _ = relay.plan(S0([t], [failed_fetch]), NAME, RS(), state)
    assert ops(acts) == [("beat", K), ("fetch", K)], acts
    failed_fetch["ended"] = time.time()
    with patched(proto, XFER_WAITS=(60, 60)):
        acts, _ = relay.plan(S0([t], [failed_fetch]), NAME, RS(), state)
    assert ops(acts) == [("beat", K)], acts
    ok("a done workspace's failed fetch can replay its receipt only after the normal retry delay")
    from contextlib import nullcontext
    local = dict(key=K, out="fixture-data")
    receipt = dict(keys={NAME: {K: dict(claim_token="current", staged=10)}})
    consume = iter(({}, {"files": 1, "links": 0}, {"files": 1, "links": 0,
                    "receipt": proto.result_receipt("current", NAME, local, [], {})}))
    with (patched(RT.ST, load_state=lambda *fields: receipt, update_state=lambda fn, *fields, **kw: fn(receipt)),
          patched(RT.taskq, claim_info=lambda _: dict(token="current", worker=NAME), Lock=nullcontext),
          patched(RT, lookup=lambda _: local),
          patched(RT.S, outputs=lambda _: dict(outs=["fixture-data"])),
          patched(RT.RM, op=lambda *a, **kw: dict(done=True, bad=[], items=[], links={}),
                  store_op=lambda *a, **kw: next(consume))):
        with raises(RT.RelayError):
            RT.fetch(NAME, K, token="current", say=lambda _: None)
        assert receipt["keys"][NAME][K]["fetch_status"] == "pending"
        with raises(RT.RelayError):
            RT.fetch(NAME, K, token="current", say=lambda _: None)
        assert receipt["keys"][NAME][K]["fetch_status"] == "pending"
        RT.fetch(NAME, K, token="current", say=lambda _: None)
        assert receipt["keys"][NAME][K]["fetch_status"] == "confirmed"
    ok("fetch leaves a pending receipt after a malformed acknowledgement and confirms only a validated reply")

    orphan_spec = dict(local, archive=True)
    orphan = dict(keys={NAME: {K: dict(claim_token="old", staged=10)}})
    identifier = ST.placement_id(NAME, K, orphan["keys"][NAME][K])
    proof = proto.result_receipt(identifier, NAME, orphan_spec, [], [])
    calls = []

    def orphan_store(op, *args, **kw):
        calls.append(op)
        assert op == "pull"
        return dict(files=1, links=0, receipt=proof if len(calls) > 1 else "wrong")

    with (patched(RT.ST, load_state=lambda *fields: orphan, update_state=lambda fn, *fields: fn(orphan)),
          patched(RT.taskq, claim_info=lambda _: None, Lock=nullcontext), patched(RT, lookup=lambda _: orphan_spec,
          target_lock=lambda *a, **kw: nullcontext(True)),
          patched(RT.S, outputs=lambda _: dict(outs=["fixture-data"]), sendable=lambda s: s),
          patched(RT.RM, op=lambda *a, **kw: dict(done=True, bad=[], items=[], links=[]), store_op=orphan_store)):
        with raises(RT.RelayError):
            RT.fetch(NAME, K, placement=identifier, say=lambda _: None)
        assert orphan["keys"][NAME][K]["orphan_receipt"] == dict(placement=identifier, proof=None)
        RT.fetch(NAME, K, placement=identifier, say=lambda _: None)
        assert orphan["keys"][NAME][K]["orphan_receipt"] == dict(placement=identifier, proof=proof)
        assert calls == ["pull", "pull"], calls
    ok("an orphan needs the exact Store receipt and never schedules another copy")

    import events
    quiet = dict(retries=lambda k, site, now=None, **kwargs: [], failures=lambda site, since: {})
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

    oom = ("Traceback", "RuntimeError: CUDA out of memory")

    def failed_at(ago, lines=oom, key=A, **tail):
        when = time.strftime("%F %T", time.localtime(time.time() - ago))
        return dict(rtask(key, "failed"), fail_tail=dict(time=when, lines=list(lines), **tail))
    first = proto.RETRY_WAITS[0]
    mounted = keymap(K)
    rec = mounted["keys"][NAME][K]
    rec.update(params=dict(mounted=dict(mounts=[dict(mode="rw")])), claim_token="leased")
    hub = mtask(K, claim_token="leased")
    remote = failed_at(first + 60)
    with patched(relay.events, **quiet):
        acts, _ = relay.plan(S0([hub]), NAME, RS(remote), mounted)
        assert nf(acts) == [("beat", K), ("fetch", K)], acts
        sync = acts[-1]["partial"]
        job = dict(fj("running"), placement=sync, claim_token="leased")
        acts, _ = relay.plan(S0([hub], [job]), NAME, RS(remote), mounted)
        assert nf(acts) == [("beat", K)], acts
        rec["synced_failure"] = sync
        acts, _ = relay.plan(S0([hub]), NAME, RS(remote), mounted)
        assert nf(acts) == [("beat", K), ("forget", K)], acts
        acts, _ = relay.plan(S0([hub], [dict(job, state="done")]), NAME, RS(rtask(K, "done")), mounted)
        assert nf(acts) == [("beat", K), ("fetch", K)] and not acts[-1].get("partial"), acts
        acts, _ = relay.plan(S0([dict(hub, state="stopped")]), NAME, RS(rtask(K, "stopped")), mounted)
        assert nf(acts) == [("beat", K), ("fetch", K)] and acts[-1]["partial"], acts
    ok("failed or stopped mounted tasks sync before release or retry; a partial receipt never completes a step")
    with patched(relay.events, **quiet):
        for task, retry, error in (
            (failed_at(first + 60), ("(oom)", "retry 1 of 3"), None),
            (failed_at(first - 60), (), None),
            (failed_at(first + 60, ("Traceback", "FileNotFoundError: x")), (), "missing"),
            (failed_at(first + 60, (), why="killed by SIGTERM (exit code 143)"), ("(killed)",), None),
        ):
            acts, stuck = probe("failed", fail_tail=task["fail_tail"])
            assert nf(acts) == [("beat", K)] + ([("forget", K)] if retry else []), (task, acts)
            assert (stuck[f"site:{NAME}:fail:{K}"]["data"]["cls"] == error if error else not stuck), stuck
            assert all(msg in acts[-1]["why"] for msg in retry), acts
    with patched(relay.events, retries=lambda k, site, now=None, **kwargs: [time.time() - 600], failures=lambda site, since: {}):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(10 * 3600)), st)
    assert nf(acts) == [("beat", K)] and not stuck, (acts, stuck)
    t3 = [time.time() - 9 * 3600, time.time() - 6 * 3600, time.time() - 3 * 3600]
    with patched(relay.events, retries=lambda k, site, now=None, **kwargs: t3, failures=lambda site, since: {}):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(failed_at(first + 60)), st)
    al = stuck.get(f"site:{NAME}:fail:{K}") or {}
    assert nf(acts) == [("beat", K)] and "after 3 automatic retries" in al.get("msg", "") and al["data"]["cls"] == "oom" \
        and f"taskq retry {K}" in al["msg"], (acts, stuck)
    sent, logged, dropped = [], [], []
    fg = [dict(op="forget", key=K, why="w")]
    hubq = type("Q", (), dict(drop=lambda self, kind, k: dropped.append((kind, k))))()
    with patched(relay.RM, rtq=lambda n, args, **kw: sent.append(args) or (0, "")), patched(events, add=lambda *a, **kw: logged.append(kw)), \
            patched(relay.taskq, ST=lambda: hubq):
        msgs = relay.execute(NAME, fg, S0([]))
    assert sent == [f"forget -- {A}"] and [(kw["kind"], kw["key"], kw["site"]) for kw in logged] == [(proto.EV_RETRY, K, NAME)] \
        and dropped == [("failtail", K)], (sent, logged, dropped, msgs)
    ok("remote FAIL of a class in RETRY_CLASSES (oom; killed, also from the reason): after each RETRY_WAITS wait from the failure or the last"
       " retry, forget there, drop the hub's copy of the failure record and log a retry event; before the wait nothing; missing: alert at once;"
       " after the last retry an alert naming the class and taskq retry")

    K9 = A9 = "D1_x/tr/9"
    st9 = keymap(K9)

    err = ("Traceback", "ValueError: bad value")

    def plan9(ago, lines):
        return relay.plan(S0([mtask(K9)]), NAME, RS(failed_at(ago, lines, A9, job="w1")), st9)

    def clear(site, ago):
        events.add("taskq", f"taskq retry {K9}", kind=proto.EV_RETRY_CLEAR, key=K9, site=site, t=time.time() - ago)
    acts, stuck = plan9(600, oom)
    assert ops(acts) == [("beat", K9), ("failtail", K9)] and not stuck, (acts, stuck)
    clear("site-res", 300)
    acts, stuck = plan9(600, oom)
    assert ops(acts) == [("beat", K9), ("failtail", K9)] and not stuck, (acts, stuck)
    clear(None, 300)
    acts, stuck = plan9(600, oom)
    fg = [a for a in acts if a["op"] == "forget"]
    assert ops(acts) == [("beat", K9), ("forget", K9)] and fg[0]["asked"] and fg[0]["why"] == "taskq retry" and not stuck, (acts, stuck)
    acts, stuck = plan9(600, err)
    assert ops(acts) == [("beat", K9), ("forget", K9)] and not stuck, (acts, stuck)
    acts, stuck = plan9(60, err)
    assert ops(acts) == [("beat", K9), ("failtail", K9)] and f"site:{NAME}:fail:{K9}" in stuck, (acts, stuck)
    clear(NAME, 30)
    acts, stuck = plan9(60, err)
    assert ops(acts) == [("beat", K9), ("forget", K9)] and not stuck, (acts, stuck)
    sent = []
    with patched(relay.RM, rtq=lambda n, args, **kw: sent.append(args) or (0, "")):
        msgs = relay.execute(NAME, fg, S0([]))
    assert sent == [f"forget -- {A9}"] and "(taskq retry)" in msgs[0] and events.retries(K9, NAME) == [], (sent, msgs, events.retries(K9, NAME))
    with patched(relay.RM, rtq=lambda n, args, **kw: (0, "")):
        relay.execute(NAME, [dict(fg[0], asked=False, why="w")], S0([]))
    assert len(events.retries(K9, NAME)) == 1, events.retries(K9, NAME)
    ok("taskq retry asked after a failure ended (EV_RETRY_CLEAR naming no executor or this one): the next pass forgets it there at once,"
       " inside the retry wait and for an error-class failure, without copying the failure record again; a retry for another executor"
       " or one asked before the failure ended changes nothing; that forget is not counted as an automatic retry")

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
    with patched(relay.events, retries=lambda k, site, now=None, **kwargs: [time.time() - 3600 * 9] * 3, failures=lambda site, since: {}):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
    al = stuck[f"site:{NAME}:fail:{K}"]
    assert ops(acts) == [("beat", K), ("failtail", K)] and why in al["msg"] and f"taskq show {K}" in al["msg"] and al["data"]["why"] == why, (acts, al)
    import plain
    assert f"({why})" in plain.problem(f"site:{NAME}:fail:{K}", al), plain.problem(f"site:{NAME}:fail:{K}", al)
    wrote, logged = [], []
    with patched(relay.taskq, write_fail_tail=lambda k, r: wrote.append((k, r)) or True), patched(events, add=lambda *a, **kw: logged.append((a, kw))):
        relay.execute(NAME, ft, S0([]))
    assert wrote == [(K, ft[0]["tail"])] and [kw["kind"] for _, kw in logged] == [proto.EV_FAILED] and logged[0][1]["data"] == dict(why=why, cls="oom", group=K, occurred=None) \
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
    err = dict(rf, fail_tail=dict(tail, occurred=time.time() - 60, lines=["step 1", "ValueError: bad input"]))
    e2 = {"x/1": dict(cls="error", group="x/1"), "x/2": dict(cls="error")}
    many = dict(retries=lambda k, site, now=None, **kwargs: [], failures=lambda site, since: e2, drain_reset=lambda site, since: since)
    with patched(relay.events, **many), patched(relay.switches, get=lambda *a, **kw: None):
        acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(err), st)
    dr = [a for a in acts if a["op"] == "drain"]
    assert dr and dr[0]["key"] == NAME and dr[0]["why"].startswith("3 different tasks failed here") and K in dr[0]["why"] \
        and f"site:{NAME}:drained" in stuck, (acts, stuck)
    for fs, r, what in (({"x/1": dict(cls="error")}, err, "fewer"), (e2, rf, "this one oom"),
                        ({"x/1": dict(cls="stall"), "x/2": dict(cls="error")}, err, "one stalled"),
                        ({"x/1": dict(cls="error", group="/ws/a"), "x/2": dict(cls="error", group="/ws/a")}, err, "one workspace"),
                        ({"x/1": dict(cls="error", group="exp:e1"), "x/2": dict(cls="error", group="exp:e1")}, err, "one experiment")):
        with patched(relay.events, retries=lambda k, site, now=None, **kwargs: [], failures=lambda site, since: fs), patched(relay.switches, get=lambda *a, **kw: None):
            acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(r), st)
        assert "drain" not in [a["op"] for a in acts] and f"site:{NAME}:drained" not in stuck, (what, acts, stuck)
    assert (relay.fail_group(dict(key="data/w/a@2", exp="e1")), relay.fail_group(dict(key="r/x", exp="e1")), relay.fail_group(dict(key="r/x"))) \
        == ("/data/w/a", "exp:e1", "r/x")
    assert proto.fail_class(dict(lines=["epoch 3", f"{proto.STALL_LINE} 2026-12-01 01:11:50: log and output dir unchanged for 30 minutes", "Terminated"],
                                 why="stalled")) == "stall" and "stall" in proto.DRAIN_SKIP and "oom" in proto.DRAIN_SKIP
    t0, sx = time.time(), "site-failures"
    events.add("relay", "a failed", kind=proto.EV_FAILED, key="a", site=sx, data=dict(cls="error", group="g1"), t=t0 - 300)
    events.add("relay", "a failed", kind=proto.EV_FAILED, key="a", site=sx, data=dict(cls="oom", group="g1"), t=t0 - 200)
    events.add("relay", "b failed", kind=proto.EV_FAILED, key="b", site="other", data=dict(cls="error"), t=t0 - 200)
    assert events.failures(sx, t0 - 3600) == {"a": dict(cls="oom", group="g1")}, events.failures(sx, t0 - 3600)
    events.add("switch", f"drain {sx}", site=sx, data=dict(name="drain", target=sx), t=t0 - 100)
    assert events.failures(sx, t0 - 3600) == {}, events.failures(sx, t0 - 3600)
    events.add("relay", "old event discovered now", kind=proto.EV_FAILED, key="old", site=sx,
               data=dict(cls="error", occurred=t0 - 500), t=t0)
    events.add("relay", "new actual event", kind=proto.EV_FAILED, key="fresh", site=sx,
               data=dict(cls="error", occurred=t0 - 10), t=t0)
    events.add("relay", "legacy event without verified occurrence", kind=proto.EV_FAILED, key="unknown", site=sx,
               data=dict(cls="error", occurred=None), t=t0)
    assert set(events.failures(sx, t0 - 3600)) == {"fresh"}, events.failures(sx, t0 - 3600)
    with patched(relay.events, failures=lambda site, since: e2, drain_reset=lambda site, since: t0 - 100), \
            patched(relay.switches, get=lambda *a, **kw: None):
        assert not relay.auto_drain(sx, t0, {"late": dict(cls="error", occurred=t0 - 500)})
        assert relay.auto_drain(sx, t0, {"fresh": dict(cls="error", occurred=t0 - 10)})
    ok("late-discovered failures cannot drain a site after their actual window or after a reset")
    for by, shown in ((proto.DRAIN_BY, True), ("someone", False)):
        with patched(relay.events, **many), patched(relay.switches, get=lambda *a, **kw: dict(by=by, why="w")):
            acts, stuck = relay.plan(S0([mtask(K)]), NAME, RS(rf), st)
        assert "drain" not in [a["op"] for a in acts] and (f"site:{NAME}:drained" in stuck) == shown, (by, acts, stuck)
    with patched(relay.switches, put=lambda *a, **kw: put.append((a, kw)) or {"value": "soft"}), patched(relay, push_switches=lambda *a, **kw: pushed.append(kw) or (["pushed"], {})):
        msgs = relay.execute(NAME, [dict(op="drain", key=NAME, why="w")], S0([]))
    assert put == [(("drain", NAME, "soft"), dict(why_="w", who=proto.DRAIN_BY, automatic=True))] and pushed == [dict(now=True)] and "pushed" in msgs, (put, pushed, msgs)
    oid = proto.alert_id("site", NAME, "drained")
    parked = {oid: {}}
    with (patched(relay.switches, put=lambda *a, **kw: None, get=lambda *a, **kw: {"by": "operator"}),
          patched(relay, push_switches=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("unexpected push")))):
        msgs = relay.execute(NAME, [dict(op="drain", key=NAME, why="w")], S0([]), stuck=parked)
    assert not msgs and not parked
    txt = plain.problem(f"site:{NAME}:drained", dict(msg="m", data={}))
    assert f"taskq drain {NAME} --clear" in txt, txt
    ok("DRAIN_FAILS different tasks failing on one executor within DRAIN_WINDOW (this pass's included): a soft drain switch by the relay with"
       " the reason, pushed at once, and a pushed problem site:<name>:drained while that drain stands; fewer, or already drained: no new drain;"
       " stall and oom failures (DRAIN_SKIP) do not count, and failures of one workspace dir or one experiment count once")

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

    for hub, remote, expected in [
        (mtask(K, "stopped"), rtask(A, "claimed", "123"), ["beat", "rstop"]),
        (mtask(K, "stopped"), rtask(A, "stopped", "123"), ["beat"]),
        (mtask(K, "stopped"), rtask(A, "stopped"), ["release"]),
        (mtask(K, "stopped", None), rtask(A, "stopped"), []),
        (mtask(K), rtask(A, "stopped"), ["beat", "rresume"]),
        (mtask(K, "free", None), rtask(A, "free"), ["rstop"]),
        (mtask(K, "done", None), rtask(A, "stopped"), ["drop"]),
        (mtask(K, "free", None), rtask(A, "stopped"), ["drop"]),
    ]:
        acts, stuck = relay.plan(S0([hub]), NAME, RS(remote), st)
        assert ops(acts) == [(op, K) for op in expected] and not stuck, (hub, remote, acts, stuck)
    ok("stop and resume reconcile claimed, unassigned, running and already stopped tasks")
    for state in (None, "running", "done", "failed", "stopped", "lost"):
        acts, stuck = relay.plan(S0([mtask(K, "stopped")], [sj(state)] if state else []), NAME, RS(), {})
        assert ops(acts) == [("beat" if state == "running" else "release", K)] and not stuck, (state, acts, stuck)
    acts, _ = relay.plan(S0([mtask(K, "stopped")], [sj("running")]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("beat", K), ("rstop", K)], acts
    ok("a stopped staging claim survives until staging ends and any remote copy is stopped")

    stopped = S0([mtask(K, "stopped", claim_token="cancelled")])
    pending = keymap(K)
    rec = pending["keys"][NAME][K]
    rec.update(claim_token="cancelled", staged=1002)
    retired, _ = relay.plan(S0([]), NAME, RS(), pending)
    assert ops(retired) == [("abandon", K)]
    active, _ = relay.plan(S0([], [dict(sj("running"), claim_token="cancelled")]), NAME, RS(), pending)
    assert not active
    acts, _ = relay.plan(stopped, NAME, RS(), pending)
    assert [a["op"] for a in acts] == ["beat", "abandon", "release"], acts
    with patched(ST, update_state=lambda fn, *args: fn(pending), load_state=lambda *args: pending), patched(RM, op=lambda *a: {}):
        # Even a done task must keep exclusive ownership of output paths until its store fetch retires the record.
        with raises(RT.RelayError):
            RT.check_overlap(NAME, "other", [rec["outs"][0] + "/child"])
        with raises(RT.RelayError):
            RT.abandon(NAME, K, "old", 1002)
        with raises(RT.RelayError):
            RT.abandon(NAME, K, "cancelled", 1001)
        assert K in ST.keys_of(pending, NAME)
        RT.abandon(NAME, K, "cancelled", 1002)
        assert not ST.keys_of(pending, NAME) and rec["views"][0] in ST.cold_of(pending, NAME)
    ok("only the cancelled unqueued generation is retired; tracked outputs stay protected until then")

    acts, _ = relay.plan(S0([mtask(K, "free", worker=None)]), NAME, RS(rtask(A, "stopped"), tasks={A: dict(final=False, resumable=True)}), st)
    assert ops(acts) == [], acts
    acts, stuck = relay.plan(S0([]), NAME, RS(rtask("D999_zz/tr/0", "free")), st)
    assert ops(acts) == [] and list(stuck) == [f"site:{NAME}:orphan:D999_zz/tr/0"], stuck
    acts, stuck = relay.plan(S0([mtask(K, "claimed", "other")]), NAME, RS(rtask(A, "claimed", "123")), st)
    assert ops(acts) == [] and list(stuck) == [f"site:{NAME}:orphan:{K}"], stuck
    ok("present over there but not assigned to it: do not let it run; drop when the hub queue is done, or resumed unassigned while the remote side has no progress; unmapped or running ones alert site:<name>:orphan")

    for state in ("free", "stopped"):
        acts, stuck = relay.plan(S0([mtask(K, "claimed", "other")]), NAME, RS(rtask(A, state)), st)
        assert ops(acts) == [("drop", K)] and not acts[0].get("gone") and not stuck, (state, acts)
    acts, _ = relay.plan(S0([mtask(K, "claimed", "other")]), NAME, RS(), st)
    assert ops(acts) == [], acts
    dst = dict(keys={NAME: {K: dict(st["keys"][NAME][K], dropped=1.0)}})
    for mt in ([mtask(K, "claimed", "other")], [mtask(K, "done", "other")], []):
        acts, _ = relay.plan(S0(mt), NAME, RS(), dst)
        assert ops(acts) == [("drop", K)] and acts[0].get("gone"), (mt, acts)
    ok("reassigned to another executor in the hub queue (stopped over there too) → drop the remote task and results; remote task dropped but paths left (dropped) → remove only the paths")

    sst = dict(keys={NAME: {K: dict(st["keys"][NAME][K], staged=1500.0)}})
    placed_id = ST.placement_id(NAME, K, sst["keys"][NAME][K])
    for mt in ([mtask(K, "claimed", "other")], [mtask(K, "free", worker=None)], [mtask(K, "stopped", worker=None)], []):
        for jobs, expected in [
            ([], [("fetch", K)]),
            ([dict(fj("running", id=9), placement=placed_id)], []),
            ([fj("done", id=9, started=10.0)], [("fetch", K)]),  # a fetch from before this staging is not this run's
            ([fj("done", id=9)], [("fetch", K)]),  # unbound history is not proof
            ([dict(fj("done", id=9), placement="older")], [("fetch", K)]),
            ([dict(fj("done", id=9), placement=placed_id, to=None)], [("fetch", K)]),
            ([dict(fj("done", id=9), placement=placed_id)], [("fetch", K)]),
        ]:
            acts, stuck = relay.plan(S0(mt, jobs), NAME, RS(rtask(A, "done")), sst)
            assert ops(acts) == expected and not stuck, (mt, jobs, acts, stuck)
        acts, stuck = relay.plan(S0(mt, [dict(fj("failed", id=i), placement=placed_id) for i in (7, 8, 9)]), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == [] and list(stuck) == [f"relayfetch:{K}"] and "its results stay on" in stuck[f"relayfetch:{K}"]["msg"], (mt, acts, stuck)
        acts, stuck = relay.plan(S0(mt), NAME, RS(dict(rtask(A, "done", "123"), beat=time.time())), sst)
        assert ops(acts) == [] and not stuck, (mt, acts, stuck)
    acts, stuck = relay.plan(S0([mtask(K, "done", "other")]), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("drop", K)] and not stuck, (acts, stuck)
    acts, stuck = relay.plan(S0([], []), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("fetch", K)], acts
    sst["keys"][NAME][K]["orphan_receipt"] = dict(placement="older", proof="fixture")
    acts, stuck = relay.plan(S0([], []), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("fetch", K)], acts
    sst["keys"][NAME][K]["orphan_receipt"] = dict(placement=placed_id, proof="fixture")
    acts, stuck = relay.plan(S0([], []), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("drop", K)] and acts[0]["placement"] == (
        sst["keys"][NAME][K].get("claim_token"), sst["keys"][NAME][K]["staged"]), acts
    acts, stuck = relay.plan(S0([mtask(K, "claimed", "other")], [dict(fj("done", id=9, ended=time.time() - proto.FETCH_LATE - 60), placement=placed_id)]), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [] and "still does not see it as done" in stuck[f"relayfetch:{K}"]["msg"], (acts, stuck)
    ok("finished over there but no longer assigned to it in the hub queue (released, reassigned or removed): fetch first, drop only once the "
       "store has the results (hub queue shows done; removed from the queue: its fetch succeeded); a failed fetch keeps them and alerts; "
       "a worker still holding it is left to finish writing")

    acts, stuck = relay.plan(S0([mtask(K)]), NAME, None, dict(st, last_ok={NAME: time.time() - 3 * 3600}))
    assert ops(acts) == [("beat", K)] and f"site:{NAME}:down" in stuck, stuck
    acts, stuck = relay.plan(S0([mtask(K)]), NAME, None, dict(st, last_ok={NAME: time.time() - 600}))
    assert ops(acts) == [("beat", K)] and not stuck
    ok("unreachable: only renew hub claims; alert after 2 hours")
    for rc, diagnostic, cause in [(1, "ModuleNotFoundError: private detail", "ModuleNotFoundError"),
                                  (255, "private detail", "transport"), (124, "private detail", "timed out"),
                                  (0, "private detail", "invalid executor reply")]:
        s = S0([mtask(K)])
        errors = s["status_errors"] = {}
        with patch.object(RM, "unreachable", return_value=None), patch.object(C, "run", return_value=(rc, "", diagnostic)):
            assert relay.remote_status(NAME, errors=errors) is None
        _, stuck = relay.plan(s, NAME, None, dict(st, last_ok={NAME: time.time() - 3 * 3600}))
        problem = stuck[f"site:{NAME}:down"]
        import plain
        assert cause in problem["msg"] and cause in plain.problem(f"site:{NAME}:down", problem)
        assert "private detail" not in str(problem)
    ok("status alerts preserve the failure category without forwarding remote stderr")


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
        ctx = dict(rs=RS(), st={}, drains={NAME: dict(why="outside its window", until=None)})
        stopped, shown = {}, {}
        out, why = relay.assign(S0(cands), {NAME: ctx}, placed=shown)
        assert not out[NAME] and "outside its window" in why[NAME] and shown["blocked"][K2] == "drained", (out, why, shown)
        ctx.update(drains={}, acts=[dict(op="drop", key=K2, gone=True)])
        out, _ = relay.assign(S0(cands), {NAME: ctx}, placed=stopped)
        assert ops(out[NAME]) == [("take", K3)] and K2 in stopped["waits"], (out, stopped)
        ok("a window drain rules out a site even before it is persisted; pending cleanup holds that key back")
        for state in ("claimed", "busy", "done"):
            old_remote = dict(rtask(K2, state, "worker"), beat=time.time())
            out, _, _ = run(cands, {NAME: (RS(old_remote), keymap(K2)), "site-slurm": (RS(), {})})
            assert [op for acts in out.values() for op in acts] == [("take", K3)], (state, out)
        other = {"site-slurm": dict(rs=RS(), st={}), NAME: dict(rs=RS(rtask(K2, "done")), st={})}
        out, _ = relay.assign(S0(cands[:1], [hjob("relay_fetch", K2, "running")]), other)
        assert not any(out.values()), out
        out, _ = relay.assign(S0(cands[:1]), other)
        assert ops(out["site-slurm"]) == [("take", K2)], out
        ok("a running executor or active fetch prevents redispatch after release; an old unclaimed done marker alone does not")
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
        mt = {"tasks": [mtask(K)]}
        def pending_for(st_, rs_):
            return relay.site_for(NAME, rs_, st_, mt, states={}, drains={}).pending_inputs

        assert pending_for({}, RS()) == {"prepared/D1_x"}
        assert pending_for(dict(keys={NAME: {K: record(K, accepted=False)}}), RS(rtask(K, "free"))) == {"prepared/D1_x"}
        assert pending_for(keymap(K), RS(rtask(K, "free"))) == set()
        assert not relay.site_for(NAME, RS(), {}, {"tasks": [mtask(K, "free", None)]}, states={}, drains={}).pending_inputs
        ok("reservations follow an unfinished Hub claim until executor acceptance or cancellation; a partial record is not ready")
        full = [mtask(K), mtask(K5), mtask(K0, "free", None, nice=-100, order=5)] + [dict(t, nice=t["nice"] + 3) for t in cands]
        out, _, _ = run(full, {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: [("drop", K), ("release", K), ("take", K0)]}, out
        out, _, _ = run([mtask(K), mtask(K0, "free", None, nice=-100, order=5)] + cands[:1], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: [("drop", K), ("release", K), ("take", K0), ("take", K2)]}, out
        ok("negative nice uses the same idle swap and ready capacity as every other task")

        late = [mtask(K2, "free", None, nice=6), mtask(K3, "free", None, nice=7)]
        out, why, _ = run([mtask(K), mtask(K5, nice=6)] + late, {NAME: (RS(rtask(K, "stopped"), rtask(K5, "free")), st2)})
        assert out == {NAME: []} and "full" in why[NAME], (out, why)
        ok("stopped over there and about to resume also counts as reserved")
        def swap(waiting, *remote, **space):
            occupied = [mtask(K), mtask(K5, nice=6)]
            out, _, _ = run(occupied + waiting, {NAME: (RS(*remote, **space), st2)})
            return out

        one = [mtask(K2, "free", None, nice=3)]
        free = (rtask(K, "free"), rtask(K5, "free"))
        swapped = {NAME: [("drop", K5), ("release", K5), ("take", K2)]}
        assert swap(one, *free) == swapped
        assert swap(one, rtask(K, "claimed", "1"), free[1]) == {NAME: [("take", K2)]}
        for f in (dict(runs=[dict(epochs_done=300)]), dict(resumable=True, runs=[])):  # half-done: hit the time limit and the worker released it
            out = swap(one, *free, tasks={K5: f})
            assert out == {NAME: [("drop", K), ("release", K), ("take", K2)]}, (f, out)  # swap in the one without progress
        assert swap(cands, *free) == swapped  # only one swap per kind per pass
        assert swap(late[:1], *free) == {NAME: []}
        assert swap(one, rtask(K, "free", "9"), rtask(K5, "free", "9")) == {NAME: []}
        assert swap(one, *free, free=45e9) == {NAME: []}
        ok("full and a higher-priority hub task exists: release a staged unclaimed one (drop remotely first, then release) and swap it in; never swap a running or claimed one, the same nice, or one with progress (released at the time limit); no swap without room; one per kind per pass")

        E1, E2 = "D7_f/ev/0", "D8_g/ev/0"
        ctask = lambda key, nice=3: dict(mtask(key, "free", None, nice=nice), spec=dict(mtask(key)["spec"], device="cpu"))  # noqa: E731
        out, why, _ = run([mtask(K), ctask(E1), ctask(E2, 4)], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: []} and "no task in the queue can go to it" in why[NAME], (out, why)
        out, why, _ = run([mtask(K), ctask(E1), ctask(E2, 4)] + cands, {NAME: (RS(rtask(K, "free")), st), "site-res": (RS(), {})})
        assert out == {NAME: [], "site-res": [("take", E1), ("take", K2), ("take", E2), ("take", K3)]}, out
        ok("pure CPU tasks go only to machines with a CPU worker (site-res); GPU and CPU each reserve ready slots independently")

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

        def drains(*targets):
            return patched(relay.switches, rows=lambda now=None: [dict(name="drain", target=t, why="away", until=None, t=0) for t in targets])
        urgent = mtask(K0, "free", None, nice=-100, order=5)
        for t in ("site-slurm", "site-slurm/gpu"):
            with drains(t):
                out, why, _ = run([cands[0], urgent], both())
            assert out == {NAME: [("take", K0), ("take", K2)], "site-slurm": []} and "drained (away)" in why["site-slurm"], (t, out, why)
        with drains("site-res/gpu1"):
            out, _, _ = run(cands[:1], {"site-res": (RS(), {})})
        assert out == {"site-res": [("take", K2)]}, out
        with drains("site-res/gpu1", "site-res/gpu0"):
            out, why, _ = run(cands[:1], {"site-res": (RS(), {})})
        assert out == {"site-res": []} and "gpu workers drained (away)" in why["site-res"], (out, why)
        ok("a drained machine, or one whose workers of that kind are all drained, is assigned nothing of that kind, nice < 0 included; "
           "the next machine takes it; one drained worker among several does not stop the machine")

        with mpatch(NAME, ssh="fake-shared"), mpatch("site-slurm", ssh="fake-shared"):
            small = RS(free=(30 + 10 + 10 + 5) * 1e9, dev=7)  # one task (inputs 10 + outputs 10) fits, two do not
            out, why, _ = run(cands[:2], {NAME: (small, {}), "site-slurm": (dict(small), {})})
            assert out == {NAME: [], "site-slurm": [("take", K2)]} and K3 not in str(out), (out, why)
            out, _, _ = run(cands[:2], {NAME: (small, {}), "site-slurm": (dict(small, dev=8), {})})
            assert out == {NAME: [("take", K3)], "site-slurm": [("take", K2)]}, out
        ok("machines on the same disk (same ssh, same disk id): deduct what this pass already planned together; different disks count separately")

        on = (rtask(K, "claimed", "1"), rtask("D9_h/tr/0", "done"), rtask("D9_h/tr/1", "claimed", "2"))
        OUT = proto.OUT_GB
        sep = RS(*on, free=(3 * OUT + 38) * 1e9, out_by_task={K: 8e9, "D9_h/tr/0": 4e9}, dev=1)
        out, _, _ = run([mtask(K)] + cands, {NAME: (sep, st)})
        assert out == {NAME: [("take", K2)]}, out  # 3×OUT+38+12 free; after reserving OUT for each of the 3 remote tasks 50 is left: one claim (10 input + OUT) leaves 30, the second 10 < 30
        out, why, _ = run([mtask(K)] + cands, {NAME: (dict(sep, out_by_task={}), st)})
        assert out == {NAME: []} and "no room" in why[NAME], (out, why)
        ok("reserve out_gb (default proto.OUT_GB) for every remote task (done but not fetched, and claimed this pass) and add back what they already wrote; "
           "inputs and outputs both count against the root's disk")

        # An overrun must not cancel another task's unwritten reservation or manufacture free space.
        full = RS(*on, free=65e9, out_by_task={K: 80e9}, dev=1)
        out, why, _ = run([mtask(K)] + cands, {NAME: (full, st)})
        assert out[NAME] == [] and "25 GB left" in why[NAME], (out, why)
        with mpatch(NAME, ssh="fake-shared"), mpatch("site-slurm", ssh="fake-shared"):
            a = RS(rtask(K, "claimed", "1"), free=55e9, dev=7)
            b = RS(free=55e9, dev=7)
            out, why, _ = run([mtask(K)] + cands, {NAME: (a, st), "site-slurm": (b, {})})
            assert out == {NAME: [], "site-slurm": []}, (out, why)
        ok("existing reservations count across sites sharing a disk, each task offsets at most its own reservation")

        out, why, _ = run([mtask(K)] + cands, {NAME: (None, st)})
        assert out == {} and why[NAME] == "status unavailable", (out, why)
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

    st = dict(keys={NAME: {k: dict(v) for k, v in keys.items()}})
    seen = []

    def drop(key):
        seen.clear()
        msgs = relay.execute(NAME, [dict(op="drop", key=key)], S0([]))
        assert key not in st["keys"][NAME], (key, msgs)
        return [d["paths"] for w, d in seen if w == "drop"], set(ST.cold_of(st, NAME))
    with patched(RM, op=lambda name, what, data=None, **kw: (seen.append((what, data)), 1)[1], rtq=lambda name, cmd: (0, "")), \
            patched(ST, load_state=lambda *fields: st, update_state=lambda fn, *fields: fn(st)):
        assert drop("ev") == ([["an/X/frag_0/eval"]], {"raw/A/gt/a.dat"})
        assert drop("inf") == ([["pred/X/tr/frag_0"]], {"raw/A/gt/a.dat", "raw/A/img/a.dat", "res/X/tr/dataset.json"})
        assert drop("t1") == ([["res/X/tr/frag_1"]], {"raw/A/gt/a.dat", "raw/A/img/a.dat", "res/X/tr/dataset.json"})
        assert drop("t0") == ([["res/X/tr/frag_0"]], {"raw/A/gt/a.dat", "raw/A/img/a.dat", "res/X/tr/dataset.json", "pre/X"})
    ok("drop removes the task's outputs no other task uses at once (plus its own log); its inputs no other task uses go cold "
       "(not removed); an input that is another task's output or input stays as it is")


def test_drop_refused():
    """When the remote side refuses to drop a task (someone is running it), remove no results and do not release in the hub
    queue; a task dropped last time without its results is cleaned as usual."""
    K = "D1_x/tr/0"
    seen, central = [], []
    acts = [dict(op="drop", key=K), dict(op="release", key=K, why="test")]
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
            assert set(ST.cold_of(ST.load_state(), NAME)) == set(record(K)["views"]), ST.load_state().get("cold")
        finally:
            ST.update_state(lambda st: (st.get("keys", {}).get(NAME, {}).pop(K, None), (st.get("cold") or {}).pop(NAME, None)))
    with patched(RT, drop_remote=lambda *a, **kw: "still running"), patched(relay.taskq, run=lambda args: central.append(args)):
        central.clear()
        relay.execute(NAME, acts + [dict(op="take", key="replacement", nice=1, after_drop=K)], S0([]))
        assert not central, central
    ok("a refused drop prevents the matching replacement from being assigned")
    ok("remote refuses to drop (exit 3), or another failure/unreachable → remove no results and do not release; task already dropped (exit 4) → clean results as usual; "
       "task dropped but paths left → release as usual, record dropped, remove paths next pass")


def test_drop_after_lost_receipt():
    key, token = "fixture/replay_drop", "fixture-assignment"
    stored = dict(keys={NAME: {key: dict(record(key), claim_token=token, staged=1000)}})
    touch = []

    def update(fn, *fields):
        return fn(stored)

    snapshot = S0([mtask(key, claim_token=token)])
    with (patched(ST, load_state=lambda *fields: stored, update_state=update),
          patched(RM, rtq=lambda *_: None, op=lambda n, what, data=None: touch.append(what))):
        assert RT.drop_remote(NAME, key) and not touch
    assert stored["keys"][NAME][key]["drop_pending"] == token
    acts, _ = relay.plan(snapshot, NAME, RS(), stored)
    assert ops(acts) == [("beat", key), ("drop", key), ("release", key)], acts
    changed = S0([mtask(key, claim_token="successor")])
    later, _ = relay.plan(changed, NAME, RS(), stored)
    assert not any(a["op"] in ("drop", "release") for a in later), later
    with (patched(ST, load_state=lambda *fields: stored, update_state=update),
          patched(RM, rtq=lambda *_: (proto.EXIT["gone"], ""), op=lambda n, what, data=None: touch.append(what))):
        assert RT.drop_remote(NAME, key, gone=True) is None
    assert touch == ["drop"] and key not in stored["keys"][NAME]
    ok("drop intent survives an unconfirmed reply and cannot remove a new assignment's results")


def test_pending_placement_not_resumed():
    key = "fixture/stopped-awaiting-placement"
    old = record(key, claim_token="old", staged=1000)
    state = dict(keys={NAME: {key: old}})
    snap = S0([mtask(key, claim_token="new")])
    rs = RS(rtask(key, "stopped"))
    acts, _ = relay.plan(snap, NAME, rs, state)
    assert ops(acts) == [("beat", key), ("stage", key)], acts
    old.update(claim_token="new", accepted=False)
    acts, _ = relay.plan(snap, NAME, rs, state)
    assert ops(acts) == [("beat", key), ("stage", key)], acts
    old.update(accepted=True)
    acts, _ = relay.plan(snap, NAME, rs, state)
    assert ops(acts) == [("beat", key), ("rresume", key)], acts
    old.update(staged=1001)
    calls = []
    with patched(ST, load_state=lambda *args: state), patched(RM, rtq=lambda *_: calls.append(True)):
        assert "placement changed" in RT.drop_remote(NAME, key, expected=("new", 1000))
    assert not calls
    ok("a stopped predecessor stays stopped until the new staging is accepted, and a stale drop does not edit it")


def test_plan_task_error():
    """One task raising while planning (a plugin, a bad record) only affects that task: its actions are rolled back, it keeps
    its claim (beat) and gets its own alert; the other tasks are planned as usual."""
    K, K2 = "D1_x/tr/0", "D2_y/tr/0"
    damaged = hjob("relay_stage", K, "running", started=None)
    acts, stuck = relay.plan(S0([mtask(K), mtask(K2)], [damaged]), NAME, RS(), {})
    assert ops(acts) == [("beat", K), ("beat", K2), ("stage", K2)], acts
    assert "TypeError" in stuck[proto.alert_id("site", NAME, "error", K)]["msg"], stuck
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

    # Check the real job log before exit, using the interpreter flags selected by execute().
    # This local stand-in starts no transfer and waits on a test-only release file.
    progress_key = "fixture/live-progress"
    gate = os.path.join(d, "fixture-progress-release")
    script = f"from pathlib import Path; import time\nprint('waiting for local fixture')\nwhile not Path({gate!r}).exists(): time.sleep(0.02)"
    live = []

    def start_fixture(step, key, cmd, site, label, **meta):
        prefix = shlex.split(cmd)[:2]
        live.append(relay.refill.add(step, key, shlex.join([*prefix, "-c", script]), site, label, **meta))
        return live[-1]

    relay.execute(NAME, [dict(op="fetch", key=progress_key)], S0([mtask(progress_key)]), run_add=start_fixture)
    jid = live[0]
    log = J.path(d, jid, "log")
    try:
        until = time.monotonic() + 5
        visible = False
        while time.monotonic() < until:
            try:
                with open(log) as f:
                    visible = "waiting for local fixture" in f.read()
            except FileNotFoundError:
                pass
            if visible:
                break
            time.sleep(0.02)
        assert visible and J.get(d, jid)["state"] == "running"
        ok("relay job progress is readable before a waiting job exits")
    finally:
        with open(gate, "w"):
            pass
        ended(jid)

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

    site = relay.site_for(NAME, RS(bundle="b1"), st, dict(tasks=[]))
    assert "refused this spec" in site.block(K, {}) and site.block(K2, {}) is None
    site = relay.site_for(NAME, RS(bundle="b2"), st, dict(tasks=[]))
    assert site.block(K, {}) is None
    ok("assign: an executor does not take a task its queue refused while it runs the same bundle")

    st2 = dict(refused={NAME: {K: dict(bundle="b1"), K2: dict(bundle="b2")}, "other": {K: dict(bundle="b1")}})
    RT.keep_refused(st2, NAME, None)
    assert set(st2["refused"][NAME]) == {K, K2}
    RT.keep_refused(st2, NAME, "b2")
    RT.keep_refused({}, NAME, "b2")
    assert st2["refused"] == {NAME: {K2: dict(bundle="b2")}, "other": {K: dict(bundle="b1")}}, st2
    ok("a bundle switch forgets that executor's refusals made with other bundles")


def test_refusal_bundle_evidence():
    key, old, active = "fixture/refusal", "a" * 16, "b" * 16
    state = dict(refused={NAME: {"fixture/current": dict(bundle=active)}})
    seen = []

    def rejected(_site, cmd, **kwargs):
        seen.append(cmd)
        return proto.EXIT["spec_refused"], f"@@BUNDLE {old}\n", "unsupported shape"

    with patched(RM, rsh=rejected):
        rc, err, actual = RM.rtq(NAME, "add --spec-stdin", identify_bundle=True)
    assert rc == proto.EXIT["spec_refused"] and err == "unsupported shape" and actual == old and "pwd -P" in seen[0]
    with patched(RM, current_bundle=lambda _: active), patched(ST, update_state=lambda fn, *fields: fn(state)):
        RT.refuse(NAME, key, err, say=lambda _: None, bundle=actual)
        assert state["refused"][NAME] == {"fixture/current": dict(bundle=active)}
        with raises(RT.RelayError):
            RT.refuse(NAME, key, err, say=lambda _: None, bundle=None)
    with patched(RM, current_bundle=lambda _: old), patched(ST, update_state=lambda fn, *fields: fn(state)):
        RT.refuse(NAME, key, err, say=lambda _: None, bundle=actual)
    assert state["refused"][NAME][key]["bundle"] == old and "fixture/current" in state["refused"][NAME]
    ok("a refusal is attributed to the physical bundle that produced it, without poisoning new-bundle eligibility")


def test_claim_round():
    key = "test/claim"
    rs = RS(rtask(key, "done"))
    st = keymap(key)
    row = mtask(key, claim_token="new")
    st["keys"][NAME][key]["claim_token"] = "new"
    for to, token in [(NAME, "old"), ("other", "new"), (NAME, None)]:
        old = dict(hjob("relay_fetch", key, "done"), to=to, claim_token=token)
        acts, stuck = relay.plan(S0([row], [old]), NAME, rs, st)
        assert ops(acts) == [("beat", key), ("fetch", key)] and not stuck, (acts, stuck)
    rs["taskq"]["tasks"][0].update(worker="worker", beat=time.time())
    assert relay.site_view(NAME, rs, st)[key]["state"] == "claimed"
    assert ops(relay.plan(S0([row]), NAME, rs, st)[0]) == [("beat", key)]
    st["keys"][NAME][key]["claim_token"] = "old"
    acts, stuck = relay.plan(S0([row]), NAME, rs, st)
    assert ops(acts) == [("beat", key)] and proto.alert_id("site", NAME, "orphan", key) in stuck
    sent, ci = [], dict(worker=NAME, token="old")
    with patched(relay.taskq, claim_info=lambda k: ci), patched(RT, drop_remote=lambda *a, **kw: sent.append("drop")):
        acts = [dict(op="drop", key=key), dict(op="release", key=key, why="done")]
        msgs = relay.execute(NAME, acts, S0([row]))
        assert not sent and all("no longer holds" in m for m in msgs), msgs
        ci["token"] = "new"
        relay.execute(NAME, [dict(op="fetch", key=key)], S0([row]), run_add=lambda *a, **kw: sent.append((a[2], kw)))
        assert "--token new" in sent[0][0] and sent[0][1] == dict(claim_token="new"), sent
        sent.clear()
        st["keys"][NAME][key]["claim_token"] = "new"

        def listing(*a):
            ci["token"] = "later"
            return dict(done=True, bad=[], items=[], links=[])

        with patched(ST, load_state=lambda *fields: st), patched(RM, op=listing, store_op=lambda *a, **kw: sent.append("pull")), \
                patched(RT, lookup=lambda k: dict(key=k, out="out")), patched(RT.S, outputs=lambda sp: dict(outs=["out"])):
            with raises_regex(RT.RelayError, "no longer holds"):
                RT.fetch(NAME, key, token="new")
            assert not sent, sent
    ok("claim tokens fence transfer history, execution, and a fetch whose claim changed during listing")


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
    acts = [dict(op="beat", key=K), dict(op="beat", key=K2), dict(op="drop", key=K), dict(op="release", key=K, why="x"),
            dict(op="drop", key=K2), dict(op="release", key=K2, why="x")]
    with patched(relay.taskq, run=central), patched(RT, drop_remote=lambda name, k, gone=False: removed.append(k)):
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
                patched(relay, remote_status=lambda n, ws=(), errors=None: seq.pop(0) if seq else None,
                     wanted_bundle=wanted, deploy=dep, write_status=lambda n, rs, st: calls.append(("status", rs.get("bundle"))),
                     plan=lambda s, n, rs, st: calls.append(("plan", rs and rs.get("bundle"))) or ([], {})), \
                patched(ST, update_state=lambda fn, *fields: None, load_state=lambda *fields: {}):
            c = relay.prepare(s, W, False)
        assert (("cur",) in calls) == (not old), calls
        calls = [x for x in calls if x != ("cur",)]
        if fail:
            assert calls == [("plan", None)] and c["rs"] is None, (fail, old, cur, calls)
        else:
            assert calls == [("deploy", W, "b1"), ("status", "b1"), ("plan", "b1")] and c["rs"]["bundle"] == "b1", (cur, calls)
    ok("a new machine with no bundle deploys first, then reads status; a failed deploy (new machine or bundle switch) counts as unreachable this pass")
    ok("status unreadable with an old remote bundle (it cannot run the new status script) → try one switch and read again; already new but unreachable → no deploy, treat as unreachable")


def test_remote_edit_unconfirmed():
    first, second = "fixture/first", "fixture/second"
    acts = [dict(op="rstop", key=first), dict(op="rnice", key=second, nice=2), dict(op="take", key="new", nice=2)]
    seen, unavailable = [], set()
    with patched(relay.RM, rtq=lambda name, cmd: seen.append(cmd)), patched(relay.taskq, run=lambda *_: [0, "", ""]):
        msgs = relay.execute(NAME, acts, S0([]), unavailable=unavailable)
    assert len(seen) == 1 and first in seen[0] and unavailable == {NAME} and "keeping leases" in " ".join(msgs), seen
    with patched(relay.RM, rtq=lambda name, cmd: seen.append(cmd) or (1, "only this task was refused")):
        relay.execute(NAME, acts[:2], S0([]), unavailable=set())
    assert len(seen) == 3 and second in seen[-1], seen
    ok("an unconfirmed remote edit defers the rest of this site; ordinary refusal does not")


def test_status_after_cleanup():
    key = "fixture/in-flight"
    prior, fresh = RS(), RS()
    prior["bundle"], fresh["bundle"] = "b1", "b1"
    snapshot = S0([mtask(key)])
    for after in (None, fresh):
        seq, published = [prior, after], []
        with (patched(relay, remote_status=lambda n, ws=(), errors=None: seq.pop(0),
                      bundle=lambda *args: None, cleanup=lambda *_: (["cleaned"], True),
                      write_status=lambda n, rs, st: published.append(rs)),
              patched(ST, update_state=lambda fn, *fields: None, load_state=lambda *fields: {})):
            context = relay.prepare(snapshot, NAME, False)
        if after is None:
            assert context["rs"] is None and not published and ops(context["acts"]) == [("beat", key)], context
        else:
            assert context["rs"] is fresh and published == [fresh], context
    ok("cleanup: lost fresh status leaves historical status alone and allows only safe lease renewal")


def test_observe_after_probe_error():
    first, second = "site-res", "site-slurm"
    snapshot = S0([mtask("fixture/first", worker=first), mtask("fixture/second", worker=second)])
    seen, published = [], []
    for failure in (subprocess.TimeoutExpired("fixture", 30), OSError("fixture unavailable")):
        seen.clear()
        published.clear()

        def transport(name, op, args, **opts):
            seen.append(name)
            return {}

        original = relay.M.machine
        with (patched(relay.M, executors=lambda: [first, second],
                     machine=lambda name: dict(original(name), agent=name == first, ssh_master=False),
                     whoami=lambda: "hub"),
              patch.object(RM.subprocess, "run", side_effect=failure),
              patched(RM, op=transport),
              patched(relay, parse_sched=lambda n, row: row, write_status=lambda n, rs, st: published.append(n)),
              patched(ST, load_state=lambda *fields: {})):
            labels = relay.observe(snapshot)
        assert seen == [second] and published == [second] and len(labels) == 1, (seen, published, labels)
    ok("an unavailable connectivity probe does not stop the next executor's observations")


def test_log_site():
    import events
    key, other = "case/a", "case/ab"
    data = os.path.join(T, "live")
    TN.wb(os.path.join(data, proto.task_log(key, "123-1")), b"old\n" * 10 + b"token=private\nstep 3\n")
    pad = os.path.join(data, proto.WORKER_LOGS, "gpu_pad_123.log")
    TN.wb(pad, b"heartbeat\n")
    t = rtask(key, "claimed", "123")
    with patch.object(relay.taskq, "claim_info", return_value=dict(worker="123", log="123-1")):
        tails = SO.live_logs(data, [t])
        assert list(tails[key].values()) == [["old"] * (proto.LIVE_TAIL_LINES - 2) + ["[redacted]", "step 3"], ["heartbeat"]]
        assert not SO.live_logs(data, [dict(t, worker="124"), dict(t, state="pending")])
        with patch.object(proto, "LIVE_TAIL_LIMIT", 2):
            assert not SO.live_logs(data, [t])
        others = [dict(t, key=f"fixture/tasks/{i}") for i in range(4)]
        contents = [("长" * 120), "short one", ("中" * 60), "last short"]
        lines_by = {proto.task_log(task["key"], "123-1"): ["old " * 30, x] for task, x in zip(others, contents)}
        with patch.object(proto, "LIVE_TAIL_LIMIT", 96), patch.object(relay.taskq, "read_tail",
             side_effect=lambda p, _: lines_by.get(os.path.relpath(p, data), ["pad optional"])):
            first_cut, next_cut = set(), set()
            first = SO.live_logs(data, others, first_cut)
            second = SO.live_logs(data, others, next_cut)
            n = sum(len(line.encode()) + 1 for logs in first.values() for lines in logs.values() for line in lines)
            recent = [first[t["key"]][os.path.basename(proto.task_log(t["key"], "123-1"))][-1] for t in others]
            assert n <= 96 and recent[0].startswith("长") and recent[2].startswith("中") and recent[1::2] == contents[1::2]
            assert set(first) == {t["key"] for t in others} and first_cut and first == second and first_cut == next_cut, (n, first)
            limited = set()
            with patch.object(proto, "LIVE_TAIL_LIMIT", 2):
                assert not SO.live_logs(data, others, limited) and limited == {t["key"] for t in others}, limited
        ok("bounded site tails prioritize one recent line per task over pad output, report clipped tasks and conserve UTF-8 bytes")
    for suffix, make in ((".link", lambda p: os.symlink(pad, p)), (".pipe", os.mkfifo)):
        make(pad + suffix)
        assert relay.taskq.read_tail(pad + suffix) == []
    with patch.object(HS, "put_site") as put:
        relay.write_status(NAME, RS(t, tails={**tails, other: {"test": ["unrelated"]}}), keymap(key))
        assert put.call_args.args[1]["tails"] == tails
    ok("bounded task and GPU pad log snapshots follow the active claim, ignore other keys and skip unsafe files")
    seen, asked = [], []
    with patched(events, lines=lambda src, msgs, **kw: seen.append((src, msgs, kw))), \
            patched(relay, topup=lambda n, rs: ([], "", {}), execute=lambda *a, **k: [], submit=lambda n, subs: (["submitted"], {})):
        relay.finish({}, NAME, dict(rs={}, acts=[], stuck={}, notes=["a note"]), [], "", False)
    assert seen == [("relay", ["a note", "submitted"], {"site": NAME})], seen
    ok("a machine's relay lines go to the event log with its key in the site field")
    with patched(relay, remote_status=lambda n, ws=(), errors=None: asked.append(n)), contextlib.redirect_stderr(io.StringIO()):
        assert relay.main(["status", M.machine(NAME)["label"]]) == 1 and asked == [NAME], asked
    ok("taskq site status takes the machine's label as well as its key")
    err = io.StringIO()

    def no_push(*a, **k):
        raise RuntimeError("could not push bundle b2 to the machine: unreachable")
    with patched(relay, remote_status=lambda n, ws=(), errors=None: None, bundle=no_push), contextlib.redirect_stderr(err):
        rc = relay.main(["bundle", NAME])
    assert rc == 1 and err.getvalue().count("\n") == 1 and "unreachable" in err.getvalue(), (rc, err.getvalue())
    ok("taskq site bundle: a push that fails is one line and exit 1 (taskq site setup <name> stops on it)")


def test_paused():
    """Executors paused (taskq pause): do not read, assign or submit jobs this pass; open their half-done tasks to other
    executors."""
    seen = []
    s = {"ok": {M.hub(): True}, "taskq": {Q: {"enabled": True, "tasks": []}}}
    ctx = lambda n: dict(rs=None if n == "site-res" else {}, st={}, acts=[], stuck={}, notes=[])  # noqa: E731
    with paused_as(NAME), \
            patched(relay, prepare=lambda s, n, dry, wanted: (seen.append(n), ctx(n))[1],
                    assign=lambda s, ctxs, stuck, placed=None: (seen.append(("assign", sorted(ctxs))), ({}, {}))[1],
                    finish=lambda s, n, c, more, why, dry: (seen.append(("finish", n)), ([], {}))[1]):
        relay.run_all(s, dry=True)
        assert NAME not in seen and ("assign", sorted(n for n in M.executors() if n != NAME)) in seen, seen
        assert ("finish", NAME) not in seen and ("finish", "site-res") in seen, seen
        assert s["unread"] == ["site-res"], s["unread"]
        s2 = {"ok": {}, "taskq": {}}
        relay.run_all(s2, dry=True)
        assert s2["unread"] == [n for n in M.executors() if n != NAME], s2
    ok("paused executors (taskq pause): no read, assignment or job submission; s[unread] names the executors whose status could not be"
       " read (all but the paused ones when the hub queue cannot be read)")


def test_windows():
    """A worker outside its window: run_all drains it until the window starts, before any executor is read or sent to; dry says so
    and sets nothing; a bad window is a problem and the pass goes on."""
    SW, R2, seen = relay.switches, "site-res", []
    s = {"ok": {M.hub(): True}, "taskq": {Q: {"enabled": True, "tasks": []}}}
    ctx = dict(rs=None, st={}, acts=[], stuck={}, notes=[])
    now = time.time()
    hm = lambda t: time.strftime("%H:%M", time.localtime(t))  # noqa: E731
    wl = M.MACHINES[R2]["workers"]
    wl[1]["window"] = (hm(now + 7200), hm(now + 10800))
    try:
        with mpatch(R2, root=os.path.join(T, "window-executor")), patched(relay, prepare=lambda s, n, dry, wanted: (seen.append((n, SW.drained(R2, "gpu0"))), ctx)[1],
                     assign=lambda s, ctxs, stuck, placed=None: ({}, {}), finish=lambda s, n, c, more, why, dry: ([], {})):
            ev, stuck = relay.run_all(s, dry=True)
            assert any(e.startswith(f"would drain {R2}/gpu0") for e in ev) and SW.drained(R2, "gpu0") is None and not stuck, (ev, stuck)
            seen.clear()
            ev, stuck = relay.run_all(s)
            r = SW.drained(R2, "gpu0")
            assert any(e.startswith(f"drained {R2}/gpu0") for e in ev) and r and r["by"] == proto.WINDOW_BY and r["value"] == "on" \
                and r["until"] == SW.next_at(wl[1]["window"][0], now) and 0 < r["until"] - now <= 7200, (ev, r)
            assert seen and all(d and d["by"] == proto.WINDOW_BY for _, d in seen), seen
            SW.drop("drain", f"{R2}/gpu0")
            wl[1]["window"] = ("25:00", "09:00")
            seen.clear()
            ev, stuck = relay.run_all(s, dry=True)
            assert list(stuck) == [proto.alert_id("relay", "window")] and f"{R2}/gpu0" in str(stuck) and seen, stuck
    finally:
        wl[1].pop("window", None)
        SW.drop("drain", f"{R2}/gpu0")
    ok("a worker outside its window (WORKER_FIELDS window): run_all drains it until the window starts, before reading any executor;"
       " dry only says so; a bad window is a problem relay:window and the pass goes on")


def test_stranded():
    """A task claimed for an executor where no worker can run it (every worker of its kind drained with no end time, none of its
    kind, or the executor paused) for proto.STRANDED_WAIT: handed back when it waits there with no progress, else a problem
    naming the move command; drains with an end time wait for it."""
    SW, K, H = relay.switches, "D1_x/tr/0", 3600
    now = time.time()
    W = proto.STRANDED_WAIT

    def run(mt, rs=None, st=None, name=NAME, acts=(), src=None):
        s = S0(mt)
        s["src"].update(src or {})
        ctxs = {name: dict(rs=RS(rtask(K, "free")) if rs is None else rs, st=keymap(K, name=name) if st is None else st, acts=list(acts))}
        back, stuck = relay.stranded(s, ctxs, now)
        return {n: [(a["op"], a["key"], a.get("why", "")) for a in v] for n, v in back.items()}, stuck

    def drain(target, ago, until=None):
        SW.put("drain", target, "soft", until=until, why_="card broken", now=now - ago)
    old = mtask(K, since=now - W - 2 * H)
    sid = proto.alert_id("site", NAME, "stranded", K)
    with sites_as({}):
        back, stuck = run([old])
        assert back == {} and stuck == {}, (back, stuck)
        drain(NAME, W + H)
        back, stuck = run([old])
        assert [x[:2] for x in back[NAME]] == [("drop", K), ("release", K)] and stuck == {}, (back, stuck)
        assert "every gpu worker on" in back[NAME][1][2] and "card broken" in back[NAME][1][2] and "handed back to the hub queue" in back[NAME][1][2], back
        for t, rs, st, acts in [(mtask(K, since=now - H), None, None, ()), (old, RS(rtask(K, "claimed", "1")), None, ()),
                                (old, RS(dict(rtask(K, "free", "1"), beat=now)), None, ()), (old, None, {}, ()),
                                (old, None, None, [dict(op="fetch", key=K)]), (dict(old, state="done"), None, None, ())]:
            assert run([t], rs, st, acts=acts) == ({}, {}), (t, rs, st, acts)
        drain(NAME, H)
        assert run([old]) == ({}, {})
        drain(NAME, W + H, until=now + H)
        assert run([old]) == ({}, {})
        ok("stranded: a task staged on an executor drained with no end time for STRANDED_WAIT, waiting there unclaimed with no progress,"
           " is dropped there and released with the reason; not before that (drain or claim younger), not while a worker holds it, before it"
           " is staged, while other actions on it run, or when the drain has an end time")
        drain(NAME, W + H)
        for rs, src in [(RS(rtask(K, "free"), tasks={K: dict(runs=[dict(epochs_done=3)])}), None),
                        (None, {"hub": dict(tasks={K: dict(resumable=True)})})]:
            back, stuck = run([old], rs, src=src)
            msg = stuck.get(sid, {}).get("msg", "")
            assert back == {} and list(stuck) == [sid] and f"taskq move {K} --to site-res --restart; it can also go to site-slurm)" in msg \
                and f"taskq drain {NAME} --clear" in msg and "half-done" in msg, (back, stuck)
            assert stuck[sid]["data"]["drained"] == [NAME] and stuck[sid]["data"]["to"] == ["site-res", "site-slurm"], stuck
        ok("stranded: a half-done one (progress over there or on the store) is not handed back: problem site:<executor>:stranded:<key>"
           " naming the drain to clear and taskq move <key> --to <executor> --restart")
        SW.drop("drain", NAME)
        q = next(iter(M.machine(NAME)["jobs"]["gpu"]["qos"]))
        long_task = dict(old, spec=dict(old["spec"], hours=10))
        with mpatch(NAME, jobs=jobs_qos(NAME, gpu={q: ("8:00:00", 0)})):
            back, stuck = run([long_task])
            assert [x[:2] for x in back[NAME]] == [("drop", K), ("release", K)] and not stuck
            assert "worker startup time" in back[NAME][1][2]
            assert run([dict(long_task, since=now - H)]) == ({}, {})
            assert run([long_task], RS(rtask(K, "claimed", "1"))) == ({}, {})
            assert run([dict(long_task, spec=dict(long_task["spec"], resumable=True))]) == ({}, {})
            back, stuck = run([long_task], RS(rtask(K, "free"), tasks={K: dict(runs=[dict(epochs_done=3)])}))
            assert not back and "worker startup time" in stuck[sid]["msg"]
        ok("stranded: a reduced job limit hands back only old, inactive tasks with no progress")
        cpu = dict(old, spec=dict(old["spec"], device="cpu"))
        back, stuck = run([cpu])
        assert [x[:2] for x in back[NAME]] == [("drop", K), ("release", K)] and "has no cpu worker" in back[NAME][1][2], back
        assert run([dict(cpu, since=now - H)]) == ({}, {})
        _, stuck = run([cpu], RS(rtask(K, "free"), tasks={K: dict(resumable=True)}))
        assert stuck[sid]["msg"].startswith(f"{K} is half-done on") and "has no cpu worker. Start it over elsewhere (taskq move" in stuck[sid]["msg"] \
            and "drain" not in stuck[sid]["msg"], stuck
        R2 = "site-res"
        large = dict(cpu, worker=R2, spec=dict(cpu["spec"], res=dict(cpus=10)))
        back, _ = run([large], name=R2)
        assert "cpus needs 10 CPUs, only 8" in back[R2][1][2], back
        assert not relay.topup(R2, dict(jobs=[], taskq=dict(tasks=[dict(large, state="free")])))[0]
        ok("stranded: a staged task too large for every worker is handed back without restarting idle workers")
        res = mtask(K, worker=R2, since=now - W - 2 * H)
        drain(f"{R2}/gpu1", W + H)
        assert run([res], name=R2) == ({}, {})
        drain(f"{R2}/gpu0", W + H)
        back, _ = run([res], name=R2)
        assert [x[:2] for x in back[R2]] == [("drop", K), ("release", K)], back
        SW.drop("drain", f"{R2}/gpu0")
        SW.drop("drain", f"{R2}/gpu1")
        ok("stranded: also when the executor has no worker of the task's kind, or every worker of that kind is drained one by one; one"
           " drained worker among several is not enough")
        SW.put("pause", NAME, "on", why_="maintenance", now=now - W - H)
        s = S0([old])
        back, stuck = relay.stranded(s, {}, now)
        assert back == {} and list(stuck) == [sid] and stuck[sid]["data"]["paused"] and f"taskq pause {NAME} --clear" in stuck[sid]["msg"], stuck
        SW.put("pause", NAME, "on", until=now + H, why_="maintenance", now=now - W - H)
        assert relay.stranded(s, {}, now) == ({}, {})
        SW.drop("pause", NAME)
        ok("stranded: on an executor paused with no end time for STRANDED_WAIT only a problem (the hub cannot read it, and its workers may"
           " still run the task); a pause with an end time waits for it")
        drain(NAME, W + H)
        with patched(relay.RM, store_op=lambda what, data, **kw: {}):
            out, _ = relay.assign(S0([old]), {NAME: dict(rs=RS(rtask(K, "free")), st=keymap(K))}, {}, {})
            assert [(a["op"], a["key"]) for a in out[NAME]] == [("drop", K), ("release", K)], out
            st0 = S0([old])
            st0["taskq"][Q]["enabled"] = False
            assert relay.assign(st0, {NAME: dict(rs=RS(rtask(K, "free")), st=keymap(K))}, {}, {})[0] == {}
        SW.drop("drain", NAME)
        ok("stranded: assign adds the hand-back to that executor's actions (drop, then release: the usual release machinery); nothing"
           " while the hub queue is off")


def test_nobody():
    """Tasks in the hub queue assigned to a name that is not an executor (left after a rename or removal): feed:nobody with the
    release command, from run_all even when nothing else runs."""
    ct = lambda key, state, w: dict(key=key, state=state, assigned=w)  # noqa: E731
    q_ = dict(tasks=[ct("a/x/0", "claimed", "gone-host"), ct("a/x/1", "claimed", "site-res"), ct("a/x/3", "done", "old")])
    nb = relay.nobody(q_)
    assert list(nb) == ["feed:nobody:gone-host"] and "release --worker gone-host" in nb["feed:nobody:gone-host"]["msg"] \
        and "a/x/0" in nb["feed:nobody:gone-host"]["msg"] and nb["feed:nobody:gone-host"]["data"] == dict(worker="gone-host", n=1, keys=["a/x/0"]), nb
    assert relay.nobody(None) == {}
    _, stuck = relay.run_all({"ok": {}, "taskq": {M.hub(): q_}}, dry=True)
    assert list(stuck) == ["feed:nobody:gone-host"], stuck
    ok("assigned to a name that is not an executor: feed:nobody with worker, n, keys and the release command; executors and done tasks not reported")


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


def test_restricted_nodes():
    """A denial persists across readings, even across a failed read and an old executor bundle."""
    raw = dict(user="alice", jobs="32|w|RUNNING|1:00|long|n1|n1|4|16G|gres/gpu:1\n33|w|PENDING|0:00|long|(Priority)||4|16G|gres/gpu:1\n")
    def status(name, what, args, timeout):
        assert name == NAME and what == "status" and not args["resources"] and args["account_only"]
        return dict(sched_raw=reading, resources=None, taskq=dict(tasks=[]))
    with sites_as({NAME: dict(resources=dict(nodes_restricted=True))}), patch.dict(M.MACHINES["hub"], ui_proxy=("127.0.0.1",)), \
            patched(RM, unreachable=lambda n: None, op=status):
        assert not HS.nodes_restricted("site-slurm")
        for reading in (None, "32|w|RUNNING|1:00|long|n1\n", raw):
            rs = relay.remote_status(NAME)
            assert rs["resources"]["nodes_restricted"]
            HS.put_site(NAME, dict(resources=rs["resources"]))
        assert rs["resources"]["allocations"] == [["n1", "32", "4", "16G", "gres/gpu:1"]]
        assert len(rs["squeue"]) == 2 and rs["squeue"][1][-1] == "(Priority)"
    ok("restricted node reports stay disabled while personal jobs and allocations still update")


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
    with patched(RM, rsh=lambda name, cmd, input=None, timeout=300: (seen.append((name, cmd)), (0, "4870\n", "scheduler warning" if "sbatch" in cmd else ""))[1]):
        msgs, stuck = relay.submit(NAME, [("long", "1:00:00", 2, "gpu")])
        assert "4870, 4870" in msgs[0] and "scheduler warning" not in msgs[0]
        assert not stuck and len(seen) == 2 and all(re.search(r"sbatch --parsable -J \S+ --qos=long --time=1:00:00 --chdir=", c) for _, c in seen), seen
        assert all(c.startswith(f"R={relay.R.q(RM.root(NAME))}; ") for _, c in seen), seen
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
    ok("relay: one ssh reads raw output and the hub parses it with adapters (this machine's worker groups); starting workers and submitting jobs use adapters; "
       "one already running counts as started; alert ids: resident by worker, Slurm by QOS")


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
    with patched(SO.os, replace=spy):
        yield seen


def test_place():
    src, D = os.path.join(T, "place_src"), os.path.join(T, "place_dst")
    sp = dict(key="X/tr/0", out="results/X/tr/frag_0", done=["check/summary.json", "final.ckpt|ARCHIVED"], fetch=dict(extra=["*.json"]))
    written = ["results/X/tr/frag_0/check/a.dat", "results/X/tr/plans.json",
               "logs/tasks/X__tr__0__1_part1.log", "results/X/tr/frag_0/final.ckpt",
               "results/X/tr/frag_0/check/summary.json"]
    for w in written:
        TN.wb(os.path.join(src, w), b"new")
    TN.wb(os.path.join(D, "results/X/tr/plans.json"), b"old")
    with spy_replace(D, fail_at=3) as seen, raises(OSError):  # the first marker after 2 regular files
        SO.place(src, D, written, sp)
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

    def spy_sync(ps, **kw):
        ps = list(ps)
        syncs.append((len(seen), [os.path.relpath(p, D) for p in ps]))
        real_sync(ps, **kw)
    with patched(SO.C, fsync_paths=spy_sync), spy_replace(D) as seen:
        SO.place(src, D, written, sp)
    assert seen == ["preds/m/frag_0/c1.dat", "preds/m/note.txt", "preds/m/frag_0/MANIFEST.json", "preds/m/frag_0/DONE"], seen
    ok("fetch: MANIFEST.json moves before done markers and after regular files")
    assert [n for n, _ in syncs] == [2, 2, 4], syncs
    assert {"preds/m/frag_0/c1.dat", "preds/m/note.txt", os.path.relpath(os.path.join(src, written[0]), D)} <= set(syncs[0][1]), syncs
    assert {"preds/m/frag_0", "preds/m", "preds", "."} <= set(syncs[1][1]), syncs
    assert "preds/m/frag_0" in syncs[2][1], syncs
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

    src, D = os.path.join(T, "place4_src"), os.path.join(T, "place4_dst")
    result, marker = "o/f0/result.dat", "o/f0/DONE"
    sp = dict(key="o/0", out="o/f0", done=["DONE"], fetch=dict(extra=[]))
    TN.wb(os.path.join(src, result), b"complete")
    links = [(marker, result)]
    with raises(SO.Bad):
        SO.place(src, D, [result], sp, links=[(marker, "o/f0/absent.dat")])
    assert not os.path.lexists(os.path.join(D, result))
    ok("fetch: a missing completion-link target is refused before placement")

    def fail_sync(*_):
        raise OSError(5, "writeback failed")

    with patched(SO.C.os, fsync=fail_sync), raises(OSError):
        SO.place(src, D, [result], sp, links=links)
    assert not os.path.lexists(os.path.join(D, marker))
    TN.wb(os.path.join(src, result), b"complete")
    SO.place(src, D, [result], sp, links=links)
    assert os.path.islink(os.path.join(D, marker))
    ok("fetch: linked done marker only becomes visible after data writeback succeeds")


    cache = os.path.join(T, "shape-change-cache")
    TN.wb(os.path.join(cache, "turn", "nested", "old"), b"old")
    kept = os.path.join(cache, "kept")
    TN.wb(kept, b"kept")
    st = os.stat(kept)

    def transfer(_frm, _src, inbox, files):
        assert files == [("turn", 3, st.st_mtime_ns)], files
        with open(os.path.join(inbox, "turn"), "wb") as f:
            f.write(b"new")
        os.utime(os.path.join(inbox, "turn"), ns=(st.st_mtime_ns, st.st_mtime_ns))
        return []

    SO.fetch(types.SimpleNamespace(pull=transfer), "fixture", "/fixture", cache,
             {"turn": [3, st.st_mtime_ns], "kept": [4, st.st_mtime_ns]})
    assert os.stat(kept).st_ino == st.st_ino and open(os.path.join(cache, "turn"), "rb").read() == b"new"
    ok("fetch: stale inbox directories can become files without retransferring valid cache entries")



# ---------------- 3. end to end ----------------
def walk(d):
    return sorted((os.path.relpath(os.path.join(dp, f), d), os.readlink(os.path.join(dp, f)) if os.path.islink(os.path.join(dp, f)) else None)
                  for dp, _, fs in os.walk(d) for f in fs)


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
        except RuntimeError as e:
            return "error", str(e)
    before = lacks()
    for n in (Q, NAME):
        relay.deploy(n, bid, path)
    after = lacks()
    assert before[0] is None and "no bundle in use yet" in before[1] and after[0] == "error" and "usage: site_ops.py" in after[1], (before, after)
    ok("an operation before any bundle is pushed says there is no bundle yet; one the bundle lacks fails with site_ops' usage line")
    assert relay.RM.current_bundle(Q) == bid
    rs = relay.remote_status(NAME)
    assert rs and rs["bundle"] == bid and rs["taskq"]["enabled"] and rs["taskq"]["tasks"] == [], rs
    ok(f"bundle {bid} pushed to the store (hub root) and the executor, current switched; the remote queue is enabled and empty")

    # Exercise real control delivery even when the executor status program crashes.
    site, worker = "site-res", "site-res-gpu0"
    d = os.path.join(RROOT, proto.ROOT["jobs"])
    jid = relay.jobs.start(d, worker, "exec sleep 45")
    controls = Path(RROOT, proto.ROOT["overrides"])
    original = RM.op

    def broken_status(n, what, *args, **kwargs):
        if what == "status":
            raise RM.OperationError("fixture", "executor program raised an exception")
        return original(n, what, *args, **kwargs)

    now = time.time()
    window = tuple(time.strftime("%H:%M", time.localtime(now + offset)) for offset in (7200, 10800))
    try:
        with (mpatch(site, root=RROOT), patch.dict(M.MACHINES[site]["workers"][1], window=window),
              patch.object(M, "executors", return_value=[site]), patch.object(RM, "op", side_effect=broken_status),
              patch.object(relay, "wanted_bundle", return_value=(bid, path))):
            snap = S0([])
            lines, problems = relay.run_all(snap)
            assert snap["unread"] == [site] and snap["status_errors"][site] == "executor program raised an exception", (lines, problems)
            assert set(json.loads(controls.read_text())["drain"]) == {worker}, (lines, problems)
            for _ in range(50):
                if relay.jobs.get(d, jid)["state"] == "stopped":
                    break
                time.sleep(.05)
            assert relay.jobs.get(d, jid)["state"] == "stopped", (lines, problems)
    finally:
        relay.jobs.stop(d, jid)
        relay.switches.drop("drain", site + "/gpu0")
        controls.unlink(missing_ok=True)
    ok("window drain reaches the bundled jobs command and stops its target despite a failed status read")

    assert M.machine(NAME).get("ssh_master")
    open(os.path.join(T, "master_down"), "w").close()
    assert relay.remote_status(NAME) is None
    os.remove(os.path.join(T, "master_down"))
    assert relay.remote_status(NAME)["bundle"] == bid
    ok("ssh_master: a down master connection counts as unreachable without opening another; when up, read as usual")

    agent_check = fake_ssh("fake_xssh_check", f'echo "$*" >> {T}/xssh_checks\n[[ ! -e {T}/agent_silent ]]')
    with patched(RM.C, XSSH=agent_check), mpatch(NAME, agent=True):
        up = RM.unreachable(NAME)
        Path(T, "agent_silent").touch()
        silent = RM.unreachable(NAME)
        with paused_as(NAME):
            paused = RM.unreachable(NAME)
        Path(T, "agent_silent").unlink()
    checks = Path(T, "xssh_checks").read_text().splitlines()
    assert up is None and silent == "its agent has not called lately" and paused == "paused" \
        and checks == [f"--machine {NAME} -O check"] * 2, (up, silent, paused, checks)
    ok("unreachable: an agent machine is checked through its agent (xssh --machine -O check), not its ssh; paused: not checked at all")

    real_store, sent = RM.store_op, []

    def short(what, data, **kw):
        if what != "push":
            return real_store(what, data, **kw)
        half = data["files"][:len(data["files"]) // 2]
        sent.extend(r for r, _ in half)
        real_store(what, dict(data, files=half), **kw)
        return []
    with patched(RM, store_op=short), raises_regex(RT.RelayError, "not over there after the transfer"):
        RT.stage(NAME, sp["key"], nice=5, say=lambda m: None)
    assert sent and relay.remote_status(NAME)["taskq"]["tasks"] == [] and sp["key"] not in ST.keys_of(ST.load_state(), NAME), sent
    lay = RT.layout(real_store("export", dict(spec=sp)))
    assert set(ST.cold_of(ST.load_state(), NAME)) == set(lay["views"] + lay["placed"]), ST.load_state().get("cold")
    ok("copied halfway (the transfer left files out): place finds them missing, the stage fails, nothing is added to the remote queue or recorded; "
       "its input paths go back to cold (cleanup may remove what arrived)")

    said = []
    assert RT.stage(NAME, sp["key"], nice=5, say=said.append) == sp["key"]
    ex = real_store("export", dict(spec=sp))
    nin = len(ex["files"])
    assert f"{sp['key']}: {nin} input files, {nin - len(sent)} not over there yet" in said, said
    D = os.path.join(RROOT, "data")
    for rel, size, mtime, _ in ex["files"]:
        x = os.lstat(os.path.join(D, rel))
        assert stat.S_ISREG(x.st_mode) and (x.st_size, x.st_mtime_ns) == (size, mtime), rel
    pre = os.path.join(D, "prepared", TN.DS)
    gt = sorted(os.listdir(os.path.join(pre, "gt")))
    assert gt == sorted(c + ".dat" for c in TN.CASES), gt
    assert open(os.path.join(pre, "gt", TN.CASES[0] + ".dat"), "rb").read() == b"gt" + TN.CASES[0].encode()
    rs = relay.remote_status(NAME)
    assert [(t["key"], t["state"]) for t in rs["taskq"]["tasks"]] == [(sp["key"], "free")], rs["taskq"]["tasks"]
    key = shlex.quote(sp["key"])
    for args in (f"take --worker fixture -- {key}", f"release --worker fixture --failed boom -- {key}"):
        result = RM.rtq(NAME, args)
        assert result and result[0] == 0, result
    failed = relay.remote_status(NAME)["taskq"]["tasks"][0]
    assert failed["state"] == "failed" and failed["fail_tail"] and failed["retry_at"] == {}, failed
    result = RM.rtq(NAME, f"retry -- {key}")
    assert result and result[0] == 0 and relay.remote_status(NAME)["taskq"]["tasks"][0]["state"] == "free", result
    ok("a real executor bundle reports failed tasks and clears a local failure without Hub event modules")
    k = ST.keys_of(ST.load_state(), NAME)[sp["key"]]
    assert k["views"] == [f"prepared/{TN.DS}"] and k["outs"] == [sp["out"]] and k["params"] == sp["params"], k
    assert ST.files_of(k) == sorted(f[0] for f in ex["files"]) and "links" not in k and not ST.cold_of(ST.load_state(), NAME), k
    db = HDB.connect()
    assert [i for (i,) in db.execute("SELECT id FROM linkset")] == [k["files"]]
    db.close()
    assert not os.path.exists(os.path.join(TN.ROOT, ".relay_in"))
    ok(f"staging resumed: only the {nin - len(sent)} files not there yet were sent; inputs are regular files at the store's relative paths with its size and mtime; "
       "added to the remote queue once place found them all; key and params unchanged; the input file list is stored once, named by the record")

    rq = os.path.join(RROOT, "queue", "tasks.jsonl")

    def records():
        with open(rq) as f:
            return [json.loads(line) for line in f if line.strip()]

    recs = records()
    want = S.sendable(S.resolve(sp["recipe"], sp["params"]))
    assert len(recs) == 1 and recs[0]["spec"] == want and recs[0]["recipe"] == sp["recipe"] and recs[0]["params"] == sp["params"], recs
    assert not {"place", "after", "names", "exp"} & set(recs[0]["spec"]), recs[0]["spec"]
    ok("remote queue records carry the hub-resolved spec (without place/after/names/exp), and keep the recipe and params")

    with open(rq + ".new", "w") as f:
        f.write(json.dumps(dict(recs[0], spec=dict(recs[0]["spec"], env="old")), ensure_ascii=False) + "\n")
    os.replace(rq + ".new", rq)
    RT.resend(NAME, say=lambda m: None)
    recs = records()
    assert len(recs) == 1 and recs[0]["spec"] == want, recs
    ok("resend: replace remote queue specs with the current resolution, add no new tasks")

    sp2 = S.resolve("toy", dict(sp["params"], code="other/code"))  # taskq set on the hub after staging, same key
    RT.lookup = lambda k: sp2
    said = []
    RT.resend(NAME, say=said.append)
    recs = records()
    assert len(recs) == 1 and recs[0]["spec"] == S.sendable(S.resolve("toy", sp2["params"])) and recs[0]["spec"] != want, (recs, said)
    assert ST.keys_of(ST.load_state(), NAME)[sp["key"]]["params"] == sp2["params"]

    def gone(k):
        raise RT.Gone(k)
    with patched(RT, lookup=gone), patch.object(S, "resolve", side_effect=AssertionError("must not re-read today's recipe")):
        RT.resend(NAME, say=lambda m: None)
        assert records()[0]["spec"] == recs[0]["spec"]
    recorded = ST.keys_of(ST.load_state(), NAME)[sp["key"]]
    spawned = []

    def replaced_late(_n, *_args, **_kwargs):
        ST.update_state(lambda st: ST.keys_of(st, NAME)[sp["key"]].update(staged=recorded["staged"] + 1), "keys")
        spawned.append(True)
        return 0, f"spec replaced: {sp['key']}"

    with (patched(RT, lookup=lambda _: sp),
          patched(RM, rtq=lambda *_a, **_k: (0, f"not in queue, not replaced: {sp['key']}"))):
        RT.resend(NAME, say=lambda _: None)
    assert ST.keys_of(ST.load_state(), NAME)[sp["key"]]["params"] == sp2["params"]
    with patched(RT, lookup=lambda _: sp), patched(RM, rtq=replaced_late):
        RT.resend(NAME, say=lambda _: None)
    assert spawned and ST.keys_of(ST.load_state(), NAME)[sp["key"]]["params"] == sp2["params"]
    ok("resend: missing task or a replacement placed during the remote call does not overwrite its saved definition")

    RT.lookup = lambda k: sp
    real_op = RM.store_op
    for field, change, warning in [
        ("views", lambda r: ["prepared/other"], "changed since staging (views"),
        ("files", lambda r: r["files"][:-1], "since staging (files)"),
        ("outs", lambda r: ["elsewhere/out"], "since staging (outs)"),
    ]:
        def changed(*a, **kw):
            r = real_op(*a, **kw)
            return {**r, field: change(r)}
        said.clear()
        with patched(RM, store_op=changed):
            RT.resend(NAME, say=said.append)
        assert records()[0]["spec"] == recs[0]["spec"] and any(warning in m for m in said), said
    RT.resend(NAME, say=lambda m: None)
    assert records()[0]["spec"] == want
    ok("resend: takes the hub's current params (taskq set after staging) and records them; key gone from the hub → its frozen executor definition even after recipe change; inputs or outputs changed since staging → not replaced")

    said.clear()
    assert RT.stage(NAME, sp["key"], nice=5, say=said.append) == sp["key"]
    assert f"{sp['key']}: {nin} input files, 0 not over there yet" in said, said
    recs = records()
    assert len(recs) == 1, recs
    ok("staging again: no retransfer and no duplicate add")

    sp3 = S.resolve("toy", dict(ds=TN.DS, frag="1"))
    relay.taskq.ST().claim_new(sp3["key"], dict(worker=NAME))
    RT.lookup = lambda k: sp3 if k == sp3["key"] else sp
    real_sendable = S.sendable
    try:
        normal_meta = RT.meta_op

        def after_inputs(name, what, data, n):
            result = normal_meta(name, what, data, n)
            if what == "place":
                relay.switches.put("queue", "", "off", why_="fixture final placement")
            return result

        try:
            with patched(RT, meta_op=after_inputs):
                assert RT.stage(NAME, sp3["key"], nice=5, say=said.append) is None
            assert [r["key"] for r in records()] == [sp["key"]]
            assert any("fixture final placement" in line for line in said), said
        finally:
            relay.switches.drop("queue")
        ok("staging observes a pause after input placement without adding a remote queue record")

        with patched(S, sendable=lambda x: {k: v for k, v in real_sendable(x).items() if k != "res"}):
            assert RT.stage(NAME, sp3["key"], nice=5, say=said.append) is None
        rf = RT.refused(ST.load_state(), NAME)
        assert list(rf) == [sp3["key"]] and rf[sp3["key"]]["bundle"] == bid and "res" in rf[sp3["key"]]["err"], rf
        assert [r["key"] for r in records()] == [sp["key"]]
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

    before = records()
    for nice in (-7, 5):
        msgs = relay.execute(NAME, [dict(op="rnice", key=sp["key"], nice=nice)], {})
        after = records()
        assert f"set to nice {nice}" in msgs[0] and {r["key"]: r["nice"] for r in after} == {sp["key"]: nice}, msgs
        assert [dict(r, nice=5) for r in after] == before, after
    ok("rnice: only that key's nice in the executor queue changes, the rest of the record as it was")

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
    os.symlink(os.path.realpath(g0), os.path.join(rout, "refs", "abs.dat"))
    os.symlink(os.path.join(T, "nodelocal", os.path.relpath(g0, D)), os.path.join(rout, "refs", "local.dat"))  # a node-local copy of the input
    os.symlink(os.path.relpath(g0, os.path.join(rout, "refs")), os.path.join(rout, "refs", "view.dat"))  # an input in a view
    os.symlink("../final.ckpt", os.path.join(rout, "refs", "best.ckpt"))  # one in the outputs
    log = S.safe(sp["key"]) + "__12345_part1.log"
    TN.wb(os.path.join(D, "logs", "tasks", log), b"log")
    out = os.path.join(TN.ROOT, sp["out"])
    inbox = os.path.join(TN.ROOT, proto.RELAY_INBOX, S.safe(sp["key"]))
    # A failed store pull is also RelayError; the site_ops line survives (tunnel progress may follow it).
    with patch.dict(os.environ, TUNNEL_TEST_BADMD5=sp["out"] + "/final.ckpt"), raises(RT.RelayError) as err:
        RT.fetch(NAME, sp["key"], say=lambda m: None)
    msg = str(err.exception)
    assert "pull: " in msg and ("not fetched" in msg or "do not match" in msg), msg
    assert not os.path.exists(out) and os.path.isfile(os.path.join(inbox, sp["out"], "check", "summary.json"))
    sj = os.path.join(inbox, sp["out"], "check", "summary.json")
    TN.wb(sj, b"x" * os.path.getsize(sj))  # same size, another second
    os.utime(sj, ns=(os.stat(sj).st_mtime_ns + 10 ** 9,) * 2)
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
    for f in ("abs.dat", "view.dat", "local.dat"):
        p = os.path.join(out, "refs", f)
        assert os.readlink(p) == os.path.relpath(gin, os.path.dirname(p)) and os.path.samefile(p, gin), (f, os.readlink(p))
    assert os.readlink(os.path.join(out, "refs", "best.ckpt")) == "../final.ckpt"
    ok("fetch with symlinks: links to inputs (absolute, relative, or into a node-local copy of this task's inputs) become relative links to that input on the store; output links stay as is")

    with patched(RT, lookup=gone):
        shutil.rmtree(out)
        RT.fetch(NAME, sp["key"], say=lambda m: None)
        assert open(os.path.join(out, "final.ckpt"), "rb").read() == b"ck" and not os.listdir(os.path.join(TN.ROOT, proto.RELAY_INBOX))
        with raises(RT.Gone):
            RT.fetch(NAME, "D999_zz/tr/0", say=lambda m: None)
    ok("fetch of a key gone from the hub queue and the experiment table: fetched by the recipe and params it was sent with; no staging record either → Gone")

    static = S.outputs(sp)
    listed = RT.RM.op(NAME, "list", dict(static, out=sp["out"], key=sp["key"], inputs=ST.files_of(
        ST.keys_of(ST.load_state("keys"), NAME)[sp["key"]])))
    request = dict(frm=NAME, spec=sp, items=listed["items"], links=listed["links"], token="result-fixture-a")
    first = RT.RM.store_op("pull", request)
    want = proto.result_receipt(request["token"], NAME, sp, listed["items"], listed["links"])
    marker = os.path.join(out, "final.ckpt")
    first_stat = os.stat(marker)
    assert first["receipt"] == want and RT.RM.store_op("pull", request) == first
    assert (os.stat(marker).st_ino, os.stat(marker).st_ctime_ns) == (first_stat.st_ino, first_stat.st_ctime_ns)
    ok("a new process replays the durable Store receipt instead of publishing this inventory twice")
    os.remove(marker)
    assert RT.RM.store_op("pull", request) == first and open(marker, "rb").read() == b"ck"
    ok("a receipt whose observed output no longer exists makes a regular fetch publish anew")
    next_request = dict(request, token="result-fixture-b")
    second = RT.RM.store_op("pull", next_request)
    assert second["receipt"] != first["receipt"] and second["receipt"] == proto.result_receipt(
        next_request["token"], NAME, sp, listed["items"], listed["links"])
    ok("the same result listing for another placement receives independent durable confirmation")

    relay.write_status(NAME, relay.remote_status(NAME), ST.load_state())
    st = HS.sites()[NAME]
    assert sp["key"] in st["tasks"] and st["tasks"][sp["key"]]["final"], st
    assert [x["name"] for x in st["seglogs"]] == [log] and log.startswith(proto.safe(sp["key"]) + proto.SAFE), st["seglogs"]
    ok("the task is in what relay read there (hubstate.sites), with its part logs over there (taskq status --all --json parts)")
    return pre


def test_e2e_path(pre):
    """A generic task under a different name: it shares the remote side with the training view above, and staging touches
    only its own inputs; a partial fetch is not done; dropped inputs go cold, come back on restaging, and cleanup removes them.
    → its spec."""
    before = walk(pre)
    sp = TN.path_setup()
    RT.lookup = lambda k: sp
    said = []
    rk = RT.stage(NAME, sp["key"], add=False, say=said.append)
    k = ST.keys_of(ST.load_state(), NAME)[sp["key"]]
    D = os.path.join(RROOT, "data")
    assert rk == sp["key"] and k["views"] == ["proj/inputs/cohortA"], k
    assert set(k["outs"]) == {sp["out"], "proj/analysis/thing/shared"}, k
    assert "proj/lists/cases.txt" in k["placed"] and "raw/Set/c1/c1-seg.dat" in k["placed"] and not any("t1" in os.path.basename(x) for x in k["placed"]), k
    assert open(os.path.join(D, "proj/inputs/cohortA", "y_0000.dat"), "rb").read() == b"yy"
    assert open(os.path.join(D, "proj/inputs/cohortA", "a", "x_0000.dat"), "rb").read() == b"xa"
    assert open(os.path.join(D, "raw/Set/c2/c2-seg.dat"), "rb").read() == b"sc2"
    assert walk(pre) == before, "the training view was modified"
    nin = int(next(m for m in said if " input files, " in m).split(": ")[1].split()[0])
    seg = os.path.join(D, "raw/Set/c2/c2-seg.dat")
    os.utime(seg, ns=(0, os.stat(seg).st_mtime_ns + 10 ** 9))
    said.clear()
    RT.stage(NAME, sp["key"], add=False, say=said.append)
    assert f"{sp['key']}: {nin} input files, 1 not over there yet" in said and open(seg, "rb").read() == b"sc2", said
    assert os.stat(seg).st_mtime_ns == os.stat(os.path.join(TN.ROOT, "raw/Set/c2/c2-seg.dat")).st_mtime_ns
    ok("generic plugin staging: dirs are views; files and expanded globs go to the same paths; the training view is untouched; "
       "restaging sends only a file whose size or mtime differs over there")

    TN.wb(os.path.join(D, sp["out"], "a.csv"), b"1")
    TN.wb(os.path.join(D, os.path.dirname(sp["out"]), "plans.json"), b"{}")
    log = S.safe(sp["key"]) + "__9_part1.log"
    TN.wb(os.path.join(D, "logs", "tasks", log), b"log")
    with raises_regex(relay.RelayError, "not done"):
        RT.fetch(NAME, sp["key"], say=lambda m: None)
    assert not os.path.exists(os.path.join(TN.ROOT, sp["out"]))
    os.symlink("/etc/hostname", os.path.join(D, sp["out"], "outside"))
    TN.wb(os.path.join(D, sp["out"], ".done"), b"")
    with raises_regex(relay.RelayError, "pointing elsewhere") as err:
        RT.fetch(NAME, sp["key"], say=lambda m: None)
    assert "outside" in str(err.exception), err.exception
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
    mine = ST.inputs_of(keys[sp["key"]]) - ST.paths_of(keys[tk])
    RT.drop_remote(NAME, sp["key"], gone=True)
    assert not os.path.exists(os.path.join(D, sp["out"])) and sp["key"] not in ST.keys_of(ST.load_state(), NAME)
    assert not [f for f in os.listdir(os.path.join(D, "logs", "tasks")) if f.startswith(S.safe(sp["key"]))]
    assert os.path.isfile(os.path.join(D, "raw/Set/c1/c1-seg.dat")) and set(ST.cold_of(ST.load_state(), NAME)) == mine, ST.load_state().get("cold")
    ok(f"drop: its outputs and logs are removed at once; its inputs stay over there and go cold; another task's ({tk}) views are untouched")

    said.clear()
    RT.stage(NAME, sp["key"], add=False, say=said.append)
    assert f"{sp['key']}: {nin} input files, 0 not over there yet" in said and not ST.cold_of(ST.load_state(), NAME), (said, ST.load_state().get("cold"))
    ok("staging a task whose inputs are cold takes them out of cold and sends nothing")

    RT.drop_remote(NAME, sp["key"], gone=True)
    assert relay.cleanup(NAME, dict(free=10 ** 18)) == ([], False) and os.path.isfile(os.path.join(D, "raw/Set/c1/c1-seg.dat"))
    notes, freed = relay.cleanup(NAME, dict(free=0))
    assert freed and f"cleanup: removed {len(mine)} unused input paths" in notes[0], notes
    assert not os.path.lexists(os.path.join(D, "raw/Set/c1/c1-seg.dat")) and not os.path.exists(os.path.join(D, "proj/inputs")) and os.listdir(pre)
    assert not ST.cold_of(ST.load_state(), NAME), ST.load_state().get("cold")
    ok("cleanup: with enough free space nothing goes; below the soft limit the cold inputs are removed (empty parents too) and leave cold; "
       "the other task's inputs stay")

    for bad in ("/etc", "a/../../x", "in", "a/b/../c/d", "a/b/..", ""):
        with raises(relay.RelayError, msg=bad):
            ST.safe_rel(bad)
    ok("paths to remove or build stay inside the data dir and are at least two levels deep")
    return sp


def test_ws():
    """Workspace steps end to end (queue/ws.py): stage the workspace dir (inside the store data dir, and outside it under abs/), run the
    step's command in the copy, fetch it back and merge, judge done on the store, drop the copy; the second step sees the first's
    results and a file the first deleted stays deleted."""
    import ws as WS
    steps = [dict(cmd=["cat in.txt > out1.txt", "echo one >> out1.txt", "rm rm_me.txt", "mkdir -p sub && echo s > sub/s.txt", "ln -s out1.txt latest"],
                  env=["pt"], device="cpu"),
             dict(cmd=["test ! -e rm_me.txt", "test -L latest", "cat latest sub/s.txt > out2.txt"], env=["pt"], device="cpu")]
    D = os.path.join(RROOT, "data")
    wss = [os.path.join(TN.ROOT, "proj", "wsA"), os.path.join(T, "elsewhere", "wsB")]
    specs = {}
    for ws in wss:
        for rel, text in (("in.txt", "input\n"), ("rm_me.txt", "x"), ("code/run.sh", "true"), (proto.WS_FILE, "")):
            TN.wb(os.path.join(ws, rel), text.encode())
        TN.wb(os.path.join(ws, proto.WS_DONE, "0"), b"")
        for n in (1, 2):
            sp = S.resolve(proto.WS_RECIPE, WS.params_for(os.path.realpath(ws), n, steps, TN.ROOT))
            specs[sp["key"]] = sp
    RT.lookup = lambda k: specs[k]
    assert [specs[k]["out"].startswith(proto.ABS + "/") for k in specs] == [False, False, True, True], list(specs)

    def run(sp):
        copy = os.path.join(D, sp["out"])
        r = subprocess.run(["bash", "-c", sp["cmd"]], cwd=copy, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        TN.wb(os.path.join(D, "logs", "tasks", S.safe(sp["key"]) + "__77_part1.log"), b"log")

    for n in (1, 2):
        for ws in wss:
            sp = specs[WS.key_of(os.path.realpath(ws), n)]
            key = sp["key"]
            relay.taskq.ST().claim_new(key, dict(worker=NAME))
            with patch.object(RM, "store_op", wraps=RM.store_op) as store:
                assert RT.stage(NAME, key, nice=5, say=lambda m: None) == key
            pushes = [args[1] for args, _ in store.call_args_list if args[0] == "push"]
            assert pushes and all(p.get("copy") for p in pushes), "a workspace copy is pushed as a copy, never hard-linked"
            sent = json.load(open(os.path.join(ws, proto.WS_SENT)))
            copy = os.path.join(D, sp["out"])
            assert sent["step"] == n and sent["to"] == NAME and sorted(f[0] for f in sent["files"]) == sorted(
                os.path.relpath(os.path.join(dp, f), copy) for dp, _, fs in os.walk(copy) for f in fs if not os.path.islink(os.path.join(dp, f))), sent
            assert not os.path.exists(os.path.join(copy, proto.WS_DIR)), "taskq's own dir is not sent"
            run(sp)
            TN.wb(os.path.join(ws, "local.txt"), b"mine")
            RT.fetch(NAME, key, say=lambda m: None)
            assert os.path.exists(os.path.join(ws, proto.WS_DONE, str(n))) and not os.path.exists(os.path.join(ws, proto.WS_SENT))
            assert not os.path.exists(os.path.join(ws, "rm_me.txt")) and open(os.path.join(ws, "local.txt")).read() == "mine"
            assert open(os.path.join(ws, "out1.txt")).read() == "input\none\n"
            if n == 2:
                assert open(os.path.join(ws, "out2.txt")).read() == "input\none\ns\n"
            assert os.path.exists(os.path.join(ws, proto.WS_LOGS, S.safe(key) + "__77_part1.log"))
            assert os.path.exists(os.path.join(TN.ROOT, "logs", "tasks", S.safe(key) + "__77_part1.log"))
            item = dict(spec=S.sendable(sp), since=None, tags=[])
            assert RM.store_op("facts", dict(items=[item]))[key]["done"] and S.facts([dict(item, spec=S.at_store(sp))], TN.ROOT)[key]["done"]
            assert RM.store_op("done", dict(items={key: dict(out=sp["out"], done=sp["done"], ws=sp["ws"])})) == {key: []}
            col = RM.store_op("collect", dict(specs=[{k: sp.get(k) for k in proto.COLLECT_FIELDS}]))
            assert col["tasks"][key]["final"], col
            before = walk(D)
            assert RT.drop_remote(NAME, key) is None
            gone = {p for p, _ in before} - {p for p, _ in walk(D)}
            assert not os.path.exists(copy) and all(C.under(p, sp["out"]) or S.safe(key) in p for p in gone), gone
            assert not os.path.exists(os.path.join(D, proto.ABS)) or not os.listdir(os.path.join(D, proto.ABS)), "empty parents go"
            relay.taskq.ST().claim_drop(key)
    ok("workspace steps (inside the store data dir and outside it): staged as a copy (pushed with copy: no hard link on the same disk) without taskq's own dir, the sent list recorded; "
       "the command runs in the copy; fetched back and merged (a file the task deleted is deleted, a local file stays), done marker "
       "last, part logs in both log dirs; done on the store by facts, done and collect; drop removes the copy over there, its "
       "logs and the dirs it leaves empty, nothing else; the second step sees the first step's results and the deleted file stays deleted")


def test_mounted():
    """Run on fake remote roots with real tunnel, stage/list/pull and claim-token checks."""
    import ws as WS
    hub = Path(TN.ROOT) / "proj" / "mounted-test"
    hub.mkdir(parents=True)
    shared, output = hub.parent / ".shared", hub.parent / "results"
    shared.mkdir()
    (shared / "input").write_text("abc")
    output.mkdir()
    (output / "prior").write_text("old")
    (hub / proto.WS_FILE).write_text("""
[[mounts]]
source="../.shared"
target="data"
mode="ro"
[[mounts]]
source="../results"
target="out"
mode="rw"
[[step]]
command="cat data/input > out/result && rm out/prior && echo temp > ignored"
[[step]]
command="test -f out/result && mkdir out/empty"
""")
    path = str(hub)
    plan = WS.freeze(path, WS.load(path, TN.ROOT), TN.ROOT)
    for index, spec in enumerate(plan["steps"]):
        key = spec["key"]
        RT.lookup = lambda k: spec
        token = f"mount{index}"
        relay.taskq.ST().claim_new(key, dict(worker=NAME, token=token))
        assert RT.stage(NAME, key, nice=5, token=token) == key
        copy = Path(RROOT) / "data" / spec["out"]
        assert (copy / "data").is_symlink()
        if index == 0:
            cached = (copy / "data").resolve()
            (copy / "out" / "partial").write_text("restart")
            RT.fetch(NAME, key, token=token, partial="failed-1")
            assert (output / "partial").read_text() == "restart" and not WS.done_steps(path, 2)
            assert ST.keys_of(ST.load_state("keys"), NAME)[key]["synced_failure"] == "failed-1"
        else:
            assert (copy / "data").resolve() == cached and not (copy / "ignored").exists()
        subprocess.run(["bash", "-c", spec["cmd"]], cwd=copy, check=True)
        if not index:
            (output / "concurrent").write_text("never drop")
            with raises_regex(RT.RelayError, "changed outside"):
                RT.fetch(NAME, key, token=token)
            assert not WS.done_steps(path, 2) and (output / "concurrent").is_file()
            (output / "concurrent").unlink()
            assert (output / "prior").exists()
        RT.fetch(NAME, key, token=token)
        assert WS.done_steps(path, 2) == list(range(1, index + 2))
        assert (output / "result").read_text() == "abc" and not (output / "prior").exists()
        assert not (hub / "out").exists() and not (hub / "ignored").exists()
        RT.drop_remote(NAME, key)
        relay.taskq.ST().claim_drop(key)
    assert (output / "empty").is_dir() and (cached / "input").read_text() == "abc"
    ok("mounted steps reuse input, sync incomplete writes without success, propagate deletion and omit scratch")


def test_ws_links():
    """Workspace links end to end: what a link points to (a file in the store data dir, a dir outside it) is placed at its own path over
    there and the copy gets links to it; an executor whose bundle lacks ws_links fails the stage before the task is added (the copy
    placed halfway is not run) and the next stage finishes it; the sent list names the links; a changed target another unfinished task
    there still reads holds the stage until that one is done; fetched back, the links stay as they are here."""
    import ws as WS
    D = os.path.join(RROOT, "data")
    shared, outside = os.path.join(TN.ROOT, "shared", "lk"), os.path.join(T, "outside_ds")
    TN.wb(os.path.join(shared, "f.txt"), b"F1")
    TN.wb(os.path.join(outside, "d", "g.txt"), b"G")
    steps = [dict(cmd=["cat in/f.txt ds/d/g.txt > out.txt"], env=["pt"], device="cpu")]
    specs = {}
    for w in ("wsL1", "wsL2"):
        w = os.path.join(TN.ROOT, "proj", w)
        TN.wb(os.path.join(w, proto.WS_FILE), b"")
        TN.wb(os.path.join(w, "keep.txt"), b"k")
        os.makedirs(os.path.join(w, "in"))
        os.symlink(os.path.join(shared, "f.txt"), os.path.join(w, "in", "f.txt"))
        os.symlink(outside, os.path.join(w, "ds"))
        os.symlink("zdir", os.path.join(w, "adirectory"))
        os.makedirs(os.path.join(w, "zdir"))
        os.symlink("../keep.txt", os.path.join(w, "zdir", "only-link.txt"))
        sp = S.resolve(proto.WS_RECIPE, WS.params_for(os.path.realpath(w), 1, steps, TN.ROOT))
        specs[sp["key"]] = sp
    RT.lookup = lambda k: specs[k]
    k1, k2 = sorted(specs)
    sp1, ws1 = specs[k1], specs[k1]["ws"]
    copy = os.path.join(D, sp1["out"])
    odir = f"{proto.ABS}/{os.path.realpath(outside).lstrip('/')}"
    relay.taskq.ST().claim_new(k1, dict(worker=NAME))
    real_op = RM.op
    with patched(RM, op=lambda n, what, *a, **kw: real_op(n, "ws_links_unknown" if what == "ws_links" else what, *a, **kw)):
        with raises_regex((RuntimeError, RT.RelayError), "usage"):
            RT.stage(NAME, k1, nice=5, say=lambda m: None)
    assert os.path.isfile(os.path.join(copy, "keep.txt")) and not os.path.lexists(os.path.join(copy, "in", "f.txt"))
    assert k1 not in ST.keys_of(ST.load_state(), NAME) and k1 not in RM.op(NAME, "states", None) and not os.path.exists(os.path.join(ws1, proto.WS_SENT))
    ok("workspace links: an executor whose bundle has no ws_links fails the stage loudly; the copy placed halfway has no links, no "
       "record, no sent list and is not in that queue")
    assert RT.stage(NAME, k1, nice=5, say=lambda m: None) == k1
    assert os.readlink(os.path.join(copy, "in", "f.txt")) == "../../../shared/lk/f.txt" and os.path.realpath(os.path.join(copy, "ds")) == os.path.join(os.path.realpath(D), odir)
    sent = json.load(open(os.path.join(ws1, proto.WS_SENT)))
    assert sent["links"] == [["adirectory", sp1["out"] + "/zdir"], ["ds", odir], ["in/f.txt", "shared/lk/f.txt"],
                             ["zdir/only-link.txt", sp1["out"] + "/keep.txt"]], sent
    assert sorted(f[0] for f in sent["files"]) == ["keep.txt", proto.WS_FILE], sent
    assert open(os.path.join(copy, "adirectory", "only-link.txt")).read() == "k"
    ok("workspace links: a directory with only links is placed before incoming links regardless of sort order")
    rec = ST.keys_of(ST.load_state(), NAME)[k1]
    assert rec["views"] == [odir] and "shared/lk/f.txt" in rec["placed"], rec
    ok("workspace links: the next stage places the targets at their own paths (store data dir: same path; elsewhere abs/), the copy "
       "gets relative links to them; the sent list names the links, not the linked files; the record "
       "holds the targets as inputs (view, placed)")

    time.sleep(0.01)
    TN.wb(os.path.join(shared, "f.txt"), b"F2-new")
    relay.taskq.ST().claim_new(k2, dict(worker=NAME))
    said = []
    assert RT.stage(NAME, k2, nice=5, say=said.append) is None, said
    h = RT.holds(ST.load_state(), NAME).get(k2) or {}
    assert h.get("by") == [k1] and open(os.path.join(D, "shared/lk/f.txt")).read() == "F1" and k2 not in RM.op(NAME, "states", None), (h, said)
    st = ST.load_state()
    acts, _ = relay.plan(S0([mtask(k1), mtask(k2)]), NAME, RS(rtask(k1, "claimed", "1")), st)
    assert ("stage", k2) not in ops(acts) and ("beat", k2) in ops(acts), acts
    acts, _ = relay.plan(S0([mtask(k1), mtask(k2)]), NAME, RS(rtask(k1, "done")), st)
    assert ("stage", k2) in ops(acts), acts
    ok("workspace links: a target changed on the store while an unfinished task there reads the old one -> the stage is held (the old "
       "file stays, nothing added), and the pass does not stage it again until that task is done")

    r = subprocess.run(["bash", "-c", sp1["cmd"]], cwd=copy, capture_output=True, text=True)
    assert r.returncode == 0 and open(os.path.join(copy, "out.txt")).read() == "F1G", r.stderr
    TN.wb(os.path.join(D, "logs", "tasks", S.safe(k1) + "__77_part1.log"), b"log")
    RT.fetch(NAME, k1, say=said.append)
    assert open(os.path.join(ws1, "out.txt")).read() == "F1G" and os.readlink(os.path.join(ws1, "in", "f.txt")) == os.path.join(shared, "f.txt")
    assert os.readlink(os.path.join(ws1, "ds")) == outside and os.path.exists(os.path.join(ws1, proto.WS_DONE, "1"))
    assert not any(".from-" in f for f in os.listdir(ws1)) and not any("conflict" in m for m in said), said
    ok("workspace links: the step reads through the links; fetched back, its results are merged and the links stay as they are here (not taken, no conflicts)")
    assert RT.drop_remote(NAME, k1) is None
    relay.taskq.ST().claim_drop(k1)
    assert RT.stage(NAME, k2, nice=5, say=lambda m: None) == k2 and open(os.path.join(D, "shared/lk/f.txt")).read() == "F2-new"
    assert not RT.holds(ST.load_state(), NAME)
    assert RT.drop_remote(NAME, k2) is None
    relay.taskq.ST().claim_drop(k2)
    ok("workspace links: once that task is done the held stage goes through with the new file and the hold is forgotten")


def test_ws_waits():
    """A workspace step waiting for another workspace (pipeline after) is not assigned (the reason goes to the placement record), and one
    already claimed but not yet over there is handed back with the reason."""
    import ws as WS
    a, b = os.path.join(T, "wait_ws", "a"), os.path.join(T, "wait_ws", "b")
    TN.wb(os.path.join(b, proto.WS_FILE), b'[[step]]\ncmd = "x"\nenv = "e"\n')
    TN.wb(os.path.join(a, proto.WS_FILE), b'after = ["../b"]\n[[step]]\ncmd = "x"\nenv = "e"\n')
    ka = WS.key_of(os.path.realpath(a), 1)
    why = f"waiting for {os.path.realpath(b)} (0/1 steps done; none of its steps is in the hub queue)"

    def probe(what, data, **kw):
        return {p: dict(n=1, newest=None, size=1e6) for p in data["pats"]}
    placed = {}
    with sites_as({}), patched(relay.RM, store_op=probe):
        out, _ = relay.assign(S0([mtask(ka, "free", None, recipe=proto.WS_RECIPE)]), {NAME: dict(rs=RS(), st={})}, {}, placed)
    assert out == {NAME: []} and placed["waits"] == {ka: why} and placed["keys"][ka] == why, (out, placed)
    acts, _ = relay.plan(S0([mtask(ka, recipe=proto.WS_RECIPE)]), NAME, RS(), {})
    assert [(x["op"], x["key"], x.get("why")) for x in acts] == [("release", ka, why)], acts
    TN.wb(os.path.join(b, proto.WS_DONE, "1"), b"")
    acts, _ = relay.plan(S0([mtask(ka, recipe=proto.WS_RECIPE)]), NAME, RS(), {})
    assert ops(acts) == [("beat", ka), ("stage", ka)], acts
    ok("workspace waits: a step whose workspace waits for another is not assigned (reason recorded for taskq show), a claimed one not "
       "yet over there is handed back with it; once the other is done it is staged")


def test_patch(filename=proto.WS_FILE):
    """taskq patch (ws.patch): files changed in a workspace after its step went out reach the copy over there and the sent list records
    them, so the copy comes back without side files for them; a file the step changed over there is kept; -n changes nothing; a
    finished step is refused; a running one gets a warning; an executor whose bundle lacks ws_patch refuses and says to try again."""
    import ws as WS
    import ws_merge as W
    D = os.path.join(RROOT, "data")
    ws = os.path.realpath(os.path.join(TN.ROOT, "proj", "wsP", filename[:-5]))
    t0 = time.time() - 100

    def put(p, text, dt=0):
        TN.wb(p, text.encode())
        os.utime(p, (t0 + dt, t0 + dt))
    for rel, text in (("run.sh", "v1"), ("cfg.txt", "c1"), ("old.txt", "o"), ("sub/a.txt", "a"), (filename, "")):
        put(os.path.join(ws, rel), text)
    steps = [dict(cmd=["cat run.sh new.txt > out.txt"], env=["pt"], device="cpu")]
    source = WS.source(os.path.join(ws, filename))
    sp = S.resolve(proto.WS_RECIPE, WS.params_for(source, 1, steps, TN.ROOT))
    token = sp["params"]["step"]
    key, copy = sp["key"], os.path.join(D, sp["out"])
    relay.taskq.ST().claim_new(key, dict(worker=NAME))
    with patched(RT, lookup=lambda k: sp):
        assert RT.stage(NAME, key, nice=5, say=lambda m: None) == key
    sent0 = json.load(open(os.path.join(ws, proto.WS_SENT)))
    real_op, L = RM.op, M.machine(NAME)["label"]

    def run(*argv, state=None, finish=False):
        def op(name, what, data=None, *a, **kw):
            if finish and what == "ws_patch" and data.get("apply"):
                put(os.path.join(copy, WS.done_rel(token)), "")
            r = real_op(name, what, data, *a, **kw)
            return dict(r, state=state) if what == "ws_patch" and state else r
        o = io.StringIO()
        with patched(RM, op=op), contextlib.redirect_stdout(o), contextlib.redirect_stderr(o):
            rc = WS.patch([source, *argv])
        return rc, o.getvalue()
    put(os.path.join(ws, "run.sh"), "v22", 10)
    put(os.path.join(ws, "new.txt"), "n", 10)
    put(os.path.join(ws, "cfg.txt"), "c2", 10)
    put(os.path.join(copy, "cfg.txt"), "step's", 20)
    os.remove(os.path.join(ws, "old.txt"))
    rc, out = run("-n")
    assert rc == 0 and "would replace 2 files" in out and "\n  new.txt\n  run.sh" in out and "cfg.txt: changed in the copy" in out, out
    assert f"left in the copy on {L}: old.txt" in out, out
    assert open(os.path.join(copy, "run.sh")).read() == "v1" and not os.path.exists(os.path.join(copy, "new.txt"))
    assert json.load(open(os.path.join(ws, proto.WS_SENT))) == sent0
    ok("taskq patch -n: names the files it would send (changed or new since the step went out), the one the step changed over there "
       "and the one deleted here; changes nothing")
    rc, out = run(state=proto.S_CLAIMED)
    assert rc == proto.EXIT["refused"] and f"replaced 2 files in its copy on {L}:{RROOT}/data/{sp['out']}" in out, out
    assert f"warning: {key} is running on {L}" in out and f"taskq stop {key}" in out, out
    assert [open(os.path.join(copy, r)).read() for r in ("run.sh", "new.txt", "cfg.txt")] == ["v22", "n", "step's"]
    assert not os.path.exists(os.path.join(copy, proto.WS_IN)), "the inbox in the copy goes"
    sent = json.load(open(os.path.join(ws, proto.WS_SENT)))
    have, now = {f[0]: f[1:] for f in sent["files"]}, W.scan(ws)
    assert (sent["step"], sent["to"]) == (token, NAME) and have["run.sh"] == now["run.sh"] and have["new.txt"] == now["new.txt"], sent
    assert have["cfg.txt"] == {f[0]: f[1:] for f in sent0["files"]}["cfg.txt"] and "old.txt" in have, sent
    ok("taskq patch: changed and new files replace the copy's (its inbox goes), the sent list records their new versions, a file the "
       "step changed over there is kept (exit 3), a running step gets a warning with taskq stop / resume")
    rc, out = run()
    assert rc == proto.EXIT["refused"] and "cfg.txt: changed in the copy" in out and "nothing sent" in out, out
    rc, out = run("run.sh", "sub")
    assert rc == 0 and "nothing to send, the named files are as sent" in out, out
    rc, out = run("nope.txt")
    assert rc == proto.EXIT["spec_refused"] and "nope.txt is no file or dir of" in out, out
    put(os.path.join(ws, "sub/a.txt"), "a2", 30)
    rc, out = run(os.path.join(ws, "sub"), state=proto.S_FAILED)
    assert rc == 0 and "replaced 1 files" in out and "\n  sub/a.txt" in out and f"taskq retry {key} runs it again" in out, out
    import events
    evs = [e["msg"] for e in events.query(HDB.connect(), key=key, source="ws")]
    assert evs[-1] == f"taskq patch: replaced 1 files in the copy on {L}: sub/a.txt" and len(evs) == 2, evs
    ok("taskq patch again: only the kept file is left (nothing sent, exit 3); named files as sent: nothing to send; a name outside the "
       "workspace: exit 2; a named dir sends the changed files under it; a failed step: says taskq retry runs it with them; each patch is an event of the task")
    put(os.path.join(ws, "hand.txt"), "h", 35)
    put(os.path.join(copy, "hand.txt"), "h", 35)
    rc, out = run()
    assert rc == proto.EXIT["refused"] and f"already in its copy on {L}, now recorded as sent: hand.txt" in out and "cfg.txt: changed" in out, out
    assert "hand.txt" in {f[0] for f in json.load(open(os.path.join(ws, proto.WS_SENT)))["files"]} and "replaced" not in out.replace("not replaced", ""), out
    ok("taskq patch: a file the copy already has in that version (copied by hand, mtime kept) is not sent, only recorded as sent")
    so = os.path.join(RROOT, proto.ROOT["current"], BQ, "site_ops.py")
    text = open(so).read()
    os.chmod(so, 0o644)
    with open(so, "w") as f:
        f.write(text.replace("def op_ws_patch(", "def old_ws_patch("))
    put(os.path.join(ws, "run.sh"), "v333", 40)
    try:
        rc, out = run()
    finally:
        with open(so, "w") as f:
            f.write(text)
    assert rc == 1 and f"try again after {L} switches to the current bundle" in out, out
    rc, out = run(state=proto.S_DONE)
    assert rc == proto.EXIT["refused"] and "has finished on" in out and open(os.path.join(copy, "run.sh")).read() == "v22", out
    before = W.read_sent(ws)
    rc, out = run(finish=True)
    assert rc == proto.EXIT["refused"] and "nothing patched" in out and W.read_sent(ws) == before, out
    assert open(os.path.join(copy, "run.sh")).read() == "v22" and not os.path.exists(os.path.join(copy, proto.WS_IN))
    os.remove(os.path.join(copy, WS.done_rel(token)))
    ok("taskq patch: completion during upload leaves the copy and sent list unchanged")
    ok("taskq patch: an executor whose bundle has no ws_patch refuses and the command says to try again once it switches bundle; a step "
       "that finished over there is not patched")
    r = subprocess.run(["bash", "-c", sp["cmd"]], cwd=copy, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    with patched(RT, lookup=lambda k: sp):
        RT.fetch(NAME, key, say=lambda m: None)
    side = sorted(os.path.relpath(os.path.join(dp, f), ws) for dp, _, fs in os.walk(ws) for f in fs if proto.WS_FROM in f)
    assert side == [f"cfg.txt{proto.WS_FROM}{NAME}"], side
    assert [open(os.path.join(ws, r)).read() for r in ("out.txt", "run.sh", "new.txt", "sub/a.txt")] == ["v22n", "v333", "n", "a2"]
    assert not os.path.exists(os.path.join(ws, "old.txt")) and os.path.exists(os.path.join(ws, WS.done_rel(token)))
    with patched(RT, lookup=lambda k: sp):
        assert RT.drop_remote(NAME, key) is None
    relay.taskq.ST().claim_drop(key)
    ok("a patched copy comes back: the step's results are taken, the patched files cause no side file (only the file changed on both "
       "sides gets one), a file changed here after the patch stays, a file deleted here stays deleted")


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
    specs = [dict(key=str(i), out=o) for i, o in enumerate(("res/a/f0", "pred/b/f1", "res/a/f0", "gone/f9", "../x", None))]
    payload = dict(version=proto.VERSION, tasks=[dict(spec=s) for s in specs])
    with patch.object(relay.taskq, "public_status", return_value=payload), patch.object(relay.S, "collect", return_value={}), \
            patched(SO, root=lambda: D, sub=lambda *args: D), patch.object(subprocess, "run", side_effect=AssertionError("nested CLI")):
        status = SO.op_status({})
        assert status["out_by_task"] == {"0": a, "1": b, "2": 0, "3": 0} and "version" not in status["taskq"]
    assert SO.outputs_used(D, []) == {}
    shutil.rmtree(D)
    ok("status out_used: walks only the queued tasks' out dirs (hard links once, symlinks not counted); other results, missing and bad paths ignored")


def test_env_remote():
    """End to end (fake ssh): status reads env marker files; a pre-build space check writes .building / .failed."""
    EV = relay.EV
    with mpatch(NAME, envs={"base": ("spec", "cu128")}):
        h = EV.vhash("base", "cu128")
        assert EV.mark(NAME, "base", h, "reserve", need=1).get("owner_required")
        owner = "e" * 32
        r = EV.mark(NAME, "base", h, "reserve", need=1, owner=owner)
        sd = os.path.join(RROOT, proto.ROOT["envs_ok"])
        assert r["ok"] and open(os.path.join(sd, "base.building")).read().split()[0] == h, r
        rs = relay.remote_status(NAME)
        assert rs["envs_st"]["base"]["building"].startswith(h) and not rs["envs_st"]["base"]["active"] and rs["now"] > 0, rs["envs_st"]
        EV.mark(NAME, "base", h, "clear", owner=owner)
        assert not os.path.exists(os.path.join(sd, "base.building"))
        r = EV.mark(NAME, "base", h, "reserve", need=10 ** 18, owner=owner)
        fl = open(os.path.join(sd, "base.failed")).read().split()
        assert not r["ok"] and fl[0] == h and fl[2] == "nospace" and not os.path.exists(os.path.join(sd, "base.building")), (r, fl)
        rs = relay.remote_status(NAME)
        st = EV.classify(rs["envs_st"], {"base": "cu128"}, rs["now"])
        assert st == {"base": "no space"}, st
        os.remove(os.path.join(sd, "base.failed"))
    ok("remote side: writes .building or .failed nospace based on required space; status reads it back")


def test_env_problem():
    """A pass builds no env: the spec envs an executor needs that are not ready are one problem site:<machine>:env, each with
    its state in words and the command that builds them (only recorded while all are building); no hub job is started; a down
    master connection is not contacted."""
    EV = relay.EV
    hub = M.hub()
    now = 2_000_000_000
    with patched(relay.refill, add=lambda *a: (_ for _ in ()).throw(AssertionError(f"a pass started a hub job {a}"))), \
            mpatch(NAME, envs={"base": ("spec", "cu128"), "alt": "spec"}):
        hb = EV.vhash("base", "cu128")
        ts = {"ok": {hub: True}, "taskq": {Q: {"tasks": []}}, "jobs": {hub: []}}

        def pass_(envs_st, dry=False):
            with patched(relay, remote_status=lambda n, ws=(), errors=None: dict(envs_st=envs_st, now=now, bundle="bX"), wanted_bundle=lambda: ("bX", "/nonexistent"),
                         write_status=lambda *a: None, plan=lambda *a: ([], {})):
                return relay.prepare(ts, NAME, dry)
        pid = proto.alert_id("site", NAME, "env")
        c = pass_({})
        p = c["stuck"].get(pid)
        assert list(c["stuck"]) == [pid] and p["data"]["envs"] == {"base": "not built", "alt": "not built"}, c["stuck"]
        assert "base (not built), alt (not built)" in p["msg"] and p["msg"].endswith(f"taskq site env {NAME}") and "level" not in p, p
        import plain
        assert f"taskq site env {NAME}" in plain.problem(pid, p) and "base: not built" in plain.problem(pid, p), plain.problem(pid, p)
        assert pass_({}, dry=True)["stuck"] == c["stuck"]
        ok("not built: one problem site:<machine>:env listing each env (base first) with its state and the command; no hub job; a dry pass says the same")
        c = pass_({"base": dict(ok=hb, active=True), "alt": dict(failed=f"{EV.vhash('alt', M.spec_variant(NAME, 'alt'))} {now - 60} rc 1")})
        assert c["stuck"][pid]["data"]["envs"] == {"alt": "check failed"}, c["stuck"]
        c = pass_({"base": dict(failed=f"{hb} {now - 60} nospace 5000000000 1000000000"), "alt": dict(ok="0" * 64, active=True)})
        assert c["stuck"][pid]["data"]["envs"] == {"base": "no space", "alt": "spec changed"}, c["stuck"]
        c = pass_({"base": dict(building=f"{hb} {now - 60}"), "alt": dict(building=f"x {now - 60}")})
        assert c["stuck"][pid]["level"] == "info" and "building" in c["stuck"][pid]["msg"], c["stuck"]
        c = pass_({"base": dict(ok=hb, active=True), "alt": dict(ok=EV.vhash("alt", M.spec_variant(NAME, "alt")), active=True)})
        assert c["stuck"] == {}, c["stuck"]
        ok("check failed, no space, spec changed are listed; only building: recorded, not pushed (level info); all ready: no problem")
        for row, ready in ((dict(ok=hb, active=True), True), (dict(ok=hb, active=False), False),
                           (dict(ok=hb, active=True, building=f"{hb} {now - 60}"), False), (dict(ok=hb), False)):
            c = pass_({"base": row})
            site = relay.site_for(NAME, RS(envs_ok={"base": hb}), {}, {}, states=c["envs"])
            assert ("base" in site.envs) == ready == ("base" not in c["stuck"][pid]["data"]["envs"]), c
        assert "base" not in relay.site_for(NAME, RS(envs_ok={"base": hb}), {}, {}).envs
        ok("placement and alerts agree on ready, building, missing activation and legacy hash-only status")
        M.MACHINES[NAME]["envs"] = {"base": ("spec", "cu128")}
        with patch.object(RM, "op", return_value=dict(freed=2e9, removed=["zz/old/b", "zz/new/a"], free=2e9)) as gc, \
                patched(relay, remote_status=lambda n, ws=(), errors=None: dict(envs_st={}, now=now, bundle="bX", free=0), wanted_bundle=lambda: ("bX", "/nonexistent"),
                        write_status=lambda *a: None, plan=lambda *a: ([], {})):
            with mpatch(NAME, budget=None):
                assert relay.cleanup(NAME, dict(free=0)) == ([], False)
            with mpatch(NAME, budget=(100, 10)):
                ST.update_state(lambda st: st.setdefault("cold", {}).update({NAME: {"zz/new/a": 2.0, "zz/old/b": 1.0}}))
                with patch.object(ST, "load_state", side_effect=AssertionError("cold paths read unnecessarily")):
                    assert relay.cleanup(NAME, dict(free=100e9)) == ([], False)
                c = relay.prepare(ts, NAME, False)
                assert relay.cleanup(NAME, dict(free=0)) == ([], False)
            gc.assert_called_once_with(NAME, "gc", dict(soft_gb=100, free=0, cold=["zz/old/b", "zz/new/a"]))
        assert not ST.cold_of(ST.load_state(), NAME)
        assert any("cleanup: removed 2 unused input paths, freed 2 GB, 2 GB free" in n for n in c["notes"]), c["notes"]
        ok("each pass runs the cleanup: cold inputs oldest first with the machine's free space; removed ones leave cold")
        open(os.path.join(T, "master_down"), "w").close()
        try:
            c = relay.prepare(ts, NAME, False)
            assert c["rs"] is None and pid not in c["stuck"]
            assert EV.read_rows(NAME, ["base"]) is None
        finally:
            os.remove(os.path.join(T, "master_down"))
        ok("with the ssh master down: unreadable, no env problem from it, no new connection")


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
            patched(ST, keys_of=lambda st, n: {"k": dict(outs=["out/k"])}):
        with patched(RM, op=lambda *a, **kw: dict(done=True, bad=[], items=[], links=[]), store_op=op_fail), raises(RT.RelayError) as err:
            RT.fetch(NAME, "k", say=lambda m: None)
        assert "to the store" in str(err.exception) and "site_ops failed" in str(err.exception), err.exception
        with patched(RM, op=op_fail), raises_regex(RT.RelayError, "could not list outputs of k"):
            RT.fetch(NAME, "k", say=lambda m: None)
    ok("fetch: failing to list remotely or pull on the store raises RelayError (like not done or no record), so callers handle one error")


# ---------------- 4. single site_ops operations ----------------
def run_op(what, R, data, wait=True):
    """Run one site_ops.py operation locally (root R) → (exit code, result, stderr); wait=False → the process."""
    if wait:
        return fixture.site_op(what, R, data)
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "site_ops.py"), what], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True, env=dict(os.environ, TASKQ_ROOT=R))
    p.stdin.write(json.dumps(data))
    p.stdin.close()
    return p


def blocked_on_lock(pid):
    """This process is waiting for a lock in /proc/locks (a "->" line)."""
    with open("/proc/locks") as f:
        return any(ln.split()[1] == "->" and ln.split()[5] == str(pid) for ln in f if len(ln.split()) > 5)


def test_copy_isolation():
    p = Path(T) / "cache-hit"
    p.write_bytes(b"workspace")
    os.link(p, Path(T) / "cache-source")
    files = [[p.name, p.stat().st_size, p.stat().st_mtime_ns]]
    assert SO.absent(T, files) == [] and SO.absent(T, files, copy=True) == [p.name]
    ok("an existing hard link matches a read-only input but cannot satisfy a writable workspace")


def test_place_lock():
    """place waits for the data lock while another holds it (cleanup removing files), then writes the texts and checks the files."""
    import fcntl
    R = fixture.tmpdir(dir=T, prefix="pl_")
    os.makedirs(os.path.join(R, "state"))
    TN.wb(os.path.join(R, "data", "prepared/D1/a.dat"), b"a")
    x = os.stat(os.path.join(R, "data", "prepared/D1/a.dat"))
    lk = open(os.path.join(R, proto.ROOT["data_lock"]), "w")
    fcntl.flock(lk, fcntl.LOCK_EX)
    p = run_op("place", R, dict(texts={"prepared/D1/a.json": "e30=", "prepared/D2/note.txt": "aGk="}, files=[["prepared/D1/a.dat", x.st_size, x.st_mtime_ns], ["prepared/D1/b.dat", 1, 1]]), wait=False)
    t0 = time.time()
    while p.poll() is None and time.time() - t0 < 30 and not blocked_on_lock(p.pid):
        time.sleep(0.05)
    waited = p.poll() is None and blocked_on_lock(p.pid)
    fcntl.flock(lk, fcntl.LOCK_UN)
    lk.close()
    out = S.json_in(p.stdout.read())
    p.wait(timeout=30)
    assert waited and p.returncode == 0 and out == dict(missing=["prepared/D1/b.dat"]), (waited, p.returncode, out)
    assert open(os.path.join(R, "data", "prepared/D1/a.json")).read() == "{}" and open(os.path.join(R, "data", "prepared/D2/note.txt")).read() == "hi"
    assert not [f for dp, _, fs in os.walk(os.path.join(R, "data")) for f in fs if f.endswith(".tmp")]
    ok("place: waits for the data lock while another holds it, then writes the texts (no temp file left) and reports the files not there")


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

    def run(outs, s=spec, inputs=()):
        o = S.outputs(s)
        return run_op("list", R, dict(out=s["out"], done=o["done"], exclude=o["exclude"], extra=o["extra"], outs=outs, key="k", inputs=list(inputs)))
    rc, res, err = run(["out/k", "out/none"])
    assert rc == 0 and res["done"] and sorted(i[0] for i in res["items"]) == ["out/k/check/DONE", "out/k/part/a"], (rc, res, err)
    for done, want in (("check/DONE", True), (["x|check/DONE"], True), (["check/DONE", "x"], False), ([], True)):
        res = run(["out/k"], dict(spec, done=done))[1]
        assert res["done"] is want, (done, res)
    ok("list before fetch: the done decision matches spec.is_done (string, a|b, missing item, empty done); missing output dirs are skipped")

    TN.wb(os.path.join(D, "prepared/D1/a.dat"), b"in")
    local = os.path.join(T, "nodelocal_ls")
    os.symlink(os.path.join(D, "prepared/D1/a.dat"), os.path.join(out, "l_abs"))
    os.symlink("../../prepared/D1/a.dat", os.path.join(out, "l_view"))
    os.symlink("check/DONE", os.path.join(out, "l_own"))
    os.symlink("part", os.path.join(out, "l_dir"))
    os.symlink(os.path.join(local, "prepared/D1/a.dat"), os.path.join(out, "l_local"))
    os.symlink(os.path.join(local, "prepared/D1/b.dat"), os.path.join(out, "l_stray"))
    os.symlink("/etc/hostname", os.path.join(out, "l_out"))
    os.symlink("/etc/hostname", os.path.join(out, "l_skip.tmp"))  # excluded names (exclude, half-written): skip links too, not bad
    os.symlink("part", os.path.join(out, "x_dir"))
    rc, res, err = run(["out/k"], dict(spec, fetch=dict(exclude=["x_*"])), inputs=["prepared/D1/a.dat"])
    assert rc == 0 and sorted(res["links"]) == [["out/k/l_abs", "prepared/D1/a.dat"], ["out/k/l_dir", "out/k/part"], ["out/k/l_local", "prepared/D1/a.dat"],
                                                 ["out/k/l_own", "out/k/check/DONE"], ["out/k/l_view", "prepared/D1/a.dat"]], (res, err)
    assert sorted(res["bad"]) == ["out/k/l_out", "out/k/l_stray"] and not any(i[0].startswith("out/k/l_") for i in res["items"]), res
    for f in ("l_abs", "l_view", "l_own", "l_dir", "l_local", "l_stray", "l_out", "l_skip.tmp", "x_dir"):
        os.remove(os.path.join(out, f))
    ok("list before fetch: output symlinks become logical paths (data-dir links by path; links into a copy elsewhere ending in one of this task's inputs as that input); "
       "other paths outside the data dir → bad; excluded or half-written names are filtered first and their links not fetched")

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
    R = fixture.tmpdir(dir=T, prefix="lg_[literal]_")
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

    cfgdir = fixture.tmpdir()
    d = os.path.join(cfgdir, "specs")
    os.mkdir(d)
    def write(path, text):
        with open(os.path.join(cfgdir, path), "w") as f:
            f.write(text)
    write("machines.py", "workers = 1")
    with patch.dict(os.environ, TASKQ_CONFIG=cfgdir), patched(relay.RB, OUT=fixture.tmpdir(), source_files=lambda *a: {}):
        try:
            first, _ = relay.wanted_bundle()
            write("machines.py", "workers = 2")
            second, path = relay.wanted_bundle()
            assert first != second and open(os.path.join(path, "config", "machines.py")).read() == "workers = 2"
            write("specs/env.default.lock.json", "v1")
            third, _ = relay.wanted_bundle()
            write("specs/env.default.lock.json", "v2")
            fourth, _ = relay.wanted_bundle()
            assert len({first, second, third, fourth}) == 4
            for f in ("notes", "topic", "live.json"):
                write(f, "ignore")
            with patched(relay.RB, build=lambda *a, **kw: None):
                assert relay.wanted_bundle()[0] == fourth
        finally:
            ST.update_state(lambda x: (x.clear(), x.update(saved)))
    ok("the bundle cache follows external machines.py and env locks, and ignores files not carried by the bundle")


def test_parallel_same_target(sp):
    """Two stagings of tasks with the same inputs on one executor at once (hub processes, here threads): input work for one
    executor runs one at a time, so the files are pushed once and the second finds them there."""
    import threading
    RT.lookup = lambda k: sp
    calls, real_op, real_store = [], RM.op, RM.store_op

    def op(name, what, *a, **kw):
        r = real_op(name, what, *a, **kw)
        if what == "have":
            calls.append(("have", len(r), threading.get_ident()))
        return r

    def store_op(what, data, **kw):
        if what != "push":
            return real_store(what, data, **kw)
        calls.append(("push", len(data["files"]), threading.get_ident()))
        time.sleep(0.5)  # a slow transfer: the other staging would ask "have" in the meantime
        r = real_store(what, data, **kw)
        calls.append(("pushed", 0, threading.get_ident()))
        return r

    try:
        with patched(RM, op=op, store_op=store_op), ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(RT.stage, NAME, sp["key"], add=False, say=lambda m: None) for _ in range(2)]
            for job in jobs:
                job.result()
        assert [c[:2] for c in calls] == [("have", calls[0][1]), ("push", calls[0][1]), ("pushed", 0), ("have", 0)] and calls[0][1] > 0, calls
        assert calls[3][2] != calls[0][2], calls
    finally:
        RT.drop_remote(NAME, sp["key"], gone=True)
        relay.cleanup(NAME, dict(free=0))
    ok("two stagings of the same inputs to one executor at once: one at a time, pushed once, the second finds them there")


def test_stage_limits(sp):
    """A staging's file lists and checks run out of time in minutes (growing with the file count) and are retried; only the
    push of the data may take days. The staging lock records its holder; held past STAGE_HOLD it is a problem until let go.
    A staging waiting for the lock gives up once the hub queue no longer wants its task."""
    import threading
    RT.lookup = lambda k: sp
    real_op, calls, seen = RM.op, [], []

    def op(name, what, data=None, timeout=600, **kw):
        calls.append((what, timeout, data))
        if what == "have":
            seen.append(RT.lock_holder(NAME))
        return real_op(name, what, data, timeout, **kw)
    try:
        with patched(RM, op=op):
            RT.stage(NAME, sp["key"], add=False, say=lambda m: None)
        t = {w: (to, d) for w, to, d in calls}
        n = len(t["have"][1]["files"])
        assert t["export"][0] == proto.META_MAX and n > 0, calls
        assert t["have"][0] == min(proto.META_MAX, proto.META_TIMEOUT + proto.META_PER_FILE * n), calls
        assert t["place"][0] == min(proto.META_MAX, proto.META_TIMEOUT + proto.META_PER_FILE * (n + len(t["place"][1]["texts"]))), calls
        assert all(to == proto.MOVE_TIMEOUT for w, to, _ in calls if w == "push") and "push" in t, calls
        assert seen[0]["who"] == sp["key"] and seen[0]["pid"] == os.getpid() and time.time() - seen[0]["since"] < 60, seen
        assert RT.lock_holder(NAME) is None
        ok("staging: export, have and place each get META_TIMEOUT plus META_PER_FILE per file (at most META_MAX); only the push "
           "keeps MOVE_TIMEOUT; the lock holder (task, pid, since) is readable while it works, nobody once it is done")

        def slow(name, what, data=None, timeout=600, **kw):
            if what == "place":
                raise RuntimeError(f"place failed on {name} (124): timed out")
            return real_op(name, what, data, timeout, **kw)
        RT.drop_remote(NAME, sp["key"], gone=True)
        with patched(RM, op=slow), raises_regex(relay.RelayError, "will retry") as err:
            RT.stage(NAME, sp["key"], add=False, say=lambda m: None)
        assert "place" in str(err.exception), err.exception
        assert RT.lock_holder(NAME) is None and sp["key"] not in ST.keys_of(ST.load_state(), NAME)
        ok("staging: a file check that runs out of time is a RelayError (retried), not a crash; the lock is let go, nothing recorded")

        with RT.target_lock(NAME, who="exp/held"):
            far = time.time() + proto.STAGE_HOLD + 60
            assert RT.lock_problem(NAME) == {}
            p = RT.lock_problem(NAME, now=far)
            assert list(p) == [proto.alert_id("site", NAME, "stagelock")] and "exp/held" in p[list(p)[0]]["msg"], p
            asked = []
            with patched(proto, STAGE_POLL=0.2):
                t0 = time.time()
                with RT.target_lock(NAME, say=lambda m: None, who="exp/other", give_up=lambda: asked.append(1) or len(asked) >= 2) as held:
                    assert held is False and len(asked) == 2 and time.time() - t0 >= 0.4, (held, asked)
                said, wants = [], iter([False, False, True])
                with patched(RT, unwanted=lambda n, k, say=print: next(wants)):
                    calls.clear()
                    with patched(RM, op=op):
                        assert RT.stage(NAME, sp["key"], nice=5, add=True, say=said.append) is None
                    assert not [c for c in calls if c[0] in ("have", "push", "place")], calls
        assert RT.lock_problem(NAME, now=far) == {} and RT.lock_holder(NAME) is None
        with RT.target_lock(NAME, wait=False):
            p = RT.lock_problem(NAME, now=far)
            assert "cleanup of unused inputs" in list(p.values())[0]["msg"], p
        ok("staging lock: held past STAGE_HOLD → site:<machine>:stagelock naming the task (or cleanup), gone once let go; a staging "
           "waiting for it asks every STAGE_POLL whether the hub queue still wants its task and gives up (nothing moved) when not")
        assert threading.active_count() >= 1
    finally:
        RT.drop_remote(NAME, sp["key"], gone=True)
        relay.cleanup(NAME, dict(free=0))


def test_job_fate():
    """Ended Slurm worker jobs: one sacct call per pass for all of them, one event each in plain words; before-start cancels in a
    row → a problem until a job starts; a task whose runs are cut JOB_CUTS times is stopped, with a problem until resumed."""
    import slurm as SL
    K, OTHER = "exp/cut", "exp/fine"
    s = S0([mtask(K, assigned=NAME, added=1, claim_token="fixture-1"), mtask(OTHER)])
    evs, runs, stopped, cmds = [], [], {}, []
    me = "1000"

    def sacct(rows):
        def run(c):
            cmds.append(c)
            return 0, f"UID|{me}\n" + "".join(f"{r}\n" for r in rows)
        return run

    def stop_assignment(key, site, token, added, why):
        assert (site, token, added) == (NAME, "fixture-1", 1)
        runs.append(["stop", "--why", why, "--", key])
        stopped[key] = "2026-12-11 10:00:00 " + why
        return True

    def job(i, state="RUNNING"):
        return [str(i), SL.jobname(), state, "0:00", "long", "n1"]

    def one(rs, rows=(), dry=False, now=None, name=NAME):
        for t in ((rs or {}).get("taskq") or {}).get("tasks") or []:
            if t["key"] == K and t.get("worker"):
                view.setdefault(K, {}).update(worker=t["worker"], claim_token="fixture-1")
        return relay.job_fate(s, name, rs, ST.load_state(), dry, now=now, run=sacct(rows))
    view = {}
    ST.update_state(lambda x: x.pop("jobfate", None))
    try:
        with patched(relay.events, add=lambda *a, **kw: evs.append((a, kw))), patched(relay.taskq, stop_if_assignment=stop_assignment, stopped_info=stopped.get), \
                patched(relay, site_view=lambda n, rs, st: view):
            pend = [job(i, "PENDING") for i in (501, 502, 503)]
            lines, p = one(RS(squeue=pend + [["500", "bash", "RUNNING", "1:00", "long", "n1"]]))
            assert not cmds and not p and not lines and set(ST.load_state()["jobfate"][NAME]["known"]) == {"501", "502", "503"}
            lines, p = one(RS(squeue=[]), [f"{i}|CANCELLED by 0|0:0|2026-12-01T10:00:00|2026-12-01T10:30:00|00:00:00|None" for i in (503, 501, 502)])
            assert len(cmds) == 1 and "-j 501,502,503 " in cmds[0] and "sacct" in cmds[0], cmds
            assert [kw["kind"] for _, kw in evs] == [proto.EV_JOB_END] * 3 and [kw["data"]["job"] for _, kw in evs] == ["501", "502", "503"]
            assert "cancelled by the system (root) before it started after 30 min in the queue" in evs[0][0][1], evs
            pid = proto.alert_id("site", NAME, "jobs")
            assert list(p) == [pid] and p[pid]["data"]["n"] == 3, p
            ok("job_fate: the account's worker jobs (by name) are followed; those that left squeue are read with one sacct call per pass, "
               "one event each; 3 cancelled before start in a row → site:<machine>:jobs")
            cmds.clear()
            assert one(RS(squeue=[]), dry=True)[1] == p and one(None)[1] == p and not cmds
            ok("job_fate: dry or unreachable → the problems recorded, nothing read")
            lines, p = one(RS(squeue=[job(504, "PENDING")]))
            assert pid in p and not cmds
            lines, p = one(RS(squeue=[job(504)]))
            assert not p and not cmds
            ok("job_fate: the cancel problem stays while jobs wait, and clears when a worker job starts")

            evs.clear()
            for i in (601, 602, 603):
                one(RS(rtask(K, "claimed", worker=str(i)), rtask(OTHER, "claimed", worker="999"), squeue=[job(i), job(504)]))
                lines, p = one(RS(squeue=[job(504)]), [f"{i}|CANCELLED by 1234|0:15|2026-12-01T10:00:00|2026-12-01T13:00:00|02:00:00|None"])
            assert runs == [["stop", "--why", proto.JOB_CUT_WHY, "--", K]], runs
            cid = proto.alert_id("site", NAME, "cut", K)
            assert list(p) == [cid] and f"taskq resume {K}" in p[cid]["msg"] and p[cid]["data"]["n"] == 3, p
            assert "cancelled by user 1234 after running 2.0 h (it was running exp/cut)" in evs[0][0][1], evs
            assert any(kw.get("key") == K and "stopped" in a[1] for a, kw in evs), evs
            assert one(RS(squeue=[job(504)]))[1] == p and len(runs) == 1
            ok("job_fate: a task whose runs were cut 3 times (cancelled by someone else) is stopped in the hub queue once, with "
               "site:<machine>:cut:<key> saying taskq resume")
            stopped.pop(K)
            assert one(RS(squeue=[job(504)]))[1] == {} and "cuts" not in ST.load_state()["jobfate"][NAME]
            ok("job_fate: taskq resume drops the count and the problem")

            finished_at = SL._when("2026-12-04T10:00:00")

            def ends(i, row, resumable=False, since=None):
                view.clear()
                view[K] = dict(resumable=resumable)
                t = dict(rtask(K, "claimed", worker=str(i)), **({} if since is None else dict(since=since)))
                one(RS(t, squeue=[job(i), job(504)]))
                one(RS(squeue=[job(504)]), [f"{i}|{row}"])
                return (ST.load_state()["jobfate"][NAME].get("cuts") or {}).get(K, {}).get("n", 0)
            evs.clear()
            tl = "TIMEOUT|0:0|2026-12-01T10:00:00|2026-12-04T10:00:00|3-00:00:00|None"
            pre = "PREEMPTED|0:0|2026-12-01T10:00:00|2026-12-01T12:00:00|02:00:00|None"
            assert ends(701, f"CANCELLED by {me}|0:15|2026-12-01T10:00:00|2026-12-01T12:00:00|01:00:00|None") == 0
            assert ends(702, tl, resumable=True) == 0
            assert ends(703, "NODE_FAIL|0:0|2026-12-01T10:00:00|2026-12-01T12:00:00|02:00:00|None") == 0
            assert ends(704, pre, resumable=True) == 0
            assert ends(705, pre) == 1 and len(runs) == 1
            w = [a[1] for a, _ in evs]
            assert "was cancelled by you after running 1.0 h" in w[0] and "hit its time limit after 72.0 h" in w[1] and "its node failed" in w[2] \
                and "was preempted after 2.0 h" in w[4], w
            ok("job_fate: your own cancels, node failures, and a time limit or preemption on a task with a checkpoint are not counted; a "
               "preemption without one counts towards JOB_CUTS")
            s["taskq"][Q]["tasks"][0]["spec"]["resumable"] = True
            assert ends(707, tl, since=finished_at - 3 * 86400) == 2 and len(runs) == 1
            s["taskq"][Q]["tasks"][0]["spec"]["resumable"] = False
            ok("job_fate: a time limit on a step that declares resumable (no checkpoint seen) counts towards JOB_CUTS instead of stopping it")
            assert ends(706, tl, since=finished_at - 3 * 86400) == 3 and runs[-1] == ["stop", "--why", proto.JOB_LIMIT_WHY, "--", K], runs
            lines, p = one(RS(squeue=[job(504)]))
            assert list(p) == [cid] and p[cid]["data"]["limit"] and "cannot finish within the worker job's time limit and has no checkpoint" in p[cid]["msg"] \
                and f"taskq resume {K}" in p[cid]["msg"], p
            assert any(kw.get("key") == K and "start from zero" in a[1] for a, kw in evs), evs
            stopped.pop(K)
            assert one(RS(squeue=[job(504)]))[1] == {} and "cuts" not in ST.load_state()["jobfate"][NAME]
            ok("job_fate: a time limit on a task without a checkpoint stops it at the first cut (it would restart from zero), with the same "
               "problem saying so and taskq resume")
            n = len(runs)
            assert ends(710, tl.replace("3-00:00:00", "06:00:00"), since=finished_at - 6 * 3600) == 0
            assert ends(711, tl.replace("2026-12-04T10:00:00", "Unknown"), since=finished_at - 3 * 86400) == 0
            assert ends(712, tl) == 0
            assert ends(708, tl, since=finished_at - 7200) == 1 and len(runs) == n and one(RS(squeue=[job(504)]))[1] == {}
            assert ends(709, tl, since=finished_at - 3 * 86400 + 600) == 2 and runs[-1] == ["stop", "--why", proto.JOB_LIMIT_WHY, "--", K], runs
            stopped.pop(K)
            one(RS(squeue=[job(504)]))
            ok("job_fate: a time limit on a run the worker took late in the job (under JOB_LIMIT_FULL of its run time) only counts "
               "towards JOB_CUTS; one that had the job stops it at once")

            one(RS(rtask(K, "claimed", worker="777"), squeue=[job(777), job(504)]))
            previous_len = len(runs)
            current = s["taskq"][Q]["tasks"][0]
            current.update(claim_token="fixture-new", added=2)
            one(RS(squeue=[job(504)]), [f"777|{tl}"])
            assert len(runs) == previous_len and K not in ((ST.load_state()["jobfate"][NAME]).get("cuts") or {})
            ok("late terminal history never carries a prior generation's cutoff into a replacement")
            current.update(claim_token="fixture-1", added=1)

            cmds.clear()
            one(RS(squeue=[job(801), job(504)]))
            lines, p = one(RS(squeue=[job(504)]), [])
            assert len(cmds) == 1 and "801" in ST.load_state()["jobfate"][NAME]["known"]
            evs.clear()
            one(RS(squeue=[job(504)]), [], now=time.time() + proto.JOB_END_WAIT + 60)
            assert [kw["data"]["state"] for _, kw in evs] == [None] and "could not be read" in evs[0][0][1], evs
            assert "801" not in ST.load_state()["jobfate"][NAME].get("known", {})
            cmds.clear()
            st0 = ST.load_state()["jobfate"]
            one(RS(squeue=None))
            one(RS(squeue=[]), name="site-res")
            assert not cmds and ST.load_state()["jobfate"] == st0
            ok("job_fate: a job sacct cannot tell about ends (state unknown) only after JOB_END_WAIT; squeue unreadable or a resident "
               "executor → nothing read or changed")
    finally:
        ST.update_state(lambda x: x.pop("jobfate", None))


def test_worker_start_authorization():
    key, orphan = "fixture/healthy", "fixture/orphan"
    mt = mtask(key, assigned=NAME, claim_token="good")
    status = RS(rtask(key, "free"))
    mixed = RS(rtask(key, "free"), rtask(orphan, "free"))
    stopped = RS(rtask(key, "stopped"))
    current = {"keys": {NAME: {key: record(key, claim_token="good", accepted=True)}}}
    old = {"keys": {NAME: {key: record(key, claim_token="old", accepted=True)}}}
    calls, starts = [], []

    def run(rs, actions=(), refreshed=None, state=current, master=None):
        calls.clear()
        starts.clear()
        with patched(relay, push_switches=lambda *a: ([], {}), job_fate=lambda *a: ([], {}), stall_events=lambda *a: None,
                     execute=lambda *a, **kwargs: [], remote_status=lambda n: (calls.append(n), refreshed)[1],
                     topup=lambda n, body: ([["started"]] if body["taskq"]["tasks"][0]["state"] == "free" else [], "", {}),
                     submit=lambda n, workers: (starts.extend(workers) or [], {}), log=lambda *a: None), \
                patched(ST, load_state=lambda *a: state), \
                patched(relay.taskq, stopped_info=lambda k: None,
                        claim_info=lambda k: dict(assigned=NAME, token="good")):
            return relay.finish(S0([master or mt]), NAME, dict(rs=rs, acts=list(actions), stuck={}, notes=[], st=state), [], "", False)

    for rs, state in ((mixed, current), (status, old), (RS(rtask(orphan, "free")), current)):
        _, problems = run(rs, state=state)
        assert not starts and next(iter(problems.values()))["msg"].find("authorization") >= 0
    ok("worker start is withheld for orphaned or replaced placements, even beside normal work")
    _, problems = run(status, [dict(op="rstop", key=key)], refreshed=status, master=dict(mt, state="stopped"))
    assert not starts and calls == [NAME] and problems
    _, problems = run(status, [dict(op="rstop", key=key)], refreshed=stopped, master=dict(mt, state="stopped"))
    assert not starts and calls == [NAME] and not problems
    _, problems = run(stopped, [dict(op="rresume", key=key)], refreshed=status)
    assert starts and calls == [NAME] and not problems
    _, problems = run(status, [dict(op="forget", key=key)], refreshed=None)
    assert not starts and calls == [NAME] and problems
    ok("once-per-site queue refresh after a synchronous change prevents stale dispatch and starts a restored authorized task")


def test_stall_events():
    """A stall an executor's worker released to run again (its status's stall field): one event per stall, not repeated in
    later passes; none from an older bundle without the field, none on a dry pass; keys that left that queue are forgotten."""
    K, K2 = "exp/st", "exp/st2"
    evs = []
    why = proto.STALL_WHY.format(quiet=95, limit=30)

    def task(k, t=None):
        return dict(rtask(k, "free"), stall=None if t is None else dict(t=t, why=why))

    def one(*ts, dry=False, name=NAME):
        relay.stall_events(name, RS(*ts), ST.load_state(), dry)

    def mem():
        return (ST.load_state().get("stalls") or {}).get(NAME)
    ST.update_state(lambda x: x.pop("stalls", None))
    try:
        with patched(relay.events, add=lambda *a, **kw: evs.append((a, kw))):
            one(task(K, 1000), task(K2), dry=True)
            one(rtask(K, "free"), rtask(K2, "claimed", "9"))
            assert not evs and mem() is None, evs
            ok("stall events: none on a dry pass, none from an executor whose status has no stall field (an older bundle)")
            one(task(K, 1000), task(K2))
            L = RM.conf(NAME)["label"]
            assert [(a[1], kw["kind"], kw["key"], kw["site"], kw["data"]) for a, kw in evs] == [
                (f"{K} stalled on {L}: {why}; released to run again (a second stall within 7 d fails it)", proto.EV_STALL, K, NAME,
                 dict(t=1000, why=why))], evs
            one(task(K, 1000), task(K2))
            one(task(K, 1000), task(K2, 1500))
            assert [kw["key"] for _, kw in evs] == [K, K2] and mem() == {K: 1000, K2: 1500}, (evs, mem())
            ok("stall events: one event per stall (kind stall, the task and executor, its time and reason), not repeated in the next pass")
            one(task(K2, 1500))
            assert mem() == {K2: 1500} and len(evs) == 2
            one(task(K, 1000), task(K2, 1500))
            one(task(K2, 2000))
            assert [kw["key"] for _, kw in evs] == [K, K2, K, K2] and mem() == {K2: 2000}, (evs, mem())
            one()
            assert mem() is None
            ok("stall events: a key no longer in that queue is forgotten (back later, its stall is logged again); a newer stall is logged")
    finally:
        ST.update_state(lambda x: x.pop("stalls", None))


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
    src = os.path.join(T, "ds_src")
    n_files = 200
    for i in range(n_files):
        TN.wb(os.path.join(src, "d", f"f{i}"), os.urandom(4096))
    full = lambda r, b: sum(len(fs) for _, _, fs in os.walk(os.path.join(r, "code", b)))  # noqa: E731
    tb = subprocess.run(["tar", "-C", src, "-cf", "-", "."], capture_output=True, check=True).stdout
    at = tarfile.open(fileobj=io.BytesIO(tb)).getmembers()[100].offset  # break between two files: tar does not complain
    cut = fake_ssh("cut_ssh", f'head -c {at} | {FAKE} "$@"')
    r = fixture.tmpdir(dir=T, prefix="ds_")
    with mpatch(NAME, root=r):
        stamp = Path(r) / proto.ROOT["format"]
        tq = Path(r) / proto.ROOT["queue"] / proto.QUEUE["tasks"]
        stamp.parent.mkdir(parents=True, exist_ok=True)
        stamp.write_text(str(proto.FORMAT))  # interrupted before publishing the queue
        relay.deploy(NAME, "good", src)
        assert tq.read_bytes() == b"" and int(stamp.read_text()) == proto.FORMAT
        stamp.write_text("0")
        tq.write_text("old queue")
        relay.deploy(NAME, "good", src)
        assert stamp.read_text() == "0" and tq.read_text() == "old queue"
        ok("deploy resumes interrupted initialization without relabelling an old queue")
        with patch.dict(os.environ, TASKQ_SSH=cut), raises(RuntimeError):
            relay.deploy(NAME, "half", src)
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
    with mpatch(NAME, root=r), ThreadPoolExecutor(4) as pool:
        for _ in range(3):
            jobs = [pool.submit(relay.deploy, NAME, b, src) for b in "xxyy"]
            for job in jobs:
                job.result()
            cur = os.readlink(os.path.join(r, "code", "current"))
            assert full(r, cur) == n_files and all(full(r, b) == n_files for b in "xy"), (cur, full(r, cur))
    ok("concurrent pushes (same and different bundles): all complete, current points at a complete bundle")


def test_site_status_format():
    """taskq site status prints an executor's queue in the one queue format (taskq.queue_text)."""
    import taskq
    sp = dict(env="e1")
    rs = dict(taskq=dict(enabled=True, tasks=[dict(key="a/b", nice=3, state="claimed", note="", spec=sp),
                                             dict(key="a/c", nice=0, state="done", note="", spec=sp)]),
              free=5e9, bundle="b1", squeue=[["1", "a", "RUNNING", "1:00", "q", "n1"], ["2", "b", "PENDING", "0:00", "q", "(Priority)"],
                                             ["3", "c", "PENDING", "0:00", "q", "(Priority)"]])
    buf = io.StringIO()
    with patched(relay, remote_status=lambda name, ws=(), errors=None: rs), contextlib.redirect_stdout(buf):
        assert relay.main(["status", M.executors()[0]]) == 0
    out = buf.getvalue()
    assert out.startswith(taskq.queue_text(rs["taskq"]) + "\n"), out
    lines = taskq.queue_text(rs["taskq"]).splitlines()
    assert lines[0] == "2 tasks" and len(lines) == 3 and "a/b" in lines[1] and "a/c" not in out, lines
    assert lines[2] == "claimed 1; done 1", lines
    assert "5 GB free; code b1; jobs 1 running, 2 queued (Priority 2)" in out, out


if __name__ == "__main__":
    test_drop_refused()
    test_drop_after_lost_receipt()
    test_pending_placement_not_resumed()
    test_beat_lost()
    test_claim_round()
    test_refcount()
    test_fresh_site()
    test_status_after_cleanup()
    test_remote_edit_unconfirmed()
    test_observe_after_probe_error()
    test_paused()
    test_windows()
    test_stranded()
    test_nobody()
    test_log_site()
    test_held_by()
    test_plan()
    test_plan_task_error()
    test_hub_jobs()
    test_refused()
    test_refusal_bundle_evidence()
    test_assign()
    test_resident_worker()
    test_slurm_topup_ready()
    test_tilde_root()
    test_restricted_nodes()
    test_adapters_in_relay()
    test_place()
    test_run_lines()
    test_err_tail()
    psp = test_e2e_path(test_e2e())
    test_ws()
    test_mounted()
    test_ws_links()
    test_ws_waits()
    test_patch()
    test_patch("extra.toml")
    test_outputs_used()
    test_env_remote()
    test_env_problem()
    test_copy_isolation()
    test_place_lock()
    test_export_plugin_error()
    test_list()
    test_logs_exact()
    test_parallel_same_target(psp)
    test_stage_limits(psp)
    test_job_fate()
    test_worker_start_authorization()
    test_stall_events()
    test_bundle_since()
    test_deploy_cleanup()
    test_deploy_safety()
    test_site_status_format()
    shutil.rmtree(T)
    shutil.rmtree(STATE_DIR)
    print("all passed")

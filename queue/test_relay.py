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
import hashlib
from types import SimpleNamespace
import json
import os
import shlex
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
from testdata import fixture, sample as SA  # noqa: E402
import proto  # noqa: E402

fixture.use()
STATE_DIR = fixture.tmpdir(prefix="test_relay_state_")
os.environ["TASKQ_STATE"] = STATE_DIR  # local state (queue, jobs, ...) in a temp dir
T = fixture.tmpdir(prefix="relay_")
STORE = os.path.join(T, "root")


def write_bytes(path, data):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_bytes(data)


HROOT = os.path.join(T, "hub_root")  # store (hub) root: store operations run the bundle here
RROOT = os.path.join(T, "remote")  # site-slurm2 root
CONF = os.path.join(T, "config")
shutil.copytree(fixture.CONFIG, CONF, ignore=shutil.ignore_patterns("__pycache__"))
with open(os.path.join(CONF, "machines.py")) as f:
    mt = re.sub(r"^FAKE = .*$", f"FAKE = {fixture.FIX!r}", f.read(), count=1, flags=re.M)
with open(os.path.join(CONF, "machines.py"), "w") as f:
    f.write(mt + f'\nMACHINES["hub"].update(root={HROOT!r}, data={STORE!r})\n'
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
os.environ.update(TASKQ_SSH=FAKE, TUNNEL_URL=f"http://127.0.0.1:{PORT}", TUNNEL_BIND=f"127.0.0.1:{PORT}",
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

assert M.machine("hub")["root"] == HROOT and M.data() == STORE, "the copied config was not used"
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


@contextlib.contextmanager
def paused_as(*names):
    """Machines names count as paused (taskq pause, complete: no regular contact), in direct reads and in a pass's controls."""
    import switches
    reason = lambda n, t=None: "test" if n in names else None  # noqa: E731
    state = lambda self, n: dict(state=proto.PAUSE_STATE[proto.PAUSE_DONE], why="test", t=0.0) if n in names else None  # noqa: E731
    with patched(M, paused=reason, pause_set=reason), patched(switches.Controls, contact=lambda self, n: reason(n), pause=state):
        yield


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
    ready = dict(tasks=[dict(key="a/x/0", state="free", spec=dict(device="gpu")), dict(key="a/x/1", state="claimed")])
    none = dict(tasks=[dict(key="a/x/1", state="claimed")])
    nocpu = f"no staged unclaimed CPU task over there for {cw['id']}"
    assert topup("site-res", dict(jobs=None, taskq=ready)) == ([], "cannot read its workers' jobs", {})
    subs, why, _ = topup("site-res", dict(jobs=[], taskq=ready))
    assert ids(subs) == [g1["id"], g0["id"]] and why == nocpu, (subs, why)
    subs, why, _ = topup("site-res", dict(jobs=[wj(g1, "running")], taskq=ready))
    assert ids(subs) == [g0["id"]] and why == f"{g1['id']} is running; {nocpu}", (subs, why)
    for state in ("stopped", "lost", "done"):
        subs, why, failed = topup("site-res", dict(jobs=[wj(g1, state, rc=0), dict(wj(g0, "running"), name="other")], taskq=ready))
        assert ids(subs) == [g1["id"], g0["id"]] and not subs[0].get("retry") and not failed, (state, subs, why)
    subs, _, _ = topup("site-res", dict(jobs=[wj(g1, "failed", id=2, rc=1), wj(g1, "running", id=4)], taskq=ready))
    assert ids(subs) == [g0["id"]], subs
    import events
    gone = [wj(g1, "failed", rc=1)]
    with patched(events, retries=lambda k, site, now=None, **kwargs: []):
        subs, why, failed = topup("site-res", dict(jobs=gone, taskq=ready))
    assert ids(subs) == [g1["id"], g0["id"]] and subs[0]["retry"] == "its job 3 exited 1; restart 1 of 3" and not failed, (subs, why, failed)
    with patched(events, retries=lambda k, site, now=None, **kwargs: [time.time() - 60] if k == proto.RETRY_WORKER + g1["id"] else []):
        subs, why, failed = topup("site-res", dict(jobs=gone, taskq=ready))
    assert ids(subs) == [g0["id"]] and why.startswith(f"{g1['id']} failed (its job 3 exited 1); started again from") and not failed, (subs, why)
    with patched(events, retries=lambda k, site, now=None, **kwargs: [time.time() - 3 * 86400 + 60] * 3):
        subs, why, failed = topup("site-res", dict(jobs=gone, taskq=ready))
    fid = f"site:site-res:worker:{g1['id']}"
    assert ids(subs) == [g0["id"]] and list(failed) == [fid] and failed[fid]["data"] == dict(worker=g1["id"], start=False, retries=3) \
        and "after 3 automatic restarts" in failed[fid]["msg"] and "taskq jobs log 3 site-res" in failed[fid]["msg"] \
        and f"taskq retry worker site-res/{g1['name']}" in failed[fid]["msg"], failed
    ok("resident executor (site-res): each worker in the machine table is judged by its newest job; start one only when none runs (stopped, lost or done:"
       " nothing to wait for); a failed one is started again after the WORKER_WAITS wait (carrying why), and once those restarts are used up it is"
       " an alert pointing at taskq jobs log and taskq retry worker")
    gpu_none = "; ".join(f"no staged unclaimed task over there for {w['id']}" for w in (g1, g0))
    for jobs in ([], [wj(g1, "done", rc=0)]):
        assert topup("site-res", dict(jobs=jobs, taskq=none)) == ([], f"{gpu_none}; {nocpu}", {})
    ok("resident executor: no worker is started without such a staged task (an idle exit is not a failure), and one starts when work appears")
    cpu = dict(tasks=[dict(key="e/x/0", state="free", spec=dict(device="cpu")), dict(key="a/x/1", state="claimed")])
    subs, why, _ = topup("site-res", dict(jobs=[], taskq=cpu))
    assert ids(subs) == [cw["id"]] and why == gpu_none, (subs, why)
    with patched(events, retries=lambda k, site, now=None, **kwargs: [time.time()] * 3):
        subs, why, _ = topup("site-res", dict(jobs=[wj(cw, "failed", id=5, rc=1)], taskq=dict(tasks=cpu["tasks"] + ready["tasks"][:1])))
    assert ids(subs) == [g1["id"], g0["id"]] and why == f"{cw['id']} failed (its job 5 exited 1), restarts used up", (subs, why)
    ok("resident executor: a CPU worker only looks at pure CPU tasks")


def test_slurm_topup_ready():
    two = dict(enabled=True, tasks=[dict(key="a/x/0", state="free", spec=dict(device="gpu")), dict(key="a/x/1", state="free", spec=dict(device="gpu")), dict(key="a/x/2", state="claimed")])
    probe = lambda out: (lambda name, cmd: (0, out, ""))  # noqa: E731
    q = next(iter(M.machine(NAME)["jobs"]["gpu"]["qos"]))
    keep = M.machine(NAME)["jobs"]["gpu"]["qos"][q][1]
    subs, _, _ = topup(NAME, dict(taskq=two), run=probe(f"QOS|{q}|10|0\n"))
    assert [n for _, _, n, _ in subs] == [10 - keep] and subs[0][3] == "gpu", subs
    subs, why, _ = topup(NAME, dict(taskq=two), run=probe(f"QOS|{q}|10|{10 - keep}\n"))
    assert subs == [] and "full" in why
    subs, why, _ = topup(NAME, dict(taskq=dict(enabled=True, tasks=[])), run=probe(f"QOS|{q}|10|0\n"))
    assert subs == [] and "no GPU tasks in the queue" in why
    subs, why, alerts = topup(NAME, dict(taskq=two), run=lambda n, c: (1, "", "ssh down"))
    assert not subs and why == "cannot read job counts" and f"topup:{NAME}:count-probe" in alerts
    subs, why, alerts = topup(NAME, dict(taskq=two), run=probe("QOS|other|10|0\n"))
    assert not subs and "cannot read the job count" in why and f"topup:{NAME}:count-probe" in alerts
    assert topup(NAME, dict(taskq=two), run=probe(f"QOS|{q}|10|0\n"))[2] == {}
    assert topup(NAME, dict(taskq=dict(tasks=[])), run=probe(""))[2] == {}
    ok("Slurm executor (site-slurm2): with tasks, fill the quota (to build queue time); submit nothing when full, without tasks, or when job counts cannot be read")
    cpu = dict(enabled=True, tasks=[dict(key="e/x/0", state="free", spec=dict(device="cpu"))])
    subs, why, _ = topup(NAME, dict(taskq=cpu), run=probe(f"QOS|{q}|10|0\n"))
    assert subs == [] and "CPU" not in why, (subs, why)
    with mpatch(NAME, jobs=jobs_qos(NAME, gpu=None)):
        subs, why, alerts = topup(NAME, dict(taskq=two), run=probe(""))
        assert not subs and not alerts and why.startswith("submits no worker jobs: no jobs kind has a qos in the machine table"), why
    ok("Slurm executor: pure CPU tasks submit no jobs; a machine whose jobs gpu entry has no qos submits nothing")


def mtask(key, state="claimed", assigned=NAME, nice=5, since=1000.0, order=1, inputs=None, **kw):
    return dict(dict(key=key, state=state, assigned=assigned, nice=nice, order=order, since=since, note="",
                     spec=dict(env="base", plan_id="plan", device="gpu"),
                     skipped_by=[], **({"claim_token": "tok"} if assigned else {})), **kw)


def rtask(key, state, worker=None):
    return dict(key=key, added=900.0, state=state, worker=worker, nice=5, order=1, note="", failures=0, spec=dict(out=f"out/{key}"))


FZ = SA.frozen("D1_x/tr/0")


def record(k, **kw):
    from ws import mounted_copy
    shared = proto.WS_COPIES + "/input-" + hashlib.sha256(k.split("/")[0].encode()).hexdigest()
    if "frozen" not in kw:
        kw["frozen"] = SA.frozen(k)
    kw.setdefault("accepted", "remote_added" in kw)
    kw.setdefault("staged", 10.0)
    kw.setdefault("claim_token", "tok")
    return dict(dict(private=mounted_copy(k), shared=[shared], private_bytes=0), **kw)


def hjob(step, key, state, id=7, started=2000.0, rc=None, ended=None, claim_token="tok"):
    """A hub job (queue/jobs.py dict) of step for key; an ended one ended now unless ended is given."""
    return dict(id=id, name=f"{step}:{key}", step=step, key=key, to=NAME, label=step, cmd="true", cwd="/", pid=None, started=started,
                state=state, rc=dict(done=0, failed=1, stopped=143).get(state) if rc is None else rc,
                ended=None if state in ("running", "lost") else time.time() if ended is None else ended,
                stop=started + 30 if state == "stopped" else None, claim_token=claim_token)


def holding(token="tok", name=NAME):
    return patched(relay.taskq, claim_info=lambda _: dict(token=token, assigned=name))


def topup(name, rs, **kw):
    return relay.topup(name, rs, drains=relay.switches.Controls.read().drains(), **kw)


class LiveControls:
    """The Hub switches as each step of a test finds them: a test sets switches between the steps of one snapshot."""

    def __getattr__(self, name):
        return getattr(relay.switches.Controls.read(), name)


def drained_s(s, drains):
    """s with a switch snapshot holding only these drains {target: row}."""
    return dict(s, controls=relay.switches.Controls([dict(dict(value="on", until=None), **r, name="drain", target=t) for t, r in drains.items()]))


def S0(mt, hub_jobs=()):
    return dict(taskq={Q: dict(enabled=True, tasks=mt)}, jobs={M.hub(): list(hub_jobs)}, ok={M.hub(): True},
                src={n: dict(tasks={}) for n in M.executors()}, controls=LiveControls())


def keymap(*keys, name=NAME, **kw):
    return dict(keys={name: {k: record(k, **dict(dict(accepted=True, remote_added=900.0), **kw)) for k in keys}})


def ops(acts):
    return sorted((a["op"], a["key"]) for a in acts)


def RS(*ts, **kw):
    """Remote state (remote_status result): ts are tasks in the remote queue."""
    return dict(dict(taskq=dict(tasks=list(ts), paused=kw.pop("paused", False)), tasks=kw.pop("tasks", {}), free=500e9,
                     envs_st={}, bundle=None, accepts=list(proto.ADD_FEATURES)), **kw)


def observed(s, name, dry):
    s.setdefault("controls", LiveControls())
    c, st = relay.prepare(s, name, dry), relay.pass_state()
    relay.project_report(s, name, c, st, dry)
    s["blocking"] = relay.pass_blocking(dict(s, st=st), {name: c}, time.time())
    return relay.reconcile(s, name, c, st)


def context(name, c):
    rs = c["rs"]
    if rs is None:
        return c
    rt = relay.remote_rows(rs)
    return dict(dict(acts=[], ws={}, envs=relay.EV.site_states(name, rs), rt=rt, view=relay.site_view(name, rs, c["st"], rt=rt),
                     editing={a["key"] for a in c.get("acts", ())}), **c)


def fixture_site(name, rs, st, mtq, states=None, drains=None):
    s = relay.index_queue(drained_s(S0(mtq.get("tasks", [])), drains or {}))
    c = context(name, dict(rs=rs, st=st, envs=states or {}))
    return relay.site_for(name, c, s, time.time())


def assign(s, ctxs, *args, **kwargs):
    s = relay.index_queue(s)
    s["st"] = ST.load_state("keys")
    ctxs = {n: context(n, c) for n, c in ctxs.items()}
    s.setdefault("blocking", relay.pass_blocking(s, {n: dict(c, observed=time.time(), rt=c.get("rt") or {}) for n, c in ctxs.items()}, time.time()))
    return relay.assign(s, ctxs, *args, dry=True, **kwargs)


def test_machine_free_from_pass():
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
    import summary
    rs = dict(RS(rtask("old/copy", proto.S_BUSY, "site-res-gpu0")), jobs=[dict(name="site-res-gpu0", state="running")])
    with patch.object(HS, "put_site") as put:
        relay.write_status("site-res", rs, keymap(name="site-res"), controls=relay.switches.Controls([]))
    snap = put.call_args.args[1]
    assert "old/copy" not in snap["tasks"] and snap["idle"]["gpu0"] == [], snap["idle"]
    ws = M.workers("site-res")
    assert summary.capacity(snap, ws, True) == (sum(w["slots"] for w in ws), sum(w["slots"] for w in ws if w["name"] != "gpu0"))
    assert summary.capacity(dict(snap, idle=None), ws, True) == (sum(w["slots"] for w in ws), None)
    ok("the machine row's free slots are the pass's own: a busy row the snapshot leaves out (an older copy) still holds its slot")


def test_unmatched_rows():
    import taskstate
    from datetime import datetime
    K = "D1_x/tr/0"
    hub = [mtask(K, claim_token="tok")]

    def word(rs, st):
        with patch.object(HS, "put_site") as put:
            relay.write_status(NAME, rs, st)
        snap = put.call_args.args[1]
        row = taskstate.compute(hub, {NAME: dict(snap, time=time.time())}, datetime.now())[K]
        return row["word"], row["cause"]

    replaced = keymap(K)
    replaced["keys"][NAME][K]["remote_added"] = 800.0
    assert word(RS(rtask(K, "claimed", "123")), replaced) == (taskstate.UNOBSERVED, "unmatched")
    assert word(RS(rtask(K, "claimed", "123")), keymap()) == (taskstate.UNOBSERVED, "unmatched")
    assert word(RS(), keymap(K)) == (taskstate.SENDING, None)
    ok("an executor row of another submission, or with no placement, is unobserved, not still being sent; a complete empty report stays sending")


def test_publication_agrees():
    import taskstate
    from datetime import datetime
    K = "D1_x/tr/0"
    st = keymap(K)
    st["keys"][NAME][K]["claim_token"] = "tok"
    t = mtask(K, "done", claim_token="tok")
    rs = RS(rtask(K, "done"))
    assert ops(fixture.relay_plan(S0([t]), NAME, rs, st)[0]) == [("fetch", K)]
    sites = {NAME: dict(time=time.time(), tasks=relay.site_view(NAME, rs, st))}
    pending = ST.pending_publications([t], [], placements=st, sites=sites)
    row = taskstate.compute([t], sites, datetime.now(), pending=pending)[K]
    assert pending == {K} and (row["word"], row["cause"]) == (taskstate.UNOBSERVED, "publication"), (pending, row)
    gone = {NAME: dict(time=time.time(), tasks={})}
    assert ST.pending_publications([t], [], placements=keymap(), sites=sites) == {K}
    assert not ST.pending_publications([t], [], placements=st, sites=gone)
    confirmed = keymap(K)
    confirmed["keys"][NAME][K].update(claim_token="tok", fetch_status="confirmed")
    cases = (("done", None, None, False, [("fetch", K)], True), ("done", None, "confirmed", False, [("drop", K)], False),
             ("claimed", "w", None, False, [], True), ("busy", None, None, False, [], True),
             ("stopped", "w", None, False, [], True), ("done", None, None, True, [], True))
    for state, worker, receipt, other, plan_ops, waits in cases:
        place = keymap(K)
        place["keys"][NAME][K].update(claim_token="tok", fetch_status=receipt, accepted=True)
        remote = dict(rtask(K, state, worker), added=901.0 if other else 900.0)
        place["keys"][NAME][K]["remote_added"] = 900.0
        if state == "stopped":
            remote["worker_held"] = True
        rs = RS(remote)
        acts = fixture.relay_plan(S0([t]), NAME, rs, place)[0]
        seen = {NAME: dict(time=time.time(), tasks=relay.site_view(NAME, rs, place),
                           unmatched=sorted(k for k in relay.remote_rows(rs) if k not in relay.site_view(NAME, rs, place)))}
        assert (ops(acts), bool(ST.pending_publications([t], [], placements=place, sites=seen))) == (plan_ops, waits), (state, acts)
    unconfirmed = keymap(K)
    unconfirmed["keys"][NAME][K].update(claim_token="tok", accepted=False)
    del unconfirmed["keys"][NAME][K]["remote_added"]
    rs = RS(rtask(K, "done"))
    assert [a.get("verify") for a in fixture.relay_plan(S0([t]), NAME, rs, unconfirmed)[0]] == [True]
    view = relay.site_view(NAME, rs, unconfirmed)
    assert not view and ST.pending_publications([t], [], placements=unconfirmed, sites={NAME: dict(time=time.time(), tasks=view, unmatched=[K])}) == {K}
    ok("the plan and every view judge a Hub-done assignment alike: a done copy still to fetch, one still written or held there,"
       " one not confirmed as this placement and one of another submission all keep the task waiting; a confirmed receipt is reached")


def rlog(done, asked=()):
    return lambda sites, now=None, **kwargs: {k: dict(done=list(done), asked=list(asked)) for k in sites}


def test_plan():
    K = A = "D1_x/tr/0"
    st = keymap(K)

    def probe(remote, worker=None, *, jobs=(), **fields):
        return fixture.relay_plan(S0([mtask(K)], jobs), NAME, RS(dict(rtask(A, remote, worker), **fields)), st)

    for state, worker in (("claimed", "123"), ("free", None)):
        acts, stuck = probe(state, worker)
        assert ops(acts) == [] and not stuck, (state, acts, stuck)
    ok("queued and running over there → no actions")
    for status in ("bad", "stopped", "done"):
        held = dict(rtask(K, status), worker_held=True)
        for hub in ([], [mtask(K)], [mtask(K, "done")], [mtask(K, "stopped")]):
            assert not fixture.relay_plan(S0(hub), NAME, RS(held), st)[0]
        observed = relay.site_view(NAME, RS(held), st)[K]
        assert observed["worker_held"] and observed["state"] == status
        from datetime import datetime
        import taskstate
        assert taskstate.effective_state(observed, datetime.now()) == (proto.S_STOPPING if status == "stopped" else proto.S_UNOBSERVED)
    unreadable = dict(rtask(K, "bad"), control_error=True)
    for hub in ([], [mtask(K)], [mtask(K, "done")], [mtask(K, "stopped")]):
        assert not fixture.relay_plan(S0(hub), NAME, RS(unreadable), st)[0]
    assert relay.site_view(NAME, RS(unreadable), st)[K]["control_error"]
    for remote in (RS(), RS(rtask(K, "done")), RS(rtask(K, "free"))):
        assert not fixture.relay_plan(S0([mtask(K, "bad", control_error=True)]), NAME, remote, st)[0]
    acts, _ = probe("bad", worker_held=False)
    assert ops(acts) == [("drop", K)] and acts[0]["release"]
    acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(rtask(K, "free")), {})
    assert not acts and f"site:{NAME}:orphan:{K}" in stuck, (acts, stuck)
    ok("unreadable controls and held terminal copies stay untouched; missing placement cannot trigger a second stage")
    acts, _ = fixture.relay_plan(S0([mtask(K, nice=-101)]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("rnice", K)] and [a for a in acts if a["op"] == "rnice"][0]["nice"] == -101, acts
    acts, _ = fixture.relay_plan(S0([mtask(K, nice=-101)]), NAME, RS(rtask(A, "done")), st)
    assert "rnice" not in [a["op"] for a in acts], acts
    with (patched(relay, remote_edit_current=lambda *a: True), patched(relay.taskq, claim_info=lambda _: dict(token="tok", assigned=NAME)),
          patch.object(RM, "edit", return_value=RM.Edit("ok")) as request):
        msgs = relay.execute(NAME, [dict(op="rnice", key=K, nice=-101, added=900)], S0([mtask(K)]))
    request.assert_called_once_with(NAME, "set-nice", A, added=900, nice=-101)
    assert "nice -101" in msgs[0], msgs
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
            if op == "restage":
                history = [dict(j, placement=relay.repair(900, 1500)) for j in history]
            acts, stuck = fixture.relay_plan(S0([mtask(K)], history), NAME, remote, st if op != "stage" else {})
            assert ops(acts) == ([(op, K)] if retry else []), (op, history, acts)
            assert set(stuck) == ({err} if alert else set()), (history, stuck)
            if alert:
                msg = stuck[err]["msg"]
                if history[-1]["state"] == "stopped":
                    assert "stopped by hand" in msg, msg
                else:
                    assert "exit 1" in msg and "taskq jobs log 7;" in msg and f"taskq retry {K} " in msg, msg
        ok(f"{op}: wait, retry after loss or failure, alert after three failures or manual stop")
    for jobs, state in (([sj("failed", started=1300) for _ in range(3)], st),
                        ([sj("failed") for _ in range(3)], dict(st, site_code={NAME: dict(bundle="b2", since=2001)}))):
        acts, stuck = fixture.relay_plan(S0([mtask(K)], jobs), NAME, RS(dict(rtask(K, "input"), input_since=1500)), state)
        assert ops(acts) == [("restage", K)] and not stuck, (acts, stuck)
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
        assert ops(acts) == ([("fetch", K)] if fetch else []), (worker, fields, acts)
    ok("done marker exists and the worker still claims it (the command is still writing results) → wait without a fetch")
    ok("done marker with an expired claim (worker died without releasing) → fetch as usual; old heartbeat but the log is still being written → still claimed")
    state = dict(keys={NAME: {K: dict(claim_token="current", staged=1000, accepted=True, remote_added=900.0, frozen=FZ)}})
    for fetch, moves, error in [
        (None, "fetch", False),
        ("done", "fetch", False),
        ("running", "", False),
        ("failed", "", True),
    ]:
        jobs = [dict(fj(fetch), claim_token="current")] if fetch else []
        if fetch == "failed":
            jobs *= len(proto.XFER_WAITS) + 1
        done = mtask(K, "done", claim_token="current")
        acts, stuck = fixture.relay_plan(S0([done], jobs), NAME, RS(rtask(A, "done")), state)
        assert ops(acts) == [(op, K) for op in moves.split()], (fetch, acts)
        assert set(stuck) == ({f"relayfetch:{K}"} if error else set()), stuck
    assert not fixture.relay_plan(S0([mtask(K, "done", claim_token=None)]), NAME, RS(rtask(A, "done")), st)[0]
    assert not fixture.relay_plan(S0([done]), NAME, RS(rtask(A, "claimed")), state)[0]
    assert not fixture.relay_plan(S0([dict(done, assigned="other")]), NAME, RS(rtask(A, "done")), state)[0]
    ok("active, failed, or unverifiable fetches protect local and remote results")

    t = mtask(K, "done", claim_token="current", spec=dict(ws="/fixture/workspace"))
    failed_fetch = hjob("relay_fetch", K, "failed", ended=time.time() - proto.XFER_WAITS[0] - 5)
    failed_fetch["claim_token"] = "current"
    acts, _ = fixture.relay_plan(S0([t], [failed_fetch]), NAME, RS(), state)
    assert ops(acts) == [("fetch", K)], acts
    failed_fetch["ended"] = time.time()
    with patched(proto, XFER_WAITS=(60, 60)):
        acts, _ = fixture.relay_plan(S0([t], [failed_fetch]), NAME, RS(), state)
    assert ops(acts) == [], acts
    ok("a done workspace's failed fetch can replay its receipt only after the normal retry delay")
    from contextlib import nullcontext
    local = ST.record(K, dict(claim_token="current", staged=10, accepted=True, remote_added=900.0, frozen=FZ)).spec()
    receipt = dict(keys={NAME: {K: dict(claim_token="current", staged=10, accepted=True, remote_added=900.0, frozen=FZ)}})
    consume = iter(({}, {"files": 1, "links": 0, "deleted": []}, {"files": 1, "links": 0, "deleted": [],
                    "receipt": proto.result_receipt("current", NAME, local, [], [], [], success="a"*64)}))
    with (patched(RT.ST, load_state=lambda *fields, **kw: receipt, update_state=lambda fn, *fields, **kw: fn(receipt)),
          patched(RT.taskq, claim_info=lambda _: dict(token="current", assigned=NAME), Lock=nullcontext),
          patched(RT, pipeline_mounts=lambda _: dict(mounts=[])),
          patched(RT.RM, op=lambda *a, **kw: dict(success="a"*64, items=[], links=[], mounted_dirs=[]),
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

    orphan_spec = local
    orphan = dict(keys={NAME: {K: dict(claim_token="old", staged=10, accepted=True, remote_added=900.0, frozen=FZ)}})
    identifier = ST.placement_id(NAME, K, orphan["keys"][NAME][K])
    assert identifier == hashlib.sha256(json.dumps([NAME, K, "old", 10, 900.0, ST.record(K, orphan["keys"][NAME][K]).definition],
                                                   separators=(",", ":")).encode()).hexdigest()
    assert ST.placement_id(NAME, K, dict(staged=10)) is None
    proof = proto.result_receipt(identifier, NAME, orphan_spec, [], [], [], success="a"*64)
    calls = []

    def orphan_store(op, *args, **kw):
        calls.append(op)
        assert op == "publish"
        return dict(files=1, links=0, deleted=[], receipt=proof if len(calls) > 1 else "wrong")

    with (patched(RT.ST, load_state=lambda *fields, **kw: orphan, update_state=lambda fn, *fields, **kw: fn(orphan)),
          patched(RT.taskq, claim_info=lambda _: None, Lock=nullcontext), patched(RT, pipeline_mounts=lambda _: dict(mounts=[]),
          target_lock=lambda *a, **kw: nullcontext(True)),
          patched(RT.RM, op=lambda *a, **kw: dict(success="a"*64, items=[], links=[], mounted_dirs=[]), store_op=orphan_store)):
        with raises(RT.RelayError):
            RT.fetch(NAME, K, placement=identifier, say=lambda _: None)
        assert orphan["keys"][NAME][K]["orphan_receipt"] == dict(placement=identifier, proof=None)
        RT.fetch(NAME, K, placement=identifier, say=lambda _: None)
        assert orphan["keys"][NAME][K]["orphan_receipt"] == dict(placement=identifier, proof=proof)
        assert calls == ["publish", "publish"], calls
    ok("an orphan needs the exact Store receipt and never schedules another copy")
    recovery = dict(keys={NAME: {K: dict(orphan["keys"][NAME][K], orphan_receipt=None)}})
    recovery["keys"][NAME][K].pop("orphan_receipt")
    sync = "stopped-900.0"
    returned = proto.result_receipt(identifier, NAME, orphan_spec, [], [], [], partial=sync)
    published = []
    for added, want in ((20.0, None), (5.0, sync)):
        with (patched(RT.ST, load_state=lambda *fields, **kw: recovery, update_state=lambda fn, *fields, **kw: fn(recovery)),
              patched(RT.taskq, claim_info=lambda _: None, Lock=nullcontext, find_task=lambda _: dict(key=K, added=added, state="stopped"),
                      ST=lambda: SimpleNamespace(db=None)),
              patched(RT, pipeline_mounts=lambda _: dict(mounts=[]), target_lock=lambda *a, **kw: nullcontext(True)),
              patched(RT.RM, op=lambda *a, **kw: dict(items=[], links=[], mounted_dirs=[]),
                      store_op=lambda op, data, **kw: (published.append(data["partial"]), dict(files=0, links=0, deleted=[], receipt=returned))[1])):
            if want is None:
                with raises(RT.RelayError):
                    RT.fetch(NAME, K, placement=identifier, partial=sync, say=lambda _: None)
            else:
                RT.fetch(NAME, K, placement=identifier, partial=sync, say=lambda _: None)
        assert recovery["keys"][NAME][K].get("synced_failure") == want and "orphan_receipt" not in recovery["keys"][NAME][K], recovery
    assert published == [sync], published
    ok("a pause's recovery of a copy whose claim is gone returns its progress under its own placement only for the submission placed"
       " there (a later submission under the same key refuses it before anything is published), and records no completion receipt")

    import events
    quiet = dict(retry_log=rlog([]), failures=lambda site, since: {})
    with patched(relay.events, **quiet):
        full = dict(time="2026-11-27 08:00:00", occurred=1795766400.0, job="w1", lines=["ValueError: x"])
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(dict(rtask(A, "failed"), fail_tail=full)), st)
        al = stuck.get(f"site:{NAME}:fail:{K}") or {}
        assert ops(acts) == [("failtail", K)] and al["data"]["cls"] == "error" and f"taskq retry {K}" in al["msg"] \
            and f"taskq move {K} --to" in al["msg"], (acts, stuck)
        for broken in ({}, dict(full, job=None), dict(full, job=" "), dict(full, job=7), dict(full, occurred=None),
                       dict(full, occurred="1795766400"), dict(full, occurred=True)):
            acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(dict(rtask(A, "failed"), fail_tail=broken)), st)
            al = stuck.get(f"site:{NAME}:fail:{K}") or {}
            assert ops(acts) == [] and f"taskq retry {K}" not in al["msg"] and "by hand" in al["msg"], (broken, acts, stuck)
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(rtask(A, "bad")), st)
        assert ops(acts) == [("drop", K)] and acts[0]["release"] and not stuck, (acts, stuck)
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(rtask(A, "claimed", "123"), paused=True), st)
        assert not [i for i in stuck if i.startswith(f"site:{NAME}:fail")], stuck
    ok("a failure record without a job or an exact time is only reported: not copied, not retried, no taskq retry suggested")
    ok("remote FAIL of a class not in RETRY_CLASSES (error here): keep the claim and alert site:<name>:fail:<key> at once (taskq retry, taskq move);"
       " bad (its queue cannot read the spec): hand back without a failure and drop; a queue refusing claims raises no failure alert")

    nf = lambda acts: [o for o in ops(acts) if o[0] != "failtail"]  # noqa: E731

    oom = ("Traceback", "RuntimeError: CUDA out of memory")

    base = time.time()

    def failed_at(ago, lines=oom, key=A, **tail):
        when = time.strftime("%F %T", time.localtime(base - ago))
        return dict(rtask(key, "failed"), fail_tail=dict(dict(time=when, occurred=base - ago, job="w1", lines=list(lines)), **tail))
    first = proto.RETRY_WAITS[0]
    mounted = keymap(K)
    rec = mounted["keys"][NAME][K]
    rec.update(frozen=SA.frozen(K, mounted=dict(virtual=False, mounts=[dict(mode="rw", target="/rw", source="/data/rw")])), claim_token="leased")
    hub = mtask(K, claim_token="leased")
    remote = failed_at(first + 60)
    with patched(relay.events, **quiet):
        acts, _ = fixture.relay_plan(S0([hub]), NAME, RS(remote), mounted)
        assert nf(acts) == [("fetch", K)], acts
        sync = acts[-1]["partial"]
        job = dict(fj("running"), placement=sync, claim_token="leased")
        acts, _ = fixture.relay_plan(S0([hub], [job]), NAME, RS(remote), mounted)
        assert nf(acts) == [], acts
        rec["synced_failure"] = sync
        acts, _ = fixture.relay_plan(S0([hub]), NAME, RS(remote), mounted)
        assert nf(acts) == [("forget", K)], acts
        acts, _ = fixture.relay_plan(S0([hub], [dict(job, state="done")]), NAME, RS(rtask(K, "done")), mounted)
        assert nf(acts) == [("fetch", K)] and not acts[-1].get("partial"), acts
        acts, _ = fixture.relay_plan(S0([dict(hub, state="stopped")]), NAME, RS(rtask(K, "stopped")), mounted)
        assert not nf(acts), acts  # no stop reference, no partial receipt
        stopped = proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD)
        held = dict(rtask(K, "stopped"), stopped=stopped)
        acts, _ = fixture.relay_plan(S0([hub]), NAME, RS(held), mounted)
        assert nf(acts) == [("fetch", K)] and acts[-1]["partial"] == "return-" + stopped, acts
        rec["synced_failure"] = acts[-1]["partial"]
        acts, _ = fixture.relay_plan(S0([hub]), NAME, RS(held), mounted)
        assert nf(acts) == [("drop", K)] and acts[-1]["held_stop"] == stopped and acts[-1]["release"], acts
    ok("failed or stopped mounted tasks sync before release or retry; a partial receipt never completes a step")
    rec.pop("synced_failure", None)
    with patched(relay.events, **quiet):
        for broken in (dict(job=None), dict(job=" "), dict(occurred=None)):
            acts, stuck = fixture.relay_plan(S0([hub]), NAME, RS(failed_at(first + 60, **broken)), mounted)
            assert not nf(acts) and stuck, (broken, acts)
    ok("an incomplete failure retains progress and blocks publication until reconciled")
    with patched(relay.events, **quiet):
        for task, retry, error in (
            (failed_at(first + 60), ("(oom)", "retry 1 of 3"), None),
            (failed_at(first - 60), (), None),
            (failed_at(first + 60, ("Traceback", "FileNotFoundError: x")), (), "missing"),
            (failed_at(first + 60, (), why="killed by SIGTERM (exit code 143)"), ("(killed)",), None),
        ):
            acts, stuck = probe("failed", fail_tail=task["fail_tail"])
            assert nf(acts) == ([("forget", K)] if retry else []), (task, acts)
            assert (stuck[f"site:{NAME}:fail:{K}"]["data"]["cls"] == error if error else not stuck), stuck
            assert all(msg in acts[-1]["why"] for msg in retry), acts
    with patched(relay.events, retry_log=rlog([time.time() - 600]), failures=lambda site, since: {}):
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(failed_at(10 * 3600)), st)
    assert nf(acts) == [] and not stuck, (acts, stuck)
    t3 = [time.time() - 9 * 3600, time.time() - 6 * 3600, time.time() - 3 * 3600]
    with patched(relay.events, retry_log=rlog(t3), failures=lambda site, since: {}):
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(failed_at(first + 60)), st)
    al = stuck.get(f"site:{NAME}:fail:{K}") or {}
    assert nf(acts) == [] and "after 3 automatic retries" in al.get("msg", "") and al["data"]["cls"] == "oom" \
        and f"taskq retry {K}" in al["msg"], (acts, stuck)
    sent, logged, dropped = [], [], []
    fg = [dict(op="forget", key=K, why="w", added=900, failure=failed_at(first + 60)["fail_tail"])]

    def edit(n, cmd, key, **kw):
        sent.append((cmd, key, kw))
        return RM.Edit("ok")

    with patched(relay.RM, edit=edit), patched(events, add=lambda *a, **kw: logged.append(kw)), \
            patched(relay, remote_edit_current=lambda *a: True), patched(relay.taskq, clear_mark=lambda *a: dropped.append(a)):
        msgs = relay.execute(NAME, fg, S0([mtask(fg[0]["key"], assigned=None, added=900)]))
    assert sent == [("forget", A, dict(added=900, failure=fg[0]["failure"]))] \
        and [(kw["kind"], kw["key"], kw["site"]) for kw in logged] == [(proto.EV_RETRY, K, NAME)] \
        and dropped == [("failtail", K)], (sent, logged, dropped, msgs)
    ok("remote FAIL of a class in RETRY_CLASSES (oom; killed, also from the reason): after each RETRY_WAITS wait from the failure or the last"
       " retry, forget there, drop the hub's copy of the failure record and log a retry event; before the wait nothing; missing: alert at once;"
       " after the last retry an alert naming the class and taskq retry")

    K9 = A9 = "D1_x/tr/9"
    st9 = keymap(K9)

    err = ("Traceback", "ValueError: bad value")

    added9 = time.time() - 7200

    def plan9(ago, lines, job="w1", added=added9):
        return fixture.relay_plan(S0([mtask(K9, added=added)]), NAME, RS(failed_at(ago, lines, A9, job=job)), st9)

    def named(ago, lines, job="w1"):
        tail = failed_at(ago, lines, A9, job=job)["fail_tail"]
        return {f: dict(tail, machine=NAME).get(f) for f in proto.RETRY_FAILURE}

    def clear(site, failure, added=added9, t=None):
        events.add("taskq", f"taskq retry {K9}", kind=proto.EV_RETRY_CLEAR, key=K9, site=site, t=t,
                   data=None if failure is None else dict(added=added, failure=failure))
    acts, stuck = plan9(600, oom)
    assert ops(acts) == [("failtail", K9)] and not stuck, (acts, stuck)
    clear("site-res", named(600, oom))
    clear(None, None)
    clear(None, named(600, oom), added=added9 - 60, t=added9 - 30)
    clear(None, named(600, oom), added=added9 - 60)
    acts, stuck = plan9(600, oom)
    assert ops(acts) == [("failtail", K9)] and not stuck, (acts, stuck)
    clear(None, named(600, oom))
    acts, stuck = plan9(600, oom)
    fg = [a for a in acts if a["op"] == "forget"]
    assert ops(acts) == [("forget", K9)] and fg[0]["asked"] and fg[0]["why"] == "taskq retry" and not stuck, (acts, stuck)
    acts, stuck = plan9(60, err, job="w2")
    assert ops(acts) == [("failtail", K9)] and f"site:{NAME}:fail:{K9}" in stuck, (acts, stuck)
    clear(NAME, named(60, err, job="w2"))
    acts, stuck = plan9(60, err, job="w2")
    assert ops(acts) == [("forget", K9)] and not stuck, (acts, stuck)
    sent = []
    fg[0]["added"] = 900
    with patched(relay.RM, edit=edit), patched(relay, remote_edit_current=lambda *a: True):
        msgs = relay.execute(NAME, fg, S0([mtask(fg[0]["key"], assigned=None, added=900)]))
        assert sent == [("forget", A9, dict(added=900, failure=fg[0]["failure"]))] and "(taskq retry)" in msgs[0] \
            and events.retries(K9, NAME) == [], (sent, msgs, events.retries(K9, NAME))
        relay.execute(NAME, [dict(fg[0], asked=False, why="w")], S0([mtask(K9, assigned=None, added=900)]))
    assert len(events.retries(K9, NAME)) == 1, events.retries(K9, NAME)
    ok("taskq retry clears only the failure it named, of the submission it named (EV_RETRY_CLEAR naming no executor or this one):"
       " the next pass forgets it there at once, inside the retry wait and for an error-class failure, without copying the failure"
       " record again; a retry for another executor, one naming no failure, one of an earlier submission of the key or one naming an"
       " earlier failure changes nothing, whatever the clocks say; that forget is not counted as an automatic retry")

    why = "RuntimeError: CUDA out of memory"
    tail = dict(time="2026-11-27 08:00:00", occurred=1795766400.0, job="w9", log="x.log", machine=None,
                lines=["step 1", why, "2026-11-27 08:00:00 " + proto.LOG_ENDED_FMT % (1, "after 3 s")])
    rf = dict(rtask(A, "failed"), fail_tail=tail)
    with patched(relay.events, **quiet):
        acts, _ = fixture.relay_plan(S0([mtask(K)]), NAME, RS(rf), st)
        ft = [a for a in acts if a["op"] == "failtail"]
        assert ops(acts) == [("failtail", K), ("forget", K)] and ft[0]["tail"]["machine"] == NAME and ft[0]["tail"]["lines"] == tail["lines"], acts
        acts, _ = fixture.relay_plan(S0([dict(mtask(K), fail_tail=dict(tail, machine=NAME))]), NAME, RS(rf), st)
        assert "failtail" not in [a["op"] for a in acts], acts
    with patched(relay.events, retry_log=rlog([time.time() - 3600 * 9] * 3), failures=lambda site, since: {}):
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(rf), st)
    al = stuck[f"site:{NAME}:fail:{K}"]
    assert ops(acts) == [("failtail", K)] and why in al["msg"] and f"taskq show {K}" in al["msg"] and al["data"]["why"] == why, (acts, al)
    import plain
    assert f"({why})" in plain.problem(f"site:{NAME}:fail:{K}", al), plain.problem(f"site:{NAME}:fail:{K}", al)
    wrote, logged = [], []
    with patched(relay, remote_edit_current=lambda *a: True), patched(relay.taskq, write_fail_tail=lambda k, r: wrote.append((k, r)) or True), \
            patched(events, add=lambda *a, **kw: logged.append((a, kw))):
        relay.execute(NAME, ft, S0([]))
    assert wrote == [(K, ft[0]["tail"])] and [kw["kind"] for _, kw in logged] == [proto.EV_FAILED] and logged[0][1]["data"] == dict(why=why, cls="oom", group=K, job="w9", occurred=1795766400.0) \
        and logged[0][0][1].endswith(why), (wrote, logged)
    logged = []
    with patched(relay, remote_edit_current=lambda *a: True), patched(relay.taskq, write_fail_tail=lambda k, r: False), \
            patched(events, add=lambda *a, **kw: logged.append((a, kw))):
        msgs = relay.execute(NAME, ft, S0([]))
    assert not logged and any("could not record" in m for m in msgs), (logged, msgs)
    txt = relay.taskq.queue_text(dict(enabled=True, tasks=[dict(rf, spec=None, nice=0, failures=1)]))
    assert f"; last failure: {why}" in txt, txt
    ok("a failure over there: its record (the end of its log) is copied into the hub queue once (failtail) and logged as a failure event when"
       " the copy is written; named in the alert and site status")

    put, pushed = [], []
    err = dict(rf, fail_tail=dict(tail, occurred=time.time() - 60, lines=["step 1", "ValueError: bad input"]))
    e2 = {"x/1": dict(cls="error", group="x/1"), "x/2": dict(cls="error")}
    many = dict(retry_log=rlog([]), failures=lambda site, since: e2, drain_reset=lambda site, since: since)
    with patched(relay.events, **many), patched(relay.switches, get=lambda *a, **kw: None):
        acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(err), st)
    dr = [a for a in acts if a["op"] == "drain"]
    assert dr and dr[0]["key"] == NAME and dr[0]["why"].startswith("3 different tasks failed here") and K in dr[0]["why"] \
        and f"site:{NAME}:drained" in stuck, (acts, stuck)
    for fs, r, what in (({"x/1": dict(cls="error")}, err, "fewer"), (e2, rf, "this one oom"),
                        ({"x/1": dict(cls="stall"), "x/2": dict(cls="error")}, err, "one stalled"),
                        ({"x/1": dict(cls="error", group="/ws/a"), "x/2": dict(cls="error", group="/ws/a")}, err, "one workspace"),
                        ({"x/1": dict(cls="error", group="exp:e1"), "x/2": dict(cls="error", group="exp:e1")}, err, "same historical group")):
        with patched(relay.events, retry_log=rlog([]), failures=lambda site, since: fs), patched(relay.switches, get=lambda *a, **kw: None):
            acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(r), st)
        assert "drain" not in [a["op"] for a in acts] and f"site:{NAME}:drained" not in stuck, (what, acts, stuck)
    assert relay.fail_group(dict(key="data/w/a@2")) == relay.fail_group(dict(key="data/w/a@1")) == "/data/w/a"
    assert relay.fail_group(dict(key="r/x", exp="e1")) == "r/x"
    assert proto.fail_class(dict(lines=["epoch 3", f"{proto.STALL_LINE} 2026-12-01 01:11:50: log and output dir unchanged for 30 minutes", "Terminated"],
                                 why="stalled")) == "stall" and "stall" in proto.DRAIN_SKIP and "oom" in proto.DRAIN_SKIP
    t0, sx = time.time(), "site-failures"
    events.add("relay", "a failed", kind=proto.EV_FAILED, key="a", site=sx, data=dict(cls="error", group="g1", occurred=t0 - 300), t=t0 - 300)
    events.add("relay", "a failed", kind=proto.EV_FAILED, key="a", site=sx, data=dict(cls="oom", group="g1", occurred=t0 - 200), t=t0 - 200)
    events.add("relay", "b failed", kind=proto.EV_FAILED, key="b", site="other", data=dict(cls="error", occurred=t0 - 200), t=t0 - 200)
    events.add("relay", "c failed", kind=proto.EV_FAILED, key="c", site=sx, data=dict(cls="error"), t=t0 - 200)
    assert events.failures(sx, t0 - 3600) == {"a": dict(cls="oom", group="g1", occurred=t0 - 200)}, events.failures(sx, t0 - 3600)
    events.add("switch", f"drain {sx}", site=sx, data=dict(name="drain", target=sx), t=t0 - 100)
    assert events.failures(sx, t0 - 3600) == {}, events.failures(sx, t0 - 3600)
    events.add("relay", "old event discovered now", kind=proto.EV_FAILED, key="old", site=sx,
               data=dict(cls="error", occurred=t0 - 500), t=t0)
    events.add("relay", "new actual event", kind=proto.EV_FAILED, key="fresh", site=sx,
               data=dict(cls="error", occurred=t0 - 10), t=t0)
    events.add("relay", "legacy event without verified occurrence", kind=proto.EV_FAILED, key="unknown", site=sx,
               data=dict(cls="error", occurred=None), t=t0)
    assert set(events.failures(sx, t0 - 3600)) == {"fresh"}, events.failures(sx, t0 - 3600)
    with patched(relay.events, failures=lambda site, since: e2, drain_reset=lambda site, since: t0 - 100):
        assert not relay.auto_drain(sx, t0, {"late": dict(cls="error", occurred=t0 - 500)})
        assert relay.auto_drain(sx, t0, {"fresh": dict(cls="error", occurred=t0 - 10)})
    ok("late-discovered failures cannot drain a site after their actual window or after a reset")
    for by, shown in ((proto.DRAIN_BY, True), ("someone", False)):
        with patched(relay.events, **many), patched(relay.switches.Controls, get=lambda self, name, target="": dict(by=by, why="w") if name == "drain" else None):
            acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, RS(rf), st)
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
       " stall and oom failures (DRAIN_SKIP) do not count, and failures of one pipeline count once")

    added = []
    with holding():
        msgs = relay.execute(NAME, [dict(op="restage", key=K, idle=(900, 1555))], S0([mtask(K)]), run_add=lambda *a, **kw: added.append(a) or 77)
    step, k_, cmd, to, label = added[0]
    assert (step, k_, to) == ("relay_stage", K, NAME) and "relay.py stage" in cmd and "--repair 900.0 1555.0" in cmd and "--nice" not in cmd \
        and "restage" in label and "restage" in msgs[0] and f"{M.hub()} job 77" in msgs[0], (added, msgs)
    ok("remote side reports missing inputs → start a restage as a hub job (stage --repair: only missing ones, clear the marker); restaging → wait; "
       "failure → start again, alert after 3; jobs from before the marker do not count")

    def busy(*a, **kw):
        raise relay.jobs.Busy("running")
    st_ = {}
    with holding():
        msgs = relay.execute(NAME, [dict(op="fetch", key=K)], S0([mtask(K)]), run_add=busy, stuck=st_)
    assert not st_ and "it was running already" in msgs[0], (st_, msgs)
    ok("a hub job of that step and key already running → said so, no alert")

    def fail_add(*a, **k):
        raise RuntimeError("adding a hub task FAIL: git fetch failed")
    st_ = {}
    with holding():
        msgs = relay.execute(NAME, [dict(op="restage", key=K, idle=(900, 1555)), dict(op="fetch", key=K)], S0([mtask(K)]), run_add=fail_add, stuck=st_)
    assert set(st_) == {f"relayadd:{NAME}:relay_stage:{K}", f"relayadd:{NAME}:relay_fetch:{K}"} and len(msgs) == 2 and all("failed" in m for m in msgs), (st_, msgs)
    import plain
    assert "Could not queue" in plain.problem(next(iter(st_)), dict(msg=st_[next(iter(st_))]["msg"], data=st_[next(iter(st_))]["data"])), st_
    ok("failing to queue staging or fetch on the hub → alert relayadd (retried next pass) and keep running later actions")

    for hub, remote, expected in [
        (mtask(K, "stopped"), rtask(A, "claimed", "123"), ["rstop"]),
        (mtask(K, "stopped"), dict(rtask(A, "stopped", "123"), worker_held=True), []),
        (mtask(K, "stopped"), rtask(A, "stopped"), ["release"]),
        (mtask(K, "stopped", None), rtask(A, "stopped"), []),
        (mtask(K), rtask(A, "stopped"), ["rresume"]),
        (mtask(K, "free", None), rtask(A, "free"), ["rstop"]),
        (mtask(K, "done", None), rtask(A, "stopped"), ["drop"]),
        (mtask(K, "free", None), rtask(A, "stopped"), ["drop"]),
    ]:
        acts, stuck = fixture.relay_plan(S0([hub]), NAME, RS(remote), st)
        assert ops(acts) == [(op, K) for op in expected] and not stuck, (hub, remote, acts, stuck)
    ok("stop and resume reconcile claimed, unassigned, running and already stopped tasks")
    for state in (None, "running", "done", "failed", "stopped", "lost"):
        acts, stuck = fixture.relay_plan(S0([mtask(K, "stopped")], [sj(state)] if state else []), NAME, RS(), {})
        assert ops(acts) == ([] if state == "running" else [("release", K)]) and not stuck, (state, acts, stuck)
    acts, _ = fixture.relay_plan(S0([mtask(K, "stopped")], [sj("running")]), NAME, RS(rtask(A, "free")), st)
    assert ops(acts) == [("rstop", K)], acts
    ok("a stopped staging claim survives until staging ends and any remote copy is stopped")

    unconfirmed = dict(keys={NAME: {K: dict(record(K), staged=1002, accepted=False, claim_token="same")}})
    for state in ("free", "claimed", "done", "stopped"):
        acts, stuck = fixture.relay_plan(S0([mtask(K, claim_token="same")]), NAME, RS(rtask(K, state)), unconfirmed)
        assert ops(acts) == [("stage", K)] and acts[0]["verify"] and not stuck, (state, acts, stuck)
    unconfirmed["keys"][NAME][K].update(accepted=True, remote_added=899.0)
    for state in ("free", "done", "stopped"):
        rs = RS(rtask(K, state))
        snap = S0([mtask(K, claim_token="same")])
        acts, stuck = fixture.relay_plan(snap, NAME, rs, unconfirmed)
        assert not acts and stuck and not relay.site_view(NAME, rs, unconfirmed)
        if state == "free":
            assert relay.unsafe_worker_targets(snap, NAME, rs, unconfirmed) == [K]
    ok("lost admission gets verification only; replacement submissions never inherit a placement")

    stopped = S0([mtask(K, "stopped", claim_token="cancelled")])
    pending = dict(keys={NAME: {K: record(K, claim_token="cancelled", staged=1002)}})
    rec = pending["keys"][NAME][K]
    rec["inventory"] = "c"*64
    rec["proof"] = "b"*64
    retired, _ = fixture.relay_plan(S0([]), NAME, RS(), pending)
    assert ops(retired) == [("abandon", K)]
    active, _ = fixture.relay_plan(S0([], [dict(sj("running"), claim_token="cancelled")]), NAME, RS(), pending)
    assert not active
    acts, _ = fixture.relay_plan(stopped, NAME, RS(), pending)
    assert ops(acts) == [("abandon", K)] and acts[0]["release"], acts
    with patched(ST, update_state=lambda fn, *args, **kw: fn(pending), load_state=lambda *args, **kw: pending), patch.object(RM, "op", side_effect=lambda _, op, data: op == "drop" or {}) as rpc:
        # Even a done task must keep exclusive ownership of output paths until its store fetch retires the record.
        assert not ST.droppable(ST.keys_of(pending, NAME), "other", [rec["private"]])
        with raises(RT.RelayError):
            ST.droppable(ST.keys_of(pending, NAME), "other", [rec["private"] + "/child"])
        with raises(RT.RelayError):
            RT.abandon(NAME, K, relay.Placement("old", 1002))
        with raises(RT.RelayError):
            RT.abandon(NAME, K, relay.Placement("cancelled", 1001))
        assert K in ST.keys_of(pending, NAME)
        RT.abandon(NAME, K, relay.Placement("cancelled", 1002))
        rpc.assert_called_with(NAME, "drop", dict(key=K, proof=rec["proof"], request=proto.delivery_proof(NAME, K, "cancelled", rec["inventory"])))
        assert not ST.keys_of(pending, NAME) and rec["shared"][0] in ST.cold_of(pending, NAME)
    ok("only the cancelled unqueued generation is retired; tracked outputs stay protected until then")

    acts, _ = fixture.relay_plan(S0([mtask(K, "free", assigned=None)]), NAME, RS(rtask(A, "stopped"), tasks={A: dict(final=False, runs=[dict(epochs_done=1)])}), st)
    assert ops(acts) == [], acts
    acts, stuck = fixture.relay_plan(S0([]), NAME, RS(rtask("D999_zz/tr/0", "free")), {})
    assert ops(acts) == [] and list(stuck) == [f"site:{NAME}:orphan:D999_zz/tr/0"], (acts, stuck)
    for mt in ([mtask(K, "claimed", "other")], [mtask(K, "free", assigned=None)]):
        acts, stuck = fixture.relay_plan(S0(mt), NAME, RS(rtask(A, "claimed", "123")), st)
        assert ops(acts) == [("rstop", K)] and not stuck, (acts, stuck)
    acts, stuck = fixture.relay_plan(S0([]), NAME, RS(rtask(A, "claimed", "123")), st)
    assert ops(acts) == [] and list(stuck) == [f"site:{NAME}:orphan:{K}"], stuck
    ok("present over there but not assigned to it: do not let it run; drop when the hub queue is done, or resumed unassigned while the"
       " remote side has no progress; a running copy of an earlier claim stops; unmapped ones, or running ones the hub queue no longer"
       " has, alert site:<name>:orphan")

    for state in ("free", "stopped"):
        acts, stuck = fixture.relay_plan(S0([mtask(K, "claimed", "other")]), NAME, RS(rtask(A, state)), st)
        assert ops(acts) == [("drop", K)] and not acts[0].get("gone") and not stuck, (state, acts)
    acts, _ = fixture.relay_plan(S0([mtask(K, "claimed", "other")]), NAME, RS(), st)
    assert ops(acts) == [], acts
    dst = dict(keys={NAME: {K: dict(st["keys"][NAME][K], dropped=1.0)}})
    for mt in ([mtask(K, "claimed", "other")], [mtask(K, "done", "other")], []):
        acts, _ = fixture.relay_plan(S0(mt), NAME, RS(), dst)
        assert ops(acts) == [("drop", K)] and acts[0].get("gone"), (mt, acts)
    ok("reassigned to another executor in the hub queue (stopped over there too) → drop the remote task and results; remote task dropped but paths left (dropped) → remove only the paths")

    sst = dict(keys={NAME: {K: dict(st["keys"][NAME][K], claim_token="prior", staged=1500.0)}})
    placed_id = ST.placement_id(NAME, K, sst["keys"][NAME][K])
    for mt in ([mtask(K, "claimed", "other", claim_token=None)], [mtask(K, "free", assigned=None)], [mtask(K, "stopped", assigned=None)], []):
        for jobs, expected in [
            ([], [("fetch", K)]),
            ([dict(fj("running", id=9, claim_token=None), placement=placed_id)], []),
            ([fj("done", id=9, claim_token=None, started=10.0)], [("fetch", K)]),  # a fetch from before this staging is not this run's
            ([fj("done", id=9, claim_token=None)], [("fetch", K)]),  # unbound history is not proof
            ([dict(fj("done", id=9, claim_token=None), placement="older")], [("fetch", K)]),
            ([dict(fj("done", id=9, claim_token=None), placement=placed_id, to=None)], [("fetch", K)]),
            ([dict(fj("done", id=9, claim_token=None), placement=placed_id)], [("fetch", K)]),
        ]:
            acts, stuck = fixture.relay_plan(S0(mt, jobs), NAME, RS(rtask(A, "done")), sst)
            assert ops(acts) == expected and not stuck, (mt, jobs, acts, stuck)
        acts, stuck = fixture.relay_plan(S0(mt, [dict(fj("failed", id=i, claim_token=None), placement=placed_id) for i in (7, 8, 9)]), NAME, RS(rtask(A, "done")), sst)
        assert ops(acts) == [] and list(stuck) == [f"relayfetch:{K}"] and "its results stay on" in stuck[f"relayfetch:{K}"]["msg"], (mt, acts, stuck)
        acts, stuck = fixture.relay_plan(S0(mt), NAME, RS(dict(rtask(A, "done", "123"), beat=time.time())), sst)
        assert ops(acts) == [] and not stuck, (mt, acts, stuck)
    acts, stuck = fixture.relay_plan(S0([mtask(K, "done", "other", claim_token=None)]), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("fetch", K)] and not stuck, (acts, stuck)
    acts, stuck = fixture.relay_plan(S0([], []), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("fetch", K)], acts
    sst["keys"][NAME][K]["orphan_receipt"] = dict(placement="older", proof="fixture")
    acts, stuck = fixture.relay_plan(S0([], []), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("fetch", K)], acts
    sst["keys"][NAME][K]["orphan_receipt"] = dict(placement=placed_id, proof="fixture")
    acts, stuck = fixture.relay_plan(S0([], []), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [("drop", K)] and not stuck, acts
    acts, stuck = fixture.relay_plan(S0([mtask(K, "claimed", "other", claim_token=None)], [dict(fj("done", id=9, claim_token=None, ended=time.time() - proto.FETCH_LATE - 60), placement=placed_id)]), NAME, RS(rtask(A, "done")), sst)
    assert ops(acts) == [] and "still does not see it as done" in stuck[f"relayfetch:{K}"]["msg"], (acts, stuck)
    ok("finished over there but no longer assigned to it in the hub queue (released, reassigned or removed): fetch first, drop only once the "
       "store has the results (hub queue shows done; removed from the queue: its fetch succeeded); a failed fetch keeps them and alerts; "
       "a worker still holding it is left to finish writing")

    acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, None, dict(st, last_ok={NAME: time.time() - 3 * 3600}))
    assert ops(acts) == [] and f"site:{NAME}:down" in stuck, stuck
    acts, stuck = fixture.relay_plan(S0([mtask(K)]), NAME, None, dict(st, last_ok={NAME: time.time() - 600}))
    assert ops(acts) == [] and not stuck
    ok("unreachable: keep hub assignments; alert after 2 hours")
    for rc, diagnostic, cause in [(1, "ModuleNotFoundError: private detail", "ModuleNotFoundError"),
                                  (255, "private detail", "transport"), (124, "private detail", "timed out"),
                                  (0, "private detail", "invalid executor reply")]:
        s = S0([mtask(K)])
        errors = s["status_errors"] = {}
        with patch.object(RM, "unreachable", return_value=None), patch.object(C, "run", return_value=(rc, "", diagnostic)):
            assert relay.remote_status(NAME, errors=errors) is None
        _, stuck = fixture.relay_plan(s, NAME, None, dict(st, last_ok={NAME: time.time() - 3 * 3600}))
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
    def run(mt, ctxs):
        stuck = {}
        out, why = assign(S0(mt), {n: dict(rs=rs, st=c) for n, (rs, c) in ctxs.items()}, stuck, {})
        return {n: [(a["op"], a["key"]) for a in v] for n, v in out.items()}, why, stuck
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})):
        out, why, _ = run([mtask(K)] + cands, {NAME: (RS(rtask(K, "claimed", "1")), st)})
        assert out == {NAME: [("take", K2), ("take", K3)]}, (out, why)
        ctx = dict(rs=RS(), st={})
        stopped, shown = {}, {}
        out, why = assign(drained_s(S0(cands), {NAME: dict(why="outside its window")}), {NAME: ctx}, placed=shown)
        assert not out[NAME] and "outside its window" in why[NAME] and shown["tasks"][K2]["kind"] == "mixed", (out, why, shown)
        ctx.update(acts=[dict(op="drop", key=K2, gone=True)])
        out, _ = assign(drained_s(S0(cands), {}), {NAME: ctx}, placed=stopped)
        assert ops(out[NAME]) == [("take", K3)] and stopped["tasks"][K2]["kind"] == "copy", (out, stopped)
        ok("a window drain rules out a site even before it is persisted; pending cleanup holds that key back")
        for state in ("claimed", "busy", "done", "stopped", "bad"):
            old_remote = dict(rtask(K2, state, "worker"), beat=time.time()) if state != "bad" else dict(rtask(K2, state), control_error=True)
            out, _, _ = run(cands, {NAME: (RS(old_remote), keymap(K2)), "site-slurm": (RS(), {})})
            assert [op for acts in out.values() for op in acts] == [("take", K3)], (state, out)
        other = {"site-slurm": dict(rs=RS(), st={}), NAME: dict(rs=RS(rtask(K2, "done")), st={})}
        out, _ = assign(S0(cands[:1], [hjob("relay_fetch", K2, "running")]), other)
        assert not any(out.values()), out
        out, _ = assign(S0(cands[:1]), other)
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
        mt = {"tasks": [mtask(K)]}
        for initial, actual, remaining in [(12, 12, 10), (12, 16, 6), (12, 9, 10), (None, 35, 10)]:
            current = keymap(K)
            current["keys"][NAME][K]["private_bytes"] = initial * 1e9 if initial is not None else None
            status = RS(rtask(K, "claimed", "1"), out_by_task={K: actual * 1e9})
            assert fixture_site(NAME, status, current, mt, states={}, drains={}).reserved == remaining
        ok("only private copy growth offsets the output budget; unknown baselines are conservative")
        def writers_for(st_, rs_, mt_=mt, jobs=()):
            s_ = S0(mt_["tasks"], jobs or ())
            if jobs is None:
                s_["jobs"] = {M.hub(): None}
            s_ = relay.index_queue(s_)
            site = relay.site_for(NAME, context(NAME, dict(rs=rs_, st=st_, envs={})), s_, time.time())
            return [(w["code"], w["key"], w.get("evidence")) for w in site.writers], site.reserved

        assert writers_for({}, RS()) == ([], 10.0)
        ok("never sent (no record, no executor row, no running transfer, the job list read): its output stays reserved but the disk is not blocked")
        assert writers_for({}, RS(), jobs=None)[0] == [("unconfirmed", K, "hub_jobs")]
        ok("the Hub's job list unreadable: a never-sent claim cannot be proven absent")
        assert writers_for({}, RS(taskq=dict(tasks=[], unreadable_rows=["x"])))[0] == [("unconfirmed", K, "rows")]
        ok("the executor reports unreadable queue rows: a claim with no readable row cannot be proven absent")
        assert writers_for(dict(keys={NAME: {K: record(K, accepted=False)}}), RS(rtask(K, "free")))[0] == [("unconfirmed", K, "acceptance")]
        ok("a record not yet accepted names the missing acceptance")
        other = keymap(K)
        other["keys"][NAME][K]["remote_added"] = 1.0
        assert writers_for(other, RS(rtask(K, "free")))[0] == [("unconfirmed", K, "entry_time")]
        ok("an entry time that does not match the record (another copy) keeps the protection and names the missing evidence")
        assert writers_for(keymap(K), RS())[0] == [] and writers_for(keymap(K), RS(), jobs=None)[0] == [("unconfirmed", K, "hub_jobs")]
        assert writers_for({}, RS(rtask(K, "free")))[0] == [("unconfirmed", K, "record")]
        ok("a record with no executor row and no running transfer writes nothing (two such copies cannot block each other); a row"
           " with no record is not proven absent")
        stage = dict(id=7, key=K, to=NAME, step=relay.STAGE.step, state="running")
        assert writers_for(keymap(K), RS(rtask(K, "free")), jobs=[stage])[0] == [("staging", K, None)]
        ok("a running input transfer blocks the disk, also for a confirmed copy")
        assert writers_for(keymap(K), RS(rtask(K, "free")))[0] == []
        assert writers_for({}, RS(), {"tasks": [mtask(K, "free", None)]}) == ([], 0)
        block = relay.refill.Why("disk", dict(code="unconfirmed", key=K, site=NAME, evidence="entry_time"))
        assert relay.reason_text(block.reason) == f"waiting until {K} on {NAME} is known not to be writing to this disk (missing: a matching executor entry time)"
        ok("the reason names the task, the executor and the missing evidence")
        ok("reservations follow an unfinished Hub claim until executor acceptance or cancellation; a partial record is not ready")
        full = [mtask(K), mtask(K5), mtask(K0, "free", None, nice=-100, order=5)] + [dict(t, nice=t["nice"] + 3) for t in cands]
        out, _, _ = run(full, {NAME: (RS(rtask(K, "free"), rtask(K5, "free")), st2)})
        assert out == {NAME: [("take", K0)]}, out
        out, _, _ = run([mtask(K), mtask(K0, "free", None, nice=-100, order=5)] + cands[:1], {NAME: (RS(rtask(K, "free")), st)})
        assert out == {NAME: [("take", K0), ("take", K2)]}, out
        ok("one replacement can stage alongside the ordinary refill without withdrawing the old task")

        late = [mtask(K2, "free", None, nice=6), mtask(K3, "free", None, nice=7)]
        resume = dict(rs=RS(rtask(K, "stopped"), rtask(K5, "free")), st=st2, acts=[relay.Candidate(NAME, None, op="rresume", key=K)])
        out, _ = assign(S0([mtask(K), mtask(K5, nice=6)] + late), {NAME: resume})
        assert ops(out[NAME]) == [("rresume", K)], out
        with mpatch(NAME, ready=1):
            retry = dict(rs=RS(rtask(K, "failed")), st=st, acts=[relay.Candidate(NAME, None, op="forget", key=K)])
            out, _ = assign(S0([mtask(K), cands[0]]), {NAME: retry})
            assert ops(out[NAME]) == [("take", K2)], out
            out, _ = assign(S0([mtask(K, nice=1), cands[0]]), {NAME: retry})
            assert ops(out[NAME]) == [("forget", K)], out
        ok("resumes and retries compete with new work in priority order")
        def schedule_ready(waiting, *remote, **space):
            occupied = [mtask(K), mtask(K5, nice=6)]
            out, _, _ = run(occupied + waiting, {NAME: (RS(*remote, **space), st2)})
            return out

        one = [mtask(K2, "free", None, nice=3)]
        free = (rtask(K, "free"), rtask(K5, "free"))
        four = (K, K2, K3, K5)
        occupied = [mtask(k, order=i) for i, k in enumerate(four)]
        filled = RS(*(rtask(k, "free") for k in four))
        assert run(occupied, {NAME: (filled, keymap(*four))})[0][NAME] == [("withdraw", K5), ("withdraw", K3)]
        staging = S0(occupied[:3], [hjob("relay_stage", K3, "running")])
        placed = dict(rs=RS(rtask(K, "free"), rtask(K2, "free")), st=keymap(K, K2))
        assert ops(assign(staging, {NAME: placed})[0][NAME]) == []
        ok("four ready copies shrink to two without new candidates and an in-flight stage reserves its slot")
        with mpatch(NAME, ready=1):
            assert schedule_ready(one, *free) == {NAME: [("withdraw", K5)]}
            assert schedule_ready([], *free, tasks={K5: dict(runs=[dict(epochs_done=1)])}) == {NAME: [("rhold", K5)]}
            assert schedule_ready([], *free, tasks={k: dict(runs=[dict(epochs_done=1)]) for k in (K, K5)}) == {NAME: [("rhold", K5)]}
            assert schedule_ready([], rtask(K, "claimed", "9"), free[1]) == {NAME: []}
            mt = [mtask(K, order=1), mtask(K5, order=2)]
            assert run(mt, {NAME: (RS(*free), st2)})[0] == {NAME: [("withdraw", K5)]}
            site = context(NAME, dict(rs=RS(free[0], rtask(K5, "stopped")), st=st2, acts=[relay.Candidate(NAME, None, op="rresume", key=K5)]))
            snap = dict(relay.index_queue(S0(mt)), st=st2)
            assert not relay.assign(snap, {NAME: site}, dry=True)[0][NAME] and all(isinstance(a, relay.Candidate) for a in site["acts"])
            site = context(NAME, dict(rs=RS(rtask(K, "claimed", "9"), rtask(K5, "stopped")), st=st2, acts=[relay.Candidate(NAME, None, op="rresume", key=K5)]))
            out, _ = relay.assign(snap, {NAME: site}, dry=True)
            assert ops(out[NAME]) == [("rresume", K5)] and all(isinstance(a, relay.Candidate) for a in site["acts"])
            site = dict(rs=RS(free[0], rtask(K5, "stopped")), st=st2, acts=[relay.Candidate(NAME, None, op="rresume", key=K5)])
            out, _ = assign(S0([mtask(K, nice=60), mtask(K5, nice=39)]), {NAME: site})
            assert ops(out[NAME]) == [("rresume", K5)], out
        with mpatch(NAME, ready=0):
            assert schedule_ready(one, *free) == {NAME: [("withdraw", K5), ("withdraw", K)]}
        ok("a lower ready limit reclaims excess idle copies in priority order, protects progress and gates resumes")
        assert schedule_ready(one, *free) == {NAME: [("take", K2)]}
        assert schedule_ready(one, rtask(K, "claimed", "1"), free[1]) == {NAME: [("take", K2)]}
        for f in (dict(runs=[dict(epochs_done=300)]), dict(runs=[dict(epochs_done=1)], final=False)):  # half-done: hit the time limit and the worker released it
            site = dict(rs=RS(*free, tasks={K5: f}), st=st2)
            out, _ = assign(S0([mtask(K), mtask(K5, nice=6)] + one), {NAME: site})
            assert ops(out[NAME]) == [("take", K2)], (f, out)
        assert schedule_ready(cands, *free) == {NAME: [("take", K2)]}
        paused = dict(rs=RS(rtask(K, "stopped"), rtask(K5, "stopped")), st=st2,
                      acts=[relay.Candidate(NAME, None, op="rresume", key=k) for k in (K, K5)])
        out, _ = assign(S0([mtask(K), mtask(K5)] + cands), {NAME: paused})
        assert ops(out[NAME]) == [("take", K2), ("take", K3)]
        assert schedule_ready(one, *free, free=55e9, tasks={K5: dict(ran=True), K: dict(ran=True)}) == {NAME: []}
        assert schedule_ready(late[:1], *free) == {NAME: []}
        assert schedule_ready(one, rtask(K, "free", "9"), rtask(K5, "free", "9")) == {NAME: []}
        assert schedule_ready(one, *free, free=45e9) == {NAME: []}
        ok("a strictly more urgent task displaces the least urgent waiting copy (a half-done one returns its results first); equal"
           " nice, a copy a worker holds, a running one, or a task that would not fit on the disk anyway displace nothing")
        with mpatch(NAME, ready=1):
            moving = [hjob("relay_stage", K3, "running")]
            shown = {}
            out, _ = assign(S0([mtask(K3, nice=6), mtask(K2, "free", None, nice=3)], moving), {NAME: dict(rs=RS(), st={})}, placed=shown)
            assert out[NAME] == [] and shown["tasks"][K2]["op"] == "wait", (out, shown)
            out, _ = assign(S0([mtask(K3, nice=3), mtask(K2, "free", None, nice=3)], moving), {NAME: dict(rs=RS(), st={})})
            assert out[NAME] == [], out
            out, _ = assign(S0([mtask(K3, nice=6, claim_token=None), mtask(K2, "free", None, nice=3)], moving), {NAME: dict(rs=RS(), st={})})
            assert out[NAME] == [], out
            for n in range(1, 4):
                out, _ = assign(S0([mtask(K2, nice=3), mtask(K3, "free", None, nice=6)]), {NAME: dict(rs=RS(rtask(K2, "free")), st=keymap(K2))})
                assert out[NAME] == [], (n, out)
        ok("a full executor finishes its transfer without churn or premature withdrawal")
        def from_store(store_view, collect=None):
            s_ = S0([mtask(K, nice=3), mtask(K3, "free", None, nice=3, order=1), mtask(K2, "free", None, nice=3, order=2)])
            s_["src"]["store"] = dict(tasks={K2: store_view})
            if collect:
                s_["collect"] = dict(store=collect)
            shown = {}
            with mpatch(NAME, ready=1), mpatch("site-slurm", ready=1):
                out, _ = assign(s_, {NAME: dict(rs=RS(rtask(K, "free")), st=keymap(K)), "site-slurm": dict(rs=RS(), st={})}, placed=shown)
            return {n: ops(v) for n, v in out.items()}, shown["tasks"]
        out, shown = from_store(dict(ran=True, runs=[]))
        assert out == {NAME: [], "site-slurm": [("take", K2)]} and shown[K3]["kind"] == "mixed", (out, shown)
        out, shown = from_store(dict(runs=[dict(epochs_done=4)]))
        assert out == {NAME: [], "site-slurm": [("take", K2)]}, out
        out, shown = from_store(dict(ran=True, runs=[]), collect="unreachable")
        assert out == {NAME: [], "site-slurm": []} and shown[K2]["why"]["code"] == shown[K3]["why"]["code"] == "store_unknown", (out, shown)
        out, shown = from_store(dict(final=True, runs=[]))
        assert out == {NAME: [], "site-slurm": [("take", K3)]} and shown[K2]["why"]["code"] == "store_done", (out, shown)
        ok("progress returned to the Store goes with the task: it may be sent to any executor (not only where it ran), ranks ahead"
           " of an equal task without progress, and nothing starts while the Store cannot be read; complete results there stay")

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
        out, _, _ = run([dict(cands[0], skipped_by=["site-slurm"])], both())
        assert out == {NAME: [("take", K2)], "site-slurm": []}, out
        out, why, stuck = run([dict(cands[0], skipped_by=["site-res", "site-slurm", NAME])], both())
        assert out == {NAME: [], "site-slurm": []} and list(stuck) == [f"tqblocked:{K2}"], (out, stuck)
        ok("several machines can take it: follow the step's place preference (absent = machine table order); skip one without room; "
           "never go to one that skipped it (skipped_by); if all possible ones skipped it → alert tqblocked and assign nothing")

        def drains(*targets):
            return patched(relay.switches, rows=lambda now=None, db=None: [dict(name="drain", target=t, why="away", until=None, t=0) for t in targets])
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
            blocked = dict(rs=RS(rtask(K, "claimed", "1"), free=55e9, dev=7), st=st,
                           acts=[dict(op="drain", key=NAME, why="failures")])
            peer = dict(rs=RS(free=55e9, dev=7), st={})
            out, why = assign(S0([mtask(K), cands[0]]), {NAME: blocked, "site-slurm": peer})
            assert not any(out.values()) and "no room" in why["site-slurm"], (out, why)
            ok("a newly drained site still reserves outputs against its shared disk")
            small = RS(free=(30 + 10 + 10 + 5) * 1e9, dev=7)  # one task (inputs 10 + outputs 10) fits, two do not
            out, why, _ = run(cands[:2], {NAME: (small, {}), "site-slurm": (dict(small), {})})
            assert out == {NAME: [], "site-slurm": [("take", K2)]} and K3 not in str(out), (out, why)
            out, _, _ = run(cands[:2], {NAME: (small, {}), "site-slurm": (dict(small, dev=8), {})})
            assert out == {NAME: [("take", K3)], "site-slurm": [("take", K2)]}, out
        ok("machines on the same disk (same ssh, same disk id): deduct what this pass already planned together; different disks count separately")

        on = (rtask(K, "claimed", "1"), rtask("D9_h/tr/0", "done"), rtask("D9_h/tr/1", "claimed", "2"))
        OUT = proto.OUT_GB
        sep = RS(*on, free=(3 * OUT + 42) * 1e9, out_by_task={K: 8e9, "D9_h/tr/0": 4e9}, dev=1)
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
    """Only the last user of a shared input makes it cold."""
    shared, single = ("mounted/input-" + ch * 64 for ch in "ab")
    keys = {k: record(k, claim_token=k, staged=1000, shared=[shared]) for k in ("t0", "t1")}
    keys["t1"]["shared"].append(single)
    assert ST.droppable(keys, "t0", ST.paths_of(keys["t0"])) == [keys["t0"]["private"]]
    for bad in ("mounted", keys["t0"]["private"] + "/child", "logs/tasks"):
        with raises(RT.RelayError):
            ST.droppable(keys, "t0", [bad])
    st = dict(keys={NAME: keys})

    with (patch.object(RM, "op", return_value=True) as cleanup, patch.object(RM, "edit", return_value=RM.Edit("ok")),
          patched(ST, load_state=lambda *f, **kw: st, update_state=lambda fn, *f, **kw: fn(st))):
        for k, cold in (("t1", {single}), ("t0", {single, shared})):
            msgs = relay.execute(NAME, [dict(op="drop", key=k, placement=relay.Placement(k, 1000), added=30)], S0([]))
            assert k not in keys and set(ST.cold_of(st, NAME)) == cold, (msgs, st)
            cleanup.assert_called_with(NAME, "drop", dict(key=k, added=30))
    ok("only unreferenced workspace roots are dropped, and shared inputs go cold after their last user")


def test_drop_refused():
    """A planned removal releases the assignment only upon confirmation."""
    K = "D1_x/tr/0"
    tq = relay.taskq
    Path(STORE).mkdir(exist_ok=True)
    SA.enqueue(K)
    assert not fixture.take(NAME, K, "current")[0]
    snapshot = dict(S0([]), taskq={Q: tq.local_status()})
    acts = [dict(op="drop", key=K, placement=relay.Placement("current", 123), added=42, release="test")]
    ST.update_state(lambda st: st.setdefault("keys", {}).setdefault(NAME, {}).update({K: record(K, claim_token="current", staged=123)}), "keys")
    with patch.object(RM, "op", return_value=True) as cleanup:
        for status in ("refused", "unknown"):
            unavailable = set()
            with patch.object(RM, "edit", return_value=RM.Edit(status)):
                relay.execute(NAME, acts, snapshot, unavailable=unavailable)
            cleanup.assert_not_called()
            assert (proto.KEPT_FAILURE in tq.claim_info(K)) == (status == "unknown")
            assert (NAME in unavailable) == (status == "unknown")
        assert tq.release_assignment(NAME, K, "current")
        assert tq.write_fail_tail(K, dict(machine=NAME, occurred=time.time(), job="later", lines=[]))
        with patch.object(RM, "edit") as edit:
            relay.execute(NAME, acts, snapshot)
            edit.assert_not_called()
        assert tq.fail_tail(K)["job"] == "later"
        assert not tq.run(["retry", K])[0]
        with patch.object(RM, "edit", return_value=RM.Edit("absent")), patch.object(RM, "op", return_value=False):
            msgs = relay.execute(NAME, acts, snapshot)
        assert not tq.claim_info(K) and any("will retry next pass" in m for m in msgs), msgs
        st = ST.load_state("keys", site=NAME)
        assert st["keys"][NAME][K].get("dropped"), st
        acts2, _ = fixture.relay_plan(S0([]), NAME, RS(), st)
        assert [(a["op"], a["key"], a.get("gone")) for a in acts2] == [("drop", K, True)], acts2
        cleanup.side_effect = [{}, True]
        relay.execute(NAME, [dict(acts2[0], placement=relay.Placement("current", 123))], S0([]))
        assert [c.args[1] for c in cleanup.call_args_list] == ["states", "drop"] and K not in ST.keys_of(ST.load_state(), NAME)
        assert set(ST.cold_of(ST.load_state(), NAME)) >= set(record(K)["shared"])
    tq.run(["rm", K])
    stop = proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD)
    rec = record(K, claim_token="current", staged=123)
    st["keys"][NAME][K] = rec
    with (patched(ST, load_state=lambda *f, **kw: st, update_state=lambda fn, *f, **kw: fn(st)),
          patch.object(RM, "edit", return_value=RM.Edit("refused")) as edit):
        assert "acknowledgement" in RT.drop_remote(NAME, K, added=42, held_stop=stop)
        edit.assert_not_called()
        rec["synced_failure"] = "return-" + stop
        assert RT.drop_remote(NAME, K, added=42, held_stop=stop)
        edit.assert_called_once_with(NAME, "remove-held", K, added=42, stopped=stop)
    ok("refusals retain leases, unknown replies suspend site edits, and confirmed removal allows retrying file cleanup")


def test_drop_after_lost_receipt():
    key, token = "fixture/replay_drop", "fixture-assignment"
    stored = dict(keys={NAME: {key: record(key, claim_token=token, staged=1000)}})
    snapshot = S0([dict(mtask(key, claim_token=token), kept_failure=None)])
    with (patched(ST, load_state=lambda *f, **kw: stored, update_state=lambda fn, *f, **kw: fn(stored)),
          patch.object(RM, "op", return_value=True) as cleanup,
          patch.object(RM, "edit", side_effect=[RM.Edit("unknown"), RM.Edit("absent")]) as edit):
        with raises(RT.Unconfirmed):
            RT.drop_remote(NAME, key, added=20)
        assert stored["keys"][NAME][key]["drop_pending"] == token
        cleanup.assert_not_called()
        acts, _ = fixture.relay_plan(snapshot, NAME, RS(), stored)
        assert ops(acts) == [("drop", key)] and acts[0]["release"], acts
        changed = S0([mtask(key, claim_token="successor")])
        later, _ = fixture.relay_plan(changed, NAME, RS(), stored)
        assert not any(a["op"] in ("drop", "release") for a in later), later
        assert RT.drop_remote(NAME, key, added=21)
        assert edit.call_count == 1
        assert RT.drop_remote(NAME, key, gone=True) is None
        edit.assert_called_with(NAME, "remove", key, added=20)
        assert cleanup.call_count == 1 and key not in stored["keys"][NAME]
    ok("drop intent survives an unconfirmed reply and cannot remove a new assignment's results")


def test_pending_placement_not_resumed():
    key = "fixture/stopped-awaiting-placement"
    old = record(key, claim_token="old", staged=1000, accepted=True, remote_added=900.0)
    state = dict(keys={NAME: {key: old}})
    snap = S0([mtask(key, claim_token="new")])
    rs = RS(rtask(key, "stopped"))
    acts, _ = fixture.relay_plan(snap, NAME, rs, state)
    assert ops(acts) == [("stage", key)], acts
    old.update(claim_token="new", accepted=False)
    del old["remote_added"]
    assert key not in relay.site_view(NAME, rs, state)
    acts, _ = fixture.relay_plan(snap, NAME, rs, state)
    assert ops(acts) == [("stage", key)], acts
    old.update(accepted=True, remote_added=900.0)
    assert relay.site_view(NAME, rs, state)[key]["claim_token"] == "new"
    acts, _ = fixture.relay_plan(snap, NAME, rs, state)
    assert ops(acts) == [("rresume", key)], acts
    old.update(staged=1001)
    calls = []
    with patched(ST, load_state=lambda *args, **kw: state), patched(RM, edit=lambda *a, **kw: calls.append(True)):
        assert "placement changed" in RT.drop_remote(NAME, key, expected=relay.Placement("new", 1000))
    assert not calls
    ok("a stopped predecessor stays stopped until the new staging is accepted, and a stale drop does not edit it")


def test_plan_task_error():
    """One task raising while planning (a plugin, a bad record) only affects that task: its actions are rolled back, it keeps
    its claim and gets its own alert; the other tasks are planned as usual."""
    K, K2 = "D1_x/tr/0", "D2_y/tr/0"
    damaged = hjob("relay_stage", K, "failed", started=None)
    acts, stuck = fixture.relay_plan(S0([mtask(K), mtask(K2)], [damaged]), NAME, RS(), {})
    assert ops(acts) == [("stage", K2)], acts
    assert "TypeError" in stuck[proto.alert_id("site", NAME, "error", K)]["msg"], stuck
    ok("plan: a task raising keeps its claim with its own alert site:<machine>:error:<key>; the others are planned as usual")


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
    j1 = ended(relay.jobs.add("relay_fetch", K, "python3 -c 'print(\"pulled\"); exit(1)'", NAME, f"fetch of {K}", claim_token="tok"))
    assert j1["state"] == "failed" and j1["rc"] == 1 and (j1["step"], j1["key"], j1["to"]) == ("relay_fetch", K, NAME), j1
    acts, stuck = fixture.relay_plan(s(), NAME, rs, st)
    assert ops(acts) == [("fetch", K)] and not stuck, (acts, stuck)
    j2 = relay.jobs.add("relay_fetch", K, "sleep 30", NAME, f"fetch of {K}", claim_token="tok")
    try:
        acts, stuck = fixture.relay_plan(s(), NAME, rs, st)
        assert ops(acts) == [] and not stuck, (acts, stuck)
        with holding():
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
    acts, stuck = fixture.relay_plan(s(), NAME, rs, st)
    assert ops(acts) == [("fetch", K)] and not stuck, (acts, stuck)
    j3 = relay.jobs.add("relay_fetch", K, "sleep 30", NAME, f"fetch of {K}", claim_token="tok")
    assert J.stop(d, j3)
    assert ended(j3)["state"] == "stopped", J.get(d, j3)
    acts, stuck = fixture.relay_plan(s(), NAME, rs, st)
    assert ops(acts) == [] and "stopped by hand" in stuck[f"relayfetch:{K}"]["msg"], (acts, stuck)
    ok("real hub jobs: a failed fetch → start again; running → wait, starting it again says it was running already; "
       "lost (killed with its wrapper) → left out, start again; stopped by hand → alert, no retry")

    # Check the real job log before exit, using the interpreter flags selected by execute().
    # This local stand-in starts no transfer and waits on a test-only release file.
    progress_key = "fixture/live-progress"
    gate = os.path.join(d, "fixture-progress-release")
    script = f"from pathlib import Path; import time\nprint('waiting for local fixture')\nwhile not Path({gate!r}).exists(): time.sleep(0.02)"
    live = []

    def start_fixture(step, key, cmd, site, label, **meta):
        prefix = shlex.split(cmd)[:3]
        live.append(relay.jobs.add(step, key, shlex.join([*prefix, "-c", script]), site, label, **meta))
        return live[-1]

    with holding():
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
        assert "failed 1" not in out.getvalue() and "lost" not in out.getvalue() and "stopped 143" not in out.getvalue(), out.getvalue()
        assert relay.main(["jobs", "--all"]) == 0
        assert relay.main(["jobs", "log", str(j1["id"])]) == 0
    lines = out.getvalue().splitlines()
    assert any(f"relay_fetch:{K}" in x and f"fetch of {K}" in x and "failed 1" in x and x.split()[0] == str(j1["id"]) for x in lines), lines
    assert any("lost" in x for x in lines) and any("stopped 143" in x for x in lines) and lines[-1] == "pulled", lines
    with contextlib.redirect_stderr(err):
        assert relay.main(["jobs", "log", "999"]) == proto.EXIT["job_none"]
        assert relay.main(["jobs", NAME]) == proto.EXIT["gone"]
    ok("taskq jobs: the hub's jobs with state, exit code, name and what they do; jobs log <id> shows its output; "
       "an unknown id or a machine without jobs exits with its code")


def test_jobs_boundary():
    """The Hub and executor can share a host and numeric IDs, but never a stop target."""
    tmp = Path(T, "jobs-boundary")
    hub, executor = tmp / "hub", tmp / "executor"
    local = executor / proto.ROOT["state"]
    for state, fields in [(hub, dict(name="backup:site-res", key="site-res", step="backup")), (local, dict(name="test-worker"))]:
        d = state / proto.JOBS
        d.mkdir(parents=True)
        relay.jobs.write_json(d / "1.json", dict(id=1, started=time.time(), **fields))
    alias = tmp / "alias"
    alias.mkdir()
    (alias / proto.JOBS).symlink_to(hub / proto.JOBS)
    with patch.dict(os.environ, TASKQ_MACHINE=M.hub(), TASKQ_STATE=str(hub)), \
            patch.object(relay.jobs, "stop_all") as stop, contextlib.redirect_stderr(io.StringIO()):
        for patch_env in [dict(TASKQ_ROOT=str(executor), TASKQ_STATE=""), dict(TASKQ_TASK="train"), dict(TASKQ_DRY="1"),
                          dict(TASKQ_ROOT=str(executor)), dict(TASKQ_MACHINE="site-res"),
                          dict(TASKQ_STATE=str(local)), dict(TASKQ_STATE=str(alias))]:
            with patch.dict(os.environ, patch_env):
                assert relay.main(["jobs", "stop", "1"]) != 0
        stop.assert_not_called()
        stop.return_value = None
        assert relay.main(["jobs", "stop", "1"]) == proto.EXIT["job_none"]
        assert stop.call_args.kwargs["expected"] == relay.jobs.record(str(hub / proto.JOBS), 1)[1]
        with patch.object(relay.jobs, "ids", side_effect=PermissionError("fixture")):
            assert relay.main(["jobs"]) != 0
        assert relay.main(["jobs", "log", "1"]) != 0
    assert not list(tmp.rglob("*.stop"))
    ok("jobs stop validates Hub role, directory, job kind and record identity. Missing logs and unreadable lists are errors")


def test_refused():
    """A spec the executor's queue refuses (add exits 2: the bundle it runs cannot read it): the task is handed back without
    counting a failure, and that executor does not take it again until it runs another bundle."""
    K, K2 = "D1_x/tr/0", "D2_y/tr/0"
    task = mtask(K, added=900)
    rf = {NAME: {K: dict(bundle="b1", added=task["added"], plan_id="plan", err="the spec is missing fields res", since=1000.0)}}
    st = dict(keymap(K, accepted=False, remote_added=None), refused=rf)
    acts, stuck = fixture.relay_plan(S0([task]), NAME, RS(bundle="b1"), st)
    assert ops(acts) == [("drop", K)] and acts[0]["gone"] and not stuck, (acts, stuck)
    assert "refused its spec" in acts[0]["release"], acts
    acts, _ = fixture.relay_plan(S0([task]), NAME, RS(bundle="b1"), dict(refused=rf))
    assert ops(acts) == [("release", K)], acts
    acts, _ = fixture.relay_plan(S0([task]), NAME, RS(bundle="b2"), st)
    assert ops(acts) == [("stage", K)], acts
    ok("plan: refused by the bundle it runs now → drop what was staged and release with no failure; it runs another bundle now → stage again")

    site = fixture_site(NAME, RS(bundle="b1"), st, dict(tasks=[task]))
    assert site.refused[K] == dict(code="refused", bundle="b1", detail=rf[NAME][K]["err"]) and site.refused.get(K2) is None
    site = fixture_site(NAME, RS(bundle="b2"), st, dict(tasks=[]))
    assert site.refused.get(K) is None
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
    task = dict(added=7, spec=dict(plan_id="first"))
    state = dict(refused={NAME: {"fixture/current": dict(bundle=active)}})
    with patched(RM, current_bundle=lambda _: active), patched(ST, update_state=lambda fn, *fields: fn(state)):
        RT.refuse(NAME, key, "bad spec", say=lambda _: None, bundle=old, task=task)
        assert state["refused"][NAME] == {"fixture/current": dict(bundle=active)}
        with raises(RT.RelayError):
            RT.refuse(NAME, key, "bad spec", say=lambda _: None, bundle=None, task=task)
        RT.refuse(NAME, key, "bad spec", say=lambda _: None, bundle=active, task=task)
    assert key in RT.refused(state, NAME, bundle=active, tasks={key: dict(task, claim_token="renewed")})
    assert not RT.refused(state, NAME, bundle=active, tasks={key: dict(task, added=8)})
    assert not RT.refused(dict(refused={NAME: {key: {}}}), NAME, tasks={key: {}})
    assert not RT.refused(state, NAME, bundle=active, tasks={key: dict(task, spec=dict(plan_id="next"))})
    ok("a refusal applies to its actual bundle and submission, independent of the current claim")
    for error in (RT.RelayError("staging busy"), RuntimeError("cannot verify")):
        err = io.StringIO()
        with patch.object(RT, "resend", side_effect=error), contextlib.redirect_stderr(err):
            assert relay.main(["resend", NAME]) == 1 and str(error) in err.getvalue()
    ok("resend reports staging conflicts and verification errors without a traceback")


def test_claim_round():
    key = "test/claim"
    rs = RS(rtask(key, "done"))
    st = keymap(key)
    row = mtask(key, claim_token="new", added=987)
    st["keys"][NAME][key]["claim_token"] = "new"
    for to, token in [(NAME, "old"), ("other", "new"), (NAME, None)]:
        old = dict(hjob("relay_fetch", key, "done"), to=to, claim_token=token)
        acts, stuck = fixture.relay_plan(S0([row], [old]), NAME, rs, st)
        assert ops(acts) == [("fetch", key)] and not stuck, (acts, stuck)
    rs["taskq"]["tasks"][0].update(worker="worker", beat=time.time())
    from datetime import datetime
    import taskstate
    assert taskstate.effective_state(relay.site_view(NAME, rs, st)[key], datetime.now()) == "claimed"
    assert ops(fixture.relay_plan(S0([row]), NAME, rs, st)[0]) == []
    rs["taskq"]["tasks"][0].update(worker_held=False)
    st["keys"][NAME][key]["claim_token"] = "old"
    acts, stuck = fixture.relay_plan(S0([row]), NAME, rs, st)
    assert ops(acts) == [] and proto.alert_id("site", NAME, "orphan", key) in stuck
    acts, stuck = fixture.relay_plan(S0([dict(row, state="done")]), NAME, RS(), st)
    assert not acts and proto.alert_id("site", NAME, "orphan", key) in stuck
    sent, ci = [], dict(assigned=NAME, token="old")
    with patched(relay.taskq, claim_info=lambda k: ci), patched(RT, drop_remote=lambda *a, **kw: sent.append("drop")):
        acts = [dict(op="drop", key=key, release="done", placement=relay.Placement("new", 123))]
        msgs = relay.execute(NAME, acts, S0([row]))
        assert not sent and all("no longer holds" in m for m in msgs), msgs
        ci["token"] = "new"
        relay.execute(NAME, [dict(op="fetch", key=key)], S0([row]), run_add=lambda *a, **kw: sent.append((a[2], kw)))
        assert "--token" not in sent[0][0] and sent[0][1] == dict(claim_token="new", added=987), sent
        sent.clear()
        st["keys"][NAME][key]["claim_token"] = "new"

        def listing(*a, **kw):
            ci["token"] = "later"
            return dict(success="a"*64, items=[], links=[], mounted_dirs=[])

        with patched(ST, load_state=lambda *fields, **kw: st), patched(RM, op=listing, store_op=lambda *a, **kw: sent.append("publish")), \
                patched(RT, pipeline_mounts=lambda _: dict(mounts=[])):
            del st["keys"][NAME][key]["staged"]
            with raises_regex(RT.RelayError, "current format"):
                RT.fetch(NAME, key, token="new")
            assert ci["token"] == "new" and not sent  # incomplete copies must not be listed
            st["keys"][NAME][key]["staged"] = 123
            with raises_regex(RT.RelayError, "no longer holds"):
                RT.fetch(NAME, key, token="new")
            assert not sent, sent
    ok("claim tokens fence transfer history, execution, and a fetch whose claim changed during listing")


def test_claim_lost():
    keys = ("D1_x/tr/0", "D1_x/tr/1")
    snapshot = S0([mtask(k, claim_token="held") for k in keys])
    calls, removed = [], []
    acts = [dict(op="drop", key=k, release="done", placement=relay.Placement("held", 123)) for k in keys]

    def claim(key):
        return dict(assigned=NAME, token="held" if key == keys[1] else "successor")

    with patched(relay.taskq, claim_info=claim), patched(RT, drop_remote=lambda name, k, **kw: removed.append(k) or calls.append(kw["note"])):
        msgs = relay.execute(NAME, acts, snapshot)
    assert removed == [keys[1]] and len(calls) == 1 and calls[0].recorded, (removed, calls)
    assert any("no longer holds" in m and keys[0] in m for m in msgs), msgs
    ok("relay fences each action with its claim token and skips a changed assignment")


def test_fresh_site():
    """First time on a new machine: reachable but no bundle in the root (status fails) → deploy first, then read status; when
    deploying fails, treat it as unreachable this pass. With an old bundle, a failed switch (push error, timeout or build
    error) also counts as unreachable: no actions."""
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
                     wanted_bundle=wanted, deploy=dep, write_status=lambda n, rs, st, **kwargs: calls.append(("status", rs.get("bundle"))),
                     plan=lambda s, n, rs, st, **kwargs: calls.append(("plan", rs and rs.get("bundle"))) or ([], {})), \
                patched(ST, update_state=lambda fn, *fields: None, load_state=lambda *fields: {}):
            c = observed(s, W, False)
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
    acts = [dict(op="rstop", key=first, added=123), dict(op="rnice", key=second, nice=2, added=456)]
    unavailable = set()
    with patched(relay, remote_edit_current=lambda *a: True), patch.object(RM, "edit", return_value=RM.Edit("unknown")) as request:
        msgs = relay.execute(NAME, acts, S0([]), unavailable=unavailable)
    request.assert_called_once_with(NAME, "stop", first, added=123)
    assert unavailable == {NAME} and "keeping leases" in " ".join(msgs), msgs
    with patched(relay, remote_edit_current=lambda *a: True), patch.object(RM, "edit", return_value=RM.Edit("refused")) as request:
        relay.execute(NAME, acts, S0([]), unavailable=set())
    assert request.call_count == 2
    request.assert_called_with(NAME, "set-nice", second, added=456, nice=2)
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
                      write_status=lambda n, rs, st, **kwargs: published.append(rs)),
              patched(ST, update_state=lambda fn, *fields: None, load_state=lambda *fields: {})):
            context = observed(snapshot, NAME, False)
        if after is None:
            assert context["rs"] is None and not published and ops(context["acts"]) == [], context
        else:
            assert context["rs"] is fresh and published == [fresh], context
    ok("cleanup: lost fresh status leaves historical status alone and allows only safe lease renewal")


def test_observe_after_probe_error():
    import threading
    import taskstate
    from datetime import datetime
    first, second = "site-res", "site-slurm"
    now = time.time()
    old = now - proto.SITE_FRESH - 10
    keys = {"first": first, "second": second, "missing": second}
    tasks = [mtask(k, assigned=n, claim_token=k, added=1) for k, n in keys.items()]

    with patch.dict(os.environ, TASKQ_DB=os.path.join(T, "progress.db")):
        with HS._db(write=True) as db:
            for key, n in keys.items():
                db.execute("INSERT INTO task(key,ord,nice,params,added) VALUES(?,1,5,'{}',1)", (key,))
                db.execute("INSERT INTO claim VALUES(?,?,2)", (key, json.dumps(dict(assigned=n, token=key))))
                db.execute("INSERT INTO placed VALUES(?,?,?)", (n, key, json.dumps(dict(
                    claim_token=key, remote_added=3, staged=2, accepted=True, frozen=SA.frozen(key)))))
            # SQLite json_extract maps true to 1, which must never identify a queue entry.
            for field in ("staged", "remote_added"):
                db.execute("UPDATE placed SET body=json_set(body,?,json('true')) WHERE key='first'", ("$." + field,))
                assert first not in HS._progress_ids(db)
                db.execute("UPDATE placed SET body=json_set(body,'$.staged',2,'$.remote_added',3) WHERE key='first'")
            identity = HS._progress_ids(db)[first]["first"]
            assert identity.current(tasks[0], 2) and not identity.current(tasks[0], 1.9)
            assert not identity.current(dict(tasks[0], added=True), 2)
            ok("only complete, acknowledged identities staged by the observation time authorize progress reads")
        for n in (first, second):
            HS.put_site(n, dict(time=old, tasks={k: dict(state="free", claim_token=k) for k, v in keys.items() if v == n},
                                tails={"second": {"old": ["old log"]}}, resources={"free": 123}))
        seen = []
        def transport(name, op, args, **opts):
            assert op == "progress" and 0 < opts["timeout"] <= proto.SITE_PROGRESS_TIMEOUT
            assert args == {k: 3 for k, site_name in keys.items() if site_name == name}
            seen.append(name)
            return {k: dict(added=3, state="claimed", worker="worker", since=5, runs=[dict(total=10, epochs_done=4)])
                    for k in args if k != "missing"}

        original = relay.M.machine
        for failure in (subprocess.TimeoutExpired("fixture", 30), OSError("fixture unavailable")):
            seen.clear()
            snapshot = S0(tasks)
            with (patched(relay.M, executors=lambda: [first, second],
                         machine=lambda name: dict(original(name), agent=name == first, ssh_master=False),
                         whoami=lambda: "hub"),
                  patch.object(RM.subprocess, "run", side_effect=failure), patched(RM, op=transport)):
                updated = relay.observe(snapshot)
            assert seen == [second] and updated == [second] and set(snapshot["status_errors"]) == {first, second}
        sites = HS.sites()
        assert snapshot["site_views"] == HS.view_sites()
        assert sites[first]["tasks"]["first"] == dict(state="free", claim_token="first")
        site = sites[second]
        assert site["time"] == old and site["resources"] == {"free": 123} and not site["tails"]
        assert site["tasks"]["missing"] == dict(state="free", claim_token="missing")
        projected = taskstate.compute(tasks, sites, datetime.now())
        assert projected["second"]["frac"] == .4 and projected["missing"]["word"] == taskstate.UNOBSERVED
        assert taskstate.stale_observation(site, datetime.now())
        ok("a failed probe or missing task preserves prior facts and ages; one fresh task cannot refresh machine or prior worker logs")

        seen.clear()
        barrier = threading.Barrier(2, timeout=3)
        def concurrent(*args, **kwargs):
            barrier.wait()
            return transport(*args, **kwargs)

        with patched(RM, unreachable=lambda *a, **kw: None, op=concurrent):
            assert len(relay.observe(snapshot)) == 2 and sorted(seen) == sorted([first, second])
        with patched(RM, unreachable=lambda *a, **kw: None, op=transport):
            seen.clear()
            assert relay.observe(snapshot, [second]) == [second] and seen == [second]
        ok("progress reads overlap, support a site subset, and merge on the caller thread")

        before = HS.sites()
        partial = {"second": dict(added=3, state="claimed", worker="worker", since=5, runs=[])}
        with patched(RM, unreachable=lambda *a, **kw: None, op=lambda *a, **kw: partial):
            assert not relay.observe(snapshot, [second]) and HS.sites() == before
        ok("a temporarily unavailable log cannot reset a current worker's recorded progress")

        def racing(name, op, args, **opts):
            rows = transport(name, op, args, **opts)
            with HS._db(write=True) as db:
                db.execute("UPDATE placed SET body=json_set(body,'$.staged',4) WHERE key='second'")
            return rows
        with patched(RM, unreachable=lambda *a, **kw: None, op=racing):
            assert not relay.observe(snapshot, [second])
        with patched(RM, unreachable=lambda *a, **kw: None, op=lambda *a, **kw: {"second": dict(added=4, state="done")}):
            assert not relay.observe(snapshot, [second])
        with patched(RM, unreachable=lambda *a, **kw: None, op=transport):
            assert not relay.observe(S0([dict(tasks[0], claim_token="wrong"), dict(tasks[1], added=4)]))
        assert HS.sites() == before
        ok("a new placement, remote submission, claim token or Hub submission cannot inherit old progress")


def test_log_site():
    import events
    key, other = "case/a", "case/ab"
    data = os.path.join(T, "live")
    write_bytes(os.path.join(data, proto.task_log(key, "123-1")), b"old\n" * 10 + b"token=private\nstep 3\n")
    pad = os.path.join(data, proto.WORKER_LOGS, "gpu_pad_123.log")
    write_bytes(pad, b"heartbeat\n")
    t = rtask(key, "claimed", "123")
    with patch.object(relay.taskq, "claim_info", return_value=dict(worker="123", log="123-1")):
        with patch.object(relay.taskq, "read_tail", wraps=relay.taskq.read_tail) as read:
            tails = SO.live_logs(data, [t])
            read.assert_called_once_with(os.path.join(data, proto.task_log(key, "123-1")), proto.LIVE_TAIL_LINES)
        assert list(tails[key].values()) == [["old"] * (proto.LIVE_TAIL_LINES - 2) + ["[redacted]", "step 3"]]
        assert not SO.live_logs(data, [dict(t, key=other)])
        assert not SO.live_logs(data, [dict(t, worker="124"), dict(t, state="pending")])
        with patch.object(proto, "LIVE_TAIL_LIMIT", 2):
            assert not SO.live_logs(data, [t])
        others = [dict(t, key=f"fixture/tasks/{i}") for i in range(4)]
        contents = [("长" * 120), "short one", ("中" * 60), "last short"]
        lines_by = {proto.task_log(task["key"], "123-1"): ["old " * 30, x] for task, x in zip(others, contents)}
        with patch.object(proto, "LIVE_TAIL_LIMIT", 96), patch.object(relay.taskq, "read_tail",
             side_effect=lambda p, _: lines_by[os.path.relpath(p, data)]):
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
        ok("bounded site tails prioritize one recent line per task, report clipped tasks and conserve UTF-8 bytes")
    for suffix, make in ((".link", lambda p: os.symlink(pad, p)), (".pipe", os.mkfifo)):
        make(pad + suffix)
        assert relay.taskq.read_tail(pad + suffix) == []
    with patch.object(HS, "put_site") as put:
        relay.write_status(NAME, RS(t, tails={**tails, other: {"test": ["unrelated"]}}), keymap(key, claim_token="tok"))
        assert put.call_args.args[1]["tails"] == tails
    ok("task snapshots follow the active claim, ignore worker logs and other keys and skip unsafe files")
    seen, asked = [], []
    with patched(events, lines=lambda src, msgs, **kw: seen.append((src, msgs, kw))), \
            patched(relay, topup=lambda n, rs, **kwargs: ([], "", {}), execute=lambda *a, **k: [], submit=lambda n, subs: (["submitted"], {})):
        relay.finish(drained_s({}, {}), NAME, dict(rs={}, acts=[], stuck={}, notes=["a note"]), [], "", False)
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
    """Executors paused (taskq pause): do not read, assign or submit jobs this pass."""
    seen = []
    s = {"ok": {M.hub(): True}, "taskq": {Q: {"enabled": True, "tasks": []}}}
    ctx = lambda n: dict(rs=None if n == "site-res" else {}, st={}, acts=[], stuck={}, notes=[])  # noqa: E731
    with paused_as(NAME), \
            patched(relay, reconcile=lambda s, n, c, *a: c, project_report=lambda *a: None, pass_blocking=lambda *a: {}, prepare=lambda s, n, dry, wanted: (seen.append(n), ctx(n))[1],
                    assign=lambda s, ctxs, stuck, placed, dry: (seen.append(("assign", sorted(ctxs))), ({}, {}))[1],
                    finish=lambda s, n, c, more, why, dry: (seen.append(("finish", n)), ([], {}))[1]):
        relay.run_all(s, dry=True)
        assert NAME not in seen and ("assign", sorted(n for n in M.executors() if n != NAME)) in seen, seen
        assert ("finish", NAME) not in seen and ("finish", "site-res") in seen, seen
        assert s["unread"] == ["site-res"], s["unread"]
        s2 = {"ok": {}, "taskq": {}}
        relay.run_all(s2, dry=True)
        assert s2["unread"] == [n for n in M.executors() if n != NAME], s2
    relay.switches.put("pause", NAME, "on", why_="away")
    try:
        seen.clear()
        with patched(relay, reconcile=lambda s, n, c, *a: c, project_report=lambda *a: None, pass_blocking=lambda *a: {},
                     prepare=lambda s, n, dry, wanted: (seen.append(n), ctx(n))[1],
                     assign=lambda s, ctxs, stuck, placed, dry: (seen.append(("assign", sorted(ctxs))), ({}, {}))[1],
                     finish=lambda s, n, c, more, why, dry: (seen.append(("finish", n)), ([], {}))[1]):
            relay.run_all({"ok": {M.hub(): True}, "taskq": {Q: {"enabled": True, "tasks": []}}}, dry=True)
        assert NAME in seen and ("finish", NAME) in seen, seen
    finally:
        relay.switches.drop("pause", NAME)
    ok("paused executors (taskq pause, complete): no read, assignment or job submission; s[unread] names the executors whose status could"
       " not be read (all but the paused ones when the hub queue cannot be read); a pausing one is still read and finished (wound down)")


def test_pause_one_writer():
    """A pausing executor still running a copy is read and drained through real passes and keeps its Hub claim while the copy runs:
    the next pass, built from the real Hub queue, sends the same submission to no other executor; its progress line names what it
    waits for; once nothing is left there the request is marked complete under the hub queue lock, and only that request."""
    SW, Y, tok = relay.switches, "site-slurm", "pause-one"
    import pipeline
    work = Path(STORE, "proj", "pause-one")
    write_bytes(str(work / proto.WS_FILE), b'[[step]]\ncommand = "true"\n[step.resources]\ngpu = true\n')
    assert pipeline.execute(pipeline.parse(["--nice", "1", str(work)])) == 0
    key = next(t["key"] for t in relay.taskq.read_tasks() if t["params"]["ws"] == str(work))
    rc = fixture.take(NAME, key, tok)
    assert not rc[0], rc
    added = relay.taskq.find_task(key)["added"]
    now = time.time()
    running = {NAME: dict(time=now, tasks={key: dict(state="claimed", worker="w1", ran=True, claim_token=tok)})}
    contacted, offered = [], []
    remote = RS(dict(rtask(key, "claimed", "w1"), claim_token=tok))

    def prepared(s, n, dry, wanted=None):
        contacted.append(n)
        return dict(rs=remote if n == NAME else RS(squeue=[]), notes=[], wse=s.get("wse") or {}, observed=time.time())

    def passed():
        s = dict(S0([]), taskq={Q: relay.taskq.local_status()})
        with patched(relay, prepare=prepared, finish=lambda s, n, c, more, why, dry: (offered.extend((n, a["op"], a["key"]) for a in more), ([], {}))[1]):
            relay.run_all(s)
        return s
    first = SW.put("pause", NAME, "on", why_="maintenance", now=now - 60)
    try:
        with sites_as(running), patch("mounted.export", return_value=(10e9, {})), \
                patched(RM, edit=lambda n, *a, **kw: 1 / 0, op=lambda n, *a, **kw: 1 / 0), mpatch(Y, ready=1):
            passed()
            s = passed()
        lease = relay.taskq.claim_info(key) or {}
        current = relay.taskq.find_task(key)
        assert NAME in contacted, contacted
        assert not [o for o in offered if o[2] == key], offered
        assert lease.get("assigned") == NAME and lease.get("token") == tok and current["added"] == added, (lease, current)
        doc = SW.site_doc(NAME, {w["name"]: w["id"] for w in M.workers(NAME)})
        msg, st = relay.wind_down(s, NAME, dict(remote, overrides_digest=relay.C.controls_digest(doc)), {})
        aid = proto.alert_id("site", NAME, "pausing")
        assert msg.startswith(f"{M.label(NAME)} pausing: recovered 0/1, 1 still running") and st[aid]["data"]["left"] == 1, (msg, st)
        assert SW.pause(NAME)["state"] == "pausing"
        msg, st = relay.wind_down(s, NAME, None, {})
        assert "cannot verify" in st[aid]["msg"] and st[aid]["data"]["state"] == proto.PAUSE_UNKNOWN, st
        fixture.lease(["release", "--worker", NAME, key], tok)
        s = dict(S0([]), taskq={Q: relay.taskq.local_status()})
        empty = dict(RS(), overrides_digest=relay.C.controls_digest(doc))
        assert relay.wind_down(s, NAME, dict(empty, overrides_digest="old"), {})[0].endswith("its drain not confirmed yet"), "drain"
        msg, _ = relay.wind_down(s, NAME, empty, {}, dry=True)
        assert "would be paused" in msg and SW.pause(NAME)["state"] == "pausing", msg
        SW.drop("pause", NAME)
        newer = SW.put("pause", NAME, "on", why_="again")
        assert newer["t"] != first["t"]
        empty = dict(RS(), overrides_digest=relay.C.controls_digest(SW.site_doc(NAME, {w["name"]: w["id"] for w in M.workers(NAME)})))
        stale = dict(s, controls=SW.Controls([dict(first, name="pause", target=NAME)]))
        msg, _ = relay.wind_down(stale, NAME, empty, {})
        assert "changed meanwhile" in msg and SW.pause(NAME)["state"] == "pausing", msg
        msg, _ = relay.wind_down(s, NAME, empty, {})
        assert msg.startswith(f"{M.label(NAME)} paused: all") and SW.pause(NAME)["state"] == "paused", msg
        s = dict(S0([]), taskq={Q: relay.taskq.local_status()})
        contacted.clear()
        with sites_as(running), patch("mounted.export", return_value=(10e9, {})), \
                patched(RM, edit=lambda n, *a, **kw: 1 / 0, op=lambda n, *a, **kw: 1 / 0), mpatch(Y, ready=1), \
                patched(relay, prepare=prepared, finish=lambda s, n, c, more, why, dry: ([], {})):
            relay.run_all(s)
        assert NAME not in contacted and contacted, contacted
    finally:
        SW.drop("pause", NAME)
        relay.taskq.run(["rm", key])
    ok("pausing: the executor is read while its copy runs and keeps that Hub claim (no hub-only release, no take elsewhere); progress"
       " names what it waits for, cannot-verify when unread; complete only with its drain confirmed and nothing left, never in a dry"
       " run, never by a late confirmation of an earlier request; once paused, the hub no longer contacts it")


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
        with mpatch(R2, root=os.path.join(T, "window-executor")), patched(relay, reconcile=lambda s, n, c, *a: c, project_report=lambda *a: None, pass_blocking=lambda *a: {}, prepare=lambda s, n, dry, wanted: (seen.append((n, fixture.worker_drain(R2, "gpu0"))), ctx)[1],
                     assign=lambda s, ctxs, stuck, placed, dry: ({}, {}), finish=lambda s, n, c, more, why, dry: ([], {})):
            ev, stuck = relay.run_all(s, dry=True)
            assert any(e.startswith(f"would drain {R2}/gpu0") for e in ev) and fixture.worker_drain(R2, "gpu0") is None and not stuck, (ev, stuck)
            seen.clear()
            ev, stuck = relay.run_all(s)
            r = fixture.worker_drain(R2, "gpu0")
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


def test_pause_return():
    """Every task on a pausing executor comes back through real plan output: plan starts nothing new there or anywhere through a
    paused Store; stranded withdraws an unstarted, input or resumed-but-stopped copy and holds one with progress; assign
    withdraws an unsent claim; a failed or stopped copy returns its progress first (with or without rw mounts, reported epochs
    or a retry asked), then is removed on that receipt and released with its failure kept and never retried there; a stopped copy
    the hub already released is recovered under its own placement for the submission placed there only, and dropped plainly once
    that task finished elsewhere; an accepted copy no
    longer listed, or a copy nothing maps, is kept for checking and holds the pause open; wind_down counts returns from relay
    events and waits by role and by a backup's recorded sources."""
    SW, K, H = relay.switches, "D1_x/tr/0", M.store()
    now = time.time()
    tail = dict(time="2026-11-27 08:00:00", occurred=1795766400.0, job="w9", log="x.log", machine=None,
                lines=["step 1", "RuntimeError: CUDA out of memory", "2026-11-27 08:00:00 " + proto.LOG_ENDED_FMT % (1, "after 3 s")])
    quiet = dict(retry_log=rlog([]), failures=lambda site, since: {})
    t = mtask(K, since=now - 60)
    st = keymap(K)

    def returned(rs, st, hub=t):
        s = S0([hub])
        acts, _ = fixture.relay_plan(s, NAME, rs, st)
        back, _ = relay.stranded(relay.index_queue(s), {NAME: context(NAME, dict(rs=rs, st=st, acts=acts))}, now)
        return acts, [a["op"] for a in back.get(NAME, [])]
    resumed = dict(rtask(K, "stopped"), stopped="2026-12-01 10:00:00 user")
    rf = dict(rtask(K, "failed"), fail_tail=tail)
    with patched(relay.events, **quiet):
        assert fixture.relay_plan(S0([dict(t, fail_tail=dict(tail, machine=NAME))]), NAME, RS(rf), st)[0][-1]["op"] == "forget"
        SW.put("pause", NAME, "on", why_="maint", now=now - 30)
        try:
            for rs, kst, want in [(RS(), {}, ["withdraw"]), (RS(rtask(K, "input")), st, ["withdraw"]),
                                  (RS(rtask(K, "stopped")), st, ["rhold"]), (RS(resumed), st, ["rhold"]),
                                  (RS(dict(rtask(K, "input"), worker="w1")), st, []),
                                  (RS(), keymap(K, accepted=False, remote_added=None), ["abandon"])]:
                acts, back = returned(rs, kst)
                assert acts == [] and back == want, (rs, acts, back)
            acts, back = returned(RS(), st)
            assert acts == [] and back == [], (acts, back)
            digest = relay.C.controls_digest(SW.site_doc(NAME, {w["name"]: w["id"] for w in M.workers(NAME)}))
            for hub, row in ((t, None), (mtask(K, "free", None), None), (mtask(K, "free", None), rtask(K, "done"))):
                rs = RS(*([row] if row else []), overrides_digest=digest)
                acts, stuck = fixture.relay_plan(S0([hub]), NAME, rs, st if row is None else {})
                msg = relay.wind_down(S0([hub]), NAME, rs, st if row is None else {}, dry=True)[0]
                assert acts == [] and "would be paused" not in msg and "to check" in msg, (hub, row, acts, msg)
                assert row or any(v["data"].get("reconcile") for v in stuck.values()), stuck
            released = mtask(K, "stopped", None, added=5.0)
            ran = dict(tasks={K: dict(runs=[dict(epochs_done=3)])})
            back_st = keymap(K)
            acts, _ = fixture.relay_plan(S0([released]), NAME, RS(resumed, **ran), back_st)
            assert ops(acts) == [("fetch", K)] and acts[0]["placement_id"] == ST.placement_id(NAME, K, back_st["keys"][NAME][K]) \
                and acts[0]["partial"] == "return-" + resumed["stopped"], acts
            back_st["keys"][NAME][K]["synced_failure"] = acts[0]["partial"]
            acts, _ = fixture.relay_plan(S0([released]), NAME, RS(resumed, **ran), back_st)
            assert ops(acts) == [("drop", K)] and acts[0]["synced"] and not acts[0].get("release"), acts
            acts, stuck = fixture.relay_plan(S0([dict(released, added=20.0)]), NAME, RS(resumed, **ran), keymap(K))
            assert acts == [] and any(v["data"].get("reconcile") for v in stuck.values()), (acts, stuck)
            acts, _ = fixture.relay_plan(S0([mtask(K, "done", None, added=5.0)]), NAME, RS(resumed, **ran), keymap(K))
            assert ops(acts) == [("drop", K)] and not acts[0].get("synced"), acts
            acts, _ = fixture.relay_plan(S0([mtask(K, "claimed", "site-res", added=5.0)]), NAME, RS(resumed, **ran), keymap(K))
            assert "fetch" not in [a["op"] for a in acts], acts
            with patched(relay.refill, site_progress=lambda v: True):
                assert returned(RS(rtask(K, "stopped")), st)[1] == ["rhold"]
            with patched(relay.refill, store_progress=lambda s, k: True):
                assert returned(RS(rtask(K, "input")), st)[1] == ["withdraw"]
                assert returned(RS(rtask(K, "stopped"), tasks={K: dict(runs=[dict(epochs_done=0)])}), st)[1] == ["rhold"]
            s = S0([t])
            acts, _ = fixture.relay_plan(s, NAME, RS(), {})
            with sites_as({}), patch.object(relay.RM, "store_op", lambda what, data, **kw: {}):
                out, _ = assign(s, {NAME: dict(rs=RS(), st={}, acts=acts)}, {}, {})
            assert [(a["op"], a["key"]) for a in out.get(NAME, [])] == [("withdraw", K)], out
            assert ops(fixture.relay_plan(S0([t]), NAME, RS(rf), st)[0]) == [("failtail", K), ("fetch", K)]
            failed = dict(t, fail_tail=dict(tail, machine=NAME))
            for asked, kept in (([], "failure kept"), ([dict(tail, machine=NAME)], "taskq retry")):
                fst = keymap(K)
                with patched(relay.events, retry_log=rlog([], asked=asked)):
                    acts = fixture.relay_plan(S0([failed]), NAME, RS(rf), fst)[0]
                    assert ops(acts) == [("fetch", K)] and acts[0]["partial"].startswith("failed-"), acts
                    fst["keys"][NAME][K]["synced_failure"] = acts[0]["partial"]
                    acts = fixture.relay_plan(S0([failed]), NAME, RS(rf), fst)[0]
                assert ops(acts) == [("drop", K)] and kept in acts[0]["release"] and acts[0]["synced"] == fst["keys"][NAME][K]["synced_failure"], acts
            plain = keymap(K)
            acts = fixture.relay_plan(S0([mtask(K, state="stopped")]), NAME, RS(dict(rtask(K, "stopped"), stopped="stopped by Hub")), plain)[0]
            assert ops(acts) == [("fetch", K)], acts
            plain["keys"][NAME][K]["synced_failure"] = acts[0]["partial"]
            acts = fixture.relay_plan(S0([mtask(K, state="stopped")]), NAME, RS(dict(rtask(K, "stopped"), stopped="stopped by Hub")), plain)[0]
            assert ops(acts) == [("drop", K)] and "stopped" in acts[0]["release"], acts
            ran = dict(tasks={K: dict(runs=[dict(epochs_done=3)])})
            for stop in ("2026-12-01 10:00:00 user", proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD)):
                copy, kst = RS(dict(rtask(K, "stopped"), stopped=stop), **ran), keymap(K)
                acts = fixture.relay_plan(S0([mtask(K, state="stopped")]), NAME, copy, kst)[0]
                assert ops(acts) == [("fetch", K)] and acts[0]["partial"] == "return-" + stop, (stop, acts)
                kst["keys"][NAME][K]["synced_failure"] = acts[0]["partial"]
                acts = fixture.relay_plan(S0([mtask(K, state="stopped")]), NAME, copy, kst)[0]
                capacity = proto.ready_held(stop)
                assert ops(acts) == [("drop", K)] and acts[0].get("held_stop") == (stop if capacity else None) and acts[0]["release"], (stop, acts)
            rw = keymap(K)
            rw["keys"][NAME][K]["frozen"] = SA.frozen(K, mounted=dict(virtual=False, mounts=[dict(mode="rw", target="/rw", source="/d")]))
            acts = fixture.relay_plan(S0([failed]), NAME, RS(rf), rw)[0]
            assert ops(acts) == [("fetch", K)] and acts[0]["partial"], acts
            rw["keys"][NAME][K]["synced_failure"] = acts[0]["partial"]
            assert ops(fixture.relay_plan(S0([failed]), NAME, RS(rf), rw)[0]) == [("drop", K)]
            SW.drop("pause", NAME)
            SW.put("pause", H, "on", why_="disk", now=now - 30)
            assert fixture.relay_plan(S0([t]), NAME, RS(), {})[0] == []
        finally:
            SW.drop("pause", NAME)
            SW.drop("pause", H)

    def hj(step, to, key=K, **kw):
        return dict(hjob(step, key, "running"), to=to, **kw)
    SW.put("pause", NAME, "on", why_="maint", now=now - 30)
    SW.put("pause", H, "on", why_="disk", now=now - 30)
    rs = dict(RS(), overrides_digest=relay.C.controls_digest(SW.site_doc(NAME, {w["name"]: w["id"] for w in M.workers(NAME)})))

    def wd(name, jl, s=None, dry=True):
        with patched(relay.jobs, jobs=lambda *a, **kw: jl):
            return relay.wind_down(s or S0([]), name, rs if name == NAME else None, {}, dry=dry)
    try:
        assert wd(NAME, [hj(proto.BACKUP, "site-slurm", sources=[NAME])])[0].endswith("1 backups running")
        assert wd(NAME, [hj(proto.BACKUP, "site-slurm")])[0].endswith("1 backups running")
        assert "would be paused" in wd(NAME, [hj(proto.BACKUP, "site-slurm", sources=["site-res"])])[0]
        assert wd(NAME, [hj(proto.ENV_BUILD, NAME, key="base")])[0].endswith("1 environment builds running")
        assert wd(H, [])[0].endswith("1 machines still pausing that return through the Store")
        assert "1 Store transfers of other machines running" in wd(H, [hj(relay.FETCH.step, "site-res")])[0]
        relay.events.add("relay", f"released {K}", key=K, site=NAME, kind=proto.EV_RETURNED)
        assert wd(NAME, [])[0].endswith("all 1 tasks recovered")
        assert wd(NAME, [], s=S0([mtask(K, assigned="site-res")]))[0].endswith("all 1 tasks recovered")
        ten = [f"D{i}_t/tr/0" for i in range(10)]
        for k in ten[:9] + ten[:9]:
            relay.events.add("relay", f"released {k}", key=k, site=NAME, kind=proto.EV_RETURNED)
        hub = S0([mtask(k, since=now, assigned="site-res" if k in ten[:4] else None) for k in ten[:9]] + [mtask(ten[9], since=now)])
        msg, al = wd(NAME, [], s=hub)
        assert msg.startswith(f"{M.label(NAME)} pausing: recovered 10/11"), msg
        assert al[proto.alert_id("site", NAME, "pausing")]["data"]["waits"] == {"check": [ten[9]]}, al
        assert "--restart" not in al[proto.alert_id("site", NAME, "pausing")]["msg"], al
        restarted = dict(S0([mtask(ten[9], since=now)]), controls=SW.Controls.read())
        assert "recovered 10/11" in wd(NAME, [], s=restarted)[0]
        relay.events.add("relay", f"released {ten[9]}", key=ten[9], site=NAME, kind=proto.EV_RETURNED)
        assert wd(NAME, [], s=S0([]))[0].endswith("all 11 tasks recovered")
        SW.drop("pause", NAME)
        msg, _ = wd(H, [], dry=False)
        assert msg.startswith(f"{M.label(H)} paused") and SW.pause(H)["state"] == proto.PAUSE_STATE[proto.PAUSE_DONE], msg
        SW.drop("pause", H)
    finally:
        SW.drop("pause", NAME)
        SW.drop("pause", H)
    ok("pausing: plan starts nothing there or through a paused Store; an unsent claim, an input copy and a never-queued send are"
       " withdrawn, a stopped or a resumed-but-stopped copy held for its return, an accepted one with no executor row kept; an input"
       " copy a worker holds left alone; a failed copy returns its progress first, is released with its failure kept (no automatic"
       " retry there), after taskq retry released plainly once its progress is back; a stopped one returns its progress and is released stopped; wind_down counts returns from relay events (a task taken elsewhere still counts), waits for"
       " backups by recorded sources (none recorded counts), environment builds, and for a Store pause other pauses and transfers;"
       " a pure Store pause completes; ten returns with one stuck count once each across a hub restart and replayed records")


def test_pause_store_blocker():
    """A pause whose copies must return through a Store that is paused itself names the Store's pause as what it waits for."""
    SW, K, H = relay.switches, "D1_x/tr/0", M.store()
    now = time.time()
    try:
        SW.put("pause", H, "on", why_="disk", now=now - 30)
        with patched(relay.jobs, jobs=lambda *a, **kw: []):
            assert relay.wind_down(S0([]), H, None, {})[0].startswith(f"{M.label(H)} paused")
            SW.put("pause", NAME, "on", why_="maint", now=now - 20)
            rs = dict(RS(dict(rtask(K, "stopped"), stopped=proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD))),
                      overrides_digest=relay.C.controls_digest(SW.site_doc(NAME, {w["name"]: w["id"] for w in M.workers(NAME)})))
            msg, al = relay.wind_down(S0([mtask(K)]), NAME, rs, keymap(K), dry=True)
        problem = al[proto.alert_id("site", NAME, "pausing")]
        assert f"taskq pause {H} --clear" in msg and problem["data"]["blocked_by"] == H, (msg, problem)
    finally:
        SW.drop("pause", NAME)
        SW.drop("pause", H)
    ok("a pause waiting to return copies through a paused Store names the Store's pause as its blocker")


def test_pause_failure_survives_release():
    """A failed copy on a pausing executor keeps its Hub failure record however its release happens: a drop whose release was
    lost (a hub restart between them) is released by the next pass's plan as a removed copy, and a copy already gone from the
    executor is withdrawn by stranded; both keep the failure until taskq retry, and the return is counted from the release's own
    transaction. After a taskq retry naming that failure, a release clears it."""
    os.makedirs(STORE, exist_ok=True)
    SW, tok, key = relay.switches, "pause-fail", SA.enqueue("D7_pf/tr/0")
    tail = dict(time="2026-11-27 08:00:00", occurred=1795766400.0, job="w9", log="x.log", machine=NAME,
                lines=["boom", "2026-11-27 08:00:00 " + proto.LOG_ENDED_FMT % (1, "after 3 s")])
    now = time.time()
    quiet = dict(retry_log=rlog([]), failures=lambda site, since: {})

    def hub():
        return dict(S0([]), taskq={Q: relay.taskq.local_status()})

    def returned():
        with HDB.reader() as db:
            return [r["key"] for r in relay.events.query(db, since=now - 60, site=NAME, source="relay", kind=proto.EV_RETURNED) if r["key"] == key]

    def claimed():
        SW.drop("pause", NAME)
        relay.taskq.ST().drop("failtail", key)
        rc = fixture.take(NAME, key, tok)
        assert not rc[0], rc
        assert relay.taskq.write_fail_tail(key, tail)
        SW.put("pause", NAME, "on", why_="maint", now=now - 30)
    try:
        claimed()
        st = keymap(key, claim_token=tok)
        st["keys"][NAME][key]["dropped"] = now - 10
        acts, problems = fixture.relay_plan(hub(), NAME, RS(), st)
        assert not acts and any("removal" in k for k in problems)
        assert not relay.taskq.release_assignment(NAME, key, tok) and returned() == []
        claimed()
        s = hub()
        with patched(relay.events, **quiet):
            acts, _ = fixture.relay_plan(s, NAME, RS(), {})
            back, _ = relay.stranded(relay.index_queue(s), {NAME: context(NAME, dict(rs=RS(), st={}, acts=acts))}, now)
        assert [(a["op"], a.get("unstaged"), a.get("token")) for a in back[NAME]] == [("withdraw", True, tok)], back
        relay.execute(NAME, back[NAME], s)
        assert relay.taskq.claim_info(key) is None and relay.taskq.fail_tail(key) == dict(tail, why=None)
        claimed()
        relay.events.add("taskq", f"taskq retry {key}", kind=proto.EV_RETRY_CLEAR, key=key,
                         data=dict(added=relay.taskq.find_task(key)["added"], failure=tail))
        assert relay.taskq.release_assignment(NAME, key, tok) is None and relay.taskq.fail_tail(key) is None
    finally:
        SW.drop("pause", NAME)
        relay.taskq.run(["rm", key])
    ok("pausing: a failed copy's Hub failure record survives a release in a later pass (a lost release after its drop, a copy"
       " already gone), each counted once from the release's own transaction; a release after taskq retry named that failure clears it")


def test_pause_after_cleanup():
    """Crash inside local settlement after executor removal and path cleanup, then plan from disk."""
    import pipeline
    tq, sw = relay.taskq, relay.switches
    Path(STORE).mkdir(exist_ok=True)
    root = Path(T, "gap")
    root.mkdir()
    (root / "pipeline.toml").write_text('[[step]]\ncommand="true"\nenv="base"\n[step.resources]\ngpu=true\n')
    assert not pipeline.execute(pipeline.parse(["--nice", "50", str(root)]))
    key = next(t["key"] for t in tq.read_tasks() if t["params"]["ws"] == str(root))
    tok, now = "gap", time.time()
    assert not fixture.take(NAME, key, tok)[0]
    assert proto.KEPT_FAILURE not in tq.claim_info(key)
    tail = dict(time=time.strftime("%F %T"), occurred=now, job="w9", log="x.log", machine=NAME, lines=["boom"])
    assert tq.write_fail_tail(key, tail)
    sw.put("pause", NAME, "on", why_="maintenance", now=now)
    spec = next(t["spec"] for t in tq.local_status()["tasks"] if t["key"] == key)
    rec = record(key, claim_token=tok, remote_added=now, staged=now, frozen=dict(version=1, store=spec))
    ST.update_state(lambda x: x.setdefault("keys", {}).setdefault(NAME, {}).update({key: rec}), "keys", site=NAME, key=key)

    def hub():
        return dict(S0([]), taskq={Q: tq.local_status()})

    def placements():
        return ST.load_state("keys", site=NAME, key=key)

    def plan(rs):
        actions, problems = fixture.relay_plan(hub(), NAME, rs, placements())
        assert not problems, problems
        return [a for a in actions if a["key"] == key]

    rs = RS(dict(rtask(key, "failed"), added=now, fail_tail=tail))
    fetch, = plan(rs)
    assert fetch["op"] == relay.FETCH.op
    ST.update_state(lambda x: ST.keys_of(x, NAME)[key].update(synced_failure=fetch["partial"]), "keys", site=NAME, key=key)
    drop, = plan(rs)
    assert drop["op"] == "drop"
    action = dict(drop, placement=relay.Placement.of(rec), added=now)
    with patch.object(tq.ST(), "claim_put", side_effect=OSError("full")) as write, patch.object(RM, "edit") as edit:
        relay.execute(NAME, [action], hub())
        write.assert_called_once()
        edit.assert_not_called()
        assert "drop_pending" not in ST.keys_of(placements(), NAME)[key]
    def while_pending(*args, **kwargs):
        # A second writer can enter during the remote call, but neither CLI can bypass the removal.
        for op in ("release", "missing"):
            p = subprocess.run([sys.executable, tq.__file__, op, "--worker", NAME, "--token", "-", key],
                               env=dict(os.environ, TASKQ_MACHINE=Q, TASKQ_QSTORE="db"),
                               input=tok + "\n", text=True, capture_output=True, timeout=10)
            assert p.returncode == tq.REFUSED and "removal still in progress" in p.stderr, (op, p.returncode, p.stderr)
            assert tq.claim_info(key) and not tq.ST().get("inputs", key)
        return RM.Edit("ok")

    with (patch.object(RM, "edit", side_effect=while_pending) as edit, patch.object(RM, "op", return_value=True) as clean,
          patch.object(relay.events, "record", side_effect=RuntimeError("interrupted")) as stopped):
        messages = relay.execute(NAME, [dict(drop, placement=relay.Placement.of(rec), added=now)], hub())
        assert stopped.called and edit.call_count == clean.call_count == 1, messages
    assert tq.claim_info(key)[proto.KEPT_FAILURE] == list(proto.failure_id(tail))
    sw.drop("pause", NAME)
    c = tq.ST().conn()
    c.execute("CREATE TEMP TRIGGER fail_retirement BEFORE DELETE ON placed BEGIN SELECT RAISE(ABORT, 'interrupt retirement'); END")
    with patch.object(RM, "op", side_effect=[{}, True]):
        messages = relay.execute(NAME, [dict(action, gone=True)], hub())
    c.execute("DROP TRIGGER fail_retirement")
    assert any("interrupt retirement" in m for m in messages) and tq.claim_info(key)
    assert not list(relay.events.query(c, key=key, site=NAME, kind=proto.EV_RETURNED))
    with patch.object(RM, "edit") as edit, patch.object(RM, "op", side_effect=lambda n, op, *a: {} if op == "states" else True):
        for i in range(3):
            acts = plan(RS())
            out, _ = assign(hub(), {NAME: dict(rs=RS(), st=placements(), acts=acts)}, placed={})
            assert all(a["op"] == "drop" for a in acts + out.get(NAME, []) if a["key"] == key), ops(acts)
            assert len(acts) == int(i == 0)
            for a in acts:
                assert ST.keys_of(placements(), NAME)[key]["dropped"]
                relay.execute(NAME, [dict(a, placement=relay.Placement.of(rec), gone=True)], hub())
        edit.assert_not_called()
    assert tq.claim_info(key) is None and key not in ST.keys_of(placements(), NAME)
    assert next(t["state"] for t in tq.local_status()["tasks"] if t["key"] == key) == proto.S_FAILED
    assert proto.failure_id(tq.fail_tail(key)) == proto.failure_id(tail)
    with HDB.reader() as db:
        assert len(list(relay.events.query(db, key=key, site=NAME, kind=proto.EV_RETURNED))) == 1
    other = next(n for n in M.executors() if n != NAME and M.is_exec(n))
    assert fixture.take(NAME, key, "next")[0] and fixture.take(other, key, "next")[0]
    assert not tq.run(["retry", key])[0] and not fixture.take(other, key, "next")[0]
    assert not tq.release_assignment(other, key, "next")
    tq.run(["rm", key])
    ok("interrupted return after cleanup: no redispatch, original failure, exactly one return, only retry unblocks")


def test_pause_failure_decision():
    """The pass that removes a failed copy from a pausing executor decides then whether its release keeps the failure. The Hub
    stops between the confirmed removal and the release; the next pass redoes the release with that decision whatever became of
    the pause meanwhile (kept, cleared, expired, set again). Only a taskq retry naming that failure frees it."""
    os.makedirs(STORE, exist_ok=True)
    SW, tq = relay.switches, relay.taskq
    tail = dict(time="2026-11-27 08:00:00", occurred=1795766400.0, job="w9", log="x.log", machine=NAME,
                lines=["boom", "2026-11-27 08:00:00 " + proto.LOG_ENDED_FMT % (1, "after 3 s")])
    other = next(n for n in M.executors() if n != NAME and M.is_exec(n))

    class HubStopped(BaseException):
        pass

    def hub():
        return dict(S0([]), taskq={Q: tq.local_status()})

    def state(key):
        return next(x["state"] for x in tq.local_status()["tasks"] if x["key"] == key)

    def retries(key):
        with HDB.reader() as db:
            return len([r for r in relay.events.query(db, since=0, site=NAME, kind=proto.EV_RETRY) if r["key"] == key])

    def plan_back(key, st, row):
        with patched(relay.events, failures=lambda site, since: {}):
            acts, _ = fixture.relay_plan(hub(), NAME, RS(row), st)
            assert ops(acts) == [(relay.FETCH.op, key)], acts
            st["keys"][NAME][key]["synced_failure"] = acts[0]["partial"]
            ST.update_state(lambda x: ST.keys_of(x, NAME)[key].update(synced_failure=acts[0]["partial"]), "keys", site=NAME, key=key)
            acts, _ = fixture.relay_plan(hub(), NAME, RS(row), st)
        assert acts[0]["synced"] == st["keys"][NAME][key]["synced_failure"], acts
        return acts

    key, tok = SA.enqueue("D7_pd/tr/refused"), "pdr"
    try:
        assert not fixture.take(NAME, key, tok)[0]
        assert tq.write_fail_tail(key, tail)
        SW.put("pause", NAME, "on", why_="maint", now=time.time() - 30)
        st = keymap(key, claim_token=tok)
        ST.update_state(lambda x: x.setdefault("keys", {}).setdefault(NAME, {}).update(st["keys"][NAME]), "keys", site=NAME, key=key)
        acts = plan_back(key, st, dict(rtask(key, "failed"), fail_tail=tail))
        action = dict(acts[0], placement=relay.Placement(tok, 10.0))
        with patch.object(RM, "edit", return_value=RM.Edit("refused")) as edit:
            relay.execute(NAME, [action], hub())
            edit.assert_called_once()
            assert proto.KEPT_FAILURE not in tq.claim_info(key)
            SW.drop("pause", NAME)
            relay.execute(NAME, [action], hub())
            edit.assert_called_once()
        assert not tq.release_assignment(NAME, key, tok) and tq.fail_tail(key) is None
        assert not fixture.take(NAME, key, tok)[0]
        assert tq.write_fail_tail(key, dict(tail, job=None))
        assert tq.release_assignment(NAME, key, tok) and tq.claim_info(key)
        assert tq.write_fail_tail(key, tail)
        tq.ST().claim_put(key, dict(tq.claim_info(key), kept_failure=list(proto.failure_id(tail))))
        acts, problems = fixture.relay_plan(hub(), NAME, RS(), {})
        assert not acts and problems
        with raises(RT.RelayError):
            RT.stage(NAME, key, token=tok)
        ST.update_state(lambda x: ST.keys_of(x, NAME).pop(key, None), "keys", site=NAME, key=key)
        assert tq.release_assignment(NAME, key, tok)
    finally:
        SW.drop("pause", NAME)
        tq.ST().claim_drop(key)
        tq.run(["rm", key])
    ok("refusal resets decision, obsolete pause cannot delete, incomplete failure or missing placement blocks release and stage")

    for i, between in enumerate(("keep", "clear", "expire", "repause", "retry")):
        key, tok = SA.enqueue(f"D7_pd/tr/{i}"), f"pd{i}"
        try:
            assert not fixture.take(NAME, key, tok)[0]
            assert tq.write_fail_tail(key, tail)
            now = time.time()
            SW.put("pause", NAME, "on", why_="maint", now=now - 30, until=now + 2 if between == "expire" else None)
            st = keymap(key, claim_token=tok)
            ST.update_state(lambda x: x.setdefault("keys", {}).setdefault(NAME, {}).update(st["keys"][NAME]), "keys", site=NAME, key=key)
            acts = plan_back(key, st, dict(rtask(key, "failed"), fail_tail=tail))
            assert ops(acts) == [("drop", key)] and "failure kept" in acts[0]["release"], acts

            with (patch.object(RM, "edit", return_value=RM.Edit("ok")),
                  patch.object(RM, "op", side_effect=HubStopped), raises(HubStopped)):
                relay.execute(NAME, [dict(acts[0], placement=relay.Placement(tok, 10.0))], hub())
            assert (tq.claim_info(key) or {}).get("assigned") == NAME and tq.fail_tail(key), tq.claim_info(key)
            if between in ("clear", "repause", "retry"):
                SW.drop("pause", NAME)
            if between == "expire":
                time.sleep(max(0, now + 2.2 - time.time()))
            if between == "repause":
                SW.put("pause", NAME, "on", why_="again", now=time.time() - 5)
            if between == "retry":
                assert not tq.run(["retry", key])[0]
            st = ST.load_state("keys", site=NAME, key=key)
            assert ST.keys_of(st, NAME)[key].get("dropped"), st
            with patched(relay.events, failures=lambda site, since: {}):
                acts, _ = fixture.relay_plan(hub(), NAME, RS(), st)
            assert [(a["op"], a.get("gone")) for a in acts] == [("drop", True)], acts
            with patch.object(RM, "op", side_effect=[{}, True]):
                msgs = relay.execute(NAME, [dict(acts[0], placement=relay.Placement(tok, 10.0))], hub())
            assert tq.claim_info(key) is None, (between, msgs)
            took = fixture.take(other, key, "next")[0] == 0
            if between == "retry":
                assert tq.fail_tail(key) is None and took, (between, tq.fail_tail(key))
            else:
                assert proto.failure_id(tq.fail_tail(key)) == proto.failure_id(tail), (between, tq.fail_tail(key), msgs)
                assert state(key) == proto.S_FAILED and not took and retries(key) == 0, (between, state(key))
        finally:
            SW.drop("pause", NAME)
            ST.update_state(lambda x: ST.keys_of(x, NAME).pop(key, None), "keys", site=NAME, key=key)
            tq.release_assignment(other, key, "next")
            tq.run(["rm", key])
    ok("pausing: a failed copy's release redone after a Hub stop between its confirmed removal and the release keeps the failure"
       " the removing pass decided, whether the pause was kept, cleared, expired or set again before it (no retry, the next pass"
       " cannot take it); after a taskq retry naming that failure it is free")


def test_release_clears_failure():
    """Outside a pause of the machine it failed on, a release clears the Hub failure record: a stopped task resumed, or a failed
    task moved, can be taken by another executor."""
    os.makedirs(STORE, exist_ok=True)
    SW, tq, key, tok = relay.switches, relay.taskq, SA.enqueue("D7_np/tr/0"), "np"
    tail = dict(time="2026-11-27 08:00:00", occurred=1795766400.0, job="w9", log="x.log", machine=NAME,
                lines=["boom", "2026-11-27 08:00:00 " + proto.LOG_ENDED_FMT % (1, "after 3 s")])
    other = next(n for n in M.executors() if n not in (NAME, "site-res"))

    def failed():
        assert not fixture.take(NAME, key, tok)[0]
        assert tq.write_fail_tail(key, tail)
    try:
        for pause in (None, other):
            if pause:
                SW.put("pause", pause, "on", why_="maint", now=time.time() - 30)
            failed()
            assert not tq.run(["stop", key])[0]
            assert tq.release_assignment(NAME, key, tok) is None and tq.fail_tail(key) is None, (pause, tq.fail_tail(key))
            assert not tq.run(["resume", key])[0]
            assert not fixture.take("site-res", key, "t2")[0]
            assert (tq.claim_info(key) or {}).get("assigned") == "site-res", tq.claim_info(key)
            assert tq.release_assignment("site-res", key, "t2") is None
            failed()
            assert tq.release_assignment(NAME, key, tok) is None and tq.fail_tail(key) is None
            assert not fixture.take("site-res", key, "t3")[0]
            assert tq.release_assignment("site-res", key, "t3") is None
        failed()
        SW.put("pause", NAME, "on", why_="maint", now=time.time() - 30)
        assert tq.write_fail_tail(key, dict(tail, machine="site-res"))
        assert tq.release_assignment(NAME, key, tok) is None and tq.fail_tail(key) is None
        SW.drop("pause", NAME)
        failed()
        SW.put("pause", NAME, "on", why_="maint", now=time.time() - 30)
        assert not fixture.lease(["release", "--worker", NAME, key], tok)[0]
        assert not tq.claim_info(key) and tq.fail_tail(key) == dict(tail, why=None), tq.fail_tail(key)
        ok("the CLI release of a Hub assignment keeps a failure copied from that machine while its pause is in force, as the pass does")
    finally:
        SW.drop("pause", NAME)
        SW.drop("pause", other)
        tq.run(["rm", key])
    ok("a release outside a pause of the failure's machine clears the failure: stop then resume, or a move, runs it elsewhere")


def test_pause_store_transfer():
    """A pausing Store that is also an executor is not marked paused while a Store transfer runs: not when another executor
    finished after it in the same pass starts a fetch into it, and not when a job starts between its check and the hub queue
    lock, nor while another machine's finished results still have to reach it (a fetch due, or failed awaiting its retry). A fetch
    into a pausing Store is still planned. A dry run prints the pause's progress and changes nothing."""
    SW, K = relay.switches, "D1_x/tr/0"
    P, F = M.executors()[0], NAME
    now = time.time()
    hub_jobs, order = [], []
    fetch = hjob(relay.FETCH.step, K, "running")

    def prepared(s, n, dry, wanted=None):
        return dict(rs=rs if n == P else RS(), notes=[], wse={}, observed=time.time(), stuck={}, acts=[], st={}, rt={}, view={})

    def execute(name, acts, s, **kw):
        order.append(name)
        if name == F:
            hub_jobs.append(fetch)
        return []
    SW.put("pause", P, "on", why_="disk", now=now - 30)
    rs = dict(RS(), overrides_digest=relay.C.controls_digest(SW.site_doc(P, {w["name"]: w["id"] for w in M.workers(P)})))
    pausing = proto.PAUSE_STATE[proto.PAUSE_ON]
    try:
        with patch.object(M, "store", return_value=P), patched(relay.jobs, jobs=lambda *a, **kw: list(hub_jobs)), \
                patched(relay, prepare=prepared, reconcile=lambda s, n, c, *a: c, project_report=lambda *a: None,
                        pass_blocking=lambda *a: {}, assign=lambda s, ctxs, stuck, placed, dry: ({}, {}),
                        push_switches=lambda *a, **kw: ([], {}), job_fate=lambda *a, **kw: ([], {}),
                        plan_worker_start=lambda *a, **kw: ([], "", {}), submit=lambda *a: ([], {}), execute=execute):
            lines, _ = relay.run_all(dict(ok={M.hub(): True}, taskq={Q: dict(enabled=True, tasks=[])}), dry=True)
            assert f"{M.label(P)} would be paused: all 0 tasks recovered" in lines and not order, lines
            assert SW.pause(P)["state"] == pausing, SW.pause(P)
            relay.run_all(dict(ok={M.hub(): True}, taskq={Q: dict(enabled=True, tasks=[])}))
            assert order.index(P) < order.index(F), order
            assert SW.pause(P)["state"] == pausing, SW.pause(P)
            hub_jobs.clear()
            reads = iter([[], [fetch]])
            with patched(relay.jobs, jobs=lambda *a, **kw: next(reads)):
                msg, _ = relay.wind_down(S0([]), P, rs, {})
            assert "checking again next pass" in msg and SW.pause(P)["state"] == pausing, msg
            acts, _ = fixture.relay_plan(S0([mtask(K, state="done")]), F, RS(rtask(K, "done")), keymap(K))
            assert ops(acts) == [("fetch", K)], acts
            done, st = mtask(K, state="done"), keymap(K, claim_token="tok")
            sites = {F: dict(time=time.time(), tasks=relay.site_view(F, RS(rtask(K, "done")), st))}
            for j in ([], [hjob(relay.FETCH.step, K, "failed", ended=time.time() - 5)]):
                with patched(relay.jobs, jobs=lambda *a, **kw: list(j)), patched(relay.ST, load_state=lambda *a, **kw: st), \
                        patched(relay.ST.HS, view_sites=lambda: (sites, {})):
                    msg, _ = relay.wind_down(S0([done]), P, rs, {})
                assert "1 results of other machines still to reach the Store" in msg and SW.pause(P)["state"] == pausing, msg
            msg, _ = relay.wind_down(S0([]), P, rs, {})
            assert msg.startswith(f"{M.label(P)} paused"), msg
    finally:
        SW.drop("pause", P)
    ok("pausing Store that is also an executor: a fetch into it started later in the same pass, or between its check and the"
       " hub queue lock, or results still due from another machine, keep it pausing; fetches into it are still planned; a dry run"
       " prints its progress; with none running or due it completes")


def test_stranded():
    """A task claimed for an executor where no worker can run it (every worker of its kind drained with no end time, none of its
    kind) for proto.STRANDED_WAIT: handed back when it waits there with no progress, else a problem naming the move command;
    drains with an end time wait for it. On a pausing executor every task comes back: withdrawn when it never ran, held for its
    partial return otherwise."""
    SW, K, H = relay.switches, "D1_x/tr/0", 3600
    now = time.time()
    W = proto.STRANDED_WAIT

    def run(mt, rs=None, st=None, name=NAME, acts=(), src=None):
        s = S0(mt)
        s["src"].update(src or {})
        ctxs = {name: dict(rs=RS(rtask(K, "free")) if rs is None else rs, st=keymap(K, name=name, claim_token="tok") if st is None else st, acts=list(acts))}
        back, stuck = relay.stranded(relay.index_queue(s), {name: context(name, ctxs[name])}, now)
        return {n: [(a["op"], a["key"], a.get("why", "")) for a in v] for n, v in back.items()}, stuck

    def drain(target, ago, until=None):
        SW.put("drain", target, "soft", until=until, why_="card broken", now=now - ago)
    old = mtask(K, since=now - W - 2 * H, claim_token="tok")
    sid = proto.alert_id("site", NAME, "stranded", K)
    with sites_as({}):
        back, stuck = run([old])
        assert back == {} and stuck == {}, (back, stuck)
        drain(NAME, W + H)
        back, stuck = run([old])
        assert [x[:2] for x in back[NAME]] == [("withdraw", K)] and stuck == {}, (back, stuck)
        assert "every gpu worker on" in back[NAME][0][2] and "card broken" in back[NAME][0][2] and "handed back to the hub queue" in back[NAME][0][2], back
        unseen = dict(old, claim_token="unpublished")
        back, _ = run([unseen], RS(), {})
        assert [a[0] for a in back[NAME]] == ["withdraw"], back
        snapshot = relay.index_queue(S0([unseen], [hjob("relay_stage", K, "running")]))
        assert relay.stranded(snapshot, {NAME: context(NAME, dict(rs=RS(), st={}))}, now) == ({}, {})
        ok("a permanent drain can return an unpublished assignment only after staging is inactive")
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
                        (None, {"hub": dict(tasks={K: dict(runs=[dict(epochs_done=1)])})})]:
            back, stuck = run([old], rs, src=src)
            msg = stuck.get(sid, {}).get("msg", "")
            assert back == {} and list(stuck) == [sid] and f"taskq move {K} --to site-res --restart; it can also go to site-slurm)" in msg \
                and f"taskq drain {NAME} --clear" in msg and "half-done" in msg, (back, stuck)
            assert stuck[sid]["data"]["drained"] == [NAME] and stuck[sid]["data"]["to"] == ["site-res", "site-slurm"], stuck
        ok("stranded: a half-done one (progress over there or on the store) is not handed back: problem site:<executor>:stranded:<key>"
           " naming the drain to clear and taskq move <key> --to <executor> --restart")
        SW.drop("drain", NAME)
        cpu = dict(old, spec=dict(old["spec"], device="cpu"))
        back, stuck = run([cpu])
        assert [x[:2] for x in back[NAME]] == [("withdraw", K)] and "no cpu worker" in back[NAME][0][2], back
        assert run([dict(cpu, since=now - H)]) == ({}, {})
        _, stuck = run([cpu], RS(rtask(K, "free"), tasks={K: dict(runs=[dict(epochs_done=1)])}))
        assert stuck[sid]["msg"].startswith(f"{K} is half-done on") and "no cpu worker. Start it over elsewhere (taskq move" in stuck[sid]["msg"] \
            and "drain" not in stuck[sid]["msg"], stuck
        large = dict(old, spec=dict(old["spec"], res=dict(mem="100G")))
        back, _ = run([large])
        assert "mem needs 102400 MB memory, only 61440" in back[NAME][0][2], back
        q = next(iter(M.machine(NAME)["jobs"]["gpu"]["qos"]))
        assert not topup(NAME, dict(taskq=dict(tasks=[dict(large, state="free")])), run=lambda n, c: (0, f"QOS|{q}|10|0\n", ""))[0]
        R2 = "site-res"
        ok("stranded: a staged task too large for every worker is handed back without restarting idle workers")
        res = mtask(K, assigned=R2, since=now - W - 2 * H, claim_token="tok")
        drain(f"{R2}/gpu1", W + H)
        assert run([res], name=R2) == ({}, {})
        drain(f"{R2}/gpu0", W + H)
        back, _ = run([res], name=R2)
        assert [x[:2] for x in back[R2]] == [("withdraw", K)], back
        drain(R2, W + H, until=now + H)
        back, _ = run([res], name=R2)
        assert [x[:2] for x in back[R2]] == [("withdraw", K)], back
        SW.drop("drain", f"{R2}/gpu0")
        assert run([res], name=R2) == ({}, {})
        SW.drop("drain", R2)
        ok("stranded: a timed machine drain over worker drains with no end does not open those workers at its end; one worker it"
           " alone closes opens then")
        SW.drop("drain", f"{R2}/gpu1")
        ok("stranded: also when the executor has no worker of the task's kind, or every worker of that kind is drained one by one; one"
           " drained worker among several is not enough")
        vram = dict(res, spec=dict(res["spec"], res=dict(gpu_mem=48)))
        cards = [dict(index=0, total=24576), dict(index=1, total=24576)]
        assert run([vram], RS(rtask(K, "free")), name=R2) == ({}, {})
        back, _ = run([vram], RS(rtask(K, "free"), cards=cards), name=R2)
        assert [x[:2] for x in back[R2]] == [("withdraw", K)] and "gpu_mem" in back[R2][0][2], back
        ok("stranded: a task sent while card memory was unproven is handed back once the executor's report proves its cards too small")
        big = dict(res, spec=dict(res["spec"], res=dict(mem="64G")))

        def usage(sampled=now, mem=32768, code="limits"):
            return [dict(worker=w["id"], sampled=sampled, scanned=sampled, idle_since=now - 600, refused=dict(code=code, n=1), mem_limit=mem)
                    for w in M.workers(R2, "gpu")]
        assert run([big], RS(rtask(K, "free"), now=now), name=R2) == ({}, {})
        back, _ = run([big], RS(rtask(K, "free"), now=now, worker_usage=usage()), name=R2)
        assert [x[:2] for x in back[R2]] == [("withdraw", K)] and "mem needs 65536 MB memory, only 32768" in back[R2][0][2], back
        assert run([big], RS(rtask(K, "free"), now=now, worker_usage=usage(sampled=now - proto.WORKER_USAGE_FRESH - 1)), name=R2) == ({}, {})
        assert run([big], RS(rtask(K, "free"), now=now, worker_usage=usage()[:1]), name=R2) == ({}, {})
        back, _ = run([big], RS(rtask(K, "free"), now=now, worker_usage=usage(mem=None, code="unproven")), name=R2)
        assert [x[:2] for x in back[R2]] == [("withdraw", K)] and "not proven" in back[R2][0][2], back
        ok("stranded: a task every worker of the executor refuses, measured too small in a fresh report or unproven past the stall"
           " window, is handed back; a stale report or one worker's alone keeps it")
        young = dict(old, since=now - 60)
        for until in (None, now + H):
            SW.put("pause", NAME, "on", until=until, why_="maintenance", now=now - 60)
            back, stuck = run([young])
            assert [x[:2] for x in back[NAME]] == [("withdraw", K)] and "is pausing (maintenance" in back[NAME][0][2] and not stuck, (back, stuck)
            back, _ = run([young], RS(rtask(K, "free"), tasks={K: dict(runs=[dict(epochs_done=3)])}))
            assert [x[:2] for x in back[NAME]] == [("rhold", K)], back
            back, _ = run([young], RS(rtask(K, proto.S_STALE)))
            assert [x[:2] for x in back[NAME]] == [("rhold", K)], back
            for state in (proto.S_STOPPED, proto.S_INPUT):
                back, _ = run([young], RS(rtask(K, state)))
                want = "rhold" if state == proto.S_STOPPED else "withdraw"
                assert [x[:2] for x in back[NAME]] == [(want, K)], (state, back)
                back, _ = run([young], RS(rtask(K, state), tasks={K: dict(runs=[dict(epochs_done=1)])}))
                assert [x[:2] for x in back[NAME]] == [("rhold", K)], (state, back)
            assert run([young], RS(dict(rtask(K, "stopped"), stopped=proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD)))) == ({}, {})
            assert run([young], RS(rtask(K, proto.S_INPUT, "1"))) == ({}, {})
            assert run([young], RS(rtask(K, "claimed", "1"))) == ({}, {})
            back, _ = run([dict(young, claim_token="unpublished")], RS(), {})
            assert [x[:2] for x in back[NAME]] == [("withdraw", K)], back
            SW.drop("pause", NAME)
        SW.put("pause", NAME, "on", why_="maintenance", now=now - 60)
        snapshot = relay.index_queue(S0([young], [hjob("relay_stage", K, "running")]))
        back, _ = relay.stranded(snapshot, {NAME: context(NAME, dict(rs=RS(), st={}))}, now)
        assert [(a["op"], a["unstaged"], a["transfer"]) for a in back.get(NAME, [])] == [("withdraw", True, (7, None))], back
        fetching = relay.index_queue(S0([young], [hjob("relay_fetch", K, "running")]))
        assert relay.stranded(fetching, {NAME: context(NAME, dict(rs=RS(rtask(K, "free")), st=keymap(K, name=NAME, claim_token="tok")))}, now) == ({}, {})
        assert relay.stranded(relay.index_queue(S0([young])), {}, now) == ({}, {})
        SW.drop("pause", NAME)
        ok("stranded: on a pausing executor (timed or not) every task comes back at once by the one return path: unstarted ones withdrawn,"
           " half-done or interrupted copies held for a partial fetch (rhold), an unpublished claim withdrawn unstaged; not a copy a"
           " worker still runs or holds, one being fetched, or one on an executor not read this pass")
        drain(NAME, W + H)
        with patched(relay.RM, store_op=lambda what, data, **kw: {}):
            out, _ = assign(S0([old]), {NAME: dict(rs=RS(rtask(K, "free")), st=keymap(K, claim_token="tok"))}, {}, {})
            assert [(a["op"], a["key"]) for a in out[NAME]] == [("withdraw", K)], out
            st0 = S0([old])
            st0["taskq"][Q]["enabled"] = False
            assert assign(st0, {NAME: dict(rs=RS(rtask(K, "free")), st=keymap(K, claim_token="tok"))}, {}, {})[0] == {}
        SW.drop("drain", NAME)
        ok("stranded: assign adds the hand-back to that executor's actions (drop, then release: the usual release machinery); nothing"
           " while the hub queue is off")


def test_decision_safety():
    """An executor whose own queue refuses claims gets no new work; a resume or retry rechecks live controls just before it is
    sent; a refused resume keeps its reason for that claim only; copies whose claim moved are stopped and removed; a worker window
    is not a pause."""
    import taskstate
    from datetime import datetime
    SW, K, K2 = relay.switches, "D1_x/tr/0", "D2_y/tr/0"
    cand = mtask(K2, "free", None, nice=3, order=2)
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})):
        for refusing, code in ((dict(paused=True), "claims_refused"), (dict(unreadable_rows=2), "unreadable_rows")):
            rs = RS()
            rs["taskq"].update(refusing)
            assert relay.refill.claim_refusal(rs)["code"] == code and relay.refill.claim_refusal(RS()) is None
            placed = {}
            out, why = assign(S0([cand]), {NAME: dict(rs=rs, st={})}, {}, placed)
            assert not out[NAME] and (NAME, relay.refill.claim_refusal(rs)) in placed["tasks"][K2]["by_site"], placed
            out, _ = assign(S0([cand]), {NAME: dict(rs=rs, st={}), "site-slurm": dict(rs=RS(), st={})}, {}, {})
            assert not out[NAME] and ops(out["site-slurm"]) == [("take", K2)], out
            resume = dict(rs=dict(rs, taskq=dict(rs["taskq"], tasks=[rtask(K, "stopped")])), st=keymap(K), acts=[relay.Candidate(NAME, None, op="rresume", key=K)])
            placed = {}
            out, _ = assign(S0([mtask(K)]), {NAME: resume}, {}, placed)
            assert not out[NAME] and placed["tasks"][K]["kind"] == "refusing", (out, placed)
        free = dict(rtask(K2, "free"), spec=dict(cand["spec"]))
        d = relay.refill.demand(NAME, RS(free, paused=True), drains={})
        assert d.refusing and not d.waiting and not d.active, d
    ok("an executor whose queue refuses claims (format refusal, unreadable rows) gets no take and no resume; another healthy"
       " executor still takes the task")

    sent = []
    planned = mtask(K)
    acts = [dict(op="rresume", key=K, added=900.0, stopped="x"), dict(op="forget", key=K, added=900.0, failure={}, why="w")]
    with patched(relay.RM, edit=lambda n, cmd, key, **kw: (sent.append(cmd), RM.Edit("ok"))[1]), \
            patched(relay, remote_edit_current=lambda *a: True), \
            patched(relay.taskq, clear_mark=lambda *a: None, claim_info=lambda k: dict(assigned=NAME, token="tok")), \
            patched(relay.events, add=lambda *a, **kw: None):
        for target, value in ((NAME, "soft"), (NAME, "on"), (f"{NAME}/gpu", "soft")):
            SW.put("drain", target, value, why_="maintenance")
            msgs = relay.execute(NAME, acts, S0([planned]))
            SW.drop("drain", target)
            assert not sent and all("maintenance" in m and "did not" in m for m in msgs), (target, msgs)
        SW.put("pause", NAME, "on", why_="away")
        msgs = relay.execute(NAME, acts[:1], S0([planned]))
        SW.drop("pause", NAME)
        assert not sent and "paus" in msgs[0], msgs
        SW.put("pause", NAME, "on", why_="away")
        with patched(relay.jobs, add=lambda *a, **kw: 1 / 0):
            msgs = relay.execute(NAME, [dict(op="envbuild", key="env base", envs=["base"])], S0([planned]))
        SW.drop("pause", NAME)
        assert "did not start the build" in msgs[0] and "away" in msgs[0], msgs
        relay.execute(NAME, acts, S0([planned]))
        assert sent == ["resume", "forget"], sent
    ok("a resume or retry planned before a drain or pause is not sent once the control is on (the same check as a new take); an"
       " environment build planned before a pause is not started")

    hub = [mtask(K)]
    drained = dict(rs=RS(rtask(K, "stopped")), st=keymap(K), acts=[relay.Candidate(NAME, None, op="rresume", key=K)])
    with sites_as({}):
        placed = {}
        out, _ = assign(drained_s(S0(hub), {NAME: dict(why="maintenance")}), {NAME: drained}, {}, placed)
    d = placed["tasks"][K]
    assert not out[NAME] and d["op"] == "wait" and d["claim"] == dict(site=NAME, since=hub[0]["since"]), d
    with patch.object(HS, "put_site") as put:
        relay.write_status(NAME, RS(rtask(K, "stopped")), keymap(K))
    sites = {NAME: dict(put.call_args.args[1], time=time.time())}

    def row(task, decision=d):
        return taskstate.compute([task], sites, datetime.now(), placement=dict(t=time.time(), tasks={K: dict(decision, added=task.get("added"))}))[K]
    r = row(dict(hub[0], added=900.0))
    assert r["word"] == taskstate.STOPPED and r["placement"]["kind"] == "drained", r
    for other in (dict(hub[0], added=900.0, since=hub[0]["since"] + 1), dict(hub[0], added=900.0, assigned="site-res")):
        assert "placement" not in row(other), other
    assert "placement" not in taskstate.compute([dict(hub[0], added=901.0)], sites, datetime.now(),
                                                placement=dict(t=time.time(), tasks={K: dict(d, added=900.0)}))[K]
    with patch.object(HS, "put_site") as put:
        relay.write_status(NAME, RS(rtask(K, "free")), keymap(K))
    assert "placement" not in taskstate.compute([dict(hub[0], added=900.0)], {NAME: dict(put.call_args.args[1], time=time.time())},
                                                datetime.now(), placement=dict(t=time.time(), tasks={K: dict(d, added=900.0)}))[K]
    ok("a resume refused by a drain keeps its reason for the same submission and claim; another claim, executor or submission,"
       " or a copy that is running again, does not inherit it")

    now = time.time()
    st = keymap(K, claim_token="tok")
    for hub_row in (mtask(K, "claimed", "site-res", claim_token="new"), mtask(K, "free", assigned=None)):
        acts, stuck = fixture.relay_plan(S0([hub_row]), NAME, RS(rtask(K, "free")), st)
        assert ops(acts) in ([("drop", K)], [("rstop", K)]) and not stuck, (hub_row, acts)
        assert not {a["op"] for a in acts} & {"rresume", "forget", "stage", "take"}
        assert relay.unsafe_worker_targets(relay.index_queue(S0([hub_row])), NAME, RS(rtask(K, "free")), st) == [K]
        subs, why, problems = relay.plan_worker_start(relay.index_queue(S0([hub_row])), NAME, RS(rtask(K, "free")), st, drains={})
        assert not subs and "without matching Hub authorization" in why and problems, why
        acts, _ = fixture.relay_plan(S0([hub_row]), NAME, RS(rtask(K, "claimed", "9")), st)
        assert ops(acts) == [("rstop", K)], acts
    moved = mtask(K, "claimed", "site-res", claim_token="new", added=500.0)
    edits = []
    with patched(relay.RM, edit=lambda n, cmd, key, **kw: (edits.append((cmd, key, kw)), RM.Edit("ok"))[1]), \
            patched(relay.taskq, claim_info=lambda k: dict(assigned="site-res", token="new"), find_task=lambda k: moved,
                    stopped_info=lambda k, strict=False: None):
        msgs = relay.execute(NAME, [dict(op="rstop", key=K, added=900.0)], S0([moved]))
        assert edits == [("stop", K, dict(added=900.0))], (edits, msgs)
        edits.clear()
        with patched(relay.taskq, claim_info=lambda k: dict(assigned=NAME, token="newer")):
            msgs = relay.execute(NAME, [dict(op="rstop", key=K, added=900.0)], S0([moved]))
        assert not edits and "outdated" in msgs[0], msgs
    dropped = []
    with patched(RT, drop_remote=lambda name, key, **kw: dropped.append((name, key)) or None):
        msgs = relay.execute(NAME, [dict(op="drop", key=K, placement=relay.Placement.of(st["keys"][NAME][K]), gone=False)], S0([moved]))
    assert dropped == [(NAME, K)], (dropped, msgs)
    ok("a copy of an earlier claim (released or moved meanwhile) is not run there: no resume, retry or new worker while it could be claimed;"
       " it is stopped if running and removed (the stop only while the hub claim is still where it moved)")

    R2 = "site-res"
    half = mtask(K, assigned=R2, since=now - proto.STRANDED_WAIT - 3600, claim_token="tok")
    for w in ("gpu0", "gpu1"):
        SW.put("drain", f"{R2}/{w}", "on", until=now + 3600, why_="outside its window", who=proto.WINDOW_BY, automatic=True,
               now=now - proto.STRANDED_WAIT - 3600)
    try:
        ctx = context(R2, dict(rs=RS(rtask(K, "stopped"), tasks={K: dict(runs=[dict(epochs_done=1)])}), st=keymap(K, name=R2), acts=[]))
        back, stuck = relay.stranded(relay.index_queue(S0([half])), {R2: ctx}, now)
        assert back == {} and stuck == {}, (back, stuck)
        with sites_as({R2: dict(tasks={K: dict(ran=True)})}):
            assert relay.refill.holders({}, HS.site_records()) == {K: [R2]}
    finally:
        for w in ("gpu0", "gpu1"):
            SW.drop("drain", f"{R2}/{w}")
    ok("a worker window drain: a half-done task there is neither handed back nor opened to other executors")


def test_nobody():
    """Tasks in the hub queue assigned to a name that is not an executor (left after a rename or removal): feed:nobody with the
    recovery advice, from run_all even when nothing else runs."""
    ct = lambda key, state, w: dict(key=key, state=state, assigned=w)  # noqa: E731
    q_ = dict(tasks=[ct("a/x/0", "claimed", "gone-host"), ct("a/x/1", "claimed", "site-res"), ct("a/x/3", "done", "old")])
    nb = relay.nobody(q_)
    assert list(nb) == ["feed:nobody:gone-host"] and "restore gone-host" in nb["feed:nobody:gone-host"]["msg"] \
        and "a/x/0" in nb["feed:nobody:gone-host"]["msg"] and nb["feed:nobody:gone-host"]["data"] == dict(worker="gone-host", n=1, keys=["a/x/0"]), nb
    assert relay.nobody(None) == {}
    _, stuck = relay.run_all({"ok": {}, "taskq": {M.hub(): q_}}, dry=True)
    assert list(stuck) == ["feed:nobody:gone-host"], stuck
    ok("assigned to a name that is not an executor: feed:nobody with worker, n, keys and recovery advice; executors and done tasks not reported")


def test_held_by():
    """Half-done tasks return to their original machine: use what was read this pass and at the last pass for the rest; open
    them up when that machine is not an executor; a paused one (not read) keeps what was read last."""
    other = next(n for n in M.executors() if n != NAME)
    with sites_as({other: {"tasks": {"h/x": {"ran": True}, "h/y": {}}}, NAME: {"tasks": {"h/old": {"ran": True}}},
                   "gone-site": {"tasks": {"h/z": {"ran": True}}}}):
        with patched(relay, site_view=lambda n, rs, st: {"h/me": {"ran": True}}):
            h = relay.held_all(dict(controls=LiveControls()), {NAME: dict(rs={}, st={}, view={"h/me": {"ran": True}})})
            assert h == {"h/x": [other], "h/me": [NAME]}, h
            with paused_as(other):
                assert relay.held_all(dict(controls=LiveControls()), {NAME: dict(rs={}, st={}, view={"h/me": {"ran": True}})}) == h
            assert relay.held_all(dict(controls=LiveControls()), {NAME: dict(rs=None, st={})}) == {"h/x": [other], "h/old": [NAME]}
    ok("half-done tasks return to their original machine: use this pass's read (or the last one when unreadable); a paused machine keeps them; open them up when the machine is gone from the table")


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


def test_capacity_without_display():
    """Case 3: the hardware the dispatch rules on arrives with every status reading, whether or not the hub serves the web console."""
    out = "0, NVIDIA A, 3, 1000, 24576, 40\n1, NVIDIA B, 0, 0, 24576, 35\n"
    sp = dict(device="gpu", res=dict(gpu_mem=48))

    def status(name, what, args, timeout):
        with patch("subprocess.check_output", return_value=out), \
                patch.object(relay.C, "gpu_query", lambda *q, **kw: [["0", "24576"], ["1", "24576"]]):
            return dict(taskq=dict(tasks=[]), sched_raw=None, cards=SO.cards(args),
                        resources=SO.executor_type(args["sched"]).resources() if args["resources"] else None)
    seen = {}
    for proxy in (("127.0.0.1",), None):
        with patch.dict(M.MACHINES["hub"], ui_proxy=proxy), patched(RM, unreachable=lambda n: None, op=status):
            rs = relay.remote_status("site-res")
        cap = relay.refill.capacity("site-res", rs)
        seen[proxy] = cap, relay.refill.static_options(sp, capacity={"site-res": cap})[0].get("site-res")
    on, off = seen.values()
    assert on == off and on[0] == {"gpu1": dict(gpu_mem=24), "gpu0": dict(gpu_mem=24)} and on[1] is None, seen
    ok("card memory proves the same capacity with the web console on or off: 48 GB tasks are kept off 24 GB cards either way")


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
    with patched(C, run_on=lambda name, cmd, input=None, timeout=300: (seen.append((name, cmd)), (0, "4870\n", "scheduler warning" if "sbatch" in cmd else ""))[1]):
        msgs, stuck = relay.submit(NAME, [("long", "1:00:00", 2, "gpu")])
        assert "4870, 4870" in msgs[0] and "scheduler warning" not in msgs[0]
        assert not stuck and len(seen) == 2 and all(re.search(r"sbatch --parsable -J \S+ --qos=long --time=1:00:00 --chdir=", c) for _, c in seen), seen
        assert all(c.startswith(f"R={relay.R.q(RM.root(NAME))}; ") for _, c in seen), seen
        seen.clear()
        cw = M.workers("site-res")[2]
        msgs, stuck = relay.submit("site-res", [g1, cw])
        assert not stuck and len(seen) == 2 and all(re.search(rf"/jobs\.py start \S+ --name {re.escape(w['id'])} -- ", c) for w, (_, c) in zip((g1, cw), seen)) \
            and "job 4870" in msgs[0], (seen, msgs)
    with patched(C, run_on=lambda name, cmd, input=None, timeout=300: (0 if "jobs.py" not in cmd else proto.EXIT["job_busy"], "", "already running")):
        msgs, stuck = relay.submit("site-res", [g1])
        assert not stuck and g1["id"] in msgs[0], (msgs, stuck)
    with patched(C, run_on=lambda name, cmd, input=None, timeout=300: (1, "boom", "")):
        _, stuck = relay.submit("site-res", [g1, cw])
        assert list(stuck) == [f"site:site-res:worker:{g1['id']}", f"site:site-res:worker:{cw['id']}"], stuck
        _, stuck = relay.submit(NAME, [("long", "1:00:00", 1, "gpu")])
        assert list(stuck) == [f"topup:{NAME}:long"], stuck
    ok("relay: one ssh reads raw output and the hub parses it with adapters (this machine's worker groups); starting workers and submitting jobs use adapters; "
       "one already running counts as started; alert ids: resident by worker, Slurm by QOS")


def test_e2e():
    import pipeline
    import ws
    work = Path(STORE, "proj", "test-copy")
    work.mkdir(parents=True)
    (work / "input").write_text("one")
    (work / proto.WS_FILE).write_text('[[step]]\ncommand="true"\n')
    plan = pipeline.freeze(str(work), pipeline.load(str(work), STORE), {})
    HDB.set_meta(HDB.connect(create=True), ws.plan_key(str(work)), plan)
    sp = plan["steps"][0]
    RT.lookup = lambda k: sp
    token = "e2e-claim"
    relay.taskq.ST().claim_new(sp["key"], dict(assigned=NAME, token=token))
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

    cold = set(ST.cold_of(ST.load_state(), NAME))
    real_store, sent = RM.store_op, []

    def short(what, data, **kw):
        if what != "send":
            return real_store(what, data, **kw)
        half = data["files"][:len(data["files"]) // 2]
        sent.extend(half)
        real_store(what, dict(data, files=half), **kw)
        return []
    with patched(RM, store_op=short), raises_regex(RT.RelayError, "missing after transfer"):
        RT.stage(NAME, sp["key"], nice=5, say=lambda m: None, token=token)
    assert sent and relay.remote_status(NAME)["taskq"]["tasks"] == [] and sp["key"] not in ST.keys_of(ST.load_state(), NAME), sent
    assert sp["out"] not in ST.cold_of(ST.load_state(), NAME)
    assert RT.stage(NAME, sp["key"], nice=5, token=token) == sp["key"]
    row = ST.keys_of(ST.load_state("keys"), NAME)[sp["key"]]
    assert row["inventory"] == proto.digest(real_store("inventory", dict(spec=sp)))
    assert row["private_bytes"] > 0 and row["accepted"]
    with patched(RT, lookup=lambda _: dict(sp, cmd="false")), raises_regex(RT.RelayError, "different frozen definition"):
        RT.stage(NAME, sp["key"], nice=5, token=token)
    assert ST.keys_of(ST.load_state("keys"), NAME)[sp["key"]] == row
    import ws_files
    installed = ws_files.bound(RROOT, sp["out"])["proof"]
    ST.update_state(lambda st: (ST.keys_of(st, NAME)[sp["key"]].update(accepted=False, proof=installed), ST.keys_of(st, NAME)[sp["key"]].pop("remote_added")), "keys")
    with patch.object(RM, "verify", side_effect=AssertionError("must not verify a changed inventory or claim")):
        def different(*a, **kw):
            doc = real_store(*a, **kw)
            next(rows for _, mode, rows in doc["roots"] if mode == "private").append(["extra", None])
            return doc
        with patched(RM, store_op=different):
            RT.resend(NAME)
        with patched(relay.taskq, claim_info=lambda _: dict(assigned=NAME, token="other")):
            RT.resend(NAME)
    with patched(RM, verify=lambda *a, **kw: {sp["key"]: RM.Edit("unknown")}), raises(RT.RelayError):
        RT.resend(NAME)
    claims = [dict(assigned=NAME, token=t) for t in (token, "other")]
    with patch.object(relay.taskq, "claim_info", side_effect=claims), raises_regex(RT.RelayError, "no longer holds"):
        RT.resend(NAME)
    assert not ST.keys_of(ST.load_state("keys"), NAME)[sp["key"]]["accepted"]
    original = Path(RROOT, "queue", "tasks.jsonl").read_bytes()
    RT.resend(NAME)
    assert ST.keys_of(ST.load_state("keys"), NAME)[sp["key"]] == row
    assert Path(RROOT, "queue", "tasks.jsonl").read_bytes() == original
    key = sp["key"]
    assert RM.op(NAME, "progress", {key: row["remote_added"]})[key]["state"] == proto.S_FREE
    assert RM.op(NAME, "progress", {key: row["remote_added"] + 5}) == {}
    ok("resend only repairs a lost acknowledgement for a matching claim, inventory and frozen definition")
    assert set(ST.cold_of(ST.load_state(), NAME)) == cold
    relay.taskq.ST().claim_drop(sp["key"])
    assert RT.drop_remote(NAME, sp["key"]) is None
    ok("a short push never enters the queue and a verified retry records a compact inventory")
    return sp


def test_mounted():
    """Run on fake remote roots with real tunnel, stage/list/pull and claim-token checks."""
    import ws as WS
    hub = Path(STORE) / "proj" / "mounted-test"
    hub.mkdir(parents=True)
    shared, output = hub.parent / ".shared", hub.parent / "results"
    shared.mkdir()
    (shared / "input").write_text("abc")
    (shared / "empty" / "nested").mkdir(parents=True)
    output.mkdir()
    (output / "prior").write_text("old")
    (output / "z").symlink_to("keep")
    (output / "a").symlink_to("z")
    (output / "keep").write_text("one")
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
    import pipeline
    plan = pipeline.freeze(path, pipeline.load(path, STORE), {})
    HDB.set_meta(HDB.connect(create=True), WS.plan_key(path), plan)
    for index, spec in enumerate(plan["steps"]):
        key = spec["key"]
        RT.lookup = lambda k: spec
        token = f"mount{index}"
        relay.taskq.ST().claim_new(key, dict(assigned=NAME, token=token))
        assert RT.stage(NAME, key, nice=5, token=token) == key
        copy = Path(RROOT) / "data" / spec["out"]
        assert (copy / "data").is_symlink()
        if index == 0:
            cached = (copy / "data").resolve()
            assert (cached / "empty" / "nested").is_dir()
            assert (copy / "out" / "a").read_text() == "one"
            changed = copy / "out" / "keep"
            stamp = changed.stat().st_mtime_ns
            changed.write_text("two")
            os.utime(changed, ns=(stamp, stamp))
            # An older baseline cannot be reconstructed from a live directory.
            record = hub / proto.WS_SENT
            original = record.read_text()
            old = json.loads(original)
            for meta in old["writable"]["out"][0].values():
                del meta[2:]
            record.write_text(json.dumps(old))
            with raises_regex(RT.RelayError, "baseline digest"):
                RT.fetch(NAME, key, token=token, partial="failed-1")
            record.write_text(original)
            (output / "prior").unlink()
            with raises_regex(RT.RelayError, "changed outside"):
                RT.fetch(NAME, key, token=token, partial="failed-1")
            assert not (output / "prior").exists()
            shutil.copy2(copy / "out" / "prior", output / "prior")
            (copy / "out" / "partial").write_text("restart")
            RT.fetch(NAME, key, token=token, partial="failed-1")
            assert (output / "keep").read_text() == "two"
            assert len(json.loads(record.read_text())["writable"]["out"][0]["keep"]) == 3
            assert (output / "partial").read_text() == "restart" and not WS.done_steps(path, 2)
            assert ST.keys_of(ST.load_state("keys"), NAME)[key]["synced_failure"] == "failed-1"
        else:
            assert (copy / "data").resolve() == cached and not (copy / "ignored").exists()
        subprocess.run(["bash", "-c", spec["cmd"]], cwd=copy, check=True)
        fixture.succeeded(RROOT, spec["out"])
        if not index:
            (output / "concurrent").write_text("never drop")
            with raises_regex(RT.RelayError, "changed outside"):
                RT.fetch(NAME, key, token=token)
            assert not WS.done_steps(path, 2) and (output / "concurrent").is_file()
            (output / "concurrent").unlink()
            assert (output / "prior").exists()
        if index:
            row = ST.keys_of(ST.load_state("keys"), NAME)[key]
            placement = ST.placement_id(NAME, key, row)
            relay.taskq.ST().claim_drop(key)
            with raises_regex(RT.RelayError, "no longer current"):
                RT.fetch(NAME, key, placement="wrong")
            RT.fetch(NAME, key, placement=placement)
            assert ST.keys_of(ST.load_state("keys"), NAME)[key]["orphan_receipt"]["proof"]
        else:
            RT.fetch(NAME, key, token=token)
        assert WS.done_steps(path, 2) == list(range(1, index + 2))
        assert (output / "result").read_text() == "abc" and not (output / "prior").exists()
        assert not (hub / "out").exists() and not (hub / "ignored").exists()
        if not index:
            relay.taskq.ST().claim_drop(key)
        assert RT.drop_remote(NAME, key) is None
    assert (output / "empty").is_dir() and (cached / "input").read_text() == "abc"
    ok("mounted steps reuse input, sync incomplete writes without success, propagate deletion and omit scratch")


def test_ws_links():
    """Internal links and immutable, explicitly mounted external inputs."""
    import pipeline
    import ws as WS
    D = os.path.join(RROOT, "data")
    shared, outside = os.path.join(STORE, "shared", "lk"), os.path.join(T, "outside_ds")
    write_bytes(os.path.join(shared, "f.txt"), b"F1")
    write_bytes(os.path.join(outside, "d", "g.txt"), b"G")
    steps = [dict(command="cat in/f.txt ds/d/g.txt > out.txt", env="pt", name=None, resources=dict(gpu=False))]
    specs = {}
    for w in ("wsL1", "wsL2"):
        w = os.path.join(STORE, "proj", w)
        write_bytes(os.path.join(w, proto.WS_FILE), b"")
        write_bytes(os.path.join(w, "keep.txt"), b"k")
        os.makedirs(os.path.join(w, "in"))
        os.symlink("zdir", os.path.join(w, "adirectory"))
        os.makedirs(os.path.join(w, "zdir"))
        os.symlink("../keep.txt", os.path.join(w, "zdir", "only-link.txt"))
        mounts = [dict(source=os.path.join(shared, "f.txt"), target="in/f.txt", mode="ro"),
                  dict(source=outside, target="ds", mode="ro")]
        sp = pipeline.execution_spec(os.path.realpath(w), dict(steps=steps, mounted=dict(virtual=False, mounts=mounts)), 1)
        HDB.set_meta(HDB.connect(create=True), WS.plan_key(sp["ws"]), dict(steps=[sp], needs={}))
        specs[sp["key"]] = sp
    RT.lookup = lambda k: specs[k]
    k1, k2 = sorted(specs)
    sp1, ws1 = specs[k1], specs[k1]["ws"]
    copy = os.path.join(D, sp1["out"])
    relay.taskq.ST().claim_new(k1, dict(assigned=NAME, token="t1"))
    real_op = RM.op
    with patched(RM, op=lambda n, what, *a, **kw: real_op(n, "place_unknown" if what == "prepare_copy" else what, *a, **kw)):
        with raises_regex((RuntimeError, RT.RelayError), "usage"):
            RT.stage(NAME, k1, nice=5, token="t1", say=lambda m: None)
    assert not os.path.isfile(os.path.join(copy, "keep.txt")) and not os.path.lexists(os.path.join(copy, "in", "f.txt"))
    assert k1 not in ST.keys_of(ST.load_state(), NAME) and k1 not in RM.op(NAME, "states", None) and not os.path.exists(os.path.join(ws1, proto.WS_SENT))
    ok("workspace links: an executor whose bundle has no place fails the stage loudly; nothing sent and no "
       "record, no sent list and is not in that queue")
    assert RT.stage(NAME, k1, nice=5, token="t1", say=lambda m: None) == k1
    assert os.path.islink(os.path.join(copy, "in", "f.txt"))
    sent = json.load(open(os.path.join(ws1, proto.WS_SENT)))
    assert set(sent) == {"step", "token", "to", "writable"}
    assert open(os.path.join(copy, "adirectory", "only-link.txt")).read() == "k"
    ok("internal links resolve independently of sort order; only rw baselines are saved")
    time.sleep(0.01)
    write_bytes(os.path.join(shared, "f.txt"), b"F2-new")
    relay.taskq.ST().claim_new(k2, dict(assigned=NAME, token="t2"))
    said, adds, real_edit = [], [], RM.edit
    with patched(RM, edit=lambda n, action, key, **kw: (adds.append((action, key, kw.get("first"))), real_edit(n, action, key, **kw))[1]):
        assert RT.stage(NAME, k2, nice=5, token="t2", say=said.append) == k2, said
    order = {t["key"]: t["order"] for t in relay.remote_status(NAME)["taskq"]["tasks"]}
    assert ("add", k2, None) in adds and order[k1] < order[k2], (adds, order)
    ok("an ordinary stage never sends first: equal-nice tasks keep their staging order on the executor")
    assert open(os.path.join(D, specs[k2]["out"], "in/f.txt")).read() == "F2-new"
    r = subprocess.run(["bash", "-c", sp1["cmd"]], cwd=copy, capture_output=True, text=True)
    assert r.returncode == 0 and open(os.path.join(copy, "out.txt")).read() == "F1G", r.stderr
    write_bytes(os.path.join(D, "logs", "tasks", S.safe(k1) + "__77_part1.log"), b"log")
    fixture.succeeded(RROOT, sp1["out"])
    RT.fetch(NAME, k1, say=said.append, token="t1")
    assert not os.path.exists(os.path.join(ws1, "out.txt")) and os.path.exists(os.path.join(ws1, proto.WS_DONE, "1"))
    for key in (k1, k2):
        relay.taskq.ST().claim_drop(key)
        assert RT.drop_remote(NAME, key) is None
    ok("two input versions coexist, scratch stays private and only the marker returns")


def test_forecast_from_pass():
    """Probe cases D, E and K end to end: one assignment pass, its decisions saved and read back as the task rows carry them, then
    the finish forecast on them: a task every executor skipped is not finishable (D); a step waiting for a running one starts
    after it (E); a Slurm executor proves capacity only by a predicted worker start (K)."""
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
    from datetime import datetime
    import summary as SU
    import taskstate as TSt
    import ws as WS
    a, b = os.path.join(T, "fc_ws", "a"), os.path.join(T, "fc_ws", "b")
    write_bytes(os.path.join(b, proto.WS_FILE), b'[[step]]\ncommand = "x"\nenv = "base"\n[step.resources]\ngpu = true\n')
    write_bytes(os.path.join(a, proto.WS_FILE), b'after = ["../b"]\n[[step]]\ncommand = "x"\nenv = "base"\n[step.resources]\ngpu = true\n')
    import pipeline
    for path, plan in pipeline.freeze_batch({p: pipeline.load(p, STORE) for p in (a, b)}, WS.saved).items():
        HDB.set_meta(HDB.connect(create=True), WS.plan_key(path), plan)
    ka, kb = WS.key_of(os.path.realpath(a), 1), WS.key_of(os.path.realpath(b), 1)
    kd, kk = "D7_fcskip/tr/0", "D7_fcslurm/tr/0"
    added = 950.0
    queue = [dict(mtask(ka, "free", None, recipe=proto.WS_RECIPE, spec=WS.saved(a)["steps"][0]), added=added),
             dict(mtask(kb, recipe=proto.WS_RECIPE, spec=WS.saved(b)["steps"][0]), added=added),
             dict(mtask(kd, "free", None, skipped_by=list(M.executors())), added=added),
             dict(mtask(kk, "free", None), added=added)]
    placed = {}
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})):
        assign(S0([dict(x) for x in queue]), {NAME: dict(rs=RS(), st={})}, {}, placed)
    now = time.time()
    HS.put_placement(dict(placed, t=now))
    rows = TSt.compute(queue, {}, datetime.fromtimestamp(now), placement=HS.placement())
    rows[kb] = dict(rows[kb], word=TSt.RUNNING, where=NAME)
    assert rows[kd]["placement"]["targets"] == [] and NAME in rows[ka]["placement"]["targets"] and NAME in rows[kk]["placement"]["targets"], rows
    gpu = [w["name"] for w in M.workers(NAME) if w["kind"] == "gpu"]
    machine = dict(name=NAME, stale=False, scheduler="slurm", running=[], squeue=[["12", "x", "PENDING", "0:00", "q", "Priority"]])
    with patch("slurm.worker_job", return_value=True), patch("slurm_eta.latest", return_value={"12": now + 3000}):
        predicted = SU.credible_capacity([machine], {NAME: dict(time=now, worker_usage=[])}, [], now)
    zero = SU.credible_capacity([dict(machine, squeue=[])], {NAME: dict(time=now, worker_usage=[])}, [], now)
    assert predicted == {NAME: {g: [3000] for g in gpu}} and zero == {NAME: {g: [] for g in gpu}}, (predicted, zero)

    def fc(keys, capacity):
        return SU.forecast({k: rows[k] for k in keys}, [x for x in queue if x["key"] in keys], {}, [], {k: 600 for k in keys},
                           now=now, capacity=capacity)
    assert fc([kd], {n: {w["name"]: [0] for w in M.workers(n)} for n in M.executors()}) == (0, 0, 0)
    ok("forecast D end to end: a task every executor skipped records no targets and is not finishable")
    opened = {NAME: {g: [0] for g in gpu}}
    assert fc([kb, ka], zero) == (600, 1, 600) and fc([kb, ka], opened) == (1200, 2, 1200), (fc([kb, ka], zero), fc([kb, ka], opened))
    ok("forecast E end to end: the waiting step starts after the running one it depends on, on a slot known to be open")
    assert fc([kk], zero) == (0, 0, 0) and fc([kk], predicted) == (3600, 1, 600), (fc([kk], zero), fc([kk], predicted))
    ok("forecast K end to end: known zero Slurm workers give no finish; a predicted worker start does")


def test_ws_waits():
    """A workspace step waiting for another workspace (pipeline after) is not assigned (the reason goes to the placement record), and one
    already claimed but not yet over there is handed back with the reason."""
    import ws as WS
    a, b = os.path.join(T, "wait_ws", "a"), os.path.join(T, "wait_ws", "b")
    write_bytes(os.path.join(b, proto.WS_FILE), b'[[step]]\ncommand = "x"\nenv = "base"\n[step.resources]\ngpu = true\n')
    write_bytes(os.path.join(a, proto.WS_FILE), b'after = ["../b"]\n[[step]]\ncommand = "x"\nenv = "base"\n[step.resources]\ngpu = true\n')
    import pipeline
    ka = WS.key_of(os.path.realpath(a), 1)
    for path, plan in pipeline.freeze_batch({p: pipeline.load(p, STORE) for p in (a, b)}, WS.saved).items():
        HDB.set_meta(HDB.connect(create=True), WS.plan_key(path), plan)
    why = f"waiting for {os.path.realpath(b)} (0/1 steps done; none of its steps is in the hub queue)"

    frozen = WS.saved(a)["steps"][0]
    placed = {}
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})):
        out, _ = assign(S0([mtask(ka, "free", None, recipe=proto.WS_RECIPE, spec=frozen)]), {NAME: dict(rs=RS(), st={})}, {}, placed)
    assert out == {NAME: []} and placed["tasks"][ka]["kind"] == "workspace" and relay.placement_summary(placed["tasks"][ka]) == why, (out, placed)
    assert NAME in placed["tasks"][ka]["targets"], placed["tasks"][ka]
    low = "D9_low/tr/0"
    placed = {}
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(NAME, ready=1):
        out, _ = assign(S0([mtask(ka, "free", None, recipe=proto.WS_RECIPE, spec=frozen), mtask(low, nice=9)]),
                        {NAME: dict(rs=RS(dict(rtask(low, "free"), nice=9)), st=keymap(low))}, {}, placed)
    assert out == {NAME: []} and placed["tasks"][ka]["kind"] == "workspace", (out, placed.get("tasks"))
    ok("a waiting workspace step that could only displace a less urgent copy still gets its workspace check, and displaces nothing")
    acts, _ = fixture.relay_plan(S0([mtask(ka, recipe=proto.WS_RECIPE, spec=frozen)]), NAME, RS(), {})
    assert [(x["op"], x["key"], x.get("why")) for x in acts] == [("release", ka, why)], acts
    write_bytes(os.path.join(b, proto.WS_DONE, "1"), b"")
    acts, _ = fixture.relay_plan(S0([mtask(ka, recipe=proto.WS_RECIPE, spec=frozen)]), NAME, RS(), {})
    assert ops(acts) == [("stage", ka)], acts
    ok("workspace waits: a step whose workspace waits for another is not assigned (reason recorded for taskq show), a claimed one not "
       "yet over there is handed back with it; once the other is done it is staged")


def ws_plans(root, docs):
    """Freeze each workspace of docs {name: toml text} on its own (separate submissions) and store its plan → {name: path}."""
    import pipeline
    import ws as WS
    paths = {n: os.path.join(T, root, n) for n in docs}
    for n, text in docs.items():
        write_bytes(os.path.join(paths[n], proto.WS_FILE), text.encode())
    for n in docs:
        for path, plan in pipeline.freeze_batch({paths[n]: pipeline.load(paths[n], STORE)}, WS.saved).items():
            HDB.set_meta(HDB.connect(create=True), WS.plan_key(path), plan)
    return paths


GPU_STEP = '[[step]]\ncommand = "true"\nenv = "base"\n[step.resources]\ngpu = true\n'


def test_dependency_before_capacity():
    """Case 1: a frozen step whose upstream is not queued waits for it the same way with free room, a full executor, a reserved
    slot of its own, progress on the Store or the executors in another order; it takes no place in the finish forecast, no
    ready slot, no reservation and displaces nothing. Once the upstream is done it is sent once."""
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
    from datetime import datetime
    import summary as SU
    import taskstate as TSt
    import ws as WS
    X, Y, K, L = NAME, "site-slurm", "D1_x/tr/0", "D2_l/tr/0"
    paths = ws_plans("dep_cap", {"b": GPU_STEP})
    paths.update(ws_plans("dep_cap", {"a": 'after = ["../b"]\n' + GPU_STEP}))
    ka = WS.key_of(os.path.realpath(paths["a"]), 1)
    now = time.time()
    row = mtask(ka, "free", None, recipe=proto.WS_RECIPE, spec=WS.saved(paths["a"])["steps"][0], added=now - 1)
    low = mtask(L, "free", None, nice=9)
    seen, outs = {}, {}
    with sites_as({}), patch("mounted.export", return_value=(1000, {})):
        for mode in ("space", "full", "pinned", "progress", "order"):
            s, ctx, placed = S0([row, low]), {X: dict(rs=RS(), st={})}, {}
            if mode == "pinned":
                s["moves"] = {ka: dict(to=X, restart=False, direct=True)}
            if mode == "full":
                s, ctx = S0([row, mtask(K, nice=1)]), {X: dict(rs=RS(rtask(K, "free")), st=keymap(K))}
            if mode == "progress":
                s["src"][X]["tasks"][ka] = dict(ran=True)
            if mode == "order":
                ctx = {Y: dict(rs=RS(squeue=[]), st={}), X: dict(rs=RS(), st={})}
            with mpatch(X, ready=1), mpatch(Y, ready=1), mpatch("site-res", ready=1):
                out, _ = assign(s, ctx, {}, placed)
            obs = TSt.compute([row], {}, datetime.fromtimestamp(now), placement=dict(placed, t=now))
            fc = SU.forecast(obs, [row], {}, [], {ka: 600}, capacity={X: {"gpu": [0]}}, now=now)
            seen[mode] = (placed["tasks"][ka]["kind"], obs[ka]["word"], fc[:2])
            outs[mode] = {n: [(a["op"], a["key"]) for a in v] for n, v in out.items()}
    want = ("workspace", TSt.DEPENDENCIES, (0, 0))
    assert all(v == want for v in seen.values()), seen
    assert outs["pinned"][X] == [("take", L)] and outs["space"][X] == [("take", L)], outs
    assert outs["full"] == {X: []}, outs
    ok("case 1: a missing upstream waits the same with room, full, its own reserved slot, progress or another executor order;"
       " out of the forecast, its reserved slot goes to the next task and it displaces nothing")
    up = mtask(WS.key_of(os.path.realpath(paths["b"]), 1), "failed", None, recipe=proto.WS_RECIPE)
    placed = {}
    with sites_as({}), patch("mounted.export", return_value=(1000, {})), mpatch(X, ready=1):
        assign(S0([row, up]), {X: dict(rs=RS(), st={})}, {}, placed)
    assert placed["tasks"][ka]["kind"] == "workspace" and placed["tasks"][ka]["why"]["items"][0]["code"] == "failed_step", placed["tasks"][ka]
    placed = {}
    with sites_as({}), patch("mounted.export", return_value=(1000, {})), mpatch(X, ready=1):
        out, _ = assign(dict(S0([row]), moves={ka: dict(to=X, restart=False, direct=False)}), {X: dict(rs=RS(), st={})}, {}, placed)
    assert placed["tasks"][ka]["kind"] == "workspace" and out == {X: []}, placed["tasks"][ka]
    ok("a failed upstream and a manual move wait for the dependency the same way")
    write_bytes(os.path.join(paths["b"], proto.WS_DONE, "1"), b"")
    with sites_as({}), patch("mounted.export", return_value=(1000, {})), mpatch(X, ready=1):
        out, _ = assign(S0([row]), {X: dict(rs=RS(), st={})})
    assert [(a["op"], a["key"]) for a in out[X]] == [("take", ka)], out
    ok("once the upstream is done the step is sent, once")


def test_mount_order():
    """Workspace steps of separate submissions writing one Store source: exclusive use goes by priority over all executors,
    to a step that is placed or waits only for a ready slot; a step that cannot go anywhere takes nothing from the others."""
    import ws as WS
    X, Y = NAME, "site-slurm"
    src = os.path.join(STORE, "shared_mount")
    os.makedirs(src, exist_ok=True)
    mount = f'[[mounts]]\nsource = "{src}"\ntarget = "m"\nmode = "rw"\n'
    paths = ws_plans("mount_order", {"h": mount + GPU_STEP, "l": mount + GPU_STEP,
                                     "x": mount + GPU_STEP.replace('env = "base"', 'env = "no_such_env"')})
    kh, kl, kx = (WS.key_of(os.path.realpath(paths[n]), 1) for n in "hlx")
    step = lambda k, n, nice: mtask(k, "free", None, nice=nice, recipe=proto.WS_RECIPE, spec=WS.saved(paths[n])["steps"][0])  # noqa: E731

    def run(rows, ctx):
        placed = {}
        with sites_as({}), patch("mounted.export", return_value=(1000, {})), mpatch(X, ready=1), mpatch(Y, ready=1):
            out, _ = assign(S0(rows), ctx, {}, placed)
        return {n: [(a["op"], a["key"]) for a in v] for n, v in out.items() if v}, placed["tasks"]
    both = [step(kh, "h", 1), step(kl, "l", 5)]
    one = run(both, {X: dict(rs=RS(), st={}), Y: dict(rs=RS(squeue=[]), st={})})
    two = run(both, {Y: dict(rs=RS(squeue=[]), st={}), X: dict(rs=RS(), st={})})
    assert one[0] == two[0] and len(one[0]) == 1 and one[0][next(iter(one[0]))] == [("take", kh)], (one, two)
    assert one[1][kl]["kind"] == "workspace" and one[1][kl]["why"] == dict(code="mount", owner=kh, path=src), one[1][kl]
    assert two[1][kl] == one[1][kl], two[1][kl]
    ok("two steps writing one source: the more urgent one is sent, the other waits for it, whatever the executor order")
    K = "D1_k/tr/0"
    full = run(both[:1] + [step(kl, "l", 5), mtask(K, assigned=X, nice=0)],
               {X: dict(rs=RS(rtask(K, "free")), st=keymap(K))})
    assert full[1][kh]["op"] == "wait" and full[1][kl]["why"] == dict(code="mount", owner=kh, path=src), full[1]
    ok("a more urgent writer waiting only for a ready slot keeps the source; the less urgent one does not jump ahead")
    stuck = run([step(kx, "x", 1), step(kl, "l", 5)], {X: dict(rs=RS(), st={})})
    assert stuck[0] == {X: [("take", kl)]} and stuck[1][kx]["kind"] not in ("workspace", "take"), stuck
    ok("a writer that cannot go to any executor takes no exclusive use: the next one is sent")


def prepared(keys):
    return {k: dict(id=proto.preparation(k, "tok"), private=0, shared=[]) for k in keys}


def test_one_yield_one_source():
    """Case 5: one replaceable copy on a full target is one opportunity: at most one task is directed out for it, the target's
    next candidate does not get it either, and nothing is withdrawn from the target before the source is back. One more real
    opportunity lets a second one go."""
    Y = "site-slurm"
    k1, k2, k3, k4, k5 = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0", "D4_n/tr/0", "D5_v/tr/0"
    job = lambda j: [j, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    waiting = [mtask(k1, nice=2), mtask(k2, nice=3, order=2), mtask(k3, assigned=Y, nice=9)]
    r1, r2, r3, r5 = [dict(rtask(k, "free"), nice=n, order=n) for k, n in ((k1, 2), (k2, 3), (k3, 9), (k5, 9))]

    def run(rows, y_rows, ready=1, jobs=("101",), moves=None, token="tok"):
        ctx = {NAME: dict(rs=RS(r1, r2, squeue=[]), st=keymap(k1, k2)),
               Y: dict(rs=RS(*y_rows, squeue=[job(j) for j in jobs]), st=keymap(*(r["key"] for r in y_rows), name=Y))}
        placed = {}
        with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=ready):
            ctx[Y]["rs"]["prepared"] = prepared([k1, k2])
            ctx[Y]["rs"]["prepared"][k1]["id"] = proto.preparation(k1, token)
            out, _ = assign(dict(S0(rows), moves=moves or {}), ctx, {}, placed)
        return [a["key"] for a in out[NAME] if a.get("direct") == Y], [(a["op"], a["key"]) for a in out[Y]], placed["tasks"]
    directed, at_y, _ = run(waiting, [r3], token="expired-claim")
    assert not directed and at_y == [("stage", k1)], (directed, at_y)
    directed, at_y, _ = run(waiting, [r3])
    assert directed == [k1] and at_y == [], (directed, at_y)
    directed, at_y, shown = run(waiting + [mtask(k4, "free", None, nice=4)], [r3])
    assert directed == [k1] and at_y == [] and shown[k4]["op"] == "wait" and shown[k4]["kind"] != "displacing", (directed, at_y, shown[k4])
    ok("case 5: one replaceable copy on a full target directs one task out; the target's next candidate does not get it, and the"
       " target gives up nothing before the source is back")
    two = waiting + [mtask(k5, assigned=Y, nice=9, order=9)]
    directed, at_y, shown = run(two, [r3, r5], ready=2)
    assert directed == [k1] and at_y == [] and shown.get(k2, {}).get("op") != "direct", (directed, at_y, shown.get(k2))
    ok("two replaceable copies but one free worker on the target: one task goes; the second does not move on the same free worker")
    directed, at_y, _ = run(two, [r3, r5], ready=2, jobs=("101", "102"))
    assert directed == [k1] and at_y == [], (directed, at_y)
    ok("even with two available workers a full target admits one replacement at a time")
    k6 = "D6_p/tr/0"
    for spec, expect, label in ((dict(env="base"), [], "a valid reservation for a task back at the Hub uses that worker too"),
                                (dict(env="missing"), [k1], "an expired reservation (its target can no longer run it) uses none")):
        pinned = [mtask(k6, "free", None, nice=4, order=6, spec=dict(mtask(k6)["spec"], **spec))]
        directed, _, shown = run(two + pinned, [r3, r5], ready=3, moves={k6: dict(to=Y, restart=False, direct=True)})
        assert [k for k in directed if shown[k]["why"]["code"] == "direct_idle"] == expect, (label, directed)
        ok(f"one free worker on the target: {label}")


def test_direct_heterogeneous_cards():
    """Free workers on a target are counted per worker that fits: a task fitting only the large card does not use up the small
    one, and a task fitting no free card there gets no free worker reason."""
    Y = "site-res"
    k1, k2, k3, k4 = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0", "D4_n/tr/0"
    cards = [dict(index="0", total=24576), dict(index="1", total=49152)]

    def run(big_first, small=True):
        a, b = (dict(gpu_mem=40), dict(gpu_mem=16) if small else dict(gpu_mem=40))[::1 if big_first else -1]
        rows = [mtask(k1, nice=2, spec=dict(mtask(k1)["spec"], res=a)), mtask(k2, nice=3, order=2, spec=dict(mtask(k2)["spec"], res=b)),
                mtask(k3, assigned=Y, nice=9), mtask(k4, assigned=Y, nice=9, order=9)]
        r1, r2, r3, r4 = [dict(rtask(k, "free"), nice=n, order=n) for k, n in ((k1, 2), (k2, 3), (k3, 9), (k4, 9))]
        ctx = {NAME: dict(rs=RS(r1, r2, squeue=[]), st=keymap(k1, k2)),
               Y: dict(rs=RS(r3, r4, jobs=[], cards=cards), st=keymap(k3, k4, name=Y))}
        with sites_as({}), patch("mounted.export", return_value=(10e9, {})), \
                mpatch(Y, ready=4, workers=[dict(gpu="1"), dict(gpu="0")]):
            out, _ = assign(S0(rows), ctx, {}, {})
        return sorted(a["key"] for a in out[Y] if a.get("prepare_from") == NAME)
    assert run(True) == [k1, k2] and run(False) == [k1, k2], (run(True), run(False))
    ok("heterogeneous cards: a 40 GB and a 16 GB task each move to the free card that fits them, in either order")
    assert run(True, small=False) == [k1], run(True, small=False)
    ok("heterogeneous cards: two 40 GB tasks and one large free card: only one moves")


def test_promise_across_passes():
    """Case 5 across passes: a directed move keeps its promised copy on the target until it is back at the Hub, however many
    passes its return takes (a held copy whose progress is still coming back, a stopped input transfer); no other source gets
    it meanwhile, and once back it displaces it."""
    import intents
    Y = "site-slurm"
    k1, k2, k3 = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0"
    job = lambda j: [j, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    r1, r2, r3 = [dict(rtask(k, "free"), nice=n, order=n) for k, n in ((k1, 2), (k2, 3), (k3, 9))]
    held = dict(rtask(k1, "stopped"), nice=2, order=2, stopped=proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD))
    rows = [mtask(k1, nice=2, added=1.0), mtask(k2, nice=3, order=2, added=2.0), mtask(k3, assigned=Y, nice=9, added=3.0)]
    back = [mtask(k1, "free", None, nice=2, added=1.0)] + rows[1:]

    raw = []

    def run(rows, here):
        ctx = {NAME: dict(rs=RS(*here, squeue=[]), st=keymap(*(r["key"] for r in here))),
               Y: dict(rs=RS(r3, squeue=[job("101")]), st=keymap(k3, name=Y))}
        placed = {}
        with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=1):
            ctx[Y]["rs"]["prepared"] = prepared([k1])
            out, _ = assign(S0(rows), ctx, {}, placed)
        raw[:] = [a for v in out.values() for a in v]
        return {n: [(a["op"], a["key"], a.get("direct")) for a in v] for n, v in out.items() if v}
    for how, slow in (("held, progress still coming back", [held, r2]), ("input transfer stopped", [r2])):
        db = relay.taskq.ST().conn()
        with HDB.tx(db):
            db.execute("DELETE FROM intent")
        assert run(rows, [r1, r2]) == {NAME: [("withdraw", k1, Y)]} and raw[0]["victim"] == dict(key=k3, token="tok"), raw
        assert intents.direct(rows[0], NAME, Y, "test")
        for _ in range(2):
            out = run(rows, slow)
            assert not any(d == Y for v in out.values() for _, _, d in v) and Y not in out, (how, out)
        out = run(back, [r2])
        assert out.get(Y) == [("take", k1, None)] and NAME not in out, (how, out)
    ok("case 5 across passes: a directed move's promised copy stays its own until it is back, then it displaces it")


def test_promise_refused():
    """A directed move on its way keeps the target's less urgent copy only while its trial there passes: when the target refuses
    it for a reason that copy's release would not cure (its queue refusing claims), no copy is promised."""
    import intents
    Y = "site-slurm"
    k1, k3 = "D1_x/tr/0", "D3_z/tr/0"
    job = lambda j: [j, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    r1, r3 = dict(rtask(k1, "free"), nice=2, order=2), dict(rtask(k3, "free"), nice=9, order=9)
    rows = [mtask(k1, nice=2, added=1.0), mtask(k3, assigned=Y, nice=9, added=3.0)]
    db = relay.taskq.ST().conn()
    held, hold = [], relay.refill.Site.hold

    def spy(self, task, offer, disk):
        held.append((offer[0] or {}).get("key"))
        return hold(self, task, offer, disk)
    for refusing in (False, True):
        with HDB.tx(db):
            db.execute("DELETE FROM intent")
        assert intents.direct(rows[0], NAME, Y, "test")
        y = RS(r3, squeue=[job("101")])
        y["taskq"]["paused"] = refusing
        held.clear()
        with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=1), \
                patch.object(relay.refill.Site, "hold", spy):
            assign(S0(rows), {NAME: dict(rs=RS(r1, squeue=[]), st=keymap(k1)), Y: dict(rs=y, st=keymap(k3, name=Y))}, {}, {})
        assert held == ([None] if refusing else [k3]), (refusing, held)
    with HDB.tx(db):
        db.execute("DELETE FROM intent")
    ok("a directed move promised a copy on its target only while its trial there passes; a refusing target reserves none")


def test_pass_cost():
    """A large queue of workspace steps costs one plan read and at most one done-marker scan per step, one input inventory per
    task that reaches placement, one keys state read and no remote call or Hub queue read in a dry plan and assign."""
    import ws as WS
    N, C = 40, 8
    paths = {}
    for i in range(N):
        os.makedirs(f"{STORE}/cost{i % 10}", exist_ok=True)
        mount = f'[[mounts]]\nsource = "{STORE}/cost{i % 10}"\ntarget = "m"\nmode = "{"rw" if i % 3 == 0 else "ro"}"\n'
        paths.update(ws_plans("pass_cost", {f"w{i}": (f'after = ["../w{i - 1}"]\n' if i % 4 else "") + mount + GPU_STEP}))
    rows = []
    for i in range(N):
        k, sp = WS.key_of(os.path.realpath(paths[f"w{i}"]), 1), WS.saved(paths[f"w{i}"])["steps"][0]
        rows.append(mtask(k, recipe=proto.WS_RECIPE, spec=sp, nice=i % 7) if i < C
                    else mtask(k, "free", None, recipe=proto.WS_RECIPE, spec=sp, nice=i % 7, order=i))
    rows += [mtask(f"D{i}_p/tr/0", "free", None, nice=i % 9, order=i) for i in range(20)]
    for ready in (4, N):
        counts = dict.fromkeys(("saved", "done", "export", "procs", "queue", "state"), 0)

        def counted(name, real, value=None):
            def f(*a, **kw):
                counts[name] += 1
                return real(*a, **kw) if value is None else value
            return f
        with sites_as({}), mpatch(NAME, ready=ready), patch.object(WS, "saved", counted("saved", WS.saved)), \
                patch.object(WS, "done_steps", counted("done", WS.done_steps)), patch.object(subprocess, "run", counted("procs", subprocess.run)), \
                patch.object(relay.taskq, "read_tasks", counted("queue", relay.taskq.read_tasks)), \
                patch.object(ST, "load_state", counted("state", ST.load_state)), patch("mounted.export", counted("export", None, (1000, {}))):
            s = relay.index_queue(S0(rows))
            s["st"] = ST.load_state("keys")
            ctxs = {NAME: context(NAME, dict(rs=RS(), st={}))}
            s["blocking"] = relay.pass_blocking(s, {n: dict(c, observed=time.time()) for n, c in ctxs.items()}, time.time())
            c = ctxs[NAME]
            relay.plan(s, NAME, c["rs"], s["st"], view=c["view"], rt=c["rt"], blocking=s["blocking"])
            placed = {}
            relay.assign(s, ctxs, {}, placed, dry=True)
        tried = sum(1 for d in placed["tasks"].values() if d.get("kind") != "workspace")
        assert (counts["saved"] <= N and counts["done"] <= N and counts["export"] <= tried and counts["state"] <= 1
                and counts["procs"] == counts["queue"] == 0), (ready, counts, tried)
    ok("a large queue costs one plan read and one done scan per step, one inventory per placed task, no remote call or queue read")


def test_promise_disk_across_passes():
    """Two executors on one disk: a directed move on its way back keeps its share of that disk each pass, once, so a less
    urgent task on the other executor cannot take the space; the share ends when the task lands or the move is dropped."""
    import intents
    Y, Z = "site-slurm", "site-res"
    k1, k3, k4 = "D1_x/tr/0", "D3_z/tr/0", "D4_n/tr/0"
    job = lambda j: [j, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    r3 = dict(rtask(k3, "free"), nice=9, order=9)
    db = relay.taskq.ST().conn()

    def run(rows, direct=True, room=60e9, ready=1):
        with HDB.tx(db):
            db.execute("DELETE FROM intent")
        if direct:
            assert intents.direct(mtask(k1, nice=2, added=1.0), NAME, Y, "test")
        ctx = {NAME: dict(rs=RS(squeue=[]), st={}),
               Y: dict(rs=RS(r3, squeue=[job("101")], free=room), st=keymap(k3, name=Y)),
               Z: dict(rs=RS(jobs=[], free=room), st={})}
        placed = {}
        with sites_as({}), patch("mounted.export", return_value=(20e9, {})), mpatch(NAME, ready=0), \
                mpatch(Y, ready=ready, volume="shared", budget=(15, 15)), mpatch(Z, ready=1, volume="shared", budget=(15, 15)):
            out, _ = assign(S0(rows), ctx, {}, placed)
        return {n: [(a["op"], a["key"]) for a in v] for n, v in out.items() if v}, placed["tasks"]
    on_way = [mtask(k1, nice=2, added=1.0), mtask(k3, assigned=Y, nice=9, added=3.0), mtask(k4, "free", None, nice=5, added=4.0)]
    out, d = run(on_way, direct=False)
    assert out.get(Z) == [("take", k4)], (out, d.get(k4))
    for _ in range(2):
        out, d = run(on_way)
        assert Z not in out and Y not in out and d[k4]["op"] == "wait", (out, d.get(k4))
    ok("two executors on one disk: a directed move on its way back keeps its disk share each pass; a less urgent task on the"
       " other executor waits")
    landed = [mtask(k1, "free", None, nice=2, added=1.0)] + on_way[1:]
    out, d = run(landed)
    assert out.get(Y) == [("take", k1)] and Z not in out, (out, d.get(k4))
    for rows in (on_way, landed):
        out, d = run(rows, room=90e9)
        assert out.get(Z) == [("take", k4)], (out, d.get(k4))
    ok("once the task is back its own displacement holds the share; on the way and once back it is charged once per pass")
    urgent = [landed[0], landed[1], mtask(k4, "free", None, nice=1, added=4.0)]
    out, d = run(urgent, ready=2)
    assert out.get(Y) == [("take", k1)] and Z not in out, (out, d.get(k4))
    out, d = run(urgent, ready=2, room=90e9)
    assert out.get(Y) == [("take", k1)] and out.get(Z) == [("take", k4)], (out, d.get(k1))
    ok("a task back at the Hub keeps its free slot with its disk share, charged once, even against a more urgent task")
    with paused_as(Y):
        out, d = run(on_way)
    assert out.get(Z) == [("take", k4)], (out, d.get(k4))
    ok("a dropped move frees its share in the same pass")


def test_direct_deadline_on_way():
    """A directed move whose return outlasts INTENT_KEEP from when it was recorded expires while its task is still on its way:
    the target's promised copy and free slot are no longer held, and another task can use them."""
    import intents
    Y = "site-slurm"
    k1, k3, k4 = "D1_x/tr/0", "D3_z/tr/0", "D4_n/tr/0"
    job = lambda j: [j, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    r3 = dict(rtask(k3, "free"), nice=9, order=9)
    rows = [mtask(k1, nice=2, added=1.0), mtask(k3, assigned=Y, nice=9, added=3.0), mtask(k4, "free", None, nice=5, added=4.0)]
    db = relay.taskq.ST().conn()

    def run(ready):
        ctx = {NAME: dict(rs=RS(squeue=[]), st={}), Y: dict(rs=RS(r3, squeue=[job("101")]), st=keymap(k3, name=Y))}
        placed = {}
        with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=ready), mpatch(NAME, ready=1):
            out, _ = assign(S0(rows), ctx, {}, placed)
        return {n: [(a["op"], a["key"]) for a in v] for n, v in out.items() if v}
    for ready, held, freed in ((1, None, [("take", k4)]), (2, [("take", k4)], [("take", k4)])):
        with HDB.tx(db):
            db.execute("DELETE FROM intent")
        assert intents.direct(rows[0], NAME, Y, "test")
        assert (out := run(ready)).get(Y) == held, (ready, out)
        with HDB.tx(db):
            db.execute("UPDATE intent SET t = t - ?, deadline = ? WHERE kind = 'direct'", (proto.INTENT_KEEP + 60, time.time() - 60))
        with patch("intents._hub", return_value={k1: rows[0]}), patch("intents._claim", return_value=dict(assigned=NAME, token="tok")):
            intents.run()
        it = db.execute("SELECT state FROM intent WHERE kind = 'direct'").fetchone()
        assert it[0] == "expired" and relay.taskq.qstore.moves(relay.taskq.ST(), {k1: rows[0]}) == {}, it
        out = run(ready)
        assert out.get(Y) == freed, (ready, out)
    ok("a directed move still on its way past its deadline expires; the target's copy and free slot go to other work")


def test_direct_revoked():
    """An automatic directed move whose target no longer fits (drained, paused, no longer taking first) is dropped and the task
    competes for every executor again; a user's move keeps its target and waits with the reason."""
    import intents
    A, Y = "D1_x/tr/0", "site-slurm"
    job = lambda j: [j, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    row = mtask(A, "free", None, nice=2, added=1234.5)

    def run(kind, y=None, controls=None):
        db = relay.taskq.ST().conn()
        with HDB.tx(db):
            db.execute("DELETE FROM intent")
        if kind == "direct":
            assert intents.direct(row, NAME, Y, "test")
        else:
            with HDB.tx(db):
                intents.new(db, "move", row, {}, "test", to=Y, restart=False)
        s = relay.index_queue(S0([row]))
        if controls:
            s["controls"] = controls
        s["st"] = ST.load_state("keys")
        ctxs = {NAME: context(NAME, dict(rs=RS(), st={}))}
        if y is not None:
            ctxs[Y] = context(Y, dict(rs=y, st={}))
        s["blocking"] = relay.pass_blocking(s, {n: dict(c, observed=time.time()) for n, c in ctxs.items()}, time.time())
        placed = {}
        with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=1):
            out = relay.assign(s, ctxs, {}, placed)[0]
        left = [it["state"] for it in intents.rows(db, everything=True, key=A)]
        return {n: [(a["op"], a["key"]) for a in v] for n, v in out.items() if v}, placed["tasks"][A], left
    drained = relay.switches.Controls([dict(value="soft", until=None, why="t", t=0, name="drain", target=Y)])
    for why, y, controls in (("drained", RS(squeue=[job("1")]), drained), ("no first", RS(squeue=[job("1")], accepts=[]), None)):
        out, d, left = run("direct", y, controls)
        assert out == ({NAME: [("take", A)]} if controls else {Y: [("take", A)]}) and left == ["dropped"], (why, out, d, left)
    with paused_as(Y):
        out, d, left = run("direct")
    assert out == {NAME: [("take", A)]} and left == ["dropped"], (out, d, left)
    ok("an automatic directed move to a drained, paused or no longer first-taking target is dropped; the task goes elsewhere")
    out, d, left = run("move", RS(squeue=[job("1")]), drained)
    assert out == {} and d["op"] == "wait" and left == ["active"], (out, d, left)
    ok("a user's move to a drained target keeps it and waits with the reason")


def test_yield_identity():
    """A withdrawal carries the identities of the copy it withdraws and of the task it is for; execute rechecks both and drops a
    decision whose task left, was resubmitted, claimed or reniced meanwhile. A withdrawal over a lowered limit has no task."""
    U, L = "D1_u/tr/0", "D9_l/tr/0"
    Y = "site-slurm"
    rows = [mtask(U, "free", None, nice=1, added=10.0), mtask(L, assigned=Y, nice=9, added=20.0)]
    ctx = {Y: dict(rs=RS(dict(rtask(L, "free"), nice=9)), st=keymap(L, name=Y))}
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=1), \
            patch.object(relay.refill, "static_options", lambda sp, *a, **kw: ({Y: [w["name"] for w in M.workers(Y)]}, {})):
        out, _ = assign(S0(rows), ctx)
    assert ops(out[Y]) == [("take", U)]
    # Earlier plans with a displacement guard remain safe across a code switch.
    act = dict(op="withdraw", key=L, by=relay.taskq.take_plan(rows[0]), token="tok", why="earlier plan")
    released = []

    def run(action, live):
        released.clear()
        with patched(relay.RT, check_claim=lambda *a, **kw: None), \
                patched(relay.taskq, assignment_release_block=lambda k: None, claim_info=lambda k: live.get(("claim", k), dict(assigned=Y, token="tok") if k == L else None),
                        find_task=lambda k: live.get(k), release_assignment=lambda n, k, t, note=None, **kw: released.append(k)):
            return [str(m) for m in relay.execute(Y, [dict(action, unstaged=True)], S0(rows))]
    live = {U: rows[0], L: rows[1]}
    msgs = run(act, live)
    assert released == [L], msgs
    for change, live_ in (("removed", {L: rows[1]}), ("resubmitted", {U: dict(rows[0], added=11.0), L: rows[1]}),
                          ("reniced", {U: dict(rows[0], nice=9), L: rows[1]}),
                          ("claimed", {U: rows[0], L: rows[1], ("claim", U): dict(assigned=NAME, token="x")}),
                          ("victim reniced", {U: rows[0], L: dict(rows[1], nice=1)}),
                          ("victim claimed again", {U: rows[0], L: rows[1], ("claim", L): dict(assigned=Y, token="new")})):
        msgs = run(act, live_)
        assert released == [] and any("kept " + L in m for m in msgs), (change, msgs)
    ok("a withdrawal for a task that left, was resubmitted, reniced or claimed meanwhile, or whose copy became as urgent, is dropped")
    msgs = run(dict(act, by=None), {L: rows[1]})
    assert released == [L], msgs
    ok("a withdrawal over a lowered ready limit needs no task it is for")
    for planned in (dict(act, by=None, token=None), {k: v for k, v in act.items() if k not in ("by", "token")}):
        msgs = run(planned, {L: rows[1]})
        assert released == [] and any("kept " + L in m for m in msgs), msgs
    ok("a withdrawal or hold without the identity of its copy is never carried out")
    R = "D5_r/tr/0"
    crows = [mtask(L, assigned=Y, nice=60, added=20.0), mtask(R, assigned=Y, nice=39, added=30.0, claim_token="ctok")]
    site = dict(rs=RS(dict(rtask(L, "free"), nice=60), dict(rtask(R, "stopped"), nice=39)), st=keymap(L, R, name=Y),
                acts=[relay.Candidate(Y, None, op="rresume", key=R)])
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})), mpatch(Y, ready=1):
        out, _ = assign(S0(crows), {Y: site})
    assert ops(out[Y]) == [("rresume", R)]
    act = dict(act, by=dict(relay.taskq.take_plan(crows[1]), token="ctok"))
    live = {L: crows[0], R: crows[1], ("claim", R): dict(assigned=Y, token="ctok")}
    msgs = run(act, live)
    assert released == [L], msgs
    for change, claim in (("claimed elsewhere", dict(assigned=NAME, token="ctok")), ("claimed again", dict(assigned=Y, token="new"))):
        msgs = run(act, {**live, ("claim", R): claim})
        assert released == [] and any("kept " + L in m for m in msgs), (change, msgs)
    ok("an existing copy resuming at its executor displaces there under its own claim; a changed claim drops the withdrawal")


def test_outputs_used():
    """Status out_by_task: only the queued tasks' out dirs (hard links once, symlinks not counted); other results in the data dir,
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
    payload = dict(version=proto.VERSION, tasks=[dict(spec=s, state="free") for s in specs])
    with patch.object(relay.taskq, "public_status", return_value=payload), patch.object(relay.S, "collect", return_value={}), \
            patched(SO, root=lambda: D, sub=lambda *args: D), patch.object(subprocess, "run", side_effect=AssertionError("nested CLI")):
        status = SO.op_status({})
        assert status["out_by_task"] == {"0": a, "1": b, "2": 0, "3": 0} and "version" not in status["taskq"]
    assert SO.outputs_used(D, []) == {}
    shutil.rmtree(D)
    ok("status out_by_task: walks only the queued tasks' out dirs (hard links once, symlinks not counted); other results, missing and bad paths ignored")


def test_env_remote():
    """End to end (fake ssh): status reads env marker files; a pre-build space check writes .building / .failed."""
    EV = relay.EV
    for env in ("base", "alt"):
        lock = dict(name=env, variant="cu128", format=proto.LOCK_FORMAT,
                    spec_sha256=hashlib.sha256(Path(M.spec_path(env)).read_bytes()).hexdigest())
        if env == "base":
            lock["python"] = dict(fn="python.tar.gz", sha256="1" * 64, size=1)
        else:
            digest = hashlib.sha256(EV.lock_bytes(M.lock_path("base", "cu128"))).hexdigest()
            lock["base"] = dict(name="base", variant="cu128", lock_sha256=digest)
        Path(M.lock_path(env, "cu128")).write_text(json.dumps(lock))
    with mpatch(NAME, envs={"base": ("spec", "cu128")}):
        h = EV.spec_hash("base", "cu128")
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


def test_stopping_worker():
    """A worker whose stop has waited past GIVEUP for a session to clear is one problem site:<machine>:stopping:<worker>."""
    now, give = 2_000_000_000, proto.WORK_LIMITS["GIVEUP"]
    rows = [dict(worker="w1", sampled=now, stopping_since=now - give - 1, tasks=["a"]),
            dict(worker="w2", sampled=now, stopping_since=now - 5), dict(worker="w3", sampled=now)]
    got = relay.stopping_problem(NAME, dict(worker_usage=rows))
    assert list(got) == [proto.alert_id("site", NAME, "stopping", "w1")], got
    import plain
    pid = next(iter(got))
    assert "w1" in plain.problem(pid, got[pid]) and "SIGKILL" in plain.problem(pid, got[pid]), plain.problem(pid, got[pid])
    assert relay.stopping_problem(NAME, dict(worker_usage=None)) == {}
    held = proto.WORK_LIMITS["ERR_MAX"]
    rows = [dict(worker="h1", sampled=now, held_since=now - held - 1, tasks=["a"]), dict(worker="h2", sampled=now, held_since=now - 5, tasks=["b"]),
            dict(worker="h3", sampled=now, held_since=now - held - 1, tasks=[]),
            dict(worker="h4", sampled=now, held_since=now - held - 1, stopping_since=now - give - 1, tasks=["c"])]
    got = relay.stopping_problem(NAME, dict(worker_usage=rows))
    assert sorted(got) == sorted([proto.alert_id("site", NAME, "held", "h1"), proto.alert_id("site", NAME, "held", "h4"),
                                  proto.alert_id("site", NAME, "stopping", "h4")]), got
    pid = proto.alert_id("site", NAME, "held", "h1")
    assert "h1" in plain.problem(pid, got[pid]) and "new code" in plain.problem(pid, got[pid]), plain.problem(pid, got[pid])
    ok("a worker stuck waiting for a session to clear past GIVEUP, or held off new code past ERR_MAX with tasks running, is a site problem naming the worker")


def test_env_problem():
    """A pass builds no env: the spec envs an executor needs that are not ready are one problem site:<machine>:env, each with
    its state in words and the command that builds them (only recorded while all are building); no hub job is started; a down
    master connection is not contacted."""
    EV = relay.EV
    hub = M.hub()
    now = 2_000_000_000
    with patched(relay.jobs, add=lambda *a: (_ for _ in ()).throw(AssertionError(f"a pass started a hub job {a}"))), \
            mpatch(NAME, envs={"base": ("spec", "cu128"), "alt": "spec"}):
        hb = EV.spec_hash("base", "cu128")
        ts = {"ok": {hub: True}, "taskq": {Q: {"tasks": []}}, "jobs": {hub: []}}

        def pass_(envs_st, dry=False):
            with patched(relay, remote_status=lambda n, ws=(), errors=None: dict(envs_st=envs_st, now=now, bundle="bX"), wanted_bundle=lambda: ("bX", "/nonexistent"),
                         write_status=lambda *a, **kwargs: None, plan=lambda *a, **kwargs: ([], {})):
                return observed(ts, NAME, dry)
        pid = proto.alert_id("site", NAME, "env")
        assert set(pass_({})["envs"].values()) == {proto.ENV_STATE["unobserved"]}
        empty = {"base": {}, "alt": {}}
        c = pass_(empty)
        p = c["stuck"].get(pid)
        assert list(c["stuck"]) == [pid] and p["data"]["envs"] == {"base": "not built", "alt": "not built"}, c["stuck"]
        assert "base (not built), alt (not built)" in p["msg"] and p["msg"].endswith(f"taskq site env {NAME} --build") and "level" not in p, p
        import plain
        assert f"taskq site env {NAME}" in plain.problem(pid, p) and "base: not built" in plain.problem(pid, p), plain.problem(pid, p)
        assert pass_(empty, dry=True)["stuck"] == c["stuck"]
        ok("not built: one problem site:<machine>:env listing each env (base first) with its state and the command; no hub job; a dry pass says the same")
        c = pass_({"base": dict(ok=hb, built=hb, active=True), "alt": dict(failed=f"{EV.spec_hash('alt', EV.spec_variant(NAME, 'alt'))} {now - 60} rc 1")})
        assert c["stuck"][pid]["data"]["envs"] == {"alt": "check failed"}, c["stuck"]
        c = pass_({"base": dict(failed=f"{hb} {now - 60} nospace 5000000000 1000000000"), "alt": dict(ok="0" * 64, active=True)})
        assert c["stuck"][pid]["data"]["envs"] == {"base": "no space", "alt": "spec changed"}, c["stuck"]
        c = pass_({"base": dict(building=f"{hb} {now - 60}"), "alt": dict(building=f"x {now - 60}")})
        assert c["stuck"][pid]["level"] == "info" and "building" in c["stuck"][pid]["msg"], c["stuck"]
        ha = EV.spec_hash("alt", "cu128")
        c = pass_({"base": dict(ok=hb, built=hb, active=True), "alt": dict(ok=ha, built=ha, active=True)})
        assert c["verified"] == {"base": hb, "alt": ha}
        assert c["rs"]["environments"]["alt"] == {"state": "ok", "variant": "cu128"}
        K = "exp/pinned"
        task = mtask(K)
        action = dict(op="stage", key=K, nice=5)
        with patched(relay, push_switches=lambda *a, **kw: ([], {}), job_fate=lambda *a, **kwargs: ([], {}),
                     plan_worker_start=lambda *a, **kw: ([], "", {}),
                     log=lambda *a: None), patch.object(relay, "execute", return_value=[]) as run:
            with patch.object(EV, "resolve", side_effect=AssertionError("re-resolved a selected version")):
                relay.finish(S0([task]), NAME, c, [action], "", False)
                sent = run.call_args.args[1][0]
                cmd = shlex.split(relay.STAGE.command(NAME, K, sent))
                pins = json.loads(cmd[cmd.index("--env-pins") + 1])
                assert RT.remote_spec(task["spec"], NAME, pins)["env_pins"] == {"base": hb}
                with TestCase().assertRaises(relay.RelayError):
                    RT.remote_spec(task["spec"], NAME, {})
            relay.finish(S0([task]), NAME, dict(c, verified={}), [action], "", False)
            assert run.call_args.args[1] == []
        ok("first placement passes only the selected task's verified versions, and waits without them")
        assert c["stuck"] == {}, c["stuck"]
        ok("check failed, no space, spec changed are listed; only building: recorded, not pushed (level info); all ready: no problem")
        for row, ready in ((dict(ok=hb, built=hb, active=True), True), (dict(ok=hb, built=hb, active=False), False),
                           (dict(ok=hb, built=hb, active=True, building=f"{hb} {now - 60}"), False), (dict(ok=hb), False)):
            c = pass_({"base": row})
            site = fixture_site(NAME, RS(), {}, {}, states=c["envs"])
            assert ("base" in site.envs) == ready == ("base" not in c["stuck"][pid]["data"]["envs"]), c
        assert "base" not in fixture_site(NAME, RS(), {}, {}).envs
        ok("placement and alerts agree on ready, building, missing activation and incomplete status")
        M.MACHINES[NAME]["envs"] = {"base": ("spec", "cu128")}
        old, new = [record(k)["shared"][0] for k in ("old", "new")]
        with patch.object(RM, "op", return_value=dict(freed=2e9, removed=[old, new], free=2e9)) as gc, \
                patched(relay, remote_status=lambda n, ws=(), errors=None: dict(envs_st={}, now=now, bundle="bX", free=0), wanted_bundle=lambda: ("bX", "/nonexistent"),
                        write_status=lambda *a, **kwargs: None, plan=lambda *a, **kwargs: ([], {})):
            with mpatch(NAME, budget=None):
                assert relay.cleanup(NAME, dict(free=0)) == ([], False)
            with mpatch(NAME, budget=(100, 10)):
                ST.update_state(lambda st: st.setdefault("cold", {}).update({NAME: {new: 2.0, old: 1.0}}))
                with patch.object(ST, "load_state", side_effect=AssertionError("cold paths read unnecessarily")):
                    assert relay.cleanup(NAME, dict(free=100e9)) == ([], False)
                c = observed(ts, NAME, False)
                assert relay.cleanup(NAME, dict(free=0)) == ([], False)
            gc.assert_called_once_with(NAME, "gc", dict(soft_gb=100, cold=[old, new]))
        assert not ST.cold_of(ST.load_state(), NAME)
        assert any("cleanup: removed 2 unused input paths, freed 2 GB, 2 GB free" in n for n in c["notes"]), c["notes"]
        ok("each pass runs the cleanup: cold inputs oldest first with the machine's free space; removed ones leave cold")
        open(os.path.join(T, "master_down"), "w").close()
        try:
            c = observed(ts, NAME, False)
            assert c["rs"] is None and pid not in c["stuck"]
            assert EV.read_rows(NAME, ["base"]) is None
        finally:
            os.remove(os.path.join(T, "master_down"))
        ok("with the ssh master down: unreadable, no env problem from it, no new connection")


def test_stream_progress():
    """Stream stderr while running: every line goes to say and into the returned stderr (no racing with the stdout reader);
    stdin is fed and stdout is complete; timeout → 124."""
    prog = ("import sys\nd = sys.stdin.read()\nfor i in range(3000):\n    print(f'progress {i}', file=sys.stderr, flush=True)\n"
            "print('pull: last line', file=sys.stderr)\nprint(d * 2)\nsys.exit(3)\n")
    for _ in range(5):
        said = []
        rc, out, err = C.run([sys.executable, "-c", prog], input="ab", timeout=60, say=said.append)
        lines = err.splitlines()
        assert rc == 3 and out == "abab\n" and len(lines) == 3001 and lines[-1] == "pull: last line" and said == lines, (rc, out, len(lines))
    rc, out, err = C.run([sys.executable, "-c", "import time; time.sleep(30)"], input="", timeout=1, say=lambda m: None)
    assert rc == 124 and "timed out after 1 s" in err, (rc, err)
    ok("stream_progress: no stderr line is lost (say gets the same as the return value), stdin is fed, stdout is complete; timeout → 124")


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
    with patched(RT, pipeline_mounts=lambda _: dict(mounts=[])), \
            patched(ST, keys_of=lambda st, n: {"k": record("k", claim_token="t", remote_added=900.0)}, fetch_receipt=lambda *a, **kw: None), \
            patched(RT.taskq, claim_info=lambda _: dict(assigned=NAME, token="t")):
        with patched(RM, op=lambda *a, **kw: dict(success="a"*64, items=[], links=[], mounted_dirs=[]), store_op=op_fail), raises(RT.RelayError) as err:
            RT.fetch(NAME, "k", token="t", say=lambda m: None)
        assert "to the store" in str(err.exception) and "site_ops failed" in str(err.exception), err.exception
        with patched(RM, op=op_fail), raises_regex(RT.RelayError, "could not list outputs of k"):
            RT.fetch(NAME, "k", token="t", say=lambda m: None)
    ok("fetch: failing to list remotely or pull on the store raises RelayError (like not done or no record), so callers handle one error")


# ---------------- 4. single site_ops operations ----------------
def run_op(what, R, data, wait=True):
    """Run one site_ops.py operation locally (root R) → (exit code, result, stderr); wait=False → the process."""
    if wait:
        return fixture.site_op(what, R, data)
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "site_ops.py"), *proto.site_args(what)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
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
    files = [[p.name, p.stat().st_size, p.stat().st_mtime_ns, SO.C.sha256(p)]]
    assert SO.absent(T, files) == [p.name]
    ok("an existing hard link cannot satisfy a writable workspace")


def test_place_lock():
    """Wait for cleanup to release the data lock before checking or preparing files."""
    import fcntl
    R = fixture.tmpdir(dir=T, prefix="pl_")
    os.makedirs(os.path.join(R, "state"))
    root = record("D1")["private"]
    write_bytes(os.path.join(R, "data", root, "a.dat"), b"a")
    x = os.stat(os.path.join(R, "data", root, "a.dat"))
    lk = open(os.path.join(R, proto.ROOT["data_lock"]), "w")
    fcntl.flock(lk, fcntl.LOCK_EX)
    files = [[root + "/a.dat", x.st_size, x.st_mtime_ns, hashlib.sha256(b"a").hexdigest()],
             [root + "/b.dat", 1, 1, hashlib.sha256(b"b").hexdigest()]]
    fixture.delivered(R, root)
    p = run_op("prepare_copy", R, fixture.copy_request("D1", root, files), wait=False)
    t0 = time.time()
    while p.poll() is None and time.time() - t0 < 30 and not blocked_on_lock(p.pid):
        time.sleep(0.05)
    waited = p.poll() is None and blocked_on_lock(p.pid)
    fcntl.flock(lk, fcntl.LOCK_UN)
    lk.close()
    out = C.json_frame(p.stdout.read())
    p.wait(timeout=30)
    assert waited and p.returncode == 0 and set(out["missing"]) == {root + "/a.dat", root + "/b.dat"} and out["free"] >= 0, (waited, p.returncode, out)
    ok("prepare_copy waits for the data lock and reports incomplete files")


def test_logs_exact():
    """Fetch and drop only take this task's own part logs: key a/b does not take a/b/c's."""
    R = fixture.tmpdir(dir=T, prefix="lg_[literal]_")
    L = os.path.join(R, "data", proto.TASK_LOGS)
    os.makedirs(L)
    mine = ["X__tr__123_part1.log", "X__tr__w7e2837_part2.log", "X__tr__gpuhost-202611041200_part1.log"]
    other = ["X__tr__0__123_part1.log", "X__tr__0__w7e2837_part1.log", "X__trx__1_part1.log"]
    for f in mine + other:
        open(os.path.join(L, f), "w").close()
    import ws
    out = ws.mounted_copy("X/tr")
    os.makedirs(os.path.join(R, "data", out))
    fixture.delivered(R, out, 5)
    rc, res, err = run_op("list", R, dict(out=out, added=5, rw_targets=[], key="X/tr"))
    assert rc == 0 and sorted(os.path.basename(i[0]) for i in res["items"]) == sorted(mine), (rc, res, err)
    rc, n, err = run_op("drop", R, dict(key="X/tr", added=5))
    assert rc == 0 and sorted(os.listdir(L)) == sorted(other), (rc, err, os.listdir(L))
    ok("part logs are recognized as <key>__<job>_part<N>.log: logs of a key that extends the prefix (a/b and a/b/c) are not fetched or removed")


def test_bundle_since():
    saved = ST.load_state()
    try:
        relay.record_report(NAME, "b1", 1, {})
        relay.record_report(NAME, "b1", 2, {})
        relay.record_report("other", "b2", 3, {})
        assert ST.load_state()["site_code"][NAME] == dict(bundle="b1", since=1)
        relay.record_report(NAME, "b2", 4, {})
        assert ST.load_state()["site_code"][NAME] == dict(bundle="b2", since=4)
    finally:
        ST.update_state(lambda x: (x.clear(), x.update(saved)))
    ok("only a confirmed site switch resets its own transfer budget")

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


def test_prepared_stage(sp):
    """Exercise the actual sender and receiver on two successive Hub assignments."""
    key, source = sp["key"], "site-slurm"
    store = relay.taskq.ST()
    assert store.claim_new(key, dict(assigned=source, token="source"))
    sends, send = [], RM.store_op
    def count(what, data, **kw):
        if what == "send":
            sends.append(data["files"])
        return send(what, data, **kw)
    try:
        with patched(RT, lookup=lambda k: sp), patched(RM, store_op=count):
            assert RT.stage(NAME, key, nice=5, token="source", prepare_from=source) == key
            assert len(sends) == 1 and sends[0]
            assert key not in ST.keys_of(ST.load_state("keys"), NAME)
            assert relay.taskq.claim_info(key)["assigned"] == source
            store.claim_put(key, dict(assigned=NAME, token="target"))
            assert RT.stage(NAME, key, nice=5, first=True, token="target") == key
            assert len(sends) == 1
            rec = ST.keys_of(ST.load_state("keys"), NAME)[key]
            assert rec["accepted"] and rec["claim_token"] == "target"
    finally:
        store.claim_drop(key)
        RT.drop_remote(NAME, key)
        relay.cleanup(NAME, dict(free=0))
    ok("cross-site preparation sends once, leaves ownership at the source and reuses inputs on final admission")


def test_parallel_same_target(sp):
    """Two stagings of tasks with the same inputs on one executor at once (hub processes, here threads): input work for one
    executor runs one at a time, so the files are pushed once and the second finds them there."""
    import threading
    RT.lookup = lambda k: sp
    assert relay.taskq.ST().claim_new(sp["key"], dict(assigned=NAME, token="test"))
    calls, real_op, real_store = [], RM.op, RM.store_op

    def op(name, what, *a, **kw):
        r = real_op(name, what, *a, **kw)
        if what == "prepare_copy":
            calls.append(("prepare_copy", len(r["missing"]), threading.get_ident()))
        if what == "queue" and a[0]["action"] == "verify":
            calls.append(("verify", 0, threading.get_ident()))
        return r

    def store_op(what, data, **kw):
        if what != "send":
            return real_store(what, data, **kw)
        calls.append(("send", len(data["files"]), threading.get_ident()))
        time.sleep(0.5)  # a slow transfer: the other staging would check availability in the meantime
        r = real_store(what, data, **kw)
        calls.append(("pushed", 0, threading.get_ident()))
        return r

    try:
        with patched(RM, op=op, store_op=store_op), ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(RT.stage, NAME, sp["key"], nice=5, token="test", say=lambda m: None) for _ in range(2)]
            for job in jobs:
                job.result()
        assert [c[:2] for c in calls] == [("prepare_copy", calls[0][1]), ("send", calls[0][1]), ("pushed", 0), ("prepare_copy", 0), ("verify", 0)] and calls[0][1] > 0, calls
        assert calls[4][2] != calls[0][2], calls
    finally:
        relay.taskq.ST().claim_drop(sp["key"])
        RT.drop_remote(NAME, sp["key"])
        relay.cleanup(NAME, dict(free=0))
    ok("two stagings of the same inputs to one executor at once: one at a time, pushed once, the second finds them there")


def test_stage_limits(sp):
    """A staging's file lists and checks run out of time in minutes (growing with the file count) and are retried; only the
    push of the data may take days. The staging lock records its holder; held past STAGE_HOLD it is a problem until let go.
    A staging waiting for the lock gives up once the hub queue no longer wants its task."""
    import threading
    RT.lookup = lambda k: sp
    assert relay.taskq.ST().claim_new(sp["key"], dict(assigned=NAME, token="test"))
    real_op, calls, seen = RM.op, [], []

    def op(name, what, data=None, timeout=600, **kw):
        calls.append((what, timeout, data))
        if what == "prepare_copy":
            seen.append(RT.lock_holder(NAME))
        return real_op(name, what, data, timeout, **kw)
    try:
        with patched(RM, op=op):
            RT.stage(NAME, sp["key"], nice=5, token="test", say=lambda m: None)
        t = {w: (to, d) for w, to, d in calls}
        n = len(RT.Inventory(t["prepare_copy"][1]).files)
        assert t["inventory"][0] == proto.META_MAX and n > 0, calls
        assert t["prepare_copy"][0] == min(proto.META_MAX, proto.META_TIMEOUT + proto.META_PER_FILE * n), calls
        assert all(to == proto.MOVE_TIMEOUT for w, to, _ in calls if w == "send") and "send" in t, calls
        assert seen[0]["who"] == sp["key"] and seen[0]["pid"] == os.getpid() and time.time() - seen[0]["since"] < 60, seen
        assert RT.lock_holder(NAME) is None
        ok("staging: export and place each get META_TIMEOUT plus META_PER_FILE per file (at most META_MAX); only the push "
           "keeps MOVE_TIMEOUT; the lock holder (task, pid, since) is readable while it works, nobody once it is done")

        def slow(name, what, data=None, timeout=600, **kw):
            if what == "prepare_copy":
                raise RuntimeError(f"prepare_copy failed on {name} (124): timed out")
            return real_op(name, what, data, timeout, **kw)
        relay.taskq.ST().claim_drop(sp["key"])
        RT.drop_remote(NAME, sp["key"])
        assert relay.taskq.ST().claim_new(sp["key"], dict(assigned=NAME, token="test"))
        with patched(RM, op=slow), raises_regex(relay.RelayError, "will retry") as err:
            RT.stage(NAME, sp["key"], nice=5, token="test", say=lambda m: None)
        assert "prepare_copy" in str(err.exception), err.exception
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
                        assert RT.stage(NAME, sp["key"], nice=5, token="test", say=said.append) is None
                    assert not [c for c in calls if c[0] in ("send", "prepare_copy")], calls
        assert RT.lock_problem(NAME, now=far) == {} and RT.lock_holder(NAME) is None
        with RT.target_lock(NAME, wait=False):
            p = RT.lock_problem(NAME, now=far)
            assert "cleanup of unused inputs" in list(p.values())[0]["msg"], p
        ok("staging lock: held past STAGE_HOLD → site:<machine>:stagelock naming the task (or cleanup), gone once let go; a staging "
           "waiting for it asks every STAGE_POLL whether the hub queue still wants its task and gives up (nothing moved) when not")
        assert threading.active_count() >= 1
    finally:
        relay.taskq.ST().claim_drop(sp["key"])
        RT.drop_remote(NAME, sp["key"])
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
        stopped[key] = proto.stop_record(proto.STOP_CUT, "2026-12-11 10:00:00", why)
        return stopped[key]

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

            def ends(i, row, epochs=0, since=None):
                view.clear()
                view[K] = dict(runs=[dict(epochs_done=epochs)] if epochs else [])
                t = dict(rtask(K, "claimed", worker=str(i)), **({} if since is None else dict(since=since)))
                one(RS(t, squeue=[job(i), job(504)]))
                one(RS(squeue=[job(504)]), [f"{i}|{row}"])
                return (ST.load_state()["jobfate"][NAME].get("cuts") or {}).get(K, {}).get("n", 0)
            evs.clear()
            tl = "TIMEOUT|0:0|2026-12-01T10:00:00|2026-12-04T10:00:00|3-00:00:00|None"
            pre = "PREEMPTED|0:0|2026-12-01T10:00:00|2026-12-01T12:00:00|02:00:00|None"
            assert ends(701, f"CANCELLED by {me}|0:15|2026-12-01T10:00:00|2026-12-01T12:00:00|01:00:00|None") == 0
            assert ends(702, tl, epochs=3) == 0
            assert ends(703, "NODE_FAIL|0:0|2026-12-01T10:00:00|2026-12-01T12:00:00|02:00:00|None") == 0
            assert ends(704, pre, epochs=5) == 0
            assert ends(705, pre) == 1 and len(runs) == 1
            w = [a[1] for a, _ in evs]
            assert "was cancelled by you after running 1.0 h" in w[0] and "hit its time limit after 72.0 h" in w[1] and "its node failed" in w[2] \
                and "was preempted after 2.0 h" in w[4], w
            ok("job_fate: your own cancels, node failures, and a time limit or preemption after which the task finished more epochs than at its last cut "
               "are not counted; a preemption without new epochs counts towards JOB_CUTS")
            assert ends(706, tl, since=finished_at - 3 * 86400) == 2 and runs[-1] == ["stop", "--why", proto.JOB_LIMIT_WHY, "--", K], runs
            lines, p = one(RS(squeue=[job(504)]))
            assert list(p) == [cid] and p[cid]["data"]["limit"] and "cannot finish within the worker job's time limit and finished no new epoch" in p[cid]["msg"] \
                and f"taskq resume {K}" in p[cid]["msg"], p
            assert any(kw.get("key") == K and "start from zero" in a[1] for a, kw in evs), evs
            stopped.pop(K)
            assert one(RS(squeue=[job(504)]))[1] == {} and "cuts" not in ST.load_state()["jobfate"][NAME]
            ok("job_fate: a time limit on a task without new epochs stops it at the first cut (it would restart from zero), with the same "
               "problem saying so and taskq resume")
            full = finished_at - 3 * 86400
            assert [ends(i, tl, epochs=e, since=full) for i, e in ((720, 6), (721, 8), (722, 12))] == [0, 0, 0] and not stopped
            assert ends(723, tl, epochs=12, since=full) == 1 and runs[-1] == ["stop", "--why", proto.JOB_LIMIT_WHY, "--", K], runs
            stopped.pop(K)
            one(RS(squeue=[job(504)]))
            ok("job_fate: a task whose finished epochs keep growing across full time limits keeps going; once a full cut adds no epoch "
               "(it restarted from zero) it is stopped")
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
    current = {"keys": {NAME: {key: record(key, claim_token="good", accepted=True, remote_added=900.0)}}}
    old = {"keys": {NAME: {key: record(key, claim_token="old", accepted=True, remote_added=900.0)}}}
    calls, starts = [], []

    def run(rs, actions=(), refreshed=None, state=current, master=None):
        calls.clear()
        starts.clear()
        with patched(relay, push_switches=lambda *a, **kw: ([], {}), job_fate=lambda *a, **kwargs: ([], {}),
                     execute=lambda *a, **kwargs: [], remote_status=lambda n, wse: (calls.append(n), refreshed)[1],
                     topup=lambda n, body, **kwargs: ([["started"]] if body["taskq"]["tasks"][0]["state"] == "free" else [], "", {}),
                     submit=lambda n, workers: (starts.extend(workers) or [], {}), log=lambda *a: None), \
                patched(ST, load_state=lambda *a, **kw: state), \
                patched(relay.taskq, stopped_info=lambda k: None,
                        claim_info=lambda k: dict(assigned=NAME, token="good")):
            return relay.finish(S0([master or mt]), NAME, dict(rs=rs, acts=list(actions), stuck={}, notes=[], st=state), [], "", False)

    for rs, state in ((mixed, current), (status, old), (RS(rtask(orphan, "free")), current)):
        _, problems = run(rs, state=state)
        assert not starts and next(iter(problems.values()))["msg"].find("authorization") >= 0
    for master in (dict(mt, control_error=True), dict(mt, claim_token=None)):
        _, problems = run(status, master=master)
        assert not starts and problems
    ok("worker start is withheld for orphaned, unreadable or replaced placements, even beside normal work")
    _, problems = run(status, [dict(op="rstop", key=key)], refreshed=status, master=dict(mt, state="stopped"))
    assert not starts and calls == [NAME] and problems
    _, problems = run(status, [dict(op="rstop", key=key)], refreshed=stopped, master=dict(mt, state="stopped"))
    assert not starts and calls == [NAME] and not problems
    _, problems = run(stopped, [dict(op="rresume", key=key)], refreshed=status)
    assert starts and calls == [NAME] and not problems
    _, problems = run(status, [dict(op="forget", key=key)], refreshed=None)
    assert not starts and calls == [NAME] and problems
    ok("once-per-site queue refresh after a synchronous change prevents stale dispatch and starts a restored authorized task")


# ---------------- 5. pushing bundles ----------------
def test_deploy_cleanup():
    """Prune old bundles: keep current, the newest 3, anything touched within 4 days (a running worker touches its bundle
    every loop), and anything touched since an hour before the earliest claim among tasks still claimed (after a worker
    switches bundles, tasks it carries on still use the bundle from claim time); claims=None (unknown) keeps all old bundles;
    temp files left by interrupted deploys are removed after a day."""
    src = os.path.join(T, "dk_src")
    write_bytes(os.path.join(src, "f"), b"x")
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
        write_bytes(os.path.join(src, "d", f"f{i}"), os.urandom(4096))
    full = lambda r, b: sum(len(fs) for _, _, fs in os.walk(os.path.join(r, "code", b)))  # noqa: E731
    tb = subprocess.run(["tar", "-C", src, "-cf", "-", "."], capture_output=True, check=True).stdout
    at = tarfile.open(fileobj=io.BytesIO(tb)).getmembers()[100].offset  # break between two files: tar does not complain
    cut = fake_ssh("cut_ssh", f'head -c {at} | {FAKE} "$@"')
    r = fixture.tmpdir(dir=T, prefix="deploy it's here ")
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
    """Summarize the snapshot without printing every task or worker record."""
    sp = dict(env="e1")
    rs = dict(taskq=dict(enabled=True, tasks=[dict(key="a/b", nice=3, state="claimed", note="", spec=sp),
                                             dict(key="a/c", nice=0, state="done", note="", spec=sp)]),
              free=5e9, bundle="b1", squeue=[["1", "a", "RUNNING", "1:00", "q", "n1"], ["2", "b", "PENDING", "0:00", "q", "(Priority)"],
                                             ["3", "c", "PENDING", "0:00", "q", "(Priority)"]])
    buf = io.StringIO()
    with patched(relay, remote_status=lambda name, ws=(), errors=None: rs), contextlib.redirect_stdout(buf):
        assert relay.main(["status", NAME]) == 0
    out = buf.getvalue()
    assert "2 tasks" in out and "running 1" in out and "back 1" in out and "a/b" not in out, out
    assert "5 GB free" in out and "Slurm jobs 1 running, 2 queued (Priority 2)" in out and "environments unknown" in out, out
    rs["taskq"]["tasks"][0]["claim_confirmed"] = False
    rs.update(jobs=[dict(name="private-worker", state="failed")], free=None, envs_st={})
    buf = io.StringIO()
    with patched(relay, remote_status=lambda name, errors=None: rs), contextlib.redirect_stdout(buf), \
            patched(relay.EV, site_states=lambda name, rs: dict(a="ok", b="building")):
        assert relay.main(["status", "site-res"]) == 0
    out = buf.getvalue()
    assert "unobserved 1" in out and "1/2 environments ready" in out and "b (building)" in out, out
    assert "free space unknown" in out and "taskq jobs site-res" in out and "private-worker" not in out, out
    with patched(relay.ST, load_state=lambda *a: {}):
        assert relay.code_line("b1") == "code b1" and relay.code_line(None) == "code unknown"
    with patched(relay.ST, load_state=lambda *a: dict(bundle_for={"0123456789abc:cfg": "b1"})):
        assert relay.code_line("b1") == "code b1 (core 0123456, current)", relay.code_line("b1")
    with patched(relay.ST, load_state=lambda *a: dict(bundle_for={"0123456789abc:cfg": "b2"})):
        assert "switching to b2 (core 0123456)" in relay.code_line("b1"), relay.code_line("b1")


def test_displace_transfer():
    """finish stops the planned input transfer, then withdraws the claim only when no copy was recorded."""
    K = "D9_t/tr/0"
    d = cfg.state(proto.JOBS)
    released = []
    common = dict(push_switches=lambda *a, **kw: ([], {}), job_fate=lambda *a, **kw: ([], {}), remote_status=lambda *a: None,
                  plan_worker_start=lambda *a, **kw: ([], "", {}), submit=lambda *a: ([], {}), log=lambda *a: None)

    def run(records, jid, token="tok", **jobs_):
        released.clear()
        c = dict(rs=RS(), acts=[], stuck={}, notes=[], st={}, rt={})
        action = dict(op="withdraw", key=K, why="X (nice 1) takes its gpu ready slot", transfer=(jid, relay.jobs.record(d, jid)[1]), unstaged=True, token="tok")
        with patched(relay, **common), patched(ST, load_state=lambda *a, **kw: dict(keys={NAME: records})), \
                patched(relay.RT, check_claim=lambda *a, **kw: None), patched(relay.jobs, **(jobs_ or dict(get=relay.jobs.get))), \
                patched(relay.taskq, assignment_release_block=lambda k: None, claim_info=lambda k: dict(assigned=NAME, token=token),
                        find_task=lambda k: mtask(K, added=900), release_assignment=lambda n, k, t, note=None, **kw: released.append(k)):
            return relay.finish(S0([mtask(K, added=900)]), NAME, c, [action], "", False)[0]

    def start():
        return relay.jobs.start(d, f"{relay.STAGE.step}:{K}", "sleep 60", step=relay.STAGE.step, key=K, to=NAME,
                                label="stage", claim_token="tok")
    jid = start()
    msgs = [str(m) for m in run({}, jid)]
    assert released == [K] and relay.jobs.get(d, jid).get("withdrawn"), (released, msgs)
    assert any("stopped the input transfer" in m for m in msgs), msgs
    jid = start()
    msgs = [str(m) for m in run({K: record(K)}, jid)]
    assert released == [] and relay.jobs.get(d, jid).get("withdrawn") and any("checked next pass" in m for m in msgs), msgs
    jid = start()
    msgs = [str(m) for m in run({}, jid + 1)]
    assert released == [] and relay.jobs.get(d, jid)["state"] == "running" and any("no longer the one planned" in m for m in msgs), msgs
    relay.jobs.stop_all(d, jid)
    ok("a displaced input transfer is stopped and its job record retained; the claim goes back to the hub queue only when no copy"
       " was recorded, and a transfer that is no longer the planned one is left alone")
    jid = start()
    real_get = relay.jobs.get
    def late(*args, **kwargs):
        return real_get(*args, **kwargs) if kwargs.get("strict") else None
    msgs = [str(m) for m in run({}, jid, get=late)]
    assert released == [] and any("has not ended yet" in m for m in msgs), msgs
    msgs = [str(m) for m in run({}, jid)]
    assert released == [] and any("no longer the one planned" in m for m in msgs), msgs
    ok("a stopped transfer whose job record could not be confirmed (lost receipt) keeps the claim; the next pass finds no running"
       " transfer and does not release on a stale plan")
    jid = start()
    msgs = [str(m) for m in run({}, jid, token="other")]
    assert released == [] and relay.jobs.get(d, jid)["state"] == "running" and any("claim changed" in m for m in msgs), msgs
    relay.jobs.stop_all(d, jid)
    ok("a withdrawal whose claim was cancelled or replaced before it ran stops nothing")


def test_replace_training():
    old, first, second, new = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0", "D4_w/tr/0"
    job = lambda jid: [jid, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    report = dict(worker="201", sampled=100, tasks=[old], can_replace=True, claiming=False)
    def run(state, extra=False, drained=False, shared=None):
        rows = [mtask(k, nice=50, order=i) for i, k in enumerate((old, first, second))]
        rows.append(mtask(new, nice=30) if state else mtask(new, "free", None, nice=30))
        remote = [dict(rtask(k, "free"), nice=50) for k in (first, second)]
        if shared:
            rows[1]["nice"] = shared
            remote[0] = dict(rtask(first, "claimed", "201"), nice=shared, run_id="other")
        remote.append(dict(rtask(old, "claimed", "201"), nice=50, run_id="live"))
        if state:
            remote.append(dict(rtask(new, state, "202" if state == "claimed" else None), nice=30))
        for a in remote:
            a["spec"].update(device="gpu", env="base")
        rs = RS(*remote, now=101, worker_usage=[report], squeue=[job("201")] + ([job("202")] if extra else []))
        ctx = {NAME: dict(rs=rs, st=keymap(*(r["key"] for r in remote)))}
        s = S0(rows)
        if drained:
            s = drained_s(s, {NAME: dict(why="closed")})
        return assign(s, ctx)[0][NAME]
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})):
        assert ops(run(None)) == [("take", new)]
        swap, = run("free")
        assert swap["op"] == "replace" and swap["key"] == old and swap["plan"]["new"]["key"] == new, swap
        planned = [mtask(old, nice=50, added=100), mtask(new, nice=30, added=200)]
        current = {r["key"]: dict(r) for r in planned}
        action = dict(swap, added=900.0)
        with (holding(), patched(ST, load_state=lambda *a, **kw: keymap(old, new)),
              patched(relay.taskq, find_task=current.get, stopped_info=lambda *a, **kw: None, assignment_block=lambda *a: None),
              patch.object(RM, "edit", return_value=RM.Edit("ok")) as edit):
            msgs = relay.execute(NAME, [action], S0(planned))
            assert edit.call_count == 1, msgs
            edit.assert_called_with(NAME, "replace", old, added=900.0, plan=swap["plan"])
            current[new]["nice"] = 60
            relay.execute(NAME, [action], S0(planned))
            assert edit.call_count == 1
        assert run("claimed") == []
        report["replacing"] = True
        assert run("free") == []
        del report["replacing"]
        for args in (dict(extra=True), dict(drained=True)):
            assert not any(a["op"] == "replace" for a in run("free", **args))
        report.update(tasks=[old, first], replace_refused="live")
        workers = M.workers
        with patch.object(M, "workers", side_effect=lambda *a, **kw: [dict(w, slots=2) for w in workers(*a, **kw)]):
            for nice in (50, 49):
                swap, = run("free", shared=nice)
                assert swap["plan"]["run"] == "other", swap
    ok("Hub interrupts one exact run only after verified delivery and only without another compatible opening")


def test_arrived_gpu_priority():
    """An automatic move left a ready copy on a site whose jobs are still queued."""
    high, running, waiting = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0"
    target = "site-slurm"
    job = ["101", "late-plover", "RUNNING", "1:00", "long", "node"]
    report = dict(worker="101", sampled=100, tasks=[running], can_replace=True, claiming=False)

    def run(nice=36, *, receipt=False, local=False, worker=report):
        rows = [mtask(high, nice=35), mtask(running, assigned=target, nice=nice), mtask(waiting, assigned=target, nice=38)]
        src = RS(dict(rtask(high, "free"), nice=35), squeue=[job] if local else [])
        dst = RS(dict(rtask(running, "claimed", "101"), nice=nice, run_id="live"), dict(rtask(waiting, "free"), nice=38),
                 now=101, worker_usage=[worker], squeue=[job], prepared=prepared([high]) if receipt else {})
        ctx = {NAME: dict(rs=src, st=keymap(high)), target: dict(rs=dst, st=keymap(running, waiting, name=target))}
        placed = {}
        out, _ = assign(dict(S0(rows), arrived={high}), ctx, placed=placed)
        return out, placed["tasks"].get(high)

    with sites_as({}), mpatch(target, ready=1), patch("mounted.export", return_value=(10e9, {})):
        out, choice = run()
        assert not out[NAME] and ops(out[target]) == [("stage", high)], out
        assert out[target][0]["prepare_from"] == NAME and choice["why"]["code"] == "direct_first", choice
        assert choice["victim"] == waiting, choice
        out, _ = run(receipt=True)
        assert ops(out[NAME]) == [("withdraw", high)] and out[NAME][0]["direct"] == target and not out[target], out
        for change in (dict(local=True), dict(nice=35), dict(nice=34), dict(worker=dict(report, can_replace=False))):
            out, _ = run(receipt=True, **change)
            assert not any(out.values()), (change, out)
    ok("an already moved GPU task can preempt lower priority work after preparation and a fresh check of both sites")


def test_directed_move():
    """A ready copy that cannot start where it is moves to an executor that can start it sooner (relay.movers, refill.choose)."""
    A, B, C, L = "D1_x/tr/0", "D2_y/tr/0", "D3_z/tr/0", "D4_w/tr/0"
    Y = "site-slurm"
    job = lambda jid: [jid, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    busy_x = lambda *ts, **kw: RS(rtask(B, "busy", "201"), *ts, squeue=[job("201")], **kw)  # noqa: E731
    idle_y = lambda *ts, **kw: RS(*ts, squeue=[job("101")], **kw)  # noqa: E731
    hub = [mtask(A, nice=2), mtask(B, "busy")]

    def run(mt, ctxs, placed=None, s=None):
        s = s or S0(mt)
        out, why = assign(s, {n: dict(dict(rs=rs, st=st), **kw) for n, (rs, st, *more) in ctxs.items() for kw in [more[0] if more else {}]},
                          placed=placed)
        return {n: [(a["op"], a["key"]) + ((a["direct"],) if a.get("direct") else ()) for a in v] for n, v in out.items()}, s

    with sites_as({}), patch("mounted.export", return_value=(10e9, {})):
        shown = {}
        out, _ = run(hub, {NAME: (busy_x(rtask(A, "free")), keymap(A, B)), Y: (idle_y(), {})}, shown)
        assert out == {NAME: [], Y: [("stage", A)]}, out
        ready = (idle_y(prepared=prepared([A])), {})
        out, _ = run(hub, {NAME: (busy_x(rtask(A, "free")), keymap(A, B)), Y: ready})
        assert out == {NAME: [("withdraw", A, Y)], Y: []}, out
        out, _ = run(hub, {NAME: (busy_x(rtask(A, "claimed", "201")), keymap(A, B)), Y: ready})
        assert out == {NAME: [], Y: []}, out
        d = shown["tasks"][A]
        assert d["op"] == "direct" and d["why"]["code"] == "direct_idle" and d["frm"] == NAME, d
        assert relay.reason_text(d["why"]) == f"moves from {NAME} to {Y}: {Y} can start it sooner (a free gpu worker there)"
        ok("directed move: a claimed copy waiting on a busy executor is withdrawn and sent only to one with an idle worker")
        out, _ = run(hub, {NAME: (busy_x(rtask(A, "free")), keymap(A, B)), Y: (idle_y(accepts=[]), {})})
        assert out == {NAME: [], Y: []}, out
        ok("no directed move to an executor whose bundle does not report taking first (proto.ADD_FEATURES in its status)")
        out, _ = run([mtask(A, "busy", nice=2)], {NAME: (RS(rtask(A, "busy", "201"), squeue=[job("201")]), keymap(A)), Y: (idle_y(), {})})
        assert out == {NAME: [], Y: []}, out
        out, _ = run(hub, {NAME: (RS(rtask(B, "busy", "201"), rtask(A, "free"), squeue=[job("201"), job("202")]), keymap(A, B)),
                           Y: (idle_y(), {})})
        assert out == {NAME: [], Y: []}, out
        urgent = [mtask(C, assigned=Y, nice=1)]
        out, _ = run(hub + urgent, {NAME: (busy_x(rtask(A, "free")), keymap(A, B)), Y: (RS(rtask(C, "free")), keymap(C, name=Y))})
        assert out == {NAME: [], Y: []}, out
        ok("a running copy or one that can start locally stays put, and a queue without an opening attracts no move")
        out, _ = run(hub, {NAME: (busy_x(rtask(A, "free")), keymap(A, B)), Y: (idle_y(), {})}, s=dict(S0(hub), arrived={A}))
        assert out == {NAME: [], Y: [("stage", A)]}, out
        ok("a GPU copy that arrived by a directed move can still use an idle GPU elsewhere")
        lower, U = [mtask(L, assigned=Y, nice=9)], "D5_u/tr/0"
        behind = hub + [mtask(U, nice=1)]
        x_behind = (busy_x(rtask(U, "free"), dict(rtask(A, "free"), order=2)), keymap(A, B, U))
        out, _ = run(behind + lower, {NAME: x_behind, Y: (RS(rtask(L, "free")), keymap(L, name=Y))}, shown)
        assert out == {NAME: [], Y: []}, out
        out, _ = run(hub + lower, {NAME: (busy_x(rtask(A, "free")), keymap(A, B)), Y: (RS(rtask(L, "free")), keymap(L, name=Y))})
        assert out == {NAME: [], Y: []}, out
        real_of, stuck = relay.EX.of, {}
        broken = lambda n: type("T", (), dict(worker_jobs=staticmethod(lambda *a, **kw: 1 / 0)))() if n == Y else real_of(n)  # noqa: E731
        with patched(relay.EX, of=broken):
            out, _ = assign(S0(hub), {NAME: dict(rs=busy_x(rtask(A, "free")), st=keymap(A, B)), Y: dict(rs=idle_y(), st={})}, stuck, {})
        assert out == {NAME: [], Y: []} and "ZeroDivisionError" in stuck[proto.alert_id("relay", "idle", Y)], (out, stuck)
        ok("one executor's unreadable free workers raise an alert for it and move nothing there; assignment goes on")
        older = [mtask(L, assigned=Y, nice=5, order=0), mtask(C, assigned=Y, nice=5, order=0)]
        same = [mtask(A, nice=5, order=3), mtask(B, "busy"), mtask(U, nice=1)]
        with mpatch(Y, ready=3):
            out, _ = run(same + older, {NAME: x_behind, Y: (RS(rtask(L, "free"), dict(rtask(C, "free"), order=2)), keymap(L, C, name=Y))})
        assert out == {NAME: [], Y: []}, out
        ok("no directed move past equal-nice copies that arrived earlier on the other executor, even with a free ready slot there")
        lower2 = lower + [mtask(C, assigned=Y, nice=9, order=2)]
        out, _ = run(behind + lower2, {NAME: x_behind, Y: (RS(rtask(L, "free"), dict(rtask(C, "free"), order=2)), keymap(L, C, name=Y))}, shown)
        assert out == {NAME: [], Y: []}, out
        ok("being first in a queue without an opening no longer triggers a directed move")
        out, _ = run(hub, {NAME: (busy_x(rtask(A, "free"), tasks={A: dict(runs=[dict(epochs_done=1)])}), keymap(A, B)), Y: ready})
        assert out == {NAME: [("rhold", A, Y)], Y: []}, out
        ok("directed move of a copy with progress on its executor: held there first, so the progress comes back to the Store")
        stage = [relay.Candidate(NAME, "all", op=relay.STAGE.op, key=A, nice=2)]
        out, _ = run(hub, {NAME: (busy_x(), keymap(B), dict(acts=stage)), Y: (idle_y(), {})}, s=dict(S0(hub), arrived={A}))
        assert out == {NAME: [("stage", A)], Y: []}, out
        ok("a directed assignment stays at its destination until delivered")
        out, _ = run(hub, {NAME: (busy_x(), keymap(B), dict(acts=stage)), Y: (idle_y(), {})}, shown)
        assert out == {NAME: [("withdraw", A, Y)], Y: []} and shown["tasks"][A]["op"] == "direct", (out, shown["tasks"].get(A))
        out, _ = run(hub, {NAME: (busy_x(), keymap(B)), Y: (idle_y(), {})}, shown, s=S0(hub, [hjob("relay_stage", A, "running")]))
        assert out == {NAME: [], Y: []}, out
        ok("a never-sent assignment may move, a live input transfer keeps its destination")
        pin = {A: dict(to=Y, restart=False, direct=True)}
        free_a = [mtask(A, "free", None, nice=2), mtask(B, "busy")]
        s = relay.index_queue(dict(S0(free_a), moves=pin))
        s["st"] = ST.load_state("keys")
        acts, _ = relay.assign(s, {NAME: context(NAME, dict(rs=busy_x(), st=keymap(B))), Y: context(Y, dict(rs=idle_y(), st={}))}, dry=True)
        assert acts[NAME] == [] and [(a["op"], a["key"], a.get("first")) for a in acts[Y]] == [("take", A, True)], acts
        def pinned(mt, y_rs, y_st, x_rs=None):
            s = relay.index_queue(dict(S0(mt), moves=pin))
            s["st"] = ST.load_state("keys")
            acts, _ = relay.assign(s, {NAME: context(NAME, dict(rs=x_rs or busy_x(), st=keymap(B))), Y: context(Y, dict(rs=y_rs, st=y_st))},
                                   dry=True)
            return {n: [(a["op"], a["key"]) for a in v] for n, v in acts.items()}
        urgent_y = [mtask(C, assigned=Y, nice=1), mtask(L, assigned=Y, nice=1)]
        assert pinned(free_a + urgent_y, RS(rtask(C, "free"), rtask(L, "free")), keymap(C, L, name=Y)) == {NAME: [], Y: []}
        lower_y = [mtask(C, assigned=Y, nice=1), mtask(L, assigned=Y, nice=9)]
        assert pinned(free_a + lower_y, RS(rtask(C, "free"), rtask(L, "free")), keymap(C, L, name=Y)) == {NAME: [], Y: [("take", A)]}
        ok("a directed task is taken only by its target, first in that executor's order; a full target makes it wait there, or"
           " gives up a less urgent copy for it, and it never competes elsewhere while the pin lasts")
        N = "D6_n/tr/0"
        with mpatch(Y, ready=1):
            got = pinned(free_a + [mtask(N, "free", None, nice=0, spec=dict(mtask(N)["spec"], device="gpu"))], idle_y(), {})
        assert got == {NAME: [("take", N)], Y: [("take", A)]}, got
        ok("the target's free ready slot stays kept for the directed task, also against a more urgent new task")
    import intents
    recorded, released = [], []
    common = dict(push_switches=lambda *a, **kw: ([], {}), job_fate=lambda *a, **kw: ([], {}), remote_status=lambda *a: None,
                  plan_worker_start=lambda *a, **kw: ([], "", {}), submit=lambda *a: ([], {}), log=lambda *a: None)
    V = "D7_v/tr/0"
    live = {A: mtask(A, nice=2), V: mtask(V, assigned=Y, nice=9), ("claim", A): dict(assigned=NAME, token="tok"),
            ("claim", V): dict(assigned=Y, token="vtok")}
    plain = dict(op="withdraw", key=A, why="moves", unstaged=True, direct=Y, token="tok")
    promised = dict(plain, victim=dict(key=V, token="vtok"))
    for ok_release, action, changed in ((True, plain, {}), (False, plain, {}), (True, promised, {}),
                                        (False, promised, {("claim", V): dict(assigned=Y, token="new")}),
                                        (False, promised, {V: mtask(V, assigned=Y, nice=1)}),
                                        (False, promised, {("claim", A): dict(assigned=NAME, token="new")}),
                                        (False, plain, {"block": f"{Y} is pausing"})):
        recorded.clear()
        now_ = {**live, **changed}
        c = dict(rs=RS(), acts=[], stuck={}, notes=[], st={}, rt={})
        with patched(relay, **common), patched(ST, load_state=lambda *a, **kw: dict(keys={NAME: {}})), \
                patched(relay.RT, check_claim=lambda *a, **kw: None), patched(intents, direct=lambda *a: recorded.append(a[1:3]) or True), \
                patched(relay.taskq, assignment_release_block=lambda k: None if ok_release or changed else "a transfer runs",
                        find_task=lambda k: now_.get(k), claim_info=lambda k: now_.get(("claim", k)),
                        assignment_block=lambda n, sp: now_.get("block"),
                        release_assignment=lambda n, k, t, note=None, **kw: released.append(k)):
            msgs = [str(m) for m in relay.finish(S0([mtask(A, nice=2), mtask(V, assigned=Y, nice=9)]), NAME, c, [action], "", False)[0]]
        assert recorded == ([(NAME, Y)] if ok_release else []), (ok_release, action, changed, recorded, msgs)
    ok("the directed move is recorded only once its copy was withdrawn; a kept copy records nothing")
    ok("a directed move is dropped when its copy was claimed again, its target changed (pausing), or the copy promised on the"
       " target changed claim or is no longer less urgent")
    with sites_as({}), patched(relay.events, retry_log=rlog([]), failures=lambda site, since: {}):
        for came, flag in ((set(), None), ({A}, True)):
            acts, _ = fixture.relay_plan(dict(S0([mtask(A)]), arrived=came), NAME, RS(), {})
            stage = [a for a in acts if a["op"] == "stage"]
            assert len(stage) == 1 and stage[0].get("first") is flag, acts
            assert ("--first" in shlex.split(relay.STAGE.command(NAME, A, stage[0]))) is bool(flag)
        assert "--first" not in relay.STAGE.command(NAME, A, dict(op="stage", key=A, verify=True, first=True))
    ok("a claim that came by a directed move is staged first in its executor's order, also when its transfer starts a later pass")

def test_directed_progress():
    """A directed move of a copy with progress: held on its executor, the progress fetched to the Store, the copy dropped and the
    claim released only then, and the target takes it first in its order and resumes from the Store's copy."""
    A, B = "D1_x/tr/0", "D2_y/tr/0"
    Y = "site-slurm"
    job = lambda jid: [jid, "late-plover", "RUNNING", "1:00", "long", "node"]  # noqa: E731
    quiet = dict(retry_log=rlog([]), failures=lambda site, since: {})
    stopped = proto.stop_record(proto.STOP_HOLD, "1", proto.READY_HOLD)
    held = dict(rtask(A, "stopped"), stopped=stopped)
    st = keymap(A, B)
    rec = st["keys"][NAME][A]
    pin = {A: dict(to=Y, restart=False, direct=True)}
    hub = [mtask(A, nice=2), mtask(B, "busy")]
    x = RS(rtask(B, "busy", "201"), held, squeue=[job("201")], tasks={A: dict(runs=[dict(epochs_done=1)])})
    y = RS(squeue=[job("101")])
    with sites_as({}), patch("mounted.export", return_value=(10e9, {})), patched(relay.events, **quiet):
        acts, _ = fixture.relay_plan(S0(hub), NAME, x, st)
        fetch = [a for a in acts if a["op"] == "fetch"]
        assert [a["key"] for a in fetch] == [A] and fetch[0]["partial"] == "return-" + stopped, acts
        failed = hjob("relay_fetch", A, "failed", id=8)
        acts, _ = fixture.relay_plan(S0(hub, [dict(failed, placement=fetch[0]["partial"])]), NAME, x, st)
        assert not [a for a in acts if a["op"] == "drop"], acts
        s = relay.index_queue(dict(S0(hub), moves=pin))
        s["st"] = ST.load_state("keys")
        out, _ = relay.assign(s, {NAME: context(NAME, dict(rs=x, st=st)), Y: context(Y, dict(rs=y, st={}))}, dry=True)
        assert out == {NAME: [], Y: []}, out
        ok("directed move with progress: while the progress is not yet on the Store (fetch running or failed) the copy stays held"
           " and the claim stays; the target starts nothing")
        rec["synced_failure"] = fetch[0]["partial"]
        acts, _ = fixture.relay_plan(S0(hub), NAME, x, st)
        drop = [a for a in acts if a["op"] == "drop"]
        assert [a["key"] for a in drop] == [A] and drop[0]["held_stop"] == stopped and drop[0]["release"], acts
        ok("... once the Store confirms the progress, the held copy is dropped and its claim released")
        free_a = [mtask(A, "free", None, nice=2), mtask(B, "busy")]
        s = relay.index_queue(dict(S0(free_a), moves=pin))
        s["src"]["store"] = dict(tasks={A: dict(ran=True, runs=[])})
        s["st"] = ST.load_state("keys")
        shown = {}
        out, _ = relay.assign(s, {NAME: context(NAME, dict(rs=RS(rtask(B, "busy", "201"), squeue=[job("201")]), st=keymap(B))),
                                  Y: context(Y, dict(rs=y, st={}))}, placed=shown, dry=True)
        assert out[NAME] == [] and [(a["op"], a["key"], a.get("first")) for a in out[Y]] == [("take", A, True)], out
        assert relay.refill.store_progress(s, A) is True
        ok("... then only the target takes it, first in its order, with the Store's progress as its writable baseline")


if __name__ == "__main__":
    test_drop_after_lost_receipt()
    test_pending_placement_not_resumed()
    test_claim_lost()
    test_claim_round()
    test_refcount()
    test_fresh_site()
    test_status_after_cleanup()
    test_remote_edit_unconfirmed()
    test_observe_after_probe_error()
    test_paused()
    test_pause_one_writer()
    test_windows()
    test_pause_return()
    test_pause_store_blocker()
    test_pause_failure_survives_release()
    test_pause_after_cleanup()
    test_drop_refused()
    test_pause_failure_decision()
    test_release_clears_failure()
    test_pause_store_transfer()
    test_stranded()
    test_decision_safety()
    test_nobody()
    test_log_site()
    test_held_by()
    test_plan()
    test_plan_task_error()
    test_hub_jobs()
    test_jobs_boundary()
    test_refused()
    test_refusal_bundle_evidence()
    test_assign()
    test_resident_worker()
    test_slurm_topup_ready()
    test_tilde_root()
    test_restricted_nodes()
    test_capacity_without_display()
    test_adapters_in_relay()
    test_stream_progress()
    test_err_tail()
    # The transfer fixtures share the runner's temporary disk, with small local inputs and outputs.
    with mpatch(NAME, budget=(0, 0)), patch.object(proto, "OUT_GB", .01):
        psp = test_e2e()
        test_mounted()
        test_ws_links()
    test_ws_waits()
    test_forecast_from_pass()
    test_dependency_before_capacity()
    test_mount_order()
    test_one_yield_one_source()
    test_direct_heterogeneous_cards()
    test_promise_across_passes()
    test_promise_refused()
    test_promise_disk_across_passes()
    test_direct_deadline_on_way()
    test_pass_cost()
    test_direct_revoked()
    test_yield_identity()
    test_outputs_used()
    test_env_remote()
    test_stopping_worker()
    test_env_problem()
    test_copy_isolation()
    test_place_lock()
    test_logs_exact()
    with mpatch(NAME, budget=(0, 0)), patch.object(proto, "OUT_GB", .01):
        test_prepared_stage(psp)
        test_parallel_same_target(psp)
        test_stage_limits(psp)
    test_job_fate()
    test_worker_start_authorization()
    test_bundle_since()
    test_deploy_cleanup()
    test_deploy_safety()
    test_site_status_format()
    test_machine_free_from_pass()
    test_unmatched_rows()
    test_displace_transfer()
    test_replace_training()
    test_arrived_gpu_priority()
    test_directed_move()
    test_directed_progress()
    test_publication_agrees()
    shutil.rmtree(T)
    shutil.rmtree(STATE_DIR)
    print("all passed")

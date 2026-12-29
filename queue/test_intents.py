#!/usr/bin/env python3
"""Tests for intents.py: taskq rm of a task in use, move and taskq intents, advanced pass by pass, on a temp hub database
with the fixture config; no executor is contacted (the pass carries stops there).
  1. rm: unclaimed removed at once; in use stopped in the hub queue only, removed once released; resumed meanwhile: dropped;
  2. move: stop, release, resume, sent only to the target (only()), done once assigned there; refusals; drop undoes the stop;
  3. dry passes change nothing; a move past its deadline expires, alerting only while its task is still held or stopped.
  4. task replacement, concurrent edits and transaction rollback.
    python3 queue/test_intents.py
"""
import io
import json
import os
import sys
import types
import time
import contextlib

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

fixture.use()
os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=fixture.tmpdir())
sys.path.insert(0, HERE)
import db as D  # noqa: E402

D.connect(create=True)
import intents as I  # noqa: E402
import proto  # noqa: E402
import taskq  # noqa: E402

contacted = []


class NoRemote(types.ModuleType):
    def __getattr__(self, name):
        contacted.append(name)
        raise AttributeError(name)


sys.modules["relay_remote"] = NoRemote("relay_remote")


ok = fixture.ok


def moves():
    return taskq.qstore.moves(taskq.ST(), {t["key"]: t for t in taskq.read_tasks()})


def tq(*a):
    rc, out, err = fixture.lease(a, "fixture") if a[0] in ("take", "release") else taskq.run(a)
    return rc, out + err


def cli(*a):
    return I.main(list(a))


def keys():
    return [t["key"] for t in taskq.read_tasks()]


def state_of(key):
    t = taskq.find_task(key)
    return taskq.state(t, taskq.facts([t])[key])[0]


def it_of(key, kind):
    rs = I.rows(everything=True, key=key, kind=kind)
    return rs[-1] if rs else None


def backdate(it, sec):
    db = D.connect(create=True)
    with D.tx(db):
        db.execute("UPDATE intent SET t = t - ?, deadline = deadline - ? WHERE id = ?", (sec, sec, it["id"]))


from testdata import sample  # noqa: E402
sample.submit()
K = keys()
ok("five tasks in the hub queue", len(K) == 5, K)

# ---- 1. rm ----
tq("take", "--worker", "site-res", K[0])
b = io.StringIO()
with contextlib.redirect_stdout(b):
    rc = cli("rm", K[1], K[0])
ok("rm: the unclaimed one is gone at once", K[1] not in keys() and rc == 0)
ok("rm: the one in use is stopped in the hub queue only (its executor is not contacted; the pass stops it there), an rm intent left",
   taskq.stopped_info(K[0]) and not contacted and it_of(K[0], "rm")["state"] == I.ACTIVE
   and f"{K[0]}: stopped; the hub stops it on site-res at its next pass; removed once it is released" in b.getvalue(), b.getvalue())
ok("rm again: refused politely (already being removed)", cli("rm", K[0]) == 0 and len(I.rows(key=K[0])) == 1)
import taskstate as TS  # noqa: E402
ok("the active rm is the task's control overlay (cancelling); other tasks have none",
   TS.controls(taskq.read_tasks()) == {K[0]: ("cancelling", None)})
I.run()
ok("pass: still claimed, nothing removed", K[0] in keys() and it_of(K[0], "rm")["state"] == I.ACTIVE)
tq("release", "--worker", "site-res", K[0])
lines, edited, stuck = I.run()
ok("pass after the release: removed, intent done", K[0] not in keys() and it_of(K[0], "rm")["state"] == "done" and edited and not stuck)
tq("take", "--worker", "site-res", K[2])
cli("rm", K[2])
tq("resume", K[2])
I.run()
ok("rm, resumed before the release: dropped, the task stays", K[2] in keys() and it_of(K[2], "rm")["state"] == "dropped")
tq("release", "--worker", "site-res", K[2])

# ---- 2. move ----
k = K[2]
tq("take", "--worker", "site-res", k)
ok("move to a machine that is not an executor: refused", cli("move", k, "--to", "hub") == taskq.REFUSED and not I.rows(key=k))
import spec as S  # noqa: E402
_big = S.sendable(sample.step(dict(key="c/1", cmd="true", env="base", out="c/1", done="DONE", res=dict(mem="100G"))))
ok("move refuses if every worker has too little memory", "mem needs 102400 MB memory, only 61440" in (I._target(dict(key="c/1", spec=_big), "site-slurm2", False) or ""))
_vram = S.sendable(sample.step(dict(key="c/2", cmd="true", env="base", out="c/2", done="DONE", res=dict(gpu_mem=48))))
from unittest.mock import patch  # noqa: E402
import hubstate  # noqa: E402
with patch.object(hubstate, "site", lambda n: None):
    ok("move to a host without proven card memory: allowed", I._target(dict(key="c/2", spec=_vram), "site-res", True) is None)
with patch.object(hubstate, "site",
                  lambda n: dict(cards=[dict(index=0, total=24576), dict(index=1, total=24576)])):
    why = I._target(dict(key="c/2", spec=_vram), "site-res", True) or ""
    ok("move to a host whose proven 24 GB cards are too small for 48 GB: refused with the shortfall",
       why.startswith("c/2 cannot go to site-res:") and "gpu_mem" in why and "24" in why, why)
b = io.StringIO()
with contextlib.redirect_stdout(b):
    rc = cli("move", k, "--to", "Slurm")
ok("move: labels resolve to keys before stopping in the hub queue, its executor not contacted", rc == 0 and taskq.stopped_info(k) and not contacted
   and f"{k}: stopped; the hub stops it on site-res at its next pass; sent only to site-slurm once released" in b.getvalue(), b.getvalue())
ok("move: only() sends it only to the target", moves() == {k: dict(to="site-slurm", restart=False, direct=False)})
ok("the active move names the requested destination", TS.controls(taskq.read_tasks()).get(k) == ("moving", "site-slurm"))
ok("move while one is under way: refused", cli("move", k, "--to", "site-slurm2") == taskq.REFUSED)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
import wait as W  # noqa: E402
moving = W.snapshot({k})[1]
ok("wait: a task stopped by a move under way has not settled; another stopped task has", k in moving
   and W.verdict("running", "stopped", k in moving) is None and W.verdict("running", "stopped") == "other")
I.run()
ok("pass while still claimed: still stopped, waiting", taskq.stopped_info(k) and it_of(k, "move")["state"] == I.ACTIVE)
tq("release", "--worker", "site-res", k)
I.run()
ok("pass after the release: our stop resumed, still active", not taskq.stopped_info(k) and it_of(k, "move")["state"] == I.ACTIVE)
tq("take", "--worker", "site-slurm", k)
I.run()
ok("assigned to the target: done, only() empty", it_of(k, "move")["state"] == "done" and moves() == {})
tq("release", "--worker", "site-slurm", k)
k3 = K[3]
ok("move of an unclaimed task: nothing stopped, sent only there", cli("move", k3, "--to", "site-slurm2") == 0
   and not taskq.stopped_info(k3) and moves() == {k3: dict(to="site-slurm2", restart=False, direct=False)})
cli("intents", "--drop", str(it_of(k3, "move")["id"]))
ok("drop: the intent ends and the destination clears",
   it_of(k3, "move")["state"] == "dropped" and moves() == {} and k3 not in TS.controls(taskq.read_tasks()))
tq("take", "--worker", "site-res", k3)
cli("move", k3, "--to", "site-slurm")
cli("intents", "--drop", str(it_of(k3, "move")["id"]))
ok("drop of a move that stopped it: the stop is undone", not taskq.stopped_info(k3))
tq("release", "--worker", "site-res", k3)

# An unclaimed pin is not a promise to undo a later manual stop.
kpin = "later/pin"
sample.enqueue(kpin)
assert not cli("move", kpin, "--to", "site-slurm")
tq("stop", "--why", "manual", kpin)
ok("wait: a manual stop with an active move pin still settles", kpin in moves() and kpin not in W.snapshot({kpin})[1])
tq("rm", kpin)
sample.enqueue(kpin)
ok("a re-created key never inherits its predecessor's pin", kpin not in moves())
tq("take", "--worker", "site-res", kpin)
I.run()
ok("a stale move cannot stop the new task", it_of(kpin, "move")["state"] == "dropped" and not taskq.stopped_info(kpin))
tq("release", "--worker", "site-res", kpin)
tq("rm", kpin)

# ---- directed moves (relay.assign) ----
kdir = "later/direct"
sample.enqueue(kdir)
tq("take", "--worker", "site-slurm2", kdir)


def hub_row(key):
    ci = taskq.claim_info(key) or {}
    return dict(I._hub({key})[key], claim_token=ci.get("token"))


left = hub_row(kdir)
ok("direct: recorded after the copy was withdrawn or held, no stop written; only() pins it to the target",
   I.direct(left, "site-slurm2", "site-slurm", "moves") and not taskq.stopped_info(kdir)
   and moves() == {kdir: dict(to="site-slurm", restart=False, direct=True, prepared=proto.preparation(kdir, left["claim_token"]))})
I.run()
ok("direct: waits while the old claim is still held (progress coming back), its deadline counted from when it was recorded",
   it_of(kdir, "direct")["state"] == I.ACTIVE and it_of(kdir, "direct")["deadline"] <= time.time() + proto.INTENT_KEEP)
backdate(it_of(kdir, "direct"), proto.INTENT_KEEP + 60)
I.run()
ok("... and past it while the old claim is still held: expired; the copy's own return goes on", it_of(kdir, "direct")["state"] == "expired"
   and taskq.claim_info(kdir).get("assigned") == "site-slurm2" and moves() == {})
I.direct(left, "site-slurm2", "site-slurm", "moves")
tq("release", "--worker", "site-slurm2", kdir)
I.run()
ok("... and after the release, still waiting for its target", it_of(kdir, "direct")["state"] == I.ACTIVE)
ok("no arrival before the target takes it", I.arrivals({kdir: hub_row(kdir)}) == set())
tq("take", "--worker", "site-slurm", kdir)
I.run()
ok("direct: done once its target holds it; that claim counts as an arrival for first delivery",
   it_of(kdir, "direct")["state"] == "done" and moves() == {} and I.arrivals({kdir: hub_row(kdir)}) == {kdir})
tq("release", "--worker", "site-slurm", kdir)
tq("take", "--worker", "site-slurm", kdir)
ok("a later claim is no arrival", I.arrivals({kdir: dict(hub_row(kdir), claim_token="other")}) == set())
I.direct(hub_row(kdir), "site-slurm", "site-slurm2", "moves")
tq("release", "--worker", "site-slurm", kdir)
ok("a pinned task is refused to other executors", tq("take", "--worker", "site-res", kdir)[0] != 0 and not taskq.claim_info(kdir))
I.revoke(kdir, "target drained")
ok("revoke: the scheduler drops its own directed move with the reason; the task is no longer pinned",
   it_of(kdir, "direct")["state"] == "dropped" and it_of(kdir, "direct")["note"] == "target drained" and kdir not in moves())
I.direct(hub_row(kdir), "site-slurm", "site-slurm2", "moves")
cli("intents", "--drop", str(it_of(kdir, "direct")["id"]))
tq("take", "--worker", "site-res", kdir)
I.direct(dict(hub_row(kdir), claim_token="before"), "site-slurm", "site-slurm2", "moves")
I.run()
ok("direct: dropped when another executor took it meanwhile", it_of(kdir, "direct")["state"] == "dropped"
   and "taken by site-res" in it_of(kdir, "direct")["note"], it_of(kdir, "direct"))
tq("release", "--worker", "site-res", kdir)
I.direct(hub_row(kdir), "site-res", "site-slurm", "moves")
first = it_of(kdir, "direct")["id"]
I.direct(hub_row(kdir), "site-res", "site-slurm2", "moves")
ok("a newer directed move replaces the older one", I.rows(everything=True, key=kdir)[-2]["id"] == first
   and I.rows(everything=True, key=kdir)[-2]["state"] == "dropped" and moves()[kdir]["to"] == "site-slurm2")
cli("move", kdir, "--to", "site-slurm")
ok("a user's move replaces a directed move", moves() == {kdir: dict(to="site-slurm", restart=False, direct=False)}
   and it_of(kdir, "direct")["state"] == "dropped")
cli("intents", "--drop", str(it_of(kdir, "move")["id"]))
I.direct(hub_row(kdir), "site-res", "site-slurm", "moves")
I.run()
backdate(it_of(kdir, "direct"), proto.INTENT_KEEP + 60)
_, _, stuck = I.run()
ok("a directed move past its deadline: expired without an alert", it_of(kdir, "direct")["state"] == "expired" and not stuck
   and moves() == {}, stuck)
I.direct(hub_row(kdir), "site-res", "site-slurm", "moves")
tq("take", "--worker", "site-slurm", kdir)
I.run()
for it in I.rows(everything=True, key=kdir):
    backdate(it, 2 * proto.INTENT_KEEP)
db = D.connect(create=True)
n = I.prune(db)
ok("upkeep deletes finished intents past INTENT_KEEP but keeps the directed move that names the current claim",
   n >= 4 and [it["state"] for it in I.rows(everything=True, key=kdir)] == ["done"]
   and I.arrivals({kdir: hub_row(kdir)}) == {kdir}, (n, I.rows(everything=True, key=kdir)))
with D.tx(db):
    bad_ids = [db.execute("INSERT INTO intent(kind, key, args, state, t, deadline, note, by) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                          (kind, kdir, "{not json", st, time.time(), None, "", "test")).lastrowid
               for kind, st in (("direct", "done"), ("move", I.ACTIVE))]
bad = []
ok("arrivals skips an unreadable intent row and reports it", I.arrivals({kdir: hub_row(kdir)}, bad=bad) == {kdir}
   and [b["id"] for b in bad] == bad_ids[:1], bad)
_, _, stuck = I.run()
ok("a pass skips an unreadable active intent with an alert", proto.alert_id("intent", bad_ids[1]) in stuck
   and moves() == {}, stuck)
with D.tx(db):
    db.execute(f"DELETE FROM intent WHERE id IN ({bad_ids[0]}, {bad_ids[1]})")
ok("arrivals reads nothing for a hub without claims", I.arrivals({kdir: dict(hub_row(kdir), claim_token=None)}) == set())
tq("release", "--worker", "site-slurm", kdir)
tq("rm", kdir)

# ---- 3. dry passes, deadline ----
kd = K[4]
tq("take", "--worker", "site-res", kd)
cli("move", kd, "--to", "site-slurm")
backdate(it_of(kd, "move"), proto.INTENT_KEEP + 60)
_, _, stuck = I.run()
ok("a move past its deadline: expired, alerted, its stop undone", it_of(kd, "move")["state"] == "expired"
   and proto.alert_id("intent", it_of(kd, "move")["id"]) in stuck and not taskq.stopped_info(kd))
tq("release", "--worker", "site-res", kd)
tq("take", "--worker", "site-res", kd)
cli("move", kd, "--to", "site-slurm")
tq("release", "--worker", "site-res", kd)
I.run()
backdate(it_of(kd, "move"), proto.INTENT_KEEP + 60)
_, _, stuck = I.run()
mv = it_of(kd, "move")
ok("a released move past its deadline, only waiting for room on its target: expired, the pin lifted, no alert",
   mv["state"] == "expired" and "no room on site-slurm" in mv["note"] and moves() == {} and not stuck and not taskq.stopped_info(kd), (mv, stuck))
k3 = K[3]
cli("move", k3, "--to", "site-slurm2")
tq("stop", "--why", "someone else", "--", k3)
backdate(it_of(k3, "move"), proto.INTENT_KEEP + 60)
_, _, stuck = I.run()
ok("an unclaimed move past its deadline whose task someone else stopped: alerted",
   it_of(k3, "move")["state"] == "expired" and proto.alert_id("intent", it_of(k3, "move")["id"]) in stuck, stuck)
tq("resume", k3)
v1, v2, kn = K[2], K[3], K[4]
for k in (v1, v2, kn):
    tq("release", "--worker", "site-res", k)
tq("take", "--worker", "site-res", kn)
cli("rm", kn)
tq("release", "--worker", "site-res", kn)
lines, edited, _ = I.run(dry=True)
ok("dry pass: says what it would do, changes nothing", any(f"would remove {kn}" in x for x in lines) and not edited and kn in keys(), lines)
I.run(kinds=("move",))
ok("kinds: other kinds are left for later", kn in keys())
I.run(kinds=("rm",))
ok("... and done when their kind's turn comes", kn not in keys())
f0, f1 = sample.submit()[-2:]
before = keys()
ok("rm -n: nothing removed", cli("rm", f0, "-n") == 0 and keys() == before)
os.environ["TASKQ_MACHINE"] = "site-res"
ok("rm -n off the hub: nothing removed", cli("rm", f0, "-n") == 0 and keys() == before)
os.environ["TASKQ_MACHINE"] = "hub"
tq("take", "--worker", "site-res", f0)
rc = cli("rm", f0, f1)
rest = keys()
ok("rm: free keys removed, the one in use left for an rm intent, the others stay",
   rc == 0 and f0 in rest and f1 not in rest and sorted(rest) == sorted(k for k in before if k != f1) and it_of(f0, "rm")["state"] == I.ACTIVE, rest)
with contextlib.redirect_stdout(io.StringIO()) as output:
    rc = cli("intents", "--json")
listed = json.loads(output.getvalue())
ok("taskq intents --json lists the active ones", rc == 0 and listed["version"] == proto.VERSION and listed["intents"] == I.rows()
   and listed["intents"] and all(r["state"] == I.ACTIVE for r in listed["intents"]))
# ---- 4. delayed removals are bound to the task and the exact stop written by rm ----
def pending_rm(k):
    tq("take", "--worker", "site-res", k)
    cli("rm", k)
    return it_of(k, "rm")


for first, second in (("rm", "rm"), ("rm", "move"), ("move", "rm"), ("move", "move")):
    k = f"safe/{first}-resume-{second}"
    sample.enqueue(k)
    assert not tq("take", "--worker", "site-res", k)[0]
    assert not cli(first, k, *(["--to", "site-slurm"] if first == "move" else []))
    old = I.rows(key=k)[0]
    assert not tq("resume", k)[0]
    assert not cli(second, k, *(["--to", "site-slurm2"] if second == "move" else []))
    past, now = I.rows(key=k, everything=True)
    ok(f"{first}, resume, {second}: only the last command owns the stop",
       past["id"] == old["id"] and past["state"] == "dropped" and now["kind"] == second and taskq.qstore.owns_stop(taskq.ST(), now))
    assert not tq("release", "--worker", "site-res", k)[0]
    I.run()
    if second == "rm":
        assert k not in keys() and it_of(k, "rm")["state"] == "done"
    else:
        assert not taskq.stopped_info(k) and moves()[k]["to"] == "site-slurm2"
        assert not cli("intents", "--drop", str(now["id"]))

k = "safe/restop-remove"
sample.enqueue(k)
pending_rm(k)
assert not tq("stop", "--why", "manual", k)[0]
assert not cli("rm", k)
assert not cli("intents", "--drop", str(it_of(k, "rm")["id"]))
ok("dropping a renewed removal restores the intervening manual stop", taskq.stopped_info(k).endswith("manual"))


for mode in ("resume", "restop", "replace", "drop", "expiry", "concurrent-drop"):
    k = "safe/" + mode
    sample.enqueue(k)
    it = pending_rm(k)
    tq("release", "--worker", "site-res", k)
    if mode == "resume":
        tq("resume", k)
    elif mode == "restop":
        tq("stop", "--why", "manual", k)
    elif mode == "replace":
        tq("rm", k)
        sample.enqueue(k)
    elif mode == "drop":
        cli("intents", "--drop", str(it["id"]))
    elif mode == "expiry":
        backdate(it, proto.INTENT_KEEP + 60)
    else:
        original = taskq.facts

        def drop_during_read(*a):
            cli("intents", "--drop", str(it["id"]))
            return original(*a)

        taskq.facts = drop_during_read
    I.run()
    if mode == "concurrent-drop":
        taskq.facts = original
    stop = taskq.stopped_info(k)
    ok(f"rm after release, {mode}: keep the task and only a manual stop",
       k in keys() and it_of(k, "rm")["state"] == ("expired" if mode == "expiry" else "dropped")
       and (stop and stop.endswith("manual") if mode == "restop" else not stop))

from unittest.mock import patch  # noqa: E402


def replace_task(k, claimed=False):
    if claimed:
        assert not tq("release", "--worker", "site-res", k)[0]
    assert not tq("rm", k)[0]
    sample.enqueue(k)
    if claimed:
        assert not tq("take", "--worker", "site-res", k)[0]


for claimed in (False, True):
    k = f"safe/recycled-{int(claimed)}"
    sample.enqueue(k)
    if claimed:
        assert not tq("take", "--worker", "site-res", k)[0]
    selected = I._hub([k])
    replace_task(k, claimed)
    with patch.object(I, "_hub", side_effect=[selected, I._hub([k])]):
        rc = cli("rm", k)
    ok(f"rm cannot delete or stop a replacement selected earlier (claimed={claimed})",
       rc == taskq.REFUSED and k in keys() and not taskq.stopped_info(k) and not I.rows(key=k))

k = "safe/move-selection"
sample.enqueue(k)
with patch.object(I, "_target", side_effect=lambda *_: replace_task(k)):
    rc = cli("move", k, "--to", "site-slurm")
ok("move cannot pin a replacement while checking the target", rc == taskq.REFUSED and k in keys() and not I.rows(key=k))

k = "safe/undo"
sample.enqueue(k)
tq("take", "--worker", "site-res", k)
tq("stop", "--why", "manual", k)
previous = taskq.ST().get("stopped", k)
cli("rm", k)
cli("intents", "--drop", str(it_of(k, "rm")["id"]))
ok("dropping rm preserves a previous manual stop", taskq.ST().get("stopped", k) == previous)
with patch.object(taskq.time, "strftime", return_value="2026-01-01 00:00:00"):
    cli("rm", k)
    tq("stop", "--why", "taskq rm", k)
    cli("intents", "--drop", str(it_of(k, "rm")["id"]))
ok("a manual stop with the same time and reason has distinct ownership", taskq.proto.stop_text(taskq.stopped_info(k)) == "2026-01-01 00:00:00 taskq rm")

k = "safe/atomic"
sample.enqueue(k)
taskq.ST().add_line("skips", k, "2026-01-01 00:00:00\tsite-slurm\told task")
it = pending_rm(k)
tq("release", "--worker", "site-res", k)
with patch.object(I.events, "record", side_effect=RuntimeError("event failure")):
    _, _, stuck = I.run()
ok("a failed completion rolls back both deletion and intent", k in keys() and taskq.qstore.owns_stop(taskq.ST(), it)
   and I.rows(key=k) and proto.alert_id("intent", it["id"]) in stuck)
I.run()
ok("the next pass can finish the rolled-back removal", k not in keys() and it_of(k, "rm")["state"] == "done")
sample.enqueue(k)
ok("a new task under the same key does not inherit skips on the Hub", not taskq.ST().lines("skips", k))

key = "fixture/hub-role"
sample.enqueue(key, 0, done="OK")
machines = taskq.cfg.mtab()
for roles, me, expected in [((), "hub", "none"), (("hub", "site-res"), "hub", "exactly one"), (("hub",), None, "cannot identify")]:
    table = {n: dict(v, roles=[r for r in v.get("roles", ()) if r != "hub"] + (["hub"] if n in roles else []))
             for n, v in machines.MACHINES.items()}
    err = io.StringIO()
    with patch.object(machines, "MACHINES", table), patch.object(machines, "whoami", return_value=me), contextlib.redirect_stderr(err):
        rc = cli("rm", key)
    ok("ambiguous or unrecognized Hub refuses to select Hub removal semantics", rc != 0 and expected in err.getvalue() and key in keys())
ok("a uniquely confirmed Hub still handles deletion normally", cli("rm", key) == 0 and key not in keys())

import switches  # noqa: E402
kept = ("fixture/kept-rm", "fixture/kept-move", "fixture/kept-retry")
for k in kept:
    sample.enqueue(k, 0, done="OK")
    tq("take", "--worker", "site-res", k)
    taskq.write_fail_tail(k, dict(time="2026-12-01 10:00:00", occurred=1.0, job="w1", lines=["boom"], machine="site-res"))
switches.put("pause", "site-res", "on", why_="maint", now=time.time() - 30)
for k in kept:
    ok(f"released with its failure kept ({k}): unassigned and failed in the hub queue",
       taskq.release_assignment("site-res", k, "fixture") is None and not taskq.claim_info(k)
       and taskq.fail_tail(k) and state_of(k) == proto.S_FAILED, state_of(k))
switches.drop("pause", "site-res")
contacted.clear()
ok("rm of a failed task kept on the hub: removed at once, no executor contacted", cli("rm", "fixture/kept-rm") == 0
   and "fixture/kept-rm" not in keys() and not contacted)
cli("move", "fixture/kept-move", "--to", "site-slurm")
ok("move of a failed task kept on the hub: an intent for the target only, no executor contacted",
   it_of("fixture/kept-move", "move") and not taskq.claim_info("fixture/kept-move") and not contacted)
ok("retry of a failed task kept on the hub: its failure record cleared, free again, no executor contacted",
   not tq("retry", "fixture/kept-retry")[0] and not taskq.fail_tail("fixture/kept-retry")
   and state_of("fixture/kept-retry") == proto.S_FREE and not contacted)

pending = I.rows()
with patch.object(taskq, "_DB", None), patch.object(taskq, "TQ", fixture.tmpdir()):
    sample.enqueue(key)
    ok("file queues cannot change Hub intents", cli("move", key, "--to", "site-slurm") == proto.EXIT["no_queue"]
       and cli("intents", "--drop", str(pending[0]["id"])) == proto.EXIT["no_queue"]
       and I.run() == ([], False, {}) and not moves() and I.rows() == pending)
    ok("local file queues still support stop, resume and removal",
       not tq("stop", key)[0] and taskq.stopped_info(key) and not tq("resume", key)[0] and not taskq.stopped_info(key)
       and not cli("rm", key) and key not in keys())

fixture.finish()

#!/usr/bin/env python3
"""Tests for intents.py: taskq rm of a task in use, rm --exp, move and taskq intents, advanced pass by pass, on a temp hub database
with the fixture config; no executor is contacted (the pass carries stops there).
  1. rm: unclaimed removed at once; in use stopped in the hub queue only, removed once released; resumed meanwhile: dropped;
  2. move: stop, release, resume, sent only to the target (only()), done once assigned there; refusals; drop undoes the stop;
  3. dry passes change nothing; a move past its deadline expires, alerting only while its task is still held or stopped; rm --exp: -n
     lists, --only (a malformed one refused).
    python3 queue/test_intents.py
"""
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402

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


def tq(*a):
    rc, out, err = taskq.run(list(a))
    return rc, out + err


def cli(*a):
    return I.main(list(a))


def keys():
    return [t["key"] for t in taskq.read_tasks()]


def it_of(key, kind):
    rs = I.rows(everything=True, key=key, kind=kind)
    return rs[-1] if rs else None


def backdate(it, sec):
    db = D.connect(create=True)
    with D.tx(db):
        db.execute("UPDATE intent SET t = t - ?, deadline = deadline - ? WHERE id = ?", (sec, sec, it["id"]))


tq("add", "--nice", "50", "--exp", "arch_m")
K = keys()
ok("five tasks in the hub queue", len(K) == 5, K)

# ---- 1. rm ----
tq("take", "--worker", "site-res", K[0])
import contextlib  # noqa: E402
import io  # noqa: E402
b = io.StringIO()
with contextlib.redirect_stdout(b):
    rc = cli("rm", K[1], K[0])
ok("rm: the unclaimed one is gone at once", K[1] not in keys() and rc == 0)
ok("rm: the one in use is stopped in the hub queue only (its executor is not contacted; the pass stops it there), an rm intent left",
   taskq.stopped_info(K[0]) and not contacted and it_of(K[0], "rm")["state"] == I.ACTIVE
   and f"{K[0]}: stopped; the hub stops it on site-res at its next pass; removed once it is released" in b.getvalue(), b.getvalue())
ok("rm again: refused politely (already being removed)", cli("rm", K[0]) == 0 and len(I.rows(key=K[0])) == 1)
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
_long = S.sendable(S.resolve("command", dict(key="l/1", cmd="true", env="base", out="l/1", done="DONE", hours=80)))
ok("move of a task whose hours exceed the target's job time limit: refused with the reason, fine where it fits or when resumable",
   "needs about 80 h, longer than one job may run on site-slurm (72 h)" in (I._target(dict(key="l/1", spec=_long), "site-slurm", False, "move") or "")
   and I._target(dict(key="l/1", spec=_long), "site-res", False, "move") is None
   and I._target(dict(key="l/1", spec=dict(_long, resumable=True)), "site-slurm", False, "move") is None)
b = io.StringIO()
with contextlib.redirect_stdout(b):
    rc = cli("move", k, "--to", "site-slurm")
ok("move: stopped in the hub queue only, its executor not contacted", rc == 0 and taskq.stopped_info(k) and not contacted
   and f"{k}: stopped; the hub stops it on site-res at its next pass; sent only to site-slurm once released" in b.getvalue(), b.getvalue())
ok("move: only() sends it only to the target", I.only() == {k: dict(to="site-slurm", restart=False)})
ok("move while one is under way: refused", cli("move", k, "--to", "site-slurm2") == taskq.REFUSED)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
import wait as W  # noqa: E402
ok("wait: a task stopped by a move under way has not settled; another stopped task has", k in W.moving()
   and W.verdict("running", "stopped", True, k in W.moving()) is None and W.verdict("running", "stopped", True) == "other")
I.run()
ok("pass while still claimed: still stopped, waiting", taskq.stopped_info(k) and it_of(k, "move")["state"] == I.ACTIVE)
tq("release", "--worker", "site-res", k)
I.run()
ok("pass after the release: our stop resumed, still active", not taskq.stopped_info(k) and it_of(k, "move")["state"] == I.ACTIVE)
tq("take", "--worker", "site-slurm", k)
I.run()
ok("assigned to the target: done, only() empty", it_of(k, "move")["state"] == "done" and I.only() == {})
tq("release", "--worker", "site-slurm", k)
k3 = K[3]
ok("move of an unclaimed task: nothing stopped, sent only there", cli("move", k3, "--to", "site-slurm2") == 0
   and not taskq.stopped_info(k3) and I.only() == {k3: dict(to="site-slurm2", restart=False)})
cli("intents", "--drop", str(it_of(k3, "move")["id"]))
ok("drop: the intent ends, only() empty", it_of(k3, "move")["state"] == "dropped" and I.only() == {})
tq("take", "--worker", "site-res", k3)
cli("move", k3, "--to", "site-slurm")
cli("intents", "--drop", str(it_of(k3, "move")["id"]))
ok("drop of a move that stopped it: the stop is undone", not taskq.stopped_info(k3))
tq("release", "--worker", "site-res", k3)

# ---- 3. dry passes, deadline, rm --exp ----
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
   mv["state"] == "expired" and "no room on site-slurm" in mv["note"] and I.only() == {} and not stuck and not taskq.stopped_info(kd), (mv, stuck))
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
tq("add", "--nice", "50", "--exp", "arch_m")
before = keys()
f0, f1 = "D101_alpha/V_m/0", "D101_alpha/V_m/1"
ok("rm --exp -n: nothing removed", cli("rm", "--exp", "arch_m", "-n") == 0 and keys() == before and f0 in before)
os.environ["TASKQ_MACHINE"] = "site-res"
ok("rm -n off the hub: nothing removed", cli("rm", f0, "-n") == 0 and keys() == before)
os.environ["TASKQ_MACHINE"] = "hub"
ok("rm: keys and --exp together, or --only without --exp: refused", cli("rm", "--exp", "arch_m", f0) == 2 and cli("rm", "--only", "frag=0", f0) == 2
   and keys() == before)
tq("take", "--worker", "site-res", f0)
rc = cli("rm", "--exp", "arch_m", "--only", "frag=0,1")
rest = keys()
ok("rm --exp --only: free ones of those params removed, the one in use left for an rm intent, the others stay",
   rc == 0 and f0 in rest and f1 not in rest and sorted(rest) == sorted(k for k in before if k != f1) and it_of(f0, "rm")["state"] == I.ACTIVE, rest)
ok("taskq intents --json lists the active ones", I.rows() and all(r["state"] == I.ACTIVE for r in I.rows()))
before = keys()
b = io.StringIO()
with contextlib.redirect_stderr(b):
    rc = cli("rm", "--exp", "arch_m", "--only", "frag")
ok("rm --exp with a malformed --only: refused with the reason, nothing removed",
   rc == 2 and "--only needs param=value" in b.getvalue() and keys() == before, (rc, b.getvalue()))

fixture.finish()

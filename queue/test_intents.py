#!/usr/bin/env python3
"""Tests for intents.py: taskq rm of a task in use, rm --exp, move and taskq intents, advanced round by round, on a temp hub database
with the fixture config; pushes to executors are faked (no machine contacted).
  1. rm: unclaimed removed at once; in use stopped (pushed to its executor), removed once released; resumed meanwhile: dropped;
  2. move: stop, release, resume, sent only to the target (only()), done once assigned there; refusals; drop undoes the stop;
  3. dry rounds change nothing; a move past its deadline expires; rm --exp: -n lists, --only, --hold holds the downstream steps.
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
import switches  # noqa: E402
import taskq  # noqa: E402

fails = 0
pushed = []
sys.modules["relay_remote"] = types.SimpleNamespace(push_stop=lambda name, keys, why: pushed.append((name, list(keys), why)) or [],
                                                    push_nice=lambda name, keys, nice, dry=False: [])


def ok(what, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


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
tq("take", "--worker", "site-pueue", "--assign", K[0])
rc = cli("rm", K[1], K[0])
ok("rm: the unclaimed one is gone at once", K[1] not in keys() and rc == 0)
ok("rm: the one in use is stopped, the stop pushed to its executor, an rm intent left",
   taskq.stopped_info(K[0]) and pushed[-1] == ("site-pueue", [K[0]], "taskq rm") and it_of(K[0], "rm")["state"] == I.ACTIVE)
ok("rm again: refused politely (already being removed)", cli("rm", K[0]) == 0 and len(I.rows(key=K[0])) == 1)
I.run()
ok("round: still claimed, nothing removed", K[0] in keys() and it_of(K[0], "rm")["state"] == I.ACTIVE)
tq("release", "--worker", "site-pueue", K[0])
lines, edited, stuck = I.run()
ok("round after the release: removed, intent done", K[0] not in keys() and it_of(K[0], "rm")["state"] == "done" and edited and not stuck)
tq("take", "--worker", "site-pueue", "--assign", K[2])
cli("rm", K[2])
tq("resume", K[2])
I.run()
ok("rm, resumed before the release: dropped, the task stays", K[2] in keys() and it_of(K[2], "rm")["state"] == "dropped")
tq("release", "--worker", "site-pueue", K[2])

# ---- 2. move ----
k = K[2]
tq("take", "--worker", "site-pueue", "--assign", k)
ok("move to a machine that is not an executor: refused", cli("move", k, "--to", "hub") == taskq.REFUSED and not I.rows(key=k))
pushed.clear()
ok("move: stopped where it is, the stop pushed", cli("move", k, "--to", "site-slurm") == 0 and taskq.stopped_info(k)
   and pushed == [("site-pueue", [k], "taskq move to site-slurm")])
ok("move: only() sends it only to the target", I.only() == {k: dict(to="site-slurm", restart=False)})
ok("move while one is under way: refused", cli("move", k, "--to", "site-slurm2") == taskq.REFUSED)
I.run()
ok("round while still claimed: still stopped, waiting", taskq.stopped_info(k) and it_of(k, "move")["state"] == I.ACTIVE)
tq("release", "--worker", "site-pueue", k)
I.run()
ok("round after the release: our stop resumed, still active", not taskq.stopped_info(k) and it_of(k, "move")["state"] == I.ACTIVE)
tq("take", "--worker", "site-slurm", "--assign", k)
I.run()
ok("assigned to the target: done, only() empty", it_of(k, "move")["state"] == "done" and I.only() == {})
tq("release", "--worker", "site-slurm", k)
k3 = K[3]
ok("move of an unclaimed task: nothing stopped, sent only there", cli("move", k3, "--to", "site-slurm2") == 0
   and not taskq.stopped_info(k3) and I.only() == {k3: dict(to="site-slurm2", restart=False)})
cli("intents", "--drop", str(it_of(k3, "move")["id"]))
ok("drop: the intent ends, only() empty", it_of(k3, "move")["state"] == "dropped" and I.only() == {})
tq("take", "--worker", "site-pueue", "--assign", k3)
cli("move", k3, "--to", "site-slurm")
cli("intents", "--drop", str(it_of(k3, "move")["id"]))
ok("drop of a move that stopped it: the stop is undone", not taskq.stopped_info(k3))
tq("release", "--worker", "site-pueue", k3)

# ---- 3. dry rounds, deadline, rm --exp ----
kd = K[4]
tq("take", "--worker", "site-pueue", "--assign", kd)
cli("move", kd, "--to", "site-slurm")
backdate(it_of(kd, "move"), proto.INTENT_KEEP + 60)
_, _, stuck = I.run()
ok("a move past its deadline: expired, alerted, its stop undone", it_of(kd, "move")["state"] == "expired"
   and proto.alert_id("intent", it_of(kd, "move")["id"]) in stuck and not taskq.stopped_info(kd))
tq("release", "--worker", "site-pueue", kd)
v1, v2, kn = K[2], K[3], K[4]
for k in (v1, v2, kn):
    tq("release", "--worker", "site-pueue", k)
tq("take", "--worker", "site-pueue", "--assign", kn)
cli("rm", kn)
tq("release", "--worker", "site-pueue", kn)
lines, edited, _ = I.run(dry=True)
ok("dry round: says what it would do, changes nothing", any(f"would remove {kn}" in x for x in lines) and not edited and kn in keys(), lines)
I.run(kinds=("move",))
ok("kinds: other kinds are left for later", kn in keys())
I.run(kinds=("rm",))
ok("... and done when their kind's turn comes", kn not in keys())
tq("add", "--nice", "50", "--exp", "arch_m")
before = keys()
f0, f1 = "D101_alpha/V_m/0", "D101_alpha/V_m/1"
ok("rm --exp -n: nothing removed", cli("rm", "--exp", "arch_m", "-n") == 0 and keys() == before and f0 in before)
ok("rm: keys and --exp together, or --hold without --exp: refused", cli("rm", "--exp", "arch_m", f0) == 2 and cli("rm", "--hold", f0) == 2
   and keys() == before)
tq("take", "--worker", "site-pueue", "--assign", f0)
rc = cli("rm", "--exp", "arch_m", "--only", "frag=0,1", "--hold")
rest = keys()
ok("rm --exp --only: free ones of those params removed, the one in use left for an rm intent, the others stay",
   rc == 0 and f0 in rest and f1 not in rest and sorted(rest) == sorted(k for k in before if k != f1) and it_of(f0, "rm")["state"] == I.ACTIVE, rest)
ok("rm --exp --hold: the downstream steps of those tasks are held (one HOLD pattern per label)",
   {r["target"] for r in switches.rows() if r["name"] == "hold"} == {"*/arch_m_f0", "*/arch_m_f1"}, switches.rows())
ok("taskq intents --json lists the active ones", I.rows() and all(r["state"] == I.ACTIVE for r in I.rows()))

print("all passed" if not fails else f"{fails} failed")
sys.exit(1 if fails else 0)

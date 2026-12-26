#!/usr/bin/env python3
"""Advance frozen sequential steps only after confirmed publication."""
import os
from concurrent.futures import ThreadPoolExecutor
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
sys.path.insert(0, HERE)
import advance as A  # noqa: E402
import taskq as TQ  # noqa: E402
import mtab as M  # noqa: E402
import proto  # noqa: E402

ok = fixture.ok


DATA = fixture.tmpdir()
M.MACHINES[M.hub()]["data"] = DATA
HUB = M.hub()
fixture.store_bundle(os.path.join(os.environ["HOME"], "demo_root"))
db = TQ.ST().conn()
import pipeline  # noqa: E402
import ws  # noqa: E402
def touch(rel, text="", age=0):
    p = os.path.join(DATA, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        f.write(text)
    if age:
        t = time.time() - age
        os.utime(p, (t, t))
    return p


def snap(queue=(), jobs=()):
    return {"taskq": {HUB: dict(tasks=list(queue))}, "jobs": {HUB: list(jobs)}}

root = os.path.join(DATA, "work", "chain")
touch("work/chain/" + proto.WS_FILE, '[[step]]\ncommand = "a"\n[[step]]\ncommand = "b"\n')
assert pipeline.execute(pipeline.parse(["--nice", "42", root])) == 0
task, = TQ.read_tasks()
for state in ("claimed", "free", "stopped", "failed"):
    ok(state+" never advances", A.plan(snap([dict(task, state=state)])) == ([], {}))
touch("work/chain/" + ws.done_rel(1))
done = dict(task, state=proto.S_DONE)
s = snap([done])
for flag in ("worker_held", "control_error"):
    ok(f"{flag} overrides a visible marker", A.plan(snap([dict(done, **{flag: True})])) == ([], {}))
assigned = dict(done, assigned="exec", claim_token="current", since=10)
fetch = dict(key=task["key"], step="relay_fetch", state="failed", claim_token="current", to="exec", started=11)
nxt = ws.key_of(root, 2)
held_id = proto.alert_id("ws", "held", nxt)


def held(plan_):
    todo, stuck = plan_
    v = stuck.get(held_id)
    return not todo and isinstance(v, dict) and v["after"] > 0 and v["data"]["owner"] == task["key"] and v["msg"]


with patch.object(A.ST, "load_state", return_value={}):
    why = held(A.plan(snap([assigned], [fetch])))
    ok("a failed fetch prevents advance and says so after a delay", why and "not confirmed as published" in why, why)
with patch.object(A.ST, "load_state", return_value={"keys": {"exec": {task["key"]: dict(claim_token="current", fetch_status="pending")}}}):
    ok("an unconfirmed publication survives job pruning", held(A.plan(snap([assigned]))))
published = dict(claim_token="current", fetch_status="confirmed", accepted=True, staged=10)
with patch.object(A.ST, "load_state", return_value={"keys": {"exec": {task["key"]: published}}}):
    why = held(A.plan(snap([assigned])))
    ok("a published copy still on its executor protects the workspace, with a reason", why and "not retired yet" in why, why)
with patch.object(A.ST, "load_state", return_value={"keys": {"exec": {task["key"]: dict(published, dropped=time.time() - 30 * 86400)}}}):
    why = held(A.plan(snap([assigned])))
    ok("an unconfirmed removal protects the workspace however long it takes", why and "removing the copy" in why, why)
with patch.object(A.ST, "load_state", return_value={"keys": {}}), patch.object(A.ST.HS, "view_sites", return_value=({}, None)):
    todo, stuck = A.plan(snap([assigned]))
    ok("published and retired: an offline executor does not hold the next step", len(todo) == 1 and not stuck, stuck)
ok("an active step holds its workspace without a held problem",
   A.plan(snap([dict(task, state=proto.S_DONE), dict(task, key=ws.key_of(root, 9), state="claimed")]))[1].get(held_id) is None)
with patch.object(A.ST, "load_state", side_effect=OSError("offline")):
    todo, stuck = A.plan(snap([assigned]))
    ok("storage errors block advance and report a problem", not todo and "offline" in str(stuck))
with patch.object(ws, "next_spec", side_effect=ws.WsError("invalid")):
    todo, stuck = A.plan(s)
    ok("a broken frozen definition produces no task", not todo and "invalid" in str(stuck))
key = nxt
orphan = dict(fetch, key=key, state="running")
ok("a running orphan fetch protects its own key", A.plan(snap([done], [orphan])) == ([], {}))
with patch.object(A.ST, "load_state", return_value={}) as load:
    ok("another assignment's fetch cannot block advance", len(A.plan(snap([assigned], [dict(fetch, claim_token="old")]))[0]) == 1)
    load.assert_called_once_with("keys")
preview, errors = A.run(s, dry=True)
ok("preview does not edit the queue", preview == ["would queue "+key] and not errors and len(TQ.read_tasks()) == 1, (preview, errors))
touch("work/chain/" + proto.WS_FILE, 'invalid')
with (patch.object(time, "time", return_value=task["added"] - 1),
      patch.object(A, "plan", return_value=A.plan(s)), ThreadPoolExecutor(2) as pool):
    replies = list(pool.map(A.run, [s, s]))
ok("concurrent advancement of the same frozen selection succeeds once", sorted(replies) == [([], {}), ([key], {})], replies)
last = TQ.read_tasks()[-1]
ok("priority inherited", last["key"] == key and last["nice"] == 42)
for state in ("free", "failed", proto.S_DONE):
    both = snap([dict(task, state=proto.S_DONE), dict(last, state=state)])
    ok("second step "+state+" cannot duplicate or advance", A.plan(both) == ([], {}))
import intents  # noqa: E402
import contextlib  # noqa: E402
import io  # noqa: E402


def rm(k):
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        return intents.main(["rm", k])


def chain(*steps):
    return snap([dict(task, state=proto.S_DONE), *steps])


stale = dict(nice=42, spec=ws.next_spec(task), predecessor_added=task["added"])
ok("the user removes the advanced step", rm(key) == 0 and TQ.find_task(key) is None)
with A.D.tx(db):
    db.execute("DELETE FROM log WHERE key=? AND kind=?", (key, proto.EV_ADVANCED))
ok("history_dependency: rollback of the clock and compaction leave the right consumed", not A.run(s)[0])
ok("a removed successor is not advanced again by the same predecessor", A.plan(chain()) == ([], {}))
ok("nor by the next pass after a hub restart", A.run(chain()) == ([], {}) and TQ.find_task(key) is None)
errors = TQ.add_tasks([stale], partial=True)[2]
ok("a candidate planned before the removal is dropped under the queue lock", errors == {key: None} and TQ.find_task(key) is None, errors)
regenerated = dict(task, state=proto.S_DONE, added=time.time() + 5)
todo, stuck = A.plan(snap([regenerated]))
ok("a stale submission cannot use the current grant or raise an alert", not todo and not stuck, (todo, stuck))
with A.D.snapshot(db):
    db.execute("DELETE FROM mark WHERE key=? AND kind=?", (task["key"], proto.ADVANCE))
    todo, stuck = A.plan(chain())
    ok("a live predecessor missing its grant blocks and alerts", not todo and stuck, (todo, stuck))
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    rc = pipeline.execute(pipeline.parse(["--nice", "42", root]))
ok("an explicit resubmission queues the removed step", rc == 0 and TQ.find_task(key) is not None, rc)
touch("work/chain/" + ws.done_rel(2))
ok("a finished step removed by the user", rm(key) == 0 and TQ.find_task(key) is None)
ok("is not run again by advance", A.plan(chain()) == ([], {}))
fixture.finish()

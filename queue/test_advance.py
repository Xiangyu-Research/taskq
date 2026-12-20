#!/usr/bin/env python3
"""Advance frozen sequential steps only after confirmed publication."""
import os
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
ok("a failed fetch prevents advance", A.plan(snap([assigned], [fetch])) == ([], {}))
with patch.object(A.ST, "load_state", return_value={"keys": {"exec": {task["key"]: dict(claim_token="current", fetch_status="pending")}}}):
    ok("an unconfirmed publication survives job pruning", A.plan(snap([assigned])) == ([], {}))
with patch.object(A.ST, "load_state", side_effect=OSError("offline")):
    todo, stuck = A.plan(snap([assigned]))
    ok("storage errors block advance and report a problem", not todo and "offline" in str(stuck))
with patch.object(ws, "next_spec", side_effect=ws.WsError("invalid")):
    todo, stuck = A.plan(s)
    ok("a broken frozen definition produces no task", not todo and "invalid" in str(stuck))
key = ws.key_of(root, 2)
orphan = dict(fetch, key=key, state="running")
ok("a running orphan fetch protects its own key", A.plan(snap([done], [orphan])) == ([], {}))
with patch.object(A.ST, "load_state", return_value={}) as load:
    ok("another assignment's fetch cannot block advance", len(A.plan(snap([assigned], [dict(fetch, claim_token="old")]))[0]) == 1)
    load.assert_called_once_with("keys")
preview, errors = A.run(s, dry=True)
ok("preview does not edit the queue", preview == ["would queue "+key] and not errors and len(TQ.read_tasks()) == 1, (preview, errors))
touch("work/chain/" + proto.WS_FILE, 'invalid')
did, errors = A.run(s)
ok("advance uses frozen definition", did == [key] and not errors, (did, errors))
last = TQ.read_tasks()[-1]
ok("priority inherited", last["key"] == key and last["nice"] == 42)
for state in ("free", "failed", proto.S_DONE):
    both = snap([dict(task, state=proto.S_DONE), dict(last, state=state)])
    ok("second step "+state+" cannot duplicate or advance", A.plan(both) == ([], {}))
fixture.finish()

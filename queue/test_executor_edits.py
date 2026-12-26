#!/usr/bin/env python3
"""Exercise the Relay's conditional queue protocol against an isolated executor."""
import json
import os
from pathlib import Path
from unittest.mock import patch

from testdata import fixture

fixture.use()
root = Path(fixture.tmpdir())
site, key = "site-res", "test/job@1"
os.environ.update(TASKQ_MACHINE=site, TASKQ_ROOT=str(root), TASKQ_DIR=str(root / "queue"))
fixture.store_bundle(root)
(root / "data").mkdir()
(root / "queue").mkdir()
queue = root / "queue" / "tasks.jsonl"
queue.touch()

import relay_remote as RM  # noqa: E402
import site_ops  # noqa: E402
import taskq  # noqa: E402
from testdata.sample import mounted_step as spec  # noqa: E402

RM.M.MACHINES[site]["root"] = str(root)


def admit(site, action, k, **req):
    out = req["spec"].get("out")
    if out and not taskq.find_task(k):
        (root / "data" / out).mkdir(parents=True, exist_ok=True)
        fixture.delivered(root, out)
    return RM.edit(site, action, k, proof="a"*64, **req)


for reason in (taskq.proto.READY_HOLD, taskq.proto.JOB_CUT_WHY):
    with taskq.Lock():
        taskq.write_stop(key, "user " + reason)
        ref = taskq.stopped_info(key)
        assert not taskq.proto.ready_held(ref) and taskq.proto.stop_source(ref) == "manual"
        taskq.write_stop(key, "user " + reason)
        assert taskq.stopped_info(key) != ref
        taskq.clear_mark("stopped", key)
fixture.passed("stop_reason: manual notes grant no automatic authority, including identical notes")

sp = spec(key)
try:
    taskq.add_tasks([dict(spec=sp, nice=6)])
except ValueError as e:
    assert "verified delivery" in str(e) and taskq.find_task(key) is None
else:
    raise AssertionError("Hub admission used on an executor")
other = spec("test/other@1")
result = admit(site, "add", key, spec=sp, nice=6)
assert result.status == "ok" and result.bundle and result.added, result
added = result.added
assert admit(site, "add", key, spec=sp, nice=9) == result
assert admit(site, "add", key, spec=dict(sp, cmd="false"), nice=6).status == "refused"
assert admit(site, "add", key, spec={"key": key}, nice=6).status == "spec_refused"
rows = RM.verify(site, [sp, other, {"key": "test/invalid"}], {key: dict(added=added)})
assert rows[key] == result and rows["test/other@1"].status == "absent" and rows["test/invalid"].status == "spec_refused", rows
assert taskq.find_task(key)["nice"] == 6 and not taskq.find_task("test/other@1")
fixture.passed("a mixed verify batch identifies existing, missing and invalid steps without editing the queue")

assert RM.edit(site, "set-nice", key, added=added + 1, nice=2).status == "refused"
assert RM.edit(site, "set-nice", key, added=added, nice=1).status == "ok" and taskq.find_task(key)["nice"] == 1
assert RM.edit(site, "stop", key, added=added).status == "ok"
stamp = site_ops.local_status()["tasks"][0]["stopped"]
assert stamp and RM.edit(site, "resume", key, added=added, stopped="old").status == "refused"
assert RM.edit(site, "resume", key, added=added, stopped=stamp).status == "ok"
assert RM.edit(site, "resume", key, added=added, stopped=stamp).status == "refused"
failure = {"time": "2026-01-01 00:00:00", "lines": ["new failure"], "job": "123", "occurred": 1767225600.0}
assert taskq.write_fail_tail(key, failure)
assert RM.edit(site, "forget", key, added=added, failure=dict(failure, occurred=None)).status == "refused"
assert RM.edit(site, "forget", key, added=added, failure=failure).status == "refused"
assert RM.edit(site, "forget", key, added=added, failure=taskq.fail_tail(key)).status == "ok"
assert taskq.fail_tail(key) is None
fixture.passed("the executor rechecks its submission, stop and exact failure under lock")

store = taskq.ST()
assert RM.edit(site, "hold", key, idle=(added, "stale")).status == "refused"
assert RM.edit(site, "hold", key, idle=(added, "free")).status == "ok"
row = site_ops.local_status()["tasks"][0]
assert row["state"] == "stopped" and row["stopped"].endswith(" " + taskq.proto.READY_HOLD)
assert RM.edit(site, "remove-held", key, added=added, stopped=taskq.proto.stop_record(taskq.proto.STOP_HOLD, "old", taskq.proto.READY_HOLD)).status == "refused"
assert RM.edit(site, "resume", key, added=added, stopped=row["stopped"]).status == "ok"
assert RM.edit(site, "remove-held", key, added=added, stopped=row["stopped"]).status == "refused"
assert store.claim_new(key, {"worker": "123", "beat": 1})
assert RM.edit(site, "hold", key, idle=(added, "free")).status == "refused"
assert not taskq.stopped_info(key)
store.claim_drop(key)
fixture.passed("a ready hold preserves the task and refuses a worker that claimed it after planning")
store.put("inputs", key, "1234.5\tworker\tinput missing\n")
assert store.claim_new(key, {"worker": "123", "beat": 1})
assert RM.edit(site, "input-ok", key, added=added, input_since=1234.5).status == "refused"
store.claim_drop(key)
assert RM.edit(site, "input-ok", key, added=added, input_since=1233).status == "refused"
assert RM.edit(site, "input-ok", key, added=added, input_since=1234.5).status == "ok"
assert RM.edit(site, "input-ok", key, added=added, input_since=1234.5).status == "refused"
assert RM.edit(site, "remove", key, added=added + 1).status == "refused"
assert RM.edit(site, "remove", key, idle=(added, "stale")).status == "refused"
assert RM.edit(site, "remove", key, idle=(added, "free")).status == "ok"
assert RM.edit(site, "remove", key, idle=(added, "free")).status == "absent"
fixture.passed("input repairs match the marker and require no claim, conditional removal confirms absence")

added = admit(site, "add", key, spec=sp, nice=6).added
assert RM.edit(site, "hold", key, idle=(added, "free")).status == "ok"
stop = taskq.stopped_info(key)
assert RM.edit(site, "remove-held", key, added=added, stopped=stop).status == "ok"
fixture.passed("return cleanup requires the same submission and exact capacity stop")

added = admit(site, "add", key, spec=sp, nice=6).added
assert RM.edit(site, "stop", key, added=added).status == "ok"
assert RM.edit(site, "hold", key, idle=(added, "free")).status == "refused"
assert RM.edit(site, "hold", key, idle=(added, "stopped")).status == "ok"
held = taskq.stopped_info(key)
assert held.endswith(" " + taskq.proto.READY_HOLD) and RM.edit(site, "remove-held", key, added=added, stopped=held).status == "ok"
added = admit(site, "add", key, spec=sp, nice=6).added
store.put("inputs", key, "1234.5\tworker\tinput missing\n")
assert site_ops.local_status()["tasks"][0]["state"] == "input"
assert RM.edit(site, "remove", key, idle=(added, "input")).status == "ok" and not taskq.find_task(key)
fixture.passed("a pause's return: a stopped copy is held (its stop becomes the capacity stop) and an input copy removed while idle")

later = spec("test/later@1")
assert admit(site, "add", "test/other@1", spec=other, nice=6).status == "ok"
assert admit(site, "add", "test/later@1", spec=later, nice=6).status == "ok"
added = admit(site, "add", key, spec=sp, nice=6, first=True).added
order = {k: taskq.find_task(k)["order"] for k in (key, "test/other@1", "test/later@1")}
assert order[key] < order["test/other@1"] < order["test/later@1"], order
assert admit(site, "add", key, spec=sp, nice=6, first=True).added == added and taskq.find_task(key)["order"] == order[key]
for k in ("test/other@1", "test/later@1"):
    assert RM.edit(site, "remove", k, idle=(taskq.find_task(k)["added"], "free")).status == "ok"
fixture.passed("a directed move's add (first) goes ahead of the executor's queue order; a repeated delivery keeps it")

frame = taskq.proto.JSON_MARK + json.dumps(dict(action="stop", bundle="abcd", rows={key: dict(status="ok", added=added)})) + "\n"
for rc, out in ((137, frame), (124, frame), (2, "cannot verify: " + key), (255, ""), (0, frame + frame),
                (0, frame[:-3]), (0, frame.replace("stop", "resume")), (0, frame.replace(key, "another")),
                (0, frame.replace("ok", "spec_refused")), (0, frame.replace(str(added), "false"))):
    with patch.object(RM.C, "run", return_value=(rc, out, frame)):
        assert RM.edit(site, "stop", key, added=added).status == "unknown"
with patch.object(RM.C, "run", return_value=(0, frame, "traceback\n" + frame)):
    assert RM.edit(site, "stop", key, added=added).status == "ok"
fixture.passed("only matching stdout results count, with malformed frames and abnormal exits treated as unknown")

with patch.object(RM.C, "run", return_value=(1, "", "usage: site_ops.py <place|sent|status>")) as run:
    assert admit(site, "add", key, spec=sp, nice=0).status == "unknown"
    assert run.call_count == 1 and run.call_args.args[0][-1].endswith("site_ops.py queue workspace-10")
assert RM.edit(site, "remove", key).status == "unknown"
assert RM.edit(site, "remove", key, idle=(added, "claimed")).status == "unknown"
fixture.passed("older executors receive no fallback edits, missing or invalid guards never confirm removal")

queue.unlink()
assert RM.edit(site, "remove", key, idle=(added, "free")).status == "unknown"
assert RM.verify(site, [sp])[key].status == "unknown"
assert admit(site, "add", key, spec=sp, nice=0).status == "unknown" and not queue.exists()
fixture.passed("an unavailable executor queue is never an empty queue")

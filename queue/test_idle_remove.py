#!/usr/bin/env python3
"""A planned swap or stranded handback may only withdraw the executor task it observed as idle."""
import json
import os
from pathlib import Path
import time
from unittest import TestCase
from unittest.mock import patch

from testdata import fixture

fixture.use()
root = Path(fixture.tmpdir())
data = root / "data"
data.mkdir()
os.environ.update(TASKQ_ROOT=str(root), TASKQ_DATA=str(data), TASKQ_DIR=str(root / "queue"),
                  TASKQ_STATE=str(root / "state"), TASKQ_MACHINE="site-res")
import relay_transfer as RT  # noqa: E402
import taskq  # noqa: E402
from testdata.sample import enqueue, frozen  # noqa: E402

site, key = "site-res", "experiment/one"
out = data / key


def plan():
    enqueue(key)
    t, = taskq.public_status()["tasks"]
    assert t["state"] == "free"
    return t["added"], t["state"]


def remove(idle):
    try:
        result = taskq.executor_edits("remove", {key: dict(idle=idle)})[key]
    except (ValueError, OSError):
        return taskq.REFUSED
    return 0 if result["status"] == "ok" else taskq.REFUSED


idle = plan()
assert remove((idle[0] + 1, "free")) == taskq.REFUSED
assert remove((idle[0], "stale")) == taskq.REFUSED
assert remove((idle[0], "done")) == taskq.REFUSED
for path, content in ((out / "DONE", ""), (out / taskq.proto.PROGRESS_FILE, '{"done":1}'),
                      (data / taskq.proto.task_log(key, "worker"), "ran")):
    fixture.write(path, content)
    assert remove(idle) == taskq.REFUSED and taskq.find_task(key), path
    path.unlink()
fixture.passed("a different generation, unexpected state, final result, progress or part log prevents withdrawal")

facts = taskq.facts


def raced(tasks):
    f = facts(tasks)
    taskq._mark_released(key, "worker", "back")
    return f


with patch.object(taskq, "facts", raced):
    assert remove(idle) == taskq.REFUSED
taskq.ST().put("inputs", key, "corrupt")
assert remove(idle) == taskq.REFUSED
taskq.ST().drop("inputs", key)
taskq.ST().claim_new(key, dict(worker="worker", beat=time.time()))
assert remove(idle) == taskq.REFUSED
taskq.ST().claim_put(key, dict(worker="worker", beat=1))
assert remove(idle) == taskq.REFUSED
assert remove((idle[0], "stale")) == 0
fixture.passed("release during the disk read, bad controls and new claims block withdrawal, confirmed stale leases can yield")


def remote(name, action, k, **args):
    assert name == site and action == "remove" and key == k
    assert tuple(args["idle"]) == idle
    return RT.RM.Edit(**taskq.executor_edits(action, {key: args})[key])


idle = plan()
expected = RT.Placement("assignment", 123)
placement = dict(claim_token=expected.claim_token, staged=expected.staged, private="mounted/" + "1" * 64, accepted=False,
                 frozen=frozen(key))
RT.ST.update_state(lambda st: st.update(keys={site: {key: placement}}), "keys")
with patch.object(RT.RM, "op", return_value=True) as paths:
    for status in ("refused", "absent"):
        with patch.object(RT.RM, "edit", return_value=RT.RM.Edit(status)):
            assert RT.drop_remote(site, key, expected=expected, idle=idle)
        paths.assert_not_called()
        assert "remote_added" not in RT.ST.keys_of(RT.ST.load_state("keys"), site)[key]
    with patch.object(RT.RM, "edit", return_value=RT.RM.Edit("unknown")), TestCase().assertRaises(RT.Unconfirmed):
        RT.drop_remote(site, key, expected=expected, idle=idle)
    # Lost request: a new result must survive a retry even if the caller saw an empty queue.
    fixture.write(out / "DONE")
    with patch.object(RT.RM, "edit", remote):
        assert RT.drop_remote(site, key, gone=True, expected=expected)
    assert taskq.find_task(key)
    paths.assert_not_called()
    (out / "DONE").unlink()

    witness = taskq.public_status()["tasks"][0]["unstarted"]
    assert witness
    with patch.object(RT.RM, "edit", return_value=RT.RM.Edit("unknown")), TestCase().assertRaises(RT.Unconfirmed):
        RT.drop_remote(site, key, expected=expected, idle=idle, unchanged=witness)
    taskq._mark_released(key, "worker", "back")
    with patch.object(RT.RM, "edit", remote):
        assert RT.drop_remote(site, key, gone=True, expected=expected)
    assert taskq.find_task(key)
    paths.assert_not_called()
    fixture.passed("a later release invalidates an unchanged-copy withdrawal even after a lost request")

    def lost_reply(*args, **kw):
        assert remote(*args, **kw).status == "ok"
        return RT.RM.Edit("unknown")

    with patch.object(RT.RM, "edit", lost_reply), TestCase().assertRaises(RT.Unconfirmed):
        RT.drop_remote(site, key, expected=expected, idle=idle)
    paths.assert_not_called()
    with patch.object(RT.RM, "edit", remote):
        assert RT.drop_remote(site, key, gone=True, expected=expected) is None
    paths.assert_called_once()
    assert taskq.find_task(key) is None
fixture.passed("only a guarded retry accepts absence and lost requests retain the executor idle check")

# A running worker on the executor can still win the race if the removal request never arrived.
idle = plan()
row = dict(placement, accepted=True, remote_added=idle[0])
RT.ST.update_state(lambda st: st.update(keys={site: {key: row}}), "keys")
with patch.object(RT.RM, "op", return_value=True) as paths:
    with patch.object(RT.RM, "edit", return_value=RT.RM.Edit("unknown")), TestCase().assertRaises(RT.Unconfirmed):
        RT.drop_remote(site, key, expected=expected, idle=idle)
    pending = RT.ST.record(key, RT.ST.keys_of(RT.ST.load_state("keys"), site)[key])
    assert pending.dropping
    rc, text, err = taskq.run(["next", "--worker", "712", "--envs", "base"])
    assert rc == 0 and json.loads(text)["key"] == key, (rc, text, err)
    with patch.object(RT.RM, "edit", remote):
        assert RT.drop_remote(site, key, expected=expected, retry_of=pending)
        assert RT.drop_remote(site, key, expected=expected, retry_of=pending)
    paths.assert_not_called()
    current = RT.ST.keys_of(RT.ST.load_state("keys"), site)[key]
    assert RT.ST.copy_of(key, current, taskq.public_status()["tasks"][0]) == RT.ST.SAME
    assert taskq.claim_info(key)["worker"] == "712"
fixture.passed("a resident worker won before delivery: the retry keeps its lease, placement and files; a replay is harmless")

#!/usr/bin/env python3
"""A planned swap or stranded handback may only withdraw the executor task it observed as idle."""
import os
from pathlib import Path
import time
from unittest.mock import patch

from testdata import fixture

fixture.use()
root = Path(fixture.tmpdir())
data = root / "data"
data.mkdir()
os.environ.update(TASKQ_ROOT=str(root), TASKQ_DATA=str(data), TASKQ_DIR=str(root / "queue"),
                  TASKQ_STATE=str(root / "state"), TASKQ_MACHINE="slurm-login")
import relay_transfer as RT  # noqa: E402
import taskq  # noqa: E402
from testdata.sample import enqueue  # noqa: E402

site, key = "slurm-login", "experiment/one"
out = data / key


def plan():
    enqueue(key, resume=["*.ckpt"])
    t, = taskq.public_status()["tasks"]
    assert t["state"] == "free"
    return t["added"], t["state"]


def remove(idle):
    return taskq.run(["remove", "--if-idle", *idle, "--", key])[0]


idle = plan()
assert remove((idle[0] + 1, "free")) == taskq.REFUSED
assert remove((idle[0], "stale")) == taskq.REFUSED
assert remove((idle[0], "done")) == taskq.REFUSED
for path, content in ((out / "DONE", ""), (out / "save.ckpt", ""), (out / taskq.proto.PROGRESS_FILE, '{"done":1}'),
                      (data / taskq.proto.task_log(key, "worker"), "ran")):
    fixture.write(path, content)
    assert remove(idle) == taskq.REFUSED and taskq.find_task(key), path
    path.unlink()
fixture.passed("a different generation, unexpected state, final result, checkpoint, progress or part log prevents withdrawal")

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


def remote(name, command):
    assert name == site and "--if-idle" in command
    rc, stdout, stderr = taskq.run(command)
    return rc, (stdout + stderr).strip()


idle = plan()
expected = ("assignment", 123)
placement = dict(claim_token=expected[0], staged=expected[1], private=key)
RT.ST.update_state(lambda st: st.update(keys={site: {key: placement}}), "keys")
with patch.object(RT.RM, "op") as paths:
    for reply in ((2, "unknown option"), (taskq.GONE, "unsupported"), None):
        with patch.object(RT.RM, "rtq", return_value=reply):
            assert RT.drop_remote(site, key, expected=expected, idle=idle)
        paths.assert_not_called()
    # Lost request: a new result must survive a retry even if the caller saw an empty queue.
    fixture.write(out / "DONE")
    with patch.object(RT.RM, "rtq", remote):
        assert RT.drop_remote(site, key, gone=True, expected=expected)
    assert taskq.find_task(key)
    paths.assert_not_called()
    (out / "DONE").unlink()

    def lost_reply(name, command):
        assert remote(name, command)[0] == 0
        return None

    with patch.object(RT.RM, "rtq", lost_reply):
        assert RT.drop_remote(site, key, expected=expected, idle=idle)
    paths.assert_not_called()
    with patch.object(RT.RM, "rtq", remote):
        assert RT.drop_remote(site, key, gone=True, expected=expected) is None
    paths.assert_called_once()
    assert taskq.find_task(key) is None
fixture.passed("old executors fail closed and lost requests or replies retain the executor's idle check on retry")

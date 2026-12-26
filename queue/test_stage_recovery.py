"""An isolated Hub and executor recover lost replies without replacing a task's work."""
from pathlib import Path
import shutil
from unittest import TestCase
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
import pipeline  # noqa: E402
import proto  # noqa: E402
import qstore  # noqa: E402
import relay_transfer as RT  # noqa: E402
import taskq  # noqa: E402
import ws  # noqa: E402

data = Path(ws.store_data()) / "batch"
source, project = data / "dataset" / "source", data / "work"
checkpoint = data / "saved" / "checkpoint"
fixture.write(source, "first")
fixture.write(checkpoint, "initial")
fixture.write(project / proto.WS_FILE, """
[[mounts]]
source="../dataset"
target="inputs"
mode="ro"
[[mounts]]
source="../saved"
target="output"
mode="rw"
[[step]]
command="true"
""")
assert not pipeline.execute(pipeline.parse([str(project)]))
task, = taskq.read_tasks()
key, site = task["key"], "site-res"
executor = Path(fixture.tmpdir())
copy = executor / "data" / ws.mounted_copy(key)
remote = qstore.FileStore(str(executor / "queue"))
remote.write_tasks([])
(executor / "data").mkdir()
store = taskq.ST()
store.claim_new(key, dict(assigned=site, token="first", since=1))
errors = TestCase().assertRaisesRegex
ops = []


def request(name, what, data=None, timeout=600, **kw):
    ops.append(what)
    if what == "prepare_copy":
        data = dict(data, check=kw["check"])
    if what == "send":
        fixture.receive(executor, data, data["inventory"], data["spec"])
        return []
    rc, result, error = fixture.site_op(what, str(executor), data, env=dict(
        TASKQ_QSTORE="files", TASKQ_MACHINE=site, TASKQ_DIR=remote.d, TASKQ_DATA=str(executor / "data")))
    if rc:
        raise RuntimeError(error)
    return result


def placement():
    return RT.ST.keys_of(RT.ST.load_state("keys"), site)[key]


def issue(name, action, key, **args):
    reply = edit(name, action, key, **args)
    assert reply.status == "ok", reply
    return RT.RM.Edit("unknown", "connection lost")


edit = RT.RM.edit
with (patch.object(RT.RM, "op", side_effect=request),
      patch.dict(RT.M.MACHINES[site], budget=(0, 0)), patch.object(proto, "OUT_GB", 0)):
    with errors(RT.RelayError, "missing assignment token"):
        RT.stage(site, key, nice=3)
    with patch.object(RT.RM, "edit", side_effect=issue), errors(RT.RelayError, "connection lost"):
        RT.stage(site, key, nice=3, token="first")
    assert not placement()["accepted"]
    assert remote.claim_new(key, dict(worker="active", beat=1))
    current = copy / "output" / "checkpoint"
    current.write_text("saved!")
    original = current.stat()
    baseline = project / proto.WS_SENT
    original_sent = baseline.read_bytes()
    baseline.unlink()
    with errors(RT.RelayError, "baseline"):
        RT.stage(site, key, verify=True, token="first")
    assert not placement()["accepted"] and not baseline.exists()
    baseline.write_bytes(original_sent)
    ops.clear()
    assert RT.stage(site, key, verify=True, token="first") == key
    assert ops == ["inventory", "baseline", "queue"] and placement()["accepted"]
    assert current.read_text() == "saved!" and current.stat().st_ino == original.st_ino
    fixture.passed("a lost acknowledgement needs the original baseline and verifies a live copy without rewriting it")

    added = placement()["remote_added"]
    remote.claim_drop(key)
    remote.put("inputs", key, "123\tmissing")
    old, = placement()["shared"]
    source.write_text("next version")
    store.put("stopped", key, "wait")
    ops.clear()
    assert RT.stage(site, key, idle=(added, 123), token="first") is None
    assert not ops
    store.drop("stopped", key)

    def lost_switch(name, what, *args, **kwargs):
        result = request(name, what, *args, **kwargs)
        if what == "prepare_copy" and not result["missing"]:
            raise RuntimeError("lost link switch acknowledgement")
        return result

    with patch.object(RT.RM, "op", side_effect=lost_switch), errors(RT.RelayError, "lost link switch"):
        RT.stage(site, key, idle=(added, 123), token="first")
    protected = set(placement()["shared"])
    assert len(protected) == 2 and old in protected
    assert not protected.intersection(RT.ST.cold_of(RT.ST.load_state("cold"), site))
    assert RT.stage(site, key, idle=(added, 123), token="first") == key
    assert set(placement()["shared"]) == protected - {old}
    assert (copy / "inputs" / "source").read_text() == "next version"
    assert old in RT.ST.cold_of(RT.ST.load_state("cold"), site)
    assert current.read_text() == "saved!" and baseline.read_bytes() == original_sent
    fixture.passed("repair obeys a stop, retires an unused input version and leaves checkpoints and the baseline intact")

    remote.put("stopped", key, "stopped")
    store.claim_put(key, dict(assigned=site, token="second", since=2))
    ops.clear()
    with errors(RT.RelayError, "stopped executor results differ"):
        RT.stage(site, key, nice=3, token="second")
    assert placement()["claim_token"] == "first" and current.read_text() == "saved!"
    shutil.copy2(checkpoint, current)
    assert RT.stage(site, key, nice=3, token="second") == key
    assert placement()["claim_token"] == "second" and placement()["remote_added"] == added
    assert "send" not in ops and remote.get("stopped", key)
    fixture.passed("only a verified idle predecessor can change its assignment and it stays stopped until resumed")

# No-file stage. The first add is still in flight when the Hub retries and then abandons it.
assert not pipeline.execute(pipeline.parse(["--cmd", "true"]))
key, = [t["key"] for t in taskq.read_tasks() if t["key"] != key]
store.claim_new(key, dict(assigned=site, token="empty", since=3))
pending = []
reservations = []


def delayed(name, action, k, **args):
    if action != "add":
        return edit(name, action, k, **args)
    pending.append(args)
    return RT.RM.Edit("unknown", "delayed add")


def capture(name, what, data=None, *args, **kw):
    if what == "prepare_copy" and "inbox" not in data:
        reservations.append(data)
    return request(name, what, data, *args, **kw)


with (patch.object(RT.RM, "op", side_effect=capture), patch.object(RT.RM, "edit", side_effect=delayed),
      patch.dict(RT.M.MACHINES[site], budget=(0, 0)), patch.object(proto, "OUT_GB", 0)):
    for _ in range(2):
        with errors(RT.RelayError, "delayed add"):
            RT.stage(site, key, nice=3, token="empty")
    assert pending[0] == pending[1]
    RT.abandon(site, key, RT.Placement.of(placement()), note="withdraw")
    assert not taskq.claim_info(key)
    assert edit(site, "add", key, **pending[0]).status != "ok"
    late = reservations[0]
    check = request(site, "prepare_copy", late, check="precheck")
    fresh = request(site, "prepare_copy", dict(late, inbox=check["inbox"]), check="recheck")
    assert fresh["proof"] != pending[0]["proof"]
    assert edit(site, "add", key, **pending[1]).status != "ok"
    assert not remote.read_tasks(keys=[key])[0]
    fixture.passed("late_admission: neither a delayed add nor a replayed empty reservation revives a retired copy")

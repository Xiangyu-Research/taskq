"""Race checks for advancement, dependency publication and shared-cache repair on an isolated Hub."""
from pathlib import Path
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
import advance  # noqa: E402
import mounted  # noqa: E402
import pipeline  # noqa: E402
import proto  # noqa: E402
import qstore  # noqa: E402
import relay  # noqa: E402
import relay_transfer as RT  # noqa: E402
import taskq  # noqa: E402
import ws  # noqa: E402

data = Path(ws.store_data())
root = data / "batch"
site = "site-res"
job = '[[step]]\ncommand = "true"\n'
shared = '[[mounts]]\nsource="../../cache"\ntarget="input"\nmode="ro"\n'
fixture.write(data / "cache" / "source", "shared")
for subdir, definition in (("chain", job * 2), ("dep", 'after=["../chain"]\n' + job),
                           ("left", shared + job), ("right", shared + job)):
    fixture.write(root / subdir / proto.WS_FILE, definition)
assert not pipeline.execute(pipeline.parse([str(root)]))
tasks = {Path(t["params"]["ws"]).name: t for t in taskq.read_tasks()}
first, dep = tasks["chain"], tasks["dep"]
step = first["key"]
successor = ws.key_of(str(root / "chain"), 2)
fixture.write(root / "chain" / ws.done_rel(1))


def snapshot(*rows):
    return dict(taskq={"hub": dict(tasks=list(rows), enabled=True)}, jobs={"hub": []})


stale = snapshot(dict(first, state="done"))
assert advance.plan(stale)[0]
store = taskq.ST()
with taskq.Lock():
    store.remove_tasks([step])
assert advance.run(stale) == ([], {}) and taskq.find_task(successor) is None
with taskq.Lock():
    store.put_tasks([dict(first, added=first["added"] + 1)])
assert advance.run(stale) == ([], {}) and taskq.find_task(successor) is None
assert advance.run(snapshot(dict(taskq.find_task(step), state="done"))) == ([successor], {})
assert advance.run(stale) == ([], {})
fixture.passed("a removed or replaced predecessor cannot revive its successor or trigger a duplicate alert")

fixture.write(root / "chain" / ws.done_rel(2))
claim = dict(assigned=site, token="current", since=100)
store.claim_new(successor, claim)
done = dict(taskq.find_task(successor), assigned=site, claim_token="current", state="done", since=100)
fetch = dict(to=site, step="relay_fetch", state="failed", started=101, key=successor, claim_token="current")
for token, held in (("current", True), ("other", False)):
    jobs = [dict(fetch, claim_token=token)]
    assert bool(ws.Facts([done, dep], ws.blocking_keys([done, dep], jobs, {})).waits(dep["key"])) == held
    with patch.object(relay.jobs, "jobs", return_value=jobs):
        assert RT.waiting(dep["key"]) == held
store.claim_drop(successor)
fixture.passed("planning and transfer both wait for a failed publication, ignoring another claim's failures")

left, right = tasks["left"], tasks["right"]
key, peer = left["key"], right["key"]
spec = left["spec"]
row = dict(left, assigned=site, state="claimed", since=100, claim_token="fresh")
peer_row = dict(right, assigned=site, state="claimed", since=100, claim_token="fresh")
with patch.object(relay.refill, "blocked", return_value=[dict(t=0)]):
    assert fixture.relay_plan(snapshot(row), site, dict(taskq=dict(tasks=[])), {}) == ([], {})
fixture.passed("an unstaged claim cannot start empty transfer jobs while every eligible worker is drained")

export = mounted.export(spec, str(data))
cache, = mounted.Inventory(export).shared
missing = next(f[0] for f in mounted.Inventory(export).files if f[0].startswith(cache + "/"))
placements = {t["key"]: dict(shared=[cache], claim_token="fresh", staged=1, accepted=True, remote_added=t["added"],
                              frozen=RT.frozen_placement(t["spec"], t["spec"]))
              for t in (left, right)}
state = dict(keys={site: placements}, in_use={site: {key: dict(by=[peer])}})
remote = [dict(key=t["key"], state="input", added=t["added"], input_since=123, nice=row["nice"]) for t in (left, right)]
store.claim_new(key, dict(assigned=site, token="fresh", since=100))
executor = Path(fixture.tmpdir())
(executor / "data").mkdir()
other = qstore.FileStore(str(executor / "queue"))
other.write_tasks([left, right])
for k in placements:
    other.put("inputs", k, "123\tmissing")


copy = executor / "data" / export["out"]
copy.mkdir(parents=True)
fixture.write(copy / "scratch", "unrelated")
idle = (left["added"], 123)


def meta(name, what, request, n, check="precheck"):
    if what == "inventory":
        return export
    assert what == "prepare_copy"
    rc, result, error = fixture.site_op(what, str(executor), dict(request, check=check), env=dict(
        TASKQ_QSTORE="files", TASKQ_MACHINE=site, TASKQ_DIR=other.d, TASKQ_DATA=str(executor / "data")))
    assert not rc, error
    return result


def send(what, request, **kw):
    if what == "baseline":
        assert request["verify"]
        return True
    import shutil
    assert what == "send"
    for rel in request["files"]:
        source = mounted.Inventory(request["inventory"]).sources(spec)[rel][0]
        dst = executor / "data" / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, dst)
    return []


def edit(fn, *args, **kw):
    fn(state)


with (patch.object(RT.ST, "load_state", return_value=state), patch.object(RT.ST, "update_state", side_effect=edit),
      patch.object(RT, "meta_op", side_effect=meta), patch.object(RT.RM, "store_op", side_effect=send) as push,
      patch.object(RT.RM, "edit", return_value=RT.RM.Edit("ok", added=left["added"])) as clear):
    assert other.claim_new(peer, dict(worker="active", beat=1))
    for status in ("claimed", "input"):
        remote[1].update(state=status, worker="active")
        actions, errors = fixture.relay_plan(snapshot(row, peer_row), site, dict(taskq=dict(tasks=remote)), state)
        assert not actions and not errors, (actions, errors)
        assert RT.stage(site, key, idle=idle, token="fresh") is None
        assert all(c.args[0] == "baseline" for c in push.call_args_list) and not clear.called
    remote[1].update(worker=None)
    other.claim_drop(peer)
    actions, errors = fixture.relay_plan(snapshot(row, peer_row), site, dict(taskq=dict(tasks=remote)), state)
    assert dict(op="restage", key=key, idle=idle) in actions and not errors, (actions, errors)
    assert RT.stage(site, key, idle=(idle[0], 124), token="fresh") is None
    assert not clear.called
    push.reset_mock()
    assert RT.stage(site, key, idle=idle, token="fresh") == key
    assert [c.args[0] for c in push.call_args_list] == ["baseline", "send"]
    clear.assert_called_once_with(site, "input-ok", key, added=idle[0], input_since=123)
    assert (copy / "scratch").read_text() == "unrelated" and (executor / "data" / missing).exists()
fixture.passed("only idle missing-input peers may share a repair and the original marker clears after the push")

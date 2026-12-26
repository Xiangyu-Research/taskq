"""Mounted submission against an isolated Hub. No test touches a real queue."""
import json
import os
from pathlib import Path
from unittest.mock import patch as inject
import subprocess

from testdata import fixture
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
os.environ["TASKQ_MACHINE"] = "hub"
os.environ["TASKQ_STATE"] = fixture.tmpdir()
data = Path(fixture.tmpdir()).resolve()
os.environ["TASKQ_DATA"] = str(data)
import cfg  # noqa: E402
import proto as P  # noqa: E402
import taskq  # noqa: E402
import ws  # noqa: E402
import pipeline  # noqa: E402
import spec  # noqa: E402

m = cfg.mtab()
m.MACHINES[m.hub()]["data"] = str(data)


def submit(*args, success=True):
    rc, out, err = fixture.capture(pipeline.execute, pipeline.parse(list(map(str, args))))
    assert (rc == 0) == success, (args, rc, out, err)
    return out + err


def create(d, doc):
    d.mkdir(parents=True, exist_ok=True)
    (d / P.WS_FILE).write_text(doc)
    return d


script = '''name = "demo"
[[mounts]]
source = "../../outputs/one"
target = "out"
mode = "rw"
[[step]]
command = "echo task > out/value"
env = "base"
[step.resources]
gpu = true
memory_gb = 16
vram_gb = 8
[[step]]
command = "cat out/value"
'''
root = data / "suite"
one = create(root / "one", script)
two = create(root / "two", '''after = ["../one"]
[[mounts]]
source = "../../outputs/one"
target = "input"
mode = "ro"
[[step]]
command = "cat input/value"
''')
bad = create(root / "three", script.replace('target = "out"', 'target = "../out"'))
submit(root, success=False)
assert not taskq.read_tasks()
bad.joinpath(P.WS_FILE).write_text('[[step]]\ncommand = "true"')
assert "would add" in submit(root, "-n") and not taskq.read_tasks()
submit(root)
tasks = taskq.read_tasks()
assert len(tasks) == 3, tasks
key = ws.key_of(str(two), 1)
assert ws.Facts(tasks, set()).waits(key) == dict(code="dependencies", items=[dict(code="waiting", path=str(one), done=0, total=2)])
plan = ws.saved(str(one))
assert plan["steps"][0]["res"] == {"mem": "16G", "gpu_mem": 8}
assert plan["steps"][1]["device"] == "cpu"
step = plan["steps"][0]
assert set(step["params"]) == {"ws", "step", "n", "label", "mounted"}
assert step["env"] == "base" and plan["steps"][1]["env"] is None
assert "already queued" in submit(one, "-n", success=False)
assert "already queued" in submit(one, success=False)
assert taskq.read_tasks() == tasks and ws.saved(str(one)) == plan
fixture.ok("preview and submit refuse the same duplicate without replacing a queued step", True)

# A long command still fits the worker wire because there is only one copy.
long_cmd = "echo " + "z" * (P.SPEC_MAX // 2)
large = dict(step, cmd=long_cmd)
assert spec.from_sent(json.dumps(spec.sendable(large)))["cmd"] == long_cmd
old = dict(step, env=["base"], params=dict(step["params"], cmd=step["cmd"], env=["base"],
           key=step["key"], out=step["out"], done=step["done"], device="gpu", out_gb=P.OUT_GB))
old.update(inputs_cmd=None, fetch={"extra": [], "exclude": [], "also": []})
assert spec.from_sent(old) == old and spec.from_sent(spec.sendable(old)) == spec.sendable(old)
fixture.ok("sparse steps round-trip without rewriting the frozen plan", True)
no_mounts = {k: v for k, v in step["params"].items() if k != "mounted"}
for incorrect in (no_mounts, dict(step["params"], cmd="false"), dict(step["params"], device="cpu"),
                  dict(step["params"], n=True), dict(step["params"], ws="/wrong"), dict(step["params"], step=2),
                  dict(step["params"], typo=True), dict(no_mounts, mounted={"virtual": 0, "mounts": []}),
                  dict(no_mounts, mounted={"virtual": False, "mounts": [], "linked": []}),
                  *(dict(step["params"], **{k: True}) for k in ("gpus", "wait_gpu", "workflow", "step_place", "pick"))):
    invalid = dict(step, params=incorrect)
    assert taskq.spec_of(dict(key=step["key"], params=incorrect, spec=invalid)) is None
    try:
        spec.from_sent(spec.sendable(invalid))
    except spec.SpecError:
        pass
    else:
        raise AssertionError(incorrect)
    try:
        taskq.add_tasks([dict(spec=invalid, nice=50)], dry_run=True)
    except spec.SpecError:
        pass
    else:
        raise AssertionError(incorrect)
fixture.ok("Hub and executor reject removed fields, implicit copies and malformed mounts", True)
assert not (data / "outputs").exists()
assert len(ws.saved(str(two))["needs"]) == 1
fixture.ok("batch validation, deferred mounts, resource mapping, ordered steps and cross-pipeline dependency", True)
assert not Path(cfg.state(P.WS_COMMANDS)).exists()
submit("--cmd", "cat a", "--mount", f"{one}:a:ro", "--after", key)
row = taskq.read_tasks()[-1]
assert row["params"]["mounted"]["virtual"] and not Path(row["params"]["ws"]).exists()
assert ws.saved(row["params"]["ws"])["needs"] == {str(two): ws.version(ws.saved(str(two)))}
assert pipeline.parse(["--mount", "file:input:ro"]).mount[0] == os.path.abspath("file") + ":input:ro"
fixture.ok("directory-free command queues only metadata, accepts submitted IDs and pins relative mount paths", True)
submit("--cmd", "true", "--env", "base,other", success=False)
submit("--cmd", "bad\x00cmd", success=False)
submit("--cmd", "true", "--vram-gb", "1", success=False)
for bad in (script.replace('env = "base"', 'env = "base,other"'), script.replace('"rw"', '"other"'), script.replace('target = "out"', 'target = ".taskq/other"'),
            script.replace("memory_gb = 16", "memory_gb = -1"), script.replace("gpu = true", "gpu = false"),
            script.replace("vram_gb = 8", "hours = 42"), script.replace('env = "base"', 'env = ["a", "b"]')):
    submit(create(data / "bad" / "one", bad), success=False)
fixture.ok("bad mounted configurations refused", True)

from unittest import TestCase  # noqa: E402
from unittest.mock import patch  # noqa: E402
import envs  # noqa: E402
import mounted  # noqa: E402
import ws_files  # noqa: E402

raises = TestCase().assertRaisesRegex
external = data / "external"
external.mkdir()
(external / "item").write_text("preserved")
(external / "link").symlink_to("item")
(external / "empty").mkdir()
local = create(data / "trial" / "local", '[[step]]\ncommand="echo {data} {repo}"')
(local / "first").mkdir()
mounts = [dict(source=str(external), target="first", mode="rw"), dict(source="first", target="second", mode="rw")]
for order in [mounts, mounts[::-1]]:
    doc = dict(mounts=order, step=[dict(command="echo {data} {repo}")])
    step = pipeline.freeze(str(local), pipeline.load(str(local), str(data), doc), {})["steps"][0]
    assert "echo {data} {repo}" in spec.shell_lines(spec.sendable(step), str(data))
    ex = mounted.export(step, str(data))
    mounted.check_copy(ex, step["params"]["mounted"]["mounts"])
    for field in ("files", "dirs", "rw_links"):
        with raises(ValueError, "incomplete writable mount"):
            mounted.check_copy(dict(ex, **{field: []}), step["params"]["mounted"]["mounts"])
    item = step["out"] + "/first/item"
    assert {r: f for r, _, _, f, _, _ in ex["files"]}[item] == str(external / "item")
    assert {r: [n, mt, digest] for r, n, mt, _, digest, _ in ex["files"]}[item] == ex["writable"]["first"][0]["item"]
assert (external / "item").read_text() == "preserved"
fixture.ok("mount order cannot erase a private copy, staging rejects omissions and braces remain literal", True)

shadow = create(data / "trial" / "shadow", script)
(shadow / "out").write_text("mine")
invalid = create(data / "trial" / "invalid", script.replace('env = "base"', 'env = "broken.yml"'))
(invalid / "broken.yml").write_text("broken: [")
with patch.object(envs, "pin_workspace") as pin:
    for flags in [(), ("-n",)]:
        assert "shadow" in submit(shadow, *flags, success=False)
        assert "broken.yml" in submit(invalid, *flags, success=False)
    pin.assert_not_called()
assert pipeline.parse(["--env=x.yml"]).env == [os.path.abspath("x.yml")]
fixture.ok("preview and commit reject collisions and bad environment files before locking", True)

marker = local / ws.done_rel(1)
marker.parent.mkdir(parents=True)
marker.symlink_to(external / "item")
for bad_marker in ["link", "dir"]:
    if bad_marker == "dir":
        marker.unlink()
        marker.mkdir()
    with raises(OSError, ".*"):
        ws_files.complete(str(local), ws.done_rel(1))
    with raises(OSError, ".*"):
        ws.done_steps(str(local), 1)
fixture.ok("a symlink or directory cannot stand in for a published completion marker", True)

changed = dict(plan, steps=[dict(s, plan_id="different") for s in plan["steps"]])
child = ws.saved(str(two))
with patch.object(ws, "saved", side_effect=lambda p: changed if p == str(one) else child):
    assert "changed prerequisite" in ws.Facts(tasks, set()).waits(key)["detail"]
with raises(ws.WsError, "cycle"):
    pipeline.freeze_batch({"A": dict(after={"B": 0}), "C": dict(after={"A": 0})}, lambda p: dict(needs={"C": "old"}))
fixture.ok("equal length does not imply the same prerequisite, cycles through saved plans are rejected", True)

def run_step(command):
    sp = spec.sendable(dict(step, cmd=command))
    return subprocess.run(["bash", str(Path(__file__).with_name("run_task.sh")), "--stdin"], env=dict(os.environ, TASK_JOBTAG="fixture"),
                          input=json.dumps(sp), text=True, capture_output=True)


copy = data / step["out"]
done = copy / step["done"][0]
assert run_step("true").returncode == 5 and not copy.exists()
with raises(ValueError, "missing workspace copy"):
    mounted.inventory(str(data), step["out"], ["first", "second"])
copy.parent.mkdir(parents=True, exist_ok=True)
copy.symlink_to(external)
assert run_step("touch unexpected").returncode == 5 and not (external / "unexpected").exists()
copy.unlink()
assert (external / "item").read_text() == "preserved"
fixture.ok("a missing or linked staged copy cannot become an empty successful publication", True)

# Already staged copies may be picked up by a new worker after the bundle switches.
copy.mkdir()
assert run_step("mv .taskq old-reservation").returncode == 5 and not done.exists()
fixture.ok("the worker cannot publish to a copy that lost its pending marker", True)
legacy = 'bash -c "$(printf %s dHJ1ZQ== | base64 -d)" && mkdir -p .taskq/done && : > .taskq/done/1.part && mv -f .taskq/done/1.part .taskq/done/1'
for command, rc in [("false", 1), ("mkdir -p .taskq/done && touch .taskq/done/1; exit 8", 1), ("echo '{data} {repo}' > literal", 0), (legacy, 0)]:
    run = run_step(command)
    assert run.returncode == rc and done.is_file() == (rc == 0), (run.returncode, run.stdout, run.stderr)
    if not rc:
        assert not done.is_symlink() and spec.is_done(step, str(data))
        done.unlink()
assert (copy / "literal").read_text() == "{data} {repo}\n"
fixture.ok("the worker runs literal commands and previously staged copies, only marking successful exits", True)


def marker(cmd, launch=""):
    run = subprocess.run(["python3", str(Path(__file__).with_name("spec.py")), cmd, "--stdin"], text=True, capture_output=True,
                         input=json.dumps(spec.sendable(step)), env=dict(os.environ, TASKQ_LAUNCH_ID=launch))
    return run.returncode, run.stdout.strip()


(rc1, first), (rc2, second) = marker("begin"), marker("begin")
assert rc1 == rc2 == 0 and first and second and first != second, (first, second)
assert marker("complete", first)[0] == P.EXIT["done_unreadable"] and not done.exists()
assert marker("failed", first)[0] == P.EXIT["done_unreadable"]
assert marker("complete", second)[0] == P.EXIT["done_yes"] and done.is_file()
done.unlink()
fixture.ok("an older launch of the same step can neither complete nor fail the newer launch's reservation", True)
rc, launch = marker("begin")
pending = Path(str(done) + P.TMP)
pending.chmod(0o600)
os.link(pending, str(pending) + ".extra")
assert marker("complete", launch)[0] == P.EXIT["done_unreadable"] and not done.exists()
os.unlink(str(pending) + ".extra")
pending.chmod(0o644)
assert rc == 0 and marker("complete", launch)[0] == P.EXIT["done_yes"] and done.is_file(), launch
done.unlink()
fixture.ok("permission and link changes to the reservation during the run do not block its own completion", True)

pending.write_text("f"*32)
with inject.object(os, "geteuid", return_value=os.geteuid()+1), raises(OSError, "invalid completion"):
    ws_files.reservation(pending)
read = os.read
def replacing(fd, n):
    data = read(fd, n)
    pending.unlink()
    pending.write_bytes(data)
    return data
with inject.object(os, "read", replacing), raises(OSError, "invalid completion"):
    ws_files.reservation(pending)
pending.write_text("")
assert marker("begin")[0] == P.EXIT["done_unreadable"] and pending.read_bytes() == b""
pending.unlink()
fixture.ok("wrong owner, replacement and an empty reservation block publication and reuse", True)

# A dependency orders the whole mount, including aliases through ancestor paths.
source = data / "overlap"
def writer(name, mode="rw", suffix="", after=()):
    p = data / "owners" / name
    p.mkdir(parents=True)
    doc = dict(mounts=[dict(source=str(source) + suffix, target="x", mode=mode)],
               step=[dict(command="true")], after=list(after))
    return str(p), pipeline.load(str(p), str(data), doc)


a, first = writer("a")
b, second = writer("b", "ro", "/child")
c, third = writer("c", "rw", "/other")
for pair in ({a: first, b: second}, {c: third, a: first}):
    with raises(ws.WsError, "overlapping writable"):
        pipeline.freeze_batch(pair, lambda _: None)
second["after"] = {a: 0}
third["after"] = {b: 0}
ordered = pipeline.freeze_batch({a: first, c: third, b: second}, lambda _: None)
check = [dict(s, state="claimed" if p == a else "free", spec=s)
         for p in (a, c) for s in ordered[p]["steps"]]
with patch.object(ws, "saved", side_effect=ordered.get), patch.object(ws, "left", return_value=None):
    assert ws.Facts(check, set()).waits(check[1]["key"])["code"] == "mount"
fixture.ok("direct and transitive dependencies order writers, occupied sources block dispatch", True)

first = create(data / "transaction" / "one", script.replace("../../outputs/one", str(source)))
other = create(data / "transaction" / "two", script.replace("../../outputs/one", str(source / "child")))
submit(first)
for flags in [("-n",), ()]:
    assert "overlapping writable" in submit(other, *flags, success=False)
assert not ws.saved(str(other))
fixture.ok("separate submissions check unfinished pipelines before preview and insertion", True)

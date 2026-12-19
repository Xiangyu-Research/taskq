"""Mounted submission against an isolated Hub. No test touches a real queue."""
import json
import os
from pathlib import Path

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
    rc, out, err = fixture.capture(ws.submit, list(map(str, args)))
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
assert "0/2" in ws.wait_reasons([key], tasks, set())[key]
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
large = dict(step, cmd=ws.step_cmd(long_cmd, 1))
assert ws.commands_of(spec.from_sent(json.dumps(spec.sendable(large)))["cmd"]) == [long_cmd]
old = dict(step, env=["base"], place=["local"], params=dict(step["params"], cmd=step["cmd"], env=["base"],
           key=step["key"], out=step["out"], done=step["done"], device="gpu", out_gb=P.OUT_GB, place=["local"]))
assert spec.from_sent(old) == old and "place" not in spec.sendable(old)
assert spec.from_sent(spec.sendable(old)) == spec.sendable(old)
queued = ws.with_size(old, 10**9)
assert queued["params"]["out_gb"] == queued["out_gb"] > old["params"]["out_gb"] == P.OUT_GB
assert spec.from_sent(queued) == queued
fixture.ok("sparse steps and existing pinned placements round-trip without rewriting the frozen plan", True)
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
assert ws.saved(row["params"]["ws"])["needs"] == {str(two): 1}
assert pipeline.pin_options(["--mount", "file:input:ro"], ["--mount"])[1] == os.path.abspath("file") + ":input:ro"
fixture.ok("directory-free command queues only metadata, accepts submitted IDs and pins relative mount paths", True)
submit("--cmd", "true", "--env", "base,other", success=False)
submit("--cmd", "bad\x00cmd", success=False)
submit("--cmd", "true", "--vram-gb", "1", success=False)
for bad in (script.replace('env = "base"', 'env = "base,other"'), script.replace('"rw"', '"other"'), script.replace('target = "out"', 'target = ".taskq/other"'),
            script.replace("memory_gb = 16", "memory_gb = -1"), script.replace("gpu = true", "gpu = false"),
            script.replace("vram_gb = 8", "hours = 42"), script.replace('env = "base"', 'env = ["a", "b"]')):
    submit(create(data / "bad" / "one", bad), success=False)
fixture.ok("bad mounted configurations refused", True)

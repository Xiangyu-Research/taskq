#!/usr/bin/env python3
"""Read submitted definitions without reloading plugins, defaults or queue tasks of the same name."""
import json
import sys
from unittest.mock import patch

from testdata import fixture  # noqa: E402
fixture.use()

import db as D  # noqa: E402
import experiments as E  # noqa: E402
import frozen  # noqa: E402
import qstore  # noqa: E402
import schema  # noqa: E402
import spec  # noqa: E402
import ws  # noqa: E402

ok = fixture.ok
store = qstore.DbStore()
db = store.conn()
submitted = dict(cmd="a long command", inputs=["first", "second"], step=1, vars=dict(flag=1), log="*.log",
                 res=dict(gpus=1, wait_gpu=1, cpus=3), device="gpu")
params = dict(submitted, metrics=dict(score=["m", "s"]), device="cpu")
s = dict(key="f/a", recipe="custom", exp="a", params=params, cmd=params["cmd"], step=None, inputs=list(params["inputs"]),
         vars=dict(flag=True), log=None, res=dict(params["res"]), device="cpu", names=dict(x=1), out="a", done=["ok"])
task = dict(key=s["key"], recipe=s["recipe"], exp=s["exp"], order=9, nice=10, params=submitted, spec=s, added=15)
store.write_tasks([task])
raw = db.execute("SELECT spec FROM task").fetchone()[0]
copied, values = json.loads(raw)
ok("task identity and repeated command live only on the row, supplemental and overridden params are frozen",
   not {"key", "exp", "recipe", "cmd", "inputs"} & values.keys() and "inputs" in copied and "cmd" in copied
   and values["params"] == dict(metrics=params["metrics"], device="cpu"))
with patch.object(spec, "resolve", side_effect=AssertionError("reloaded recipe")), patch.dict(schema.RECIPE_FIELDS, {}, clear=True):
    got = store.read_tasks(keys=[s["key"]])[0][0]
want = dict(task, spec=dict(s, res=dict(cpus=3)))
ok("explicit null, nested bool, defaults and original GPU parameters survive independently of schema",
   got == want and got["spec"]["vars"]["flag"] is True and got["params"]["vars"]["flag"] == 1
   and s["res"] == submitted["res"])
store.write_tasks([got])
ok("repeated writes are stable", db.execute("SELECT spec FROM task").fetchone()[0] == raw)
with store.status_reads() as rows:
    rows[0]["nice"] = 500
with patch.object(frozen, "unpack_task", side_effect=AssertionError("unchanged row decoded twice")), store.status_reads() as rows:
    ok("status reuses unchanged definitions with fresh task rows", rows == [want])
db.execute("BEGIN")
store.put_tasks([dict(task, spec=dict(s, out="new"))])
with store.status_reads() as rows:
    ok("a new definition is immediately visible", rows[0]["spec"]["out"] == "new")
db.rollback()
with store.status_reads() as rows:
    ok("a rolled-back update never poisons the snapshot", rows == [want])
got["spec"]["inputs"].clear()
ok("mutable fields do not alias frozen or submitted params", got["spec"]["params"]["inputs"] == got["params"]["inputs"] == ["first", "second"])
for unusual in ({"key": "f/a"}, dict(want["spec"], key="another"), dict(want["spec"], params={"new": 1})):
    encoded = frozen.task_json(dict(task, spec=unusual))
    ok("partial and unmatched definitions stay self-contained", json.loads(encoded) == unusual and frozen.unpack_task(task, json.loads(encoded)) == unusual)

source = dict(scope="source", rule=s["recipe"], id=s["key"], exp="a", inputs=[], outputs=["a"], spec=want["spec"])
step = dict(s, key="next", step="run", recipe="command", exp=None, res={}, out="n", fetch=dict(also=["more"]))
node = dict(scope="each", rule="run", id="next", exp="a", inputs=step["inputs"], outputs=["n", "more"],
            deps=["f/a"], step=dict(rerun=True), spec=step)
plan = dict(nodes={"f/a": source, "next": node}, external=["f/a"])
legacy = dict(node, spec=dict(step, archive=True))
E.register_plan(db, dict(nodes={"next": legacy}, external=[]))
ok("a legacy flag cannot mask an execution change", not E._same_work(legacy, dict(node, spec=dict(step, cmd="different"))))
original = json.loads(json.dumps(plan))
E.register_plan(db, plan)
D.get_meta(db, E.PLAN)["nodes"].clear()
ok("a mutable reader cannot change cached definitions", D.get_meta(db, E.PLAN, readonly=True) == original)
db.execute("BEGIN")
D.set_meta(db, E.PLAN, dict(nodes={}, external=[]))
assert not D.get_meta(db, E.PLAN, readonly=True)["nodes"]
db.rollback()
ok("a rollback invalidates a read-only plan", D.get_meta(db, E.PLAN, readonly=True) == original)
stored = json.loads(db.execute("SELECT v FROM meta WHERE k=?", (E.PLAN,)).fetchone()[0])
ok("derived node shares graph fields, source keeps distinct graph inputs",
   not {"id", "inputs", "outputs", "rule"} & stored["nodes"]["next"].keys() and stored["nodes"]["f/a"]["inputs"] == [])
store.write_tasks([dict(task, spec=dict(s, out="new"))])
with patch.dict(sys.modules, spec=None):
    E.register_plan(db, plan)
    ok("registering the same plan is idempotent even after a same-name queue edit", D.get_meta(db, E.PLAN) == original == plan)
store.write_tasks([])
ok("graph definitions survive removal from the queue", D.get_meta(db, E.PLAN) == original)
custom = dict(nodes={"next": dict(node, inputs=[], outputs=["other"], rule="other"), "partial": dict(spec={})})
ok("overrides and partial nodes are retained", frozen.unpack_plan(frozen.pack_plan(custom)) == custom)
E.register_plan(db, dict(nodes={"next": dict(node, step=dict(rerun=True, nice=5))}, external=[]))
ok("a new priority for a registered step is taken over", D.get_meta(db, E.PLAN)["nodes"]["next"]["step"] == dict(rerun=True, nice=5))
before = D.get_meta(db, E.PLAN)
try:
    E.register_plan(db, dict(nodes={"next": dict(node, spec=dict(step, cmd="another command"))}, external=[]))
except spec.SpecError:
    ok("a registered step cannot change what it runs", D.get_meta(db, E.PLAN) == before)
else:
    raise AssertionError("a changed command was accepted")
summary = dict(scope="global", rule="sum", id="sum", exp="", inputs=["n"], outputs=["s"], deps=["next"], step=dict(nice=1),
               spec=dict(step, key="sum", out="s", inputs=["n"], params=dict(params, inputs=["n"])))
E.register_plan(db, dict(nodes={"sum": summary}, external=[]))
inputs = ["n", "m"]
expanded = dict(summary, inputs=inputs, deps=["next", "later"],
                spec=dict(summary["spec"], inputs=inputs, params=dict(params, inputs=inputs)))
E.register_plan(db, dict(nodes={"sum": expanded}, external=[]), dry=True)
ok("a preview leaves summary inputs unchanged", D.get_meta(db, E.PLAN)["nodes"]["sum"] == summary)
E.register_plan(db, dict(nodes={"sum": expanded}, external=[]))
ok("a cross-experiment step follows the experiments submitted after it", D.get_meta(db, E.PLAN)["nodes"]["sum"] == expanded)
for change in (dict(spec=dict(expanded["spec"], cmd="another command")), dict(outputs=["elsewhere"]), dict(deps=["later"])):
    try:
        E.register_plan(db, dict(nodes={"sum": dict(expanded, **change)}, external=[]))
    except spec.SpecError:
        ok("a summary cannot change its work or drop a required dependency", D.get_meta(db, E.PLAN)["nodes"]["sum"] == expanded)
    else:
        raise AssertionError(f"accepted a conflicting summary: {change}")
legacy = D.get_meta(db, E.PLAN)
legacy["nodes"].update({k: dict(node, id=k, outputs=[o], deps=[]) for k, o in (("wide", "w"), ("narrow", "w/sub"))})
wide = legacy["nodes"]["wide"]
legacy["nodes"]["wide"] = dict(wide, spec=dict(wide["spec"], archive=False))
D.set_meta(db, E.PLAN, legacy)
E.register_plan(db, dict(nodes={"wide": wide, "fresh": dict(node, id="fresh", outputs=["z"], deps=[])}, external=[]))
ok("retiring a legacy field does not reactivate an old overlap", "fresh" in D.get_meta(db, E.PLAN)["nodes"])
try:
    E.register_plan(db, dict(nodes={"inside": dict(node, id="inside", outputs=["w/sub/x"], deps=[])}, external=[]))
except spec.SpecError:
    ok("a submission inside a registered output is refused", "inside" not in D.get_meta(db, E.PLAN)["nodes"])
else:
    raise AssertionError("an output inside a registered one was accepted")
pipeline = dict(needs={"/another": 1}, steps=[dict(want["spec"], plan_id="saved")])
key = ws.plan_key("/example")
db.execute("INSERT INTO meta VALUES(?, ?)", (key, json.dumps(pipeline)))
ok("an existing workspace plan reads unchanged", ws.saved("/example", db) == pipeline)
D.set_meta(db, key, pipeline)
ok("compact workspace preserves step order, version, explicit null and prerequisites", ws.saved("/example", db) == pipeline and
   "a long command" in db.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()[0])
fixture.finish()

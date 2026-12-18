#!/usr/bin/env python3
"""Read submitted definitions without reloading plugins, defaults or queue tasks of the same name."""
import json
from unittest.mock import patch

from testdata import fixture  # noqa: E402
fixture.use()

import db as D  # noqa: E402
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
with patch.object(spec, "resolve", side_effect=AssertionError("reloaded recipe")), patch.dict(schema.SPEC_FIELDS, {}, clear=True):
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

pipeline = dict(needs={"/another": 1}, steps=[dict(want["spec"], plan_id="saved")])
key = ws.plan_key("/example")
db.execute("INSERT INTO meta VALUES(?, ?)", (key, json.dumps(pipeline)))
ok("an existing workspace plan reads unchanged", ws.saved("/example", db) == pipeline)
D.set_meta(db, key, pipeline)
ok("compact workspace preserves step order, version, explicit null and prerequisites", ws.saved("/example", db) == pipeline and
   "a long command" in db.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()[0])
fixture.finish()

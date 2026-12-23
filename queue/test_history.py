"""Progress history: corrupt and old rows, the batched latest-row lookup, and readers that must survive both."""
import json
import os
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime
from io import StringIO

from testdata import fixture

db_mod = fixture.use_hub()
sys.path.insert(0, os.path.join(fixture.CORE, "monitor"))
import events  # noqa: E402
import hubapi  # noqa: E402
import summary  # noqa: E402
import task_detail  # noqa: E402
import taskq as Q  # noqa: E402
import workload  # noqa: E402

ok = fixture.ok
db = Q.ST().conn()
at = time.time() - 100
added = at - 50 + 1e-7


def put(key, t, state, data, site="s", add=added):
    db.execute("INSERT INTO progress(key,added,t,state,site,data) VALUES(?,?,?,?,?,?)", (key, add, t, state, site, data))
    db.commit()


put("h/a", at, "claimed", '{"word":"running"}')
put("h/a", at + 1, "claimed", "{")
put("h/a", at + 2, "claimed", "[1]")
put("h/a", at + 3, "claimed", '"text"')
put("h/a", at + 4, "failed", '{"word":"failed"}')
put("h/a", at + 5, "failed", "{")
put("h/a", at + 6, "failed", '{"word":"failed"}')
put("h/old", at, "claimed", "null")
put("h/old", at + 1, "claimed", '{"progress":0.5}')
put("h/num", at, "claimed", '{"word":5}')

runs, _ = events.runs(db, 0)
mine = [r for r in runs if r["key"] == "h/a"]
ok("corrupt and wrong-type rows neither break nor split a run", len(mine) == 1 and mine[0]["failed"] and mine[0]["end"] == at + 4, mine)
_, failed = events.outcomes(db, 0)
ok("one failure is counted once around a corrupt row", [f["key"] for f in failed].count("h/a") == 1, failed)
rows = {(r["key"], r["t"]): r for r in events.progress_rows(db)}
ok("taskq progress keeps every row and shows corrupt data as none", rows["h/a", at + 1]["data"] is None
   and rows["h/old", at]["data"] == {} and rows["h/old", at + 1]["data"] == {"progress": 0.5}, rows["h/a", at + 1])
ok("an old row without a word and a non-text word read as no word",
   events.latest_rows(db, [("h/old", added), ("h/num", added)]) == [("claimed", None, "s", None), ("claimed", None, "s", None)])
ok("the detail timeline skips corrupt rows", [c["word"] for c in task_detail.progress(db, "h/a", added)] == ["failed", "running"])
ok("ended-task times skip corrupt rows", hubapi.task_times(db, {"h/a": dict(added=added, word="failed")})["h/a"][0] == at + 4)
q = dict(tasks=[dict(key="h/a", added=added, state="claimed", assigned="s", since=at)])
try:
    summary.with_history(summary.observations(q), datetime.now())
    survived = True
except Exception as e:  # noqa: BLE001
    survived = e
ok("the summary survives a corrupt history row", survived is True, survived)

tasks = [dict(key="h/a", added=added, state="failed", site="s", data=dict(word="failed")),
         dict(key="h/none", added=None, state="free", data=None),
         dict(key="h/new", added=at, state="free", data=dict(word="ready"))]
ok("the first snapshot writes only changed or new submissions", events.snapshot(db, tasks, t=at + 10) == 2)
ok("a snapshot of a generator writes its new submissions", events.snapshot(db, (dict(key=f"h/g{i}", added=at, state="free", data=None) for i in range(2)), t=at + 10) == 2)
odd = [dict(key="h/odd", added=at, state="claimed", data=dict(word=5))]
events.snapshot(db, odd, t=at + 10)
ok("a non-text word is not rewritten on every pass", events.snapshot(db, odd, t=at + 11) == 0)
selects = []
db.set_trace_callback(lambda sql: selects.append(sql) if sql.lstrip().upper().startswith(("SELECT", "WITH")) else None)
try:
    ok("an unchanged snapshot writes nothing", events.snapshot(db, tasks, t=at + 11) == 0)
finally:
    db.set_trace_callback(None)
ok("an unchanged snapshot reads in one statement per batch", len(selects) == 1, selects)
ok("NULL and exact REAL entry times select their own rows",
   events.latest_rows(db, [("h/none", None), ("h/a", added), ("h/a", added + 1e-6)])
   == [("free", None, None, None), ("failed", None, "s", "failed"), None])
big = [dict(key=f"h/b{i}", added=at, state="free", data=dict(word="ready")) for i in range(700)]
events.snapshot(db, big, t=at + 12)
selects.clear()
db.set_trace_callback(lambda sql: selects.append(sql) if sql.lstrip().upper().startswith(("SELECT", "WITH")) else None)
try:
    unchanged = events.snapshot(db, big, t=at + 13)
finally:
    db.set_trace_callback(None)
ok("700 unchanged tasks: three statements, no writes", unchanged == 0 and len(selects) == 3, len(selects))
fresh = summary.with_history(summary.observations(dict(tasks=[dict(key="h/empty", added=at, state="free")])), datetime.now())
ok("starting with no history reads as none", events.runs(db, 0) != None and fresh is not None  # noqa: E711
   and hubapi.task_times(db, {"h/empty": dict(added=at, word="done")}).get("h/empty", (None,))[0] is None)
for i, (state, word) in enumerate((("claimed", "running"), ("claimed", None), ("claimed", "running"), ("claimed", "bogus"),
                                   ("claimed", "running"), ("done", "done"))):
    put("h/gap", at + i, state, json.dumps({"word": word} if word else {"epochs": 1}))
gap = [r for r in events.runs(db, 0)[0] if r["key"] == "h/gap"]
ok("a sample without a valid word makes no transition: one run, not two", len(gap) == 1 and gap[0]["start"] == at
   and gap[0]["end"] == at + 5 and gap[0]["done"], gap)
ok("the detail timeline uses the same rule", [c["word"] for c in task_detail.progress(db, "h/gap", added)] == ["done", "running"],
   task_detail.progress(db, "h/gap", added))
put("h/gap", at + 6, "done", '{"word": []}')
put("h/gap", at + 7, "done", '{"word": "done", "family": ["bad"], "gpu_share": "x"}')
try:
    with redirect_stdout(StringIO()):
        rc = events.cmd_progress(["--key", "h/gap"])
except TypeError as e:
    rc = e
ok("taskq progress shows a non-text word as none", rc == 0, rc)
put("h/old2", at, "done", '{"epochs": 1}', add=at)
ok("an ended time comes from the word, never guessed from the state",
   hubapi.task_times(db, {"h/old2": dict(added=at, word="done")}).get("h/old2", (None,))[0] is None)
for i, word in enumerate(("ready", "running", "done")):
    put("h/fam", at + i, "claimed" if i < 2 else "done", json.dumps(dict(word=word, family=["bad"], gpu_share="x")), add=at)
for i, word in enumerate(("ready", "running", "done")):
    put("h/fam2", at + i, "claimed" if i < 2 else "done",
        json.dumps(dict(word=word, family=["gpu", "1", "a", ["e"], ""], gpu_share=0.5)), add=at)
runs, moves = events.runs(db, 0)
fam = {r["key"]: r for r in runs if r["key"] in ("h/fam", "h/fam2")}
ok("an invalid family or gpu share only drops those statistics",
   "family" not in fam["h/fam"] and "gpu_share" not in fam["h/fam"] and fam["h/fam2"]["gpu_share"] == 0.5, fam)
try:
    workload.timings({}, [], runs)
    summary.finish({}, runs, datetime.now(), [], moves)
    workload.cumulative(db, datetime.now())
    survived = True
except (ValueError, TypeError) as e:
    survived = e
ok("timings, the summary and cumulative use survive them", survived is True, survived)
ok("no path guessing of old groups is left", not hasattr(workload, "legacy_group"))
fixture.finish()

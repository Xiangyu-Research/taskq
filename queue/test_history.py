"""Progress history: corrupt and old rows, the batched latest-row lookup, and readers that must survive both."""
import json
import os
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime
from io import StringIO
from unittest.mock import patch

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
ok("an old row without a word and a non-text word are not samples", events.latest_rows(db, [("h/old", added), ("h/num", added)]) == [None, None])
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
fixture.submitted(db, ("h/a", added), ("h/none", None), ("h/new", at), ("h/g0", at), ("h/g1", at), ("h/odd", at),
                   *((f"h/b{i}", at) for i in range(700)))
ok("the first snapshot writes only changed or new samples", events.snapshot(db, tasks, t=at + 10) == 1)
ok("a snapshot of a generator writes its new submissions",
   events.snapshot(db, (dict(key=f"h/g{i}", added=at, state="free", data=dict(word="ready")) for i in range(2)), t=at + 10) == 2)
odd = [dict(key="h/odd", added=at, state="claimed", data=dict(word=5))]
ok("a non-text word is never written", events.snapshot(db, odd, t=at + 10) == 0 and events.snapshot(db, odd, t=at + 11) == 0)
selects = []
db.set_trace_callback(lambda sql: selects.append(sql) if sql.lstrip().upper().startswith(("SELECT", "WITH")) else None)
try:
    ok("an unchanged snapshot writes nothing", events.snapshot(db, tasks, t=at + 11) == 0)
finally:
    db.set_trace_callback(None)
ok("an unchanged snapshot reads in two statements per batch: the current submissions and their latest samples", len(selects) == 2,
   selects)
ok("exact REAL entry times select their own rows; no entry time selects none",
   events.latest_rows(db, [("h/none", None), ("h/a", added), ("h/a", added + 1e-6)])
   == [None, (at + 6, "failed", None, "s", "failed"), None])
big = [dict(key=f"h/b{i}", added=at, state="free", data=dict(word="ready")) for i in range(700)]
events.snapshot(db, big, t=at + 12)
selects.clear()
db.set_trace_callback(lambda sql: selects.append(sql) if sql.lstrip().upper().startswith(("SELECT", "WITH")) else None)
try:
    unchanged = events.snapshot(db, big, t=at + 13)
finally:
    db.set_trace_callback(None)
ok("700 unchanged tasks: five statements, no writes", unchanged == 0 and len(selects) == 5, len(selects))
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
    summary.finish({}, runs, datetime.now(), [], moves, capacity={})
    workload.cumulative(db, datetime.now())
    survived = True
except (ValueError, TypeError) as e:
    survived = e
ok("timings, the summary and cumulative use survive them", survived is True, survived)
ok("no path guessing of old groups is left", not hasattr(workload, "legacy_group"))

t9 = at + 1000
for i, (state, word) in enumerate((("claimed", "running"), ("done", "bogus"), ("claimed", "running"), ("done", "done"))):
    put("h/probe", t9 + i, state, json.dumps(dict(word=word)), add=t9)
done, _ = events.outcomes(db, t9)
ok("a done state with an unknown word between two runs is no completion: one finish, at the last row",
   [d["t"] - t9 for d in done if d["key"] == "h/probe"] == [3.0], done)
ok("and the run interval is unchanged", [(r["start"] - t9, r["end"] - t9) for r in events.runs(db, t9)[0] if r["key"] == "h/probe"]
   == [(0.0, 3.0)])
put("h/first", t9, "done", json.dumps(dict(word="done")), add=t9)
put("h/first", t9 + 1, None, json.dumps(dict(word="done")), add=t9)
ok("a submission first seen done, then seen out of the queue, has no completion",
   not [d for d in events.outcomes(db, 0)[0] if d["key"] == "h/first"])
for i, add in enumerate((None, 0, -1, float("inf"))):
    put(f"h/badadd{i}", t9, "claimed", json.dumps(dict(word="running")), add=add)
    put(f"h/badadd{i}", t9 + 1, "done", json.dumps(dict(word="done")), add=add)
put("", t9, "claimed", json.dumps(dict(word="running")), add=t9)
put("", t9 + 1, "done", json.dumps(dict(word="done")), add=t9)
bad = {r["key"] for r in events.runs(db, 0)[0]} | {d["key"] for d in events.outcomes(db, 0)[0]}
ok("a row with no, a non-positive or an infinite entry time, or an empty key, is in no statistic",
   not {k for k in bad if k.startswith("h/badadd") or k == ""}, bad)
put("h/late", t9, "claimed", json.dumps(dict(word="running")), add=t9)
put("h/late", t9 + 5, "done", json.dumps(dict(word="done")), add=t9)
fixture.submitted(db, ("h/late", t9))
ok("an observation older than the latest sample never reverts a completion",
   events.snapshot(db, [dict(key="h/late", added=t9, state="claimed", data=dict(word="running"))], t=t9 + 3) == 0
   and events.latest_rows(db, [("h/late", t9)])[0][4] == "done")
fixture.submitted(db, ("h/re", t9 + 1))
ok("an observation of an earlier submission of the name is not written",
   events.snapshot(db, [dict(key="h/re", added=t9, state="claimed", data=dict(word="running"))], t=t9 + 10) == 0)
ok("nor one of a name no longer in the queue",
   events.snapshot(db, [dict(key="h/gone", added=t9, state="claimed", data=dict(word="running"))], t=t9 + 10) == 0)
fixture.submitted(db, ("h/w", t9))
ok("no entry time, an unknown word, a non-object or no data are never written", events.snapshot(db, [
    dict(key="h/w", added=None, state="claimed", data=dict(word="running")),
    dict(key="h/w", added=t9, state="claimed", data=dict(word="bogus")),
    dict(key="h/w", added=t9, state="claimed", data=["running"]),
    dict(key="h/w", added=t9, state="claimed", data=None)], t=t9 + 10) == 0)
t8 = at + 2000
put("h/span", t8, "claimed", json.dumps(dict(word="sending")), add=t8)
put("h/span", t8 + 5, "claimed", json.dumps(dict(word="running")), add=t8)
put("h/span", t8 + 9, "done", json.dumps(dict(word="done")), add=t8)
put("h/long", t8, "claimed", json.dumps(dict(word="running")), add=t8)
put("h/long", t8 + 1, "claimed", "{", add=t8)
put("h/long", t8 + 9, "done", json.dumps(dict(word="done")), add=t8)
runs, moves = events.runs(db, t8 + 3)
ok("a transfer that began before the window is measured from its start",
   [(m[2], m[3]) for m in moves if m[0] == "h/span"] == [("sending", 5.0)], moves)
span = [r for r in runs if r["key"] in ("h/span", "h/long")]
ok("a run that began before the window is cut at the window start; one that began inside it is whole",
   sorted((r["key"], r["start"] - t8, r["end"] - t8, r["cut"]) for r in span) == [("h/long", 3.0, 9.0, True), ("h/span", 5.0, 9.0, False)],
   span)
before = workload.cumulative(db, datetime.now())[0]["hour"][-1][2]
t7 = at - 3000
for i, (state, word) in enumerate((("claimed", "running"), ("done", "done"), ("claimed", "running"), ("done", "done"))):
    put("h/twice", t7 + 10 * i, state, json.dumps(dict(word=word, gpu_share=1.0)), add=t7)
after = workload.cumulative(db, datetime.now())[0]["hour"][-1][2]
ok("a submission finishing twice is credited once, at its first finish", after - before == 10, (before, after))
with db_mod.tx(db):
    events.close(db, [(dict(key="same", added=at), Q.proto.CANCELLED)], t=at)
with patch.object(events.time, "time", return_value=at):
    fresh = events.admission_time(db, "same")
fixture.submitted(db, ("same", fresh), ("peer", at))
rows = [dict(key=k, added=a, data=dict(word=Q.proto.S_DONE)) for k, a in (("same", fresh), ("peer", at))]
assert events.snapshot(db, rows, t=at) == 2
history = db.execute("SELECT added,t FROM progress WHERE key='same' ORDER BY t").fetchall()
ok("same tick requeue keeps the close, new sample and rest of batch in order",
   len(history) == 2 and history[0] == (at, at) and history[1][0] == fresh != at and history[1][1] > at)
fixture.finish()

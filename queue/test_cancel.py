#!/usr/bin/env python3
"""Tests for cancelled: only a successful taskq rm on the Hub records one cancellation of the removed unfinished submission, in the
removal transaction. Covers immediate removal, stop then rm, completion during the stop, rm after failure or completion, a partly
removed batch, revoked intents, late reports, rollback, repeated rm, resubmission, executor-only cleanup and refusals, and what CLI,
wait, the Hub documents and the statistics read back.
    python3 queue/test_cancel.py
"""
import contextlib
import io
import json
import os
import sqlite3
import sys
import time
import types
from datetime import datetime
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

fixture.use()
os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=fixture.tmpdir())
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
import db as D  # noqa: E402

D.connect(create=True)
import events  # noqa: E402
import intents as I  # noqa: E402
import proto  # noqa: E402
import taskq  # noqa: E402
import wait as W  # noqa: E402


class NoRemote(types.ModuleType):
    def __getattr__(self, name):
        raise AttributeError(name)


sys.modules["relay_remote"] = NoRemote("relay_remote")
from testdata import sample  # noqa: E402

ok = fixture.ok
db = D.connect(create=True)


def tq(*a):
    rc, out, err = fixture.lease(a, "fixture") if a[0] in ("take", "release") else taskq.run(a)
    return rc, out + err


def rm(*keys):
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        return I.main(["rm", *keys])


def run():
    with contextlib.redirect_stdout(io.StringIO()):
        return I.run()


def added(k):
    return taskq.find_task(k)["added"]


def rows(k):
    return db.execute(f"SELECT t, added, state, progress, site, data FROM progress WHERE key=? AND {events.WORD}=?",
                      (k, proto.CANCELLED)).fetchall()


def queued(k):
    return taskq.find_task(k) is not None


def intent(k):
    rs = I.rows(everything=True, key=k, kind="rm")
    return rs[-1]["state"] if rs else None


FINISHED = set()
_facts = taskq.facts


def facts(tasks, *a, **kw):
    out = _facts(tasks, *a, **kw)
    for k in FINISHED & set(out):
        out[k] = dict(out[k], done=True)
    return out


taskq.facts = facts


def finish(k):
    FINISHED.add(k)


def enqueue(k):
    sample.enqueue(k)
    return added(k)


# immediate rm, before any sample
k = "c/now"
a0 = enqueue(k)
ok("rm of an unclaimed task: removed and cancelled once, before any sample", rm(k) == 0 and not queued(k) and len(rows(k)) == 1)
t, a, state, progress, site, data = rows(k)[0]
ok("the cancellation keeps the real key, the original entry time and the removal time, and claims no state, progress or site",
   proto.same_stamp(a, a0) and t >= a0 and state is None and progress is None and site is None
   and json.loads(data) == dict(word=proto.CANCELLED, why=proto.CLOSE_WHY[proto.CANCELLED], closed=True))
ok("repeated rm: not in queue, still one cancellation", rm(k) == taskq.GONE and len(rows(k)) == 1)
ok("a direct repeat (restart replay) writes nothing", events.close(db, [(dict(key=k, added=a0), proto.CANCELLED)]) == 0 and len(rows(k)) == 1)
late = dict(key=k, added=a0, state=proto.S_CLAIMED, progress=0.5, site="site-res", data=dict(word="running"))
ok("a late report of the cancelled submission is not written after it", events.snapshot(db, [late]) == 0 and len(rows(k)) == 1)

with contextlib.redirect_stdout(io.StringIO()) as out:
    events.main(["progress", "--key", k])
ok("taskq progress shows the cancellation", "(cancelled)" in out.getvalue(), out.getvalue())
with contextlib.redirect_stdout(io.StringIO()) as out:
    events.main(["progress", "--key", k, "--json"])
listed = json.loads(out.getvalue())["rows"]
ok("taskq progress --json gives the submission and its word", [(r["key"], r["data"]["word"]) for r in listed] == [(k, "cancelled")]
   and proto.same_stamp(listed[0]["added"], a0))

import hubapi as HA  # noqa: E402
import show  # noqa: E402
page = HA.task(datetime.now(), k)
ok("the Hub task document of a cancelled key: not queued, cancelled, with its submission and removal time",
   page["task"] is None and page["why"]["word"] == "cancelled" and page["why"]["main"] == "cancelled" and not page["why"]["queued"]
   and proto.same_stamp(page["why"]["added"], a0) and page["why"]["ended"] == t, page["why"])
history = HA.history(datetime.now())
ok("the history document lists the cancellation", [c["key"] for c in history["cancelled"]] == [k]
   and set(history["cancelled"][0]) == set(proto.API_CANCELLED))
with contextlib.redirect_stderr(io.StringIO()) as err:
    rc = show.main([k])
ok("taskq show of a cancelled key says so and still exits gone", rc == taskq.GONE and "ended cancelled" in err.getvalue(), err.getvalue())
try:
    HA.task(datetime.now(), "c/never")
    never = None
except HA.Refused as e:
    never = e.kind
ok("a key never queued is not found", never == "not_found")

# stop then rm
k = "c/stopped"
enqueue(k)
tq("stop", "--why", "manual", k)
ok("rm of a stopped, unclaimed task cancels it", rm(k) == 0 and not queued(k) and len(rows(k)) == 1)

# rm of a task in use: cancelled only when the intent removes it
k = "c/held"
enqueue(k)
tq("take", "--worker", "site-res", k)
ok("rm of a task in use: only an intent, no cancellation yet", rm(k) == 0 and queued(k) and intent(k) == I.ACTIVE and not rows(k))
run()
ok("a pass while it is still claimed records nothing", queued(k) and not rows(k))
tq("release", "--worker", "site-res", k)
run()
ok("after the release the intent removes it and cancels it once", not queued(k) and intent(k) == "done" and len(rows(k)) == 1)

# completion during the stop: cleanup, not cancelled
k = "c/finished"
enqueue(k)
tq("take", "--worker", "site-res", k)
rm(k)
finish(k)
events.snapshot(db, [dict(key=k, added=added(k), state=proto.S_DONE, progress=1.0, site="site-res", data=dict(word="done"))])
tq("release", "--worker", "site-res", k)
run()
ok("a task that finished during the stop is removed as cleanup without a cancellation", not queued(k) and intent(k) == "done"
   and not rows(k))
page = HA.task(datetime.now(), k)
ok("... and a done submission removed from the queue reads as done, not cancelled", page["why"]["word"] == "done"
   and not page["why"]["queued"])

# rm after done
k = "c/done"
enqueue(k)
finish(k)
ok("rm of a done task: removed, no cancellation", rm(k) == 0 and not queued(k) and not rows(k))

# rm after failure
k = "c/failed"
enqueue(k)
rc, reply = tq("next", "--worker", "site-res", "--envs", "base")
assert not rc and json.loads(reply)["key"] == k
assert not fixture.lease(["release", "--worker", "site-res", k, "--failed", "exit code 1"], json.loads(reply)["token"])[0]
ok("rm of a failed task cancels the submission", rm(k) == 0 and not queued(k) and len(rows(k)) == 1)

# a batch with one free and one in use
free, held = "c/batch-free", "c/batch-held"
enqueue(free)
enqueue(held)
tq("take", "--worker", "site-res", held)
ok("a batch rm cancels only what it removed", rm(free, held) == 0 and len(rows(free)) == 1 and not rows(held) and queued(held))

# revoked intents
I.main(["intents", "--drop", str(I.rows(key=held, kind="rm")[-1]["id"])])
tq("release", "--worker", "site-res", held)
run()
ok("a dropped rm intent never cancels", queued(held) and not rows(held))
k = "c/resumed"
enqueue(k)
tq("take", "--worker", "site-res", k)
rm(k)
tq("resume", k)
run()
ok("rm resumed before the release: dropped, no cancellation", queued(k) and intent(k) == "dropped" and not rows(k))
tq("release", "--worker", "site-res", k)

# dry run and refusals
k = "c/dry"
enqueue(k)
ok("rm -n records nothing", rm(k, "-n") == 0 and queued(k) and not rows(k))
with patch.object(taskq, "state", return_value=("busy", "part log updated")):
    ok("a refused rm (an active writer) records nothing", rm(k) == taskq.REFUSED and queued(k) and not rows(k))

# rollback when the history write fails
with patch.object(events, "close", side_effect=sqlite3.OperationalError("disk I/O error")):
    ok("a failed history write rolls back the removal", rm(k) == taskq.REFUSED and queued(k) and not rows(k))
k2 = "c/rollback-held"
enqueue(k2)
tq("take", "--worker", "site-res", k2)
rm(k2)
tq("release", "--worker", "site-res", k2)
with patch.object(events, "close", side_effect=sqlite3.OperationalError("disk I/O error")):
    run()
ok("... also on the intent's removal: task and active intent kept", queued(k2) and intent(k2) == I.ACTIVE and not rows(k2))
run()
ok("the next pass completes it", not queued(k2) and intent(k2) == "done" and len(rows(k2)) == 1)

# executor-only and other removals
k3 = "c/cleanup"
enqueue(k3)
with contextlib.redirect_stdout(io.StringIO()):
    ok("a removal without the user rm semantics records nothing", taskq.remove_keys([k3]) == 0 and not queued(k3) and not rows(k3))

# a timestamp collision moves the cancellation, never replaces a row
k4 = "c/collide"
a4 = enqueue(k4)
with D.tx(db):
    db.execute("INSERT INTO progress(t,key,added,state,progress,site,data) VALUES(?,?,?,?,?,?,?)",
               (a4 + 5, k4, a4, proto.S_FREE, None, None, json.dumps(dict(word="pending"))))
with D.tx(db):
    events.close(db, [(dict(key=k4, added=a4), proto.CANCELLED)], t=a4 + 5)
ok("a cancellation at an existing sample's time is moved just after it", len(rows(k4)) == 1 and rows(k4)[0][0] > a4 + 5
   and db.execute("SELECT COUNT(*) FROM progress WHERE key=?", (k4,)).fetchone()[0] == 2)

# resubmission: wait follows the submission it saw, a new one does not inherit the cancellation
k = "c/again"
first = enqueue(k)
ok("wait sees the current submission", W.snapshot({k})[0][k] == ["pending", first])
rm(k)
second = enqueue(k)
ok("wait following the cancelled submission reports cancelled, not the new one",
   W.snapshot({k}, {k: first})[0][k] == [proto.CANCELLED, first])
ok("without a followed submission wait reads the current one", W.snapshot({k})[0][k] == ["pending", second])
ok("a followed submission removed without a cancellation is gone, never guessed from history",
   W.snapshot({"c/done"}, {"c/done": 1.0})[0]["c/done"] == [None, 1.0])
ok("cancelled settles a wait; waiting for done or failed it ends as another word",
   W.verdict("settled", proto.CANCELLED) == "reached" and W.verdict("done", proto.CANCELLED) == "other"
   and W.verdict("failed", proto.CANCELLED) == "other")
page = HA.task(datetime.now(), k)
ok("the new submission's page is the queued one", page["why"]["queued"] and page["task"]["word"] == "pending")
ok("the new submission has no cancellation of its own", not events.ended(db, [(k, second)])
   and events.ended(db, [(k, first)]) == {(k, first): proto.CANCELLED})

with patch.object(W, "poll", side_effect=[({k: ["pending", first]}, []), ({k: [proto.CANCELLED, first]}, [])]), \
        contextlib.redirect_stdout(io.StringIO()) as out:
    rc = W.main([k, "--until", "done", "--every", "0.01"])
ok("taskq wait --until done on a cancelled submission exits with the other code", rc == proto.WAIT_EXIT["other"]
   and "cancelled" in out.getvalue(), out.getvalue())

# statistics
k = "c/ran"
a5 = enqueue(k)
with D.tx(db):
    db.execute("INSERT INTO progress(t,key,added,state,progress,site,data) VALUES(?,?,?,?,?,?,?)",
               (a5 + 10, k, a5, proto.S_CLAIMED, 0.2, "site-res", json.dumps(dict(word="running", gpu_share=1.0))))
with D.tx(db):
    events.close(db, [(dict(key=k, added=a5), proto.CANCELLED)], t=a5 + 3600)
done, failed = events.outcomes(db, 0)
ok("cancellations are neither completions nor failures", not any(x["key"].startswith("c/") for x in done + failed))
intervals, _ = events.runs(db, 0)
run5 = next(r for r in intervals if r["key"] == k)
ok("a cancelled run ends at its last observation, not at the removal, and is not done or failed",
   run5["end"] == a5 + 10 and not run5["done"] and not run5["failed"])
# done and removed before its completion was sampled
def ends(k):
    return db.execute(f"SELECT t, added, state, data FROM progress WHERE key=? AND {events.WORD} IN (?,?) ORDER BY t",
                      (k, *proto.ENDED)).fetchall()


def observe(k, t, word, progress=None):
    return events.snapshot(db, [dict(key=k, added=added(k), state=proto.S_CLAIMED if word == "running" else proto.S_FREE,
                                      progress=progress, site="site-res", data=dict(word=word))], t=t)


k = "c/clock"
with patch.object(time, "time", return_value=time.time() - 2):
    first = enqueue(k)
    assert rm(k) == 0
    second = enqueue(k)
    assert second != first and rm(k) == 0
    assert events.last_submission(db, k)["added"] == second
ok("same-time resubmissions keep separate endings", len(rows(k)) == 2)

k = "c/reused"
old = enqueue(k)
rm(k)
new = enqueue(k)
finish(k)
ok("a reused key finished and removed before any sample", rm(k) == 0 and not queued(k))
last = events.last_submission(db, k)
ok("its history ends done, by its own entry time, as no completion", last["added"] == new and last["word"] == "done"
   and [(a, st) for _, a, st, _ in ends(k)] == [(old, None), (new, None)], (last, ends(k)))
page = HA.task(datetime.now(), k)
ok("the Hub page shows the new submission done, never the older one cancelled", page["why"]["word"] == "done"
   and page["why"]["added"] == new, page["why"])
ok("wait following it reports done", W.snapshot({k}, {k: new})[0][k] == ["done", new])
ok("repeated rm writes nothing", rm(k) == taskq.GONE and len(ends(k)) == 2)
done, _ = events.outcomes(db, 0)
ok("the end written at removal is no completion (the removal time is not when it finished)", not any(x["key"] == k for x in done))

k = "c/pending-done"
start = enqueue(k)
observe(k, start, "pending")
finish(k)
rm(k)
ok("a finished task with a pending sample ends done, not pending", events.last_submission(db, k)["word"] == "done"
   and W.snapshot({k}, {k: start})[0][k] == ["done", start])

k = "c/sampled-done"
start = enqueue(k)
observe(k, start + 1, "running", 0.5)
observe(k, start + 2, "done", 1.0)
finish(k)
rm(k)
ok("an existing done sample is reused: nothing more written", len(ends(k)) == 1 and ends(k)[0][2] is not None)

for finished in (False, True):
    k = f"c/reopened-{finished}"
    start = enqueue(k)
    observe(k, start, "done")
    observe(k, start + 1, "pending")
    ok("an earlier done is superseded by a later observation", not events.ended(db, [(k, start)]))
    if finished:
        finish(k)
    assert rm(k) == 0
    word = "done" if finished else "cancelled"
    last = events.last_submission(db, k)
    page = HA.task(datetime.now(), k)["why"]
    ok(f"the reopened submission ends {word} exactly once",
       last["word"] == page["word"] == word and W.snapshot({k}, {k: start})[0][k] == [word, start]
       and len(ends(k)) == 2 and len(rows(k)) == int(not finished)
       and events.close(db, [(dict(key=k, added=start), word)]) == 0)
    if finished:
        ok("an unsampled completion has no known completion time", page["ended"] is None)

k = "c/nowrite"
enqueue(k)
finish(k)
with patch.object(events, "close", side_effect=sqlite3.OperationalError("disk I/O error")):
    rc = rm(k)
ok("a failed end write keeps a finished task queued", rc == taskq.REFUSED and queued(k) and not ends(k))

k = "c/unknown"
start = enqueue(k)
ok("a submission with no recorded end", taskq.remove_keys([k]) == 0 and not ends(k))
last = events.last_submission(db, k)
ok("is removed with no end recorded, never an older one's", last == dict(added=start, t=None, word=None), last)
ok("and the page says so", HA.task(datetime.now(), k)["why"]["word"] == "unknown")

k = "c/before"
enqueue(k)
rm(k)
ok("a key cancelled before the wait started is gone, with how it ended", W.snapshot({k})[0][k] == [None, None, proto.CANCELLED])
with patch.object(W, "poll", return_value=({k: [None, None, proto.CANCELLED]}, [])), \
        contextlib.redirect_stdout(io.StringIO()) as out:
    rc = W.main([k, "--every", "0.01"])
ok("... and wait says it ended before the wait", rc == proto.WAIT_EXIT["gone"] and "before this wait" in out.getvalue(),
   out.getvalue())

k = "c/interval"
start = enqueue(k)
for i in (0, 10, 40):
    observe(k, start + i, "running", i / 100)
with patch.object(events.time, "time", return_value=start + 70):
    rm(k)
spans = [[(r["start"] - start, r["end"] - start) for r in events.runs(db, start + w)[0] if r["key"] == k] for w in (0, 50)]
ok("a removed run ends at its last running observation; a window after it holds no run", spans == [[(0, 40)], []], spans)

for i in range(54):
    enqueue(f"c/many/{i:02d}")
rm(*[f"c/many/{i:02d}" for i in range(54)])
k = "c/renamed"
enqueue(k)
rm(k)
enqueue(k)
total = db.execute(f"SELECT COUNT(*) FROM progress WHERE {events.SAMPLE} AND {events.WORD}=?", (proto.CANCELLED,)).fetchone()[0]
history = HA.history(datetime.now())
counts = history["cancelled_counts"]
ok("the history counts every cancellation of each period, not only the listed ones",
   total > 54 and counts["day"] == total and counts["hour"] == total and len(history["cancelled"]) == proto.HISTORY_CANCELLED,
   (total, counts, len(history["cancelled"])))
rows = {c["key"]: c for c in history["cancelled"]}
ok("a cancellation followed by a new submission of the same name is not the key's latest; others are",
   rows[k]["latest"] is False and rows["c/many/53"]["latest"] is True, rows.get(k))

import workload  # noqa: E402
series, _ = workload.cumulative(db, datetime.now())
ok("cancellations add no completed task and no GPU hours", series["day"][-1][1:] == [0, 0], series["day"][-1])
fixture.finish()

#!/usr/bin/env python3
"""Tests for hubapi.py (taskq hub get) with the fixture config; no machine contacted.
  1. the document table: every document has a maker, index lists them;
  2. summary and tasks from a fake hub queue, relay record and problems: the fields of proto's tables, times in seconds, words by name;
  3. the command on a temp hub database: one line of JSON, task = taskq show, ops = the actions run; refusals print an error
     object and exit 2 / 4.
    python3 monitor/test_hubapi.py
"""
import contextlib
import io
import json
import os
import sys
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
Q = os.path.join(os.path.dirname(HERE), "queue")
sys.path.insert(0, os.path.join(Q, "testdata"))
import fixture  # noqa: E402

fixture.use()
os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=fixture.tmpdir())
sys.path.insert(0, Q)
sys.path.insert(0, HERE)
import db as D  # noqa: E402

D.connect(create=True)
import hubapi as HA  # noqa: E402
import proto as P  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
import show as W  # noqa: E402

NOW = datetime(2026, 10, 16, 12, 0)
fails = 0


def ok(what, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


def ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def train(epochs, total=1000, last=NOW, per_10=600):
    tl = [[ts(last - timedelta(seconds=per_10 * i)), epochs - 10 * i] for i in range(10, -1, -1)]
    return dict(state="claimed", worker="w", runs=[dict(start=tl[0][0], end=ts(last), epochs_done=epochs, total=total, tl=tl)],
                final=False, resumable=True, ran=True, debug={}, since=(last - timedelta(hours=3)).timestamp())


def hub(*a):
    raw, err = io.BytesIO(), io.StringIO()
    out = io.TextIOWrapper(raw, encoding="ascii", errors="strict")  # the document goes out as UTF-8 whatever the locale
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = HA.main(list(a))
    out.flush()
    return rc, raw.getvalue().decode(), err.getvalue()


# ---- 1 ----
ok("every document in proto.API_DOCS has a maker and the other way round", set(HA.DOCS) == set(P.API_DOCS))
ix = HA.get("index")
ok("index: the fields of API_INDEX, one API_DOC per document with the parameters it needs",
   tuple(ix) == P.API_INDEX and [tuple(d) for d in ix["documents"]] == [P.API_DOC] * len(P.API_DOCS)
   and {d["name"]: d["needs"] for d in ix["documents"]}["task"] == ["key"], ix)
ok("index: one API_ACTION per action with the parameters it needs and takes and the scope it needs",
   [tuple(a) for a in ix["actions"]] == [P.API_ACTION] * len(P.API_ACTIONS) and [a["name"] for a in ix["actions"]] == list(P.API_ACTIONS)
   and {a["name"]: (a["needs"], a["scope"]) for a in ix["actions"]}["nice"] == (["keys", "nice"], "operate") and json.loads(json.dumps(ix)) == ix)
ok("no name is both a document and an action; every action parameter is described", not set(P.API_DOCS) & set(P.API_ACTIONS)
   and all(k in P.API_ARGS for needs, takes, _, _ in P.API_ACTIONS.values() for k in needs + takes)
   and all(scope in P.API_SCOPES for _, _, scope, _ in P.API_ACTIONS.values()))
ok("every error kind taskq hub get can print has an exit code and an HTTP status", set(HA.CODES) <= set(P.API_ERRORS)
   and HA.CODES == dict(bad_request=2, not_allowed=2, not_found=4))
ok("epoch: datetime, seconds and the core's time text become whole seconds; nothing readable becomes null",
   HA.epoch(NOW) == int(NOW.timestamp()) and HA.epoch(12.7) == 12 and HA.epoch(ts(NOW)) == int(NOW.timestamp())
   and HA.epoch("2026-10-16 12:00") == int(NOW.timestamp()) and HA.epoch(None) is None and HA.epoch("soon") is None)

# ---- 2 ----
keys = [t["key"] for t in S.all_tasks()]
RUN, LATE, WAIT, HELD, FAIL, FREE, DONE = keys[:7]


def q(key, state, assigned=None, nice=0, note=""):
    return dict(key=key, state=state, assigned=assigned, nice=nice, note=note, worker=None, host=None)


queue = dict(enabled=True, tasks=[q(DONE, "done"), q(RUN, "claimed", "site-pueue", 5, "assigned to site-pueue"), q(LATE, "claimed", "site-slurm"),
                                  q(WAIT, "claimed", "site-pueue"), q(HELD, "claimed", "site-slurm"), q(FAIL, "failed"), q(FREE, "free", nice=9),
                                  q("_smoke/site-pueue/x", "claimed", "site-pueue")])
since = (NOW - timedelta(hours=3)).timestamp()
relay = {"site-pueue": dict(time=NOW.timestamp() - 600, label="pueue", tasks={RUN: train(500), WAIT: dict(state="free", runs=[])}, squeue=None, held={}),
         "site-slurm": dict(time=NOW.timestamp() - 600, label="Slurm", tasks={LATE: train(500, last=NOW - timedelta(hours=10))},
                            squeue=[["1", "a", "RUNNING", "1:00", "q", "n1"], ["2", "b", "PENDING", "0:00", "q", "(Priority)"]],
                            bundle="b2", held={HELD: dict(why="bundle-incompatible", bundle="b1", since=since)}),
         "site-slurm2": dict(time=NOW.timestamp() - 5 * 3600, label="Slurm2", tasks={}, squeue=[], held={})}
probs = [dict(id="site:x", msg="m", plain="something broke", level="normal", kind="site", first="2026-10-16 09:00:00", active=True, notified=None,
              cause="c"),
         dict(id="site:y", msg="m", plain="the same again", level="normal", kind="site", first="2026-10-16 09:30:00", active=True, notified=None,
              cause="c")]
d = dict(queue=queue, relay=relay, problems=probs, checked="2026-10-16 11:35:00",
         notices=dict(board=dict(text="look at the board", since="2026-10-15 08:00:00", at=None)),
         changes=[dict(t=0, key=DONE, state="done")], failed=[dict(t=0, key=FAIL, site=None)], stored={keys[20]})
s = HA.summary(NOW, d)
ok("summary: exactly the fields of API_SUMMARY, and plain JSON (no time objects left)", tuple(s) == P.API_SUMMARY and json.loads(json.dumps(s)) == s)
ok("summary: version, when it was made and the last health round in seconds, the hub, every machine's label, the window",
   s["version"] == P.API_VERSION and s["now"] == int(NOW.timestamp()) and s["checked"] == HA.epoch("2026-10-16 11:35:00")
   and s["hub"] == "hub" and s["labels"]["site-slurm"] == "Slurm" and s["window"] == P.SUMMARY_WINDOW and s["queue_ok"] is True, s)
ok("summary: the words in display order, each with its text", s["words"] == [list(x) for x in P.TASK_WORDS.items()])
A = {a["id"]: a for a in s["attention"]}
ok("attention: a problem with since in seconds and the ids sharing its cause, an overdue task, an executor without news",
   [tuple(a) for a in s["attention"]] == [P.API_ATTENTION] * len(A) and A["site:x"]["since"] == HA.epoch("2026-10-16 09:00:00")
   and A["site:x"]["more"] == ["site:y"] and "site:y" not in A and f"overdue:{LATE}" in A and A[f"overdue:{LATE}"]["since"] is None
   and "stale:site-slurm2" in A, s["attention"])
ok("notices: name, text and since", s["notices"] == [dict(name="board", text="look at the board", since=HA.epoch("2026-10-15 08:00:00"))])
M = {m["name"]: m for m in s["machines"]}
pu, sl = M["site-pueue"], M["site-slurm"]
ok("machines: every executor with the fields of API_MACHINE", all(tuple(m) == P.API_MACHINE for m in s["machines"]) and "site-slurm2" in M)
ok("a machine's counts are by word name and leave out zeros", pu["count"] == dict(running=1, waiting=1) and sl["count"] == dict(overdue=1, held=1), (pu, sl))
ok("resident workers: slots, none later; a scheduler: jobs running and queued, no slots; when relay last read it",
   pu["slots"] == 3 and pu["later"] == 0 and pu["windows"] is None and pu["jobs"] is None and sl["slots"] is None
   and sl["jobs"] == dict(running=1, queued=1) and pu["read"] == int(NOW.timestamp()) - 600 and pu["stale"] is False, (pu, sl))
ok("a machine not read for long is stale; one never read has no read time and is stale too",
   M["site-slurm2"]["read"] == int(NOW.timestamp()) - 5 * 3600 and M["site-slurm2"]["stale"] is True
   and [(m["read"], m["stale"]) for m in HA.summary(NOW, dict(d, relay={}))["machines"]] == [(None, True)] * len(M))
ok("held by the send gate: the task, why in words and since", [tuple(h) for h in sl["held"]] == [P.API_HELD]
   and sl["held"][0]["key"] == HELD and "older bundle b1" in sl["held"][0]["why"] and sl["held"][0]["since"] == int(since), sl["held"])
r = pu["running"][0]
ok("a running task: the fields of API_TASK, word by name, progress, times in seconds, its nice, rank and note from the hub queue",
   tuple(r) == P.API_TASK and r["key"] == RUN and r["word"] == "running" and r["where"] == "site-pueue" and r["frac"] == 0.5
   and r["eta"] > s["now"] and r["since"] == int(since) and r["last"] == s["now"] and (r["epochs"], r["total"]) == (500, 1000)
   and (r["nice"], r["rank"], r["note"]) == (5, 1, "assigned to site-pueue"), r)
ok("overdue tasks are listed with the running ones of their machine", [t["word"] for t in sl["running"]] == ["overdue"])
ok("soon: running tasks expected within the window", [t["key"] for t in s["soon"]] == [RUN] and tuple(s["soon"][0]) == P.API_TASK)
st = s["steps"]
ok("steps: most tasks first, counts by word name without zeros that add up to the total",
   [tuple(x) for x in st] == [P.API_STEP] * len(st) and [x["total"] for x in st] == sorted((x["total"] for x in st), reverse=True)
   and all(sum(x["count"].values()) == x["total"] and 0 not in x["count"].values() and set(x["count"]) <= set(P.TASK_WORDS) for x in st), st)
ok("done and failed in the window", (s["done"], s["failed"]) == (1, 1))
ok("an unreadable hub queue: queue_ok false, the documents are still made",
   HA.summary(NOW, dict(d, queue=None))["queue_ok"] is False and HA.tasks(NOW, dict(d, queue=None))["queue_ok"] is False)

t = HA.tasks(NOW, d)
T = {x["key"]: x for x in t["tasks"]}
ok("tasks: the fields of API_TASKS, plain JSON, every task of the experiment table once, smoke tasks left out",
   tuple(t) == P.API_TASKS and json.loads(json.dumps(t)) == t and [x["key"] for x in t["tasks"]] == keys and t["queue_ok"] is True
   and all(tuple(x) == P.API_TASK for x in t["tasks"]))
ok("tasks: words by name", [T[k]["word"] for k in (RUN, LATE, WAIT, HELD, FAIL, FREE, DONE, keys[20], keys[21])]
   == ["running", "overdue", "waiting", "held", "failed", "not_sent", "done", "done", "not_queued"], [T[k]["word"] for k in keys[:8]])
ok("rank counts the unfinished tasks of the hub queue in its order; a task not in the queue has no nice, rank or note",
   [T[k]["rank"] for k in (DONE, RUN, LATE, FREE)] == [None, 1, 2, 6] and T[FREE]["nice"] == 9 and T[FREE]["note"] is None
   and (T[keys[21]]["nice"], T[keys[21]]["rank"], T[keys[21]]["note"]) == (None, None, None), [T[k]["rank"] for k in keys[:7]])
ok("tasks: the experiment each task belongs to", all(x["exp"] for x in t["tasks"]), t["tasks"][0])

# ---- 3 ----
taskq.run(["add", "--nice", "50", "--exp", "arch_m"])
K = [x["key"] for x in taskq.read_tasks()]
rc, out, err = hub("tasks")
o = json.loads(out)
ok("taskq hub get tasks: exit 0 and one line of JSON", rc == 0 and out.count("\n") == 1 and tuple(o) == P.API_TASKS, (rc, err))
ok("the added tasks are not sent yet, at the nice they were added with", {x["key"]: (x["word"], x["nice"]) for x in o["tasks"]}[K[0]] == ("not_sent", 50))
rc, out, err = hub("summary")
ok("taskq hub get summary on a hub without a health round yet: checked is null", rc == 0 and json.loads(out)["checked"] is None, (rc, err))
rc, out, err = hub("task", f"key={K[0]}")
o = json.loads(out)
g = W.gather(K[0])
ok("taskq hub get task key=<key>: the task row, the object of taskq show --json and the page taskq show prints",
   rc == 0 and tuple(o) == P.API_TASK_PAGE and o["key"] == K[0] and o["task"]["word"] == "not_sent" and o["why"] == json.loads(json.dumps(g))
   and o["page"] == W.show(g), (rc, err))
reads, real_ls = [], taskq.local_status
taskq.local_status = lambda full=None: (reads.append(full), real_ls(full))[1]
try:
    rc1 = hub("task", f"key={K[0]}")[0]
    rc2 = hub("tasks")[0]
    rc3 = hub("summary")[0]
finally:
    taskq.local_status = real_ls
ok("the hub queue is read once per document, every field only for the task document's key",
   (rc1, rc2, rc3) == (0, 0, 0) and reads == [(K[0],), (), ()], reads)
ok("the task document carries the same legends as summary and tasks (hub, labels, words)",
   all(o[k] == json.loads(hub("tasks")[1])[k] for k in ("hub", "labels", "words")))
rc, out, err = hub("index")
ok("taskq hub get index", rc == 0 and tuple(json.loads(out)) == P.API_INDEX)
rc, out, err = hub("ops")
o = json.loads(out)
ok("taskq hub get ops before any action: none, since API_OPS_BACK ago", rc == 0 and tuple(o) == P.API_OPS and o["ops"] == []
   and o["now"] - o["since"] == P.API_OPS_BACK, (rc, out, err))
os.environ["TASKQ_BY"] = "device mac"
taskq.main(["set-nice", "--nice", "60", K[0], K[1]])
taskq.main(["set-nice", "--nice", "61", "-n", K[0]])
taskq.main(["stop", "--why", "a test", K[2]])
taskq.main(["set-nice", "--nice", "62", "nope/x/0"])
del os.environ["TASKQ_BY"]
taskq.main(["resume", K[2]])
taskq.main(["retry", "worker", "site-pueue/1"])
rc, out, err = hub("ops")
ops = json.loads(out)["ops"]
ok("ops: one row per action, newest first, the fields of API_OP; a dry run is not one",
   rc == 0 and [o["action"] for o in ops] == ["retry", "resume", "nice", "stop", "nice"] and all(tuple(o) == P.API_OP for o in ops), (rc, out, err))
ok("ops: who (TASKQ_BY, else this account at this machine), the arguments as given, the exit code, the keys it named",
   (ops[4]["by"], ops[4]["args"], ops[4]["rc"], ops[4]["keys"]) == ("device mac", ["--nice", "60", K[0], K[1]], 0, [K[0], K[1]])
   and (ops[3]["by"], ops[3]["keys"], ops[3]["args"]) == ("device mac", [K[2]], ["--why", "a test", K[2]])
   and (ops[2]["rc"], ops[2]["keys"]) == (P.EXIT["gone"], ["nope/x/0"]) and "@" in ops[1]["by"] and ops[1]["by"] != "device mac"
   and (ops[0]["keys"], ops[0]["args"]) == ([], ["worker", "site-pueue/1"]), ops)
ok("ops: the text the event log shows, naming who", ops[4]["text"] == "taskq nice --nice 60 by device mac"
   and ops[3]["text"] == "taskq stop --why 'a test' by device mac" and ops[2]["text"].endswith(f"(exit {P.EXIT['gone']})")
   and ops[0]["text"].startswith("taskq retry worker site-pueue/1 by "), [o["text"] for o in ops])
W2 = W.gather(K[2])
ok("taskq show shows an action on the task among its events", any("by device mac" in str(e) for e in json.loads(json.dumps(W2)).get("events") or []), W2.get("events"))
rc, out, err = hub("ops", f"since={int(datetime.now().timestamp()) + 60}")
ok("ops since a time: only those after it", rc == 0 and json.loads(out)["ops"] == [], out)


def refused(*a):
    rc, out, err = hub(*a)
    try:
        o = json.loads(out)
    except ValueError:
        return rc, None, out + err
    return rc, o["error"]["kind"] if tuple(o) == P.API_ERROR and o["version"] == P.API_VERSION and o["error"]["text"] else None, out + err


for what, args, want in (("no such document", ("nope",), (4, "not_found")),
                         ("no task under that key", ("task", "key=nope/x/0"), (4, "not_found")),
                         ("a parameter it needs is missing", ("task",), (2, "bad_request")),
                         ("a parameter it needs is empty", ("task", "key="), (2, "bad_request")),
                         ("a parameter it does not take", ("tasks", "key=x"), (2, "bad_request")),
                         ("a parameter given twice", ("task", f"key={K[0]}", f"key={K[1]}"), (2, "bad_request")),
                         ("an argument that is not parameter=value", ("task", K[0]), (2, "bad_request")),
                         ("a parameter name that is no name", ("task", f"--key={K[0]}"), (2, "bad_request")),
                         ("since that is not whole seconds", ("ops", "since=yesterday"), (2, "bad_request")),
                         ("an action: run, not read", ("nice",), (2, "not_allowed"))):
    rc, kind, text = refused(*args)
    ok(f"refused, {what}: exit {want[0]} and an error object of kind {want[1]}", (rc, kind) == want, text)
rc, out, err = hub("task", "key=模型/x/0")
ok("text that is not ASCII goes out as UTF-8 even when the locale cannot encode it", rc == 4 and "模型/x/0" in json.loads(out)["error"]["text"], (rc, out, err))
rc, out, err = hub()
ok("without a document: usage on stderr, exit 2", rc == 2 and not out and "usage: taskq hub get" in err and "summary" in err)
rc, out, err = hub("--help")
ok("--help lists every document", rc == 0 and all(n in out for n in P.API_DOCS))
_here = taskq.here
taskq.here = lambda: "site-pueue"
try:
    rc, out, err = hub("summary")
finally:
    taskq.here = _here
ok("not on the hub: nothing on stdout, says where it runs and how a signed-in machine sends it there, exit 2",
   rc == 2 and not out and "runs on the hub (" in err and "taskq login <url>" in err, err)

print("All passed" if not fails else f"{fails} failed")
sys.exit(1 if fails else 0)

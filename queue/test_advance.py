#!/usr/bin/env python3
"""Tests for advance.py: the testdata experiment table, the store is local (the hub entry), the data dir points to a temp
dir; store operations (done, probe, rm) really run site_ops.py.
  1. one finished source -> queue its first step; previous step done -> next; already queued -> not again; results still
     being fetched do not count as done;
  2. across experiments: paired/t3b waits for ens/t0; FINAL waits for all its upstream;
  3. rerun: an input newer than the done file -> delete the done file (on the store) and redo; upstream not done -> no redo;
  4. temp: every user finished -> delete temp files on the store, leave the rest; a downstream rerun -> do not delete; the store
     deletes files only (never a directory that still holds something, nothing reached through ..);
  5. advance off in [auto], an unreachable store, and a changed or broken table after submission;
  6. adding real steps and preserving run settings;
  7. invalid submissions and safe rerun of literal file names;
  8. one transaction for many independent steps;
  9. one transaction for both workspaces and experiments.
    python3 queue/test_advance.py
"""
import os
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
sys.path.insert(0, HERE)
import advance as A  # noqa: E402
import experiments as E  # noqa: E402
import taskq as TQ  # noqa: E402
import mtab as M  # noqa: E402
import cfg  # noqa: E402
import spec as S  # noqa: E402
import proto  # noqa: E402
from flow import compile as FC  # noqa: E402
from flow.model import SOURCE  # noqa: E402

ok = fixture.ok


DATA = fixture.tmpdir()
M.MACHINES[M.hub()]["data"] = DATA
HUB = M.hub()
fixture.store_bundle(os.path.join(os.environ["HOME"], "demo_root"))
db = TQ.ST().conn()
E.register_plan(db, E.compile_plan())
INST = E.registered_flow([]).instances


def touch(rel, text="", age=0):
    p = os.path.join(DATA, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        f.write(text)
    if age:
        t = time.time() - age
        os.utime(p, (t, t))
    return p


def finish(iid, age=0, inst=None):
    """Put the instance's result on the store (first alternative of each done item)."""
    i = (inst or INST)[iid]
    it = A.done_items(i)
    for d in it["done"]:
        touch(f"{it['out']}/{d[0] if isinstance(d, list) else d}", age=age)


def snap(queue=(), jobs=()):
    return {"taskq": {HUB: dict(tasks=list(queue))}, "jobs": {HUB: list(jobs)}}


def adds(todo):
    return sorted(t["id"] for t in todo if t["op"] == "add" and not t["queued"])


def src(exp, frag):
    return next(k for k, i in INST.items() if i.scope == SOURCE and i.exp == exp and i.spec["names"].get("frag") == frag)


t00 = src("t0", "0")

# ---- 1. steps within one task ----
todo, stuck = A.plan(snap())
ok("nothing finished: queue nothing", adds(todo) == [] and not stuck)
finish(t00)
todo, stuck = A.plan(snap())
ok("one source finished: queue only its first step (infer)", adds(todo) == ["infer/t0_f0"] and not stuck)
p = next(t for t in todo if t["id"] == "infer/t0_f0")
ok("parameters: recipe command key, step, cmd ({data} left), out, done, inputs, nice",
   p["params"]["key"] == "infer/t0_f0" and p["params"]["step"] == "infer" and "{data}/results/" in p["params"]["cmd"]
   and p["params"]["out"] == INST["infer/t0_f0"].outputs[0] and p["params"]["done"] == ["MANIFEST.json"]
   and p["nice"] == E.experiment("t0")["nice"] and p["params"]["verify"] == "toy_infer" and "--stage needs:infer" in p["params"]["inputs_cmd"])
todo, _ = A.plan(snap(queue=[dict(key=t00, state=proto.S_DONE, nice=77)]))
ok("downstream priority follows the source task", next(x["nice"] for x in todo if x["id"] == "infer/t0_f0") == 77)
todo, _ = A.plan(snap(queue=[dict(key="infer/t0_f0", state=proto.S_FREE)]))
ok("already in the queue: not queued again", adds(todo) == [])
finish("infer/t0_f0")
todo, _ = A.plan(snap())
ok("infer done -> eval (lprob needs eval's report, not queued yet)", adds(todo) == ["eval/t0_f0"])
fj = dict(id=7, name="relay_fetch:infer/t0_f0", step="relay_fetch", key="infer/t0_f0", to="site-res", label="fetch", state="running")
todo, _ = A.plan(snap(jobs=[fj]))
ok("infer results still being fetched into the store: not done, eval not queued, infer not queued again", adds(todo) == [])
todo, _ = A.plan(snap(jobs=[dict(fj, state="done", rc=0)]))
ok("fetch finished: queued as usual", adds(todo) == ["eval/t0_f0"])
fetch_task = dict(key="infer/t0_f0", state=proto.S_DONE, worker="site-res", assigned="site-res", since=10, claim_token="fixture-current")
fetch_job = dict(fj, started=11, ended=12, claim_token="fixture-current", state="failed")
for state in ("failed", "stopped", "lost", "running"):
    plan, _ = A.plan(snap(queue=[fetch_task], jobs=[dict(fetch_job, state=state)]))
    ok("a visible file is not confirmed while its own transfer is " + state,
       "infer/t0_f0" not in A.STORED and "eval/t0_f0" not in adds(plan))
plan, _ = A.plan(snap(queue=[fetch_task], jobs=[dict(fetch_job, claim_token="fixture-previous")]))
ok("a failure from another generation cannot hold a confirmed prerequisite",
   "infer/t0_f0" in A.STORED and "eval/t0_f0" in adds(plan))
plan, _ = A.plan(snap(queue=[fetch_task], jobs=[dict(fetch_job, started=13, state="done"), fetch_job]))
ok("a later exact success wins over older failure, independent of snapshot order",
   "infer/t0_f0" in A.STORED and "eval/t0_f0" in adds(plan))

finish("eval/t0_f0")
todo, _ = A.plan(snap())
ok("eval done -> lprob", adds(todo) == ["lprob/t0_f0"])

# ---- 2. experiment level, across experiments, FINAL ----
for f in "01234":
    for k in (src("t0", f), f"infer/t0_f{f}", f"eval/t0_f{f}", src("t3b", f), f"infer/t3b_f{f}", f"eval/t3b_f{f}"):
        finish(k)
todo, _ = A.plan(snap())
got = adds(todo)
ok("all five parts inferred -> ens; eval done -> oof; paired/t3b waits for ens/t0",
   {"ens/t0", "oof/t3b", "ens/t3b"} <= set(got) and "paired/t3b" not in got and "compare_all" not in got)
finish("oof/t3b")
got = adds(A.plan(snap())[0])
ok("oof/t3b done, ens/t0 not: paired/t3b not queued yet (cross-experiment input)", "paired/t3b" not in got)
finish("ens/t0")
got = adds(A.plan(snap())[0])
ok("ens/t0 done: paired/t3b queued", "paired/t3b" in got and "compare_all" not in got)

# ---- 3. rerun (FINAL compare_all) ----
ca = INST["compare_all"]
for k in A.Graph(FC.build()).ancestors("compare_all"):
    finish(k, age=7200)
finish("compare_all", age=3600)
todo, _ = A.plan(snap(queue=[dict(key="compare_all", state=proto.S_DONE)]))
ok("all compare_all inputs older than it: no redo", not [t for t in todo if t["id"] == "compare_all"])
touch(INST["paired/t3b"].outputs[0] + "/paired.csv")  # written now: newer than compare_all
todo, _ = A.plan(snap(queue=[dict(key="compare_all", state=proto.S_DONE)]))
rr = [t for t in todo if t["id"] == "compare_all"]
ok("input newer than the done file: delete the done file and redo (already in the queue, not added again)",
   [t["op"] for t in rr] == ["rerun", "add"] and rr[0]["files"] == [ca.outputs[0] + "/compare_all.rec.json"] and rr[1]["queued"])
todo, _ = A.plan(snap(queue=[dict(key="compare_all", state=proto.S_CLAIMED)]))
ok("running: no redo", not [t for t in todo if t["id"] == "compare_all"])
todo, _ = A.plan(snap(queue=[dict(key="compare_all", state=proto.S_DONE, worker="executor", claim_token="current")]))
ok("a done step still assigned to an executor cannot be destructively recomputed", not [t for t in todo if t["id"] == "compare_all"])
marker = os.path.join(DATA, ca.outputs[0], "compare_all.rec.json")
original_store = A.RM.store_op


def store_with_new_result(op, payload):
    if op == "rm_if":
        replacement = marker + ".new"
        with open(replacement, "w") as f:
            f.write("newly completed result")
        os.replace(replacement, marker)
    return original_store(op, payload)


calls, invalidated = [], set()
did, stuck = A.run(snap(queue=[dict(key="compare_all", state=proto.S_DONE)]),
                   tq=lambda steps: calls.extend(t["id"] for t in steps) or {}, store=store_with_new_result, invalidated=invalidated)
ok("a result published after the plan is never deleted or requeued by that stale observation",
   os.path.isfile(marker) and open(marker).read() == "newly completed result"
   and invalidated == {"compare_all"} and "compare_all" not in calls
   and "changed" in stuck.get(proto.alert_id("advance", "rerun", "compare_all"), ""))
finish("compare_all", age=3600)
calls, invalidated = [], set()
did, stuck = A.run(snap(queue=[dict(key="compare_all", state=proto.S_DONE)]), tq=lambda steps: calls.extend(t["id"] for t in steps) or {},
                   invalidated=invalidated)
ok("deleting a completion marker invalidates the queue observation even without requeueing", invalidated == {"compare_all"})
ok("run: delete the done file on the store, do not add compare_all to the queue",
   not os.path.exists(os.path.join(DATA, ca.outputs[0], "compare_all.rec.json")) and "compare_all" not in calls and not stuck)
finish("compare_all")
os.remove(os.path.join(DATA, INST["ens/t18"].outputs[0], "report/report.md"))
touch(INST["paired/t3b"].outputs[0] + "/paired.csv")
todo, _ = A.plan(snap(queue=[dict(key="compare_all", state=proto.S_DONE)]))
ok("an upstream is not done (ens/t18): no redo", not [t for t in todo if t["id"] == "compare_all" and t["op"] == "rerun"])
finish("ens/t18")
finish("compare_all")  # now redone (newer than its inputs)

# ---- 4. temp ----
inf = INST["infer/t0_f0"]
users = sorted(A.Graph(FC.build()).users["infer/t0_f0"])
ok("infer downstream: eval, lprob, ens", users == ["ens/t0", "eval/t0_f0", "lprob/t0_f0"])
prob = touch(inf.outputs[0] + "/G-A/a.prob", "x" * 1000)
keep = touch(inf.outputs[0] + "/G-A/a.pred")
ok("a downstream is not done (lprob): not deleted", not [t for t in A.plan(snap())[0] if t["op"] == "temp" and t["id"] == "infer/t0_f0"])
finish("lprob/t0_f0")
todo, _ = A.plan(snap())
tp = [t for t in todo if t["op"] == "temp" and t["id"] == "infer/t0_f0"]
real_store = A.RM.store_op


def unavailable(op, payload):
    if op == "probe":
        raise RuntimeError("store busy")
    return real_store(op, payload)


with patch.object(A.RM, "store_op", unavailable):
    deferred, _ = A.plan(snap())
    ok("unknown mtimes cannot authorize advancement, reruns or cleanup",
       "compare_all" not in A.STORED and not [t for t in deferred if t["op"] in ("temp", "rerun") or t["id"] == "compare_all"])
with patch.object(A.RM, "store_op", lambda op, payload: {} if op == "probe" else real_store(op, payload)):
    deferred, _ = A.plan(snap())
    ok("a partial store response also holds completion and cleanup", "compare_all" not in A.STORED
       and not [t for t in deferred if t["op"] == "temp" or t["id"] == "compare_all"])
ok("all downstream done: delete infer's temp files", tp and tp[0]["pats"] == [inf.outputs[0] + "/*/*.prob"])
from unittest.mock import patch
later = dict(fetch_task, key="lprob/t0_f0")
_pending = dict(keys={"site-res": {later["key"]: dict(claim_token="fixture-current", fetch_status="pending")}})
with patch.object(A.ST, "load_state", return_value=_pending):
    unsure = A.plan(snap(queue=[later]))[0]
ok("unconfirmed receipt still holds upstream temporary files even after job history disappears",
   later["key"] not in A.STORED and not any(t["id"] == "infer/t0_f0" and t["op"] == "temp" for t in unsure))
_pending["keys"]["site-res"][later["key"]]["fetch_status"] = "confirmed"
with patch.object(A.ST, "load_state", return_value=_pending):
    confirmed = A.plan(snap(queue=[later]))[0]
ok("recorded success releases upstream protection", any(t["id"] == "infer/t0_f0" and t["op"] == "temp" for t in confirmed))

calls = []
A.run(snap(), tq=lambda steps: calls.extend(t["id"] for t in steps) or {})
ok("run: delete *.prob on the store, leave other files (predictions, done)",
   not os.path.exists(prob) and os.path.exists(keep) and os.path.exists(os.path.join(DATA, inf.outputs[0], "MANIFEST.json")))
ok("temp files already gone: not planned again (taskq plan does not list it, the store is not asked to delete)",
   not [t for t in A.plan(snap())[0] if t["op"] == "temp" and t["id"] == "infer/t0_f0"])
# the store deletes files only: a directory that still holds files stays, dir/** empties one, .. is refused
out = inf.outputs[0]
tmp = [touch(out + "/scratch/a/x.tmp", "y" * 10), touch(out + "/scratch/b.tmp")]
there = lambda: [os.path.exists(p) for p in tmp + [keep, os.path.join(DATA, out, "MANIFEST.json")]]  # noqa: E731
r = A.RM.store_op("rm", dict(pats=[out + "/scratch", out, out + "/G-*", os.path.dirname(out)]))
ok("store rm: a pattern naming a directory (a temp dir, the output itself, its parent) deletes nothing and says how many were left",
   dict(r, bytes=0) == dict(n=0, bytes=0, dirs=4) and all(there()))
for bad in (out + "/..", out + "/scratch/../*", out + "/../../*/*"):
    try:
        A.RM.store_op("rm", dict(pats=[bad]))
        r = None
    except RuntimeError as e:
        r = str(e)
    ok(f"store rm: {bad.replace(out, '<out>')} is refused, nothing deleted", r and "bad path" in r and all(there()))
r = A.RM.store_op("rm", dict(pats=[out + "/scratch/**"]))
ok("store rm: dir/** deletes every file under the dir, and the dirs once they are empty; the rest stays",
   r["n"] == 2 and r["dirs"] == 0 and not os.path.exists(os.path.join(DATA, out, "scratch")) and there() == [False, False, True, True])
touch(inf.outputs[0] + "/G-A/b.prob")
did, stuck = A.run(snap(), tq=lambda steps: {}, store=lambda what, data: dict(n=0, bytes=0, dirs=2))
ok("run: temp patterns that only hit directories still holding files are reported (advance:temp), not passed over in silence",
   "2 matching directories" in stuck.get(proto.alert_id("advance", "temp", "infer/t0_f0"), ""))
A.run(snap(), tq=lambda steps: {})

# ---- 5. auto, errors ----
os.remove(os.path.join(DATA, INST["eval/t0_f1"].outputs[0], "report/report.md"))
cfg.settings()["auto"]["advance"] = False
calls = []
did, _ = A.run(snap(), tq=lambda steps: calls.extend(t["id"] for t in steps) or {})
ok("advance off in [auto]: add no tasks, only write what would be queued", not calls and "would queue eval/t0_f1" in did)
cfg.settings()["auto"]["advance"] = True
did, _ = A.run(snap(), dry=True, tq=lambda steps: calls.extend(t["id"] for t in steps) or {})
ok("dry: likewise adds nothing", not calls and "would queue eval/t0_f1" in did)
did, stuck = A.run(snap(), tq=lambda steps: {t["id"]: "lock timeout" for t in steps})
ok("adding to the queue fails: reported", any("eval/t0_f1" in v and "lock timeout" in v for v in stuck.values()))
import db as D  # noqa: E402
import events as EV  # noqa: E402
saved_db = os.environ["TASKQ_DB"]
os.environ["TASKQ_DB"] = os.path.join(fixture.tmpdir(), "taskq.db")
D.connect(create=True).close()
A.run(snap(), dry=True, tq=lambda steps: {})
_db = D.connect()
ok("dry run: the results-on-the-store set is not saved", EV.stored(_db) == set())
A.run(snap(), tq=lambda steps: {})
ok("run: saves the keys whose done files are on the store (taskq status shows unqueued ones as done), not the missing one",
   EV.stored(_db) == A.STORED and "eval/t0_f1" not in A.STORED and len(A.STORED) > 0)
_db.close()
os.environ["TASKQ_DB"] = saved_db
# A bad edit after submission cannot add work, change old steps or alter their cleanup rules.
fixture.read_tables(fixture.exp_tables(fixture.BAD_TABLES))
try:
    E.compile_plan()
    rejected = False
except S.SpecError as e:
    rejected = "invalid dependencies" in str(e)
touch(inf.outputs[0] + "/G-A/c.prob")
todo, stuck = A.plan(snap())
ok("invalid table cannot register; the old graph and cleanup rules stay in use",
   rejected and not stuck and "eval/t0_f1" in adds(todo) and not set(adds(todo)).difference(INST)
   and any(t["op"] == "temp" and t["id"] == "infer/t0_f0" for t in todo))
fixture.read_tables(None)
os.remove(os.path.join(DATA, inf.outputs[0], "G-A", "c.prob"))
M.MACHINES[HUB]["data"] = os.path.join(DATA, "nosuch")
todo, stuck = A.plan(snap())
M.MACHINES[HUB]["data"] = DATA
ok("store data dir missing: everything counts as not done (no error, nothing deleted)", not [t for t in todo if t["op"] in ("temp", "rerun")])
hub_root = M.MACHINES[HUB]["root"]
M.MACHINES[HUB].update(ssh="fake-nohost", root="~/q")
todo, stuck = A.plan(snap())
M.MACHINES[HUB].update(ssh=None, root=hub_root)
ok("store unreachable: queue nothing, report advance:store", not todo and list(stuck) == [proto.alert_id("advance", "store")])

# ---- 6. add real steps ----
step = INST["eval/t0_f1"].spec
errors = A.add_steps([dict(nice=-100, params=step["params"], resolved=step)])
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], capture_output=True, text=True, env=dict(os.environ, TASKQ_DATA=DATA))
rows = (S.json_in(r.stdout) or {}).get("tasks") or []
row = next((t for t in rows if t["key"] == "eval/t0_f1"), None)
ok(f"taskq.add_tasks: eval/t0_f1 is in the queue, recipe command, with step ({errors})",
   not errors and row is not None and row["recipe"] == "command" and (row.get("spec") or {}).get("step") == "eval"
   and row.get("nice") == -100)
errors = A.add_steps([dict(nice=-100, params=step["params"], resolved=step)])
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], capture_output=True, text=True, env=dict(os.environ, TASKQ_DATA=DATA))
ok("same key added again: not duplicated", [t["key"] for t in S.json_in(r.stdout)["tasks"]].count("eval/t0_f1") == 1)
ok("the step's spec becomes shell variables", bool(S.shell_lines(INST["infer/t0_f0"].spec, "/d")))
_inf = FC.build().instances["infer/t0_f0"]
_inf.step.update(quiet_min=90, hours=80, resumable=True)
sp = S.resolve("command", E.queue_params(_inf))
ok("a step's quiet_min, hours and resumable reach its spec", (sp["quiet_min"], sp["hours"], sp["resumable"]) == (90, 80.0, True)
   and "TASK_QUIET=90" in S.shell_lines(sp, "/d").splitlines())

# ---- 7. Invalid steps never register, even through indirect readers. ----
fixture.read_tables(fixture.exp_tables(dict(extra="""
EXPERIMENTS = []
def st(name, out, done="OK", **kw):
    return dict(name=name, out=out, env="base", cmd="true", done=done, **kw)
FINAL = [st("noout", []), st("nodone", "missing", []), st("wrong", "wrong", nice="bad"),
         st("reads_missing", "reads", inputs="missing/data"), st("later", "later", inputs="reads/report"),
         st("fine", "unrelated")]
""")))
invalid = FC.build()
ok("bad fields block the invalid branch, including indirect readers",
   "fine" not in invalid.blocked and {"reads_missing", "later"} <= invalid.blocked.keys()
   and all(x in str(invalid.errors) for x in ("noout", "nodone", "wrong")))
fixture.read_tables(fixture.exp_tables(dict(extra="""
EXPERIMENTS = []
FINAL = [dict(name="literal", out="literal", env="base", cmd="true", done="sub[1]/r[1].txt|other?", rerun=True, inputs="new.dat")]
""")))
E.register_plan(db, E.compile_plan(["literal"]))
marker = touch("literal/sub[1]/r[1].txt", age=7200)
other = touch("literal/other?", age=7200)
keep = [touch("literal/sub1/r1.txt"), touch("literal/other1")]
touch("new.dat", age=60)


def failed_delete(what, data):
    raise RuntimeError("cannot remove")


for op in (failed_delete, lambda what, data: {} if what == "rm_if" else A.RM.store_op(what, data)):
    did, stuck = A.run(snap(), tq=lambda steps: {}, store=op)
    ok("a failed deletion or markers left behind prevent requeue", "literal" not in did and "advance:rerun:literal" in stuck)
did, stuck = A.run(snap(), tq=lambda steps: {})
ok("rerun probes and removes only literal paths, including alternatives", "literal" in did
   and not os.path.exists(marker) and not os.path.exists(other) and all(map(os.path.exists, keep)))
fixture.read_tables(None)

# ---- 8. One queue transaction for independent steps, even with a bad neighbor. ----
batch = [dict(nice=n, params=dict(key=f"batch/{n}", cmd="true", out=f"batch/{n}", env="base", done=["DONE"])) for n in range(20)]
batch.append(dict(nice=0, params=dict(batch[0]["params"], key="bad/name", out="../bad")))
queries = []
TQ.ST().conn().set_trace_callback(queries.append)
try:
    errors = A.add_steps(batch)
finally:
    TQ.ST().conn().set_trace_callback(None)
ok("20 adds share one transaction, retain nice, and one bad task does not block the rest",
   set(errors) == {"bad/name"} and queries.count("BEGIN IMMEDIATE") == 1 and sum(" FROM task" in q for q in queries) <= 2
   and [t["nice"] for t in TQ.read_tasks() if t["key"].startswith("batch/")] == list(range(20)), errors)

# A registered experiment and a workspace advance through the same queue edit after a restart.
import ws  # noqa: E402
db.execute("DELETE FROM meta WHERE k=?", (E.PLAN,))
table = touch("definitions/experiments.py", """
def entry(name):
    return dict(id=name, recipe="toy", params=dict(ds=name, frag="0"),
                after=[dict(name="report", cmd="emit", env="base", out="reports/{ds}", done="ok")])
EXPERIMENTS = [entry("one"), entry("other")]
FINAL = [dict(name="combine", cmd="combine", env="base", out="combined", done="ok",
              inputs=["reports/one/ok", "reports/other/ok"])]
""")
fixture.read_tables(table)
compiled = FC.build()
selected = next(i.id for i in compiled.instances.values() if i.exp == "one" and i.scope == SOURCE)
finish(selected, inst=compiled.instances)
plan = E.compile_plan([selected])
E.register_plan(db, plan)
for output in ("reports/one", "reports/one/sub", "reports"):
    proposed = dict(plan["nodes"]["report/one"], id="new", outputs=[output])
    try:
        E.register_plan(db, dict(nodes={"new": proposed}, external=[]))
    except S.SpecError:
        pass
    else:
        raise AssertionError("shared outputs across submissions were accepted")
    ok("registration rejects a shared output without mutating the frozen plan", E.saved_plan() == plan)
consumer = dict(plan["nodes"]["combine"], id="new-summary", outputs=["unique/new-summary"], deps=[],
                inputs=["reports/one/ok"])
try:
    E.register_plan(db, dict(nodes={"new-summary": consumer}, external=[]))
except S.SpecError as e:
    ok("a new batch cannot silently treat an already registered producer's output as raw data",
       "new-summary" in str(e) and "report/one" in str(e) and E.saved_plan() == plan)
else:
    raise AssertionError("cross-batch dependency was omitted")
fixture.read_tables("")
root = os.path.join(DATA, "work", "chain")
touch("work/chain/" + proto.WS_FILE, '[[step]]\ncmd = "a"\n[[step]]\ncmd = "b"\n')
chain = ws.freeze(root, ws.load(root, DATA), DATA)
assert ws.queue_first(root, chain, chain["steps"][0], 42)[0] == 0
touch("work/chain/" + ws.done_rel(1))
task = next(t for t in TQ.read_tasks() if t["key"] == ws.key_of(root, 1))
s = snap([dict(task, state=proto.S_DONE)])
want = ["report/one", ws.key_of(root, 2)]
with patch.object(S, "resolve", side_effect=AssertionError("re-resolved a frozen task")), patch.object(TQ, "add_tasks", wraps=TQ.add_tasks) as batch:
    preview, _ = A.run(s, dry=True)
    did, stuck = A.run(s)
    ok("dry and live agree; frozen workspace and experiment steps enter in one edit",
       preview == ["would queue " + k for k in want] and did == want and not stuck and batch.call_count == 1, (preview, did, stuck))
ok("a cross-experiment summary observes the unselected dependency without queueing it",
   "report/other" in plan["external"] and "combine" not in adds(A.plan(s)[0]))
touch("reports/one/ok")
touch("reports/other/ok")
ok("a registered summary can consume external results", "combine" in adds(A.plan(s)[0]))
fixture.finish()

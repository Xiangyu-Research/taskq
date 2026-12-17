#!/usr/bin/env python3
"""Tests for repath.py (taskq self repath OLD NEW): a workspace under OLD with a done step 1 and a queued step 2, an absolute link to
a file under OLD, a relative one, a link record, progress, stored, a mark, an intent and an event of its step 1.
  1. a dry run lists the changes and changes nothing; arguments that are not two different absolute dirs, and --apply before NEW
     exists, are refused;
  2. after the tree moved, --apply while a pass holds the pass lock, while step 2 is claimed or placed on an executor: refused, nothing changed;
  3. --apply rewrites the keys (task, mark, progress, stored, intent), params and the link record, re-points
     the absolute link and leaves the relative one and the event log; the moved step 1 reads as done and taskq show finds it,
     advance queues nothing twice; run again it changes nothing;
  4. every table of the hub database is read by repath's plan (rewritten, or checked for a refusal) or is in LEFT, the tables it
     leaves on purpose.
    python3 queue/test_repath.py
"""
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
DATA = os.path.realpath(fixture.tmpdir())
os.environ["TASKQ_DATA"] = os.environ["DEMO_DATA_DIR"] = DATA
os.environ["TASKQ_MACHINE"] = "hub"
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import frozen  # noqa: E402
import db as D  # noqa: E402
import events  # noqa: E402
import migrate as MG  # noqa: E402
import proto as P  # noqa: E402
import taskq  # noqa: E402
import ws  # noqa: E402
import advance  # noqa: E402

M = cfg.mtab()
HUB = M.hub()
M.MACHINES[HUB]["data"] = DATA
ok = fixture.ok
TQ = os.path.join(os.path.dirname(HERE), "bin", "taskq")
CLI = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")

TOP = os.path.realpath(fixture.tmpdir())
OLD, NEW = os.path.join(TOP, "old"), os.path.join(TOP, "new")
W = os.path.join(OLD, "proj", "w1")
os.makedirs(os.path.join(OLD, "inputs"))
open(os.path.join(OLD, "inputs", "in.txt"), "w").write("x")
os.makedirs(os.path.join(W, "sub"))
open(os.path.join(W, P.WS_FILE), "w").write('label = "demo"\n[[step]]\ncmd = "a"\nenv = "e1"\ndevice = "cpu"\n'
                                           '[[step]]\ncmd = "b"\nenv = "e1"\ndevice = "cpu"\n')
os.symlink(os.path.join(OLD, "inputs", "in.txt"), os.path.join(W, "sub", "abs.txt"))
os.symlink("../../../inputs/in.txt", os.path.join(W, "sub", "rel.txt"))


def run(*argv):
    r = subprocess.run([TQ, "self", "repath", *argv], capture_output=True, text=True, env=CLI)
    return r.returncode, r.stdout + r.stderr


def queue():
    return {t["key"]: t for t in taskq.local_status(()).get("tasks") or []}


def snap():
    return {"taskq": {HUB: dict(tasks=list(queue().values()))}}


def db():
    return D.connect()


def keys(table, col="key"):
    return sorted(r[0] for r in db().execute(f"SELECT {col} FROM {table}"))


K1, K2 = ws.key_of(W, 1), ws.key_of(W, 2)
r = subprocess.run([TQ, "submit", W], capture_output=True, text=True, env=CLI)
os.makedirs(os.path.join(W, os.path.dirname(ws.done_rel(1))), exist_ok=True)
open(os.path.join(W, ws.done_rel(1)), "w").close()
advance.run(snap())
ws.put_linked(W, [os.path.join(OLD, "proj", "w0")])
d = db()
with D.tx(d):
    d.execute("INSERT INTO progress(t, key, state) VALUES(?, ?, 'done')", (time.time(), K1))
    d.execute("INSERT INTO stored(key) VALUES(?)", (K1,))
    d.execute("INSERT INTO mark(kind, name, body) VALUES('released', ?, 'x')", (P.safe(K1),))
    d.execute("INSERT INTO intent(kind, key, args, state, t) VALUES('move', ?, ?, 'active', ?)",
              (K1, json.dumps({"from": os.path.join(W, "sub")}), time.time()))
events.add("test", "step 1 ran", key=K1)
q = queue()
ok(f"setup: step 1 done and step 2 queued ({r.returncode} {r.stdout + r.stderr} {sorted((k, t['state']) for k, t in q.items())})",
   r.returncode == 0 and q.get(K1, {}).get("state") == "done" and K2 in q)

# ---- 1. dry run ----
before = (keys("task"), os.readlink(os.path.join(W, "sub", "abs.txt")))
rc, out = run(OLD, NEW)
ok(f"dry run: lists each table, the link record and the link, changes nothing ({rc} {out})",
   rc == 0 and "would change" in out and "hub database task: 2 rows" in out and "progress: 1 rows" in out
   and "intent: 1 rows" in out and "mark: 1 rows" in out and f"link records ({P.WS_LINKED}): 1" in out
   and "links in workspaces re-pointed: 1" in out
   and before == (keys("task"), os.readlink(os.path.join(W, "sub", "abs.txt"))))
for args in ((OLD, OLD), ("rel", NEW), (OLD, os.path.join(OLD, "x")), ("/", NEW)):
    rc, out = run(*args)
    ok(f"refused: {args} ({rc})", rc == 2 and "absolute" in out)

rc, out = run(OLD, NEW, "--apply")
ok(f"--apply before the tree moved: refused ({rc} {out.strip()})", rc == 2 and "move the tree first" in out and keys("task") == before[0])

# ---- 2. refused while busy ----
os.rename(OLD, NEW)
W2 = os.path.join(NEW, "proj", "w1")
lock = MG.pass_lock()
rc, out = run(OLD, NEW, "--apply")
ok(f"--apply while a pass runs: refused ({rc} {out.strip()})", rc == P.EXIT["pass_busy"] and keys("task") == before[0])
lock.close()
for table, row in (("claim", "INSERT INTO claim(name, info, t) VALUES(?, '{\"assigned\": \"s1\"}', 0)"),
                   ("placed", "INSERT INTO placed(site, key, body) VALUES('s1', ?, '{}')")):
    d = db()
    with D.tx(d):
        d.execute(row, (P.safe(K2) if table == "claim" else K2,))
    rc, out = run(OLD, NEW, "--apply")
    ok(f"--apply while step 2 has a {table} row: refused, naming it, nothing changed ({rc} {out.strip()})",
       rc == P.EXIT["refused"] and K2 in out and keys("task") == before[0]
       and before[1] == os.readlink(os.path.join(W2, "sub", "abs.txt")))
    with D.tx(d):
        d.execute(f"DELETE FROM {table}")

# ---- 3. apply after the move ----
N1, N2 = ws.key_of(W2, 1), ws.key_of(W2, 2)
alias = P.safe(N2)
assert alias != N2
d = db()
with D.tx(d):
    d.execute("INSERT INTO task(key, ord, nice, exp, recipe, params, spec, added) VALUES(?, 99, 5, NULL, 'toy', '{}', NULL, 1)", (alias,))
for opts in ((), ("--apply",)):
    rc, out = run(OLD, NEW, *opts)
    ok("preview and apply both refuse a distinct queued key with the destination marker name",
       rc == P.EXIT["refused"] and "task name collision" in out and K2 in keys("task") and N2 not in keys("task") and
       before[1] == os.readlink(os.path.join(W2, "sub", "abs.txt")))
with D.tx(d):
    d.execute("DELETE FROM task WHERE key=?", (alias,))
    d.execute("INSERT INTO mark(kind, name, body) VALUES('stopped', ?, 'isolated old target mark')", (alias,))
rc, out = run(OLD, NEW, "--apply")
ok("an occupied destination marker refuses changes even when there is no queued owner", rc == P.EXIT["refused"]
   and "already occupied" in out and K2 in keys("task") and N2 not in keys("task"))
with D.tx(d):
    d.execute("DELETE FROM mark WHERE kind='stopped' AND name=?", (alias,))

ordinary = OLD.lstrip("/") + "/same-shape@9"
with D.tx(d):
    d.execute("INSERT INTO task(key, ord, nice, exp, recipe, params, spec, added) VALUES(?, 99, 5, NULL, 'toy', ?, NULL, 1)",
              (ordinary, json.dumps({"label": OLD + "/same-shape", "cmd": [OLD], "vars": {"LITERAL": OLD}})))
    D.set_meta(d, ws.plan_key(W), dict(ws.saved(W), needs={OLD + "/dependency": 1, NEW + "/dependency": 2}))
rc, out = run(OLD, NEW, "--apply")
ok("two dependency paths cannot silently merge during migration", rc == P.EXIT["refused"]
   and "workspace dependencies" in out and "would merge" in out and K2 in keys("task"))
with D.tx(d):
    D.set_meta(d, ws.plan_key(W), dict(ws.saved(W), needs={OLD + "/dependency": 2}))
saved_subdir = W2 + ".not-moved"
os.rename(W2, saved_subdir)
rc, out = run(OLD, NEW, "--apply")
ok("a partially moved queued workspace is rejected before any database edit",
   rc == P.EXIT["refused"] and "has not moved" in out and keys("task") == sorted(before[0] + [ordinary]))
os.rename(saved_subdir, W2)
linked = os.path.join(W2, P.WS_LINKED)
original_linked = open(linked, encoding="utf-8").read()
with open(linked, "w") as f:
    f.write("{")
rc, out = run(OLD, NEW, "--apply")
ok("invalid linked-workspace metadata is not reported as an empty scan",
   rc == P.EXIT["refused"] and "nothing changed" in out and keys("task") == sorted(before[0] + [ordinary]))
with open(linked, "w") as f:
    f.write(original_linked)
interrupt = """
import sys
from unittest.mock import patch
sys.path.insert(0, sys.argv.pop(1))
import repath
with patch.object(repath.C, "atomic_link", side_effect=OSError("isolated write hardware failure")):
    sys.exit(repath.main(sys.argv[1:]))
"""
r = subprocess.run([sys.executable, "-c", interrupt, HERE, OLD, NEW, "--apply"], capture_output=True, text=True, env=CLI)
ok("a partial write leaves a restartable journal, never reports migration success",
   r.returncode == P.EXIT["refused"] and "pending" in r.stderr and keys("task") == sorted([N1, N2, ordinary]) and D.get_meta(db(), P.REPATH_PENDING))
r = subprocess.run([TQ, "internal", "pass"], capture_output=True, text=True, env=CLI)
ok("a normal scheduling pass refuses to start while workspaces await journal replay",
   r.returncode == P.EXIT["refused"] and "workspace migration is incomplete" in r.stderr, r.stdout + r.stderr)
abs_link = os.path.join(W2, "sub", "abs.txt")
saved_target = os.readlink(abs_link)
os.unlink(abs_link)
os.symlink("manual-change.txt", abs_link)
rc, out = run(OLD, NEW, "--apply")
ok("retry does not overwrite a file independently changed while migration was pending", rc == P.EXIT["refused"]
   and "changed since migration was planned" in out and os.readlink(abs_link) == "manual-change.txt" and D.get_meta(db(), P.REPATH_PENDING))
os.unlink(abs_link)
os.symlink(saved_target, abs_link)
rc, out = run(OLD, NEW, "--apply")
ok("the same migration replays pending file edits and clears its journal", rc == 0 and D.get_meta(db(), P.REPATH_PENDING) is None, out)
ordinary_params = json.loads(db().execute("SELECT params FROM task WHERE key=?", (ordinary,)).fetchone()[0])
ok("a non-workspace key and arbitrary parameter strings do not move with similarly shaped workspace paths",
   ordinary_params == {"label": OLD + "/same-shape", "cmd": [OLD], "vars": {"LITERAL": OLD}})
ok("the real dependency follows its workspace path without changing its step requirement",
   ws.saved(W2)["needs"] == {NEW + "/dependency": 2})
with D.tx(d):
    d.execute("DELETE FROM task WHERE key=?", (ordinary,))
    D.set_meta(d, ws.plan_key(W2), dict(ws.saved(W2), needs={}))
q = queue()
ok(f"--apply: the steps' keys and params name NEW ({rc} {out} {sorted(q)})",
   rc == 0 and sorted(q) == [N1, N2] and q[N1]["params"]["ws"] == W2 and q[N1]["params"]["out"] == f"{P.ABS}/{W2.lstrip('/')}")
ok("the frozen plan follows the workspace", ws.saved(W) is None and ws.saved(W2)["steps"][1]["key"] == N2
   and ws.saved(W2)["steps"][1]["params"]["ws"] == W2)
ok("--apply: progress, stored, mark and intent follow the key; the intent's path too",
   keys("progress") == [N1] and keys("stored") == [N1] and keys("mark", "name") == [P.safe(N1)]
   and [tuple(x) for x in db().execute("SELECT key, args FROM intent")] == [(N1, json.dumps({"from": os.path.join(W2, "sub")}))])
ok("--apply: the event log keeps the old key", [e.get("key") for e in events.query(db()) if e.get("source") == "test"] == [K1])
ok("--apply: the absolute link points under NEW, the relative one is untouched",
   os.readlink(os.path.join(W2, "sub", "abs.txt")) == os.path.join(NEW, "inputs", "in.txt")
   and os.readlink(os.path.join(W2, "sub", "rel.txt")) == "../../../inputs/in.txt"
   and open(os.path.join(W2, "sub", "abs.txt")).read() == "x")
ok("--apply: the link record names NEW", json.load(open(os.path.join(W2, P.WS_LINKED))) == [os.path.join(NEW, "proj", "w0")])
ok("moved: step 1 reads as done, advance queues nothing again",
   q[N1]["state"] == "done" and advance.run(snap()) == ([], {}) and sorted(queue()) == [N1, N2])
r = subprocess.run([TQ, "show", N1], capture_output=True, text=True, env=CLI)
ok(f"taskq show: the moved step ({(r.stdout + r.stderr).strip()[-300:]})", r.returncode == 0 and f"workspace {W2}" in r.stdout)
rc, out = run(OLD, NEW, "--apply")
ok(f"run again: nothing to change ({rc} {out.strip()})", rc == 0 and "nothing to change" in out)

# Derived input/output paths are not absolute strings: cross the data-root boundary,
# move inside it, then leave it again, checking every persisted variant of the spec.
tree = NEW
for dest in (os.path.join(DATA, "first"), os.path.join(DATA, "second"), os.path.join(TOP, "outside")):
    root = os.path.join(dest, "proj", "w1")
    expected = ws.exec_rel(root, DATA)
    os.rename(tree, dest)
    if dest.endswith("second"):
        other = os.path.join(TOP, "unrelated")
        occupied = dict(key=ws.key_of(other, 1), ws=other, out=expected + "/nested")
        d = db()
        with D.tx(d):
            D.set_meta(d, ws.plan_key(other), dict(steps=[occupied]))
        original = keys("task")
        rc, out = run(tree, dest, "--apply")
        ok("new path collides with another frozen output: refused before writing",
           rc == P.EXIT["refused"] and "output conflict" in out and keys("task") == original, out)
        with D.tx(d):
            d.execute("DELETE FROM meta WHERE k=?", (ws.plan_key(other),))
        never_queued = "fixture/unsubmitted"
        for target in (expected, expected + "/child", os.path.dirname(expected)):
            with D.tx(d):
                D.set_meta(d, frozen.PLAN, dict(nodes={never_queued: dict(outputs=["fixture/disjoint", target])}, external=[]))
            rc, out = run(tree, dest, "--apply")
            ok("unsubmitted frozen experiment output blocks same-path and ancestor collisions",
               rc == P.EXIT["refused"] and never_queued in out and "output conflict" in out and keys("task") == original)
        with D.tx(d):
            D.set_meta(d, frozen.PLAN, dict(nodes={never_queued: dict(outputs=["fixture/disjoint"], inputs=[tree + "/input"])}, external=[]))
        rc, out = run(tree, dest, "--apply")
        ok("a frozen experiment definition affected by the move is not silently changed",
           rc == P.EXIT["refused"] and never_queued in out and "frozen experiment definition" in out and keys("task") == original)
        with D.tx(d):
            D.set_meta(d, frozen.PLAN, dict(nodes={never_queued: dict(outputs=["fixture/disjoint"])}, external=[]))
    rc, out = run(tree, dest, "--apply")
    disk = [(json.loads(p), frozen.unpack_task(dict(key=k, params=json.loads(p), recipe=P.WS_RECIPE), json.loads(s)))
            for k, p, s in db().execute("SELECT key, params, spec FROM task")]
    plan = ws.saved(root)
    ok(f"repath to {expected}: task, nested params and every frozen step agree",
       rc == 0 and len(disk) == 2 and all(p["out"] == sp["out"] == sp["params"]["out"] == expected for p, sp in disk)
       and all(step["out"] == step["params"]["out"] == expected and step["ws"] == root for step in plan["steps"]), out)
    tree = dest

rc, out = run(root, os.path.join(DATA, "shallow"))
ok("repath to a direct child of the data root is refused in preview", rc == P.EXIT["refused"] and "at least one dir further down" in out, out)

bad_name = os.path.join(TOP, "space in a workspace")
os.mkdir(bad_name)
symlink = os.path.join(TOP, "alias")
os.symlink(os.path.dirname(root), symlink)
for opts in ((), ("--apply",)):
    rc, out = run(root, bad_name, *opts)
    ok("preview and apply reject names the normal workspace submission cannot use", rc == P.EXIT["refused"] and "no whitespace" in out)
    rc, out = run(root, symlink, *opts)
    ok("preview and apply refuse a destination alias instead of recording a second workspace identity",
       rc == 2 and "real destination path" in out)

# ---- 4. every table is covered ----
import re  # noqa: E402
import sqlite3  # noqa: E402
import repath  # noqa: E402
LEFT = dict(log="the event log keeps old keys", problem="rebuilt by each pass",
            linkset="relative paths only", switch="machine names only")
mem = sqlite3.connect(":memory:", isolation_level=None)
mem.executescript(D.SCHEMA)
seen = []
mem.set_trace_callback(seen.append)
repath.plan(mem, repath.Mover(OLD, NEW), None)
read = {t for sql in seen for t in re.findall(r"\bFROM\s+(\w+)", sql)}
tables = set(re.findall(r"CREATE TABLE (\w+)", D.SCHEMA))
ok(f"every hub database table is read by repath or left on purpose (not covered: {sorted(tables - read - set(LEFT))}; "
   f"listed but read: {sorted(read & set(LEFT))})", tables <= read | set(LEFT) and not read & set(LEFT) and set(LEFT) <= tables)

fixture.finish()

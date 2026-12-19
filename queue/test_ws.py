#!/usr/bin/env python3
"""Workspace identity, validation, environment locking and frozen step advancement."""
import hashlib
import json
import os
import subprocess
import sys
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
DATA = os.path.realpath(fixture.tmpdir())
os.environ["TASKQ_DATA"] = DATA
os.environ["TASKQ_MACHINE"] = "hub"
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto as P  # noqa: E402
import taskq  # noqa: E402
import pipeline  # noqa: E402
import ws  # noqa: E402
import advance  # noqa: E402

M = cfg.mtab()
HUB = M.hub()
M.MACHINES[HUB]["data"] = DATA


ok = fixture.ok


PIPE = """name = "demo"
[[step]]
command = "python train.py {x}"
env = "e1"
[step.resources]
gpu = true

[[step]]
command = "python infer.py"
env = "e2"
name = "infer"

[[step]]
command = "python eval.py"
"""
SMALL = '[[step]]\ncommand = "a"\nenv = "e1"\n'


def write(path, text=""):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)
    return path


def workspace(rel, pipe=PIPE, files=(("train.py", "x" * 1000),)):
    path = os.path.join(DATA, rel)
    write(os.path.join(path, P.WS_FILE), pipe)
    for name, text in files:
        write(os.path.join(path, name), text)
    return path


def refused(path, data=DATA):
    try:
        pipeline.load(path, data)
    except ws.WsError as e:
        return str(e)
    return None


def submit(*argv):
    rc, out, err = fixture.capture(ws.submit, list(map(str, argv)))
    return rc, out + err


def queue():
    return {t["key"]: t for t in taskq.local_status(()).get("tasks") or []}


def snap():
    return {"taskq": {HUB: dict(tasks=list(queue().values()))}}


def mark(path, step):
    write(os.path.join(path, ws.done_rel(step)))


# ---- 1. keys and commands ----
p = "/data/x/proj/w1"
ok("key round trip", ws.key_of(p, 3) == "data/x/proj/w1@3" and ws.parse_key(ws.key_of(p, 3)) == (p, 3))
ok("not a step key: no @, step 0, not a number", [ws.parse_key(k) for k in ("a/b", "a/b@0", "a/b@x", "@1")] == [None] * 4)
cmds = ["echo {x} > a", "test -f a", "echo \"$HOME\" | wc -c > b"]
ok("commands survive step_cmd (braces and quotes)", ws.commands_of(ws.step_cmd(" && ".join(cmds), 2)) == [" && ".join(cmds)])
run = fixture.tmpdir()
r = subprocess.run(["bash", "-c", ws.step_cmd(" && ".join(cmds), 2)], cwd=run, capture_output=True, text=True)
ok("the step's command runs each command in turn and writes the done marker last",
   r.returncode == 0 and open(os.path.join(run, "a")).read() == "{x}\n" and os.path.isfile(os.path.join(run, ws.done_rel(2))))
run = fixture.tmpdir()
r = subprocess.run(["bash", "-c", ws.step_cmd("touch a && false && touch b", 1)], cwd=run, capture_output=True, text=True)
ok("a command that fails stops the step: no later command, no done marker",
   r.returncode != 0 and os.path.isfile(os.path.join(run, "a")) and not os.path.exists(os.path.join(run, "b"))
   and not os.path.exists(os.path.join(run, P.WS_DIR)))

# ---- 2. load ----
W1 = workspace("proj/w1")
write(os.path.join(W1, ws.done_rel(9)), "y" * 5000)
w = pipeline.load(W1, DATA)
assert w["bytes"] == 1000 + len(PIPE) and w["label"] == "demo"
assert [step["resources"]["gpu"] for step in w["steps"]] == [True, False, False]
assert w["steps"][-1]["env"] is None and w["mounted"]["mounts"] == []
for bad in ("", "step = []", "[[step]", '[[step]]\ncmd = "x"', '[params]\nx = [1]\n' + SMALL,
            SMALL + "after = []", SMALL + "gather = true", SMALL + 'device = "gpu"', SMALL + "resumable = true",
            SMALL + "hours = 5", SMALL + "vars = {}", SMALL.replace('"a"', '" "'), 'step = "x"'):
    b = workspace("bad/spec", bad)
    assert refused(b) and submit(b)[0] and not queue(), bad
assert submit(W1, "--cmd", "echo x")[0] and submit(W1, "--gpu")[0]
empty = os.path.join(DATA, "proj/empty")
os.makedirs(empty)
assert submit(empty, "--cmd", "echo x")[0] and not os.listdir(empty)
ok("invalid definitions and mixed command flags leave the directory and queue unchanged", True)
W = workspace("proj/spaced", files=(("sub/a b.txt", ""),))
why = refused(W)
ok(f"load refuses: whitespace in a name inside ({why})", why is not None and "a b.txt" in why)
W = workspace("proj/glob", files=(("x[1].txt", ""),))
ok("load refuses: a wildcard character in a name inside", refused(W) is not None)
for what, rel in (("whitespace", "proj/my ws"), ("braces", "proj/w{x}"), ("a wildcard", "proj/w*")):
    why = refused(workspace(rel))
    ok(f"load refuses: {what} in the workspace path ({why})", why is not None and "path" in why)
why = refused(workspace("top"))
ok(f"load refuses: a workspace directly in the data dir ({why})", why is not None and "directly in it" in why)
write(os.path.join(DATA, P.WS_FILE), PIPE)
ok("load refuses: the data dir itself", refused(DATA) is not None)
outside = os.path.join(os.path.realpath(fixture.tmpdir()), "w9")
write(os.path.join(outside, P.WS_FILE), PIPE)
ok("load: a workspace outside the data dir is fine", refused(outside) is None
   and ws.execution_spec(outside, pipeline.load(outside, DATA), 1)["out"] == ws.mounted_copy(ws.key_of(outside, 1)))
os.chmod(os.path.join(W1, "train.py"), 0)
if not os.access(os.path.join(W1, "train.py"), os.R_OK):
    why = refused(W1)
    ok(f"load refuses: an unreadable file ({why})", why is not None and "train.py" in why)
os.chmod(os.path.join(W1, "train.py"), 0o644)


sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
import envlock  # noqa: E402
locked = []


class FakeLocker:
    def __init__(self, log=None, **kw):
        pass

    def lock(self, env, v="default"):
        locked.append((env, v))
        if "nosuch" in open(M.spec_path(env)).read():
            raise envlock.LockError("no such package: nosuch")
        with open(M.lock_path(env, v), "w") as f:
            json.dump(dict(format=P.LOCK_FORMAT, name=env, variant=v,
                           spec_sha256=hashlib.sha256(open(M.spec_path(env), "rb").read()).hexdigest(),
                           python=dict(fn="python-fixture.tar.gz", sha256="0" * 64, size=0)), f)


SAVE_LK, envlock.Locker = envlock.Locker, FakeLocker
try:
    ENVP = '[[step]]\ncommand = "python a.py"\nenv = "environment.yml"\n'
    WE = workspace("proj/wenv", ENVP, files=(("a.py", ""), ("environment.yml", 'python: "3.12"\npip: [six]\n')))
    rc, out = submit(WE, "-n")
    ok(f"submit -n with an env file: names the env made from it, locks nothing ({out.strip()})", rc == 0 and ", env ws-" in out and locked == [])
    e = pipeline.load(WE, DATA)["steps"][0]["env"]
    ok("load: a step's env file becomes the env made from its content, locked on the hub", P.is_ws_env(e)
       and locked == [(e, "default")] and os.path.isfile(M.spec_path(e)), (e, locked))
    ok("load again, same content: same env, no new lock", pipeline.load(WE, DATA)["steps"][0]["env"] == e and len(locked) == 1)
    wf = workspace("proj/locked", '[[step]]\ncommand = "true"\n' + ENVP, files=(("environment.yml", 'python: "3.12"\npip: [six]\n'),))
    assert submit(wf)[0] == 0
    os.remove(os.path.join(wf, "environment.yml"))
    mark(wf, 1)
    assert advance.run(snap()) == ([ws.key_of(wf, 2)], {})
    ok("a submitted environment file remains locked for later steps", queue()[ws.key_of(wf, 2)]["spec"]["env"] == e
       and len(locked) == 1)
    with taskq.Lock():
        taskq.write_tasks([])
    why = refused(workspace("proj/wenv_missing", ENVP, files=(("a.py", ""),)))
    ok(f"load refuses: an env file not in the workspace ({why})", why is not None and "environment.yml: no such file inside the workspace" in why)
    why = refused(workspace("proj/wenv_lock", ENVP, files=(("a.py", ""), ("environment.yml", 'python: "3.12"\npip: [nosuch]\n'))))
    ok(f"load refuses: an env file that does not lock, with the lock's reason ({why})", why is not None and "no such package: nosuch" in why)
finally:
    envlock.Locker = SAVE_LK

CLI = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
K1, K2, K3 = (ws.key_of(W1, i) for i in (1, 2, 3))
assert submit(W1, "-n")[0] == 0 and not queue()
assert submit(W1, "--nice", "5")[0] == 0 and list(queue()) == [K1]
assert submit(W1)[0] == P.EXIT["refused"] and queue()[K1]["nice"] == 5

# ---- 4. advance ----
done, stuck = advance.run(snap())
ok("advance: step 1 not done -> nothing", done == [] and stuck == {})
mark(W1, 1)
s = snap()
ok("step 1's done marker -> the hub queue sees it done", s["taskq"][HUB]["tasks"][0]["state"] == P.S_DONE)
with patch.object(ws, "relay_keys", return_value={K1}):
    done, stuck = advance.run(s)
ok("advance: done but the copy still has a relay record -> nothing", done == [] and stuck == {} and list(queue()) == [K1])
say = []
done, stuck = advance.run(s, dry=True, say=say)
ok(f"advance dry: would queue, changes nothing ({say})", done == [f"would queue {K2}"] and say[0].startswith(f"would queue {K2} (nice 5): step 2/3 (infer)")
   and list(queue()) == [K1])
good = open(os.path.join(W1, P.WS_FILE)).read()
write(os.path.join(W1, P.WS_FILE), good + "bogus = 1\n")
ok("a broken pipeline file cannot change the submitted successor", advance.run(s, dry=True) == ([f"would queue {K2}"], {}))
os.remove(os.path.join(W1, P.WS_FILE))
with open(os.path.join(W1, "result"), "wb") as f:
    f.truncate(2_000_000_000)
say = []
done, stuck = advance.run(s, say=say)
q = queue()
t2 = q.get(K2) or {}
ok("a missing pipeline cannot change the plan; the size estimate includes new files", t2["spec"]["out_gb"] == P.OUT_GB + 3)
os.remove(os.path.join(W1, "result"))
write(os.path.join(W1, P.WS_FILE), good)
ok(f"advance: step 2 queued at the same nice ({done} {stuck} {say})",
   done == [K2] and stuck == {} and say[0].startswith(f"queued {K2}") and t2.get("nice") == 5
   and t2["spec"]["env"] == "e2" and t2["params"].get("name") == "infer")
ok("advance: next pass, step 2 already queued -> nothing", advance.run(snap()) == ([], {}))
mark(W1, 2)
mark(W1, 3)
ok("advance: the last step done -> nothing", advance.run(snap())[0] == [K3] and advance.run(snap()) == ([], {}))

# ---- 5. how people see it ----
t = queue()[K2]
ok(f"title: label, step i/n and the step's name ({ws.title(t)})", ws.title(t) == "demo, step 2/3 (infer)")
ok("title: none for other tasks", ws.title(dict(recipe="toy", params={})) is None)
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "show", K1], capture_output=True, text=True)
ok(f"taskq show --spec: the step and its commands decoded ({(r.stdout + r.stderr).strip()[-300:]})",
   r.returncode == 0 and "demo, step 1/3 of the workspace " + W1 in r.stdout and "1. python train.py {x}" in r.stdout
   )
r = subprocess.run([os.path.join(os.path.dirname(HERE), "bin", "taskq"), "show", K2], capture_output=True, text=True, env=CLI)
ok(f"taskq show: the workspace, its step and commands ({(r.stdout + r.stderr).strip()[-300:]})",
   r.returncode == 0 and f"workspace {W1}: demo, step 2/3 (infer)" in r.stdout and "1. python infer.py" in r.stdout)
q = taskq.local_status(())
q["tasks"] = [dict(t, state="queued") for t in q["tasks"]]
text = taskq.queue_text(q)
ok(f"queue text: each step's line names it ({text.splitlines()[2:3]})", "; demo, step 2/3 (infer)" in text)

with taskq.Lock():
    taskq.write_tasks([])
os.remove(os.path.join(DATA, P.WS_FILE))
a = workspace("cycle/a", 'after = ["../b"]\n' + SMALL)
b = workspace("cycle/b", 'after = ["../a"]\n' + SMALL)
assert "cycle" in submit(a)[1] and not queue()
assert submit(os.path.dirname(a))[0] and not queue()
leaf = workspace("cycle/leaf", 'after = ["../a"]\n' + SMALL)
ok("fail closed on a cycle entirely inside the prerequisite graph", "make a cycle" in submit(leaf, "-n")[1] and not queue())
broken = workspace("missing/input", 'after = ["../nowhere"]\n' + SMALL)
consumer = workspace("missing/consumer", 'after = ["../input"]\n' + SMALL)
ok("a nested invalid dependency cannot become a runnable leaf", "no pipeline" in submit(consumer, "-n")[1] and not queue())
path = workspace("batch/explicit", SMALL + SMALL)
mark(path, 1)
assert submit(path)[0] == 0 and list(queue()) == [ws.key_of(path, 2)]
other = write(os.path.join(path, "other.toml"), SMALL)
assert submit(other)[0] and not ws.saved(other)
mark(path, 2)
assert submit(path)[0] == P.EXIT["ws_done"] and submit(other)[0] == 0
assert ws.key_of(other, 1) in queue()
with taskq.Lock():
    taskq.write_tasks([])

old = workspace("proj/inflight", SMALL + SMALL)
old1, old2 = (ws.key_of(old, i) for i in (1, 2))
assert submit(old)[0] == 0
db = taskq.ST().conn()
saved = ws.saved(old)
with taskq.Lock():
    db.execute("DELETE FROM meta WHERE k=?", (ws.plan_key(old),))
ok("a missing frozen plan cannot fall back to the editable file for scheduling",
   "missing submitted plan" in ws.wait_reasons([old1], [], set()).get(old1, ""))
mark(old, 1)
did, stuck = advance.run(snap())
ok("missing plan fails closed without adopting new commands", not did and "missing submitted plan" in str(stuck), stuck)
with taskq.Lock():
    import db as DB
    DB.set_meta(db, ws.plan_key(old), saved)
os.remove(os.path.join(old, P.WS_FILE))
ok("advancement does not reread the source file", advance.run(snap()) == ([old2], {})
   and ws.commands_of(queue()[old2]["spec"]["cmd"]) == ["a"])
first = queue()[old1]
first["spec"]["plan_id"] = "another-version"
try:
    ws.next_spec(first)
    refused_version = False
except ws.WsError as ex:
    refused_version = "versions" in str(ex)
ok("a stale task cannot advance a replacement plan", refused_version)

fixture.finish()

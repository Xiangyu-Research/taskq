#!/usr/bin/env python3
"""Tests for ws.py (workspaces, hub side): the testdata config, the store is local (the hub entry), its data dir is a temp dir; the hub
queue is a temp state dir and taskq.py add really runs.
  1. key round trip; a step's commands survive step_cmd (braces too), run one after another, and write the done marker only when all
     exit 0;
  2. load: a good pipeline file (defaults filled, size counted, .taskq left out); refused: unknown field, wrong type, no steps, empty
     cmd, broken TOML, no pipeline file, a link to the workspace root, bad characters in a name inside or in the path, the data dir
     itself or a dir directly in it;
  3. submit: -n changes nothing; the first step without a done marker is queued (out_gb from the workspace size, nice kept); refused
     while a step is in the queue and not done, when every step is done, and for a broken workspace; quiet_min, hours and resumable
     become params, hours above every allowed executor's job time limit warns; bin/taskq makes a relative dir absolute;
  4. advance: the next step is queued only when the step is done, its copy has no relay record and the next key is not held or queued;
     dry only reports; steps and dependencies stay frozen even if the submitted files change;
  5. status, show --spec and the queue text name the step as "<label>, step i/n";
  6. links and after: links to a file or dir outside are fine (not counted in the size), dangling ones, ones to the workspace root, to
     a dir holding it or to the data dir's top refused; after must name other workspaces; submit records the workspaces the links
     point into and refuses a cycle; the wait reasons (k/n steps done, none queued, a failed step, the last copy not removed, a
     pipeline file that does not read) and taskq show's line and suggestion;
  7. submit --cmd: -n shows the pipeline file it would write; it writes one step from the flags and queues it, the step's vars reach
     the spec; refused in a dir with a pipeline file, for step flags without --cmd, and for a bad --var or hours; no --gpu and no
     --env: a CPU step with no env; bin/taskq leaves the value of --env as typed.
    python3 queue/test_ws.py
"""
import hashlib
import json
import os
import subprocess
import sys
import time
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
import ws  # noqa: E402
import advance  # noqa: E402

M = cfg.mtab()
HUB = M.hub()
M.MACHINES[HUB]["data"] = DATA


ok = fixture.ok


PIPE = """label = "demo"
[[step]]
cmd = ["python train.py {x}", "rm -f ckpt"]
env = "e1"
res = { gpus = 1 }

[[step]]
cmd = "python infer.py"
env = ["e1", "e2"]
name = "infer"

[[step]]
cmd = ["python eval.py"]
env = "e1"
device = "cpu"
place = "hub"
out_gb = 2
"""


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
        ws.load(path, data)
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
ok("commands survive step_cmd (braces and quotes)", ws.commands_of(ws.step_cmd(cmds, 2)) == cmds)
run = fixture.tmpdir()
r = subprocess.run(["bash", "-c", ws.step_cmd(cmds, 2)], cwd=run, capture_output=True, text=True)
ok("the step's command runs each command in turn and writes the done marker last",
   r.returncode == 0 and open(os.path.join(run, "a")).read() == "{x}\n" and os.path.isfile(os.path.join(run, ws.done_rel(2))))
run = fixture.tmpdir()
r = subprocess.run(["bash", "-c", ws.step_cmd(["touch a", "false", "touch b"], 1)], cwd=run, capture_output=True, text=True)
ok("a command that fails stops the step: no later command, no done marker",
   r.returncode != 0 and os.path.isfile(os.path.join(run, "a")) and not os.path.exists(os.path.join(run, "b"))
   and not os.path.exists(os.path.join(run, P.WS_DIR)))

# ---- 2. load ----
W1 = workspace("proj/w1")
write(os.path.join(W1, ws.done_rel(9)), "y" * 5000)
w = ws.load(W1, DATA)
s1, s2, s3 = w["steps"]
ok("load: label, three steps, defaults filled, cmd/env/place as lists",
   w["label"] == "demo" and s1["cmd"] == ["python train.py {x}", "rm -f ckpt"] and s1["device"] == "gpu" and s1["res"] == {"gpus": 1}
   and s1["place"] is None and s2["cmd"] == ["python infer.py"] and s2["env"] == ["e1", "e2"] and s2["name"] == "infer"
   and s3["place"] == ["hub"] and s3["device"] == "cpu" and s3["out_gb"] == 2)
ok("load: size counts the workspace's files, not its .taskq", w["bytes"] == 1000 + len(PIPE))
ok("load: data dir read from the machine table when not given", ws.load(W1)["steps"] == w["steps"])

BAD = [
    ("unknown field", 'labl = "x"\n[[step]]\ncmd = "a"\nenv = "e"\n', "labl"),
    ("unknown step field", '[[step]]\ncmd = "a"\nenv = "e"\ngpus = 1\n', "gpus"),
    ("wrong type", '[[step]]\ncmd = 3\nenv = "e"\n', "cmd"),
    ("bad device", '[[step]]\ncmd = "a"\nenv = "e"\ndevice = "tpu"\n', "device"),
    ("no steps", 'label = "x"\n', "step"),
    ("empty cmd", '[[step]]\ncmd = [" "]\nenv = "e"\n', "cmd is empty"),
    ("broken TOML", '[[step]\ncmd = "a"\n', P.WS_FILE),
]
for what, text, word in BAD:
    why = refused(workspace(f"proj/bad_{what.replace(' ', '_')}", text))
    ok(f"load refuses: {what} ({why})", why is not None and word in why)
why = refused(os.path.join(DATA, "proj/none"))
ok(f"load refuses: not a dir ({why})", why is not None and "not an existing dir" in why)
os.makedirs(os.path.join(DATA, "proj/nopipe"))
why = refused(os.path.join(DATA, "proj/nopipe"))
ok(f"load refuses: no pipeline file ({why})", why is not None and P.WS_FILE in why)
W = workspace("proj/linked")
os.symlink("train.py", os.path.join(W, "data.py"))
w = ws.load(W, DATA)
ok("an internal link is allowed and creates no dependency", w["links"]["data.py"] == os.path.join(W, "train.py") and not w["linked"])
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
   and ws.params_for(outside, 1, ws.load(outside, DATA)["steps"], DATA)["out"] == f"{P.ABS}/{outside.lstrip('/')}")
os.chmod(os.path.join(W1, "train.py"), 0)
if not os.access(os.path.join(W1, "train.py"), os.R_OK):
    why = refused(W1)
    ok(f"load refuses: an unreadable file ({why})", why is not None and "train.py" in why)
os.chmod(os.path.join(W1, "train.py"), 0o644)


sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
import envlock  # noqa: E402
from envs import ws_env  # noqa: E402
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
    ENVP = '[[step]]\ncmd = "python a.py"\nenv = "environment.yml"\n'
    WE = workspace("proj/wenv", ENVP, files=(("a.py", ""), ("environment.yml", 'python: "3.12"\npip: [six]\n')))
    rc, out = submit(WE, "-n")
    ok(f"submit -n with an env file: names the env made from it, locks nothing ({out.strip()})", rc == 0 and ", env ws-" in out and locked == [])
    e = ws.load(WE, DATA)["steps"][0]["env"]
    ok("load: a step's env file becomes the env made from its content, locked on the hub", len(e) == 1 and P.is_ws_env(e[0])
       and locked == [(e[0], "default")] and os.path.isfile(M.spec_path(e[0])), (e, locked))
    ok("load again, same content: same env, no new lock", ws.load(WE, DATA)["steps"][0]["env"] == e and len(locked) == 1)
    wf = workspace("proj/locked", '[[step]]\ncmd = "true"\n' + ENVP, files=(("environment.yml", 'python: "3.12"\npip: [six]\n'),))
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

# ---- 3. submit ----
K1, K2, K3 = (ws.key_of(W1, i) for i in (1, 2, 3))
rc, out = submit(W1, "--nice", 5, "-n")
ok(f"submit -n: says what it would add, adds nothing ({rc} {out.strip()})",
   rc == 0 and out.startswith(f"would add {K1} (nice 5): step 1/3, gpu, env e1, out_gb 1; python train.py {{x}} && rm -f ckpt")
   and not queue())
rc, out = submit(W1, "--nice", 5)
q = queue()
t = q.get(K1) or {}
ok(f"submit: step 1 queued with its nice, params and out_gb from the size ({rc} {out.strip()})",
   rc == 0 and list(q) == [K1] and t.get("nice") == 5 and t.get("recipe") == P.WS_RECIPE
   and t["params"].get("ws") == W1 and str(t["params"].get("out_gb")) == "1" and t["params"].get("out") == "proj/w1"
   and t["params"].get("device") == "gpu" and t["params"].get("label") == "demo")
ok("workspace preserves legacy GPU hints only in submitted params", t["params"]["res"] == {"gpus": 1} and t["spec"]["res"] == {})
ok("workspace preserves an explicit empty machine list",
   ws.params_for(W1, 1, [dict(s1, place=[])], DATA)["place"] == [])
rc, out = submit(W1)
ok(f"submit refuses while a step is in the queue and not done ({rc} {out.strip()})", rc == P.EXIT["refused"] and K1 in out)
why = submit(workspace("proj/bad_submit", BAD[0][1]))
ok(f"submit refuses a broken workspace ({why[0]})", why[0] == P.EXIT["spec_refused"] and "labl" in why[1])
W2 = workspace("proj/w2")
mark(W2, 1)
rc, out = submit(W2, "-n")
ok(f"submit: step 1 done -> starts at step 2 ({out.strip()[:80]})", rc == 0 and out.startswith(f"would add {ws.key_of(W2, 2)} "))
for i in (2, 3):
    mark(W2, i)
rc, out = submit(W2)
ok(f"submit refuses when every step is done ({rc} {out.strip()})", rc == P.EXIT["ws_done"] and ws.key_of(W2, 1) not in queue())
LONG = """[[step]]
cmd = "python train.py"
env = "e1"
place = ["site-slurm", "site-slurm2"]
quiet_min = 120
hours = 80
name = "train"
"""
WL = workspace("proj/wlong", LONG)
rc, out = submit(WL, "-n")
ok(f"submit: quiet_min and hours become the step's params; hours above every allowed executor's job time limit warns at once ({out.strip()})",
   rc == 0 and "taskq submit: warning: step 1 (train) needs about 80 h plus worker startup time, longer than one job may run on site-slurm (72 h), site-slurm2 (72 h)" in out
   and "quiet_min 120, hours 80;" in out and ws.params_for(WL, 1, ws.load(WL, DATA)["steps"], DATA)["quiet_min"] == 120)
rc, out = submit(workspace("proj/wlong2", LONG + "resumable = true\n"), "-n")
ok(f"submit: resumable, no warning ({out.strip()})", rc == 0 and "warning" not in out and "resumable;" in out)
rc, out = submit(workspace("proj/wlong3", LONG.replace("quiet_min = 120", "quiet_min = 0")), "-n")
ok(f"submit refuses quiet_min 0 ({out.strip()})", rc == P.EXIT["spec_refused"] and "quiet_min must be a whole number of minutes" in out)
CLI = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
r = subprocess.run([os.path.join(os.path.dirname(HERE), "bin", "taskq"), "submit", "w2", "-n"], cwd=os.path.join(DATA, "proj"),
                   capture_output=True, text=True, env=CLI)
ok(f"bin/taskq submit: a relative dir is made absolute ({r.returncode} {(r.stdout + r.stderr).strip()[-200:]})",
   r.returncode == P.EXIT["ws_done"] and W2 in r.stderr)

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
ok("a missing pipeline cannot change the plan; the size estimate includes new files", t2["spec"]["out_gb"] == 3)
os.remove(os.path.join(W1, "result"))
write(os.path.join(W1, P.WS_FILE), good)
ok(f"advance: step 2 queued at the same nice ({done} {stuck} {say})",
   done == [K2] and stuck == {} and say[0].startswith(f"queued {K2}") and t2.get("nice") == 5
   and t2["params"].get("env") == ["e1", "e2"] and t2["params"].get("name") == "infer")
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
   and "2. rm -f ckpt" in r.stdout)
r = subprocess.run([os.path.join(os.path.dirname(HERE), "bin", "taskq"), "show", K2], capture_output=True, text=True, env=CLI)
ok(f"taskq show: the workspace, its step and commands ({(r.stdout + r.stderr).strip()[-300:]})",
   r.returncode == 0 and f"workspace {W1}: demo, step 2/3 (infer)" in r.stdout and "1. python infer.py" in r.stdout)
q = taskq.local_status(())
q["tasks"] = [dict(t, state="queued") for t in q["tasks"]]
text = taskq.queue_text(q)
ok(f"queue text: each step's line names it ({text.splitlines()[2:3]})", "; demo, step 2/3 (infer)" in text)

# ---- 6. links and after ----
os.remove(os.path.join(DATA, P.WS_FILE))
SMALL = '[[step]]\ncmd = "a"\nenv = "e1"\n'
SHARED = os.path.join(DATA, "shared", "ds")
write(os.path.join(SHARED, "a.txt"), "aaa")
write(os.path.join(SHARED, "sub", "b.txt"), "bb")
WB = workspace("proj/wb", SMALL, files=(("res/out.txt", "o"),))
WL = workspace("proj/wl", 'after = ["../wb"]\n' + SMALL, files=())
os.symlink(os.path.join(SHARED, "a.txt"), os.path.join(WL, "a.txt"))
os.symlink("../../shared/ds", os.path.join(WL, "ds"))
os.makedirs(os.path.join(WL, "in"))
os.symlink(os.path.join(WB, "res"), os.path.join(WL, "in", "b_res"))
w = ws.load(WL, DATA)
ok(f"load: links to a file and a dir outside and into another workspace are fine, their bytes not counted ({w['links']}, {w['bytes']})",
   w["links"] == {"a.txt": os.path.join(SHARED, "a.txt"), "ds": SHARED, "in/b_res": os.path.join(WB, "res")}
   and w["bytes"] == len('after = ["../wb"]\n' + SMALL) and w["after"] == [WB] and w["linked"] == [WB])
EMPTY_LINK = workspace("proj/empty-internal-target", SMALL, files=())
os.makedirs(os.path.join(EMPTY_LINK, "empty", "nested"))
os.symlink("empty", os.path.join(EMPTY_LINK, "alias"))
rc, out = submit(EMPTY_LINK, "-n")
ok("submit reports an internal link to an empty directory tree instead of retrying its transfer",
   rc == P.EXIT["spec_refused"] and "alias points to the empty dir empty" in out, out)
write(os.path.join(EMPTY_LINK, "empty", "nested", "keep.txt"), "fixture")
rc, out = submit(EMPTY_LINK, "-n")
ok("the same internal link can be submitted once its target has a regular member", rc == 0, out)
write(os.path.join(DATA, "top.txt"), "t")
for i, (what, target, word) in enumerate((("a dangling link", "nowhere.txt", "does not exist"),
                                          ("a link to the workspace root", ".", "holds the workspace"),
                                          ("a link to a dir holding the workspace", os.path.join(DATA, "proj"), "holds the workspace"),
                                          ("a link to a file directly in the data dir", os.path.join(DATA, "top.txt"), "directly in it"))):
    W = workspace(f"proj/lk{i}", SMALL, files=())
    os.symlink(target, os.path.join(W, "x"))
    why = refused(W)
    ok(f"load refuses {what} ({why})", why is not None and word in why)
for i, (after, word) in enumerate((("../nopipe", "not a workspace"), (".", "is this workspace"))):
    why = refused(workspace(f"proj/af{i}", f'after = ["{after}"]\n' + SMALL, files=()))
    ok(f"load refuses after = {after} ({why})", why is not None and word in why)

KL, KB = ws.key_of(WL, 1), ws.key_of(WB, 1)
rc, out = submit(WL)
ok(f"submit: a workspace with after and links is queued; the workspaces its links point into are recorded ({rc} {out.strip()[-100:]})",
   rc == 0 and KL in queue() and json.load(open(os.path.join(WL, P.WS_LINKED))) == [WB])
why = ws.wait_reasons([KL], list(queue().values()), set())
ok(f"waits: the workspace in after has no step done and none queued ({why})",
   why == {KL: f"waiting for {WB} (0/1 steps done; none of its steps is in the hub queue)"})
submit(WB)
why = ws.wait_reasons([KL], list(queue().values()), set())
ok(f"waits: its step is queued ({why})", why == {KL: f"waiting for {WB} (0/1 steps done)"})
why = ws.wait_reasons([KL], list(queue().values()), set(), failed={KB})
ok(f"waits: its step failed over there ({why})", f"waiting for {WB}, whose step 1 failed (0/1 steps done; taskq show {KB})" == why[KL])
mark(WB, 1)
why = ws.wait_reasons([KL], list(queue().values()), {KB})
ok(f"waits: every step done but its copy still has a relay record ({why})", "1/1 steps done; its last copy is not removed" in why[KL])
ok("waits: every step done and no copy left -> sent", ws.wait_reasons([KL], list(queue().values()), set()) == {})
good = open(os.path.join(WL, P.WS_FILE)).read()
write(os.path.join(WL, P.WS_FILE), "[[step]\n")
why = ws.wait_reasons([KL], list(queue().values()), set())
ok("a changed definition cannot add a dependency or hold back an already submitted pipeline", why == {})
write(os.path.join(WB, P.WS_FILE), "[[step]\n")
os.remove(os.path.join(WB, ws.done_rel(1)))
why = ws.wait_reasons([KL], list(queue().values()), set())
ok("a changed prerequisite file cannot remove the original dependency", "0/1 steps done" in why[KL])
mark(WB, 1)
write(os.path.join(WL, P.WS_FILE), good)

write(os.path.join(WB, P.WS_FILE), 'after = ["../wl"]\n' + SMALL)
rc, out = submit(WB, "-n")
ok(f"submit refuses a cycle through after ({rc} {out.strip()})", rc == P.EXIT["spec_refused"] and "cycle" in out and WL in out)
write(os.path.join(WB, P.WS_FILE), SMALL)
WD = workspace("proj/wd", SMALL, files=())
os.symlink(os.path.join(WL, P.WS_FILE), os.path.join(WD, "l_pipe"))
rc, _ = submit(WD)
write(os.path.join(WL, P.WS_FILE), 'after = ["../wb", "../wd"]\n' + SMALL)
rc2, out = submit(WL, "-n")
ok(f"submit refuses a cycle through a link into the other workspace ({rc2} {out.strip()})",
   rc == 0 and rc2 == P.EXIT["spec_refused"] and "cycle" in out and WD in out)
write(os.path.join(WL, P.WS_FILE), good)

sys.path.insert(0, os.path.join(os.path.dirname(HERE), "monitor"))
import hubstate as HS  # noqa: E402
why = f"waiting for {WB} (0/1 steps done)"
HS.put_placement(dict(t=time.time(), keys={KL: why}, by_site={}, sites={}, waits={KL: why}))
r = subprocess.run([os.path.join(os.path.dirname(HERE), "bin", "taskq"), "show", KL], capture_output=True, text=True, env=CLI)
ok(f"taskq show: the last assignment gives the wait reason and says sending is automatic ({(r.stdout + r.stderr).strip()[-400:]})",
   r.returncode == 0 and f"): {why}" in r.stdout and "sent automatically once that clears" in r.stdout)

# ---- 7. the one-command form, vars, no env ----
import spec as S  # noqa: E402
import tomllib  # noqa: E402
WC = os.path.join(DATA, "proj/wc")
write(os.path.join(WC, "run.py"), "print(1)\n")
FC, KC = os.path.join(WC, P.WS_FILE), ws.key_of(WC, 1)
FLAGS = ("--cmd", "python run.py > out.txt", "--gpu", "--env", "e1", "--hours", 2, "--place", "site-res", "--var", "A=1 2", "--var", "B={data}/x")
rc, out = submit(WC, *FLAGS, "-n")
ok(f"submit --cmd -n: shows the pipeline file it would write and the step, writes nothing ({rc} {out.strip()})",
   rc == 0 and f'would write {FC}:\n  [[step]]\n  cmd = "python run.py > out.txt"\n  device = "gpu"\n' in out
   and f"would add {KC} (nice 0): step 1/1, gpu, env e1, place site-res, vars A=1 2,B={{data}}/x, out_gb 1, hours 2;" in out
   and not os.path.exists(FC) and KC not in queue())
rc, out = submit(WC, *FLAGS)
t = queue().get(KC) or {}
ok(f"submit --cmd: writes a one-step pipeline file from the flags, then queues it ({rc} {out.strip()})",
   rc == 0 and f"wrote {FC}" in out and tomllib.load(open(FC, "rb")) == {"step": [dict(
       cmd="python run.py > out.txt", device="gpu", env="e1", hours=2, place=["site-res"], vars={"A": "1 2", "B": "{data}/x"})]}
   and t["params"].get("vars") == {"A": "1 2", "B": "{data}/x"} and t["params"].get("device") == "gpu")
ok("the step's vars reach the spec, {data} left for the executor", S.resolve(P.WS_RECIPE, t["params"])["vars"] == {"A": "1 2", "B": "{data}/x"})
ok("the dir now carries its run description: a plain load reads the step", ws.load(WC, DATA)["steps"][0]["cmd"] == ["python run.py > out.txt"])
text = open(FC).read()
rc, out = submit(WC, "--cmd", "true")
ok(f"submit --cmd refuses a dir with a pipeline file, leaves it as it is ({rc} {out.strip()})",
   rc == P.EXIT["spec_refused"] and "already" in out and "does not overwrite" in out and open(FC).read() == text)
WN = os.path.join(DATA, "proj/wn")
os.makedirs(WN)
rc, out = submit(WN, "--gpu", "--env", "e1")
ok(f"submit refuses step flags without --cmd ({out.strip()})", rc == P.EXIT["spec_refused"] and "--gpu, --env go with --cmd" in out)
rc, out = submit(WN, "--cmd", "true", "-n")
ok(f"submit --cmd without --gpu and --env: a CPU step with no env ({out.strip()})", rc == 0 and "step 1/1, cpu, no env, out_gb 1; true" in out)
for bad, word in ((("--var", "1A=x"), "--var 1A=x"), (("--var", "A"), "--var A"), (("--var", "A={nope}"), "unknown {nope}"),
                  (("--hours", "inf"), "reads back")):
    rc, out = submit(WN, "--cmd", "true", *bad)
    ok(f"submit --cmd refuses {' '.join(bad)}, writes nothing ({out.strip()})",
       rc == P.EXIT["spec_refused"] and word in out and not os.path.exists(os.path.join(WN, P.WS_FILE)))
why = refused(workspace("proj/wv", '[[step]]\ncmd = "a"\nvars = {A = 1}\n'))
ok(f"load refuses a vars value that is not a string ({why})", why is not None and "vars" in why)
W2L = os.path.join(DATA, "proj", "w2l")
os.makedirs(W2L)
r = subprocess.run([os.path.join(os.path.dirname(HERE), "bin", "taskq"), "submit", "w2l", "--cmd", "true", "--env", "w2", "-n"],
                   cwd=os.path.join(DATA, "proj"), capture_output=True, text=True, env=CLI)
ok(f"bin/taskq submit: the value of --env stays as typed though a dir has that name ({r.returncode} {(r.stdout + r.stderr).strip()[-200:]})",
   r.returncode == 0 and "cpu, env w2," in r.stdout)

# ---- 8. explicit TOML files, sequential parameter sweeps, shared directory protection ----
root = workspace("proj/multi", '[[step]]\ncmd="true"\n')
default = os.path.join(root, P.WS_FILE)
sweep = write(os.path.join(root, "sweep.toml"), """
[params]
seed = [1, 2]
variant = ["x", "y"]
prefix = "two words"
[[step]]
name = "train"
cmd = "echo {prefix:q} {seed} {variant} >> result"
progress = "progress_json"
[[step]]
name = "evaluate"
after = ["train"]
cmd = "echo eval-{seed}-{variant} >> result"
[[step]]
name = "report"
after = "evaluate"
gather = true
cmd = "echo report {seed_list:q} {variant_list:q} >> result"
""")
other = write(os.path.join(root, "other.toml"), '[[step]]\ncmd = "echo other"\n')
ok("a directory and its explicit pipeline.toml have the same key, command and preview", submit(root, "-n") == submit(default, "-n"))
keys = [ws.key_of(sweep, i) for i in range(1, 10)]
rc, msg = submit(sweep, "-n")
ok("an explicit file expands all parameter combinations, sequential steps and a single gather, with shell quoting",
   rc == 0 and keys[0] in msg and keys[-1] in msg and "echo 'two words' 1 x" in msg and "report '1 2' 'x y'" in msg
   and not os.path.exists(os.path.join(root, P.WS_DIR)) and keys[0] not in queue(), msg)
r = subprocess.run([os.path.join(os.path.dirname(HERE), "bin", "taskq"), "submit", "sweep.toml", "-n"],
                   cwd=root, capture_output=True, text=True, env=CLI)
ok("bin/taskq submit FILE.toml resolves a relative file and previews the complete chain",
   r.returncode == 0 and keys[0] in r.stdout and keys[-1] in r.stdout, r.stdout + r.stderr)
rc, msg = submit(sweep, "--nice", 17)
row = queue()[keys[0]]
ok("a file has its own key and markers in the shared workspace, including progress in the spec",
   rc == 0 and row["spec"]["ws"] == root and row["spec"]["out"] == "proj/multi"
   and row["spec"]["progress"] == "progress_json" and row["spec"]["done"] == [P.WS_DONE + "/sweep.toml@1"]
   and ws.title(row) == "sweep.toml, step 1/9 (train)", msg)
ok("two files cannot run in the same workspace at the same time",
   all(submit(p)[0] == P.EXIT["refused"] for p in (root, default, other, sweep)))
plan = ws.freeze(other, ws.load(other), DATA)
rc, msg = ws.queue_first(other, plan, plan["steps"][0], 17)
ok("the queue lock rechecks collisions even when both submissions passed their initial checks",
   rc == P.EXIT["refused"] and keys[0] in msg and ws.key_of(other, 1) not in queue(), msg)
dependent = workspace("proj/dependent", 'after = ["../multi/sweep.toml"]\n[[step]]\ncmd = "true"\n')
dep = ws.key_of(dependent, 1)
ok("after accepts another pipeline file and counts its expanded steps",
   "0/9 steps done" in ws.wait_reasons([dep], list(queue().values()), set())[dep])
for i, key in enumerate(keys):
    row = queue()[key]
    assert row["nice"] == 17 and row["params"]["step"] == f"sweep.toml@{i+1}"
    assert ws.key_of(*ws.step_source(root, row["params"]["step"])) == key
    subprocess.run(["bash", "-c", row["spec"]["cmd"]], cwd=root, check=True)
    with patch.object(ws, "relay_keys", return_value={key}):
        assert advance.run(snap()) == ([], {})
    assert advance.run(snap()) == (keys[i + 1:i + 2], {})
expected = [line for seed in (1, 2) for variant in ("x", "y") for line in (f"two words {seed} {variant}", f"eval-{seed}-{variant}")]
ok("later steps follow the submitted TOML and execute in product order; gather once at the end",
   open(os.path.join(root, "result")).read().splitlines() == expected + ["report 1 2 x y"]
   and ws.wait_reasons([dep], list(queue().values()), set()) == {})
ok("one pipeline's done markers do not finish another or pipeline.toml",
   submit(sweep)[0] == P.EXIT["ws_done"] and submit(default, "-n")[0] == 0 and submit(other)[0] == 0 and ws.key_of(other, 1) in queue())
active = ws.key_of(other, 1)
assert ws.wait_reasons([keys[0], active], [], {active}).keys() == {keys[0]}
ok("if an old marker disappears, only one copy may be sent from the directory",
   ws.wait_reasons([keys[0], active], [], set()).keys() == {active}
   and ws.wait_reasons([keys[0]], [dict(queue()[active], state=P.S_CLAIMED)], set()).keys() == {keys[0]})
for body, why in [('params={k=[]}', 'params.k'), ('params={k=[1,[2]]}', 'params.k'),
                  ('params={k=1}\n[[step]]\ncmd="{missing}"', 'unknown {missing}'),
                  ('[[step]]\ncmd="x"\nafter=["later"]', 'earlier step'),
                  ('[[step]]\ncmd="x"\nname="later"', 'duplicate step name'),
                  ('[[step]]\ncmd="x"\ngather=true', 'gather steps must come last'),
                  ('[[step]]\ncmd="x"\nprogress="no_such_reader"', 'unknown progress')]:
    bad = write(os.path.join(root, "bad.toml"), body + '\n[[step]]\nname="later"\ncmd="true"\n')
    rc, msg = submit(bad, "-n")
    ok("a bad pipeline is rejected before queueing: " + why, rc == P.EXIT["spec_refused"] and why in msg, msg)

# Migration reads old plans once, does not requeue work or change the live task.
old = workspace("proj/inflight", SMALL + SMALL)
old1, old2 = (ws.key_of(old, i) for i in (1, 2))
assert submit(old)[0] == 0
db = taskq.ST().conn()
with taskq.Lock():
    db.execute("DELETE FROM meta WHERE k=?", (ws.plan_key(old),))
    db.execute("UPDATE task SET spec=NULL WHERE key=?", (old1,))
mark(old, 1)
tasks = [t for t in taskq.read_tasks() if t["key"] == old1]
did, stuck = advance.run(snap())
ok("a missing plan cannot silently adopt new commands", not did and "self migrate" in str(stuck))
ok("a migration preview is read-only", ws.freeze_existing(tasks, db, dry=True) == ([old], {}) and ws.saved(old) is None)
write(os.path.join(old, "environment.yml"), 'python: "3.12"\n')
migrating_env = ws_env(old, "environment.yml", lock=False)
write(M.spec_path(migrating_env), 'python: "3.12"\n')
bad_lock = M.lock_path(migrating_env, "default")
write(bad_lock, "[]")
with open(bad_lock, "rb") as f:
    malformed = f.read()
write(os.path.join(old, P.WS_FILE), ENVP + SMALL)
_, refusals = ws.freeze_existing(tasks, db)
with open(bad_lock, "rb") as f:
    ok("migration leaves a malformed lock untouched and writes no plan", os.path.basename(bad_lock) in refusals.get(old, "")
       and ws.saved(old) is None and f.read() == malformed, refusals)
write(os.path.join(old, P.WS_FILE), SMALL)
ok("migration refuses an incomplete definition", old in ws.freeze_existing(tasks, db)[1] and ws.saved(old) is None)
write(os.path.join(old, P.WS_FILE), SMALL + SMALL)
ok("migration stores one plan and leaves the existing task unchanged", ws.freeze_existing(tasks, db) == ([old], {})
   and ws.freeze_existing(tasks, db) == ([], {}) and tasks == [t for t in taskq.read_tasks() if t["key"] == old1])
os.remove(os.path.join(old, P.WS_FILE))
ok("old in-flight work continues after migration without reading the original file", advance.run(snap()) == ([old2], {})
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

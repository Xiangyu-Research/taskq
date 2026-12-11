#!/usr/bin/env python3
"""Tests for ws.py (workspaces, hub side): the testdata config, the store is local (the hub entry), its data dir is a temp dir; the hub
queue is a temp state dir and taskq.py add really runs.
  1. key round trip; a step's commands survive step_cmd (braces too), run one after another, and write the done marker only when all
     exit 0;
  2. load: a good pipeline file (defaults filled, size counted, .taskq left out); refused: unknown field, wrong type, no steps, empty
     cmd, broken TOML, no pipeline file, a link inside, bad characters in a name inside or in the path, the data dir itself or a dir
     directly in it;
  3. submit: -n changes nothing; the first step without a done marker is queued (out_gb from the workspace size, nice kept); refused
     while a step is in the queue and not done, when every step is done, and for a broken workspace; quiet_min, hours and resumable
     become params, hours above every allowed executor's job time limit warns; bin/taskq makes a relative dir absolute;
  4. advance: the next step is queued only when the step is done, its copy has no relay record and the next key is not held or queued;
     dry only reports; a broken or shortened pipeline file -> a ws:pipeline problem, nothing queued;
  5. status, show --spec and the queue text name the step as "<label>, step i/n".
    python3 queue/test_ws.py
"""
import contextlib
import io
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402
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
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = ws.submit([str(a) for a in argv])
    return rc, out.getvalue() + err.getvalue()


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
why = refused(W)
ok(f"load refuses: a link inside ({why})", why is not None and "link" in why and "copy the file into the workspace" in why)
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

# ---- 3. submit ----
K1, K2, K3 = (ws.key_of(W1, i) for i in (1, 2, 3))
rc, out = submit(W1, "--nice", 5, "-n")
ok(f"submit -n: says what it would add, adds nothing ({rc} {out.strip()})",
   rc == 0 and out.startswith(f"would add {K1} (nice 5): step 1/3, gpu, env e1, res gpus=1, out_gb 1; python train.py {{x}} && rm -f ckpt")
   and not queue())
rc, out = submit(W1, "--nice", 5)
q = queue()
t = q.get(K1) or {}
ok(f"submit: step 1 queued with its nice, params and out_gb from the size ({rc} {out.strip()})",
   rc == 0 and list(q) == [K1] and t.get("nice") == 5 and t.get("recipe") == P.WS_RECIPE
   and t["params"].get("ws") == W1 and str(t["params"].get("out_gb")) == "1" and t["params"].get("out") == "proj/w1"
   and t["params"].get("device") == "gpu" and t["params"].get("label") == "demo")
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
   rc == 0 and "taskq submit: warning: step 1 (train) needs about 80 h, longer than one job may run on site-slurm (72 h), site-slurm2 (72 h)" in out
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
done, stuck = ws.advance(snap(), relay=set())
ok("advance: step 1 not done -> nothing", done == [] and stuck == {})
mark(W1, 1)
s = snap()
ok("step 1's done marker -> the hub queue sees it done", s["taskq"][HUB]["tasks"][0]["state"] == P.S_DONE)
done, stuck = ws.advance(s, relay={K1})
ok("advance: done but the copy still has a relay record -> nothing", done == [] and stuck == {} and list(queue()) == [K1])
say = []
done, stuck = ws.advance(s, dry=True, say=say, relay=set())
ok(f"advance dry: would queue, changes nothing ({say})", done == [f"would queue {K2}"] and say[0].startswith(f"would queue {K2} (nice 5): step 2/3 (infer)")
   and list(queue()) == [K1])
good = open(os.path.join(W1, P.WS_FILE)).read()
write(os.path.join(W1, P.WS_FILE), good + "bogus = 1\n")
done, stuck = ws.advance(s, relay=set())
ok(f"advance: broken pipeline file -> ws:pipeline problem, nothing queued ({stuck})",
   done == [] and list(stuck) == [P.alert_id("ws", "pipeline", K1)] and "bogus" in stuck[P.alert_id("ws", "pipeline", K1)] and list(queue()) == [K1])
write(os.path.join(W1, P.WS_FILE), '[[step]]\ncmd = "a"\nenv = "e1"\n')
done, stuck = ws.advance(s, relay=set())
ok("advance: pipeline file shortened to one step -> ws:pipeline problem", done == [] and list(stuck) == [P.alert_id("ws", "pipeline", K1)])
write(os.path.join(W1, P.WS_FILE), good)
say = []
done, stuck = ws.advance(s, say=say, relay=set())
q = queue()
t2 = q.get(K2) or {}
ok(f"advance: step 2 queued at the same nice ({done} {stuck} {say})",
   done == [K2] and stuck == {} and say[0].startswith(f"queued {K2}") and t2.get("nice") == 5
   and t2["params"].get("env") == ["e1", "e2"] and t2["params"].get("name") == "infer")
ok("advance: next pass, step 2 already queued -> nothing", ws.advance(snap(), relay=set()) == ([], {}))
mark(W1, 2)
mark(W1, 3)
ok("advance: the last step done -> nothing", ws.advance(snap(), relay=set())[0] == [K3] and ws.advance(snap(), relay=set()) == ([], {}))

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

fixture.finish()

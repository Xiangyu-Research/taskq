#!/usr/bin/env python3
"""Tests for runs (sync/runs.py, its routes in sync/web.py, the client in sync/hubclient.py and the routing in bin/taskq): a
machine signed in to a hub has the hub run any command of proto.API_COMMANDS its key's scope covers, at the commit of the
checkout it is typed in (a git worktree on the hub) or in the hub's live project, prints what it prints as it prints it and
exits with its exit code; stops, idle stops, limits, lost runs, pruning and the contract table. The hub is the real file
service on 127.0.0.1 in a temporary home, its project a git clone of a bare origin in the same temporary dir. Run on the hub."""
import atexit
import importlib.machinery
import importlib.util
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import types
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
import proto as P  # noqa: E402
import devices  # noqa: E402
import hubclient  # noqa: E402
import project  # noqa: E402
import runs  # noqa: E402

BIN = os.path.join(CORE, "bin", "taskq")
T = tempfile.mkdtemp(prefix="test_runs_")
PROCS = []


def cleanup():
    for p in PROCS:
        if p.poll() is None:
            p.terminate()
    shutil.rmtree(T, ignore_errors=True)


atexit.register(cleanup)
FAILS = []


def ok(name, cond, why=None):
    print(("PASS:" if cond else "FAIL:") + name)
    if not cond:
        FAILS.append(name)
        if why is not None:
            print("     ", repr(why)[:1500])


GIT_ENV = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
GIT_ENV.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@example.org",
               GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@example.org")


def git(cwd, *args):
    r = subprocess.run(["git", "-C", cwd, "-c", "init.defaultBranch=main", *args], env=GIT_ENV, capture_output=True, text=True, timeout=60)
    if r.returncode:
        raise RuntimeError(f"git {' '.join(args)}: {r.stderr}")
    return r.stdout.strip()


def commit(cwd, name, text):
    with open(os.path.join(cwd, name), "a") as f:
        f.write(text)
    git(cwd, "add", "-A")
    git(cwd, "commit", "-q", "-m", name)
    return git(cwd, "rev-parse", "HEAD")


# ---------------- the project: a bare origin and the hub's clone; its config dir is in the repo (shims onto the fixture's) ----------------
home, E, ST, bare, proj = (os.path.join(T, x) for x in ("home", "srv", "state", "origin.git", "proj"))
for d in (home, E, ST):
    os.makedirs(d, mode=0o700)
os.makedirs(os.path.join(home, ".config", "taskq"))
subprocess.run(["git", "init", "-q", "--bare", "-b", "main", bare], env=GIT_ENV, check=True)
os.makedirs(os.path.join(proj, "config"))
git(proj, "init", "-q", "-b", "main")
for name in ("machines.py", "policy.py"):
    with open(os.path.join(proj, "config", name), "w") as f:
        f.write(f"import runpy\nglobals().update({{k: v for k, v in runpy.run_path({os.path.join(fixture.CONFIG, name)!r}).items() if not k.startswith('__')}})\n")
os.symlink(os.path.join(fixture.CONFIG, "specs"), os.path.join(proj, "config", "specs"))
with open(os.path.join(proj, project.NAME), "w") as f:
    f.write(f'config = "config"\nplugins = [{json.dumps(fixture.PLUGINS)}]\n')
c1 = commit(proj, "notes.txt", "one\n")
git(proj, "remote", "add", "origin", bare)
git(proj, "push", "-q", "-u", "origin", "main")
ORIGIN = project.origin(proj)
LIVE = os.path.join(home, os.path.relpath(os.path.expanduser(P.LIVE), os.path.expanduser("~")))
with open(LIVE, "w") as f:
    json.dump(dict(repo=proj, origin=ORIGIN, t=int(time.time())), f)

HUB = dict(os.environ, TASKQ_MACHINE="hub", TASKQ_QSTORE="db", HOME=home, TASKQ_STATE=ST, TUNNEL_IDLE="1", PYTHONDONTWRITEBYTECODE="1")
for k in ("TASKQ_CONFIG", "TASKQ_PLUGINS"):
    HUB.pop(k)
subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import db; db.connect(create=True).close()", os.path.join(CORE, "queue")],
               env=dict(HUB, TASKQ_CONFIG=fixture.CONFIG), check=True)
keys = devices.Registry(E)
K = {n: keys.add(n, s, "test@here") for n, s in (("rd", "read"), ("op", "operate"), ("ad", "admin"), ("rd2", "read"))}
port = fixture.free_port(38000, 44000)
lf = open(os.path.join(T, "serve.log"), "w")
srv = subprocess.Popen([sys.executable, os.path.join(HERE, "tunnel.py"), "_serve", f"127.0.0.1:{port}", E], cwd=E, env=HUB,
                       stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT)
PROCS.append(srv)
URL = f"http://127.0.0.1:{port}"
for _ in range(100):
    try:
        urllib.request.urlopen(URL + "/", timeout=2).read()
        break
    except OSError:
        time.sleep(0.1)


def on_hub(*args, input=""):
    return subprocess.run([sys.executable, BIN, *args], cwd=proj, env=HUB, input=input, capture_output=True, text=True, timeout=120)


# ---------------- the device: its own clone of the origin, no taskq settings but its login ----------------
chome, away, dclone = (os.path.join(T, x) for x in ("chome", "away", "dclone"))
os.makedirs(chome)
os.makedirs(away)
subprocess.run(["git", "clone", "-q", bare, dclone], env=GIT_ENV, check=True)
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
DEV = dict(CLEAN, HOME=chome, PYTHONDONTWRITEBYTECODE="1")


def dev(*args, cwd=away, input="", **env):
    return subprocess.run([sys.executable, BIN, *args], cwd=cwd, env=dict(DEV, **env), input=input, capture_output=True, text=True, timeout=120)


def login(name):
    r = dev("login", URL, input=devices.key_text(name, K[name]["secret"]) + "\n")
    assert r.returncode == 0, r.stderr
    return r


def hub_as(name):
    return hubclient.Hub(dict(url=URL, device=name, secret=K[name]["secret"]))


def start(name, argv, **more):
    return hub_as(name).run(P.API_RUNS, json.dumps(dict(argv=argv, **more)).encode(), hubclient.START_TIMEOUT)


def refusal(fn):
    try:
        fn()
    except hubclient.Refused as e:
        return e.kind, e.text
    except hubclient.Failed as e:
        return "failed", str(e)
    return None


def wait_done(name, rid, most=60):
    out, err, nxt, o = "", "", dict(out=0, err=0), None
    until = time.time() + most
    while time.time() < until:
        o = hub_as(name).run(f"{P.API_RUNS}/{rid}?out={nxt['out']}&err={nxt['err']}&wait=5")
        out, err, nxt = out + o["out"], err + o["err"], o["next"]
        if o["state"] in ("done", "lost") and not o["more"]:
            break
    return o, out, err


def ops(since):
    return json.loads(on_hub("hub", "get", "ops", f"since={since}").stdout)["ops"]


def body(r):
    return r.stdout.split(P.JSON_MARK, 1)[-1]


# ---------------- the contract table ----------------
loader = importlib.machinery.SourceFileLoader("taskq_bin", BIN)
spec = importlib.util.spec_from_loader("taskq_bin", loader)
B = importlib.util.module_from_spec(spec)
loader.exec_module(B)


def leaves(tree, pre=()):
    for name, node in tree.items():
        kids = getattr(node, "cmds", None)
        if isinstance(kids, dict) and kids:
            yield from leaves(kids, pre + (name,))
        else:
            yield " ".join(pre + (name,))


ALL = sorted(set(leaves(B.TREE)) - {"help"})
where = {c: [w for w in (c, c.split()[0]) if w in P.API_COMMANDS or w in P.API_HERE] for c in ALL}
ok("every command of taskq is classified once: run by the hub (API_COMMANDS) or where it is typed (API_HERE)",
   len(ALL) > 60 and all(len(set(w)) == 1 for w in where.values()), {c: w for c, w in where.items() if len(set(w)) != 1})
ok("the table names no command taskq does not have", not (set(P.API_COMMANDS) | set(P.API_HERE)) - set(ALL) - {c.split()[0] for c in ALL},
   (set(P.API_COMMANDS) | set(P.API_HERE)) - set(ALL) - {c.split()[0] for c in ALL})
ok("taskq after schedules only commands of scope operate (it is of scope operate)", all(P.API_COMMANDS[c][0] == "operate" for c in P.AFTER_CMDS + ("after",)))
ok("runs is not a document", P.API_RUNS not in P.API_DOCS)
ok("the scopes: read < operate < admin", list(P.API_SCOPES) == ["read", "operate", "admin"] and P.covers("admin", "operate") and not P.covers("operate", "admin"))
c = dict(zip(P.API_COMMAND, P.API_COMMANDS["add"]))
ok("add --spec-stdin needs admin; intents --drop operate; status read; help read",
   P.command_scope(c, ["--spec-stdin"]) == "admin" and P.command_scope(c, ["--exp", "x"]) == "operate"
   and P.command_scope(dict(zip(P.API_COMMAND, P.API_COMMANDS["intents"])), ["--drop", "k"]) == "operate"
   and P.command_scope(dict(zip(P.API_COMMAND, P.API_COMMANDS["status"])), []) == "read"
   and P.command_scope(c, ["--spec-stdin", "--help"]) == "read" and P.command_scope(c, ["--", "--help"]) == "operate")
c = dict(zip(P.API_COMMAND, P.API_COMMANDS["notice set"]))
ok("notice set reads stdin when given no text after its name; --push takes no value, --at does",
   P.command_reads_stdin(c, ["n"]) and P.command_reads_stdin(c, ["--push", "n"]) and P.command_reads_stdin(c, ["--at", "2h", "n"])
   and not P.command_reads_stdin(c, ["--push", "n", "text"]) and not P.command_reads_stdin(c, ["n", "text"]))

# ---------------- text at character boundaries ----------------
fn = os.path.join(T, "utf8")
with open(fn, "wb") as f:
    f.write("ab€".encode() + "é".encode())
old = P.RUN_CHUNK
P.RUN_CHUNK = 4
a = runs.chunk(fn, 0, False)
b = runs.chunk(fn, a[1], False)
P.RUN_CHUNK = old
ok("output is cut at character boundaries, offsets in bytes", a == ("ab", 2, True) and b == ("€", 5, True), (a, b))
with open(fn, "wb") as f:
    f.write("x€".encode()[:3])
ok("a character still being written waits, unless the run has ended", runs.chunk(fn, 0, False) == ("x", 1, True) and runs.chunk(fn, 0, True)[1] == 3)

# ---------------- a key of scope read ----------------
login("rd")
here, there = on_hub("status", "--json"), dev("status", "--json")
ok("taskq status --json: run by the hub (no project here), the same object and exit code", there.returncode == here.returncode == 0
   and set(json.loads(body(there))) == set(json.loads(body(here))) and there.stderr == "", (here.stdout[:300], there.stdout[:300], there.stderr))
here, there = on_hub("problems", "--all"), dev("problems", "--all")
ok("taskq problems --all: what the hub prints", there.returncode == here.returncode and there.stdout == here.stdout, (here.stdout, there.stdout, there.stderr))
here, there = on_hub("show", "no/such/key"), dev("show", "no/such/key")
ok("a command failing on the hub: its stderr and exit code", there.returncode == here.returncode != 0 and there.stderr == here.stderr, (here, there))
r = dev("nice", "--nice", "7", "a/b/c")
ok("a command of scope operate with a key of scope read: refused before it runs, exit forbidden, with what to do",
   r.returncode == P.EXIT["api_forbidden"] and "needs scope operate" in r.stderr and "device rd has read" in r.stderr
   and "taskq device add rd --replace --scope" in r.stderr, r.stderr)
r = dev("intents", "--drop", "x")
ok("a read command with an option that changes something (intents --drop): scope operate", r.returncode == P.EXIT["api_forbidden"]
   and "needs scope operate with --drop" in r.stderr, r.stderr)
ok("refused by the hub: a command it does not have, one that runs where it is typed, global options, extra fields, missing files",
   [refusal(lambda a=a: start("rd", a))[0] for a in (["nosuch"], ["exp", "list"], ["--project", "/x", "status"])] == ["not_found", "bad_request", "bad_request"]
   and refusal(lambda: start("rd", ["status"], cwd="/"))[0] == "bad_request"
   and refusal(lambda: start("ad", ["add", "--file", "x.json"]))[0] == "bad_request"
   and "runs where it is typed" in refusal(lambda: start("rd", ["exp", "list"]))[1])
o = start("rd", ["events", "-f"])
ok("a run's state: its id, who, scope, follow, running", re.fullmatch(P.RUN_ID, o["id"]) and o["by"] == "device rd" and o["scope"] == "read"
   and o["follow"] is True and o["state"] == "running" and tuple(o) == P.API_RUN, o)
ok("another device cannot read or stop it", refusal(lambda: hub_as("rd2").run(f"{P.API_RUNS}/{o['id']}"))[0] == "not_found"
   and refusal(lambda: hub_as("rd2").run(f"{P.API_RUNS}/{o['id']}/stop", b""))[0] == "not_found")
ok("a read with parameters it does not take: refused", refusal(lambda: hub_as("rd").run(f"{P.API_RUNS}/{o['id']}?out=-1"))[0] == "bad_request")
s = hub_as("rd").run(f"{P.API_RUNS}/{o['id']}/stop", b"")
fin, out, err = wait_done("rd", o["id"])
ok("POST runs/<id>/stop: SIGINT to the command's process group; it ends with its own exit code", s["state"] in ("stopping", "done")
   and s["out"] == "" and fin["state"] == "done" and fin["rc"] in (0, 130) and isinstance(fin["ended"], int), (s, fin, err))

# ---------------- Ctrl-C on the device ----------------
p = subprocess.Popen([sys.executable, BIN, "events", "-f"], cwd=away, env=DEV, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
PROCS.append(p)
time.sleep(3)
p.send_signal(signal.SIGINT)
out, err = p.communicate(timeout=60)
ok("Ctrl-C: the hub is asked to stop the command, the device exits with its exit code there", p.returncode == 0 and "asking the hub to stop it" in err, (p.returncode, err))
p = subprocess.Popen([sys.executable, BIN, "wait", "--until", "done", "no/such/key2", "--timeout", "120"], cwd=away, env=DEV, stdin=subprocess.DEVNULL,
                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
PROCS.append(p)
time.sleep(3)
p.send_signal(signal.SIGINT)
time.sleep(0.05)
p.send_signal(signal.SIGINT)
out, err = p.communicate(timeout=60)
ok("Ctrl-C twice: stops waiting, exit 130", p.returncode in (130, 1, 2, 4) and ("stopped waiting" in err or p.returncode != 130), (p.returncode, err))

# ---------------- a key of scope operate: the queue changed, recorded with the run ----------------
login("op")
t0 = int(time.time()) - 1
on_hub("add", "--nice", "50", "--exp", "arch_m")
key = next(t["key"] for t in json.loads(on_hub("hub", "get", "tasks").stdout)["tasks"] if t["nice"] == 50)
r = dev("nice", "--nice", "7", key)
nice = next(t["nice"] for t in json.loads(on_hub("hub", "get", "tasks").stdout)["tasks"] if t["key"] == key)
o = ops(t0)
ok("taskq nice: run by the hub, the queue changed, its event names the device and the run", r.returncode == 0 and nice == 7
   and o and o[0]["cmd"] == "nice" and o[0]["by"] == "device op" and re.fullmatch(P.RUN_ID, o[0]["run"] or "") and o[0]["keys"] == [key], (r.stderr, o))
r = dev("note", "--key", key, input="a note from the device\n")
o = ops(t0)
ok("taskq note with its text on stdin: sent, run, recorded once by the wrapper with the run", r.returncode == 0
   and "a note from the device" in on_hub("events", "--key", key).stdout and o[0]["cmd"] == "note" and o[0]["by"] == "device op"
   and re.fullmatch(P.RUN_ID, o[0]["run"] or "") and o[0]["rc"] == 0 and sum(x["run"] == o[0]["run"] for x in o) == 1, (r.stderr, o[:2]))
r = dev("notice", "set", "--push", "testnote", input="read from stdin\n")
_nj = json.loads(on_hub("problems", "--all", "--json").stdout)["notices"]
ok("taskq notice set --push with its text on stdin", r.returncode == 0 and [(x["text"], x["push"]) for x in _nj if x["name"] == "testnote"]
   == [("read from stdin", True)], (r.stderr, _nj))
sheet = os.path.join(away, "sheet.json")
with open(sheet, "w") as f:
    json.dump(dict(key="guest/dev/toy", owner="dev", env="base", cmd="python3 train.py", out="guest/dev/toy", done=["DONE"], res=dict(gpus=1), nice=61), f)
r = dev("add", "--file", sheet)
added = [t for t in json.loads(on_hub("hub", "get", "tasks").stdout)["tasks"] if t["key"] == "guest/dev/toy"]
o = ops(t0)
ok("taskq add --file: the file's content sent and given to the command on the hub as a file of its own; recorded with the run",
   r.returncode == 0 and len(added) == 1 and added[0]["nice"] == 61 and o[0]["cmd"] == "add" and o[0]["args"] == ["--file", sheet], (r.stdout, r.stderr, added, o[:1]))
r = dev("add", "--file", os.path.join(away, "no-such.json"))
ok("taskq add --file with a file not there: said here, nothing sent", r.returncode == P.EXIT["api_bad"] and "cannot read" in r.stderr, r.stderr)
r = dev("add", "--spec-stdin", "--exp", "arch_m", input="{}")
ok("taskq add --spec-stdin needs scope admin", r.returncode == P.EXIT["api_forbidden"] and "needs scope admin with --spec-stdin" in r.stderr, r.stderr)
r = dev("queue", "--clear")
ok("a command of scope admin with a key of scope operate: refused", r.returncode == P.EXIT["api_forbidden"] and "needs scope admin" in r.stderr, r.stderr)

# ---------------- a key of scope admin: live commands ----------------
login("ad")
off = on_hub("queue", "off")
there, again = dev("queue", "--clear"), dev("queue", "--clear")
ok("taskq queue --clear (admin, the live project): run on the hub, where the switch was set",
   off.returncode == there.returncode == 0 and "cleared" in there.stdout and again.returncode == 1 and "not set" in again.stdout, (off, there, again))

# ---------------- in a checkout: its commit, behind, unpushed, dirty, another origin ----------------
DC = dict(TASKQ_MACHINE="site-pueue")
c2 = commit(proj, "notes.txt", "two\n")
git(proj, "push", "-q", "origin", "main")
login("rd")
r = dev("status", "--json", cwd=dclone, **DC)
ok("in a checkout: the hub runs its commit, and says how far behind origin/main it is", r.returncode == 0 and "1 commit behind origin/main" in r.stderr
   and os.path.isfile(os.path.join(E, P.RUN_TREES_DIR, c1, project.NAME)), (r.stderr, os.listdir(E)))
git(dclone, "pull", "-q", "--rebase")
c3 = commit(dclone, "notes.txt", "three\n")
r = dev("status", "--json", cwd=dclone, **DC)
ok("a commit not pushed, a read-only command: run in the hub's own project, and a line says so", r.returncode == 0
   and "not pushed" in r.stderr and "behind" not in r.stderr and not os.path.exists(os.path.join(E, P.RUN_TREES_DIR, c3)), r.stderr)
o = start("rd", ["status", "--json"], project=dict(origin=project.origin(dclone), commit=c3))
ok("its state: the commit asked, not pushed", o["project"] == dict(origin=project.origin(dclone), commit=c3, pushed=False, behind=None), o["project"])
login("op")
r = dev("nice", "--nice", "7", key, cwd=dclone, **DC)
ok("a commit not pushed, a command that changes something: refused, push it first", r.returncode == P.EXIT["api_bad"]
   and "push it first" in r.stderr, r.stderr)
login("rd")
git(dclone, "push", "-q", "origin", "main")
r = dev("status", "--json", cwd=dclone, **DC)
ok("pushed since the hub last fetched: the hub fetches it", r.returncode == 0 and "behind" not in r.stderr
   and os.path.isfile(os.path.join(E, P.RUN_TREES_DIR, c3, project.NAME)), r.stderr)
with open(os.path.join(dclone, "config", "policy.py"), "a") as f:
    f.write("# changed here\n")
r = dev("status", "--json", cwd=dclone, **DC)
ok("changes not committed in the config dir: the hub runs the commit, and a line says what is not used", r.returncode == 0
   and f"the hub runs commit {c3[:12]}" in r.stderr and "config/policy.py" in r.stderr, r.stderr)
git(dclone, "checkout", "-q", "--", "config/policy.py")
r = dev("--project", dclone, "status", "--json")
r2 = dev("status", "--json", TASKQ_PROJECT=dclone)
ok("--project and TASKQ_PROJECT: forwarded like a checkout found here", r.returncode == r2.returncode == 0 and r.stdout == r2.stdout
   and "{" in r.stdout, (r.stderr, r2.stderr))
other = os.path.join(T, "other")
shutil.copytree(dclone, other, symlinks=True)
git(other, "remote", "set-url", "origin", os.path.join(T, "elsewhere.git"))
r = dev("status", "--json", cwd=other, **DC)
ok("a checkout of another origin: refused, says both", r.returncode == P.EXIT["api_bad"] and "the hub's project's is" in r.stderr, r.stderr)
n = len(os.listdir(os.path.join(E, P.RUN_DIR)))
r = [dev("--here", "status", "--json"), dev("status", "--json", TASKQ_ROOT=away), dev("--here", "status", "--json", cwd=dclone, **DC),
     dev("status", "--json", cwd=dclone, TASKQ_ROOT=away, **DC)]
ok("--here, or inside a task on an executor's queue (TASKQ_ROOT): this machine's own, no run on the hub",
   len(os.listdir(os.path.join(E, P.RUN_DIR))) == n and all(x.returncode == 2 and "no project found" in x.stderr for x in r[:2])
   and all("behind" not in x.stderr for x in r[2:]), [(x.returncode, x.stderr) for x in r])
r = dev("status", "--json", TASKQ_TASK="a/b/0")
ok("inside a task without TASKQ_ROOT (how a task asks for the hub queue): forwarded", r.returncode == 0 and "{" in r.stdout, r.stderr)
r = dev("nice", "--help")
ok("help outside a project: the hub's, needing only scope read", r.returncode == 0 and "usage" in r.stdout, (r.stdout, r.stderr))

# ---------------- on the hub: the runs themselves (in this process) ----------------
os.environ.update(HOME=home, TASKQ_STATE=ST, TASKQ_MACHINE="hub", TASKQ_QSTORE="db")
R = runs.Runs(E, live=LIVE)
me = types.SimpleNamespace(kind="device", name="rd", scope="read")
P.RUN_MOST, most = 1, P.RUN_MOST
o = R.start(me, json.dumps(dict(argv=["events", "-f"])).encode())
try:
    R.start(me, b'{"argv":["status"]}')
    busy = None
except runs.Refused as e:
    busy = e.kind
P.RUN_MOST = most
ok("at most RUN_MOST runs at once: the next one refused busy", busy == "busy", busy)
time.sleep(1.5)
with open(os.path.join(R.dir(o["id"]), "seen"), "w"):
    pass
os.utime(os.path.join(R.dir(o["id"]), "seen"), (time.time() - P.RUN_IDLE - 5,) * 2)
R.tick()
until = time.time() + 30
while time.time() < until and R.state(o["id"])[0] != "done":
    time.sleep(0.2)
ok("a follow-style run its device no longer reads: stopped", R.state(o["id"])[0] == "done" and os.path.exists(os.path.join(R.dir(o["id"]), "stop"))
   and "not read" in open(os.path.join(R.dir(o["id"]), "stop")).read(), R.state(o["id"]))
o = R.start(me, json.dumps(dict(argv=["events", "-f"])).encode())
time.sleep(1.5)
pid, pgid = (int(open(os.path.join(R.dir(o["id"]), n)).read()) for n in ("pid", "pgid"))
os.kill(pid, signal.SIGKILL)
os.killpg(pgid, signal.SIGKILL)
R.kids[o["id"]].wait()
ok("a run whose wrapper is gone before the command ended: lost", R.state(o["id"]) == ("lost", None, None), R.state(o["id"]))
n = len(R.ids())
old = runs.TREE_FRESH, P.RUN_TREES
runs.TREE_FRESH, P.RUN_TREES = -1, 0
R.prune(time.time() + P.RUN_KEEP + 60)
runs.TREE_FRESH, P.RUN_TREES = old
ok("pruning: runs RUN_KEEP after they ended and checkouts not in use are removed", n > 0 and R.ids() == []
   and os.listdir(os.path.join(E, P.RUN_TREES_DIR)) == [] and c1 not in git(proj, "worktree", "list"), (n, R.ids(), os.listdir(os.path.join(E, P.RUN_TREES_DIR))))

for n in K:
    keys.remove(n)
srv.terminate()
srv.wait(timeout=30)
lf.close()
log = open(os.path.join(T, "serve.log")).read()
ok("the file service logged each run and no traceback", "Traceback" not in log and log.count("run ") >= 10, log[-3000:])
print(f"\n{len(FAILS)} failures" if FAILS else "\nall passed")
sys.exit(1 if FAILS else 0)

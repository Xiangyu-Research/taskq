#!/usr/bin/env python3
"""Tests for sync/hubclient.py and its routing in bin/taskq: a machine signed in to a hub (taskq login, logout) has the hub's
file service (the real one, on 127.0.0.1, in the fixture project) run its commands (runs: sync/test_runs.py) and prints what
the hub prints; what a key of scope operate changes, and who did what; when it does not ask; what it says when the answer
cannot be used (stand-in servers). Run on the hub."""
import atexit
import email.utils
import getpass
import http.server
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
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
import relay_bundle  # noqa: E402
import web  # noqa: E402

BIN = os.path.join(CORE, "bin", "taskq")
T = tempfile.mkdtemp(prefix="test_hubclient_")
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


# ---------------- the hub: its project, queue and file service ----------------
home, proj, E, ST = (os.path.join(T, x) for x in ("home", "proj", "srv", "state"))
os.makedirs(os.path.join(home, ".config", "taskq"))
os.makedirs(proj)
os.mkdir(E, 0o700)
os.mkdir(ST, 0o700)
_conf = web.project.load(fixture.FIX)
for _k in ("config", "plugins", "experiments", "bundle", "code_dirs", "env_script"):
    if isinstance(_conf.get(_k), str):
        _conf[_k] = os.path.join(fixture.FIX, _conf[_k])
    elif _conf.get(_k):
        _conf[_k] = [os.path.normpath(os.path.join(fixture.FIX, x)) for x in _conf[_k]]
with open(os.path.join(proj, web.project.NAME), "w") as f:
    f.write(web.project.dump(_conf))
with open(os.path.join(home, os.path.relpath(os.path.expanduser(P.LIVE), os.path.expanduser("~"))), "w") as f:
    json.dump(dict(repo=proj, origin=None, t=int(time.time())), f)
HUB = dict(os.environ, TASKQ_MACHINE="hub", TASKQ_QSTORE="db", HOME=home, TASKQ_STATE=ST, TUNNEL_IDLE="1", PYTHONDONTWRITEBYTECODE="1")
subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import db; db.connect(create=True).close()", os.path.join(CORE, "queue")],
               env=HUB, check=True)
keys = devices.Registry(E)
mac = keys.add("mac", "read", "test@here")
port = fixture.free_port(32000, 38000)
with open(os.path.join(T, "serve.log"), "w") as lf:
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


def on_hub(*args):
    return subprocess.run([sys.executable, BIN, *args], cwd=proj, env=HUB, capture_output=True, text=True, timeout=120)


# ---------------- the device: no project, no taskq settings but its login ----------------
chome, away = os.path.join(T, "chome"), os.path.join(T, "away")
os.makedirs(chome)
os.makedirs(away)
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
DEV = dict(CLEAN, HOME=chome, PYTHONDONTWRITEBYTECODE="1")
LOGIN = os.path.join(chome, os.path.relpath(os.path.expanduser(P.LOGIN), os.path.expanduser("~")))


def dev(*args, cwd=away, input=None, **env):
    return subprocess.run([sys.executable, BIN, *args], cwd=cwd, env=dict(DEV, **env), input=input, capture_output=True, text=True, timeout=120)


r = dev("login")
ok("not signed in: taskq login says so and how", r.returncode == 1 and "not signed in to a hub" in r.stderr and "taskq device add" in r.stderr, r.stderr)
r = dev("status")
ok("not signed in and no project: as before", r.returncode == 2 and "no project found" in r.stderr, r.stderr)
r = dev("login", URL, input=devices.key_text("mac", mac["secret"]) + "\n")
ok("taskq login <url> with the key on stdin: checked with the hub, then kept, readable by this account only",
   r.returncode == 0 and f"signed in to {URL} as device mac, scope read." in r.stdout and os.stat(LOGIN).st_mode & 0o777 == 0o600
   and os.stat(os.path.dirname(LOGIN)).st_mode & 0o777 == 0o700
   and {k: v for k, v in json.load(open(LOGIN)).items() if k != "t"} == dict(url=URL, device="mac", secret=mac["secret"]), (r.stdout, r.stderr))
r = dev("login")
ok("taskq login: the hub and device, and that the hub still takes the key", r.returncode == 0 and f"signed in to {URL} as device mac" in r.stdout
   and "the hub takes the key (scope read)" in r.stdout, (r.stdout, r.stderr))

# ---------------- what the hub prints ----------------
for args in (["status"], ["status", "--all"]):
    here, there = on_hub(*args), dev(*args)
    ok(f"taskq {' '.join(args)}: the same as on the hub (but the clock in the first line), the same exit code",
       there.returncode == here.returncode and there.stdout.splitlines()[1:] == here.stdout.splitlines()[1:] and there.stdout.count("\n") > 3
       and there.stderr == "", (here.stdout, there.stdout, there.stderr))
here, there = on_hub("problems"), dev("problems")
ok("taskq problems: the same as on the hub", there.returncode == here.returncode == 0 and there.stdout == here.stdout and "as of the health check" in there.stdout,
   (here.stdout, there.stdout, there.stderr))
tasks = json.loads(dev("hub", "get", "tasks").stdout)
key = tasks["tasks"][0]["key"]
word = key.split("/")[-1]
here, there = on_hub("status", word), dev("status", word)
ok("taskq status <words>: the same as on the hub", there.returncode == here.returncode == 0 and there.stdout.splitlines()[1:] == here.stdout.splitlines()[1:]
   and key in there.stdout, (here.stdout, there.stdout))
here, there = on_hub("show", key), dev("show", key)
ok("taskq show <key>: the hub's page", there.returncode == here.returncode == 0 and there.stdout == here.stdout and key in there.stdout, (here.stdout, there.stdout, there.stderr))
here, there = on_hub("show", key, "--json"), dev("show", key, "--json")
ok("taskq show <key> --json: the same object", there.returncode == 0 and json.loads(there.stdout.split(P.JSON_MARK, 1)[-1])["why"]
   == json.loads(here.stdout.split(P.JSON_MARK, 1)[-1])["why"] and there.stdout.startswith(P.JSON_MARK), (here.stdout[:500], there.stdout[:500]))
here, there = on_hub("show", "no/such/key"), dev("show", "no/such/key")
ok("taskq show for a key the hub does not know: what the hub says, its exit code", there.returncode == here.returncode != 0
   and there.stderr == here.stderr and there.stdout == here.stdout, (here.returncode, here.stderr, there.returncode, there.stderr))
r = dev("hub", "get", "index")
o = json.loads(r.stdout)
ok("taskq hub get: the hub's document as it sent it, on one line", r.returncode == 0 and tuple(o) == P.API_INDEX and r.stdout.count("\n") == 1
   and [d["name"] for d in o["documents"]] == list(P.API_DOCS), r.stdout[:500])
ok("taskq hub get with parameters, and the hub's refusals with its exit codes",
   [(x.returncode, json.loads(x.stdout)["error"]["kind"]) for x in (dev("hub", "get", "nosuch"), dev("hub", "get", "task"), dev("hub", "get", "task", "key"),
                                                                     dev("hub", "get", "task", "key=a", "key=b"), dev("hub", "get", "Bad!"))]
   == [(P.EXIT["api_none"], "not_found"), (P.EXIT["api_bad"], "bad_request")] + [(P.EXIT["api_bad"], "bad_request")] * 2 + [(P.EXIT["api_none"], "not_found")]
   and json.loads(dev("hub", "get", "task", f"key={key}").stdout)["key"] == key)
here, there = on_hub("hub", "get"), dev("hub", "get")
ok("taskq hub get without a document: the usage on stderr, exit bad_request, as on the hub", there.returncode == here.returncode == P.EXIT["api_bad"]
   and there.stdout == "" and there.stderr.startswith("usage: taskq hub get <document>"), (here.stderr, there.stderr))
with open(os.path.join(T, "broken"), "w") as f:
    f.write("{}")
r = [dev(*a) for a in (["show", "--help"], ["problems", "-h"], ["hub", "get", "--help"])]
ok("help for a command with no project here: the hub's, as it prints it there",
   [x.returncode for x in r] == [0] * 3 and r[0].stdout.startswith("usage: taskq show") and r[1].stdout.startswith("usage: taskq problems")
   and "documents:" in r[2].stdout and all(f"  {n} " in r[2].stdout for n in P.API_DOCS), [(x.stdout[:200], x.stderr) for x in r])
r = dev("status", "--help", TASKQ_LOGIN=os.path.join(T, "broken"))
ok("help bin/taskq holds itself: this machine's own (it needs neither the hub nor a good login)",
   r.returncode == 0 and "On a machine signed in to a hub" in r.stdout, (r.stdout[:200], r.stderr))

# ---------------- when it does not ask ----------------
r = [(on_hub(*a), dev(*a)) for a in (["problems", "--all"], ["problems", "--json"], ["events", "-n", "3"])]
ok("other forms: run by the hub too, the same output and exit code",
   all(x.returncode == y.returncode == 0 and x.stdout == y.stdout for x, y in r), [(x.stdout[:200], y.stdout[:200], y.stderr) for x, y in r])
r = [dev("--here", "status"), dev("status", TASKQ_ROOT=away)]
ok("--here, or inside a task on its executor's queue (TASKQ_ROOT): this machine's own",
   all(x.returncode == 2 and "no project found" in x.stderr for x in r), [(x.returncode, x.stdout[:200], x.stderr) for x in r])
r = dev("status", TASKQ_TASK="x/y/0")
ok("inside a task without TASKQ_ROOT (a task asking for the hub queue): the hub's answer", r.returncode == 0
   and r.stdout.splitlines()[1:] == on_hub("status").stdout.splitlines()[1:], r.stderr)
r = [dev("--project", away, "status"), dev("status", TASKQ_PROJECT=away)]
ok("--project or TASKQ_PROJECT naming a dir that is no project: said here", all(x.returncode == 2 and "has no" in x.stderr for x in r), [x.stderr for x in r])
here = on_hub("status", "--json")
r = dev("status", cwd=proj, TASKQ_MACHINE="hub", TASKQ_QSTORE="db", TASKQ_STATE=ST)
ok("in a project on its own hub: the hub's own status, without a word about the login", r.returncode == here.returncode and "asking the hub" not in r.stderr
   and r.stdout.splitlines()[1:] == on_hub("status").stdout.splitlines()[1:], (r.stdout, r.stderr))
r = dev("status", cwd=proj, TASKQ_MACHINE="site-pueue")
ok("in a project on another machine: run by the hub, and said so on stderr", r.returncode == 0
   and f"{proj} is not a git checkout with an origin and a commit: the hub runs it in its own project" in r.stderr
   and r.stdout.splitlines()[1:] == on_hub("status").stdout.splitlines()[1:], (r.stdout, r.stderr))

# ---------------- changes ----------------
def task_of(k, ask=None):
    return next(t for t in json.loads((ask or on_hub)("hub", "get", "tasks").stdout)["tasks"] if t["key"] == k)


def ops(since):
    return json.loads(dev("hub", "get", "ops", f"since={since}").stdout)["ops"]


t0 = int(time.time()) - 1
on_hub("add", "--nice", "50", "--exp", "arch_m")
key = next(t["key"] for t in json.loads(on_hub("hub", "get", "tasks").stdout)["tasks"] if t["nice"] == 50)
nice0 = 50
r = dev("nice", "--nice", "7", key)
ok("a key of scope read: a change refused, exit forbidden, with what to do on the hub and here", r.returncode == P.EXIT["api_forbidden"]
   and "taskq device add mac --replace --scope operate" in r.stderr and f"taskq login {URL}" in r.stderr and r.stdout == "", r.stderr)
opk = keys.add("ops", "operate", "test@here")
r = dev("login", URL, input=devices.key_text("ops", opk["secret"]) + "\n")
ok("a key of scope operate: the login says which commands the hub now runs", r.returncode == 0 and "scope operate" in r.stdout
   and re.search(r"the hub runs taskq's \d+ hub commands of scope read, operate typed here \(not those of scope admin\)", r.stdout), r.stdout)
here, there = on_hub("nice", "--nice", "7", "-n", key), dev("nice", "--nice", "7", "-n", key)
ok("taskq nice -n: what the hub prints, the same exit code; a dry run changes nothing and is not recorded",
   there.returncode == here.returncode == 0 and there.stdout == here.stdout and key in there.stdout and task_of(key)["nice"] == nice0 and ops(t0) == [],
   (here.stdout, there.stdout, there.stderr))
r = dev("nice", "--nice", "7", key)
ok("taskq nice: run by the hub; the queue read right after (here too) shows the new nice", r.returncode == 0 and key in r.stdout
   and task_of(key, dev)["nice"] == task_of(key)["nice"] == 7,
   (r.stdout, r.stderr))
r = [dev("stop", "--why", "a test from a device", key), dev("resume", key), dev("retry", key)]
here = [on_hub("stop", "--why", "a test from a device", key), on_hub("resume", key), on_hub("retry", key)]
ok("taskq stop, resume and retry: run by the hub, printing what they print there (run there again from the same state), the same exit codes",
   [x.returncode for x in r] == [x.returncode for x in here] == [0] * 3 and [x.stdout for x in r] == [x.stdout for x in here],
   [(x.stdout, x.stderr, y.stdout) for x, y in zip(r, here)])
here, there = on_hub("nice", "--nice", "7", "-n", "no/such/key"), dev("nice", "--nice", "7", "no/such/key")
ok("a change that fails on the hub: its message on stderr, its exit code", there.returncode == here.returncode != 0 and there.stderr == here.stderr
   and there.stdout == here.stdout, (here.returncode, here.stderr, there.returncode, there.stderr))
r = dev("nice", key)
ok("a command line the command does not take: the usage, exit bad_request, nothing changed", r.returncode == 2 and "usage: taskq nice" in r.stderr
   and "--nice" in r.stderr, r.stderr)
o = ops(t0)
ok("taskq hub get ops: who changed what, newest first, with its arguments, exit code and keys (here: the hub's own commands too)",
   [(x["cmd"], x["by"], x["keys"]) for x in o] == [("nice", "device ops", ["no/such/key"]), ("retry", f"{getpass.getuser()}@{socket.gethostname().split('.')[0]}", [key]),
                                                      ("resume", o[1]["by"], [key]), ("stop", o[1]["by"], [key]), ("retry", "device ops", [key]),
                                                      ("resume", "device ops", [key]), ("stop", "device ops", [key]), ("nice", "device ops", [key])]
   and o[0]["rc"] != 0 and all(x["rc"] == 0 for x in o[1:]) and o[-1]["args"][:2] == ["--nice", "7"] and o[-1]["text"] == "taskq nice --nice 7 by device ops"
   and o[-2]["text"] == "taskq stop --why 'a test from a device' by device ops", o)
ok("taskq show <key>: the changes among its events", "taskq nice --nice 7 by device ops" in dev("show", key).stdout)
on_hub("nice", "--nice", str(nice0), key)
r = [dev(a, "--help", cwd=proj, TASKQ_MACHINE="site-pueue", TASKQ_LOGIN=os.path.join(T, "broken")) for a in P.OP_SELF]
ok("help for these commands in a project: this machine's own (no answer and no good login needed)",
   [x.returncode for x in r] == [0] * len(P.OP_SELF) and all(x.stdout.startswith(f"usage: taskq {a}") for x, a in zip(r, P.OP_SELF))
   and "--dry-run" in r[0].stdout, [(x.stdout[:300], x.stderr) for x in r])
r = dev("login", URL, input=devices.key_text("mac", mac["secret"]) + "\n")
keys.remove("ops")

# ---------------- answers that cannot be used ----------------
MODE = {}
PROXY_PAGE = b"<html><title>504: Gateway time-out</title>cloudflare</html>"


class Fake(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        m = MODE["now"]
        nonce = devices.CRED_RE.fullmatch(self.headers.get("Authorization") or "").group(3)
        body = b'{"api":1,"caller":{"kind":"device","name":"mac","scope":"read"}}'
        if m == "skew":
            self.send_response_only(401)
            self.send_header("Date", email.utils.formatdate(time.time() - 3600, usegmt=True))
            self.send_header("WWW-Authenticate", P.DEVICE_AUTH)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        status = {"redirect": 302, "unsigned_401": 401, "proxy": 504, "other_api": 404}.get(m, 200)
        self.send_response(status)
        if m == "redirect":
            self.send_header("Location", "https://auth.example.org/?rd=x")
        sig = {"signed": nonce, "old": "0" * 32, "other_api": nonce}.get(m)
        if m == "proxy":
            body = PROXY_PAGE
        if m == "other_api":
            body = b'{"version":1,"error":{"kind":"not_found","text":"nothing at /device/api/v9/"}}'
        if sig:
            self.send_header(P.DEVICE_SIG, devices.reply_sig(mac["secret"], "mac", sig, status, body))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if MODE["now"] == "drop":
            self.close_connection = True
            return
        if MODE["now"] == "html":
            body = b"<html>sign in</html>"
            nonce = devices.CRED_RE.fullmatch(self.headers.get("Authorization") or "").group(3)
            self.send_response(200)
            self.send_header(P.DEVICE_SIG, devices.reply_sig(mac["secret"], "mac", nonce, 200, body))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if MODE["now"] == "proxy":
            self.send_response(504)
            self.send_header("Content-Length", str(len(PROXY_PAGE)))
            self.end_headers()
            self.wfile.write(PROXY_PAGE)
            return
        body = b'{"version":1,"error":{"kind":"not_allowed","text":"POST is not taken here"}}'
        self.send_response(405)
        self.send_header("Allow", "GET, HEAD")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


fake = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Fake)
threading.Thread(target=fake.serve_forever, daemon=True).start()
FURL = f"http://127.0.0.1:{fake.server_address[1]}"
FLOGIN = os.path.join(T, "fake_login.json")
with open(os.open(FLOGIN, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
    json.dump(dict(url=FURL, device="mac", secret=mac["secret"], t=1), f)
said = {}
for m in ("signed", "unsigned", "old", "html", "redirect", "unsigned_401", "skew", "proxy", "other_api"):
    MODE["now"] = m
    said[m] = dev("problems", TASKQ_LOGIN=FLOGIN) if m == "html" else dev("login", TASKQ_LOGIN=FLOGIN)
ok("a stand-in that signs for the request is taken (this test's own check)", said["signed"].returncode == 0, said["signed"].stderr)
ok("a hub that knows no such API version: update both", said["other_api"].returncode == 1
   and "speaks another version of the hub API than this machine" in said["other_api"].stderr, said["other_api"].stderr)
ok("an answer without the hub's signature for this request is not used: none, or one made for another request",
   all(said[m].returncode == 1 and "is not signed by the hub for this request" in said[m].stderr for m in ("unsigned", "old")), [said[m].stderr for m in ("unsigned", "old")])
ok("a signed answer that is not a JSON object: said", said["html"].returncode == 1 and "is not a JSON object" in said["html"].stderr, said["html"].stderr)
ok("sent on to a sign-in page: names where, and that the proxy must pass /device/", said["redirect"].returncode == 1
   and "sends /device/ on to https://auth.example.org/?rd=x" in said["redirect"].stderr, said["redirect"].stderr)
ok("refused: what to do on the hub and here", said["unsigned_401"].returncode == 1 and "does not take this key of device mac" in said["unsigned_401"].stderr
   and f"taskq device add mac --replace; here: taskq login {FURL}" in said["unsigned_401"].stderr, said["unsigned_401"].stderr)
ok("refused with the hub's clock far off: says the clock is the matter", said["skew"].returncode == 1 and re.search(r"clock is 360[0-9] s ahead of the hub's", said["skew"].stderr),
   said["skew"].stderr)
ok("a proxy's own error page in place of the hub's answer: says so, and that the hub is down or slow", said["proxy"].returncode == 1
   and f"no answer from the hub at {FURL}: something in front of it answered HTTP 504 instead" in said["proxy"].stderr
   and "may have run" not in said["proxy"].stderr, said["proxy"].stderr)
for m in ("older", "drop", "proxy"):
    MODE["now"] = m
    said[m] = dev("stop", key, TASKQ_LOGIN=FLOGIN)
ok("a run refused unsigned with 405: the hub speaks another version of the hub API, update both", said["older"].returncode == 1
   and "speaks another version of the hub API than this machine" in said["older"].stderr and "taskq self update there, then here" in said["older"].stderr,
   said["older"].stderr)
ok("a run whose start is not answered: it may have run all the same, and where to look", said["drop"].returncode == 1
   and "the hub may have run it all the same (taskq hub get ops lists what ran)" in said["drop"].stderr, said["drop"].stderr)
ok("a start answered by a proxy's error page: it may have run all the same", said["proxy"].returncode == 1
   and "answered HTTP 504 instead" in said["proxy"].stderr and "the hub may have run it all the same" in said["proxy"].stderr, said["proxy"].stderr)
fake.shutdown()
fake.server_close()
r = dev("status", TASKQ_LOGIN=FLOGIN)
ok("nothing listening: cannot reach the hub, exit 1", r.returncode == 1 and f"taskq status: cannot reach the hub at {FURL}" in r.stderr, r.stderr)
r = dev("stop", key, TASKQ_LOGIN=FLOGIN)
ok("a run with nothing listening: not sent, so nothing ran", r.returncode == 1 and f"taskq stop: cannot reach the hub at {FURL}" in r.stderr
   and "may have run" not in r.stderr, r.stderr)
os.chmod(FLOGIN, 0o644)
r = dev("status", TASKQ_LOGIN=FLOGIN)
ok("a login others can read is not used", r.returncode == 1 and "not readable by this account only" in r.stderr, r.stderr)
with open(FLOGIN, "w") as f:
    f.write("{}")
os.chmod(FLOGIN, 0o600)
r = dev("status", TASKQ_LOGIN=FLOGIN)
ok("a file that is not a login is not used", r.returncode == 1 and "is not a taskq login" in r.stderr, r.stderr)

# ---------------- taskq login refusals; another key; logout ----------------
ok("taskq login refuses an address that is not a hub's: plain http to another machine, a path, a user, not a URL",
   all(dev("login", u, input="x\n").returncode == 2 for u in ("http://example.org", URL + "/device/", "https://u@example.org", "example.org", "https://")))
before = open(LOGIN).read()
r = dev("login", URL, input="tq1.mac.short\n")
ok("taskq login refuses text that is not a key, and keeps the login", r.returncode == 2 and "not a device key" in r.stderr and open(LOGIN).read() == before, r.stderr)
r = dev("login", URL, input=devices.key_text("mac", "Z" * 43) + "\n")
ok("taskq login with a key the hub does not take: refused there, the login kept", r.returncode == 1 and "does not take this key of device mac" in r.stderr
   and open(LOGIN).read() == before, r.stderr)
pc = keys.add("pc", "read", "test@here")
r = dev("login", URL, input=devices.key_text("pc", pc["secret"]) + "\n")
ok("taskq login as another device: says which login it replaces", r.returncode == 0 and f"(instead of {URL} as device mac)" in r.stdout
   and json.load(open(LOGIN))["device"] == "pc", r.stdout)
keys.remove("pc")
r = dev("status")
ok("a key revoked on the hub: refused, with what to do", r.returncode == 1 and "does not take this key of device pc" in r.stderr, r.stderr)
r = dev("logout")
ok("taskq logout: the login gone, and the key named that the hub still knows", r.returncode == 0 and not os.path.exists(LOGIN)
   and f"signed out of {URL} (device pc)" in r.stdout and "taskq device rm pc" in r.stdout, r.stdout)
r = dev("logout")
ok("taskq logout again: nothing to do", r.returncode == 0 and "not signed in to a hub" in r.stdout, r.stdout)
r = dev("status")
ok("signed out: as before", r.returncode == 2 and "no project found" in r.stderr, r.stderr)

# ---------------- an executor's bundle: no client in it ----------------
B = os.path.join(T, "bundle")
for f in relay_bundle.RUNTIME:
    os.makedirs(os.path.join(B, os.path.dirname(f)), exist_ok=True)
    shutil.copy2(os.path.join(CORE, f), os.path.join(B, f))
shutil.copy2(FLOGIN, LOGIN)
r = subprocess.run([sys.executable, os.path.join(B, "bin", "taskq"), "status"], cwd=away, env=DEV, capture_output=True, text=True, timeout=120)
ok("a copy without the client (an executor's bundle) with a login there: its own status, as before", r.returncode == 2 and "no project found" in r.stderr, r.stderr)

keys.remove("mac")
srv.terminate()
print(f"\n{len(FAILS)} failures" if FAILS else "\nall passed")
sys.exit(1 if FAILS else 0)

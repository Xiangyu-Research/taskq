#!/usr/bin/env python3
"""Tests for sync/web.py: the hub API over HTTP and the console page on the file service (127.0.0.1 stands in for the front
proxy). Run on the hub."""
import atexit
import gzip
import http.client
import http.server
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
import proto as P  # noqa: E402
import tunnel  # noqa: E402
import web  # noqa: E402

T = tempfile.mkdtemp(prefix="test_web_")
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


def bad(query):
    try:
        web.parameters(query)
    except ValueError as e:
        return str(e)
    return None


# ---------------- the query ----------------
ok("parameters: none for an empty query; names and values decoded (UTF-8, + is a space) in the order given",
   web.parameters("") == [] and web.parameters("key=a%2Fb%2F1&n=%E4%B8%AD&s=a+b&e=") == [("key", "a/b/1"), ("n", "中"), ("s", "a b"), ("e", "")])
ok("parameters: refused with the reason: a field without =, a name that is not one, a repeat, a value too long, one that cannot "
   "be printed, bytes that are not UTF-8, too many",
   "cannot be read" in bad("key") and "not a parameter name" in bad("Key=1") and "given twice" in bad("k=1&k=2")
   and "longer than" in bad("k=" + "a" * (P.API_PARAMS[1] + 1)) and bad("k=" + "a" * P.API_PARAMS[1]) is None and "cannot be printed" in bad("k=a%00b")
   and bad("k=%ff") is not None and "cannot be read" in bad("&".join(f"k{i}=1" for i in range(P.API_PARAMS[0] + 1)))
   and bad("&".join(f"k{i}=1" for i in range(P.API_PARAMS[0]))) is None)

# ---------------- answers: made by a command, kept for a while ----------------
FAKE = os.path.join(T, "fake.py")
RUNS = os.path.join(T, "runs")
with open(FAKE, "w") as f:
    f.write('''import json, os, sys, time
name, p = sys.argv[1], dict(a.split("=", 1) for a in sys.argv[2:])
def mark(c):
    with open(%r, "a") as f:
        f.write(c)
def err(kind, text):
    print(json.dumps(dict(version=1, error=dict(kind=kind, text=text))))
mark("s")
code = 0
if name in ("echo", "slow", "big"):
    time.sleep(float(p.get("t", 0)))
    print("a line before the document")
    sys.stdout.flush()
    sys.stdout.buffer.write(json.dumps(dict(version=1, argv=sys.argv[1:], cwd=os.getcwd(), project=[k for k in %r if k in os.environ],
                                            pad="x" * (5000 if name == "big" else 0)), ensure_ascii=False).encode() + b"\\n")
elif name == "gone":
    err("not_found", "no such thing")
    code = 4
elif name == "bad":
    err("bad_request", "wrong")
    code = 2
elif name == "crash":
    sys.stderr.write("Traceback (most recent call last):\\nValueError: boom\\n")
    code = 1
elif name == "usage":
    sys.stderr.write("usage: taskq hub get <document>\\n")
    code = 2
elif name == "liar":
    err("not_found", "but it exits with 0")
elif name == "odd":
    err("teapot", "short and stout")
    code = 3
elif name == "text":
    print("not json")
mark("e")
sys.exit(code)
''' % (RUNS, web.project.REBASE))
CMD = [sys.executable, FAKE]


def runs(reset=True):
    try:
        with open(RUNS) as f:
            s = f.read()
    except OSError:
        s = ""
    if reset and s:
        os.unlink(RUNS)
    return s


def body(a):
    return json.loads(a.raw)


def kind(a):
    return (a.status, body(a)["error"]["kind"]) if "error" in body(a) else (a.status, None)


D = os.path.join(T, "srv")
os.mkdir(D, 0o700)
logs = []
os.environ["TASKQ_PROJECT"] = "/somewhere/else"
docs = web.Documents(D, CMD, logs.append)
a = docs.get("echo", [("key", "a/b/1"), ("n", "中")])
ok("a document: the command's last output line as it is, made in the file service's dir with the document and its parameters "
   "as arguments and without this process's project variables (the command finds the hub's live project itself)",
   a.status == 200 and a.raw == a.raw.strip() and body(a)["argv"] == ["echo", "key=a/b/1", "n=中"] and os.path.samefile(body(a)["cwd"], D)
   and body(a)["project"] == [] and a.gz is None, a)
del os.environ["TASKQ_PROJECT"]
ok("kept: the same document and parameters again within API_CACHE come from memory, in whatever order the parameters are given",
   docs.get("echo", [("n", "中"), ("key", "a/b/1")]) is a and runs() == "se")
b = docs.get("echo", [("key", "a/b/2"), ("n", "中")])
ok("kept by parameters: another value is another document", b is not a and body(b)["argv"][1] == "key=a/b/2" and runs() == "se")
docs.slots[("echo", (("key", "a/b/1"), ("n", "中")))][1] -= P.API_CACHE
ok("made again once it is API_CACHE old", docs.get("echo", [("key", "a/b/1"), ("n", "中")]) is not a and runs() == "se")
big = docs.get("big", [])
ok("an answer over 1 KB is also kept compressed", big.gz is not None and gzip.decompress(big.gz) == big.raw and len(big.raw) > 5000)
runs()
g = docs.get("gone", [])
ok("a refusal the command prints is passed on with its kind's status, and kept like any answer",
   kind(g) == (404, "not_found") and body(g) == dict(version=P.API_VERSION, error=dict(kind="not_found", text="no such thing"))
   and tuple(body(g)) == P.API_ERROR and docs.get("gone", []) is g and runs() == "se" and kind(docs.get("bad", [])) == (400, "bad_request"))
c = docs.get("crash", [])
ok("a command that fails without such an object: failed, with its exit code and last error line, and a line in the log",
   kind(c) == (500, "failed") and "exit 1" in body(c)["error"]["text"] and "ValueError: boom" in body(c)["error"]["text"]
   and any("crash" in x and "ValueError: boom" in x for x in logs), (body(c), logs))
ok("failed too: exit 2 without an object (a usage message is not a bad request), an object with exit 0, a kind that is not one, "
   "output that is not JSON", [kind(docs.get(n, [])) for n in ("usage", "liar", "odd", "text")] == [(500, "failed")] * 4)
web.P.API_TIMEOUT = 0.4
t = docs.get("slow", [("t", "5")])
web.P.API_TIMEOUT = 60
ok("a document not made within API_TIMEOUT: timeout", kind(t) == (504, "timeout") and "0.4 s" in body(t)["error"]["text"], body(t))
ok("every refusal status is the one proto.API_ERRORS gives its kind",
   all(body(web.refusal(k, "x"))["error"]["kind"] == k and web.refusal(k, "x").status == s for k, s in P.API_ERRORS.items()))
runs()
got = []
ts = [threading.Thread(target=lambda: got.append(docs.get("slow", [("t", "0.5")]))) for _ in range(6)]
[x.start() for x in ts]
[x.join() for x in ts]
ok("requests for a document being made wait for it: made once, the same answer for all", runs() == "se" and len(got) == 6 and all(x is got[0] for x in got))
web.P.API_BUILDS = 1
one = web.Documents(D, CMD)
ts = [threading.Thread(target=one.get, args=("slow", [("t", "0.2"), ("i", str(i))])) for i in range(3)]
[x.start() for x in ts]
[x.join() for x in ts]
web.P.API_BUILDS = 4
ok("at most API_BUILDS documents are made at once; the others wait their turn", runs() == "sesese")
web.P.API_KEPT = 2
few = web.Documents(D, CMD)
k1, k2, k3 = (few.get("echo", [("i", str(i))]) for i in range(3))
ok("at most API_KEPT answers are kept: with every place fresh, a further document is made each time it is asked for",
   len(few.slots) == 2 and few.get("echo", [("i", "0")]) is k1 and few.get("echo", [("i", "1")]) is k2 and runs() == "sesese"
   and few.get("echo", [("i", "2")]) is not k3 and runs() == "se")
for s in few.slots.values():
    s[1] -= P.API_CACHE
k3 = few.get("echo", [("i", "2")])
ok("a place is free again once its answer is API_CACHE old", few.get("echo", [("i", "2")]) is k3 and list(few.slots) == [("echo", (("i", "2"),))])
web.P.API_KEPT = 64
runs()

# ---------------- the front proxy record ----------------
R = os.path.join(T, "rec")
os.mkdir(R, 0o700)
said = []
front = web.Front(R, said.append)
ok("no record: no front proxy, said once in the log; taking away what is not there changes nothing",
   front() == frozenset() and front() == frozenset() and len(said) == 1 and "off" in said[0] and web.record(R, ()) is False and os.listdir(R) == [])
ok("record: the addresses, sorted and once each, in proto.UI_FRONT, readable by this account only; the same addresses again change nothing",
   web.record(R, ("10.0.0.2", "10.0.0.1", "10.0.0.2")) is True and web.record(R, ["10.0.0.1", "10.0.0.2"]) is False
   and json.load(open(os.path.join(R, P.UI_FRONT))) == dict(proxies=["10.0.0.1", "10.0.0.2"]) and os.listdir(R) == [P.UI_FRONT]
   and os.stat(os.path.join(R, P.UI_FRONT)).st_mode & 0o777 == 0o600)
ok("the file service sees a changed record at its next look, and says so", front() == {"10.0.0.1", "10.0.0.2"} and len(said) == 2 and "10.0.0.1, 10.0.0.2" in said[1])
web.record(R, ("10.0.0.3",))
ok("replaced", front() == {"10.0.0.3"} and len(said) == 3)
ok("taken away: the record is gone and so are the proxies", web.record(R, ()) is True and os.listdir(R) == [] and front() == frozenset() and "off" in said[-1])
with open(os.path.join(R, P.UI_FRONT), "w") as f:
    f.write("{not json")
ok("a record that cannot be read names nobody, and is written over", front() == frozenset() and web.record(R, ("10.0.0.1",)) is True and front() == {"10.0.0.1"})


# ---------------- over HTTP ----------------
def serve(d, gate):
    port = fixture.free_port(26000, 32000)
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", port), tunnel.handler(tunnel.Registry(d), tunnel.server_key(d), None, gate))
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return port


def ask(port, path, method="GET", **headers):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=90)
    try:
        c.request(method, path, body=b"x=1" if method in ("POST", "PUT") else None, headers=headers)
        r = c.getresponse()
        return r.status, r.read(), {k: v for k, v in r.getheaders() if k not in ("Date", "Server")}
    finally:
        c.close()


def err(r):
    try:
        o = json.loads(r[1])
    except ValueError:
        return r[0], None
    return (r[0], o["error"]["kind"]) if tuple(o) == P.API_ERROR and o["version"] == P.API_VERSION else (r[0], None)


U, API = P.UI_PREFIX, P.UI_PREFIX + P.API_PATH
USER = {P.UI_USER_HEADER: "alice"}
port = serve(D, web.Gateway(D, CMD))
NONE = ask(port, "/nothing/here")
ok("no record yet: nothing under the mount, signed-in header or not, and a browser at the root is not sent on",
   [ask(port, U + n, **USER) for n in ("", "app.js", P.API_PATH, P.API_PATH + "echo")] == [NONE] * 4 and NONE[:2] == (404, b"")
   and ask(port, "/", Accept="text/html")[:2] == (200, b"ok"))
web.record(D, ("127.0.0.1",))
s, page, h = ask(port, U, **USER)
ok("the record names this address: the page for a signed-in person, without a restart; never stored, and allowed to load only its own files",
   s == 200 and b"<title>taskq</title>" in page and h["Content-Type"].startswith("text/html") and h["Cache-Control"] == "no-store"
   and "default-src 'none'" in h["Content-Security-Policy"] and h["X-Frame-Options"] == "DENY" and h["X-Content-Type-Options"] == "nosniff")
ok("the page's script and style sheet, each with its type",
   [(r[0], r[2]["Content-Type"].split(";")[0]) for r in (ask(port, U + n, **USER) for n in ("app.js", "style.css"))] == [(200, "text/javascript"), (200, "text/css")])
s, b_, h = ask(port, U.rstrip("/") + "?x=1", **USER)
ok("the mount without its closing slash is sent to the page", (s, b_, h["Location"]) == (302, b"", U))
s, b_, h = ask(port, API, **USER)
ok("hello: the API version and who the caller is, as the front proxy names them",
   s == 200 and json.loads(b_) == dict(api=P.API_VERSION, caller=dict(kind="person", name="alice")) and tuple(json.loads(b_)) == P.API_HELLO
   and tuple(json.loads(b_)["caller"]) == P.API_CALLER and json.loads(b_)["caller"]["kind"] in P.API_CALLERS and h["Content-Type"].startswith("application/json"))
runs()
s, b_, h = ask(port, API + "echo?key=a%2Fb%2F1&n=%E4%B8%AD", **USER)
ok("a document: its parameters from the query", s == 200 and json.loads(b_)["argv"] == ["echo", "key=a/b/1", "n=中"] and h["Content-Type"].startswith("application/json")
   and "Content-Encoding" not in h and runs() == "se")
ok("a query that cannot be taken: bad_request with the reason, and no document is made",
   err(ask(port, API + "echo?key", **USER)) == (400, "bad_request") and err(ask(port, API + "echo?k=1&k=2", **USER)) == (400, "bad_request")
   and "given twice" in json.loads(ask(port, API + "echo?k=1&k=2", **USER)[1])["error"]["text"] and runs() == "")
ok("the command's refusals and failures arrive with their status and the same object",
   [err(ask(port, API + n, **USER)) for n in ("gone", "bad", "crash")] == [(404, "not_found"), (400, "bad_request"), (500, "failed")])
plain = ask(port, API + "big", **USER)
s, z, h = ask(port, API + "big", **USER, **{"Accept-Encoding": "gzip, br"})
ok("compressed for a caller that takes gzip", s == 200 and h.get("Content-Encoding") == "gzip" and gzip.decompress(z) == plain[1] and h["Vary"] == "Accept-Encoding"
   and int(h["Content-Length"]) == len(z) < len(plain[1]))
s, b_, h = ask(port, API + "big", "HEAD", **USER)
ok("HEAD: what GET answers, without the body", (s, b_, h["Content-Length"]) == (200, b"", str(len(plain[1]))) and ask(port, U, "HEAD", **USER)[:2] == (200, b""))
r = [ask(port, p, m, **USER) for p in (API + "echo", API, U, U + "app.js") for m in ("POST", "PUT")]
ok("another method on a route: not_allowed, naming the methods it takes",
   [err(x) for x in r] == [(405, "not_allowed")] * 8 and all(x[2]["Allow"] == "GET, HEAD" for x in r))
ok("only the routes exist: any other path under the mount is the file service's plain 404, whatever the method",
   [ask(port, p, **USER) for p in (U + "nope", U + "index.html", U + "app.js/", U + "../serve.key", U + "%2e%2e/serve.key", U + "/", U + "./", "/%75i/", "/UI/",
                                   U + "api", U + "api/", API.rstrip("/"), U + "api/v2/echo", API + "Echo", API + "echo/", API + "echo/x", API + "%65cho")] == [NONE] * 17
   and [ask(port, U + "nope", m, **USER) for m in ("POST", "PUT", "HEAD")] == [NONE] * 3)
ok("nobody signed in (no header, or an empty one): the same plain 404 on every route and for every method",
   [ask(port, U + n) for n in ("", "app.js", P.API_PATH, P.API_PATH + "echo")] == [NONE] * 4 and ask(port, U.rstrip("/")) == NONE
   and ask(port, U, **{P.UI_USER_HEADER: "  "}) == NONE and [ask(port, API + "echo", m) for m in ("POST", "PUT", "HEAD")] == [NONE] * 3)
s, b_, h = ask(port, "/", Accept="text/html,application/xhtml+xml")
ok("a browser at the root, through the front proxy, is sent to the page (where the proxy asks who it is)", (s, h["Location"]) == (302, U))
nonce = "n" * 32
ok("transfers and agents see the root as before: plain ok, and the challenge is answered even when html is accepted",
   ask(port, "/")[1] == b"ok" and ask(port, "/", Accept="*/*")[1] == b"ok"
   and ask(port, "/", Accept="text/html", **{tunnel.CHALLENGE_HEADER: nonce})[1].split()[:2] == [b"ok", str(tunnel.LEVEL).encode()])
src, tok = os.path.join(T, "src"), "t" * 24
os.makedirs(os.path.join(src, "ui"))
with open(os.path.join(src, "ui", "app.js"), "wb") as f:
    f.write(b"hello")
with open(os.path.join(D, tok + ".json"), "w") as f:
    json.dump(dict(files={"ui/app.js": [5, 0, 0o644]}, src=src, dst=None, pid=os.getpid()), f)
ok("a transfer's file whose name falls under the mount is still the transfer's: a request with a session token never reaches the web side",
   ask(port, U + "app.js", **{tunnel.TOKEN_HEADER: tok})[:2] == (200, b"hello") and ask(port, U + "app.js", **USER)[1] != b"hello"
   and ask(port, U + "app.js", **USER, **{tunnel.TOKEN_HEADER: "x" * 24})[:2] == (404, b""))
os.unlink(os.path.join(D, tok + ".json"))
web.record(D, ("10.9.9.9",))
ok("the record names another address: requests from here find nothing, header or not, and are not sent on from the root",
   [ask(port, U + n, **USER) for n in ("", P.API_PATH, P.API_PATH + "echo")] == [NONE] * 3 and ask(port, "/", Accept="text/html", **USER)[:2] == (200, b"ok"))
web.record(D, ())
ok("the record taken away: no web side", ask(port, U, **USER) == NONE)

# ---------------- the real thing: file service, taskq hub get, the hub's live project ----------------
home, proj, E = os.path.join(T, "home"), os.path.join(T, "proj"), os.path.join(T, "real")
os.makedirs(os.path.join(home, ".config", "taskq"))
os.makedirs(proj)
os.mkdir(E, 0o700)
with open(os.path.join(proj, web.project.NAME), "w") as f:
    f.write(f"config = {json.dumps(fixture.CONFIG)}\nplugins = [{json.dumps(fixture.PLUGINS)}]\n")
with open(os.path.join(home, os.path.relpath(os.path.expanduser(P.LIVE), os.path.expanduser("~"))), "w") as f:
    json.dump(dict(repo=proj, origin=None, t=int(time.time())), f)
web.record(E, ("127.0.0.1",))
eport = fixture.free_port(26000, 32000)
env = dict(os.environ, TASKQ_MACHINE="hub", TASKQ_QSTORE="db", HOME=home, TASKQ_STATE=os.path.join(T, "state"), TUNNEL_IDLE="1")
with open(os.path.join(E, "serve.log"), "w") as lf:
    real = subprocess.Popen([sys.executable, os.path.join(HERE, "tunnel.py"), "_serve", f"127.0.0.1:{eport}", E], cwd=E, env=env,
                            stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT)
PROCS.append(real)


def up(port):
    for _ in range(100):
        try:
            if ask(port, "/")[0] == 200:
                return True
        except OSError:
            time.sleep(0.1)
    return False


def doc(path):
    s, b, h = ask(eport, API + path, **USER)
    try:
        return s, json.loads(b)
    except ValueError:
        return s, b


up(eport)
s, o = doc("index")
ok("index: the documents of proto.API_DOCS, made by taskq hub get in the live project", s == 200 and tuple(o) == P.API_INDEX
   and [d["name"] for d in o["documents"]] == list(P.API_DOCS), (s, o, open(os.path.join(E, "serve.log")).read()))
s, o = doc("summary")
ok("summary", s == 200 and tuple(o) == P.API_SUMMARY and o["hub"] == "hub", (s, o))
s, o = doc("tasks")
ok("tasks", s == 200 and tuple(o) == P.API_TASKS and len(o["tasks"]) > 0 and all(tuple(t) == P.API_TASK for t in o["tasks"]), (s, str(o)[:300]))
key = o["tasks"][0]["key"] if s == 200 else "none"
s, o = doc("task?" + urllib.parse.urlencode(dict(key=key)))
ok("task: one task by its key", s == 200 and tuple(o) == P.API_TASK_PAGE and o["key"] == key and o["task"]["key"] == key and key in o["page"], (s, o))
ok("refusals from the command: a task that is not there, a missing parameter, one it does not take, a document that is not one",
   [(s, o["error"]["kind"]) for s, o in (doc("task?key=no%2Fsuch%2F0"), doc("task"), doc("summary?x=1"), doc("nosuch"))]
   == [(404, "not_found"), (400, "bad_request"), (400, "bad_request"), (404, "not_found")])
time.sleep(2.5)
ok("the file service stays up past its idle time while a front proxy is recorded, and its log says whom the web side is for",
   real.poll() is None and "for the front proxy at 127.0.0.1" in open(os.path.join(E, "serve.log")).read())
web.record(E, ())
for _ in range(80):
    if real.poll() is not None:
        break
    time.sleep(0.1)
ok("with the record taken away (and no session or agent) it exits when idle, as before", real.poll() == 0, open(os.path.join(E, "serve.log")).read())

# ---------------- a copy without the web files (an executor's bundle) ----------------
web.record(D, ("127.0.0.1",))
bare = os.path.join(T, "bundle", "sync")
os.makedirs(bare)
shutil.copy(os.path.join(HERE, "tunnel.py"), bare)
r = subprocess.run([sys.executable, "-c", "import sys, tunnel; print(tunnel.LEVEL, tunnel.probe(sys.argv[1], sys.argv[2], tunnel.server_key(sys.argv[2])))",
                    f"127.0.0.1:{port}", D], cwd=bare, capture_output=True, text=True)
ok("level: a copy without the web files asks for one less and accepts the hub's file service; the hub's copy is the higher one",
   tunnel.LEVEL == 2 * tunnel.SERVER_VERSION + 1 and r.stdout.split() == [str(tunnel.LEVEL - 1), "ours"]
   and tunnel.probe(f"127.0.0.1:{port}", D, tunnel.server_key(D)) == "ours", (r.stdout, r.stderr))
low = os.path.join(T, "low")
os.mkdir(low, 0o700)
web.record(low, ("127.0.0.1",))
lport = fixture.free_port(26000, 32000)
with open(os.path.join(low, "serve.log"), "w") as lf:
    PROCS.append(subprocess.Popen([sys.executable, os.path.join(bare, "tunnel.py"), "_serve", f"127.0.0.1:{lport}", low], cwd=low, stdin=subprocess.DEVNULL,
                                  env=dict(os.environ, TASKQ_MACHINE="hub", TUNNEL_IDLE="600"), stdout=lf, stderr=subprocess.STDOUT))
up(lport)
ok("level: a file service started from such a copy has no web side, record or not, and the hub's copy sees it as older (to start its own)",
   tunnel.probe(f"127.0.0.1:{lport}", low, tunnel.server_key(low)) == "older" and ask(lport, U, **USER)[:2] == (404, b"")
   and "no hub API or web console" in open(os.path.join(low, "serve.log")).read())

print(f"\n{len(FAILS)} failures" if FAILS else "\nall passed")
sys.exit(1 if FAILS else 0)

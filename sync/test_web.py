#!/usr/bin/env python3
"""Tests for sync/web.py: the hub API over HTTP for people (127.0.0.1 stands in for the front proxy) and for devices (documents
and actions), and the console page, on the file service. Run on the hub."""
import atexit
import gzip
import http.client
import http.server
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import re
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
import devices  # noqa: E402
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
time.sleep(float(p.get("t", os.environ.get("FAKE_DELAY") or 0)))
code = 0
if name == "flaky" and os.environ.get("FAKE_FAIL"):
    sys.stderr.write("RuntimeError: not this time\\n")
    code = 1
elif name in ("echo", "slow", "big", "flaky"):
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
ACTF = os.path.join(T, "act.py")
ACTS = os.path.join(T, "acts")
with open(ACTF, "w") as f:
    f.write('''import json, os, sys, time
name, by, scope = sys.argv[1], sys.argv[sys.argv.index("--by") + 1], sys.argv[sys.argv.index("--scope") + 1]
body = sys.stdin.buffer.read()
def mark(c):
    with open(%r, "a") as f:
        f.write(c)
def err(kind, text, code):
    print(json.dumps(dict(version=1, error=dict(kind=kind, text=text))))
    mark("e")
    sys.exit(code)
mark("s")
if name == "slow":
    time.sleep(json.loads(body)["t"])
if scope != "operate":
    err("forbidden", f"{name} needs the scope operate; this caller has {scope}", 3)
if name == "summary":
    err("not_allowed", "summary is a document: read it (GET)", 2)
if name == "crash":
    sys.stderr.write("Traceback (most recent call last):\\nValueError: boom\\n")
    mark("e")
    sys.exit(1)
seen = dict(argv=sys.argv[1:], body=body.decode(), cwd=os.getcwd(), env=[k for k in %r + ("TASKQ_DRY", "TASKQ_BY") if k in os.environ])
print(json.dumps(dict(version=1, action=name, rc=0, out=[json.dumps(seen)], err=["a line on stderr"])))
mark("e")
''' % (ACTS, web.project.REBASE))
ACT = [sys.executable, ACTF]


def acts():
    try:
        with open(ACTS) as f:
            s = f.read()
        os.unlink(ACTS)
        return s
    except OSError:
        return ""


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
a, age = docs.get("echo", [("key", "a/b/1"), ("n", "中")])
ok("a document: the command's last output line as it is, made in the file service's dir with the document and its parameters "
   "as arguments and without this process's project variables (the command finds the hub's live project itself); its age: "
   "seconds since its making began",
   a.status == 200 and a.raw == a.raw.strip() and body(a)["argv"] == ["echo", "key=a/b/1", "n=中"] and os.path.samefile(body(a)["cwd"], D)
   and body(a)["project"] == [] and a.gz is None and 0 < age < 10, (a, age))
del os.environ["TASKQ_PROJECT"]
ok("kept: the same document and parameters again within API_CACHE come from memory, in whatever order the parameters are given",
   docs.get("echo", [("n", "中"), ("key", "a/b/1")])[0] is a and runs() == "se")
b = docs.get("echo", [("key", "a/b/2"), ("n", "中")])[0]
ok("kept by parameters: another value is another document", b is not a and body(b)["argv"][1] == "key=a/b/2" and runs() == "se")
docs.slots[("echo", (("key", "a/b/1"), ("n", "中")))].made -= P.API_CACHE
ok("made again once it is API_CACHE old", docs.get("echo", [("key", "a/b/1"), ("n", "中")])[0] is not a and runs() == "se")
big = docs.get("big", [])[0]
ok("an answer over 1 KB is also kept compressed", big.gz is not None and gzip.decompress(big.gz) == big.raw and len(big.raw) > 5000)
runs()
g = docs.get("gone", [])[0]
ok("a refusal the command prints is passed on with its kind's status, and kept like any answer",
   kind(g) == (404, "not_found") and body(g) == dict(version=P.API_VERSION, error=dict(kind="not_found", text="no such thing"))
   and tuple(body(g)) == P.API_ERROR and docs.get("gone", [])[0] is g and runs() == "se" and kind(docs.get("bad", [])[0]) == (400, "bad_request"))
c = docs.get("crash", [])[0]
ok("a command that fails without such an object: failed, with its exit code and last error line, and a line in the log",
   kind(c) == (500, "failed") and "exit 1" in body(c)["error"]["text"] and "ValueError: boom" in body(c)["error"]["text"]
   and any("crash" in x and "ValueError: boom" in x for x in logs), (body(c), logs))
runs()
ok("a failure is not kept: asked again, it is made again", docs.get("crash", [])[0] is not c and runs() == "se")
ok("failed too: exit 2 without an object (a usage message is not a bad request), an object with exit 0, a kind that is not one, "
   "output that is not JSON", [kind(docs.get(n, [])[0]) for n in ("usage", "liar", "odd", "text")] == [(500, "failed")] * 4)
web.P.API_TIMEOUT = 0.4
t = docs.get("slow", [("t", "5")])[0]
web.P.API_TIMEOUT = 60
ok("a document not made within API_TIMEOUT: timeout", kind(t) == (503, "timeout") and "0.4 s" in body(t)["error"]["text"], body(t))
ok("every refusal status is the one proto.API_ERRORS gives its kind, and none is 502 or 504 (Cloudflare replaces those, unsigned)",
   all(body(web.refusal(k, "x"))["error"]["kind"] == k and web.refusal(k, "x").status == s for k, s in P.API_ERRORS.items())
   and not {502, 504} & set(P.API_ERRORS.values()))
runs()
got = []
ts = [threading.Thread(target=lambda: got.append(docs.get("slow", [("t", "0.5")])[0])) for _ in range(6)]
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
k1, k2, k3 = (few.get("echo", [("i", str(i))])[0] for i in range(3))
ok("at most API_KEPT answers are kept: with every place fresh, a further document is made each time it is asked for",
   len(few.slots) == 2 and few.get("echo", [("i", "0")])[0] is k1 and few.get("echo", [("i", "1")])[0] is k2 and runs() == "sesese"
   and few.get("echo", [("i", "2")])[0] is not k3 and runs() == "se")
for s in few.slots.values():
    s.made -= P.API_CACHE
k3 = few.get("echo", [("i", "2")])[0]
ok("past API_KEPT, the oldest answer that is not fresh makes way (the others may still stand in)",
   few.get("echo", [("i", "2")])[0] is k3 and sorted(few.slots) == [("echo", (("i", "1"),)), ("echo", (("i", "2"),))])
few.slots[("echo", (("i", "1"),))].made -= P.API_STALE
few.get("echo", [("i", "3")])
ok("one that can no longer stand in (API_STALE old) makes way first", sorted(few.slots) == [("echo", (("i", "2"),)), ("echo", (("i", "3"),))])
web.P.API_KEPT = 64
runs()


def settle(d, key, most=20):
    end = time.monotonic() + most
    while d.slots[key].building is not None and time.monotonic() < end:
        time.sleep(0.05)


def timed(d, name, params):
    t0 = time.monotonic()
    a, age = d.get(name, params)
    return a, age, time.monotonic() - t0


web.P.API_WAIT = 0.3
st = web.Documents(D, CMD)
K, KK = [("i", "s")], ("echo", (("i", "s"),))
first = st.get("echo", K)[0]
st.slots[KK].made -= P.API_CACHE
os.environ["FAKE_DELAY"] = "1.5"
runs()
got, age, took = timed(st, "echo", K)
ok("a slow new answer: after API_WAIT the document kept from before stands in (made since the last change, at most API_STALE old), "
   "with its age", got is first and 0.25 < took < 1.2 and P.API_CACHE <= age < P.API_CACHE + 3, (took, age))
settle(st, KK)
second, age, took = timed(st, "echo", K)
ok("the new one is still made meanwhile and serves the next request at once", second is not first and runs() == "se" and took < 0.2 and age < 3, (took, age))
st.slots[KK].made -= P.API_CACHE
st.forget()
third, age, took = timed(st, "echo", K)
ok("after a change to the queue (forget) nothing stands in: the request waits for the new answer", third is not second and took > 1.3 and age < 3, took)
st.slots[KK].made -= P.API_STALE
fourth, age, took = timed(st, "echo", K)
ok("nor does one older than API_STALE", fourth is not third and took > 1.3, took)
runs()
os.environ["FAKE_DELAY"] = "1.0"
st.slots[KK].made -= P.API_CACHE
early = []
th = threading.Thread(target=lambda: early.append(timed(st, "echo", K)))
th.start()
time.sleep(0.4)
st.forget()
after, age, took = timed(st, "echo", K)
th.join()
ok("a request after a change does not take an answer whose making began before the change: it is made once more for it, while the "
   "request before the change got the stand-in", early[0][0] is fourth and after is not fourth and took > 1.2 and runs() == "sese"
   and st.slots[KK].answer is after, (early, took))
settle(st, KK)
os.environ["FAKE_DELAY"] = ""
FK = ("flaky", ())
good = st.get("flaky", [])[0]
st.slots[FK].made -= P.API_CACHE
os.environ["FAKE_FAIL"] = "1"
got, age, took = timed(st, "flaky", [])
settle(st, FK)
ok("a failure with a document to stand in: the stand-in at once, and the failure is not kept",
   got is good and took < 1.2 and st.slots[FK].answer is good and st.slots[FK].last[0].status == 500, took)
del os.environ["FAKE_FAIL"]
gone = st.get("gone", [])[0]
st.slots[("gone", ())].made -= P.API_CACHE
os.environ["FAKE_DELAY"] = "1.0"
again, age, took = timed(st, "gone", [])
ok("a refusal does not stand in: the request waits for the new answer", again is not gone and took > 0.9, took)
settle(st, ("gone", ()))
os.environ["FAKE_DELAY"] = ""
web.P.API_WAIT = 10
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


def ask(port, path, method="GET", body=None, **headers):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=90)
    try:
        c.request(method, path, body=b"x=1" if body is None and method in ("POST", "PUT") else body, headers=headers)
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
glog = []
gw = web.Gateway(D, CMD, glog.append, ACT)
port = serve(D, gw)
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
   s == 200 and json.loads(b_) == dict(api=P.API_VERSION, caller=dict(kind="person", name="alice", scope="read")) and tuple(json.loads(b_)) == P.API_HELLO
   and tuple(json.loads(b_)["caller"]) == P.API_CALLER and json.loads(b_)["caller"]["kind"] in P.API_CALLERS and h["Content-Type"].startswith("application/json"))
runs()
s, b_, h = ask(port, API + "echo?key=a%2Fb%2F1&n=%E4%B8%AD", **USER)
ok("a document: its parameters from the query; Age: seconds since its making began", s == 200 and json.loads(b_)["argv"] == ["echo", "key=a/b/1", "n=中"]
   and h["Content-Type"].startswith("application/json") and "Content-Encoding" not in h and runs() == "se" and h.get("Age", "x").isdigit() and int(h["Age"]) < 10, h)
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
acts()
r = [ask(port, p, m, **USER) for p in (API + "echo", API + "nice", API, U, U + "app.js") for m in ("POST", "PUT")]
ok("another method on a route: not_allowed, naming the methods it takes; people run no actions (POST is not taken on a name)",
   [err(x) for x in r] == [(405, "not_allowed")] * 10 and all(x[2]["Allow"] == "GET, HEAD" for x in r) and acts() == "")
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

# ---------------- devices: signed requests and answers ----------------
DV, DAPI = P.DEVICE_PREFIX, P.DEVICE_PREFIX + P.API_PATH
keys = devices.Registry(D)
mac = keys.add("mac", "read", "test@here")


def dask(path, rec=None, method="GET", sign=None, now=None, auth=None, body=None, signed=None, **headers):
    """A device request (body: a POST's; signed: the body its credentials are made for, default body) -> (status, body, headers,
    whether the answer is signed for it)."""
    rec = rec or mac
    nonce = None
    if auth is None:
        auth, nonce = devices.credential(rec["name"], rec["secret"], method, sign or path, (body if signed is None else signed) or b"", now=now)
    s, b, h = ask(port, path, method, body, Authorization=auth, **headers)
    raw = gzip.decompress(b) if h.get("Content-Encoding") == "gzip" else b
    good = nonce is not None and h.get(P.DEVICE_SIG) == devices.reply_sig(rec["secret"], rec["name"], nonce, s, raw)
    return s, raw, h, good


def unsigned(path, method="GET", **headers):
    s, b, h = ask(port, path, method, **headers)
    return s, err((s, b, h))[1], h.get("WWW-Authenticate"), P.DEVICE_SIG in h


NOAUTH = (401, "unauthorized", P.DEVICE_AUTH, False)
ok("no device credentials: 401 unauthorized with WWW-Authenticate, unsigned, the same for every path under the mount and for the mount itself; "
   "a person's header counts for nothing here",
   [unsigned(p) for p in (DAPI, DAPI + "echo", DV + "nope", DV, DV.rstrip("/"), DAPI + "echo?k=1")] == [NOAUTH] * 6
   and unsigned(DAPI, **USER) == NOAUTH and unsigned(DAPI, Authorization="Bearer x") == NOAUTH)
s, b_, h, good = dask(DAPI)
ok("hello for a device: who it is and the scope its key was made with, signed for the request",
   s == 200 and good and json.loads(b_) == dict(api=P.API_VERSION, caller=dict(kind="device", name="mac", scope="read")), (s, b_, h))
runs()
s, b_, h, good = dask(DAPI + "echo?key=a%2Fb%2F7&n=%E4%B8%AD")
ok("a document for a device: made like any other, signed", s == 200 and good and json.loads(b_)["argv"] == ["echo", "key=a/b/7", "n=中"] and runs() == "se")
s, b_, h, good = dask(DAPI + "big", **{"Accept-Encoding": "gzip"})
ok("compressed: the signature is over the body before compression", s == 200 and good and h.get("Content-Encoding") == "gzip" and b_ == plain[1])
ok("refusals for a device are signed too: a query that cannot be taken, the command's own, a path that is nothing here",
   [(x[0], err(x[:3])[1], x[3]) for x in (dask(DAPI + "echo?k=1&k=2"), dask(DAPI + "gone"), dask(DV + "nope"), dask(DAPI.rstrip("/")),
                                          dask(DV), dask(DAPI + "Echo"))]
   == [(400, "bad_request", True), (404, "not_found", True)] + [(404, "not_found", True)] * 4)
r = [ask(port, p, m, **USER) for p, m in ((DAPI, "POST"), (DV + "nope", "POST"), (DAPI, "PUT"), (DV + "nope", "PUT"), (DAPI + "echo", "PUT"))]
ok("another method: 405 naming the methods the path takes (POST only on a name: a document's or an action's), before credentials "
   "are looked at (its body is left unread), unsigned",
   [err(x) for x in r] == [(405, "not_allowed")] * 5 and [x[2]["Allow"] for x in r] == ["GET, HEAD"] * 4 + ["GET, HEAD, POST"]
   and not any(P.DEVICE_SIG in x[2] for x in r), r)
auth, _ = devices.credential("mac", mac["secret"], "GET", DAPI)
first, again = ask(port, DAPI, Authorization=auth), ask(port, DAPI, Authorization=auth)
ok("a request sent again (the same nonce) is refused", first[0] == 200 and (again[0], err(again)[1]) == (401, "unauthorized"))
now = time.time()
ok("a request whose time is more than DEVICE_SKEW off the hub's clock is refused; within it, taken",
   dask(DAPI, now=now - P.DEVICE_SKEW - 5)[0] == 401 and dask(DAPI, now=now + P.DEVICE_SKEW + 5)[0] == 401
   and dask(DAPI, now=now - P.DEVICE_SKEW + 30)[0] == 200)
ok("a signature that does not hold is refused: another secret, another path or query than the one signed, another method",
   dask(DAPI, rec=dict(mac, secret="x" * 43))[0] == 401 and dask(DAPI + "echo?key=2", sign=DAPI + "echo?key=1")[0] == 401
   and dask(DAPI, sign=DAPI.rstrip("/"))[0] == 401 and ask(port, DAPI, Authorization=devices.credential("mac", mac["secret"], "HEAD", DAPI)[0])[0] == 401)
ok("credentials that are not of the form: refused like none",
   [unsigned(DAPI, Authorization=a)[:2] for a in (auth + "0", auth.replace("mac", "MAC"), f"{P.DEVICE_AUTH} mac:1:2:3", P.DEVICE_AUTH)] == [NOAUTH[:2]] * 4)
ok("a device without a key is refused", dask(DAPI, rec=dict(mac, name="nokey"))[0] == 401)
said = [x for x in glog if x.startswith("hub API: refused device")]
ok("each refusal of a device's credentials says why in the log, once a minute for the same reason (none for requests without such credentials)",
   all(any(w in x for x in said) for w in ("nonce was taken", "clock is -", "clock is +", "signature does not hold", "nokey: no such key"))
   and len(said) == len(set(said)) == 5, said)
ok("someone may call while a device has a key", gw.wanted() is True)
new = keys.add("mac", "read", "test@here", replace=True)
ok("a key replaced: the old one is refused, the new one taken, at once", dask(DAPI)[0] == 401 and dask(DAPI, rec=new)[:1] == (200,))
mac = new
keys.remove("mac")
ok("a key revoked: refused at once", dask(DAPI)[0] == 401)
ok("device credentials count for nothing under the people's mount", ask(port, API, Authorization=devices.credential("x", "y" * 43, "GET", API)[0]) == NONE)
mac = keys.add("mac", "read", "test@here")

# ---------------- devices: actions ----------------
op = keys.add("op", "operate", "test@here")
acts()
os.environ.update(TASKQ_PROJECT="/somewhere/else", TASKQ_DRY="1", TASKQ_BY="someone else")
s, b_, h, good = dask(DAPI + "nice", rec=op, method="POST", body='{"keys":["a/b/1"],"nice":5}'.encode(), **{"Content-Type": "application/json"})
for k in ("TASKQ_PROJECT", "TASKQ_DRY", "TASKQ_BY"):
    del os.environ[k]
o = json.loads(b_) if s == 200 else {}
seen = json.loads(o["out"][0]) if o else {}
ok("an action for a device of scope operate: run by the command in the file service's dir for the caller (by: device <name>, its "
   "scope), the body on its stdin, without project variables, TASKQ_DRY or TASKQ_BY; its answer as it printed it, signed",
   s == 200 and good and seen["argv"] == ["nice", "--by", "device op", "--scope", "operate"] and seen["body"] == '{"keys":["a/b/1"],"nice":5}'
   and os.path.samefile(seen["cwd"], D) and seen["env"] == [] and o["err"] == ["a line on stderr"] and "Allow" not in h and acts() == "se", (s, b_))
ok("the same action again is run again: never kept", dask(DAPI + "nice", rec=op, method="POST", body=b"{}")[0] == 200 and acts() == "se")
r = [dask(DAPI + n, rec=rec, method="POST", body=b"{}") for n, rec in (("nice", mac), ("summary", op), ("crash", op))]
ok("the command's refusals and failures for an action, signed: forbidden for a key of scope read, not_allowed (with Allow) for a "
   "document, failed for a crash with its last error line",
   [(x[0], err(x[:3])[1], x[3]) for x in r] == [(403, "forbidden", True), (405, "not_allowed", True), (500, "failed", True)]
   and r[1][2]["Allow"] == "GET, HEAD" and "ValueError: boom" in json.loads(r[2][1])["error"]["text"] and acts() == "sesese", r)
runs()
r = [dask(DAPI + "echo?k=2", rec=op)[0] for _ in range(2)]
seen = runs()
dask(DAPI + "nice", rec=op, method="POST", body=b"{}")
acts()
ok("a document made before an action does not serve after it: the queue may have changed",
   r == [200, 200] and seen == "se" and dask(DAPI + "echo?k=2", rec=op)[0] == 200 and runs() == "se", (r, seen))
x = dask(DAPI + "nice?keys=a", rec=op, method="POST", body=b"{}")
ok("an action with a query: bad_request, signed; nothing run", (x[0], err(x[:3])[1], x[3]) == (400, "bad_request", True) and acts() == "", x)
x = dask(DAPI + "nice", rec=op, method="POST", body=b'{"nice":6}', signed=b'{"nice":5}')
ok("the credentials cover the body: another body than the one signed is refused; nothing run", x[0] == 401 and acts() == "", x)
x = dask(DAPI + "Nice", rec=op, method="POST", body=b"{}")
ok("an action name that is not one: not_found, signed; nothing run", (x[0], err(x[:3])[1], x[3]) == (404, "not_found", True) and acts() == "")


def raw(head, body=b"", wait=10):
    """Send this request as written -> (status, unsigned, whether the server closed the connection)."""
    c = socket.create_connection(("127.0.0.1", port), timeout=wait)
    try:
        c.sendall(head.encode() + body)
        got = b""
        while True:
            b = c.recv(65536)
            if not b:
                return int(got.split()[1]), P.DEVICE_SIG.encode() not in got, True
            got += b
            if b"\r\n\r\n" in got and len(got.split(b"\r\n\r\n", 1)[1]) >= int(re.search(rb"Content-Length: (\d+)", got).group(1)):
                c.settimeout(1)
                try:
                    closed = c.recv(1) == b""
                except socket.timeout:
                    closed = False
                return int(got.split()[1]), P.DEVICE_SIG.encode() not in got, closed
    finally:
        c.close()


auth, _ = devices.credential("op", op["secret"], "POST", DAPI + "nice", b"{}")
head = f"POST {DAPI}nice HTTP/1.1\r\nHost: x\r\nAuthorization: {auth}\r\n"
web.BODY_WAIT = 0.5
t0 = time.time()
r = [raw(head + f"Content-Length: {P.API_BODY + 1}\r\n\r\n", b"{" * 10), raw(head + "Transfer-Encoding: chunked\r\n\r\n", b"2\r\n{}\r\n0\r\n\r\n"),
     raw(head + "\r\n"), raw(head + "Content-Length: 10\r\n\r\n", b"{}"), raw(head + "Content-Length: x\r\n\r\n", b"{}")]
web.BODY_WAIT = 30
ok("a body that is too long, chunked, without Content-Length, not all sent within BODY_WAIT, or of a length that is not one: "
   "bad_request, unsigned, the connection closed; nothing run",
   r == [(400, True, True)] * 5 and acts() == "" and time.time() - t0 < 5, r)
r = raw(head + "Content-Length: 2\r\n\r\n", b"{}")
ok("a body sent as it should be, over a connection kept open: run, and the connection stays open", r == (200, False, False) and acts() == "se", r)

got = []
ts = [threading.Thread(target=lambda: got.append(dask(DAPI + "slow", rec=op, method="POST", body=b'{"t":0.5}'))) for _ in range(2)]
[x.start() for x in ts]
[x.join() for x in ts]
ok("actions run one at a time: the second waits for the first", [x[0] for x in got] == [200, 200] and acts() == "sese", [x[:2] for x in got])
web.P.API_DO_WAIT = 0.2
got = []
ts = [threading.Thread(target=lambda: got.append(dask(DAPI + "slow", rec=op, method="POST", body=b'{"t":1}'))) for _ in range(2)]
ts[0].start()
time.sleep(0.3)
ts[1].start()
[x.join() for x in ts]
web.P.API_DO_WAIT = 20
ok("an action waiting more than API_DO_WAIT for the one before: busy, signed, not run",
   sorted((x[0], err(x[:3])[1], x[3]) for x in got) == [(200, None, True), (503, "busy", True)] and acts() == "se"
   and "try again" in json.loads(next(x[1] for x in got if x[0] == 503))["error"]["text"], [x[:2] for x in got])
web.P.API_DO_TIMEOUT, web.DO_SLACK = 0.3, 0
x = dask(DAPI + "slow", rec=op, method="POST", body=b'{"t":3}')
web.P.API_DO_TIMEOUT, web.DO_SLACK = 60, 10
ok("an action not done in time: timeout, signed, saying it may have changed something, and a line in the log",
   (x[0], err(x[:3])[1], x[3]) == (503, "timeout", True) and "may have changed something" in json.loads(x[1])["error"]["text"]
   and any("slow for device op not done within" in y for y in glog), x)
keys.remove("op")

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
ekeys = devices.Registry(E)
dev = ekeys.add("box2", "read", "test@here")
web.record(E, ())
time.sleep(2.5)
auth, nonce = devices.credential("box2", dev["secret"], "GET", P.DEVICE_PREFIX + P.API_PATH + "summary")
s, b_, h = ask(eport, P.DEVICE_PREFIX + P.API_PATH + "summary", Authorization=auth)
ok("with the record taken away it stays up while a device has a key, and the device gets the hub's documents, signed",
   real.poll() is None and s == 200 and tuple(json.loads(b_)) == P.API_SUMMARY
   and h.get(P.DEVICE_SIG) == devices.reply_sig(dev["secret"], "box2", nonce, 200, b_), (s, b_[:300]))
ekeys.remove("box2")
for _ in range(80):
    if real.poll() is not None:
        break
    time.sleep(0.1)
ok("with neither a record nor a device key (and no session or agent) it exits when idle, as before", real.poll() == 0, open(os.path.join(E, "serve.log")).read())

# ---------------- a copy without the web files (an executor's bundle) ----------------
web.record(D, ("127.0.0.1",))
bare = os.path.join(T, "bundle", "sync")
os.makedirs(bare)
for f in ("tunnel.py", "agent_box.py", "agent.py"):
    shutil.copy(os.path.join(HERE, f), bare)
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

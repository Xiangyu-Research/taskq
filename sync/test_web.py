#!/usr/bin/env python3
"""Tests for sync/web.py: the hub API over HTTP for people (127.0.0.1 stands in for the front proxy) and the console page, on
the file service. Run on the hub."""
import atexit
import gzip
import hashlib
import http.client
import http.server
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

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

T = fixture.tmpdir(prefix="test_web_")
PROCS = []


def cleanup():
    for p in PROCS:
        if p.poll() is None:
            p.terminate()


atexit.register(cleanup)


ok = fixture.ok


def bad(query):
    try:
        web.parameters(query)
    except ValueError as e:
        return str(e)
    return None


js = open(os.path.join(HERE, "ui", "app.js")).read()
api, speaks = re.search(r'\bAPI = "([^"]*)"', js), re.search(r"\bSPEAKS = (\d+)", js)
ok("app.js speaks the hub API proto.py defines (its own copy, so a stale cached page is caught): SPEAKS and API",
   api and speaks and int(speaks.group(1)) == P.API_VERSION and api.group(1) == P.API_PATH, (api and api.group(1), speaks and speaks.group(1)))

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
LP, LIVEF = os.path.join(T, "liveproj"), os.path.join(T, "live.json")
os.makedirs(LP)
open(os.path.join(LP, web.project.NAME), "w").close()
POLICY = LP, "a" * 32, frozenset({"127.0.0.1"})
with open(FAKE, "w") as f:
    f.write('''import json, os, sys, time
version = int(os.environ.get("FAKE_API_VERSION", %r))
a = sys.argv[1:]
if a[0] == "--no-project":
    a[:1] = ["--project", None]
assert a[0] == "--project" and a[2:4] == ["hub", "get"], a
name, p = a[4], dict(x.split("=", 1) for x in a[5:])
def mark(c):
    with open(%r, "a") as f:
        f.write(c)
def err(kind, text):
    print(json.dumps(dict(version=version, error=dict(kind=kind, text=text))))
mark("s")
time.sleep(float(p.get("t", os.environ.get("FAKE_DELAY") or 0)))
code = 0
if name == "flaky" and os.environ.get("FAKE_FAIL"):
    sys.stderr.write("RuntimeError: not this time\\n")
    code = 1
elif name in ("echo", "slow", "big", "flaky", "transfers"):
    print("a line before the document")
    sys.stdout.flush()
    sys.stdout.buffer.write(json.dumps(dict(version=version, argv=a[4:], live=a[1], cwd=os.getcwd(), project=[k for k in %r if k in os.environ],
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
''' % (P.API_VERSION, RUNS, web.project.ENV_VARS))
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
_project_was = os.environ.get("TASKQ_PROJECT")
os.environ["TASKQ_PROJECT"] = "/somewhere/else"
ok("no live project recorded yet: no policy", web.desired_web_policy(os.path.join(T, "nolive.json")) is None)


class Documents(web.Documents):
    def get(self, name, params, policy=POLICY):
        return super().get(name, params, policy)


docs = Documents(D, CMD, logs.append)
a, age = docs.get("echo", [("key", "a/b/1"), ("n", "中")])
ok("a document: the command's last output line as it is, made in the file service's dir by taskq hub get in the hub's live "
   "project (proto.LIVE) with the document and its parameters as arguments and without this process's project variables; its "
   "age: seconds since its making began",
   a.status == 200 and a.raw == a.raw.strip() and body(a)["argv"] == ["echo", "key=a/b/1", "n=中"] and body(a)["live"] == LP
   and os.path.samefile(body(a)["cwd"], D) and body(a)["project"] == [] and a.gz is None and 0 < age < 10, (a, age))
os.environ["TASKQ_PROJECT"] = _project_was
ok("kept: the same document and parameters again within API_CACHE come from memory, in whatever order the parameters are given",
   docs.get("echo", [("n", "中"), ("key", "a/b/1")])[0] is a and runs() == "se")
b = docs.get("echo", [("key", "a/b/2"), ("n", "中")])[0]
ok("kept by parameters: another value is another document", b is not a and body(b)["argv"][1] == "key=a/b/2" and runs() == "se")
docs.slots[(POLICY, "echo", (("key", "a/b/1"), ("n", "中")))].made -= P.API_CACHE
ok("made again once it is API_CACHE old", docs.get("echo", [("key", "a/b/1"), ("n", "中")])[0] is not a and runs() == "se")
standalone = None, "b" * 32, POLICY[2]
solo = docs.get("echo", [("key", "a/b/1"), ("n", "中")], standalone)[0]
ok("switching to standalone drops cached project answers and old project variables",
   body(solo)["live"] is None and body(solo)["project"] == [] and runs() == "se", body(solo))
with patch.dict(os.environ, TASKQ_STANDALONE="1", TASKQ_CONFIG=D):
    solo = docs.get("echo", [("key", "b")], standalone)[0]
    ok("a standalone service keeps its explicit site config", body(solo)["project"] == ["TASKQ_CONFIG"] and runs() == "se", body(solo))
with open(LIVEF, "w") as f:
    json.dump({}, f)
ok("a missing repo field cannot enable standalone mode", web.desired_web_policy(LIVEF) is None and runs() == "")
big = docs.get("big", [])[0]
ok("an answer over 1 KB is also kept compressed", big.gz is not None and gzip.decompress(big.gz) == big.raw and len(big.raw) > 5000)
runs()
g = docs.get("gone", [])[0]
ok("a refusal the command prints is passed on with its kind's status, and kept like any answer",
   kind(g) == (404, "not_found") and body(g) == dict(version=P.API_VERSION, error=dict(kind="not_found", text="no such thing"))
   and tuple(body(g)) == P.API_ERROR and docs.get("gone", [])[0] is g and runs() == "se" and kind(docs.get("bad", [])[0]) == (400, "bad_request"))
c = docs.get("crash", [])[0]
ref = body(c)["error"]["text"].rsplit(" ", 1)[-1].rstrip(".")
ok("command failures expose only a reference and keep a sanitized, correlated Hub diagnostic",
   kind(c) == (500, "failed") and len(ref) == 12
   and "boom" not in body(c)["error"]["text"] and all("boom" not in x for x in logs)
   and any(ref in x and "command exit 1 (ValueError)" in x for x in logs), (body(c), logs))
with patch.object(web.subprocess, "run", side_effect=OSError(13, "internal marker", "/fixture/private/path")):
    unseen = docs.get("private-fixture", [])[0]
ok("spawn errors neither send nor log filesystem and exception details from the process",
   kind(unseen) == (500, "failed") and b"/fixture/private/path" not in unseen.raw and b"internal marker" not in unseen.raw
   and any("errno 13" in line and "internal marker" not in line and "/fixture/private/path" not in line for line in logs))
encoded = json.dumps(dict(version=P.API_VERSION, error=dict(kind="failed", text="private fixture reference"))).encode()
out = web.outcome(subprocess.CompletedProcess([], 1, encoded, b""), "fixture-structured", logs.append)
ok("typed child 500 responses cannot disclose raw internal text", kind(out) == (500, "failed") and b"private fixture" not in out.raw)
runs()
ok("a failure is not kept: asked again, it is made again", docs.get("crash", [])[0] is not c and runs() == "se")
with patch.dict(os.environ, FAKE_API_VERSION=str(P.API_VERSION + 1)):
    for name in ("echo", "gone"):
        got = docs.get(name, [("i", "wrong-version")])[0]
        ok("a response from another API version cannot be served as a document or refusal", kind(got) == (500, "failed"))
ok("version mismatch is not cached; the same request recovers when the CLI version matches",
   docs.get("echo", [("i", "wrong-version")])[0].status == 200)
runs()
ok("failed too: exit 2 without an object (a usage message is not a bad request), an object with exit 0, a kind that is not one, "
   "output that is not JSON", [kind(docs.get(n, [])[0]) for n in ("usage", "liar", "odd", "text")] == [(500, "failed")] * 4)
def log_unavailable(_):
    raise OSError("fixture log unavailable")


recover = Documents(D, CMD, log_unavailable)
with patch.object(web.threading.Thread, "start", side_effect=RuntimeError("fixture thread unavailable")):
    ok("a thread start failure finishes the slot without relying on logging", kind(recover.get("echo", [])[0]) == (500, "failed"))
with patch.object(recover, "make", side_effect=ValueError("fixture unexpected build failure")):
    ok("a build exception also finishes the slot and notifies its requester", kind(recover.get("echo", [])[0]) == (500, "failed"))
ok("the same document can build successfully after either failure", recover.get("echo", [])[0].status == 200)
runs()

for kept in (0, 1):
    with patch.object(web.P, "API_KEPT", kept), patch.object(web.P, "API_BUILDS", 1), patch.object(web.P, "API_TIMEOUT", 0.05):
        busy = Documents(D, CMD)
        busy.room.acquire()
        start = time.monotonic()
        try:
            a, _ = busy.get("echo", [("busy", str(kept))])
        finally:
            busy.room.release()
        ok("a document expires while waiting for build capacity without starting its subprocess",
           kind(a) == (503, "timeout") and time.monotonic() - start < 1 and runs() == "")

web.P.API_TIMEOUT = 0.4
t = docs.get("slow", [("t", "5")])[0]
web.P.API_TIMEOUT = 60
ok("a document not made within API_TIMEOUT: timeout", kind(t) == (503, "timeout") and "0.4 s" in body(t)["error"]["text"], body(t))
ok("every refusal status is the one proto.API_ERRORS gives its kind, and none is 502 or 504 (Cloudflare replaces those, unsigned)",
   all(body(web.refusal(k, "x"))["error"]["kind"] == k and web.refusal(k, "x").status == s for k, s in P.API_ERRORS.items())
   and not {502, 504} & set(P.API_ERRORS.values()))
runs()
with ThreadPoolExecutor(6) as pool:
    got = list(pool.map(lambda _: docs.get("slow", [("t", "0.5")])[0], range(6)))
    ok("requests for a document being made wait for it: made once, the same answer for all", runs() == "se" and all(x is got[0] for x in got))
    with patch.object(web.P, "API_BUILDS", 1):
        one = Documents(D, CMD)
        list(pool.map(lambda i: one.get("slow", [("t", "0.2"), ("i", str(i))]), range(3)))
ok("at most API_BUILDS documents are made at once; the others wait their turn", runs() == "sesese")
gate_entered, gate_release = web.threading.Event(), web.threading.Event()
cache = Documents(D, CMD)
ready = cache.get("echo", [("key", "independent")])[0]
snapshot = web.answer(200, {"version": P.API_VERSION})
def loading(*_):
    gate_entered.set()
    gate_release.wait(3)
    return snapshot, 0
with patch.object(cache, "reading", side_effect=loading), ThreadPoolExecutor(2) as pool:
    blocked = pool.submit(cache.get, "summary", [])
    assert gate_entered.wait(2), "fixture snapshot did not start"
    try:
        independent = pool.submit(cache.get, "echo", [("key", "independent")])
        ok("a slow snapshot does not hold the independent cache condition or block a cached document",
           independent.result(timeout=1)[0] is ready)
    finally:
        gate_release.set()
    ok("the snapshot is still available to its own requester", blocked.result(timeout=2)[0] is snapshot)
runs()

with patch.object(P, "API_KEPT", 2):
    few = Documents(D, CMD)
    def lookup(i):
        return few.get("echo", [("i", str(i))])[0]
    first, second = lookup(0), lookup(1)
    runs()
    with ThreadPoolExecutor(4) as pool:
        cold = list(pool.map(lookup, [2] * 4))
    ok("even with all slots fresh the next key is built once, shared and bounded",
       len(few.slots) == 2 and lookup(1) is second and all(x is cold[0] for x in cold) and runs() == "se")
    for slot in few.slots.values():
        slot.made -= P.API_CACHE
    third = lookup(3)
    ok("the oldest stale answer makes way first", lookup(3) is third and (POLICY, "echo", (("i", "2"),)) in few.slots)
    for slot in few.slots.values():
        slot.building = True
    ok("saturated queue does not start an uncached process", kind(lookup(4)) == (503, "timeout") and runs() == "se")
    for slot in few.slots.values():
        slot.building = False
    few.slots[(POLICY, "echo", (("i", "3"),))].made -= P.API_STALE
    lookup(4)
    ok("an expired reading makes way before a possible stand-in", (POLICY, "echo", (("i", "2"),)) in few.slots)
runs()


def settle(d, key, most=20):
    end = time.monotonic() + most
    while d.slots[key].building and time.monotonic() < end:
        time.sleep(0.05)


def timed(d, name, params):
    t0 = time.monotonic()
    a, age = d.get(name, params)
    return a, age, time.monotonic() - t0


web.P.API_WAIT = 0.3
st = Documents(D, CMD)
K, KK = [("i", "s")], (POLICY, "echo", (("i", "s"),))
first = st.get("echo", K)[0]
st.slots[KK].made -= P.API_CACHE
os.environ["FAKE_DELAY"] = "1.5"
runs()
got, age, took = timed(st, "echo", K)
ok("a slow new answer: after API_WAIT the document kept from before stands in (at most API_STALE old), "
   "with its age", got.stale and got.raw is first.raw and 0.25 < took < 1.2 and P.API_CACHE <= age < P.API_CACHE + 3, (took, age))
settle(st, KK)
second, age, took = timed(st, "echo", K)
ok("the new one is still made meanwhile and serves the next request at once", second is not first and runs() == "se" and took < 0.2 and age < 3, (took, age))
st.slots[KK].made -= P.API_STALE
third, age, took = timed(st, "echo", K)
ok("one older than API_STALE does not stand in: the request waits for the new answer", third is not second and took > 1.3 and age < 3, took)
runs()
os.environ["FAKE_DELAY"] = ""
FK = (POLICY, "flaky", ())
good = st.get("flaky", [])[0]
st.slots[FK].made -= P.API_CACHE
os.environ["FAKE_FAIL"] = "1"
got, age, took = timed(st, "flaky", [])
settle(st, FK)
ok("a failure with a document to stand in: the stand-in at once, and the failure is not kept",
   got.stale and got.raw is good.raw and took < 1.2 and st.slots[FK].answer is good and st.slots[FK].last[0].status == 500, took)
del os.environ["FAKE_FAIL"]
for reply, code in ((None, 503), (web.refusal("failed", "fixture"), 500), (web.answer(200, {"version": P.API_VERSION}), 200)):
    simulated = Documents(D, CMD)
    slot = web.Slot()
    now = float(P.API_STALE) - 0.1
    slot.made, slot.answer, slot.building = 0, good, True
    clock = [now]
    def after_expiry(_):
        clock[0] += max(1, P.API_WAIT + 0.1)
        if reply:
            simulated.finish(slot, reply, clock[0])
    with simulated.cond, patch.object(simulated.cond, "wait", side_effect=after_expiry), patch.object(time, "monotonic", side_effect=lambda: clock[0]):
        value, age = simulated.wait(slot, "fixture-stale", [], now, LP)
    ok("a value expiring while the request waits cannot be returned, with failed, pending or valid refresh",
       value.status == code and value is not good and age >= 0)
gone = st.get("gone", [])[0]
st.slots[(POLICY, "gone", ())].made -= P.API_CACHE
os.environ["FAKE_DELAY"] = "1.0"
again, age, took = timed(st, "gone", [])
ok("a refusal does not stand in: the request waits for the new answer", again is not gone and took > 0.9, took)
settle(st, (POLICY, "gone", ()))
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
    port = fixture.free_port(29000, 32000)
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


def want_policy(live, repo, proxies, *, issued=None):
    import secrets
    nonce = secrets.token_hex(16)
    web.C.atomic_write(live, json.dumps(dict(repo=repo, origin=None, t=int(time.time()) if issued is None else issued,
                                       web_epoch=nonce, web_proxies=P.ui_addresses(proxies))))
    return nonce


def bind_policy(d, live, repo, proxies):
    nonce = want_policy(live, repo, proxies)
    web.record(d, proxies, epoch=nonce)
    return nonce


U, API = P.UI_PREFIX, P.UI_PREFIX + P.API_PATH
USER = {P.UI_USER_HEADER: "alice"}
glog = []
gw = web.Gateway(D, CMD, glog.append, LIVEF)
port = serve(D, gw)
NONE = ask(port, "/nothing/here")
ok("no record yet: nothing under the mount, signed-in header or not, and a browser at the root is not sent on",
   [ask(port, U + n, **USER) for n in ("", "app.js", P.API_PATH, P.API_PATH + "echo")] == [NONE] * 4 and NONE[:2] == (404, b"")
   and ask(port, "/", Accept="text/html")[:2] == (200, b"ok"))
bind_policy(D, LIVEF, LP, ("127.0.0.1",))
s, page, h = ask(port, U, **USER)
ok("the record names this address: the page for a signed-in person, without a restart; never stored, and allowed to load only its own files",
   s == 200 and "<title>任务调度</title>".encode() in page and b'<html lang="zh-CN">' in page
   and h["Content-Type"].startswith("text/html") and h["Cache-Control"] == "no-store"
   and "default-src 'none'" in h["Content-Security-Policy"] and h["X-Frame-Options"] == "DENY" and h["X-Content-Type-Options"] == "nosniff")
ok("the page's script and style sheet, each with its type",
   [(r[0], r[2]["Content-Type"].split(";")[0]) for r in (ask(port, U + n, **USER) for n in ("app.js", "style.css"))] == [(200, "text/javascript"), (200, "text/css")])
s, b_, h = ask(port, U.rstrip("/") + "?x=1", **USER)
ok("the mount without its closing slash is sent to the page", (s, b_, h["Location"]) == (302, b"", U))
s, b_, h = ask(port, API, **USER)
ok("hello: the API version and who is signed in, as the front proxy names them",
   s == 200 and json.loads(b_) == dict(api=P.API_VERSION, user="alice") and tuple(json.loads(b_)) == P.API_HELLO
   and h["Content-Type"].startswith("application/json"))
runs()
s, b_, h = ask(port, API + "echo?key=a%2Fb%2F1&n=%E4%B8%AD", **USER)
ok("a document: its parameters from the query; Age: seconds since its making began", s == 200 and json.loads(b_)["argv"] == ["echo", "key=a/b/1", "n=中"]
   and h["Content-Type"].startswith("application/json") and "Content-Encoding" not in h and runs() == "se" and h.get("Age", "x").isdigit() and int(h["Age"]) < 10, h)
ok("a query that cannot be taken: bad_request with the reason, and no document is made",
   err(ask(port, API + "echo?key", **USER)) == (400, "bad_request") and err(ask(port, API + "echo?k=1&k=2", **USER)) == (400, "bad_request")
   and "given twice" in json.loads(ask(port, API + "echo?k=1&k=2", **USER)[1])["error"]["text"] and runs() == "")
ok("the command's refusals and failures arrive with their status and the same object",
   [err(ask(port, API + n, **USER)) for n in ("gone", "bad", "crash")] == [(404, "not_found"), (400, "bad_request"), (500, "failed")])
snap = dict(version=P.API_VERSION, now=int(time.time()), tasks=["a"])
web.publish(D, gw.policy(), dict(snap, done=2), snap)
runs()
s, b_, h = ask(port, API + "tasks", **USER)
conditional = {**USER, "If-None-Match": h["ETag"]}
ok("published documents need no subprocess and an unchanged reading needs no response body",
   json.loads(b_) == snap and json.loads(ask(port, API + "summary", **USER)[1])["done"] == 2
   and ask(port, API + "tasks", **conditional)[:2] == (304, b"") and runs() == "")
beat_path = os.path.join(T, "beat.json")
web.publish(D, gw.policy(), snap, snap, run_path=beat_path)
for reason in (None, "pass lock busy"):
    with open(beat_path, "w") as f:
        json.dump(dict(loop=dict(last_success=snap["now"], blocked=reason)), f)
    summary = json.loads(ask(port, API + "summary", **USER)[1])
    ok("published summary follows scheduling results without exposing the state path or rebuilding",
       summary["schedule"] == dict(last_success=snap["now"], blocked=reason) and "run_path" not in summary and runs() == "")
web.publish(D, gw.policy(), snap, dict(snap, tasks=["b"]))
ok("a new snapshot replaces a fresh reading immediately", json.loads(ask(port, API + "tasks", **conditional)[1])["tasks"] == ["b"])
ok("requests with parameters still go to the command", ask(port, API + "summary?x=1", **USER)[0] != 200)
for repo, doc in ((None, snap), (LP, dict(snap, now=snap["now"]-P.API_STALE)), (LP, dict(snap, version=-1))):
    web.publish(D, (repo, *gw.policy()[1:]), doc, doc)
    ok("a different mode, expired or incompatible snapshot never serves", gw.docs.reading(gw.policy(), "summary") is None)
s, data, heads = ask(port, API + "transfers", **USER)
slot = gw.docs.slots[(gw.policy(), "transfers", ())]
runs()
opts = {**USER, "If-None-Match": '"old", ' + heads["ETag"][2:]}
ok("transfer polls share one live build and accept a matching strong validator",
   s == 200 and ask(port, API + "transfers", **opts)[0] == 304 and runs() == "")
slot.made -= P.API_LIVE
ok("transfer readings refresh before ordinary documents expire",
   ask(port, API + "transfers", **USER)[0] == 200 and runs() == "se" and P.API_LIVE < P.API_CACHE)
slot.made -= P.API_LIVE
with patch.object(gw.docs, "make", side_effect=RuntimeError("simulated failure")):
    status, _, old_headers = ask(port, API + "transfers", **opts)
    ok("refresh failure cannot turn an old transfer into a fresh reading on 304",
       status == 304 and old_headers["X-Taskq-Stale"] == "1" and int(old_headers["Age"]) >= P.API_LIVE)
    slot.made -= P.API_CACHE
    ok("expired live data cannot stand in for unavailable progress", ask(port, API + "transfers", **opts)[0] == 500)
web.publish(D, gw.policy(), snap, dict(snap, now=snap["now"]-1))
ok("summary and tasks must be from one publication", gw.docs.reading(gw.policy(), "summary") is None)
late = dict(snap, now=snap["now"] - 2 * P.PROGRESS_EVERY)
web.publish(D, gw.policy(), dict(late, running=["work"]), late)
ok("a late active snapshot is labelled without rebuilding in a subprocess",
   ask(port, API + "tasks", **USER)[2].get("X-Taskq-Stale") == "1" and runs() == "")
web.publish(D, gw.policy(), snap, snap)
ok("a newly published pair clears the stale flag even when its ETag is already known",
   "X-Taskq-Stale" not in ask(port, API + "tasks", **conditional)[2])
web.publish(D, gw.policy(), dict(snap, expires=time.time()-1), snap)
ok("a window boundary expires summary without discarding the matching task snapshot",
   gw.docs.reading(gw.policy(), "summary") is None and gw.docs.reading(gw.policy(), "tasks") is not None)
runs()
ask(port, API + "echo?generation=1", **USER)
bind_policy(D, LIVEF, LP, ("127.0.0.1",))
ask(port, API + "echo?generation=1", **USER)
ok("a new grant at the same project cannot reuse earlier documents or snapshots",
   runs() == "sese" and gw.docs.reading(gw.policy(), "tasks") is None)
plain = ask(port, API + "big", **USER)
s, z, h = ask(port, API + "big", **USER, **{"Accept-Encoding": "gzip, br"})
ok("compressed for a caller that takes gzip", s == 200 and h.get("Content-Encoding") == "gzip" and gzip.decompress(z) == plain[1] and h["Vary"] == "Accept-Encoding"
   and int(h["Content-Length"]) == len(z) < len(plain[1]))
s, b_, h = ask(port, API + "big", "HEAD", **USER)
ok("HEAD: what GET answers, without the body", (s, b_, h["Content-Length"]) == (200, b"", str(len(plain[1]))) and ask(port, U, "HEAD", **USER)[:2] == (200, b""))
for hdr, accepted in (("GZIP;q=0.2", True), ("gzip;q=0, *;q=1", False), ("x-gzip-special", False),
                      ("*;q=0.5", True), ("*;q=0", False), ("gzip;q=broken", False)):
    headers = {**USER, "Accept-Encoding": hdr}
    gz_get, gz_head = ask(port, API + "big", **headers), ask(port, API + "big", "HEAD", **headers)
    ok("full quality-aware encoding negotiation and GET/HEAD length parity: " + hdr,
       gz_get[0] == gz_head[0] == 200 and gz_head[1] == b""
       and (gz_get[2].get("Content-Encoding") == "gzip") == accepted
       and gz_get[2].get("Content-Encoding") == gz_head[2].get("Content-Encoding")
       and gz_get[2]["Content-Length"] == gz_head[2]["Content-Length"] == str(len(gz_get[1]))
       and (gzip.decompress(gz_get[1]) if accepted else gz_get[1]) == plain[1])

for method in ("OPTIONS", "PATCH", "DELETE", "TRACE"):
    rejected = ask(port, API + "echo", method, body=b"fixture", **USER)
    unknown = ask(port, U + "unknown-fixture-asset", method, body=b"fixture", **USER)
    ok("the console applies the same policy to unsupported standard methods: " + method,
       err(rejected) == (405, "not_allowed") and rejected[2].get("Allow") == "GET, HEAD"
       and unknown[0] == 404 and "Allow" not in unknown[2]
       and ask(port, "/", method)[0] == 501)

with patch.object(web, "PAGES", os.path.join(T, "unavailable-test-assets")):
    absent_get, absent_head = ask(port, U, **USER), ask(port, U, "HEAD", **USER)
ok("missing asset replies safely with matching GET and HEAD status and length, then recovers",
   err(absent_get) == (500, "failed") and absent_head[:2] == (500, b"")
   and absent_get[2]["Content-Length"] == absent_head[2]["Content-Length"] == str(len(absent_get[1]))
   and absent_get[2]["Cache-Control"] == "no-store"
   and b"unavailable-test-assets" not in absent_get[1] and ask(port, U, **USER)[0] == 200)
r = [ask(port, p, m, **USER) for p in (API + "echo", API + "nice", API, U, U + "app.js") for m in ("POST", "PUT")]
ok("another method on a route: not_allowed, naming the methods it takes",
   [err(x) for x in r] == [(405, "not_allowed")] * 10 and all(x[2]["Allow"] == "GET, HEAD" for x in r))
ok("only the routes exist: any other path under the mount is the file service's plain 404, whatever the method",
   [ask(port, p, **USER) for p in (U + "nope", U + "index.html", U + "app.js/", U + "../serve.key", U + "%2e%2e/serve.key", U + "/", U + "./", "/%75i/", "/UI/",
                                   U + "api", U + "api/", API.rstrip("/"), U + f"api/v{P.API_VERSION - 1}/echo", API + "Echo", API + "echo/", API + "echo/x", API + "%65cho")] == [NONE] * 17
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
src = os.path.join(T, "src")
os.makedirs(os.path.join(src, "ui"))
with open(os.path.join(src, "ui", "app.js"), "wb") as f:
    f.write(b"hello")
with patch.object(tunnel, "srv_dir", return_value=D), patch.object(tunnel, "bind", return_value=f"127.0.0.1:{port}"), \
        patch.object(tunnel, "url", return_value=f"http://127.0.0.1:{port}"):
    sv = tunnel.Session({"ui/app.js": [5, os.stat(f.name).st_mtime_ns, 0o644]}, src=src)
try:
    token = {tunnel.TOKEN_HEADER: sv.token}
    frame = ask(port, "/?read", "POST", b'["ui/app.js"]\n', **token)
    ok("transfer members whose names fall under the web mount can only be downloaded through their session",
       frame[:2] == (200, b"hello" + hashlib.md5(b"hello").digest()) and ask(port, U + "app.js", **USER)[1] != b"hello"
       and ask(port, U + "app.js", **USER, **token)[:2] == (404, b"")
       and ask(port, U + "app.js", **USER, **{tunnel.TOKEN_HEADER: "x" * 24})[:2] == (404, b""))
finally:
    sv.close()
bind_policy(D, LIVEF, LP, ("10.9.9.9",))
ok("the record names another address: requests from here find nothing, header or not, and are not sent on from the root",
   [ask(port, U + n, **USER) for n in ("", P.API_PATH, P.API_PATH + "echo")] == [NONE] * 3 and ask(port, "/", Accept="text/html", **USER)[:2] == (200, b"ok"))
web.record(D, ())
ok("the record taken away: no web side", ask(port, U, **USER) == NONE)
# No real identity/session is used; a fixture blocked document does not outlive
# a local policy generation. Cached conditional responses are gated as well.
bind_policy(D,LIVEF,LP,("127.0.0.1",))
entered, allow_end = threading.Event(), threading.Event()
attempts = []


def delayed_policy_doc(*_):
    entered.set()
    assert allow_end.wait(10)
    return web.answer(200,dict(version=P.API_VERSION, now=1, fixture="prior authorized reply")), 0


with patch.object(gw.docs, "get", side_effect=delayed_policy_doc):
    caller = threading.Thread(target=lambda: attempts.append(ask(port,API+"summary", **USER)))
    caller.start()
    assert entered.wait(10)
    bind_policy(D,LIVEF,LP,("127.0.0.1",))
    allow_end.set()
    caller.join(10)
ok("a document made under a revoked generation cannot be delivered after the change",
   len(attempts)==1 and attempts[0][:2] == (404,b""))
old_epoch = want_policy(LIVEF,LP,("127.0.0.1",), issued=int(time.time()-P.UI_POLICY_TTL)-1)
web.record(D,("127.0.0.1",),epoch=old_epoch)
ok("a fully matched but expired grant cannot serve conditional or ordinary Web reads",
   ask(port,API+"summary",**{**USER,"If-None-Match":'W/"fixture"'})[:2] == (404,b""))


# ---------------- the real thing: file service, taskq hub get, the hub's live project ----------------
home, proj, E = os.path.join(T, "home"), os.path.join(T, "proj"), os.path.join(T, "real")
os.makedirs(os.path.join(home, ".taskq", "config"))
os.makedirs(proj)
os.mkdir(E, 0o700)
_conf = web.project.load(fixture.FIX)
for _k in ("config", "plugins", "experiments", "bundle"):
    if isinstance(_conf.get(_k), str):
        _conf[_k] = os.path.join(fixture.FIX, _conf[_k])
    elif _conf.get(_k):
        _conf[_k] = [os.path.normpath(os.path.join(fixture.FIX, x)) for x in _conf[_k]]
with open(os.path.join(proj, web.project.NAME), "w") as f:
    f.write(web.project.dump(_conf))
live = os.path.join(home, ".taskq/config/live.json")
bind_policy(E, live, proj, ("127.0.0.1",))
eport = fixture.free_port(29000, 32000)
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
old_live = os.path.join(home, ".config/taskq/live.json")
os.makedirs(os.path.dirname(old_live))
os.replace(live, old_live)
s, o = doc("summary")
ok("summary: the same file service finds the previous live.json location", s == 200 and tuple(o) == P.API_SUMMARY and o["hub"] == "hub", (s, o))
subprocess.run([sys.executable, os.path.join(HERE, "../queue/testdata/sample.py"), "submit"], env=env, check=True)
s, o = doc("tasks")
ok("tasks", s == 200 and tuple(o) == P.API_TASKS and len(o["tasks"]) > 0 and all(tuple(t) == P.API_TASK for t in o["tasks"]), (s, str(o)[:300]))
key = o["tasks"][0]["key"] if s == 200 else "none"
s, o = doc("task?" + urllib.parse.urlencode(dict(key=key)))
ok("task: one task by its key", s == 200 and tuple(o) == P.API_TASK_PAGE and o["key"] == key and o["task"]["key"] == key and o["execution"] is None and o["jobs"] is None, (s, o))
import jobs  # noqa: E402
jd = os.path.join(env["TASKQ_STATE"], P.JOBS)
os.makedirs(jd, exist_ok=True)
for jid, step in ((1, "relay_fetch"), (2, P.ENV_BUILD)):
    jobs.write_json(jobs.path(jd, jid, "meta"), dict(id=jid, name=step, step=step, started=time.time() - 60))
    jobs.write_json(jobs.path(jd, jid, "rc"), dict(rc=0, ended=time.time()))
    with open(jobs.path(jd, jid, "log"), "w") as f:
        f.write("line one\nline two\n")
s, o = doc("transfers")
ok("transfer poll omits logs and history", s == 200 and tuple(o) == P.API_TRANSFERS and o["transfers"] == [], (s, o))
s, o = doc("jobs")
ok("one history with environment builds and transfers", s == 200 and tuple(o) == P.API_JOBS and {j["id"] for j in o["jobs"]} == {1,2}, (s,o))
ref = next(j["record"] for j in o["jobs"] if j["id"] == 1)
s, o = doc("job?job=1&record=" + ref)
ok("transfer log by job record only", s == 200 and tuple(o) == P.API_JOB_PAGE and o["log"] == "line one\nline two", (s, o))
ok("logs reject invalid ids, mismatched records, missing jobs and missing generation",
   [doc("job?job=" + job + "&record=" + ref)[0] for job in ("..%2F1", "2", "3")] == [400, 404, 404]
   and doc("job?job=1")[0] == 400 and doc("transfer_log?job=1")[0] == 404)
ok("refusals from the command: a task that is not there, a missing parameter, one it does not take, a document that is not one",
   [(s, o["error"]["kind"]) for s, o in (doc("task?key=no%2Fsuch%2F0"), doc("task"), doc("summary?x=1"), doc("nosuch"))]
   == [(404, "not_found"), (400, "bad_request"), (400, "bad_request"), (404, "not_found")])
shutil.copy(os.path.join(fixture.CONFIG, "machines.py"), os.path.dirname(live))
ok("a machine table split from the active grant cannot authorize Web reads",
   ask(eport, API + "summary", **USER)[:2] == (404, b""))
os.replace(old_live, live)
next_epoch = want_policy(live, None, ("127.0.0.1",))
ok("Web waits for a matching documented activation before switching to standalone",
   ask(eport, API + "summary", **USER)[:2] == (404,b""))
with patch.object(web.C, "atomic_write", side_effect=OSError("fixture handoff publication denied")):
    try:
        web.record(E, ("127.0.0.1",), epoch=next_epoch)
    except OSError:
        pass
ok("a failed front acknowledgement cannot expose a newly active mode",
   ask(eport, API + "summary", **USER)[:2] == (404,b""))
web.record(E, ("127.0.0.1",), epoch=next_epoch)
s, o = doc("summary")
ok("the same file service recovers once the new standalone grant is acknowledged",
   s == 200 and tuple(o) == P.API_SUMMARY and o["hub"] == "hub", (s, o))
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
bind_policy(D, LIVEF, LP, ("127.0.0.1",))
bare = os.path.join(T, "bundle", "sync")
os.makedirs(bare)
for f in ("tunnel.py", "agent_box.py", "agent.py"):
    shutil.copy(os.path.join(HERE, f), bare)
os.makedirs(os.path.join(T, "bundle", "queue"))
shutil.copy(os.path.join(os.path.dirname(HERE), "queue", "proto.py"), os.path.join(T, "bundle", "queue"))
r = subprocess.run([sys.executable, "-c", "import sys, tunnel; print(tunnel.LEVEL, tunnel.probe(sys.argv[1], sys.argv[2], tunnel.server_key(sys.argv[2])))",
                    f"127.0.0.1:{port}", D], cwd=bare, capture_output=True, text=True)
ok("level: a copy without the web files asks for one less and accepts the hub's file service; the hub's copy is the higher one",
   tunnel.LEVEL == 2 * tunnel.SERVER_VERSION + 1 and r.stdout.split() == [str(tunnel.LEVEL - 1), "ours"]
   and tunnel.probe(f"127.0.0.1:{port}", D, tunnel.server_key(D)) == "ours", (r.stdout, r.stderr))
low = os.path.join(T, "low")
os.mkdir(low, 0o700)
web.record(low, ("127.0.0.1",))
lport = fixture.free_port(29000, 32000)
with open(os.path.join(low, "serve.log"), "w") as lf:
    PROCS.append(subprocess.Popen([sys.executable, os.path.join(bare, "tunnel.py"), "_serve", f"127.0.0.1:{lport}", low], cwd=low, stdin=subprocess.DEVNULL,
                                  env=dict(os.environ, TASKQ_MACHINE="hub", TUNNEL_IDLE="600"), stdout=lf, stderr=subprocess.STDOUT))
up(lport)
ok("level: a file service started from such a copy has no web side, record or not, and the hub's copy sees it as older (to start its own)",
   tunnel.probe(f"127.0.0.1:{lport}", low, tunnel.server_key(low)) == "older" and ask(lport, U, **USER)[:2] == (404, b"")
   and "no hub API or web console" in open(os.path.join(low, "serve.log")).read())

fixture.finish()

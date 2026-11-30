#!/usr/bin/env python3
"""The hub's web side on the store's file service (sync/tunnel.py _serve): who may ask, the hub API over HTTP, the console page.

A mount is a path prefix with its own way of knowing the caller. There are two:

proto.UI_PREFIX, for people: a request counts only when it comes from a front proxy (one that signs people in) and names the
signed-in person in proto.UI_USER_HEADER. Anything else under the mount gets 404, as if there were nothing: the file service
also answers on temporary tunnel addresses and on its listen address, where nobody signs in. The proxy has to put every path
under the mount behind its sign-in and set the header itself.

proto.DEVICE_PREFIX, for machines: a request counts only when it carries device credentials that hold (sync/devices.py,
protocol in proto.py), whoever passed it on; the front proxy lets it through without a sign-in. One without them gets 401
with WWW-Authenticate: proto.DEVICE_AUTH, the same for every path, and every other answer is signed for the device. No
console page here.

On both, paths are taken as written: one that needs decoding or tidying to match is not found, so the proxy and this file
cannot disagree about what is under a mount, and a device signs the very path it sends.

The front proxies are the hub's ui_proxy in the machine table, the device keys the ones taskq device made. The file service
reads neither the table nor the hub database: each health round hands the proxy addresses over in <server dir>/proto.UI_FRONT
(record), taskq device writes the keys under <server dir>/proto.DEVICES, and the file service reads both again whenever they
change. So whichever checkout or bundle started the service, it takes people from the proxies the hub's live project names
and devices with the keys that are there now.

  GET <mount>                              the console page (people only; sync/ui/, read from disk each time)
  GET <mount><API_PATH>                    proto.API_HELLO: the API version and who the caller is
  GET <mount><API_PATH><document>?<query>  that document (proto.API_DOCS); query: its parameters, form-encoded UTF-8
  POST <mount><API_PATH><action>           run that action (proto.API_ACTIONS; devices only, for now): the body is a JSON
                                           object of its parameters, at most proto.API_BODY bytes with Content-Length
  POST <mount><API_PATH>runs               start a run: a command of proto.API_COMMANDS (devices only; sync/runs.py)
  GET <mount><API_PATH>runs/<id>?<query>   what it printed since the offsets in the query, and whether it ended
  POST <mount><API_PATH>runs/<id>/stop     stop it

HEAD is answered like GET, without the body. Any other method on one of these routes is refused with 405 and Allow (under
DEVICE_PREFIX before the credentials are looked at, since its body is left unread); for people a path that is none of them
is 404 whatever the method. A POST's body is read first, since a device's credentials cover it; one that is too long, has no
Content-Length or is not all sent within BODY_WAIT seconds is refused unsigned and the connection closed. A person cannot run
actions yet: the console would first need a guard against other sites posting with the person's sign-in.

A document is made by taskq hub get in a child process, in the hub's live project (bin/taskq's rule for read-only commands
run outside a project), so documents follow taskq self update and a project sync without a restart here, and a fault in one
cannot take transfers down. An answer, a refusal the command printed included, serves later requests for the same document
and parameters for API_CACHE seconds, whoever asks; requests for one being made wait for it; at most API_BUILDS are made at
once. When a new one is slow to come (a cold or busy disk), a request waits only API_WAIT and gets the document kept from before
(at most API_STALE old, made since the last change to the queue) while the new one is still made for the next request; Age
says how many seconds ago an answer began to be made. Refusals are {version, error: {kind, text}} with the status
proto.API_ERRORS gives the kind.

An action is run by taskq hub do in a child process the same way, for the caller (by: "<kind> <name>", with its scope; the
hub records it), never kept or run twice: one at a time, a request waiting at most proto.API_DO_WAIT for the one before.
Once one has run, the answers kept so far neither serve nor stand in, so a caller reads what it changed.
"""
import gzip
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import namedtuple

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
import project  # noqa: E402
import proto as P  # noqa: E402
sys.path.insert(0, HERE)
import devices  # noqa: E402
import runs  # noqa: E402

PAGES = os.path.join(HERE, "ui")
STATIC = {"": ("index.html", "text/html; charset=utf-8"), "app.js": ("app.js", "text/javascript; charset=utf-8"),
          "style.css": ("style.css", "text/css; charset=utf-8")}
JSON = "application/json; charset=utf-8"
HEADERS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
           "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; "
                                      "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"}
NAME_RE = re.compile(P.API_NAME)
READS = ("GET", "HEAD")  # HEAD: what GET would answer, without the body
RUNS = ("POST",)  # an action
# a run's paths under API_PATH (proto.API_RUNS) -> the methods each takes
RUN_TAKES = dict(start=RUNS, read=READS, stop=RUNS)
BODY_WAIT = 30
DO_SLACK = 10  # seconds taskq hub do may take beyond API_DO_TIMEOUT (it stops taskq <action> then and says so)
WAIT_SLACK = 5  # seconds a request with no stand-in waits beyond API_TIMEOUT, for a build that first waited its turn
Caller = namedtuple("Caller", P.API_CALLER)
Answer = namedtuple("Answer", "status raw gz")
# who: (request, its body) -> Grant or None; page: serves the console; hidden: strangers get 404; acts: takes actions
Mount = namedtuple("Mount", "prefix who page hidden acts")
Grant = namedtuple("Grant", "caller seal")  # seal: (status, raw body) -> headers that sign the answer, or None


def dump(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":")).encode()


def answer(status, o):
    raw = o if isinstance(o, bytes) else dump(o)
    return Answer(status, raw, gzip.compress(raw, 5) if len(raw) > 1024 else None)


def refusal(kind, text):
    return answer(P.API_ERRORS[kind], dict(zip(P.API_ERROR, (P.API_VERSION, dict(kind=kind, text=text)))))


def parameters(query):
    """A query string -> [(name, value)] in the order given; raises ValueError saying what is wrong with it."""
    most, longest = P.API_PARAMS
    try:
        pairs = urllib.parse.parse_qsl(query, keep_blank_values=True, strict_parsing=True, encoding="utf-8", errors="strict",
                                       max_num_fields=most) if query else []
    except ValueError as e:
        raise ValueError(f"the query cannot be read ({e})") from None
    seen = set()
    for k, v in pairs:
        if not NAME_RE.fullmatch(k):
            raise ValueError(f"{k!r} is not a parameter name")
        if k in seen:
            raise ValueError(f"{k} is given twice")
        if len(v) > longest or not v.isprintable():
            raise ValueError(f"the value of {k} is longer than {longest} characters or has characters that cannot be printed")
        seen.add(k)
    return pairs


class Slot:
    """One document with its parameters: the answer kept for it and the build under way."""
    __slots__ = ("answer", "made", "gen", "building", "again", "done", "last", "users")

    def __init__(self):
        self.answer = None    # the last answer kept: the document, or a refusal the command printed
        self.made = 0.0       # when the build of answer started (monotonic)
        self.gen = -1         # the generation it was made in
        self.building = None  # the generation of the build under way, or None
        self.again = False    # build once more when it ends: it started before a change
        self.done = 0         # builds ended
        self.last = None      # (Answer, gen, kept) of the build that ended last
        self.users = 0        # requests waiting


class Documents:
    """Answers for (document, parameters), each made by cmd in a child process: at most API_BUILDS at once, each stopped after
    API_TIMEOUT. An answer serves every request for API_CACHE seconds. A later request has a new one made, or joins the one being
    made, and waits for it. When the answer kept is a document (not a refusal) made after the last change to the queue (forget())
    and at most API_STALE old, the request waits only API_WAIT and then gets that one instead, while the new one is still made
    for the requests after it. A refusal the command printed (4xx) is kept like a document; a failure (5xx: timeout, crash) is not
    kept and goes only to the requests that waited for it. A request gets (Answer, seconds since its making started)."""

    def __init__(self, d, cmd=None, log=None):
        self.d = d
        self.cmd = cmd or [sys.executable, os.path.join(CORE, "bin", "taskq"), "hub", "get"]
        self.log = log or (lambda msg: None)
        self.cond = threading.Condition()
        self.slots = {}  # (document, parameters) -> Slot
        self.room = threading.BoundedSemaphore(P.API_BUILDS)
        self.gen = 0

    def forget(self):
        """Answers made so far neither serve nor stand in: the queue has changed."""
        with self.cond:
            self.gen += 1

    def fresh(self, s, now):
        return s.answer is not None and s.gen == self.gen and now - s.made < P.API_CACHE

    def stand_in(self, s, now):
        ok = s.answer is not None and s.answer.status == 200 and s.gen == self.gen and now - s.made < P.API_STALE
        return (s.answer, s.made) if ok else None

    def get(self, name, params):
        key = (name, tuple(sorted(params)))
        with self.cond:
            now = time.monotonic()
            s = self.slots.get(key) or self.place(key, now)
            if s is not None:
                return self.wait(s, name, params, now)
        a, made = self.make(name, params)  # every place is in use or fresh: made for this request alone
        return a, time.monotonic() - made

    def place(self, key, now):
        """A new slot for key, dropping the idle ones that no longer serve, and then the oldest idle one that is not fresh while
        API_KEPT are kept -> it, or None when every place is in use or fresh."""
        idle = [k for k, s in self.slots.items() if not s.users and s.building is None and not self.fresh(s, now)]
        for k in [k for k in idle if not self.stand_in(self.slots[k], now)]:
            del self.slots[k]
            idle.remove(k)
        if len(self.slots) >= P.API_KEPT:
            if not idle:
                return None
            del self.slots[min(idle, key=lambda k: self.slots[k].made)]
        s = self.slots[key] = Slot()
        return s

    def wait(self, s, name, params, now):
        """For one request, holding self.cond -> (Answer, age): the fresh one, or the one made for it, or its stand-in."""
        if self.fresh(s, now):
            return s.answer, now - s.made
        gen, done, alt = self.gen, s.done, self.stand_in(s, now)
        if s.building is None:
            s.building = gen
            threading.Thread(target=self.build, args=(s, name, params), daemon=True).start()
        elif s.building != gen:
            s.again = True
        end = now + (P.API_WAIT if alt else P.API_TIMEOUT + WAIT_SLACK)
        s.users += 1
        try:
            while True:
                if s.done > done and s.last[1] >= gen and (s.last[2] or not alt):
                    return s.last[0], time.monotonic() - (s.made if s.last[2] else now)
                left = end - time.monotonic()
                if left <= 0 or (s.done > done and s.last[1] >= gen):
                    break
                self.cond.wait(left)
        finally:
            s.users -= 1
        if alt:
            return alt[0], time.monotonic() - alt[1]
        return refusal("timeout", f"{name} was not made within {P.API_TIMEOUT} s"), time.monotonic() - now

    def build(self, s, name, params):
        """Make the slot's answer in a thread of its own, once more while a change came during the build."""
        while True:
            a, made = self.make(name, params)
            with self.cond:
                kept = a.status < 500
                if kept:
                    s.answer, s.made, s.gen = a, made, s.building
                s.last, s.done = (a, s.building, kept), s.done + 1
                s.building, s.again = (self.gen if s.again else None), False
                self.cond.notify_all()
                if s.building is None:
                    return

    def make(self, name, params):
        """-> (the Answer, when the command started (monotonic))."""
        argv = [*self.cmd, name, *[f"{k}={v}" for k, v in params]]
        env = {k: v for k, v in os.environ.items() if k not in project.REBASE}
        with self.room:
            made = time.monotonic()
            try:
                r = subprocess.run(argv, cwd=self.d, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=P.API_TIMEOUT)
            except subprocess.TimeoutExpired:
                self.log(f"hub API: {name} not made within {P.API_TIMEOUT} s")
                return refusal("timeout", f"{name} was not made within {P.API_TIMEOUT} s"), made
            except OSError as e:
                self.log(f"hub API: {name}: {e}")
                return refusal("failed", f"{name} could not be made: {e}"), made
        return outcome(r, name, "made", self.log), made


def outcome(r, name, done, log):
    """A finished taskq hub get or hub do -> the Answer: its last line of output, a refusal it printed, or failed."""
    line = (r.stdout.strip().splitlines() or [b""])[-1]
    try:
        o = json.loads(line)
    except ValueError:
        o = None
    if r.returncode == 0 and isinstance(o, dict) and "error" not in o:
        return answer(200, line)
    e = o.get("error") if isinstance(o, dict) else None
    if r.returncode and isinstance(e, dict) and e.get("kind") in P.API_ERRORS and isinstance(e.get("text"), str):
        return refusal(e["kind"], e["text"])
    last = (r.stderr.decode("utf-8", "replace").strip().splitlines() or ["no output"])[-1][:300]
    log(f"hub API: {name}: exit {r.returncode}: {last}")
    return refusal("failed", f"{name} could not be {done} (exit {r.returncode}): {last}")


class Actions:
    """Actions run by cmd (taskq hub do) in a child process for a caller, one at a time; never kept or repeated. changed: called
    after each one that was started (the documents made before it may no longer hold)."""

    def __init__(self, d, cmd=None, log=None, changed=None):
        self.d = d
        self.cmd = cmd or [sys.executable, os.path.join(CORE, "bin", "taskq"), "hub", "do"]
        self.log = log or (lambda msg: None)
        self.changed = changed or (lambda: None)
        self.one = threading.Lock()

    def do(self, name, body, caller):
        argv = [*self.cmd, name, "--by", f"{caller.kind} {caller.name}", "--scope", caller.scope]
        env = {k: v for k, v in os.environ.items() if k not in project.REBASE and k not in ("TASKQ_DRY", "TASKQ_BY")}
        if not self.one.acquire(timeout=P.API_DO_WAIT):
            return refusal("busy", f"{name} was not started: the action before it was still running after {P.API_DO_WAIT} s; try again")
        try:
            r = subprocess.run(argv, cwd=self.d, env=env, input=body, capture_output=True, timeout=P.API_DO_TIMEOUT + DO_SLACK)
        except subprocess.TimeoutExpired:
            self.log(f"hub API: {name} for {caller.kind} {caller.name} not done within {P.API_DO_TIMEOUT + DO_SLACK} s")
            return refusal("timeout", f"{name} was not done in time; it may have changed something (taskq hub get ops lists what ran)")
        except OSError as e:
            self.log(f"hub API: {name}: {e}")
            return refusal("failed", f"{name} could not be run: {e}")
        finally:
            self.changed()
            self.one.release()
        return outcome(r, name, "run", self.log)


def body_of(h, most=P.API_BODY):
    """The body of a POST: Content-Length bytes, at most most, sent within BODY_WAIT seconds -> them, or None (not read)."""
    try:
        n = int(h.headers.get("Content-Length") or "")
    except ValueError:
        return None
    if h.headers.get("Transfer-Encoding") or not 0 <= n <= most:
        return None
    sock = h.connection
    was = sock.gettimeout()
    sock.settimeout(BODY_WAIT)
    try:
        b = h.rfile.read(n)
    except OSError:
        return None
    finally:
        sock.settimeout(was)
    return b if len(b) == n else None


def run_route(name):
    """A path under API_PATH -> (start | read | stop, the run's id or None) when it is a run's (proto.API_RUNS), else None."""
    parts = name.split("/")
    if parts[0] != P.API_RUNS:
        return None
    if len(parts) == 1:
        return "start", None
    if not runs.RID_RE.fullmatch(parts[1]) or len(parts) > 3 or (len(parts) == 3 and parts[2] != "stop"):
        return None
    return ("stop" if len(parts) == 3 else "read"), parts[1]


def read_front(d):
    """The front proxy addresses recorded for the file service in d, sorted ([]: no record, or one that cannot be read)."""
    try:
        with open(os.path.join(d, P.UI_FRONT)) as f:
            v = json.load(f)["proxies"]
        return sorted({a for a in v if isinstance(a, str) and a})
    except (OSError, ValueError, KeyError, TypeError):
        return []


def record(d, proxies):
    """The health round: hand the hub's front proxy addresses to the file service in d (none: take the record away) -> whether
    that changed the record."""
    p = os.path.join(d, P.UI_FRONT)
    want = sorted(set(proxies))
    if want == read_front(d) and (want or not os.path.lexists(p)):
        return False
    if not want:
        os.unlink(p)
        return True
    tmp = f"{p}.{os.getpid()}.tmp"
    with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        json.dump(dict(proxies=want), f)
    os.replace(tmp, p)
    return True


class Front:
    """The front proxies of the file service in d: the record, read again when it changes."""

    def __init__(self, d, log=None):
        self.d, self.log, self.stamp, self.proxies = d, log or (lambda msg: None), (), frozenset()

    def __call__(self):
        try:
            st = os.stat(os.path.join(self.d, P.UI_FRONT))
            stamp = (st.st_ino, st.st_mtime_ns, st.st_size)
        except OSError:
            stamp = None
        if stamp != self.stamp:
            was, self.proxies, self.stamp = self.proxies, frozenset(read_front(self.d)), stamp
            if self.proxies != was or stamp is None:
                self.log(f"hub API and web console under {P.UI_PREFIX}: " + (f"for the front proxy at {', '.join(sorted(self.proxies))}"
                                                                           if self.proxies else f"off (no front proxy in {P.UI_FRONT})"))
        return self.proxies


class Gateway:
    def __init__(self, d, cmd=None, log=None, act=None, live=None):
        """cmd, act: the commands that make documents and run actions (tests give their own); live: the file naming the hub's
        live project, for runs (default proto.LIVE)."""
        self.log = log or (lambda msg: None)
        self.proxies = Front(d, log)
        self.docs = Documents(d, cmd, log)
        self.acts = Actions(d, act, log, self.docs.forget)
        self.runs = runs.Runs(d, log, live, self.docs.forget)
        self.keys = devices.Registry(d)
        self.check = devices.Verifier(self.keys, log)
        self.mounts = (Mount(P.UI_PREFIX, self.person, True, True, False), Mount(P.DEVICE_PREFIX, self.device, False, False, True))

    def wanted(self):
        """Someone may call at any time: a front proxy is recorded, or a device has a key; or a run is going on."""
        return bool(self.proxies() or self.keys.names() or self.runs.active())

    def tick(self):
        """From the file service's loop: stops carried on, runs nobody follows stopped, old runs and checkouts removed."""
        self.runs.tick()

    # ---- callers ----
    def person(self, h, body=b""):
        name = (h.headers.get(P.UI_USER_HEADER) or "").strip() if h.client_address[0] in self.proxies() else ""
        return Grant(Caller("person", name, "read"), None) if name else None

    def device(self, h, body=b""):
        got = self.check(h.command, h.path, h.headers.get("Authorization"), body)
        if got is None:
            return None
        r, nonce = got
        return Grant(Caller("device", r["name"], r["scope"]),
                     lambda status, raw: {P.DEVICE_SIG: devices.reply_sig(r["secret"], r["name"], nonce, status, raw)})

    # ---- what the file service asks ----
    def mount(self, path):
        return next((m for m in self.mounts if path == m.prefix.rstrip("/") or path.startswith(m.prefix)), None)

    def owns(self, path):
        """The request path (with its query) is under a mount, or is a mount without its closing slash."""
        return self.mount(path.split("?", 1)[0]) is not None

    def front(self, h):
        """GET / from a browser that came through the front proxy: sent on to the console, where the proxy asks who it is
        (True). Anything else: not ours (False)."""
        if h.client_address[0] not in self.proxies() or "text/html" not in (h.headers.get("Accept") or ""):
            return False
        self.redirect(h, P.UI_PREFIX)
        return True

    def handle(self, h, method):
        try:
            self.answer(h, method)
        except (BrokenPipeError, ConnectionResetError):  # the caller stopped waiting, e.g. for a slow document
            h.close_connection = True

    def answer(self, h, method):
        path, _, query = h.path.partition("?")
        m = self.mount(path)
        bare, rest = path == m.prefix.rstrip("/"), path[len(m.prefix):]
        name = rest[len(P.API_PATH):] if rest.startswith(P.API_PATH) else None
        route = run_route(name) if m.acts and name else None
        known = m.page and (bare or rest in STATIC) if name is None else route is not None or name == "" or bool(NAME_RE.fullmatch(name))
        # name: a document or an action (the command that makes or runs it tells which), or a run's path
        takes = RUN_TAKES[route[0]] if route else READS + (RUNS if m.acts and name else ())
        most = P.RUN_BODY if route and route[0] == "start" else P.API_BODY
        body = body_of(h, most) if method in RUNS and method in takes else b""
        if body is None or method not in takes:
            h.close_connection = True  # its body is left unread
        if m.hidden:
            g = m.who(h)
            if g is None or not known:  # the same answer to a stranger and for a path that is nothing here
                return h.reply(404)
        else:
            if method not in takes:
                return self.send(h, refusal("not_allowed", f"{method} is not taken here"), JSON, {"Allow": ", ".join(takes)})
            if body is None:
                return self.send(h, refusal("bad_request", f"the body: a JSON object of at most {most} bytes, with Content-Length"), JSON)
            g = m.who(h, body)
            if g is None:
                return self.send(h, refusal("unauthorized", f"no device credentials that hold ({P.DEVICE_AUTH}; taskq login)"), JSON,
                                 {"WWW-Authenticate": P.DEVICE_AUTH})
            if not known:
                return self.send(h, refusal("not_found", f"nothing at {path}"), JSON, seal=g.seal)
        if method not in takes:
            return self.send(h, refusal("not_allowed", f"{method} is not taken here"), JSON, {"Allow": ", ".join(takes)}, g.seal)
        if route:
            return self.send(h, self.run(route, query, body, g.caller), JSON, seal=g.seal)
        if method in RUNS:
            if query:
                return self.send(h, refusal("bad_request", "an action takes its parameters in the body, not in the query"), JSON, seal=g.seal)
            return self.send(h, self.acts.do(name, body, g.caller), JSON, {"Allow": ", ".join(READS)}, g.seal)
        if bare:
            return self.redirect(h, m.prefix)
        if name is None:
            f, ctype = STATIC[rest]
            with open(os.path.join(PAGES, f), "rb") as fh:
                return self.send(h, answer(200, fh.read()), ctype)
        if name == "":
            return self.send(h, answer(200, dict(zip(P.API_HELLO, (P.API_VERSION, g.caller._asdict())))), JSON, seal=g.seal)
        try:
            params = parameters(query)
        except ValueError as e:
            return self.send(h, refusal("bad_request", str(e)), JSON, seal=g.seal)
        a, age = self.docs.get(name, params)
        return self.send(h, a, JSON, {"Allow": ", ".join(RUNS) if m.acts else "", "Age": str(int(age))}, g.seal)

    def run(self, route, query, body, caller):
        kind, rid = route
        try:
            if kind != "read" and query:
                raise runs.Refused("bad_request", "this takes no query")
            if kind == "start":
                return answer(200, self.runs.start(caller, body))
            if kind == "stop":
                return answer(200, self.runs.stop(caller, rid, body))
            return answer(200, self.runs.read(caller, rid, query))
        except runs.Refused as e:
            return refusal(e.kind, e.text)
        except OSError as e:
            self.log(f"run: {e}")
            return refusal("failed", f"the hub could not do it: {e}")

    # ---- answering ----
    def send(self, h, a, ctype, more=None, seal=None):
        """more: headers; Allow only goes out with a 405 (the methods the path does take)."""
        zipped = a.gz is not None and "gzip" in (h.headers.get("Accept-Encoding") or "")
        body = a.gz if zipped else a.raw
        h.send_response(a.status)
        more = {k: v for k, v in (more or {}).items() if k != "Allow" or a.status == 405}
        more.update(seal(a.status, a.raw) if seal else {})
        for k, v in {**HEADERS, **more, "Content-Type": ctype, "Content-Length": str(len(body)), "Vary": "Accept-Encoding"}.items():
            h.send_header(k, v)
        if zipped:
            h.send_header("Content-Encoding", "gzip")
        h.end_headers()
        if h.command != "HEAD":
            h.wfile.write(body)

    def redirect(self, h, to):
        h.send_response(302)
        for k, v in {"Location": to, "Content-Length": "0", "Cache-Control": "no-store"}.items():
            h.send_header(k, v)
        h.end_headers()

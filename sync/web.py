#!/usr/bin/env python3
"""The hub's web side on the store's file service (sync/tunnel.py _serve): the hub API over HTTP and the console page, for
people, read only.

Everything is under proto.UI_PREFIX. A request counts only when it comes from a front proxy (one that signs people in) and
names the signed-in person in proto.UI_USER_HEADER. Anything else under the mount gets 404, as if there were nothing: the file
service also answers on temporary tunnel addresses and on its listen address, where nobody signs in. The proxy has to put every
path under the mount behind its sign-in and set the header itself. Paths are taken as written: one that needs decoding or
tidying to match is not found, so the proxy and this file cannot disagree about what is under the mount.

The front proxies are the hub's ui_proxy in the machine table. The file service reads neither the table nor the hub database:
each pass hands the proxy addresses over in <server dir>/proto.UI_FRONT (record), and the file service reads it again whenever
it changes. So whichever checkout or bundle started the service, it takes people from the proxies the hub names.

  GET <UI_PREFIX>                              the console page (sync/ui/, read from disk each time)
  GET <UI_PREFIX><API_PATH>                    proto.API_HELLO: the API version and who is signed in
  GET <UI_PREFIX><API_PATH><document>?<query>  that document (proto.API_DOCS); query: its parameters, form-encoded UTF-8

HEAD is answered like GET, without the body; any other method gets 405 with Allow; a path that is none of these is 404.

For summary and tasks with no parameters the passes publish one project-scoped snapshot. Conditional requests can reuse
the browser's in-memory document until the snapshot changes. Without a recent snapshot, or for other requests, the
document is made by taskq hub get in a child process, using the hub's current mode (proto.LIVE), so documents follow taskq self
update and a project sync without a restart here, and a fault in one cannot take transfers down. An answer, a refusal the
command printed included, serves later requests for the same document and parameters for API_CACHE seconds, whoever asks;
requests for one being made wait for it; at most API_BUILDS are made at once. When a new one is slow to come (a cold or busy
disk), a request waits only API_WAIT and gets the document kept from before (at most API_STALE old) while the new one is still
made for the next request; Age says how many seconds ago an answer began to be made. Refusals are {version, error: {kind,
text}} with the status proto.API_ERRORS gives the kind.
"""
import gzip
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import namedtuple

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
import common as C  # noqa: E402
import project  # noqa: E402
import proto as P  # noqa: E402

PAGES = os.path.join(HERE, "ui")
STATIC = {"": ("index.html", "text/html; charset=utf-8"), "app.js": ("app.js", "text/javascript; charset=utf-8"),
          "style.css": ("style.css", "text/css; charset=utf-8")}
JSON = "application/json; charset=utf-8"
HEADERS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
           "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; "
                                      "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"}
NAME_RE = re.compile(P.API_NAME)
READS = ("GET", "HEAD")  # HEAD: what GET would answer, without the body
WAIT_SLACK = 5  # seconds a request with no stand-in waits beyond API_TIMEOUT, for a build that first waited its turn
Answer = namedtuple("Answer", "status raw gz")


def dump(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":")).encode()


def answer(status, o):
    raw = o if isinstance(o, bytes) else dump(o)
    return Answer(status, raw, gzip.compress(raw, 5) if len(raw) > 1024 else None)


def refusal(kind, text):
    return answer(P.API_ERRORS[kind], dict(zip(P.API_ERROR, (P.API_VERSION, dict(kind=kind, text=text)))))


def build_failure(log, name, category):
    """Correlate a safe response and a typed local diagnostic without raw stderr."""
    ref = secrets.token_hex(6)
    try:
        log(f"hub API: {name}: failure {ref}: {category}")
    except Exception:  # completion of the document slot does not depend on logging
        pass
    return refusal("failed", f"{name} could not be made. Check the Hub log with reference {ref}.")


def accepts_gzip(header):
    """A complete gzip token wins over a wildcard; an explicit refusal wins ties."""
    offers = {}
    for entry in (header or "").split(","):
        encoding, *params = entry.split(";")
        encoding = encoding.strip().lower()
        if encoding not in ("gzip", "*"):
            continue
        weight = 1.0
        for param in params:
            key, _, value = param.partition("=")
            if key.strip().lower() == "q":
                try:
                    q = float(value)
                except ValueError:
                    q = 0
                weight = q if 0 < q <= 1 else 0
                break
        offers[encoding] = min(offers.get(encoding, 1), weight)
    return offers.get("gzip", offers.get("*", 0)) > 0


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
    __slots__ = ("answer", "made", "building", "done", "last", "users")

    def __init__(self):
        self.answer = None      # the last answer kept: the document, or a refusal the command printed
        self.made = 0.0         # when the build of answer started (monotonic)
        self.building = False   # a build is under way
        self.done = 0           # builds ended
        self.last = None        # (Answer, kept) of the build that ended last
        self.users = 0          # requests waiting


def live_project(live=None):
    """Current project directory, or None for an explicit standalone record. Missing or corrupt records cannot select a mode."""
    try:
        with open(live or P.site_file(P.LIVE)) as f:
            o = json.load(f)
    except (OSError, ValueError):
        o = None
    if isinstance(o, dict) and "repo" in o and o["repo"] is None:
        return None
    repo = o.get("repo") if isinstance(o, dict) else None
    if not isinstance(repo, str) or not os.path.isfile(os.path.join(repo, project.NAME)):
        raise LookupError("the hub has no live project yet (each pass records it)")
    return repo


def publish(d, repo, summary, tasks):
    C.atomic_write(os.path.join(d, P.UI_SNAPSHOT), dump(dict(repo=repo, summary=summary, tasks=tasks)), mode=0o600)


class Documents:
    """Answers for (document, parameters), each made by cmd in a child process: at most API_BUILDS at once, each stopped after
    API_TIMEOUT. An answer serves every request for API_CACHE seconds. A later request has a new one made, or joins the one being
    made, and waits for it. When the answer kept is a document (not a refusal) at most API_STALE old, the request waits only
    API_WAIT and then gets that one instead, while the new one is still made for the requests after it. A refusal the command
    printed (4xx) is kept like a document; a failure (5xx: timeout, crash) is not kept and goes only to the requests that waited
    for it. A request gets (Answer, seconds since its making started). cmd: taskq (tests give their own), run as <cmd>
    [--project DIR | --no-project] hub get <document> <name>=<value>...; live: the hub's active mode (default proto.LIVE)."""

    def __init__(self, d, cmd=None, log=None, live=None):
        self.d = d
        self.cmd = cmd or [sys.executable, os.path.join(CORE, "bin", "taskq")]
        self.live = live
        self.repo = None
        self.log = log or (lambda msg: None)
        self.cond = threading.Condition()
        self.slots = {}  # (document, parameters) -> Slot
        self.room = threading.BoundedSemaphore(P.API_BUILDS)
        self.snapshot_lock = threading.Lock()
        self.snapshot = None
        self.published = {}

    def reading(self, repo, name):
        """Under snapshot_lock, independently of document cache readers and builders."""
        path = os.path.join(self.d, P.UI_SNAPSHOT)
        try:
            st = os.stat(path)
            stamp = repo, st.st_ino, st.st_mtime_ns
            if self.snapshot != stamp:
                with open(path, "rb") as f:
                    data = json.load(f)
                if data["repo"] != repo or any(data[k]["version"] != P.API_VERSION for k in ("summary", "tasks")):
                    return None
                self.published = {k: (answer(200, data[k]), int(data[k]["now"])) for k in ("summary", "tasks")}
                self.snapshot = stamp
            a, at = self.published[name]
            age = time.time() - at
            if 0 <= age < P.API_STALE:
                return a, age
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return None

    def fresh(self, s, now):
        return s.answer is not None and now - s.made < P.API_CACHE

    def stand_in(self, s, now):
        ok = s.answer is not None and s.answer.status == 200 and now - s.made < P.API_STALE
        return (s.answer, s.made) if ok else None

    def get(self, name, params):
        key = (name, tuple(sorted(params)))
        try:
            repo = live_project(self.live)
        except LookupError as e:
            return refusal("failed", str(e)), 0
        with self.cond:
            if self.repo != repo:
                self.slots.clear()  # never serve a cached answer from another project or mode
                self.repo = repo
        result = None
        if not params and name in ("summary", "tasks"):
            with self.snapshot_lock:
                result = self.reading(repo, name)
        with self.cond:
            if self.repo != repo:
                return refusal("failed", "the hub project changed during this read"), 0
            if result:
                return result
            now = time.monotonic()
            s = self.slots.get(key) or self.place(key, now)
            if s is not None:
                return self.wait(s, name, params, now)
        a, made = self.safe_make(repo, name, params, now + P.API_TIMEOUT)  # no cache slot: same deadline
        return a, time.monotonic() - made

    def place(self, key, now):
        """A new slot for key, dropping the idle ones that no longer serve, and then the oldest idle one that is not fresh while
        API_KEPT are kept -> it, or None when every place is in use or fresh."""
        idle = [k for k, s in self.slots.items() if not s.users and not s.building and not self.fresh(s, now)]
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
        done, alt = s.done, self.stand_in(s, now)
        if not s.building:
            s.building = True
            try:
                threading.Thread(target=self.build, args=(s, self.repo, name, params, now + P.API_TIMEOUT), daemon=True).start()
            except RuntimeError as e:
                self.finish(s, self.build_error(name, e), now)
        end = now + (P.API_WAIT if alt else P.API_TIMEOUT + WAIT_SLACK)
        s.users += 1
        try:
            while True:
                if s.done > done and (s.last[1] or not alt):
                    return s.last[0], time.monotonic() - (s.made if s.last[1] else now)
                left = end - time.monotonic()
                if left <= 0 or s.done > done:
                    break
                self.cond.wait(left)
        finally:
            s.users -= 1
        at = time.monotonic()
        if alt and at - alt[1] < P.API_STALE:
            return alt[0], at - alt[1]
        if s.done > done:
            return s.last[0], at - (s.made if s.last[1] else now)
        return refusal("timeout", f"{name} was not made within {P.API_TIMEOUT} s"), at - now

    def build_error(self, name, error):
        return build_failure(self.log, name, f"unexpected build error ({type(error).__name__})")

    def safe_make(self, repo, name, params, deadline):
        try:
            return self.make(repo, name, params, deadline)
        except Exception as e:  # finish and notify waiters even on unexpected filesystem or decoding failures
            return self.build_error(name, e), time.monotonic()

    def build(self, s, repo, name, params, deadline):
        """Make the slot's answer in a thread of its own."""
        self.finish(s, *self.safe_make(repo, name, params, deadline))

    def finish(self, s, a, made):
        with self.cond:
            kept = a.status < 500
            if kept:
                s.answer, s.made = a, made
            s.last, s.done, s.building = (a, kept), s.done + 1, False
            self.cond.notify_all()

    def make(self, repo, name, params, deadline):
        """-> (the Answer, when the command started (monotonic))."""
        env = {k: v for k, v in os.environ.items() if k not in project.ENV_VARS}
        if repo is None and env.get("TASKQ_STANDALONE") == "1" and os.environ.get("TASKQ_CONFIG"):
            env["TASKQ_CONFIG"] = os.environ["TASKQ_CONFIG"]
        mode = ["--no-project"] if repo is None else ["--project", repo]
        def timeout():
            return refusal("timeout", f"{name} was not made within {P.API_TIMEOUT} s")

        now = time.monotonic()
        if now >= deadline or not self.room.acquire(timeout=deadline - now):
            return timeout(), now
        try:
            made = time.monotonic()
            if made >= deadline:
                return timeout(), made
            argv = [*self.cmd, *mode, "hub", "get", name, *[f"{k}={v}" for k, v in params]]
            try:
                r = subprocess.run(argv, cwd=self.d, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=deadline - made)
            except subprocess.TimeoutExpired:
                self.log(f"hub API: {name} not made within {P.API_TIMEOUT} s")
                return timeout(), made
            except OSError as e:
                return build_failure(self.log, name, f"start failed ({type(e).__name__}, errno {e.errno})"), made
        finally:
            self.room.release()
        return outcome(r, name, self.log), made


def outcome(r, name, log):
    """A finished taskq hub get -> the Answer: its last line of output, a refusal it printed, or failed."""
    line = (r.stdout.strip().splitlines() or [b""])[-1]
    try:
        o = json.loads(line)
    except ValueError:
        o = None
    if isinstance(o, dict) and o.get("version") != P.API_VERSION:
        actual = o.get("version")
        log(f"hub API: {name}: version mismatch: expected {P.API_VERSION}, "
            f"received {actual if type(actual) is int else 'an invalid version field'}")
        return refusal("failed", f"{name} was returned by an incompatible hub API version")
    if r.returncode == 0 and isinstance(o, dict) and "error" not in o:
        return answer(200, line)
    e = o.get("error") if isinstance(o, dict) else None
    if r.returncode and isinstance(e, dict) and isinstance(e.get("kind"), str) and e["kind"] in P.API_ERRORS:
        code = P.API_ERRORS[e["kind"]]
        if code < 500 and isinstance(e.get("text"), str):
            return refusal(e["kind"], e["text"])
        if e["kind"] == "timeout":
            return refusal("timeout", f"{name} did not finish within the Hub deadline")
    last = (r.stderr.decode("utf-8", "replace").strip().splitlines() or [""])[-1]
    category = next((kind for kind in ("ValueError", "OSError", "PermissionError", "FileNotFoundError",
                                       "RuntimeError", "TimeoutError") if last.startswith(kind + ":")),
                    "no output" if not last else "unclassified error")
    return build_failure(log, name, f"command exit {r.returncode} ({category})")


def read_front(d):
    """The front proxy addresses recorded for the file service in d, sorted ([]: no record, or one that cannot be read)."""
    try:
        with open(os.path.join(d, P.UI_FRONT)) as f:
            v = json.load(f)["proxies"]
        return sorted({a for a in v if isinstance(a, str) and a})
    except (OSError, ValueError, KeyError, TypeError):
        return []


def record(d, proxies):
    """In each pass: hand the hub's front proxy addresses to the file service in d (none: take the record away) -> whether
    that changed the record."""
    p = os.path.join(d, P.UI_FRONT)
    want = sorted(set(proxies))
    if want == read_front(d) and (want or not os.path.lexists(p)):
        return False
    if not want:
        os.unlink(p)
        return True
    C.atomic_write(p, json.dumps(dict(proxies=want)), mode=0o600)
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
    def __init__(self, d, cmd=None, log=None, live=None):
        """cmd: taskq, for documents (tests give their own); live: the file naming the hub's live project (default proto.LIVE)."""
        self.log = log or (lambda msg: None)
        self.proxies = Front(d, log)
        self.docs = Documents(d, cmd, log, live)

    def wanted(self):
        """Someone may call at any time: a front proxy is recorded."""
        return bool(self.proxies())

    def person(self, h):
        """Who the front proxy signed in, or None."""
        name = (h.headers.get(P.UI_USER_HEADER) or "").strip() if h.client_address[0] in self.proxies() else ""
        return name or None

    # ---- what the file service asks ----
    def owns(self, path):
        """The request path (with its query) is under the mount, or is the mount without its closing slash."""
        path = path.split("?", 1)[0]
        return path == P.UI_PREFIX.rstrip("/") or path.startswith(P.UI_PREFIX)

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
        bare, rest = path == P.UI_PREFIX.rstrip("/"), path[len(P.UI_PREFIX):]
        name = rest[len(P.API_PATH):] if rest.startswith(P.API_PATH) else None
        known = bare or rest in STATIC if name is None else name == "" or bool(NAME_RE.fullmatch(name))
        # name: a document (the command that makes it tells whether there is one)
        if method not in READS:
            h.close_connection = True  # its body is left unread
        who = self.person(h)
        if who is None or not known:  # the same answer to a stranger and for a path that is nothing here
            return h.reply(404)
        if method not in READS:
            return self.send(h, refusal("not_allowed", f"{method} is not taken here"), JSON, {"Allow": ", ".join(READS)})
        if bare:
            return self.redirect(h, P.UI_PREFIX)
        if name is None:
            f, ctype = STATIC[rest]
            try:
                with open(os.path.join(PAGES, f), "rb") as fh:
                    contents = fh.read()
            except OSError as e:
                self.log(f"web asset {f} unavailable ({type(e).__name__})")
                return self.send(h, refusal("failed", "web asset is temporarily unavailable"), JSON)
            return self.send(h, answer(200, contents), ctype)
        if name == "":
            return self.send(h, answer(200, dict(zip(P.API_HELLO, (P.API_VERSION, who)))), JSON)
        try:
            params = parameters(query)
        except ValueError as e:
            return self.send(h, refusal("bad_request", str(e)), JSON)
        a, age = self.docs.get(name, params)
        headers = {"Age": str(int(age))}
        if a.status == 200:
            headers["ETag"] = 'W/"' + hashlib.sha256(a.raw).hexdigest() + '"'
            if h.headers.get("If-None-Match") == headers["ETag"]:
                a = Answer(304, b"", None)
        return self.send(h, a, JSON, headers)

    # ---- answering ----
    def send(self, h, a, ctype, more=None):
        """more: headers; Allow only goes out with a 405 (the methods the path does take)."""
        zipped = a.gz is not None and accepts_gzip(h.headers.get("Accept-Encoding"))
        body = a.gz if zipped else a.raw
        h.send_response(a.status)
        more = {k: v for k, v in (more or {}).items() if k != "Allow" or a.status == 405}
        if a.status != 304:
            more["Content-Length"] = str(len(body))
        for k, v in {**HEADERS, **more, "Content-Type": ctype, "Vary": "Accept-Encoding"}.items():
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

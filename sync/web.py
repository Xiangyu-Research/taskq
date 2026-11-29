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

HEAD is answered like GET, without the body. Any other method on one of these routes is refused with 405 (under
DEVICE_PREFIX before the credentials are looked at, since its body is left unread); for people a path that is none of them
is 404 whatever the method.

A document is made by taskq hub get in a child process, in the hub's live project (bin/taskq's rule for read-only commands
run outside a project), so documents follow taskq self update and a project sync without a restart here, and a fault in one
cannot take transfers down. An answer, a refusal included, serves later requests for the same document and parameters for
API_CACHE seconds, whoever asks; requests for one being made wait for it; at most API_BUILDS are made at once. Refusals are
{version, error: {kind, text}} with the status proto.API_ERRORS gives the kind.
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

PAGES = os.path.join(HERE, "ui")
STATIC = {"": ("index.html", "text/html; charset=utf-8"), "app.js": ("app.js", "text/javascript; charset=utf-8"),
          "style.css": ("style.css", "text/css; charset=utf-8")}
JSON = "application/json; charset=utf-8"
HEADERS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
           "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; "
                                      "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"}
NAME_RE = re.compile(P.API_NAME)
READS = ("GET", "HEAD")  # HEAD: what GET would answer, without the body
Caller = namedtuple("Caller", P.API_CALLER)
Answer = namedtuple("Answer", "status raw gz")
Mount = namedtuple("Mount", "prefix who page hidden")  # who: request -> Grant or None; page: serves the console; hidden: strangers get 404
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


class Documents:
    """Answers for (document, parameters): made by cmd in a child process, kept API_CACHE seconds."""

    def __init__(self, d, cmd=None, log=None):
        self.d = d
        self.cmd = cmd or [sys.executable, os.path.join(CORE, "bin", "taskq"), "hub", "get"]
        self.log = log or (lambda msg: None)
        self.lock = threading.Lock()
        self.slots = {}  # (document, parameters) -> [lock, made at (monotonic), Answer, requests using it]
        self.room = threading.BoundedSemaphore(P.API_BUILDS)

    def get(self, name, params):
        key = (name, tuple(sorted(params)))
        with self.lock:
            now = time.monotonic()
            for k in [k for k, s in self.slots.items() if not s[3] and now - s[1] >= P.API_CACHE]:
                del self.slots[k]
            slot = self.slots.get(key)
            if slot is None and len(self.slots) < P.API_KEPT:
                slot = self.slots[key] = [threading.Lock(), 0.0, None, 0]
            if slot:
                slot[3] += 1
        if slot is None:  # every place holds a fresh answer or one being made: make this one without keeping it
            return self.make(name, params)
        try:
            with slot[0]:
                if slot[2] is None or time.monotonic() - slot[1] >= P.API_CACHE:
                    slot[2] = self.make(name, params)
                    slot[1] = time.monotonic()
                return slot[2]
        finally:
            with self.lock:
                slot[3] -= 1

    def make(self, name, params):
        argv = [*self.cmd, name, *[f"{k}={v}" for k, v in params]]
        env = {k: v for k, v in os.environ.items() if k not in project.REBASE}
        with self.room:
            try:
                r = subprocess.run(argv, cwd=self.d, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=P.API_TIMEOUT)
            except subprocess.TimeoutExpired:
                self.log(f"hub API: {name} not made within {P.API_TIMEOUT} s")
                return refusal("timeout", f"{name} was not made within {P.API_TIMEOUT} s")
            except OSError as e:
                self.log(f"hub API: {name}: {e}")
                return refusal("failed", f"{name} could not be made: {e}")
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
        self.log(f"hub API: {name}: exit {r.returncode}: {last}")
        return refusal("failed", f"{name} could not be made (exit {r.returncode}): {last}")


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
    def __init__(self, d, cmd=None, log=None):
        self.proxies = Front(d, log)
        self.docs = Documents(d, cmd, log)
        self.keys = devices.Registry(d)
        self.check = devices.Verifier(self.keys, log)
        self.mounts = (Mount(P.UI_PREFIX, self.person, True, True), Mount(P.DEVICE_PREFIX, self.device, False, False))

    def wanted(self):
        """Someone may call at any time: a front proxy is recorded, or a device has a key."""
        return bool(self.proxies() or self.keys.names())

    # ---- callers ----
    def person(self, h):
        name = (h.headers.get(P.UI_USER_HEADER) or "").strip() if h.client_address[0] in self.proxies() else ""
        return Grant(Caller("person", name, "read"), None) if name else None

    def device(self, h):
        got = self.check(h.command, h.path, h.headers.get("Authorization"))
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
        known = m.page and (bare or rest in STATIC) if name is None else name == "" or bool(NAME_RE.fullmatch(name))
        if method not in READS:
            h.close_connection = True  # its body is left unread
        if m.hidden:
            g = m.who(h)
            if g is None or not known:  # the same answer to a stranger and for a path that is nothing here
                return h.reply(404)
        else:
            if method not in READS:
                return self.send(h, refusal("not_allowed", f"{method} is not taken here"), JSON, {"Allow": ", ".join(READS)})
            g = m.who(h)
            if g is None:
                return self.send(h, refusal("unauthorized", f"no device credentials that hold ({P.DEVICE_AUTH}; taskq login)"), JSON,
                                 {"WWW-Authenticate": P.DEVICE_AUTH})
            if not known:
                return self.send(h, refusal("not_found", f"nothing at {path}"), JSON, seal=g.seal)
        if method not in READS:
            return self.send(h, refusal("not_allowed", f"{method} is not taken here"), JSON, {"Allow": ", ".join(READS)}, g.seal)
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
        return self.send(h, self.docs.get(name, params), JSON, seal=g.seal)

    # ---- answering ----
    def send(self, h, a, ctype, more=None, seal=None):
        zipped = a.gz is not None and "gzip" in (h.headers.get("Accept-Encoding") or "")
        body = a.gz if zipped else a.raw
        h.send_response(a.status)
        more = {**(more or {}), **(seal(a.status, a.raw) if seal else {})}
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

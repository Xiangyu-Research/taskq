#!/usr/bin/env python3
"""The hub's web side on the store's file service (sync/tunnel.py _serve): the hub API over HTTP and the console page, for
people, read only.

Everything is under proto.UI_PREFIX. A request counts only when it comes from a front proxy (one that signs people in) and
names the signed-in person in proto.UI_USER_HEADER. Anything else under the mount gets 404, as if there were nothing: the file
service also answers on temporary tunnel addresses and on its listen address, where nobody signs in. The proxy has to put every
path under the mount behind its sign-in and set the header itself. Paths are taken as written: one that needs decoding or
tidying to match is not found, so the proxy and this file cannot disagree about what is under the mount.

The front proxies are the Hub's ui_proxy. The file service reads neither the machine table nor the Hub database. Before a
scheduling pass, the Hub publishes its operating mode, current grant epoch and desired addresses in proto.LIVE, then confirms
that exact policy in <server dir>/proto.UI_FRONT. An unacknowledged, expired or changed grant serves no Web document. Transfers
and agents do not use this Web authorization.

  GET <UI_PREFIX>                              the console page (sync/ui/, read from disk each time)
  GET <UI_PREFIX><API_PATH>                    proto.API_HELLO: the API version and who is signed in
  GET <UI_PREFIX><API_PATH><document>?<query>  that document (proto.API_DOCS); query: its parameters, form-encoded UTF-8

HEAD is answered like GET, without the body; any other method gets 405 with Allow; a path that is none of these is 404.

For summary and tasks with no parameters the passes publish one project-scoped snapshot. Conditional requests can reuse
the browser's in-memory document until the snapshot changes. Without a recent snapshot, or for other requests, the
document is made by taskq hub get in a child process, using the hub's current mode (proto.LIVE), so documents follow taskq self
update and a project sync without a restart here, and a fault in one cannot take transfers down. An answer, a refusal the
command printed included, serves later requests for API_CACHE seconds (API_LIVE for transfers);
requests for one being made wait for it; at most API_BUILDS are made at once. When a new one is slow to come (a cold or busy
disk), a request waits only API_WAIT and gets the document kept from before (at most API_STALE old) while the new one is still
made for the next request. Age reports the original reading time. X-Taskq-Stale marks delayed or fallback data even on 304. Refusals are {version, error: {kind,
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
Answer = namedtuple("Answer", "status raw gz etag stale expires", defaults=(None, False, None))


def dump(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":")).encode()


def answer(status, o):
    raw = o if isinstance(o, bytes) else dump(o)
    etag = 'W/"' + hashlib.sha256(raw).hexdigest() + '"' if status == 200 else None
    return Answer(status, raw, gzip.compress(raw, 5) if len(raw) > 1024 else None, etag)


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
    most, _ = P.API_PARAMS
    try:
        pairs = urllib.parse.parse_qsl(query, keep_blank_values=True, strict_parsing=True, encoding="utf-8", errors="strict",
                                       max_num_fields=most) if query else []
    except ValueError as e:
        raise ValueError(f"the query cannot be read ({e})") from None
    return list(P.api_parameters(pairs).items())


class Slot:
    """One document with its parameters: the answer kept for it and the build under way."""
    __slots__ = ("live", "answer", "made", "building", "done", "last", "users")

    def __init__(self, live=False):
        self.live = live
        self.answer = None      # the last answer kept: the document, or a refusal the command printed
        self.made = 0.0         # when the build of answer started (monotonic)
        self.building = False   # a build is under way
        self.done = 0           # builds ended
        self.last = None        # (Answer, kept) of the build that ended last
        self.users = 0          # requests waiting


def read_live(live=None):
    try:
        with open(live or P.site_file(P.LIVE)) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def desired_web_policy(live=None):
    record = read_live(live)
    if not isinstance(record, dict) or "repo" not in record:
        return None
    stamp, issued, proxies = record.get("web_epoch"), record.get("t"), record.get("web_proxies")
    repo = record["repo"]
    if (not isinstance(stamp, str) or not re.fullmatch(r"[0-9a-f]{32}",stamp)
            or type(issued) not in (int,float) or not -30 <= time.time()-issued < P.UI_POLICY_TTL
            or not isinstance(proxies,list) or P.ui_addresses(proxies) != proxies or not proxies
            or repo is not None and (not isinstance(repo, str) or not os.path.isfile(os.path.join(repo,project.NAME)))):
        return None
    return repo, stamp, frozenset(proxies)


def publish(d, policy, summary, tasks, *, run_path=None):
    repo, epoch, _ = policy
    C.atomic_write(os.path.join(d, P.UI_SNAPSHOT), dump(dict(repo=repo, epoch=epoch, summary=summary, tasks=tasks, run_path=run_path)), mode=0o600)


class Documents:
    """Answers for (document, parameters), each made by cmd in a child process: at most API_BUILDS at once, each stopped after
    API_TIMEOUT. Live transfer readings have a shorter cache lifetime and fallback window. A later request has a new one made, or joins the one being
    made, and waits for it. When the answer kept is a document (not a refusal) at most API_STALE old, the request waits only
    API_WAIT and then gets that one instead, while the new one is still made for the requests after it. A refusal the command
    printed (4xx) is kept like a document; a failure (5xx: timeout, crash) is not kept and goes only to the requests that waited
    for it. A request gets (Answer, seconds since its making started). cmd: taskq (tests give their own), run as <cmd>
    [--project DIR | --no-project] hub get <document> <name>=<value>...."""

    def __init__(self, d, cmd=None, log=None):
        self.d = d
        self.cmd = cmd or [sys.executable, os.path.join(CORE, "bin", "taskq")]
        self.log = log or (lambda msg: None)
        self.cond = threading.Condition()
        self.slots = {}  # (policy, document, parameters) -> Slot
        self.room = threading.BoundedSemaphore(P.API_BUILDS)
        self.snapshot_lock = threading.Lock()
        self.snapshot = None
        self.published = {}

    def reading(self, policy, name):
        """Under snapshot_lock, independently of document cache readers and builders."""
        path = os.path.join(self.d, P.UI_SNAPSHOT)
        try:
            with open(path, "rb") as f:
                st = os.fstat(f.fileno())
                stamp = policy, st.st_dev, st.st_ino, st.st_mtime_ns, st.st_ctime_ns
                if self.snapshot != stamp:
                    data = json.load(f)
                    docs = (data["summary"], data["tasks"])
                    if (data["repo"], data["epoch"]) != policy[:2] or any(x["version"] != P.API_VERSION for x in docs):
                        return None
                    at = docs[0]["now"]
                    if type(at) is not int or at != docs[1]["now"]:
                        return None
                    self.published = {k: answer(200, data[k]) for k in ("summary", "tasks")}
                    self.run_path, self.summary = data.get("run_path"), docs[0]
                    self.expires = docs[0].get("expires")
                    self.at = at
                    self.cadence = P.PROGRESS_EVERY if data["summary"].get("running") else P.PASS_EVERY
                    self.snapshot = stamp
            now = time.time()
            if name == "summary" and self.expires is not None and now >= self.expires:
                return None
            age = now - self.at
            if 0 <= age < min(P.API_STALE, P.PASS_EVERY + 2 * P.PROGRESS_EVERY):
                # The pass builds its snapshot before the supervisor accepts its result. Refresh
                # only the status from the same policy-scoped snapshot, even if passes have stalled.
                if name == "summary" and self.run_path:
                    import cfg
                    status = cfg.schedule_status(cfg.hub_run_state(self.run_path))
                    if self.summary.get("schedule") != status:
                        self.summary["schedule"] = status
                        self.published[name] = answer(200, self.summary)
                a = self.published[name]
                return (a if age < self.cadence + P.PROGRESS_EVERY else a._replace(stale=True)), age
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return None

    def fresh(self, s, now):
        return (s.answer is not None and now - s.made < (P.API_LIVE if s.live else P.API_CACHE)
                and (s.answer.expires is None or time.time() < s.answer.expires))

    def stand_in(self, s, now):
        limit = min(P.API_CACHE, P.API_STALE) if s.live else P.API_STALE
        if s.answer is None or s.answer.status != 200:
            return None
        until = s.made + limit
        if s.answer.expires is not None:
            until = min(until, now + (s.answer.expires - time.time()))
        return (s.answer, s.made, until) if now < until else None

    def get(self, name, params, policy):
        """Reuse only data read for this exact grant. Gateway rechecks it before delivery."""
        if not params and name in ("summary", "tasks"):
            with self.snapshot_lock:
                result = self.reading(policy, name)
            if result:
                return result
        key = policy, name, tuple(sorted(params))
        with self.cond:
            now = time.monotonic()
            if key not in self.slots:
                if len(self.slots) >= P.API_KEPT:
                    # In-flight slots are never evicted. Even a cold miss must join an existing build.
                    idle = (k for k, s in self.slots.items() if not s.users and not s.building)
                    def rank(k):
                        s = self.slots[k]
                        return k[0] == policy, self.fresh(s, now), bool(self.stand_in(s, now)), s.made
                    victim = min(idle, key=rank, default=None)
                    if victim is None:
                        return refusal("timeout", "the Hub is busy, please retry"), 0
                    del self.slots[victim]
                self.slots[key] = Slot(live=name == "transfers")
            return self.wait(self.slots[key], name, params, now, policy[0])

    def wait(self, s, name, params, now, repo):
        """For one request, holding self.cond -> (Answer, age): the fresh one, or the one made for it, or its stand-in."""
        if self.fresh(s, now):
            return s.answer, now - s.made
        done, alt = s.done, self.stand_in(s, now)
        if not s.building:
            s.building = True
            try:
                threading.Thread(target=self.build, args=(s, repo, name, params, now + P.API_TIMEOUT), daemon=True).start()
            except RuntimeError as e:
                self.finish(s, self.build_error(name, e), now)
        wait = min(P.API_LIVE, P.API_WAIT) if s.live else P.API_WAIT
        end = now + (wait if alt else P.API_TIMEOUT + WAIT_SLACK)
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
        if alt and at < alt[2]:
            return alt[0]._replace(stale=True), at - alt[1]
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
        return answer(200, line)._replace(expires=o.get("expires") if name == "summary" else None)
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


def read_front_record(d):
    try:
        with open(os.path.join(d, P.UI_FRONT)) as f:
            row = json.load(f)
        if isinstance(row, dict):
            proxies = row.get("proxies")
            if isinstance(proxies, list) and P.ui_addresses(proxies) == proxies:
                return proxies, row.get("epoch")
    except (OSError, ValueError):
        pass
    return [], None


def record(d, proxies, *, epoch=None):
    """In each pass: hand the hub's front proxy addresses to the file service in d (none: take the record away) -> whether
    that changed the record."""
    p = os.path.join(d, P.UI_FRONT)
    want = P.ui_addresses(proxies)
    if (want, epoch if want else None) == read_front_record(d) and (want or not os.path.lexists(p)):
        return False
    if not want:
        os.unlink(p)
        return True
    data = dict(proxies=want, **({"epoch":epoch} if epoch is not None else {}))
    C.atomic_write(p, json.dumps(data), mode=0o600)
    C.fsync_paths([p])
    return True


class Front:
    """The front proxies of the file service in d: the record, read again when it changes."""

    def __init__(self, d, log=None):
        self.d, self.log, self.stamp, self.proxies = d, log or (lambda msg: None), (), frozenset()
        self.epoch = None
        self.lock = threading.Lock()

    def __call__(self):
        with self.lock:
            return self.read()

    def read(self):
        try:
            st = os.stat(os.path.join(self.d, P.UI_FRONT))
            stamp = (st.st_ino, st.st_mtime_ns, st.st_size)
        except OSError:
            stamp = None
        if stamp != self.stamp:
            was = self.proxies
            current, self.epoch = read_front_record(self.d)
            self.proxies, self.stamp = frozenset(current), stamp
            if self.proxies != was or stamp is None:
                self.log(f"hub API and web console under {P.UI_PREFIX}: " + (f"for the front proxy at {', '.join(sorted(self.proxies))}"
                                                                           if self.proxies else f"off (no front proxy in {P.UI_FRONT})"))
        return self.proxies


class Gateway:
    def __init__(self, d, cmd=None, log=None, live=None):
        """cmd: taskq, for documents (tests give their own); live: the file naming the hub's live project (default proto.LIVE)."""
        self.log = log or (lambda msg: None)
        self.proxies = Front(d, log)
        self.live = live
        self.docs = Documents(d, cmd, log)

    def policy(self):
        desired = desired_web_policy(self.live)
        with self.proxies.lock:
            found = self.proxies.read()
            if desired and desired[1:] == (self.proxies.epoch, found):
                return desired
        return None

    def wanted(self):
        """Keep the Web side alive only for the active acknowledged policy."""
        return self.policy() is not None

    def person(self, h, policy):
        """Who the authorized front proxy signed in, or None."""
        name = (h.headers.get(P.UI_USER_HEADER) or "").strip() if policy and h.client_address[0] in policy[2] else ""
        return name or None

    # ---- what the file service asks ----
    def owns(self, path):
        """The request path (with its query) is under the mount, or is the mount without its closing slash."""
        path = path.split("?", 1)[0]
        return path == P.UI_PREFIX.rstrip("/") or path.startswith(P.UI_PREFIX)

    def front(self, h):
        """GET / from a browser that came through the front proxy: sent on to the console, where the proxy asks who it is
        (True). Anything else: not ours (False)."""
        policy = self.policy()
        if not policy or h.client_address[0] not in policy[2] or "text/html" not in (h.headers.get("Accept") or ""):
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
        policy = self.policy()
        who = self.person(h, policy)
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
        a, age = self.docs.get(name, params, policy)
        if self.policy() != policy:
            return h.reply(404)  # includes cached and in-flight docs, before a body or validator can leave
        headers = {"Age": str(int(age))}
        if a.status == 200:
            headers["ETag"] = a.etag
            if a.stale:
                headers["X-Taskq-Stale"] = "1"
            if any(t.strip().removeprefix("W/") in ("*", a.etag[2:]) for t in h.headers.get("If-None-Match", "").split(",")):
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

#!/usr/bin/env python3
"""A machine signed in to a hub: it uses the hub API over the network with a device key (sync/devices.py; protocol in proto.py).

    taskq login <url>     sign this machine in: reads the key taskq device add printed on the hub, checks it with the hub, keeps it
    taskq login           the hub this machine is signed in to, and whether the hub still takes its key
    taskq logout          forget the key here (the hub takes it until taskq device rm there)

Signed in, every command of proto.API_COMMANDS typed here runs on the hub instead (a run: sync/runs.py there), as far as the
key's scope covers it: this machine sends the command line, its stdin when the command reads it and the content of the files
its file options name, and prints what the command prints there while it runs, then exits with its exit code there. The
project: inside a checkout of the hub's project (found here or given with --project), the hub runs that checkout's commit
(HEAD; changes not committed here are not used, and a line says so for the config dir and the experiment table; a commit
not pushed is refused for a command that changes something, while a read-only one runs in the hub's own project, and a line
says so); elsewhere the hub's own project. Ctrl-C asks the hub to stop the command; a second Ctrl-C stops waiting
(it may still run there). While the hub cannot be reached it keeps trying for proto.RUN_RETRY seconds.

These read-only forms are answered from the hub's documents instead, drawn as on the hub (monitor/views.py), so they print
what they print there, faster:

    taskq status [--all | <machine> | <words>...]
    taskq problems
    taskq why <key> [--json]
    taskq hub get <document> [<parameter>=<value> ...]

bin/taskq decides when: never with --here, inside a task on its executor's queue (TASKQ_ROOT), inside a run, or on the hub
of the project found here. Every answer must carry the hub's signature for that very request (proto.DEVICE_SIG); one without
it is not used, so a server that is not the hub, or anything in between, cannot put words in the hub's mouth. A command whose
answer is lost on the way may still have run: taskq hub get ops lists what ran of scope operate and admin, and who asked.
"""
import argparse
import email.utils
import getpass
import gzip
import hmac
import http.client
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, os.path.join(CORE, "monitor"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402
import project  # noqa: E402
import devices  # noqa: E402
import tunnel  # noqa: E402
import views  # noqa: E402

TIMEOUT = P.API_TIMEOUT + 15  # seconds for one answer: the hub may take API_TIMEOUT to make it
START_TIMEOUT = 110  # for starting a run: the hub may fetch the commit and check it out (Cloudflare gives up at 100)
READ_TIMEOUT = P.RUN_WAIT + 30
MAY_HAVE_RUN = "; the hub may have run it all the same (taskq hub get ops lists what ran)"
# as taskq hub get and taskq hub do on the hub; other refusals: 1
CODES = dict(bad_request=P.EXIT["api_bad"], not_allowed=P.EXIT["api_bad"], forbidden=P.EXIT["api_forbidden"], not_found=P.EXIT["api_none"])


class Failed(Exception):
    """No usable answer: the command says why and exits with code."""

    def __init__(self, text, code=1):
        super().__init__(text)
        self.code = code


class Gone(Failed):
    """No answer from the hub itself (unreachable, or something in front of it answered instead)."""


class Refused(Exception):
    """The hub answered, signed, with {version, error: {kind, text}} (proto.API_ERROR)."""

    def __init__(self, kind, text, raw):
        super().__init__(text)
        self.kind, self.text, self.raw = kind, text, raw


# ---------------- the login ----------------
def path():
    return os.path.expanduser(os.environ.get("TASKQ_LOGIN") or P.LOGIN)


def origin(url):
    """A hub address as given -> scheme://host[:port], or None when it is not one: https (plain http only to this machine, as
    for transfers), no path, query or user."""
    try:
        u = urllib.parse.urlsplit((url or "").strip())
        u.port
    except ValueError:
        return None
    if not tunnel.url_ok(u.geturl()) or u.path not in ("", "/") or u.query or u.fragment or u.username or u.password:
        return None
    return f"{u.scheme}://{u.netloc}"


def signed_in():
    return os.path.lexists(path())


def read():
    """-> this machine's login (proto.LOGIN_FIELDS), None when there is none; raises Failed for one that cannot be used."""
    p = path()
    try:
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as e:
        raise Failed(f"cannot read the login {p}: {e.strerror} (taskq login <url> writes it again)")
    with os.fdopen(fd) as f:
        st = os.fstat(f.fileno())
        if st.st_uid != os.getuid() or st.st_mode & 0o077:
            raise Failed(f"the login {p} is not readable by this account only (chmod 600 {p}, or taskq login <url> again)")
        try:
            o = json.load(f)
        except ValueError:
            o = None
    ok = (isinstance(o, dict) and origin(o.get("url")) == o.get("url") and devices.NAME_RE.fullmatch(str(o.get("device")))
          and devices.SECRET_RE.fullmatch(str(o.get("secret"))))
    if not ok:
        raise Failed(f"{p} is not a taskq login (taskq login <url> writes it again)")
    return {k: o.get(k) for k in P.LOGIN_FIELDS}


def write(login):
    p = path()
    os.makedirs(os.path.dirname(p), mode=0o700, exist_ok=True)
    tmp = f"{p}.{os.getpid()}.tmp"
    with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), "w") as f:
        json.dump({k: login[k] for k in P.LOGIN_FIELDS}, f)
    os.replace(tmp, p)


# ---------------- asking the hub ----------------
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


OPEN = urllib.request.build_opener(NoRedirect).open


class Hub:
    def __init__(self, login):
        self.url, self.name, self.secret = login["url"], login["device"], login["secret"]

    def ask(self, target, body=None, timeout=TIMEOUT):
        """GET target (path and query, exactly as sent), or POST body (JSON) to it -> (status, body, headers) of an answer the hub
        signed for that request; raises Failed (gone: the hub may not have answered at all, so trying again may help)."""
        method = "GET" if body is None else "POST"
        auth, nonce = devices.credential(self.name, self.secret, method, target, body or b"")
        head = {"Authorization": auth, "User-Agent": P.DEVICE_UA, "Accept": "application/json", "Accept-Encoding": "gzip"}
        if body is not None:
            head["Content-Type"] = "application/json"
        req = urllib.request.Request(self.url + target, data=body, headers=head, method=method)
        try:
            with OPEN(req, timeout=timeout) as r:
                status, head, body = r.status, r.headers, r.read()
        except urllib.error.HTTPError as e:
            status, head, body = e.code, e.headers, e.read()
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
            why = getattr(e, "reason", None) or e
            sent = method == "POST" and not isinstance(why, (ConnectionRefusedError, socket.gaierror))
            raise Gone(f"cannot reach the hub at {self.url}: {why}" + (MAY_HAVE_RUN if sent else ""))
        if (head.get("Content-Encoding") or "").lower() == "gzip":
            try:
                body = gzip.decompress(body)
            except (OSError, EOFError):
                raise Failed(f"the answer from {self.url} cannot be unpacked; not used")
        sig = head.get(P.DEVICE_SIG)
        if sig is None and status == 401:
            raise Failed(self.refused(head))
        if sig is None and method == "POST" and status == 405:
            raise Failed(f"the hub at {self.url} runs no commands for other machines: its taskq is older than this one (taskq self update there)")
        if sig is None and method == "POST" and status == 400:
            raise Failed(f"the hub at {self.url} did not take the request: {body[:300].decode('utf-8', 'replace')}")
        if sig is None and 300 <= status < 400:
            raise Failed(f"{self.url} sends {P.DEVICE_PREFIX} on to {head.get('Location')}: the proxy there must pass {P.DEVICE_PREFIX} "
                         "to the hub's file service without a sign-in")
        if sig is None and status >= 500:
            raise Gone(f"no answer from the hub at {self.url}: something in front of it answered HTTP {status} instead (the hub's file "
                         "service is down, or did not answer in time)" + (MAY_HAVE_RUN if method == "POST" else ""))
        if not hmac.compare_digest(sig or "", devices.reply_sig(self.secret, self.name, nonce, status, body)):
            raise Failed(f"the answer from {self.url} (HTTP {status}) is not signed by the hub for this request: another server at that "
                         "address, or it was changed on the way; not used")
        return status, body, head

    def refused(self, head):
        try:
            off = email.utils.parsedate_to_datetime(head.get("Date")).timestamp() - time.time()
        except (TypeError, ValueError):
            off = 0
        if abs(off) > P.DEVICE_SKEW - 30:
            return (f"the hub refused the request: this machine's clock is {abs(off):.0f} s {'behind' if off > 0 else 'ahead of'} the hub's "
                    f"(it takes {P.DEVICE_SKEW} s); set the clock right")
        return (f"the hub at {self.url} does not take this key of device {self.name} (mistyped, replaced or revoked: taskq device list there). "
                f"On the hub: taskq device add {self.name} --replace; here: taskq login {self.url}")

    def get(self, name, params=()):
        """-> (the document, its raw JSON); raises Refused or Failed."""
        if not re.fullmatch(P.API_NAME, name):
            raise Refused("not_found", f"no document {name}", None)
        q = urllib.parse.urlencode(list(params), quote_via=urllib.parse.quote)
        status, body, head = self.ask(P.DEVICE_PREFIX + P.API_PATH + name + (f"?{q}" if q else ""))
        try:
            o = json.loads(body)
        except ValueError:
            o = None
        if not isinstance(o, dict):
            raise Failed(f"the hub's answer for {name} is not a JSON object (HTTP {status})")
        if status == 200:
            stood_in(name, head.get("Age"))
            return o, body
        e = o.get("error") if isinstance(o.get("error"), dict) else {}
        raise Refused(str(e.get("kind")), str(e.get("text")), body)

    def run(self, target, body=None, timeout=READ_TIMEOUT):
        """Start, read or stop a run -> its state (proto.API_RUN); raises Refused or Failed."""
        status, raw, _ = self.ask(P.DEVICE_PREFIX + P.API_PATH + target, body, timeout)
        try:
            o = json.loads(raw)
        except ValueError:
            o = None
        if not isinstance(o, dict):
            raise Failed(f"the hub's answer for the run is not a JSON object (HTTP {status})")
        if status == 200 and all(k in o for k in P.API_RUN):
            return o
        e = o.get("error") if isinstance(o.get("error"), dict) else {}
        raise Refused(str(e.get("kind")), str(e.get("text")), raw)

    def need(self, name, params=()):
        """A document the command cannot do without -> it; raises Failed."""
        try:
            return self.get(name, params)[0]
        except Refused as e:
            raise Failed(f"the hub refused {name}: {e.text} ({e.kind})")

    def hello(self):
        """-> the caller the hub sees (proto.API_CALLER); raises Failed unless it is this device."""
        status, body, _ = self.ask(P.DEVICE_PREFIX + P.API_PATH)
        try:
            c = json.loads(body)["caller"]
        except (ValueError, KeyError, TypeError):
            c = None
        if status != 200 or not isinstance(c, dict) or (c.get("kind"), c.get("name")) != ("device", self.name):
            raise Failed(f"the hub at {self.url} did not answer as expected (HTTP {status}): {body[:200].decode('utf-8', 'replace')}")
        return c


def stood_in(name, age):
    """A document the hub kept from before, given while it makes a new one (its Age is API_CACHE or more): say how old, on stderr."""
    try:
        age = int(age)
    except (TypeError, ValueError):
        return
    if age >= P.API_CACHE:
        print(f"taskq: the hub is slow to make a new {name}; this one is from {age} s ago" if age < 120 else
              f"taskq: the hub is slow to make a new {name}; this one is from {views.ago(age)} ago", file=sys.stderr)


# ---------------- commands answered by the hub ----------------
def status(hub, argv):
    ap = argparse.ArgumentParser(prog="taskq status", description="The hub's summary; --all: every task; <word>: a machine or matching tasks")
    ap.add_argument("--all", action="store_true", help="every task, grouped by state")
    ap.add_argument("words", nargs="*", help="a machine name or label, or words every listed key must contain")
    a = ap.parse_args(argv)
    text, rc = views.status(hub.need, a.all, a.words)
    print(text)
    return rc


def problems(hub, argv):
    argparse.ArgumentParser(prog="taskq problems", description="What needs you, as of the hub's last health check").parse_args(argv)
    print("\n".join(views.problems(hub.need("summary"))))
    return 0


def why(hub, argv):
    ap = argparse.ArgumentParser(prog="taskq why", description="One task on one page, from the hub")
    ap.add_argument("key")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    try:
        o = hub.get("task", [("key", a.key)])[0]
    except Refused as e:
        if e.kind != "not_found":
            raise Failed(f"the hub refused task: {e.text} ({e.kind})")
        print(f"{a.key}: neither in the hub queue nor in the experiment table", file=sys.stderr)
        return P.EXIT["gone"]
    if a.json:
        print(P.JSON_MARK + json.dumps(dict(version=P.VERSION, why=o["why"]), ensure_ascii=False))
    else:
        print(o["page"])
    return 0


def hub_get(hub, argv):
    if not argv or argv[0] in ("-h", "--help"):
        print("\n".join(["usage: taskq hub get <document> [<parameter>=<value> ...]", "",
                         "one document of the hub API as a line of JSON, from the hub this machine is signed in to (taskq login); reads only.",
                         "", "documents:", *views.doc_list(), "",
                         f"Fields: queue/proto.py (API_*). A request the hub refuses prints {{version, error: {{kind, text}}}} and exits with "
                         f"{CODES['bad_request']} (bad_request, not_allowed) or {CODES['not_found']} (not_found); no usable answer from the hub: 1."]),
              file=sys.stdout if argv else sys.stderr)
        return 0 if argv else CODES["bad_request"]
    name, params = argv[0], []
    try:
        for a in argv[1:]:
            k, eq, v = a.partition("=")
            if not eq or not re.fullmatch(P.API_NAME, k):
                raise Refused("bad_request", f"not <parameter>=<value>: {a}", None)
            if k in dict(params):
                raise Refused("bad_request", f"{k} is given twice", None)
            params.append((k, v))
        raw = hub.get(name, params)[1]
        rc = 0
    except Refused as e:
        raw = e.raw or json.dumps(dict(version=P.API_VERSION, error=dict(kind=e.kind, text=e.text)), ensure_ascii=False, separators=(",", ":")).encode()
        rc = CODES.get(e.kind, 1)
    sys.stdout.flush()
    sys.stdout.buffer.write(raw.strip() + b"\n")
    sys.stdout.buffer.flush()
    return rc


FORMS = {"status": status, "problems": problems, "why": why, "hub get": hub_get}


def answers(cmd, argv):
    """Whether a signed-in machine draws this command line from the hub's documents: the forms they hold."""
    if cmd == "status":
        return not {"--json", "--queue", "--internal"} & set(argv)
    if cmd == "problems":
        return not {"--all", "--json"} & set(argv)
    return cmd in FORMS


def answer(cmd, argv):
    """Run a command line answers() takes, by the hub -> exit code. Its help needs no hub."""
    if {"-h", "--help"} & set(argv):
        return FORMS[cmd](None, argv)
    try:
        login = read()
        if login is None:
            raise Failed("this machine is not signed in to a hub (taskq login <url>)")
        return FORMS[cmd](Hub(login), argv)
    except Failed as e:
        print(f"taskq {cmd}: {e}", file=sys.stderr)
        return e.code


# ---------------- commands the hub runs (runs) ----------------
def say(cmd, text):
    print(f"taskq {cmd}: {text}", file=sys.stderr)


def git(root, *args):
    try:
        r = subprocess.run(["git", "-C", root, *args], capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 else None


def uncommitted(root):
    """Tracked files under the config dir or of the experiment table with changes not committed in the checkout at root."""
    specs = []
    try:
        import cfg
        g = cfg.outputs("experiments")
        for x, glob in [(cfg.config_dir(), False), *((y, True) for y in ([g] if isinstance(g, str) else g or []) if y)]:
            rel = os.path.relpath(os.path.join(root, os.path.expanduser(x)), root)
            if rel != ".." and not rel.startswith(".." + os.sep):
                specs.append(f":(glob){rel}" if glob else rel)
    except Exception:  # noqa: BLE001  a project whose config cannot be read: the hub says what is wrong with it
        pass
    out = git(root, "status", "--porcelain", "--untracked-files=no", "--", *specs) if specs else None
    return [ln[3:] for ln in (out or "").splitlines() if len(ln) > 3]


def project_of(cmd, root):
    """The project to send for a command typed in the checkout at root (None: none) -> RUN_PROJECT {origin, commit} or None."""
    if not root:
        return None
    origin, head = project.origin(root), (git(root, "rev-parse", "HEAD") or "").strip()
    if not origin or not head:
        return None
    dirty = uncommitted(root)
    if dirty:
        say(cmd, f"the hub runs commit {head[:12]} of this checkout; not committed here, so not used: "
                 + ", ".join(dirty[:3]) + (f" and {len(dirty) - 3} more" if len(dirty) > 3 else ""))
    return dict(origin=origin, commit=head)


def text_of(cmd, what, data):
    if len(data) > P.RUN_TEXT:
        raise Failed(f"{what} is longer than the hub takes ({P.RUN_TEXT} bytes)", CODES["bad_request"])
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        raise Failed(f"{what} is not UTF-8 text, which the hub needs", CODES["bad_request"]) from None


def request(words, rest, root):
    """The body that starts taskq <words> <rest> on the hub (proto.RUN_START)."""
    c = dict(zip(P.API_COMMAND, P.API_COMMANDS[words]))
    argv = [*words.split(), *rest]
    files = {}
    for i, prefix in P.command_files(argv, len(words.split()), c["files"]).items():
        path = argv[int(i)][len(prefix):]
        try:
            with open(path, "rb") as f:
                data = f.read(P.RUN_TEXT + 1)
        except OSError as e:
            raise Failed(f"cannot read {path}: {e.strerror}", CODES["bad_request"]) from None
        files[i] = dict(name=os.path.basename(path), text=text_of(words, path, data))
    stdin = None
    if P.command_reads_stdin(c, rest) and (c["stdin"] in ("always",) or c["stdin"].startswith("--") or not sys.stdin.isatty()):
        if sys.stdin.isatty():
            say(words, "reading stdin for the hub; end with Ctrl-D")
        stdin = text_of(words, "stdin", sys.stdin.buffer.read(P.RUN_TEXT + 1))
    cols = shutil.get_terminal_size((0, 0)).columns if sys.stdout.isatty() else 0
    return dict(argv=argv, stdin=stdin, files=files, project=project_of(words, root), cols=cols or None)


def emit(text, f):
    if text:
        f.flush()
        f.buffer.write(text.encode("utf-8", "replace"))
        f.buffer.flush()


def forward(words, rest, root):
    """Have the hub run taskq <words> <rest> (a command of proto.API_COMMANDS; root: the checkout it was typed in, or None) and
    print what it prints there as it does -> its exit code there."""
    try:
        login = read()
        if login is None:
            raise Failed("this machine is not signed in to a hub (taskq login <url>)")
        hub = Hub(login)
        req = request(words, rest, root)
        if root and req["project"] is None:
            say(words, f"{root} is not a git checkout with an origin and a commit: the hub runs it in its own project")
        body = json.dumps(req, ensure_ascii=False, separators=(",", ":")).encode()
        try:
            o = hub.run(P.API_RUNS, body, START_TIMEOUT)
        except Refused as e:
            raise Failed(refused_text(hub, words, e), CODES.get(e.kind, 1)) from None
        p = o.get("project") or {}
        if p and not p.get("pushed"):
            say(words, f"commit {p['commit'][:12]} of this checkout is not on origin/main (not pushed): the hub runs it in its own "
                       "project instead (push it for this commit)")
        if p.get("behind"):
            say(words, f"this checkout is {p['behind']} commit{'s' if p['behind'] > 1 else ''} behind origin/main; the hub runs it as it is here (git pull for the newer one)")
        return follow(hub, words, o)
    except Failed as e:
        say(words, str(e))
        return e.code


def refused_text(hub, words, e):
    if e.kind == "not_found" and e.text.startswith("no action"):
        return f"the hub at {hub.url} runs no commands for other machines: its taskq is older than this one (taskq self update there)"
    if e.kind == "forbidden":
        need = re.search(r"needs scope (\w+)", e.text)
        return (f"the hub refused: {e.text}. To let device {hub.name} do that, on the hub: taskq device add {hub.name} --replace --scope "
                f"{need.group(1) if need else '<scope>'}; here: taskq login {hub.url}")
    return f"the hub refused: {e.text} ({e.kind})"


def follow(hub, words, o):
    """Print a run's output as the hub reports it until it ends -> its exit code. Ctrl-C: ask the hub to stop it; again: stop
    waiting. Without the hub for RUN_RETRY seconds: give up."""
    rid, nxt, stopping, lost_since, delay = o["id"], dict(out=0, err=0), False, None, 1
    left = f"run {rid} may still be running on the hub" + (" (taskq hub get ops lists what ran)" if o.get("scope") != "read" else "")
    first = True
    while True:
        try:
            if not first:
                try:
                    o = hub.run(f"{P.API_RUNS}/{rid}?out={nxt['out']}&err={nxt['err']}&wait={P.RUN_WAIT}")
                except Gone as e:
                    now = time.monotonic()
                    if lost_since is None:
                        lost_since = now
                        say(words, f"{e}; trying again for up to {P.RUN_RETRY} s")
                    if now - lost_since >= P.RUN_RETRY:
                        raise Failed(f"no answer from the hub for {P.RUN_RETRY} s; {left}") from None
                    time.sleep(delay)
                    delay = min(delay * 2, 15)
                    continue
                except Refused as e:
                    raise Failed(f"the hub refused to report on run {rid}: {e.text} ({e.kind})", CODES.get(e.kind, 1)) from None
                if lost_since is not None:
                    say(words, "the hub answers again")
                lost_since, delay = None, 1
            first = False
            try:
                emit(o["out"], sys.stdout)
                emit(o["err"], sys.stderr)
            except BrokenPipeError:
                try:
                    hub.run(f"{P.API_RUNS}/{rid}/stop", b"")
                except (Failed, Refused):
                    pass
                raise
            if isinstance(o.get("next"), dict):
                nxt = o["next"]
            if o["state"] in ("done", "lost") and not o.get("more"):
                if o["state"] == "lost":
                    raise Failed(f"run {rid} ended on the hub without an exit code (its processes are gone)")
                rc = o.get("rc")
                return rc if isinstance(rc, int) and not isinstance(rc, bool) else 1
        except KeyboardInterrupt:
            if stopping:
                print(file=sys.stderr)
                say(words, f"stopped waiting; {left}")
                return 130
            stopping = True
            print(file=sys.stderr)
            say(words, "asking the hub to stop it (Ctrl-C again: stop waiting)")
            try:
                hub.run(f"{P.API_RUNS}/{rid}/stop", b"")
            except (Failed, Refused) as e:
                say(words, f"could not ask the hub to stop it: {e}")
            except KeyboardInterrupt:
                say(words, f"stopped waiting; {left}")
                return 130


# ---------------- taskq login / logout ----------------
def stamp(t):
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(t)) if isinstance(t, (int, float)) else "?"


def login(argv):
    ap = argparse.ArgumentParser(prog="taskq login", description="Sign this machine in to a hub with a device key (taskq device add on the hub); "
                                 "without a url: the current login and whether the hub still takes it")
    ap.add_argument("url", nargs="?", help="the hub's address as taskq device add printed it (https://<host>)")
    a = ap.parse_args(argv)
    if a.url is None:
        cur = read()
        if cur is None:
            print("not signed in to a hub (on the hub: taskq device add <name>; here: taskq login <url>)", file=sys.stderr)
            return 1
        print(f"signed in to {cur['url']} as device {cur['device']} (since {stamp(cur['t'])})")
        c = Hub(cur).hello()
        print(f"the hub takes the key (scope {c.get('scope')}): {uses(c.get('scope'))}; --here: this machine")
        return 0
    url = origin(a.url)
    if url is None:
        print(f"taskq login: {a.url} is not a hub address: https://<host>[:<port>] without a path (plain http only to this machine)", file=sys.stderr)
        return 2
    try:
        text = getpass.getpass("device key from taskq device add (tq1.<name>.<secret>): ") if sys.stdin.isatty() else sys.stdin.readline()
    except (EOFError, KeyboardInterrupt):
        print(file=sys.stderr)
        return 1
    try:
        name, secret = devices.parse_key(text)
    except ValueError as e:
        print(f"taskq login: {e}", file=sys.stderr)
        return 2
    new = dict(url=url, device=name, secret=secret, t=int(time.time()))
    c = Hub(new).hello()
    try:
        old = read()
    except Failed:
        old = None
    write(new)
    was = f" (instead of {old['url']} as device {old['device']})" if old and (old["url"], old["device"]) != (url, name) else ""
    print(f"signed in to {url} as device {name}, scope {c.get('scope')}{was}. Now {uses(c.get('scope'))}; --here: this machine")
    return 0


def uses(scope):
    """What a signed-in machine with this scope has the hub do, in words."""
    n = sum(P.covers(scope, c[0]) for c in P.API_COMMANDS.values())
    more = [s for s in P.API_SCOPES if not P.covers(scope, s)]
    return (f"the hub runs taskq's {n} hub commands of scope {', '.join(s for s in P.API_SCOPES if P.covers(scope, s))} typed here"
            + (f" (not those of scope {', '.join(more)})" if more else ""))


def logout(argv):
    argparse.ArgumentParser(prog="taskq logout", description="Forget this machine's device key (the hub takes it until taskq device rm there)").parse_args(argv)
    try:
        cur = read()
    except Failed:
        cur = None
    if not signed_in():
        print("not signed in to a hub")
        return 0
    os.unlink(path())
    who = f" of {cur['url']} (device {cur['device']})" if cur else ""
    print(f"signed out{who}. The hub takes the key until it is revoked there: taskq device rm {cur['device'] if cur else '<name>'}")
    return 0


def main(argv):
    try:
        return dict(login=login, logout=logout)[argv[0]](argv[1:])
    except Failed as e:
        print(f"taskq {argv[0]}: {e}", file=sys.stderr)
        return e.code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

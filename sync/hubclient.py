#!/usr/bin/env python3
"""A machine signed in to a hub: it uses the hub API over the network with a device key (sync/devices.py; protocol in proto.py).

    taskq login <url>     sign this machine in: reads the key taskq device add printed on the hub, checks it with the hub, keeps it
    taskq login           the hub this machine is signed in to, and whether the hub still takes its key
    taskq logout          forget the key here (the hub takes it until taskq device rm there)

Signed in, these read-only commands are answered by the hub instead of this machine. They are drawn from the same documents
as on the hub (monitor/views.py), so they print what they print there:

    taskq status [--all | <machine> | <words>...]
    taskq problems
    taskq why <key> [--json]
    taskq hub get <document> [<parameter>=<value> ...]

With a key of scope operate, these change the hub queue: the hub runs them (proto.API_ACTIONS, taskq hub do there), records
who asked (by: device <name>), and this machine prints what they printed there and exits with their exit code:

    taskq nice --nice N [-n] <key>...
    taskq stop [--why TEXT] <key>...
    taskq resume <key>...
    taskq retry [--site EXECUTOR] [--exp EXP] [--all-failed] [<key>...]

bin/taskq decides when (answers() names the forms the hub holds): never with --here, --project or TASKQ_PROJECT, inside a
task, or on the project's hub itself. Every answer must carry the hub's signature for that very request (proto.DEVICE_SIG);
one without it is not used, so a server that is not the hub, or anything in between, cannot put words in the hub's mouth.
An action whose answer is lost on the way may still have run: taskq hub get ops lists what ran, and who asked.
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
import socket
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
import devices  # noqa: E402
import tunnel  # noqa: E402
import views  # noqa: E402

TIMEOUT = P.API_TIMEOUT + 15  # seconds for one answer: the hub may take API_TIMEOUT to make it
DO_TIMEOUT = P.API_DO_WAIT + P.API_DO_TIMEOUT + 20  # for an action: it may wait for the one before
MAY_HAVE_RUN = "; the hub may have run it all the same (taskq hub get ops lists what ran)"
# as taskq hub get and taskq hub do on the hub; other refusals: 1
CODES = dict(bad_request=P.EXIT["api_bad"], not_allowed=P.EXIT["api_bad"], forbidden=P.EXIT["api_forbidden"], not_found=P.EXIT["api_none"])


class Failed(Exception):
    """No usable answer: the command says why and exits with code."""

    def __init__(self, text, code=1):
        super().__init__(text)
        self.code = code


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

    def ask(self, target, body=None):
        """GET target (path and query, exactly as sent), or POST body (JSON) to it -> (status, body) of an answer the hub signed
        for that request; raises Failed."""
        method = "GET" if body is None else "POST"
        auth, nonce = devices.credential(self.name, self.secret, method, target, body or b"")
        head = {"Authorization": auth, "User-Agent": P.DEVICE_UA, "Accept": "application/json", "Accept-Encoding": "gzip"}
        if body is not None:
            head["Content-Type"] = "application/json"
        req = urllib.request.Request(self.url + target, data=body, headers=head, method=method)
        try:
            with OPEN(req, timeout=TIMEOUT if body is None else DO_TIMEOUT) as r:
                status, head, body = r.status, r.headers, r.read()
        except urllib.error.HTTPError as e:
            status, head, body = e.code, e.headers, e.read()
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
            why = getattr(e, "reason", None) or e
            sent = method == "POST" and not isinstance(why, (ConnectionRefusedError, socket.gaierror))
            raise Failed(f"cannot reach the hub at {self.url}: {why}" + (MAY_HAVE_RUN if sent else ""))
        if (head.get("Content-Encoding") or "").lower() == "gzip":
            try:
                body = gzip.decompress(body)
            except (OSError, EOFError):
                raise Failed(f"the answer from {self.url} cannot be unpacked; not used")
        sig = head.get(P.DEVICE_SIG)
        if sig is None and status == 401:
            raise Failed(self.refused(head))
        if sig is None and method == "POST" and status == 405:
            raise Failed(f"the hub at {self.url} runs no actions: its taskq is older than this one (taskq self update there)")
        if sig is None and method == "POST" and status == 400:
            raise Failed(f"the hub at {self.url} did not take the request: {body[:300].decode('utf-8', 'replace')}")
        if sig is None and 300 <= status < 400:
            raise Failed(f"{self.url} sends {P.DEVICE_PREFIX} on to {head.get('Location')}: the proxy there must pass {P.DEVICE_PREFIX} "
                         "to the hub's file service without a sign-in")
        if sig is None and status >= 500:
            raise Failed(f"no answer from the hub at {self.url}: something in front of it answered HTTP {status} instead (the hub's file "
                         "service is down, or did not answer in time)" + (MAY_HAVE_RUN if method == "POST" else ""))
        if not hmac.compare_digest(sig or "", devices.reply_sig(self.secret, self.name, nonce, status, body)):
            raise Failed(f"the answer from {self.url} (HTTP {status}) is not signed by the hub for this request: another server at that "
                         "address, or it was changed on the way; not used")
        return status, body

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
        status, body = self.ask(P.DEVICE_PREFIX + P.API_PATH + name + (f"?{q}" if q else ""))
        try:
            o = json.loads(body)
        except ValueError:
            o = None
        if not isinstance(o, dict):
            raise Failed(f"the hub's answer for {name} is not a JSON object (HTTP {status})")
        if status == 200:
            return o, body
        e = o.get("error") if isinstance(o.get("error"), dict) else {}
        raise Refused(str(e.get("kind")), str(e.get("text")), body)

    def do(self, name, params):
        """Run an action with its parameters (a dict) -> what the hub answered (proto.API_DONE); raises Refused or Failed."""
        if not re.fullmatch(P.API_NAME, name):
            raise Refused("not_found", f"no action {name}", None)
        status, body = self.ask(P.DEVICE_PREFIX + P.API_PATH + name, json.dumps(params, ensure_ascii=False, separators=(",", ":")).encode())
        try:
            o = json.loads(body)
        except ValueError:
            o = None
        if not isinstance(o, dict):
            raise Failed(f"the hub's answer for {name} is not a JSON object (HTTP {status})")
        if status == 200 and all(k in o for k in P.API_DONE):
            return o
        e = o.get("error") if isinstance(o.get("error"), dict) else {}
        raise Refused(str(e.get("kind")), str(e.get("text")), body)

    def need(self, name, params=()):
        """A document the command cannot do without -> it; raises Failed."""
        try:
            return self.get(name, params)[0]
        except Refused as e:
            raise Failed(f"the hub refused {name}: {e.text} ({e.kind})")

    def hello(self):
        """-> the caller the hub sees (proto.API_CALLER); raises Failed unless it is this device."""
        status, body = self.ask(P.DEVICE_PREFIX + P.API_PATH)
        try:
            c = json.loads(body)["caller"]
        except (ValueError, KeyError, TypeError):
            c = None
        if status != 200 or not isinstance(c, dict) or (c.get("kind"), c.get("name")) != ("device", self.name):
            raise Failed(f"the hub at {self.url} did not answer as expected (HTTP {status}): {body[:200].decode('utf-8', 'replace')}")
        return c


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


def action_form(name):
    """The command line of an action as taskq <name> takes it on the hub, from proto.API_ACTIONS and API_ARGS."""
    needs, takes, scope, text = P.API_ACTIONS[name]
    ap = argparse.ArgumentParser(prog=f"taskq {name}", description=f"{text[0].upper()}{text[1:]}. Run by the hub this machine is signed in to "
                                 f"(taskq login), for a device key of scope {scope}; --here: this machine's own queue.")
    for k in needs + takes:
        kind, flags, about = P.API_ARGS[k]
        if not flags:
            ap.add_argument(k, nargs="+" if k in needs else "*", help=about)
        elif kind == "bool":
            ap.add_argument(*flags, dest=k, action="store_true", help=about)
        else:
            ap.add_argument(*flags, dest=k, type=int if kind == "int" else str, required=k in needs, help=about)
    return ap


def act(name):
    def run(hub, argv):
        a = vars(action_form(name).parse_args(argv))
        params = {k: v for k, v in a.items() if v is not None and v is not False and v not in ([], "")}
        try:
            o = hub.do(name, params)
        except Refused as e:
            if e.kind == "forbidden":
                raise Failed(f"the hub refused: {e.text}. To let device {hub.name} change the queue, on the hub: taskq device add {hub.name} "
                             f"--replace --scope operate; here: taskq login {hub.url}", CODES["forbidden"])
            raise Failed(f"the hub refused {name}: {e.text} ({e.kind})", CODES.get(e.kind, 1))
        for k, f in (("out", sys.stdout), ("err", sys.stderr)):
            for ln in o[k] if isinstance(o[k], list) else []:
                print(ln, file=f)
        return o["rc"] if isinstance(o["rc"], int) and not isinstance(o["rc"], bool) else 1
    return run


FORMS = {"status": status, "problems": problems, "why": why, "hub get": hub_get, **{n: act(n) for n in P.API_ACTIONS}}


def answers(cmd, argv):
    """Whether a signed-in machine has the hub answer or run this command line: the forms the documents and actions hold."""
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
    acts = ", ".join(n for n, (_, _, need, _) in P.API_ACTIONS.items() if P.covers(scope, need))
    return "taskq status, problems, why and hub get ask the hub" + (f", and taskq {acts} have it run them" if acts else "")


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

#!/usr/bin/env python3
"""Hub side of the resident agents (sync/agent.py): the mailbox, the file server's /agent/ routes, the ssh stand-in xssh and
taskq site agent install|start|status.

Mailbox: <tunnel server dir>/agent/<machine>/ (private to this account, next to the file server's sessions)
    key                 the machine's secret (0600); the agent holds a copy in ~/.taskq/config/agent-<machine>.json
    seen, info.json     when the agent last called, and what it reported (host, pid, agent sha, python, commands running);
                        info.json also keeps the last PAIRS [pid, host, time of its last call] of the processes that called,
                        one entry per run of calls from one process (turns)
    inbox/<id>.json     a command waiting for the agent {id, cmd, ts, sig}; the agent's next poll moves it to run/
    run/<id>.json       claimed; run/<id>.in (+ .eof once the caller's stdin closed), .out, .err, .rc, .alive (touched by the
                        caller while it waits), .cancel, .started (one launch attempt and its latest heartbeat)
xssh takes ssh's arguments, the host being a machine name, --machine <name>, or an ssh name: for a machine with agent=True in
the machine table it runs the command through that machine's agent, streaming stdin, stdout and stderr both ways like ssh;
a machine named otherwise goes to the real ssh with its ssh entry; anything else runs the real ssh as given.
An agent not seen for STALE seconds (proto.AGENT_STALE) is unreachable: exit 255 at once, like ssh.
"""
import json
import os
import re
import secrets
import select
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import agent as A  # noqa: E402
import proto as P  # noqa: E402

STALE = float(os.environ.get("TASKQ_AGENT_STALE", P.AGENT_STALE))
GONE = float(os.environ.get("TASKQ_AGENT_GONE", 30))  # caller's .alive older than this: it gave up (killed), stop the command
CLAIM = float(os.environ.get("TASKQ_AGENT_CLAIM", 60))  # a command not picked up within this: unreachable
PAIRS = 4
ID_RE = re.compile(r"[0-9a-f]{24}")
CODE = os.environ.get("TASKQ_AGENT_CODE") or os.path.join(HERE, "agent.py")  # the variable: tests only
OPT_ARG = set("BbcDEeFIiJLlmOoPpQRSWw")  # ssh options that take a value


def mailbox(d, m=None, *parts):
    if m is not None and not A.machine_id(m):
        raise ValueError("invalid agent machine identifier")
    return os.path.join(d, "agent", *([m] if m is not None else []), *parts)


def read_key(d, m):
    try:
        with open(mailbox(d, m, "key")) as f:
            return f.read().strip()
    except OSError:
        return None


def make_key(d, m):
    k = read_key(d, m)
    if k:
        return k
    for sub in ("inbox", "run"):
        os.makedirs(mailbox(d, m, sub), mode=0o700, exist_ok=True)
    write_atomic(mailbox(d, m, "key"), secrets.token_hex(32).encode())
    return read_key(d, m)


def age(path):
    try:
        return time.time() - os.stat(path).st_mtime
    except OSError:
        return None


def touch(path):
    with open(path, "a"):
        pass
    os.utime(path)


def write_atomic(path, data, mode=0o600):
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def read_info(d, m):
    try:
        with open(mailbox(d, m, "info.json")) as f:
            info = json.load(f)
    except (OSError, ValueError):
        return {}
    return info if isinstance(info, dict) else {}


def resident(d):
    """The file server stays up while any machine has a mailbox (an agent may call at any time)."""
    try:
        return any(os.path.isfile(mailbox(d, m, "key")) for m in os.listdir(mailbox(d)))
    except OSError:
        return False


def code_bytes():
    with open(CODE, "rb") as f:
        return f.read()


# ---------------- server side (inside tunnel.py _serve) ----------------

class Box:
    def __init__(self, d):
        self.d, self.nonces, self.lock, self.info_lock = d, {}, threading.Lock(), threading.Lock()
        self.code = (None, None, None)  # (mtime, bytes, sha)

    def agent_code(self):
        st = os.stat(CODE).st_mtime_ns
        if self.code[0] != st:
            b = code_bytes()
            self.code = (st, b, A.sha256(b))
        return self.code[1], self.code[2]

    def fresh_nonce(self, nonce, now):
        with self.lock:
            if nonce in self.nonces:
                return False
            if len(self.nonces) > 10000 or not hasattr(self, "pruned") or now - self.pruned > 60:
                self.nonces = {k: v for k, v in self.nonces.items() if now - v < 2 * P.AGENT_SKEW}
                self.pruned = now
            self.nonces[nonce] = now
            return True

    def handle(self, h, method):
        u = urllib.parse.urlsplit(h.path)
        seg = u.path.split("/")
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        n = int(h.headers.get("Content-Length") or 0)
        if n < 0 or n > A.CHUNK + (1 << 20):
            return send(h, 413)
        body = h.rfile.read(n) if n else b""
        if len(seg) < 4 or not A.machine_id(seg[2]):
            return send(h, 404)
        m = seg[2]
        key = read_key(self.d, m)
        ts, nonce, sig = (h.headers.get(x, "") for x in (A.H_TS, A.H_NONCE, A.H_SIG))
        now = time.time()
        if not key or not ts.isdigit() or abs(now - int(ts)) > P.AGENT_SKEW or not re.fullmatch(r"[0-9a-f]{32}", nonce) or \
                not A.hmac.compare_digest(sig, A.sign(key, "req", m, ts, nonce, method, h.path, A.sha256(body))) or \
                not self.fresh_nonce(nonce, now):
            return send(h, 403)
        mb = lambda *p: mailbox(self.d, m, *p)  # noqa: E731
        touch(mb("seen"))
        if h.headers.get(A.H_INFO):
            try:
                self.note(m, json.loads(h.headers[A.H_INFO]), now)
            except ValueError:
                pass
        op, cid = seg[3], (seg[4] if len(seg) > 4 else "")
        code, sha = self.agent_code()
        if op == "next" and method == "GET":
            # An older agent must update before it can take work: without
            # start confirmation, a queued cancellation could run anyway.
            if q.get("confirm") != "1":
                time.sleep(min(A.WAIT, 1))
                return send(h, 204, b"", {A.H_CODE: sha})
            end = now + min(float(q.get("wait", 0)), A.WAIT)
            while True:
                for f in sorted(os.listdir(mb("inbox")), key=lambda f: age(mb("inbox", f)) or 0, reverse=True):
                    if not f.endswith(".json") or not ID_RE.fullmatch(f[:-5]):
                        continue
                    cid = f[:-5]
                    if self.cancelled(m, cid, queued=True):
                        continue
                    # A stopped agent may have an outstanding long poll. Do not
                    # give it the first command intended for its replacement.
                    if select.select([h.connection], [], [], 0)[0]:
                        return
                    try:
                        os.rename(mb("inbox", f), mb("run", f))
                    except OSError:
                        continue
                    if self.cancelled(m, cid):
                        continue
                    with open(mb("run", f), "rb") as fh:
                        spec = fh.read()
                    # A lost reply does not prove the agent did not receive it.
                    # Never put an ambiguous command back into the inbox.
                    return send(h, 200, spec, {A.H_CODE: sha})
                if time.time() >= end:
                    return send(h, 204, b"", {A.H_CODE: sha})
                time.sleep(0.05)
        if op == "code" and method == "GET":
            return send(h, 200, code, {A.H_DATA_SIG: A.sign(key, "code", m, sha)})
        if op == "alive" and method == "POST":
            try:
                ids = [i for i in json.loads(body.decode()) if isinstance(i, str) and ID_RE.fullmatch(i)]
            except ValueError:
                return send(h, 400)
            cancel = []
            for i in ids:
                if self.cancelled(m, i):
                    cancel.append(i)
                    continue
                try:
                    os.utime(mb("run", i + ".started"))
                except FileNotFoundError:
                    pass  # still waiting for confirmation or already cleaned
            return send(h, 200, json.dumps(dict(cancel=cancel)).encode())
        if not ID_RE.fullmatch(cid) or not os.path.exists(mb("run", cid + ".json")):
            return send(h, 410)
        if op == "start" and method == "POST":
            if not re.fullmatch(rb"[0-9a-f]{32}", body) or not self.confirm_start(m, cid, body):
                return send(h, 410)
            return send(h, 200, b"", {A.H_DATA_SIG: A.sign(key, "start", m, cid, body.decode())})
        if op == "in" and method == "GET":
            off = int(q.get("off", "0"))
            end = now + A.WAIT
            while True:
                eof = os.path.exists(mb("run", cid + ".eof"))  # before the size: once .eof exists, .in is complete
                size = os.path.getsize(mb("run", cid + ".in")) if os.path.exists(mb("run", cid + ".in")) else 0
                cancel = self.cancelled(m, cid)
                if size > off or eof or cancel or time.time() >= end:
                    break
                time.sleep(0.05)
            b = b""
            if size > off:
                with open(mb("run", cid + ".in"), "rb") as fh:
                    fh.seek(off)
                    b = fh.read(min(A.CHUNK, size - off))
            last = int(eof and off + len(b) >= size)
            return send(h, 200, b, {A.H_EOF: str(last), A.H_CANCEL: str(int(cancel)),
                                    A.H_DATA_SIG: A.sign(key, "in", m, cid, off, A.sha256(b), last)})
        if op == "out" and method == "POST" and q.get("s") in ("out", "err"):
            p, off = mb("run", f"{cid}.{q['s']}"), int(q.get("off", "-1"))
            size = os.path.getsize(p) if os.path.exists(p) else 0
            if off == size:
                with open(p, "ab") as fh:
                    fh.write(body)
            elif off < 0 or off + len(body) > size:  # a gap: the agent lost track
                return send(h, 409)
            return send(h, 200)
        if op == "done" and method == "POST" and re.fullmatch(r"-?\d+", q.get("rc", "")):
            write_atomic(mb("run", cid + ".rc"), q["rc"].encode())
            return send(h, 200)
        return send(h, 404)

    def note(self, m, info, now):
        """info.json: what the agent reported, with pairs."""
        if not isinstance(info, dict):
            return
        with self.info_lock:
            pairs = read_info(self.d, m).get("pairs") or []
            me = [info.get("pid"), info.get("host")]
            if pairs and pairs[-1][:2] == me:
                pairs[-1][2] = now
            else:
                pairs = (pairs + [me + [now]])[-PAIRS:]
            write_atomic(mailbox(self.d, m, "info.json"), json.dumps(dict(info, pairs=pairs)).encode())

    def cancelled(self, m, cid, queued=False):
        run = mailbox(self.d, m, "run", cid)
        a = age(run + ".alive")
        return (not queued and not os.path.exists(run + ".json")) or os.path.exists(run + ".cancel") or a is None or a > GONE

    def confirm_start(self, m, cid, attempt):
        """Commit launch to one attempt. Only its idempotent HTTP retry can be acknowledged again."""
        run = mailbox(self.d, m, "run", cid)
        with self.lock:
            if self.cancelled(m, cid) or os.path.exists(run + ".rc"):
                return False
            try:
                with open(run + ".started", "rb") as f:
                    if f.read() != attempt:
                        return False
            except FileNotFoundError:
                write_atomic(run + ".started", attempt)
            return not self.cancelled(m, cid)

    def prune(self):
        """Drop finished or abandoned commands' files (their caller is gone for an hour), and inbox entries nobody claimed."""
        try:
            ms = os.listdir(mailbox(self.d))
        except OSError:
            return
        for m in ms:
            for sub, limit in (("inbox", 2 * CLAIM), ("run", 3600)):
                try:
                    names = os.listdir(mailbox(self.d, m, sub))
                except OSError:
                    continue
                ids = {f.split(".", 1)[0] for f in names if ID_RE.fullmatch(f.split(".", 1)[0])}
                for i in ids:
                    base = mailbox(self.d, m, sub, i)
                    if sub == "run":
                        a = age(base + ".alive")
                    else:  # the newest of its files: a command still being written has only its temp file (write_atomic)
                        a = min((x for x in (age(mailbox(self.d, m, sub, f)) for f in names if f.split(".", 1)[0] == i) if x is not None),
                                default=None)
                    if a is None or a > limit:
                        for f in names:
                            if f.split(".", 1)[0] == i:
                                try:
                                    os.unlink(mailbox(self.d, m, sub, f))
                                except OSError:
                                    pass


def send(h, code, body=b"", headers=None):
    h.send_response(code)
    for k, v in (headers or {}).items():
        h.send_header(k, v)
    h.send_header("Content-Length", str(len(body)))
    h.send_header("Cache-Control", "no-store, no-transform, private")
    h.end_headers()
    h.wfile.write(body)


# ---------------- caller side (xssh) ----------------

def tunnel():
    import tunnel as T
    return T


def server():
    """Return the mailbox directory after asking the local file server to start if allowed."""
    import contextlib
    T = tunnel()
    d = T.srv_dir()
    with contextlib.redirect_stdout(sys.stderr):  # xssh's stdout is the command's output
        T.ensure_server(T.bind(), d, T.server_key(d))
    return d


def agent_machines():
    M = tunnel().machines()
    return M, [n for n, entry in M.MACHINES.items() if entry.get("agent") and A.machine_id(n)]


def parse_ssh(argv):
    """ssh's arguments → (options dict of the ones we act on, host, command words); None when there is no host."""
    opts, i = {}, 0
    while i < len(argv) and argv[i].startswith("-") and argv[i] != "-":
        a = argv[i]
        if a == "--":
            i += 1
            break
        if a == "--machine":
            opts["machine"] = argv[i + 1] if i + 1 < len(argv) else ""
            if i + 1 >= len(argv):
                return opts, None, []
            i += 2
            continue
        j = 1
        while j < len(a):
            c = a[j]
            if c in OPT_ARG:
                v = a[j + 1:] or (argv[i + 1] if i + 1 < len(argv) else "")
                if not a[j + 1:]:
                    i += 1
                opts.setdefault(c, []).append(v)
                break
            opts[c] = True
            j += 1
        i += 1
    rest = argv[i:]
    if "machine" in opts:
        return opts, None, rest
    if not rest:
        return None
    return opts, rest[0], rest[1:]


def real_ssh(argv):
    import common as C
    p = C.real_ssh_argv()[0]
    os.execvp(p, [p, *argv])


def xssh_main(argv):
    p = parse_ssh(argv)
    if p is None:
        return real_ssh(argv)
    opts, host, words = p

    def refused(reason):
        sys.stderr.write(f"xssh: {reason}\n")
        return 255

    # With no project context, a raw SSH destination keeps normal SSH semantics.
    try:
        M, ag = agent_machines()
    except Exception as e:  # noqa: BLE001
        return refused(e) if host is None else real_ssh(argv)
    if "machine" in opts:
        name = opts["machine"]
    else:
        try:
            name = host if host in M.MACHINES else M.by_ssh(host)
        except ValueError as e:
            return refused(e)
    if name is None:
        return real_ssh(argv)
    if name not in M.MACHINES:
        return refused(f"no {name} in the machine table")
    # From here on the target is configured. Failure cannot send the same command to a different transport.
    try:
        entry = M.machine(name)
        if entry.get("agent") and name not in ag:
            return refused(f"{name} has an invalid agent identifier")
        if name not in ag:
            to = entry.get("ssh")
            if not to:
                return refused(f"{name} has no configured SSH destination")
            pre = argv[:len(argv) - len(words) - (host is not None)]
            k = pre.index("--machine") if "--machine" in pre else len(pre)
            return real_ssh(pre[:k] + pre[k + 2:] + [to] + words)
        store = M.store()
        if M.whoami() != store:
            return refused(f"{name} is reached through its agent, which only the store ({store}) can use")
        unsupported = set(opts) - {"machine", "O", "n"}
        if unsupported:
            return refused("SSH options cannot be applied to an agent; use a configured SSH destination explicitly")
        d = server()
    except Exception as e:  # noqa: BLE001
        return refused(e)
    if "O" in opts:  # -O check / exit (an ssh master): the agent stands for it
        a = age(mailbox(d, name, "seen"))
        return 0 if a is not None and a < STALE else 255
    return Call(d, name, " ".join(words), stdin=not opts.get("n")).run()


class Call:
    def __init__(self, d, m, cmd, stdin=True):
        self.d, self.m, self.cmd, self.stdin = d, m, cmd, stdin
        self.id = secrets.token_hex(12)
        self.run_ = mailbox(d, m, "run", self.id)
        self.input_error = None

    def fail(self, msg):
        sys.stderr.write(f"xssh: {self.m}: {msg}\n")
        return 255

    def seen_age(self):
        return age(mailbox(self.d, self.m, "seen"))

    def wait_seen(self):
        """The agent called within STALE seconds; right after the server (re)started, give it one retry interval to call."""
        a = self.seen_age()
        if a is not None and a < STALE:
            return True
        end = time.time() + min(STALE, 35)
        start = time.time()
        while time.time() < end:
            a = self.seen_age()
            if a is not None and a < time.time() - start + 1:
                return True
            time.sleep(0.2)
        return False

    def pump_stdin(self):
        try:
            with open(self.run_ + ".in", "ab", buffering=0) as f:
                if self.stdin and sys.stdin is not None and not os.isatty(0):
                    while b := os.read(0, 1 << 20):
                        buf = memoryview(b)
                        while buf:
                            n = f.write(buf)
                            if not n:
                                raise OSError("short stdin spool write")
                            buf = buf[n:]
            touch(self.run_ + ".eof")  # only a confirmed EOF completes stdin
        except OSError as e:
            self.input_error = str(e)
            touch(self.run_ + ".cancel")

    def cleanup(self):
        for f in os.listdir(os.path.dirname(self.run_)):
            if f.startswith(self.id + "."):
                try:
                    os.unlink(os.path.join(os.path.dirname(self.run_), f))
                except OSError:
                    pass
        try:
            os.unlink(mailbox(self.d, self.m, "inbox", self.id + ".json"))
        except OSError:
            pass

    def give_up(self, *_):
        touch(self.run_ + ".cancel")
        try:
            os.unlink(mailbox(self.d, self.m, "inbox", self.id + ".json"))
        except FileNotFoundError:
            if os.path.exists(self.run_ + ".started"):
                os.write(2, b"xssh: cancellation requested after launch confirmation; outcome unknown\n")
        os._exit(255)

    def run(self):
        key = read_key(self.d, self.m)
        if not key:
            return self.fail("no agent key on the hub (taskq site agent install)")
        if not self.wait_seen():
            a = self.seen_age()
            return self.fail(f"agent not seen {'ever' if a is None else f'for {int(a)}s'} (taskq site agent status)")
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP, signal.SIGPIPE):
            signal.signal(sig, self.give_up)
        touch(self.run_ + ".alive")
        open(self.run_ + ".in", "ab").close()
        ts = str(int(time.time()))
        spec = dict(id=self.id, cmd=self.cmd, ts=ts, sig=A.sign(key, "cmd", self.m, self.id, ts, self.cmd))
        write_atomic(mailbox(self.d, self.m, "inbox", self.id + ".json"), json.dumps(spec).encode())
        threading.Thread(target=self.pump_stdin, daemon=True).start()
        try:
            return self.stream()
        except BrokenPipeError:
            self.give_up()
        finally:
            if not os.path.exists(self.run_ + ".cancel"):
                self.cleanup()

    def stream(self):
        start, offs, beat, pause = time.time(), {"out": 0, "err": 0}, 0, 0.02
        while True:
            now = time.time()
            if self.input_error is not None:
                return self.fail(f"stdin transfer failed: {self.input_error}")
            if now - beat > min(5, GONE / 3):
                touch(self.run_ + ".alive")
                beat = now
            rc = None
            if os.path.exists(self.run_ + ".rc"):
                with open(self.run_ + ".rc") as f:
                    rc = int(f.read().strip() or 255)
            got = False
            for s, fd in (("out", 1), ("err", 2)):
                try:
                    with open(f"{self.run_}.{s}", "rb") as f:
                        f.seek(offs[s])
                        b = f.read()
                except FileNotFoundError:
                    continue
                if b:
                    offs[s] += len(b)
                    got = True
                    while b:
                        b = b[os.write(fd, b):]
            if rc is not None:
                return rc
            lease = age(self.run_ + ".started")
            if lease is None and now - start > CLAIM:
                touch(self.run_ + ".cancel")
                return self.fail(f"no launch confirmation within {int(CLAIM)}s; not replaying")
            if lease is not None and lease >= STALE:
                touch(self.run_ + ".cancel")
                return self.fail("command heartbeat stopped; outcome unknown, not replaying")
            pause = 0.02 if got else min(pause * 1.5, 0.2)
            time.sleep(pause)


# ---------------- taskq site agent ----------------

BOOT = r'''
import json, os, subprocess, sys
if sys.version_info < (3, 6):
    sys.exit("python %s is too old for the agent (3.6+)" % sys.version.split()[0])
d = json.load(sys.stdin)
h = os.environ.get("TASKQ_AGENT_HOME") or os.path.expanduser("~")
def path(key):
    new, old = (os.path.join(h, rel) for rel in d["paths"][key])
    return old if not os.path.exists(new) and os.path.exists(old) else new
p, py = path("code"), sys.executable
if "code" not in d:
    os.execv(py, [py, p, "ensure", d["machine"]])
cf = path("config")
os.makedirs(os.path.dirname(p), exist_ok=True)
os.makedirs(os.path.dirname(cf), mode=0o700, exist_ok=True)
with open(p + ".tmp", "w") as f:
    f.write(d["code"])
try:
    if subprocess.call([py, p + ".tmp", "selftest"]) or subprocess.call([py, p + ".tmp", "stop", d["machine"]]):
        sys.exit("the previous agent could not be drained; the installed files were left unchanged")
    os.replace(p + ".tmp", p)
finally:
    if os.path.exists(p + ".tmp"):
        os.remove(p + ".tmp")
fd = os.open(cf + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
os.write(fd, json.dumps(d["conf"]).encode())
os.close(fd)
os.replace(cf + ".tmp", cf)
r1 = subprocess.call([py, p, "cron", d["machine"], py]) if d["cron"] else 0
r2 = subprocess.call([py, p, "ensure", d["machine"]])
r3 = subprocess.call([py, p, "ready", d["machine"]]) if not r2 else 1
print("crontab %s, agent %s, python %s %s" % ("FAILED" if r1 else "ok" if d["cron"] else "skipped",
      "FAILED" if r2 or r3 else "started", py, sys.version.split()[0]))
print("agent log: %s" % path("log"))
sys.exit(1 if r1 or r2 or r3 else 0)
'''


class NoBootstrap(Exception):
    """The real ssh cannot put that machine's agent there or start it now (no_bootstrap says why)."""


def no_bootstrap(name, timeout=30):
    """Why the real ssh cannot put that machine's agent there or start it now, None when it can: the machine has no ssh (it shares
    the hub's files but not its processes), or has ssh_master and that persistent connection is down (opening another would
    sign in again, and repeated sign-ins can lock the account)."""
    ent = tunnel().machines().machine(name)
    if not ent.get("ssh"):
        return (f"{name} has no ssh and is reached only through its agent, so its agent cannot be put there or started from here; "
                f"on {name} its crontab line starts it every minute (agent.py ensure {name})")
    import common as C
    if ent.get("ssh_master") and not C.master_up(ent["ssh"], timeout=timeout):
        return (f"its persistent ssh connection ({ent['ssh']}) is down, and opening another would sign in again (repeated sign-ins "
                f"can lock the account): open it on this machine first, then try again")
    return None


def on(name, script, inp, timeout=120):
    """Run a bash line on that machine over the real ssh to put its agent there or start it (bootstrap only); NoBootstrap when
    no_bootstrap says it cannot."""
    deadline = time.monotonic() + timeout
    why = no_bootstrap(name, timeout=min(30, timeout))
    if why:
        raise NoBootstrap(why)
    import common as C
    cmd = [*C.real_ssh_argv(), tunnel().machines().machine(name)["ssh"], f"bash -c {shlex.quote(script)}"]
    left = deadline - time.monotonic()
    if left <= 0:
        raise subprocess.TimeoutExpired(cmd, timeout)
    return subprocess.run(cmd, input=inp, capture_output=True, text=True, timeout=left)


def bootstrap(name, *, timeout=120, **kwargs):
    """Send both locations. Only the target account knows which files already exist."""
    script = f"py=$(command -v python3) || {{ echo 'no python3 on PATH' >&2; exit 1; }}; exec \"$py\" -c {shlex.quote(BOOT)}"
    paths = {k: A.file_paths(k, name) for k in ("code", "config", "log")}
    return on(name, script, json.dumps(dict(machine=name, paths=paths, **kwargs)), timeout=timeout)


def install(name, cron=True):
    if not A.machine_id(name):
        print("invalid agent machine identifier", file=sys.stderr)
        return 2
    M = tunnel().machines()
    if name not in M.MACHINES:
        print(f"{name}: not in the machine table", file=sys.stderr)
        return 2
    me = M.whoami()
    transfer = me and M.machine(me).get("transfer")
    if not transfer:
        print("run on the hub (the machine with the file server, transfer in the machine table)", file=sys.stderr)
        return 2
    why = no_bootstrap(name)
    if why:
        print(f"{name}: {why}", file=sys.stderr)
        return 2
    d = server()
    key = make_key(d, name)
    url = os.environ.get("TASKQ_AGENT_URL", transfer[0])
    blob = code_bytes()
    expected_sha = A.sha256(blob)
    try:
        r = bootstrap(name, code=blob.decode(), cron=cron, conf=dict(machine=name, url=url, key=key))
    except NoBootstrap as e:
        print(f"{name}: {e}", file=sys.stderr)
        return 2
    lines = r.stdout.splitlines()
    reports = [line.split() for line in lines if line.startswith("ready-agent ")]
    visible = "\n".join(line for line in lines if not line.startswith("ready-agent "))
    print(f"{name}: {(visible + r.stderr).strip()}")
    if r.returncode or len(reports) != 1:
        return 1
    report = reports[0]
    if len(report) != 3 or re.fullmatch(r"[0-9a-f]{32}", report[1]) is None or report[2] != expected_sha:
        print(f"{name}: the newly installed agent was not confirmed", file=sys.stderr)
        return 1
    instance = report[1]
    for _ in range(120):
        info = read_info(d, name)
        if info.get("instance") == instance and info.get("sha") == expected_sha:
            print(f"{name}: agent calling the hub ({url})")
            return 0
        time.sleep(0.5)
    print(f"{name}: the installed agent has not called the hub within 60s ({url}); see the agent log above", file=sys.stderr)
    return 1


def start(name, timeout=120):
    if not A.machine_id(name):
        print("invalid agent machine identifier", file=sys.stderr)
        return 2
    try:
        r = bootstrap(name, timeout=timeout)
    except NoBootstrap as e:
        print(f"{name}: {e}", file=sys.stderr)
        return 2
    print(f"{name}: {'started (or already running)' if r.returncode == 0 else 'FAILED: ' + (r.stdout + r.stderr).strip()}")
    return r.returncode


def ages():
    """Machines with agent=True → seconds since their agent last called (None: never). For the pass and hub run."""
    try:
        _, ag = agent_machines()
        try:
            d = tunnel().srv_dir(create=False)
        except FileNotFoundError:
            return dict.fromkeys(ag)
    except Exception:  # noqa: BLE001
        return {}
    return {n: age(mailbox(d, n, "seen")) for n in ag}


def turns(now=None):
    """Machines with agent=True whose agents take turns calling the hub (a shared home on several login nodes, where the agent's
    lock does not hold): the process that called last also called before another one did, within AGENT_DOWN -> {machine: the
    processes seen within AGENT_DOWN, in words}. For the pass."""
    now = time.time() if now is None else now
    try:
        _, ag = agent_machines()
        d = tunnel().srv_dir(create=False)
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for n in ag:
        pairs = read_info(d, n).get("pairs") or []
        if any(p[:2] == pairs[-1][:2] and now - p[2] < P.AGENT_DOWN for p in pairs[:-1]):
            out[n] = ", ".join(sorted({f"{h} pid {p}" for p, h, t in pairs if now - t < P.AGENT_DOWN}))
    return out


def status(names, as_json=False):
    M, ag = agent_machines()
    d = tunnel().srv_dir()
    try:
        boxed = set(os.listdir(mailbox(d)))
    except OSError:
        boxed = set()
    want = A.sha256(code_bytes())
    rows = []
    for n in names or sorted(set(ag) | (boxed & set(M.MACHINES))):
        info = read_info(d, n)
        a = age(mailbox(d, n, "seen"))
        rows.append(dict(machine=n, enabled=n in ag, installed=read_key(d, n) is not None, seen=None if a is None else round(a),
                         up=a is not None and a < STALE, host=info.get("host"), pid=info.get("pid"), python=info.get("py"),
                         running=info.get("running"), current=info.get("sha") == want))
    if as_json:
        print(json.dumps(rows))
        return 0
    for r in rows:
        st = "never called" if r["seen"] is None else (f"up (seen {r['seen']}s ago)" if r["up"] else f"DOWN (seen {r['seen']}s ago)")
        extra = f", {r['host']} pid {r['pid']}, python {r['python']}, {r['running']} running" if r["host"] else ""
        print(f"{r['machine']}: {st}{extra}{'' if r['current'] or not r['host'] else ', older agent (updates itself when idle)'}"
              f"{'' if r['enabled'] else ', not used yet (agent=True not in the machine table)'}"
              f"{'' if r['installed'] else ', not installed'}")
    return 0


USAGE = """taskq site agent install <machine>... [--no-cron]   put the agent there (ssh once) and start it
taskq site agent start <machine>...                  start it again over ssh (when cron cannot)
taskq site agent status [<machine>...] [--json]      when each agent last called the hub, its host, python and version"""


def main(argv, prog="taskq site agent"):
    if not argv or argv[0] in ("-h", "--help"):
        print(USAGE)
        return 0 if argv else 2
    cmd, rest = argv[0], argv[1:]
    names = [a for a in rest if not a.startswith("-")]
    if cmd == "install" and names:
        return max(install(n, cron="--no-cron" not in rest) for n in names)
    if cmd == "start" and names:
        return max(start(n) for n in names)
    if cmd == "status":
        return status(names, "--json" in rest)
    print(USAGE, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

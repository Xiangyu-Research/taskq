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
import fcntl
import json
import shutil
import os
import re
import secrets
import select
import shlex
import signal
import stat
import subprocess
import tempfile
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
CHANGE_RE = re.compile(r"[0-9a-f]{64}")
CODE = os.environ.get("TASKQ_AGENT_CODE") or os.path.join(HERE, "agent.py")  # the variable: tests only
OPT_ARG = set("BbcDEeFIiJLlmOoPpQRSWw")  # ssh options that take a value


def mailbox(d, m=None, *parts):
    if m is not None and not A.machine_id(m):
        raise ValueError("invalid agent machine identifier")
    return os.path.join(d, "agent", *([m] if m is not None else []), *parts)


def read_key(d, m):
    try:
        fd = os.open(mailbox(d, m, "key"), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as f:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or st.st_mode & 0o077:
            raise PermissionError(f"{m}: agent key is not a private file")
        key = f.read(66).strip()
        if not re.fullmatch(rb"[0-9a-f]{64}", key):
            raise OSError(f"{m}: malformed agent key")
        return key.decode()


def make_key(d, m):
    for sub in ("inbox", "run"):
        os.makedirs(mailbox(d, m, sub), mode=0o700, exist_ok=True)
    key = read_key(d, m)
    if key is None:
        # Publish the complete secret once. Concurrent installers must all use the winner.
        with tempfile.NamedTemporaryFile(dir=mailbox(d, m)) as f:
            f.write(secrets.token_hex(32).encode())
            f.flush()
            try:
                os.link(f.name, mailbox(d, m, "key"))
            except FileExistsError:
                pass
        key = read_key(d, m)
        if not key:
            raise OSError(f"{m}: agent key disappeared")
    return key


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
    except FileNotFoundError:
        return {}
    if not isinstance(info, dict):
        raise ValueError("invalid agent info")
    return info


def mailboxes(d):
    try:
        with os.scandir(mailbox(d)) as entries:
            return {e.name for e in entries if A.machine_id(e.name) and e.is_dir(follow_symlinks=False)}
    except FileNotFoundError:
        return set()


def code_bytes():
    with open(CODE, "rb") as f:
        return f.read()


# ---------------- server side (inside tunnel.py _serve) ----------------

class Box:
    def __init__(self, d):
        self.d, self.nonces, self.lock, self.info_lock = d, {}, threading.Lock(), threading.Lock()
        self.results = [threading.Lock() for _ in range(64)]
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
        try:
            key = read_key(self.d, m)
        except OSError:
            return send(h, 503)
        ts, nonce, sig = (h.headers.get(x, "") for x in (A.H_TS, A.H_NONCE, A.H_SIG))
        now = time.time()
        if not key or not ts.isdigit() or abs(now - int(ts)) > P.AGENT_SKEW or not re.fullmatch(r"[0-9a-f]{32}", nonce) or \
                not A.hmac.compare_digest(sig, A.sign(key, "req", m, ts, nonce, method, h.path, A.sha256(body))) or \
                not self.fresh_nonce(nonce, now):
            return send(h, 403)
        mb = lambda *p: mailbox(self.d, m, *p)  # noqa: E731
        touch(mb("seen"))
        op, cid = seg[3], (seg[4] if len(seg) > 4 else "")
        if h.headers.get(A.H_INFO):
            try:
                change = q.get("change", "") if op == "alive" and method == "POST" else None
                self.note(m, json.loads(h.headers[A.H_INFO]), now, change)
            except ValueError:
                pass
        if op == "next" and method == "GET":
            _, sha = self.agent_code()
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
            code, sha = self.agent_code()
            return send(h, 200, code, {A.H_DATA_SIG: A.sign(key, "code", m, sha)})
        if op == "alive" and method == "POST":
            try:
                ids = json.loads(body.decode())
            except ValueError:
                return send(h, 400)
            if not isinstance(ids, list) or any(not isinstance(i, str) or not ID_RE.fullmatch(i) for i in ids):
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
            reply = json.dumps(dict(cancel=cancel, watch=claim_directory(m))).encode()
            return send(h, 200, reply, {A.H_DATA_SIG: A.sign(key, "alive", m, nonce, A.sha256(reply))})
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
            off = q.get("off", "")
            if not re.fullmatch(r"[0-9]{1,19}", off):
                return send(h, 409)
            return send(h, self.result(m, cid, q["s"], body, int(off)))
        if op == "done" and method == "POST" and re.fullmatch(r"-?[0-9]{1,10}", q.get("rc", "")):
            return send(h, self.result(m, cid, "rc", q["rc"].encode()))
        return send(h, 404)

    def result(self, m, cid, stream, body, off=0):
        """A retry must match committed bytes. Completion seals both streams and the exit code."""
        base = mailbox(self.d, m, "run", cid)
        rc = base + ".rc"
        with self.results[hash(base) % len(self.results)]:
            if not os.path.isfile(base + ".json"):
                return 410
            done = os.path.exists(rc)
            if stream == "rc":
                if done:
                    with open(rc, "rb") as f:
                        return 200 if f.read() == body else 409
                write_atomic(rc, body)
                return 200
            if done:
                return 409
            with open(base + "." + stream, "a+b") as f:
                size = f.tell()
                if off == size:
                    f.write(body)
                    return 200
                if off < 0 or off + len(body) > size:
                    return 409
                f.seek(off)
                return 200 if f.read(len(body)) == body else 409

    def note(self, m, info, now, change=None):
        """info.json: what the agent reported, with pairs."""
        if not isinstance(info, dict):
            return
        with self.info_lock:
            try:
                previous = read_info(self.d, m)
                pairs = previous.get("pairs") or []
                if not isinstance(pairs, list) or any(not isinstance(p, list) or len(p) != 3 for p in pairs):
                    pairs = []
            except ValueError:
                previous, pairs = {}, []
            # A long poll must neither overwrite a signed heartbeat hint nor renew its age.
            info.pop("change", None)
            if change is None and "change" in previous:
                info["change"] = previous["change"]
            elif change and CHANGE_RE.fullmatch(change):
                info["change"] = [now, change]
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
        """Sweep each mailbox once and keep the server alive while agents may still call."""
        try:
            machines = mailboxes(self.d)
        except OSError:
            return True
        resident = False
        for m in machines:
            root = mailbox(self.d, m)
            # One controller at a time. Allow a bounded gap for a queued
            # successor, but still reap the mailbox if the successor dies.
            if re.fullmatch(r"io-[0-9a-f]{32}", m):
                try:
                    with open(os.path.join(root, P.XFER_OWNER)) as owner:
                        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        handoff = age(os.path.join(root, P.XFER_HANDOFF))
                        if owner.read() and not (handoff is not None and 0 <= handoff < P.XFER_HANDOFF_TTL):
                            shutil.rmtree(root, ignore_errors=True)
                            continue
                except OSError:
                    pass
            try:
                os.lstat(os.path.join(root, "key"))
                resident = True
            except FileNotFoundError:
                pass
            except OSError:
                resident = True
            for sub, limit in (("inbox", 2 * CLAIM), ("run", 3600)):
                directory = os.path.join(root, sub)
                try:
                    if not stat.S_ISDIR(os.lstat(directory).st_mode):
                        continue
                    groups = {}
                    for f in os.listdir(directory):
                        cid = f.partition(".")[0]
                        if ID_RE.fullmatch(cid):
                            groups.setdefault(cid, []).append(os.path.join(directory, f))
                except OSError:
                    continue
                for cid, files in groups.items():
                    a = age(os.path.join(directory, cid + ".alive")) if sub == "run" else min(age(f) or 0 for f in files)
                    if a is None or a > limit:
                        for f in files:
                            try:
                                os.unlink(f)
                            except OSError:
                                pass
        return resident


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


def claim_directory(machine):
    """The hub is the sole source of queue paths. A missing table must not break command heartbeats."""
    try:
        M, agents = agent_machines()
        if machine in agents and M.is_exec(machine):
            root = M.MACHINES[machine]["root"]
            if root.startswith(("/", "~/")) and ".." not in root.split("/"):
                return os.path.join(root, P.ROOT["queue"], P.QUEUE["claims"])
    except Exception:  # noqa: BLE001  optional while configuring or changing projects
        pass
    return None


def change_hints():
    """Fresh signed hints only. Never a lease, never a reason to clear a failed site read."""
    try:
        d = tunnel().srv_dir(create=False)
        M, agents = agent_machines()
    except (OSError, RuntimeError, ValueError):
        return {}
    now, hints = time.time(), {}
    for m in agents:
        try:
            if not M.is_exec(m) or not read_key(d, m):
                continue
            observed, digest = read_info(d, m).get("change", (None, None))
            if type(observed) in (int, float) and 0 <= now - observed < STALE and isinstance(digest, str) and CHANGE_RE.fullmatch(digest):
                hints[m] = digest
        except (OSError, TypeError, ValueError):
            continue
    return hints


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


def real_ssh(argv, entry=None):
    import common as C
    cmd = C.real_ssh_argv(entry)
    if not entry or not entry.get("ssh_master"):
        cmd = cmd[:1]
    os.execvp(cmd[0], [*cmd, *argv])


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
            name = M.by_ssh(host)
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
            return real_ssh(pre[:k] + pre[k + 2:] + [to] + words, entry)
        store = M.store()
        if M.whoami() != store:
            return refused(f"{name} is reached through its agent, which only the store ({store}) can use")
        unsupported = set(opts) - {"machine", "O", "n"}
        if unsupported:
            return refused("SSH options cannot be applied to an agent; use a configured SSH destination explicitly")
        if "O" in opts:
            if opts["O"] != ["check"] or words:
                return refused("agent supports only -O check")
            return 0 if observations([name])[name]["up"] else 255
        d = server()
    except Exception as e:  # noqa: BLE001
        return refused(e)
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
        try:
            key = read_key(self.d, self.m)
        except OSError as e:
            return self.fail(e)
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
import json, os, sys
if sys.version_info < (3, 6):
    sys.exit("python %s is too old for the agent (3.6+)" % sys.version.split()[0])
d = json.load(sys.stdin)
h = os.environ.get("TASKQ_AGENT_HOME") or os.path.expanduser("~")
new, old = (os.path.join(h, rel) for rel in d["paths"])
p = old if not os.path.exists(new) and os.path.exists(old) else new
if "code" not in d:
    os.execv(sys.executable, [sys.executable, p, "ensure", d["machine"]])
import tempfile, runpy
with tempfile.TemporaryDirectory() as td:
    candidate = os.path.join(td, "agent.py")
    code = d["code"].encode()
    with open(candidate, "wb") as f:
        f.write(code)
    agent = runpy.run_path(candidate)
    sys.exit(agent["install"](d["machine"], code, d["conf"], d["cron"]))
'''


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


def bootstrap(name, *, timeout=120, **kwargs):
    """Use only the checked SSH destination and send both possible code locations."""
    import common as C
    entry = tunnel().machines().machine(name)
    cmd = [*C.real_ssh_argv(entry), entry["ssh"], f"python3 -c {shlex.quote(BOOT)}"]
    inp = json.dumps(dict(machine=name, paths=A.file_paths("code"), **kwargs))
    return subprocess.run(cmd, input=inp, capture_output=True, text=True, timeout=timeout)


def install(name, cron=True):
    if not A.machine_id(name):
        print("invalid agent machine identifier", file=sys.stderr)
        return 2
    M = tunnel().machines()
    if name not in M.MACHINES:
        print(f"{name}: not in the machine table", file=sys.stderr)
        return 2
    me = M.whoami()
    transfer = me and me == M.store() and M.machine(me).get("transfer")
    if not transfer:
        print("run on the hub (the machine with the file server, transfer in the machine table)", file=sys.stderr)
        return 2
    why = no_bootstrap(name)
    if why:
        print(f"{name}: {why}", file=sys.stderr)
        return 2
    url = os.environ.get("TASKQ_AGENT_URL", transfer[0])
    blob = code_bytes()
    expected_sha = A.sha256(blob)
    try:
        d = server()
        key = make_key(d, name)
        r = bootstrap(name, code=blob.decode(), cron=cron, conf=dict(machine=name, url=url, key=key))
    except (OSError, RuntimeError) as e:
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
    if name not in tunnel().machines().MACHINES:
        print(f"{name}: not in the machine table", file=sys.stderr)
        return 2
    deadline = time.monotonic() + timeout
    why = no_bootstrap(name, timeout=min(30, timeout))
    if why:
        print(f"{name}: {why}", file=sys.stderr)
        return 2
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise subprocess.TimeoutExpired(name, timeout)
    r = bootstrap(name, timeout=remaining)
    print(f"{name}: {'started (or already running)' if r.returncode == 0 else 'FAILED: ' + (r.stdout + r.stderr).strip()}")
    return r.returncode


def observations(names=None, now=None):
    """Read the same agent snapshot for health, xssh checks and status. No server startup or directory creation."""
    M, ag = agent_machines()
    now = time.time() if now is None else now
    d, error, boxed = None, None, set()
    try:
        d = tunnel().srv_dir(create=False)
        if names is None:
            boxed = mailboxes(d) & M.MACHINES.keys()
    except FileNotFoundError:
        pass
    except (OSError, RuntimeError) as e:
        error = str(e)
    try:
        want = A.sha256(code_bytes())
    except OSError:
        want = None
    rows = {}
    for n in sorted(set(ag) | boxed) if names is None else names:
        row = rows[n] = dict(machine=n, enabled=n in ag, installed=False, seen=None, up=False, host=None, pid=None,
                             python=None, running=None, current=False, turns=None, error=error)
        if not A.machine_id(n):
            row["error"] = "invalid agent machine identifier"
        if d is None or row["error"]:
            continue
        try:
            row["installed"] = read_key(d, n) is not None
            if not row["installed"]:
                continue
            try:
                row["seen"] = now - os.stat(mailbox(d, n, "seen")).st_mtime
            except FileNotFoundError:
                pass
            info = read_info(d, n)
            row.update(host=info.get("host"), pid=info.get("pid"), python=info.get("py"),
                       running=info.get("running"), current=bool(want and info.get("sha") == want))
            pairs = info.get("pairs") or []
            if any(p[:2] == pairs[-1][:2] and now - p[2] < P.AGENT_DOWN for p in pairs[:-1]):
                row["turns"] = ", ".join(sorted({f"{h} pid {pid}" for pid, h, t in pairs if now - t < P.AGENT_DOWN}))
            row["up"] = row["seen"] is not None and row["seen"] < STALE
        except (OSError, ValueError, IndexError, TypeError, KeyError) as e:
            row["error"] = str(e)
    return rows


def status(names, as_json=False):
    rows = list(observations(names or None).values())
    for r in rows:
        if r["seen"] is not None:
            r["seen"] = round(r["seen"])
    if as_json:
        print(json.dumps(rows))
        return 0
    for r in rows:
        if r["error"]:
            print(f"{r['machine']}: unknown ({r['error']})")
            continue
        st = "never called" if r["seen"] is None else (f"up (seen {r['seen']}s ago)" if r["up"] else f"DOWN (seen {r['seen']}s ago)")
        extra = f", {r['host']} pid {r['pid']}, python {r['python']}, {r['running']} commands running" if r["host"] else ""
        print(f"{r['machine']}: {st}{extra}{'' if r['current'] or not r['host'] else ', older agent (updates itself when idle)'}"
              f"{'' if r['enabled'] else ', not used yet (agent=True not in the machine table)'}"
              f"{'' if r['installed'] else ', not installed'}")
    return 0


USAGE = """taskq site agent install <machine>... [--no-cron]   put the agent there (ssh once) and start it
taskq site agent start <machine>...                  start it again over ssh (when cron cannot)
taskq site agent status [<machine>...] [--json]      when each agent last called the hub, its host, python and version"""


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(USAGE)
        return 0 if argv else 2
    cmd, rest = argv[0], argv[1:]
    flags = {a for a in rest if a.startswith("-")}
    if flags - {"install": {"--no-cron"}, "status": {"--json"}}.get(cmd, set()):
        print(USAGE, file=sys.stderr)
        return 2
    names = [a for a in rest if a not in flags]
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

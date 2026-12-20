#!/usr/bin/env python3
"""Resident agent: runs on every machine the hub drives and only connects out, to the hub's file server (sync/tunnel.py) over
HTTPS. It long-polls the hub's mailbox for commands, runs each in bash like an ssh login would, streams stdin in and stdout /
stderr back, and reports the exit code. The hub side (mailbox, server routes, the ssh stand-in xssh) is sync/agent_box.py; the
protocol is in the README ("Agents").

    agent.py ensure <machine>        start the agent in the background unless one already runs (cron, every minute)
    agent.py run <machine>           the agent itself (foreground; holds the lock)
    agent.py cron <machine> <python> refresh the crontab line that keeps the installed agent running
    agent.py path                    print where the agent is installed (~/.taskq/agent/agent.py)
    agent.py clock <machine>         set this machine's clock from stdin: JSON [[when, shell command], ...]
    agent.py stop <machine>          stop the running agent
    agent.py selftest                check startup and the wire format offline before installing

Clock: besides running the hub's commands, the agent runs this machine's own timed commands (taskq site setup writes them:
the project's cron entries in .taskq.toml, @reboot boot steps), so nothing else is in crontab.
when is a crontab time ("5,35 * * * *", local time) or "@reboot" (once per boot: run when the agent first starts after the
machine booted; the very first start, with no record of an earlier boot, runs nothing). Minutes missed while the agent was down
are made up for at most CATCHUP seconds back, each command once. Commands run in bash with the agent's clean environment
in their own session, are not waited for, and their output goes to agent-<machine>.clock.log next to the agent log.

Config: ~/.taskq/config/agent-<machine>.json {machine, url, key} (0600, written by taskq site agent install); TASKQ_AGENT_HOME
overrides ~ (tests). Every request is signed with the machine's key (sign()); commands and code from the hub carry the hub's
signature and are refused without it. Standard library only and Python 3.6 compatible: it runs on login nodes with an old python.
"""
from contextlib import contextmanager
import errno
import fcntl
import hashlib
import hmac
import http.client
import json
import os
import pwd
import re
import select
import signal
import socket
import stat
import subprocess
import tempfile
import sys
import threading
import time
import urllib.parse
import uuid

UA = "xfer/1"
H_TS, H_NONCE, H_SIG, H_INFO, H_CODE = "X-Agent-Ts", "X-Agent-Nonce", "X-Agent-Sig", "X-Agent-Info", "X-Agent-Code"
H_DATA_SIG, H_EOF, H_CANCEL = "X-Sig", "X-Eof", "X-Cancel"
WAIT = int(os.environ.get("TASKQ_AGENT_WAIT", 25))  # seconds a long poll may hang on the hub (well inside Cloudflare's 100)
ALIVE_EVERY = float(os.environ.get("TASKQ_AGENT_ALIVE", 10))  # seconds between reports of running commands
SKEW = 900  # a command older than this (by the hub's clock) is refused: a replay, or the caller gave up long ago
OUTPUT_IDLE = 30  # seconds allowed without acknowledgement for one output chunk
RESULT_IDLE = 45  # maximum wait before freeing a finished command
CHUNK = 8 << 20  # most bytes per request (Cloudflare refuses bodies over 100 MB)
MARK = "# taskq-agent"
CATCHUP = 600  # seconds: after a gap (agent down, machine asleep), clock entries due within this long still run, once each
BOOT_ID = "/proc/sys/kernel/random/boot_id"
BASE_PATH = "/usr/local/bin:/usr/bin:/bin:/usr/local/sbin:/usr/sbin:/sbin"
LEGACY = {"agent": ".local/share/taskq-agent", "config": ".config/taskq", "state": ".local/state/taskq", "logs": ".local/state/taskq"}
FILES = {"code": ("agent", "agent.py"), "config": ("config", "agent-{}.json"), "clock": ("config", "agent-{}.clock.json"),
         "lock": ("state", "agent-{}.lock"), "ready": ("state", "agent-{}.ready.json"),
         "drain": ("state", "agent-{}.drain.json"), "tick": ("state", "agent-{}.clock"),
         "log": ("logs", "agent-{}.log"), "clock_log": ("logs", "agent-{}.clock.log")}


MACHINE_ID = re.compile(r"[A-Za-z0-9_.-]{1,64}")


def machine_id(value):
    """A protocol identifier, separate from the machine's human-readable label."""
    return isinstance(value, str) and value not in (".", "..") and MACHINE_ID.fullmatch(value) is not None


def sign(key, *parts):
    return hmac.new(key.encode(), "\n".join(str(p) for p in parts).encode(), hashlib.sha256).hexdigest()


def sha256(b):
    return hashlib.sha256(b).hexdigest()


def home():
    return os.environ.get("TASKQ_AGENT_HOME") or os.path.expanduser("~")


def locations(kind, filename):
    """HOME-relative paths matching the core's account layout. The installer chooses on the target machine."""
    return os.path.join(".taskq", kind, filename), os.path.join(LEGACY[kind], filename)


def file_paths(key, machine=None):
    kind, template = FILES[key]
    return locations(kind, template.format(machine))


def path(key, machine=None):
    new, old = (os.path.join(home(), rel) for rel in file_paths(key, machine))
    return old if not os.path.exists(new) and os.path.exists(old) else new


def lock_paths(m):
    # Old cron entries may still run the old agent. Both lock files matter, unless the directories are linked.
    new, old = (os.path.join(home(), rel) for rel in file_paths("lock", m))
    if not os.path.exists(old):
        return [new]
    if not os.path.exists(new):
        return [old]
    return [new] if os.path.samefile(new, old) else [new, old]


def code_sha():
    with open(os.path.abspath(__file__), "rb") as f:
        return sha256(f.read())


def log(msg):
    sys.stdout.write("%s %s\n" % (time.strftime("%F %T"), msg))
    sys.stdout.flush()


class Http:
    """One keep-alive connection per thread to the hub's server; a broken one is reopened once per request."""

    def __init__(self, url, m, key):
        u = urllib.parse.urlsplit(url)
        self.https, self.host, self.port = u.scheme == "https", u.hostname, u.port
        if not machine_id(m):
            raise ValueError("invalid agent machine identifier")
        if not self.host or u.scheme not in ("http", "https"):
            raise ValueError("invalid agent URL")
        self.prefix = u.path.rstrip("/") + "/agent/" + m
        self.m, self.key, self.local = m, key, threading.local()

    def conn(self, timeout):
        c = getattr(self.local, "c", None)
        if c is None:
            cls = http.client.HTTPSConnection if self.https else http.client.HTTPConnection
            c = self.local.c = cls(self.host, self.port, timeout=timeout)
        c.timeout = timeout
        if c.sock is not None:
            c.sock.settimeout(timeout)
        return c

    def drop(self):
        c = getattr(self.local, "c", None)
        if c is not None:
            c.close()
        self.local.c = None

    def call(self, method, path, body=b"", timeout=WAIT + 30, headers=None):
        """→ (status, headers dict with lower-case names, body). Network trouble → OSError / HTTPException after one retry."""
        full = self.prefix + path
        for attempt in (0, 1):
            ts, nonce = str(int(time.time())), uuid.uuid4().hex
            h = {"User-Agent": UA, "Content-Length": str(len(body)), H_TS: ts, H_NONCE: nonce,
                 H_SIG: sign(self.key, "req", self.m, ts, nonce, method, full, sha256(body))}
            h.update(headers or {})
            try:
                c = self.conn(timeout)
                c.request(method, full, body=body, headers=h)
                r = c.getresponse()
                data = r.read()
                if method == "POST" and path.partition("?")[0] == "/alive" and r.status == 200:
                    expected = sign(self.key, "alive", self.m, nonce, sha256(data))
                    if not hmac.compare_digest(r.getheader(H_DATA_SIG, "").encode(), expected.encode()):
                        raise ValueError("invalid heartbeat signature")
                return r.status, {k.lower(): v for k, v in r.getheaders()}, data
            except (OSError, http.client.HTTPException):
                self.drop()
                if attempt or path.startswith("/next?"):
                    raise


class Command:
    """One command from the hub, running here."""

    def __init__(self, agent, spec):
        self.a, self.id, self.cmd = agent, spec["id"], spec["cmd"]
        self.p = None
        self.guard = threading.Lock()
        self.reason = None
        self.interrupted = threading.Event()

    def confirmed(self):
        """Only the still-live caller for this exact command may authorize launch."""
        attempt = uuid.uuid4().hex
        try:
            st, h, _ = self.a.http.call("POST", "/start/%s" % self.id, body=attempt.encode(), timeout=10)
        except (OSError, http.client.HTTPException):
            return False
        expected = sign(self.a.key, "start", self.a.m, self.id, attempt)
        return st == 200 and hmac.compare_digest(h.get(H_DATA_SIG.lower(), ""), expected) and not self.interrupted.is_set()

    def start(self):
        with self.guard:
            if self.reason:
                raise OSError(self.reason)
            self.p = subprocess.Popen(["bash", "-c", "unset BASH_ENV; cd ~ && " + self.cmd], cwd=home(), env=ssh_env(self.a.env),
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        threads = [threading.Thread(target=self.feed, daemon=True)]
        threads += [threading.Thread(target=self.drain, args=(f, s), daemon=True) for f, s in ((self.p.stdout, "out"), (self.p.stderr, "err"))]
        for t in threads:
            t.start()
        threading.Thread(target=self.finish, args=(threads[1:],), daemon=True).start()

    def kill(self, reason="caller cancelled"):
        with self.guard:
            if self.reason:
                return
            self.reason = reason
            self.interrupted.set()
        log("%s: %s" % (self.id, reason))
        if self.p is None or self.p.poll() is not None:
            return
        for sig, wait in ((signal.SIGTERM, 5), (signal.SIGKILL, 0)):
            try:
                os.killpg(self.p.pid, sig)
            except OSError:
                return
            end = time.time() + wait
            while time.time() < end and self.p.poll() is None:
                time.sleep(0.1)

    def feed(self):
        """stdin from the hub, as it arrives (the caller may still be writing)."""
        off, fd, failures = 0, self.p.stdin.fileno(), 0
        try:
            while self.p.poll() is None and not self.interrupted.is_set():
                try:
                    st, h, b = self.a.http.call("GET", "/in/%s?off=%d" % (self.id, off))
                except (OSError, http.client.HTTPException):
                    st = 503
                if st != 200:
                    failures += 1
                    if failures < 3 and (st == 429 or st >= 500):
                        time.sleep(2)
                        continue  # request exactly the same uncommitted offset
                    raise OSError("stdin request at %d failed (HTTP %d)" % (off, st))
                failures = 0
                eof = h.get(H_EOF.lower()) == "1"
                if not hmac.compare_digest(h.get(H_DATA_SIG.lower(), ""), sign(self.a.key, "in", self.a.m, self.id, off, sha256(b), int(eof))):
                    self.kill("bad stdin signature")
                    return
                if h.get(H_CANCEL.lower()) == "1":
                    self.kill()
                    return
                buf = memoryview(b)
                while buf:
                    n = os.write(fd, buf)
                    if not n:
                        raise OSError("short write to command stdin")
                    buf, off = buf[n:], off + n
                if eof:
                    return
        except OSError as e:
            if e.errno not in (errno.EPIPE, errno.EBADF) or self.p.poll() is None:
                self.kill("incomplete stdin: %s" % e)
        finally:
            try:
                self.p.stdin.close()
            except OSError:
                pass

    def send_output(self, stream, off, data):
        """Retry only the same unacknowledged chunk; never turn a gap into success."""
        until = time.monotonic() + OUTPUT_IDLE
        while not self.interrupted.is_set():
            remaining = until - time.monotonic()
            if remaining <= 0:
                break
            try:
                st, _, _ = self.a.http.call("POST", "/out/%s?s=%s&off=%d" % (self.id, stream, off),
                                            body=data, timeout=min(4, remaining / 2))
            except (OSError, http.client.HTTPException):
                st = 503
            if st == 200:
                return
            if st in (404, 410):
                raise OSError("the caller no longer accepts output (HTTP %d)" % st)
            if st not in (408, 425, 429) and st < 500:
                raise OSError("incomplete output at %d (HTTP %d)" % (off, st))
            if self.interrupted.wait(min(2, max(0, until - time.monotonic()))):
                break
        raise OSError("output delivery at %d was not confirmed" % off)

    def drain(self, f, stream):
        fd, off = f.fileno(), 0
        try:
            while not self.interrupted.is_set():
                if not select.select([fd], [], [], 0.2)[0]:
                    continue
                b = bytearray(os.read(fd, 1 << 16))
                if not b:
                    return
                # A continuous stream of receipts must not wait for a quiet
                # interval or a full HTTP body before releasing the first file.
                until = time.monotonic() + .05
                while len(b) < CHUNK and (remaining := until - time.monotonic()) > 0 and select.select([fd], [], [], remaining)[0]:
                    more = os.read(fd, min(1 << 20, CHUNK - len(b)))
                    if not more:
                        break
                    b.extend(more)
                self.send_output(stream, off, b)
                off += len(b)
        except OSError as e:
            self.kill("%s: %s" % (stream, e))
        finally:
            f.close()

    def finish(self, drains):
        try:
            for t in drains:
                t.join()
            rc = self.p.wait()
            if self.interrupted.is_set():
                rc = 255
            rc = 128 - rc if rc < 0 else rc  # killed by a signal: like a shell reports it
            until = time.monotonic() + RESULT_IDLE
            while True:
                remaining = until - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    st, _, _ = self.a.http.call("POST", "/done/%s?rc=%d" % (self.id, rc),
                                                timeout=min(4, remaining / 2))
                    if st in (200, 404, 409, 410):
                        break
                except (OSError, http.client.HTTPException):
                    pass
                time.sleep(min(3, max(0, until - time.monotonic())))
        finally:
            self.a.forget(self.id)


def claim_hint(directory):
    """Claims appear/disappear here. A beat only writes inside a child directory."""
    try:
        st = os.stat(directory, follow_symlinks=False)
    except (OSError, ValueError):
        return None
    if stat.S_ISDIR(st.st_mode):
        return sha256(("%d:%d" % (st.st_ino, st.st_mtime_ns)).encode())
    return None


class Agent:
    def __init__(self, m, c=None):
        config = path("config", m)
        if c is None:
            c = read_json(config, None)
        if (not isinstance(c, dict) or c.get("machine") != m
                or any(not isinstance(c.get(k), str) or not c[k].strip() for k in ("url", "key"))):
            raise ValueError("invalid configuration or machine mismatch: " + config)
        self.m, self.key, self.url = m, c["key"], c["url"]
        self.http = Http(self.url, self.m, self.key)
        self.running, self.seen, self.lock = {}, {}, threading.Lock()
        self.sha, self.host = code_sha(), socket.gethostname()
        self.env = clean_env()
        self.instance = None
        self.watch, self.sample = None, (None, 0, None)

    def forget(self, cid):
        with self.lock:
            self.running.pop(cid, None)

    def info(self):
        return json.dumps(dict(sha=self.sha, host=self.host, pid=os.getpid(), py=sys.version.split()[0],
                               running=len(self.running), instance=(self.instance or {}).get("id")))

    def report_alive(self):
        with self.lock:
            ids = list(self.running)
        directory, at, digest = self.sample
        fresh = digest and directory == self.watch and time.monotonic() - at < ALIVE_EVERY
        # The request signature covers its path and body, not X-Agent-Info.
        route = "/alive?change=" + digest if fresh else "/alive"
        st, _, b = self.http.call("POST", route, body=json.dumps(ids).encode(), timeout=60,
                                 headers={H_INFO: self.info()})
        if st != 200:
            return
        record = json.loads(b.decode())
        cancel = record.get("cancel", []) if isinstance(record, dict) else None
        if not isinstance(cancel, list) or any(not isinstance(cid, str) for cid in cancel):
            raise ValueError("invalid heartbeat acknowledgement")
        watch = record.get("watch")
        self.watch = os.path.expanduser(watch) if isinstance(watch, str) and watch.startswith(("/", "~/")) else None
        with self.lock:
            commands = [self.running[cid] for cid in set(cancel) if cid in self.running]
        for c in commands:
            threading.Thread(target=c.kill, daemon=True).start()

    def watch_loop(self):
        # Shared storage can hang. Never stall command heartbeats or accumulate blocked readers.
        while True:
            directory = self.watch
            if directory:
                self.sample = directory, time.monotonic(), claim_hint(directory)
            time.sleep(ALIVE_EVERY / 2)

    def alive_loop(self):
        threading.Thread(target=self.watch_loop, daemon=True).start()
        while True:
            time.sleep(ALIVE_EVERY)
            try:
                self.report_alive()
            except (OSError, http.client.HTTPException, ValueError):
                pass

    def accept(self, spec):
        if not isinstance(spec, dict) or any(not isinstance(spec.get(k), str) or not spec[k]
                                               for k in ("id", "cmd", "ts", "sig")):
            raise ValueError("invalid command offer")
        cid = spec["id"]
        if not hmac.compare_digest(spec.get("sig", ""), sign(self.key, "cmd", self.m, cid, spec.get("ts", ""), spec.get("cmd", ""))):
            log("%s: bad signature, refused" % cid)
            return
        now = time.time()
        if not -SKEW <= float(spec["ts"]) - now <= SKEW or cid in self.seen:
            log("%s: too old or already run, refused" % cid)
            return
        self.seen = {k: v for k, v in self.seen.items() if now - v < 2 * SKEW}
        self.seen[cid] = now
        c = Command(self, spec)
        with self.lock:
            self.running[cid] = c
        # A drain request can arrive during either long poll or launch confirmation.
        draining = self.stop_requested()
        if not draining and not c.confirmed():
            self.forget(cid)
            log("%s: launch not confirmed; not starting" % cid)
            return
        if draining or self.stop_requested():
            self.forget(cid)
            self.http.call("POST", "/done/%s?rc=255" % cid, timeout=4)
            return
        try:
            c.start()
        except OSError as e:
            self.forget(cid)
            self.http.call("POST", "/out/%s?s=err&off=0" % cid, body=("agent: cannot start bash: %s\n" % e).encode())
            self.http.call("POST", "/done/%s?rc=255" % cid)

    def update(self, want):
        """The hub has another agent.py (sha want): fetch it, check it, install it (code_path) and exec it. Only when idle."""
        st, h, b = self.http.call("GET", "/code", timeout=15)
        if st in (408, 425, 429) or st >= 500:
            raise OSError("agent update temporarily unavailable (HTTP %s)" % st)
        if st != 200 or sha256(b) != want or not hmac.compare_digest(h.get(H_DATA_SIG.lower(), ""), sign(self.key, "code", self.m, want)):
            log("update to %s refused (status %s, digest or signature wrong)" % (want[:12], st))
            return False
        me = path("code")
        with stage(me, b) as tmp:
            if not tmp:
                log("update to %s failed its selftest, keeping this version" % want[:12])
                return False
            if self.stop_requested() or self.running:
                return
            os.replace(tmp, me)
            log("updated to %s, restarting" % want[:12])
            os.execv(sys.executable, [sys.executable, me, "run", self.m])

    def stop_requested(self):
        if self.instance is None:
            return False
        try:
            req = read_json(path("drain", self.m), {})
        except ValueError:
            return False
        if not isinstance(req, dict) or req.get("id") != self.instance["id"]:
            return False
        until = req.get("until")
        return type(until) in (int, float) and 0 < until - time.monotonic() <= 60

    def loop(self):
        threading.Thread(target=self.alive_loop, daemon=True).start()
        threading.Thread(target=clock_loop, args=(self.m,), daemon=True).start()
        pause, refused, update_after = 1, None, 0
        log("agent %s up (pid %d, sha %s, hub %s)" % (self.m, os.getpid(), self.sha[:12], self.url))
        while True:
            if self.stop_requested():
                with self.lock:
                    active = bool(self.running)
                if not active:
                    return
                time.sleep(0.2)
                continue
            try:
                st, h, b = self.http.call("GET", "/next?confirm=1&wait=%d" % WAIT, timeout=WAIT + 10,
                                          headers={H_INFO: self.info()})
                if st == 403:
                    pause = 60
                    raise OSError("the hub refused this agent's signature (key changed?)")
                if st == 200:
                    self.accept(json.loads(b.decode()))
                elif st != 204:
                    raise OSError("unexpected poll response (HTTP %s)" % st)
            except (OSError, http.client.HTTPException, ValueError) as e:
                log("agent control reply unavailable (%s), retrying in %ds" % (e, pause))
                for _ in range(pause):
                    if self.stop_requested():
                        break
                    time.sleep(1)
                pause = min(2 * pause, 30)
                continue
            pause = 1
            want = h.get(H_CODE.lower())
            if want and want != self.sha and want != refused and not self.running and not self.stop_requested() and time.monotonic() >= update_after:
                try:
                    if self.update(want) is False:
                        refused = want
                except (OSError, http.client.HTTPException, ValueError) as e:
                    log("agent update deferred (%s)" % e)
                    update_after = time.monotonic() + 15


# ---------------- clock ----------------
_SPAN = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))


def cron_field(f, lo, hi):
    """One crontab field → set of values; ValueError when it is not one."""
    out = set()
    for part in f.split(","):
        rng, _, step = part.partition("/")
        st = int(step) if step else 1
        if rng == "*":
            a, b = lo, hi
        elif "-" in rng:
            a, b = (int(x) for x in rng.split("-", 1))
        else:
            a = b = int(rng)
            if step:
                b = hi
        if st < 1 or a < lo or b > hi or a > b:
            raise ValueError("bad crontab field %r" % f)
        out.update(range(a, b + 1, st))
    return out


def cron_due(when, t):
    """Does crontab time when (5 fields) match local time t (seconds; its minute)? Day of month and day of week: either
    matches when both are restricted, as cron does."""
    fs = when.split()
    if len(fs) != 5:
        raise ValueError("a crontab time has 5 fields: %r" % when)
    mi, hr, dom, mon, dow = (cron_field(f, *_SPAN[i]) for i, f in enumerate(fs))
    if 7 in dow:
        dow.add(0)
    lt = time.localtime(t)
    wd = (lt.tm_wday + 1) % 7  # cron: 0 = Sunday
    if lt.tm_min not in mi or lt.tm_hour not in hr or lt.tm_mon not in mon:
        return False
    if fs[2] != "*" and fs[4] != "*":
        return lt.tm_mday in dom or wd in dow
    return lt.tm_mday in dom and wd in dow


def boot_id():
    try:
        with open(BOOT_ID) as f:
            return f.read().strip()
    except OSError:
        return None


def read_json(p, default):
    try:
        with open(p) as f:
            return json.load(f)
    except FileNotFoundError:
        return default
    except (OSError, ValueError):
        raise ValueError("agent state unavailable: " + os.path.basename(p)) from None


def write_json(p, d, mode=0o600):
    directory = os.path.dirname(p)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".clock.", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            os.fchmod(f.fileno(), mode)
            json.dump(d, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, p)
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def check_clock(entries):
    if not isinstance(entries, list):
        raise ValueError("clock entries are a list")
    for e in entries:
        if not (isinstance(e, list) and len(e) == 2 and all(isinstance(x, str) and x.strip() for x in e)):
            raise ValueError("a clock entry must contain a time expression and a command")
        if e[0] != "@reboot":
            try:
                cron_due(e[0], time.time())
            except ValueError:
                raise ValueError("invalid clock expression") from None
    return entries


def set_clock(m, entries):
    """Check and store this machine's clock entries [[when, command], ...]."""
    write_json(path("clock", m), check_clock(entries))


def clock_start(m, when, cmd):
    """Start one clock command in its own session and leave it (setsid -f: not this process's child, nothing to reap)."""
    logfile = path("clock_log", m)
    os.makedirs(os.path.dirname(logfile), exist_ok=True)
    with open(logfile, "ab") as lf:
        lf.write(("%s %s: %s\n" % (time.strftime("%F %T"), when, cmd)).encode())
        lf.flush()
        try:
            subprocess.call(["setsid", "-f", "bash", "-c", cmd], cwd=home(), env=clean_env(), stdin=subprocess.DEVNULL,
                            stdout=lf, stderr=subprocess.STDOUT)
        except OSError as e:
            log("clock: cannot start %r: %s" % (cmd, e))


_NO_TICK = object()


def clock_tick(m, now, start=clock_start, boot=None, *, entries=None):
    """One clock step at time now: @reboot entries once per boot, crontab entries for each minute since the last step (at
    most CATCHUP back), each once. boot: what names the current boot (default the kernel's boot id; taskq hub run adds the
    start of pid 1, so a container restart counts). → the commands started, as (when, command)."""
    st = read_json(path("tick", m), _NO_TICK)
    entries = check_clock(read_json(path("clock", m), []) if entries is None else entries)
    cur = int(now // 60)
    ran = []
    b = boot_id() if boot is None else boot
    if st is _NO_TICK:
        st = dict(boot=None, minute=cur - 1)  # first start: no record of an earlier boot
    if (not isinstance(st, dict) or type(st.get("minute")) is not int
            or st.get("boot") is not None and not isinstance(st["boot"], str)):
        raise ValueError("invalid clock progress record")
    todo = []
    if b:
        if st.get("boot") and b != st["boot"]:
            todo += [e for e in entries if e[0] == "@reboot"]
        st["boot"] = b
    last = st.get("minute", cur - 1)
    mins = range(max(last + 1, cur - CATCHUP // 60 + 1), cur + 1)
    for when, cmd in entries:
        if when == "@reboot":
            continue
        if any(cron_due(when, x * 60) for x in mins):
            todo.append([when, cmd])
    st["minute"] = max(last, cur)
    write_json(path("tick", m), st)  # recorded before starting: a crash in between skips a run rather than doubling it
    for when, cmd in todo:
        start(m, when, cmd)
        ran.append((when, cmd))
    return ran


def clock_loop(m):
    while True:
        try:
            clock_tick(m, time.time())
        except Exception as e:  # noqa: BLE001  the clock keeps going whatever one step does
            log("clock: step failed: %s" % e)
        time.sleep(60 - time.time() % 60 + 1)


def ssh_env(env=None):
    """The environment of a command as bash started by sshd runs it: ~/.bashrc first (it may set PATH), then the command."""
    env = dict(env or clean_env())
    rc = os.path.join(home(), ".bashrc")
    if os.path.isfile(rc):
        env["BASH_ENV"] = rc
    return env


def clean_env():
    """The same environment however the agent was started (cron, a shell, ssh): what an ssh login gets before ~/.bashrc."""
    pw = pwd.getpwuid(os.getuid())
    env = dict(HOME=home(), USER=pw.pw_name, LOGNAME=pw.pw_name, SHELL=pw.pw_shell or "/bin/bash", PATH=BASE_PATH,
               LANG=os.environ.get("LANG", "C.UTF-8"))
    for k in ("TZ", "TASKQ_AGENT_HOME", "TASKQ_AGENT_ALIVE", "TASKQ_AGENT_WAIT"):
        if k in os.environ:
            env[k] = os.environ[k]
    return env


def hold_lock(m):
    """Hold every distinct lock for this machine until the process exits."""
    held = []
    for path in lock_paths(m):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        held.append(fd)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            for f in held:
                os.close(f)
            return None
    for fd in held:
        os.ftruncate(fd, 0)
        os.write(fd, ("%d\n" % os.getpid()).encode())
    return held


def running_pid(m):
    """Pid of the agent holding a current or legacy lock, or None."""
    for filename in lock_paths(m):
        pid = lock_pid(filename)
        if pid:
            return pid
    return None


def lock_pid(path):
    try:
        fd = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return None
    except OSError as e:
        if e.errno not in (errno.EAGAIN, errno.EACCES):
            raise
        try:
            pid = int(os.read(fd, 32).decode().strip())
            return pid if pid > 0 else None
        except (ValueError, UnicodeError):
            return None
    finally:
        os.close(fd)


def ensure(m):
    if running_pid(m):
        return 0
    logfile = path("log", m)
    os.makedirs(os.path.dirname(logfile), exist_ok=True)
    with open(logfile, "ab") as lf:
        p = subprocess.Popen([sys.executable, path("code"), "run", m], cwd=home(), env=clean_env(),
                             stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT, start_new_session=True)
    for _ in range(50):
        ready = local_instance(m)
        if ready is not None and ready["pid"] == running_pid(m):
            return 0
        if p.poll() is not None:
            break
        time.sleep(0.1)
    sys.stderr.write("agent %s did not start; see %s\n" % (m, logfile))
    return 1


def cron(m, py):
    me = path("code")
    tag = "%s %s" % (MARK, m)
    r = subprocess.Popen(["crontab", "-l"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = r.communicate()
    if r.returncode != 0 and "no crontab" not in err.decode(errors="replace").lower():
        sys.stderr.write("crontab -l failed, crontab left unchanged: %s\n" % err.decode(errors="replace").strip())
        return 1
    old = out.decode() if r.returncode == 0 else ""
    keep = [ln for ln in old.splitlines() if not ln.rstrip().endswith(tag)]
    line = "%s %s ensure %s > /dev/null 2>&1 %s" % (py, me, m, tag)
    new = "\n".join(keep + ["* * * * * " + line]) + "\n"
    p = subprocess.Popen(["crontab", "-"], stdin=subprocess.PIPE)
    p.communicate(new.encode())
    return p.returncode


def process_start(pid):
    """Local kernel process start ticks, usable only together with host and boot identity."""
    try:
        with open("/proc/%d/stat" % pid) as f:
            start = f.read().rpartition(") ")[2].split()[19]
        return start if start.isdigit() else None
    except (OSError, IndexError):
        return None


def local_instance(m):
    try:
        d = read_json(path("ready", m), None)
    except ValueError:
        return None
    boot = boot_id()
    if (not isinstance(d, dict) or d.get("machine") != m or not boot or d.get("boot") != boot
            or d.get("host") != socket.gethostname() or type(d.get("pid")) is not int
            or d["pid"] < 1 or not isinstance(d.get("id"), str) or not d["id"]
            or not d.get("start") or d["start"] != process_start(d["pid"])):
        return None
    return d


def stop(m):
    """Request the verified owner to drain; never signal a PID read from a shared lock file."""
    try:
        pid = running_pid(m)
        if not pid:
            # An acquiring process can own the lock before its integer PID is available.
            for filename in lock_paths(m):
                try:
                    fd = os.open(filename, os.O_RDWR)
                except FileNotFoundError:
                    continue
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as e:
                    if e.errno in (errno.EAGAIN, errno.EACCES):
                        sys.stderr.write("agent %s has an unverified lock owner; no stop requested\n" % m)
                        return 1
                    raise
                finally:
                    os.close(fd)
            return 0
        owner = local_instance(m)
        if owner is None or owner["pid"] != pid:
            sys.stderr.write("agent %s has no verified local instance; no stop requested\n" % m)
            return 1
        until = time.monotonic() + 45
        write_json(path("drain", m), dict(id=owner["id"], until=until))
        while time.monotonic() < until:
            now = running_pid(m)
            if not now:
                return 0
            if now != pid or process_start(now) != owner["start"]:
                sys.stderr.write("agent %s has another lock owner; no further stop requested\n" % m)
                return 1
            time.sleep(0.1)
    except (OSError, ValueError) as e:
        sys.stderr.write("could not check agent %s: %s\n" % (m, e))
        return 1
    sys.stderr.write("agent %s did not drain before the deadline; left running\n" % m)
    return 1


@contextmanager
def stage(me, code):
    """One writer for the installed file, shared by all machines using this home."""
    directory = os.path.dirname(me)
    os.makedirs(directory, exist_ok=True)
    with open(me + ".install.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fd, tmp = tempfile.mkstemp(dir=directory)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(code)
            yield tmp if subprocess.call([sys.executable, tmp, "selftest"]) == 0 else None
        finally:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass


def install(m, code, conf, use_cron):
    me, py = path("code"), sys.executable
    with stage(me, code) as tmp:
        if not tmp:
            sys.exit("candidate agent failed selftest")
        Agent(m, conf)  # validate the actual configuration before asking the owner to drain
        if stop(m):
            sys.exit("the previous agent could not be drained; the installed files were left unchanged")
        write_json(path("config", m), conf)
        os.replace(tmp, me)
        r1 = cron(m, py) if use_cron else 0
        r2 = ensure(m) or main(["ready", m])
        print("crontab %s, agent %s, python %s %s" % ("FAILED" if r1 else "ok" if use_cron else "skipped",
              "FAILED" if r2 else "started", py, sys.version.split()[0]))
        print("agent log: %s" % path("log", m))
        return r1 or r2


def main(argv):
    if argv == ["selftest"]:
        agent = Agent("test", dict(machine="test", url="https://example.invalid/base", key="fixture"))
        info = json.loads(agent.info())
        check_clock([["* * * * *", "true"]])
        return int(agent.http.prefix != "/base/agent/test" or info["sha"] != code_sha() or info["running"] != 0
                   or len(sign(agent.key, "code", agent.m, info["sha"])) != 64 or not process_start(os.getpid()))
    if argv == ["path"]:
        print(path("code"))
        return 0
    if len(argv) >= 2 and argv[0] in ("run", "ready", "ensure", "stop", "cron", "clock") and not machine_id(argv[1]):
        sys.stderr.write("invalid agent machine identifier\n")
        return 2
    if len(argv) == 2 and argv[0] == "run":
        if hold_lock(argv[1]) is None:
            return 0  # another agent for this machine already runs here
        try:
            agent = Agent(argv[1])
        except ValueError as e:
            sys.stderr.write("agent.py run: %s\n" % e)
            return 2
        m = argv[1]
        agent.instance = dict(machine=m, pid=os.getpid(), boot=boot_id(), host=socket.gethostname(),
                              start=process_start(os.getpid()), id=uuid.uuid4().hex, sha=agent.sha)
        write_json(path("ready", m), agent.instance)
        agent.loop()
        return 0
    if len(argv) == 2 and argv[0] == "ready":
        instance = local_instance(argv[1])
        if instance is not None and running_pid(argv[1]) == instance["pid"]:
            print("ready-agent %s %s" % (instance["id"], instance.get("sha") or "unknown"))
            return 0
        return 1
    if len(argv) == 2 and argv[0] == "ensure":
        # A minute cron tick must not start the old agent between drain and publish.
        with open(path("code") + ".install.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            return ensure(argv[1])
    if len(argv) == 2 and argv[0] == "stop":
        return stop(argv[1])
    if len(argv) == 3 and argv[0] == "cron":
        return cron(*argv[1:])
    if len(argv) == 2 and argv[0] == "clock":
        try:
            set_clock(argv[1], json.load(sys.stdin))
        except ValueError as e:
            sys.stderr.write("agent.py %s: %s\n" % (argv[0], e))
            return 2
        return 0
    sys.stderr.write(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

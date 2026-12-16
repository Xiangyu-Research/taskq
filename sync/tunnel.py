#!/usr/bin/env python3
"""Transfer large files between this machine (the store, or the hub when sending env bundles) and other machines over a
Cloudflare tunnel from here. The other side opens the connection and runs no service; this machine's address is its
`transfer` entry in the machine table. push: the other side downloads from the file server here; pull: it uploads in 90 MB
chunks (Cloudflare caps one request at 100 MB). The other side's part runs where its ssh lands (the login node on Slurm).
A file already at the target with the source's size and mtime is skipped without reading; any other file is written to
<name>.tunnelpart, checked by size and MD5, flushed, renamed into place and given the source's mtime. Transfers for one
machine run one at a time; different machines share one file server process.

  taskq copy [-n] [-u] [--exclude PAT]... [--only PAT]... SRC DST   a file or a tree by relative path (taskq copy --help)
  tunnel.py push <machine> <source dir here> <target dir there> <list>   list: one path relative to the source dir
  tunnel.py pull <machine> <source dir there> <target dir here> <list>   list: one "relpath<TAB>bytes<TAB>mtime_ns" per line
  tunnel.py check <machine> <dir here> <dir there> <list>   print the listed files whose size or mtime differ there (exit 1)
mirror (store operation backup) copies a whole tree the same way, symlinks as symlinks, and deletes nothing at the target.
"""
import fnmatch
import hashlib
import hmac
import http.client
import http.server
import inspect
import json
import os
import re
import secrets
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # scheduler code root
CHUNK = int(os.environ.get("TUNNEL_CHUNK", 90 * 2 ** 20))
NPAR = int(os.environ.get("TUNNEL_NPAR", 8))
STALL = int(os.environ.get("TUNNEL_STALL", 3600))
ROUNDS = 3  # retry missing or mismatched files within the same run (a few drop when there are many)
POLL = float(os.environ.get("TUNNEL_POLL", 60))
RETRY = float(os.environ.get("TUNNEL_RETRY", 10))
LOCK = os.environ.get("TUNNEL_LOCK")
IDLE = float(os.environ.get("TUNNEL_IDLE", 300))
EXITING = 3  # seconds our server that is exiting (idle) may still hold bind without answering; "other" only if it lasts
TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{16,}")
UA = {"User-Agent": "xfer/1"}
MTIME_RES = 10 ** 9  # proto.MTIME_RES: mtimes compared to the whole second
# file server protocol (this file runs on both sides; the other side gets it from the transfer process each run):
# a session's token travels in TOKEN_HEADER, never in the URL (paths are /<relpath>, only those in the session's list;
# /<relpath>?md5 answers the MD5 of the bytes last sent of it in full);
# GET / with CHALLENGE_HEADER: a nonce -> "ok <LEVEL> <proof>", proof = HMAC of the nonce with the key only this
# account can read (<server dir>/serve.key): a transfer process uses a server only when it proves it is ours, and restarts
# our server of an older version
SERVER_VERSION = 18  # raise it whenever what the server answers changes; 18: task words ready and pending, the summary's finish estimate, hub API 6
# what a server answers and what a caller asks for at least: twice the version, plus one in a copy that has the console's
# files (the installed core; an executor bundle has none). A server started from a bundle copy satisfies bundle copies, and
# the hub's own copy restarts it with the console
LEVEL = 2 * SERVER_VERSION + os.path.isfile(os.path.join(HERE, "web.py"))
TOKEN_HEADER = "X-Xfer-Token"
NO_CACHE = "no-store, no-transform, private"
RUN = secrets.token_hex(8)
CHALLENGE_HEADER = "X-Xfer-Challenge"
NONCE_RE = re.compile(r"[A-Za-z0-9_-]{16,128}")
KEY_FILE, PID_FILE = "serve.key", "serve.pid"  # in the server dir (0700)
LOCAL_HOSTS = ("localhost", "127.0.0.1", "::1")
MODE_BITS = 0o777  # modes a received file may get: never setuid, setgid or sticky, whatever the other side sends


def log(msg):
    print(f"{time.strftime('%F %T')} {msg}", flush=True)


def protocol():
    """queue/proto.py, imported on first use: the other side runs this file alone."""
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import proto
    return proto


def core():
    """queue/common.py, imported on first use: the other side runs this file alone."""
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import common
    return common


def machines():
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import cfg
    cfg.use_config()
    return cfg.mtab()


def state(*parts, **kw):
    machines()
    import cfg
    return cfg.state(*parts, **kw)


def account_state(*parts):
    """A path in this account's own state dir, the same whether or not this process runs inside an executor root
    (TASKQ_ROOT): the file server, its keys, agent mailboxes and transfer locks are one per account, shared by the hub's
    commands and store operations running from the hub machine's bundle."""
    machines()
    import cfg
    base = os.environ.get("TASKQ_STATE") or cfg.state_home()
    return os.path.expanduser(os.path.join(base, *parts))


def ssh(name, cmd, check=True, input=None, timeout=300):
    """Run one short command on machine name (common.run_on, bounded there too) → its output; it fails → RuntimeError with
    check, else the output it gave ("" on a timeout)."""
    rc, out, err = core().run_on(name, cmd, timeout, input=input)
    if check and rc:
        raise RuntimeError(f"ssh {name} failed ({rc}): {err.strip()[-300:]}")
    return out


def md5_of(path):
    m = hashlib.md5()
    with open(path, "rb") as f:
        while b := f.read(1 << 20):
            m.update(b)
    return m.hexdigest()


def same(path, size, mtime):
    """Whether path is a regular file (a symlink is not) with this size and mtime (ns, to the whole second): already there, not read."""
    try:
        st = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode) and st.st_size == int(size) and st.st_mtime_ns // MTIME_RES == int(mtime) // MTIME_RES


def settle(part, path):
    """Move a fully received file into place, flushed to disk first: after a power cut the name never points at data
    that was not written yet (results are marked done on the strength of these files)."""
    fd = os.open(part, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(part, path)


# ---------------- file server on this machine ----------------
# All transfers share one file server process on bind (_serve): the first transfer starts it, another starts it again if
# it died, and it exits after IDLE seconds without sessions (never while a hub run is up: that one alone starts it then).
# Each transfer is a session:
# <server dir>/<token>.json holds the list, src / dst and the transfer process pid (the server drops sessions whose pid
# is gone); progress (bytes moved, MD5 of sent files, whether received files match) is appended to <token>.out, which
# the transfer process reads. Once the server has exited, any local account can listen on bind: a transfer process
# first makes sure the server there is ours (probe), and never hands a session to another.

def url_ok(url):
    """The file server's public address (the store's transfer, TUNNEL_URL): https, since session tokens and files
    cross the network; plain http only to this machine."""
    u = urllib.parse.urlsplit(str(url))
    return bool(u.hostname) and (u.scheme == "https" or u.scheme == "http" and u.hostname in LOCAL_HOSTS)


def server_key(d):
    """The secret this account's transfer processes and file server share (<server dir>/serve.key, 0600): a server proves it is
    ours with it. Made on first use (written to a temp name, then linked into place: readers never see it half-written)."""
    p = os.path.join(d, KEY_FILE)
    if not os.path.lexists(p):
        tmp = f"{p}.{os.getpid()}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(secrets.token_hex(32))
        try:
            os.link(tmp, p)
        except FileExistsError:
            pass
        finally:
            os.unlink(tmp)
    fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd) as f:
        st = os.fstat(f.fileno())
        if st.st_uid != os.getuid() or st.st_mode & 0o077:
            raise RuntimeError(f"{p} is not this account's private key file (owner or mode); not using the file server")
        return f.read().strip()


def proof(key, nonce):
    return hmac.new(key.encode(), b"xfer server " + nonce.encode(), hashlib.sha256).hexdigest()


def server_pid(bind, d):
    """Pid in the server dir's pid file when it is a live process of this account running this script's _serve for bind and
    d (our server, possibly of an older version; it wrote the pid after binding and holds bind until it exits) → pid, else None."""
    try:
        pid = int(open(os.path.join(d, PID_FILE)).read().strip())
        if os.stat(f"/proc/{pid}").st_uid != os.getuid():
            return None
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            args = [a.decode(errors="replace") for a in f.read().split(b"\0") if a]
    except (OSError, ValueError):
        return None
    return pid if args[-3:] == ["_serve", bind, d] else None


def probe(bind, d, key):
    """Who listens on bind → "none" (nothing), "ours" (answers the challenge with our key, this version or newer), "older" (a
    server of ours to restart: an older version, or named by our pid file without answering), "other" (anything else)."""
    h, port = bind.rsplit(":", 1)
    nonce = secrets.token_urlsafe(24)
    body = []
    try:
        c = http.client.HTTPConnection("127.0.0.1" if h in ("", "0.0.0.0") else h, int(port), timeout=10)
        try:
            c.request("GET", "/", headers={**UA, CHALLENGE_HEADER: nonce})
            body = c.getresponse().read(300).decode(errors="replace").split()
        finally:
            c.close()
    except ConnectionRefusedError:
        return "none"
    except (OSError, http.client.HTTPException):
        pass
    if len(body) == 3 and body[0] == "ok" and hmac.compare_digest(body[2].encode(), proof(key, nonce).encode()):
        return "ours" if body[1].isdigit() and int(body[1]) >= LEVEL else "older"
    return "older" if server_pid(bind, d) else "other"


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


class Served:
    """One session inside the server process."""

    def __init__(self, path, d):
        self.files = {r: tuple(v) for r, v in d["files"].items()}
        self.src, self.dst, self.chunk, self.pid = d.get("src"), d.get("dst"), d.get("chunk", CHUNK), d["pid"]
        self.out = path[:-len(".json")] + ".out"
        self.lock = threading.Lock()
        self.pending, self.flushed, self.sent = 0, time.time(), {}

    def emit(self, *ev):
        fd = os.open(self.out, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, (json.dumps(ev) + "\n").encode())
        finally:
            os.close(fd)

    def touch(self, n, flush=False):
        with self.lock:
            self.pending += n
            if self.pending and (flush or time.time() - self.flushed >= 2):
                self.emit("M", self.pending, time.time())
                self.pending, self.flushed = 0, time.time()


class Registry:
    def __init__(self, d):
        self.d, self.cache = d, {}

    def get(self, token):
        p = os.path.join(self.d, token + ".json")
        if not TOKEN_RE.fullmatch(token) or not os.path.exists(p):
            self.cache.pop(token, None)
            return None
        if token not in self.cache:
            try:
                with open(p) as f:
                    self.cache[token] = Served(p, json.load(f))
            except (OSError, ValueError, KeyError):
                return None
        return self.cache[token]

    def prune(self):
        """Delete sessions whose transfer process is gone → number left; server dir gone → None."""
        try:
            names = os.listdir(self.d)
        except FileNotFoundError:
            return None
        n = 0
        for f in names:
            if not f.endswith(".json"):
                continue
            t = f[:-len(".json")]
            s = self.get(t)
            if s and alive(s.pid):
                n += 1
                continue
            if s:
                for ext in (".json", ".out"):
                    try:
                        os.unlink(os.path.join(self.d, t + ext))
                    except FileNotFoundError:
                        pass
            self.cache.pop(t, None)
        return n


def handler(reg, key, box=None, web=None):
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def parse_request(self):
            if not super().parse_request():
                return False
            if os.environ.get("TUNNEL_TEST_REQUIRE_UA") and self.headers.get("User-Agent") != UA["User-Agent"]:
                self.send_error(403)
                return False
            return True

        def reply(self, code, body=b""):
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", NO_CACHE)
            self.end_headers()
            self.wfile.write(body)

        def session(self):
            """Token in TOKEN_HEADER, /<relpath>?query → (session, relpath, params); missing or bad token → session is None."""
            p = urllib.parse.urlsplit(self.path)
            if not p.path.startswith("/"):
                return None, None, None
            return reg.get(self.headers.get(TOKEN_HEADER) or ""), urllib.parse.unquote(p.path[1:]), urllib.parse.parse_qs(p.query)

        def routed(self, method):
            """A request for the agents' mailboxes or the web side, told by its path, is answered there (True). One carrying a
            session token is a transfer's whatever its path: a session's files may be named anything."""
            if TOKEN_HEADER in self.headers:
                return False
            if box and method in ("GET", "POST") and self.path.startswith("/agent/"):
                box.handle(self, method)
                return True
            if web and web.owns(self.path):
                web.handle(self, method)
                return True
            return False

        def do_GET(self):
            if self.routed("GET"):
                return
            if self.path == "/" and TOKEN_HEADER not in self.headers:
                if web and CHALLENGE_HEADER not in self.headers and web.front(self):
                    return  # a browser at the public address, sent on to the console
                n = self.headers.get(CHALLENGE_HEADER) or ""
                return self.reply(200, f"ok {LEVEL} {proof(key, n)}".encode() if NONCE_RE.fullmatch(n) else b"ok")
            S, rel, q = self.session()
            if S is not None and rel == "":
                return self.reply(200, b"ok")  # the transfer process checks that the server knows this session
            if S is None or S.src is None or rel not in S.files:
                return self.reply(404)
            if "md5" in q:
                return self.reply(200, S.sent[rel].encode()) if rel in S.sent else self.reply(404)
            size = S.files[rel][0]
            h, n = hashlib.md5(), 0
            with open(os.path.join(S.src, rel), "rb") as f:
                self.send_response(200)
                self.send_header("Content-Length", str(size))
                self.send_header("Cache-Control", NO_CACHE)
                self.end_headers()
                while n < size and (b := f.read(min(1 << 20, size - n))):
                    h.update(b)
                    n += len(b)
                    if n == size:
                        S.sent[rel] = h.hexdigest()  # before the last bytes go out: the receiver asks right after them
                    self.wfile.write(b)
                    S.touch(len(b))
            S.touch(0, flush=True)
            if n == size:
                S.sent[rel] = h.hexdigest()
                S.emit("S", rel, S.sent[rel])

        def do_HEAD(self):
            if not self.routed("HEAD"):
                self.send_error(501, "Unsupported method ('HEAD')")

        def do_PUT(self):
            if self.routed("PUT"):
                return
            S, rel, q = self.session()
            if S is None or S.dst is None or rel not in S.files:
                return self.reply(404)
            size = S.files[rel][0]
            n = int(self.headers.get("Content-Length", -1))
            off = int((q.get("off") or ["-1"])[0])
            if n < 0 or off < 0 or off + n > size or n > S.chunk:
                return self.reply(400)
            part = os.path.join(S.dst, rel) + ".tunnelpart"
            os.makedirs(os.path.dirname(part), exist_ok=True)
            fd = os.open(part, os.O_WRONLY | os.O_CREAT, 0o600)
            try:
                got = 0
                while got < n:
                    b = self.rfile.read(min(1 << 20, n - got))
                    if not b:
                        break
                    os.pwrite(fd, b, off + got)
                    got += len(b)
                    S.touch(len(b))
            finally:
                os.close(fd)
            S.touch(0, flush=True)
            self.reply(200 if got == n else 400)

        def do_POST(self):
            if self.routed("POST"):
                return
            S, rel, q = self.session()
            if S is None or S.dst is None or rel not in S.files:
                return self.reply(404)
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            part = os.path.join(S.dst, rel) + ".tunnelpart"
            g = {k: v[0] for k, v in q.items()}
            ok = os.path.isfile(part) and os.path.getsize(part) == S.files[rel][0] and md5_of(part) == g.get("md5")
            if ok:
                m = int(g["mtime"])
                os.chmod(part, int(g["mode"]) & MODE_BITS)
                os.utime(part, ns=(m, m))
                settle(part, os.path.join(S.dst, rel))
            elif os.path.exists(part):
                os.unlink(part)
            S.emit("D", rel, ok)
            self.reply(200 if ok else 409)

    return H


def serve_main(bind, d):
    """Shared file server (tunnel.py _serve); exits if bind already has one."""
    import agent_box
    box = agent_box.Box(d)
    try:
        import web
        gate = web.Gateway(d, log=log)
    except Exception as e:  # noqa: BLE001  a bundle copy (it has no web files): files and agents only
        log(f"no hub API or web console ({e})")
        gate = None
    reg = Registry(d)
    key = server_key(d)
    host, port = bind.rsplit(":", 1)
    try:
        srv = http.server.ThreadingHTTPServer((host, int(port)), handler(reg, key, box, gate))
    except OSError as e:
        log(f"{bind} already has a server ({e}), not starting another")
        return 0
    srv.daemon_threads = True
    pidf = os.path.join(d, PID_FILE)
    with open(pidf, "w") as f:
        f.write(f"{os.getpid()}\n")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log(f"file server up on {bind} (pid {os.getpid()})")
    if gate:
        gate.proxies()  # logs whom the web side is for
    last = time.time()
    while True:
        time.sleep(min(10, IDLE / 3))
        n = reg.prune()
        if n is None:
            break
        box.prune()
        if n or (gate and gate.wanted()) or agent_box.resident(d) or hub_up():  # the web side, like an agent, may be called at any time
            last = time.time()
        elif time.time() - last >= IDLE:
            break
    srv.shutdown()
    srv.server_close()
    try:
        if open(pidf).read().strip() == str(os.getpid()):
            os.unlink(pidf)
    except OSError:
        pass
    log("no sessions or agents left, file server exits")
    return 0


def srv_dir():
    d = os.path.join(os.path.dirname(os.path.expanduser(LOCK)), "tunnel_srv") if LOCK is not None else account_state("tunnel_srv")
    if not core().private_dir(d):
        raise RuntimeError(f"{d} is not a private dir of this account; not using the file server")
    return d


def hub_run():
    """The pid of the hub run up on this machine (taskq hub run, which owns the hub's services), or None."""
    q = os.path.join(CORE, "queue")
    if q not in sys.path:
        sys.path.insert(0, q)
    import cfg
    return cfg.hub_run()


def hub_up():
    return hub_run() is not None


def may_start():
    """Whether this process may start or replace the file server: never in a dry run (TASKQ_DRY); where a hub run is up
    only that process (which then keeps the server up: it does not exit when idle)."""
    return not os.environ.get("TASKQ_DRY") and hub_run() in (None, os.getpid())


def ensure_server(bind, d, key, start=None):
    """Make sure our file server runs on bind → True when it answers as ours now. Nothing there: start one (of two started at
    once, the second cannot bind and exits). Our server of an older version (or ours not answering): stop it and start
    this one; sessions live in files, so transfers of this version continue (their requests retry), an older version's
    transfers fail and are queued again. Anything else on bind (for longer than EXITING, the moment our server takes to
    exit): RuntimeError, nothing is sent to it. start: whether this process may start or replace it (default may_start());
    when not, it only reports."""
    who = probe(bind, d, key)
    until = time.time() + EXITING
    while who == "other" and time.time() < until:  # our server exiting when idle: listening, no answer, pid file gone
        time.sleep(0.2)
        who = probe(bind, d, key)
    if who == "ours":
        return True
    if who == "other":
        raise RuntimeError(f"{bind} is taken by a process that is not this account's file server (it cannot answer with "
                           f"the key in {d}); not transferring through it")
    if not (may_start() if start is None else start):
        return False
    if who == "older":
        pid = server_pid(bind, d)
        if pid:
            log(f"stopping the file server pid {pid} (older version, or not answering) to start this one")
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            for _ in range(100):
                if not alive(pid):
                    break
                time.sleep(0.1)
    with open(os.path.join(d, "serve.log"), "a") as lf:
        subprocess.Popen([sys.executable, os.path.abspath(__file__), "_serve", bind, d],
                         cwd=d, stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT, start_new_session=True)
    return False


class Session:
    """One transfer's session on the shared file server (transfer-process side)."""

    def __init__(self, files, src=None, dst=None):
        self.token = secrets.token_urlsafe(24)
        self.files, self.src, self.dst = files, src, dst
        self.sent, self.done, self.moved, self.last, self.off = {}, {}, 0, time.time(), 0
        self.url, self.bind = url(), bind()
        if not url_ok(self.url):
            raise RuntimeError(f"the file server address {self.url} is not https (session tokens and files cross the network; plain http only to this machine)")
        self.dir = srv_dir()
        self.key = server_key(self.dir)
        self.base = os.path.join(self.dir, self.token)
        tmp = os.path.join(self.dir, f".{self.token}.tmp")
        with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            json.dump(dict(files=files, src=src and os.path.abspath(src), dst=dst and os.path.abspath(dst), chunk=CHUNK, pid=os.getpid()), f)
        os.replace(tmp, self.base + ".json")

    def ensure(self):
        return ensure_server(self.bind, self.dir, self.key)

    def open(self):
        """→ address for the other side, once the server on bind answers as ours and knows this session through the address."""
        wait = 0.2
        for _ in range(30):
            try:
                if self.ensure() and urllib.request.urlopen(urllib.request.Request(
                        f"{self.url}/", headers={**UA, TOKEN_HEADER: self.token}), timeout=10).read() == b"ok":
                    return self.url
            except RuntimeError:
                raise
            except Exception:
                pass
            time.sleep(wait)
            wait = min(2 * wait, 2)
        if not may_start():
            raise RuntimeError(f"the file server on {self.bind} does not answer as this taskq version, and only taskq hub run starts "
                               f"or replaces it here")
        raise RuntimeError(f"cannot reach the file server at {self.url} (traefik route or tunnel)")

    def poll(self):
        try:
            with open(self.base + ".out", "rb") as f:
                f.seek(self.off)
                b = f.read()
        except FileNotFoundError:
            return
        b = b[:b.rfind(b"\n") + 1]
        self.off += len(b)
        for ln in b.splitlines():
            k, a, c = json.loads(ln)
            if k == "M":
                self.moved, self.last = self.moved + a, max(self.last, c)
            elif k == "S":
                self.sent[a] = c
            elif k == "D":
                self.done[a] = c

    def close(self):
        for ext in (".json", ".out"):
            try:
                os.unlink(self.base + ext)
            except FileNotFoundError:
                pass


def entry(name):
    """Machine entry for the other side; not in the machine table → {}."""
    M = machines()
    return M.machine(name) if name in M.MACHINES else {}


def local(name):
    """Whether machine name shares this machine's files (itself, or one without ssh, which lives beside the hub): copy directly."""
    return name == machines().whoami() or not entry(name).get("ssh")


def here():
    """Machine entry for this machine (the one running the transfer): TASKQ_MACHINE, or match the hostname."""
    M = machines()
    me = M.whoami()
    if me is None or not M.machine(me).get("transfer"):
        raise RuntimeError(f"this machine ({me or 'not in the machine table'}) has no transfer (file server address), cannot use the tunnel")
    return M.machine(me)


def url():
    """The file server's public address: this machine's transfer, or TUNNEL_URL (tests)."""
    return os.environ.get("TUNNEL_URL") or here()["transfer"][0]


def bind():
    """The address the file server listens on: this machine's transfer, or TUNNEL_BIND (tests)."""
    return os.environ.get("TUNNEL_BIND") or here()["transfer"][1]


def lock_path(name=None):
    base = os.path.expanduser(LOCK) if LOCK is not None else account_state("tunnel_push.lock")
    return base if name is None else f"{base}.{re.sub(r'[^A-Za-z0-9_.-]', '_', name)}"


def take_lock(name):
    """Transfers for one machine run one at a time; different machines run at once. → the held lock (released when the process exits)."""
    return core().flock(lock_path(name), waiting=lambda: log(f"another tunnel transfer to {name} is running, waiting for it"))


def status_cmd(wd):
    """The remote transfer: done / run / dead, plus the last "at ..." line. Check done again after the process is gone (exiting right after writing done is not dead)."""
    return (f"cd {wd} && if [ -e done ]; then echo done; elif pgrep -f '[b]ash {wd}/run.sh' > /dev/null; then echo run; "
            f"elif [ -e done ]; then echo done; else echo dead; fi; grep '^at ' log 2> /dev/null | tail -1")


def run_remote(name, mode, plan, serve, total):
    """Create the work dir on the other side, put the script and plan there, run in the background, wait for done; return
    results there (relpath → md5). Work dir: under the root's tmp when the machine has a root, else in the state dir."""
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import proto
    m = entry(name)
    with open(__file__) as f:
        src = f.read()
    base = m["root"].rstrip("/") + "/" + proto.ROOT["tmp"] if m.get("root") else state("tunnel", expand=False)
    script = "xfer.py"
    wd = ssh(name, f"d={base}/{secrets.token_hex(6)} && mkdir -p {base} && mkdir -m 700 $d && cd $d && pwd").strip()
    ssh(name, f"cat > {wd}/{script}", input=src)
    ssh(name, f"cat > {wd}/plan.json", input=json.dumps(plan))
    ssh(name, f"cat > {wd}/run.sh", input=f"cd {wd}\npython3 {script} {mode} plan.json >> log 2>&1\ntouch done\n")
    serve.ensure()
    ssh(name, f"nohup bash {wd}/run.sh > /dev/null 2>&1 < /dev/null &")
    t0, seen, where, wait = time.time(), time.time(), "", 2
    try:
        while True:
            time.sleep(min(wait, POLL))
            wait *= 2
            try:
                st = ssh(name, status_cmd(wd)).split("\n")
                seen = time.time()
            except RuntimeError:
                st = [""]
            serve.ensure()  # restart the shared server if it died; curl and uploads there retry
            serve.poll()
            if len(st) > 1 and st[1] and st[1] != where:
                where = st[1]
                log(f"remote {where}")
            if st[0] == "done":
                break
            if st[0] == "dead":
                raise RuntimeError("the transfer process on the other side is gone without writing done: " + ssh(name, f"tail -5 {wd}/log", check=False))
            if time.time() - seen > STALL:
                raise RuntimeError(f"cannot reach {name} for {STALL // 60} minutes")
            if time.time() - serve.last > STALL:
                raise RuntimeError(f"no data through the tunnel for {STALL // 60} minutes")
            dt = time.time() - t0
            if wait < POLL:
                continue
            log(proto.XFER_MOVED.format(moved=serve.moved / 1e9, total=total / 1e9, rate=serve.moved / 1e6 / dt))
        out = ssh(name, f"cat {wd}/results.tsv 2> /dev/null || true; echo ===; grep '^failed' {wd}/log || true")
        res, fails = out.split("===\n", 1)
        for ln in fails.splitlines():
            log(ln)
        return dict(ln.split("\t", 1) for ln in res.splitlines() if "\t" in ln)
    finally:
        ssh(name, f"rm -rf {wd}", check=False)


def home_path(p):
    """A path on the other side (~, absolute, or relative to home) → absolute path."""
    return os.path.join(os.path.expanduser("~"), os.path.expanduser(p))


def local_copy(src, dst, files, link=False):
    """Executor on the same machine as this one: src/<rel> → dst/<rel> here directly, no tunnel. files {rel: (size, mtime_ns,
    ...)}: the source as stat'ed or listed (a source file no longer like that fails). A file there with that size and mtime
    is skipped (not read). link (push): a hard link when on the same filesystem, checked to be the source's inode and size;
    else a copy whose MD5 is compared with the source's, given the source's mode and mtime. Written to .tunnelpart in the
    same dir, flushed, then renamed. Return the files not copied (partials removed)."""
    bad = []
    for r, (size, mtime, *_) in files.items():
        a, b = os.path.join(src, r), os.path.join(dst, r)
        part = b + ".tunnelpart"
        try:
            st = os.stat(a)
            if (st.st_size, st.st_mtime_ns) != (size, mtime):
                raise IOError("changed since it was listed")
            if same(b, size, mtime):
                continue
            os.makedirs(os.path.dirname(b), exist_ok=True)
            if os.path.lexists(part):
                os.unlink(part)
            if link and os.stat(os.path.dirname(part)).st_dev == st.st_dev and hard_link(os.path.realpath(a), part):
                got = os.stat(part)
                if (got.st_dev, got.st_ino, got.st_size) != (st.st_dev, st.st_ino, size):
                    raise IOError("the hard link is not the source file")
            else:
                shutil.copyfile(a, part)
                if os.path.getsize(part) != size or md5_of(part) != md5_of(a):
                    raise IOError("the copy's size or MD5 differs from the source's")
                os.chmod(part, st.st_mode & MODE_BITS)
                os.utime(part, ns=(mtime, mtime))
            settle(part, b)
        except OSError as e:
            log(f"failed {r}: {e}")
            bad.append(r)
        finally:
            if os.path.lexists(part):
                os.unlink(part)
    return bad


def hard_link(a, b):
    try:
        os.link(a, b)
        return True
    except OSError:
        return False


def rounds(name, mode, serve, files, plan, got, still):
    """Run mode on the other side for every file, then again for those still(bad, results) leaves, up to ROUNDS more times (a retry
    that cannot run ends them; the first round raises) → the files still bad. got: the session's record of each file, cleared
    for the files a round sends again."""
    bad = list(files)
    for k in range(ROUNDS + 1):
        if k:
            log(f"retry {len(bad)} missing (round {k})")
        serve.poll()
        for r in bad:
            got.pop(r, None)
        plan.update(round=k, files=[[r, *files[r]] for r in bad])
        try:
            res, stop = run_remote(name, mode, plan, serve, sum(files[r][0] for r in bad)), False
        except RuntimeError as e:
            if not k:
                raise
            log(f"retry failed ({e}), not retrying again")
            res, stop = {}, True
        serve.poll()
        bad = still(bad, res)
        if not bad or stop:
            break
    return bad


def push(name, src, dst, rels, link=True, backup=False):
    """This machine's src/<rel> (a symlink is followed) → dst/<rel> on machine name (dst relative to its home, or absolute).
    A file there with the source's size and mtime is skipped without reading. Retry files that did not arrive or do not
    match a few times (ROUNDS); return the ones still bad (deleted there). link: on the same machine, hard links where possible.
    backup: a source file gone meanwhile is left out, and a bad file keeps what was there before (nothing is deleted there)."""
    files = {}
    for r in rels:
        try:
            st = os.stat(os.path.join(src, r))
        except FileNotFoundError:
            if backup:
                continue
            raise
        files[r] = (st.st_size, st.st_mtime_ns, st.st_mode & MODE_BITS)
    if not files:
        return []
    total = sum(v[0] for v in files.values())
    if local(name):
        log(f"local copy of {len(files)} files, {total / 1e9:.2f} GB to {dst}")
        return local_copy(src, home_path(dst), files, link=link)
    lk = take_lock(name)
    serve = Session(files, src=src)
    try:
        url = serve.open()
        log(protocol().XFER_START.format(files=len(files), gb=total / 1e9, where=f"to {name}:{dst}"))
        t0 = time.time()

        def still(bad, res):
            bad = [r for r in bad if not (res.get(r) == "=" or r in res and res[r] == (serve.sent.get(r) or md5_of(os.path.join(src, r))))]
            if bad:
                gone = [g for r in bad for g in ((r + ".tunnelpart",) if backup else (r, r + ".tunnelpart"))]
                ssh(name, "cd " + core().q(dst) + " && rm -f -- " + " ".join(shlex.quote(g) for g in gone), check=False)
            return bad
        bad = rounds(name, "_fetch", serve, files, dict(base=url, token=serve.token, root=dst, npar=NPAR), serve.sent, still)
    finally:
        serve.close()
        lk.close()
    dt = time.time() - t0
    log(protocol().XFER_DONE + f"{len(files) - len(bad)} files match, {len(bad)} missing or mismatched (deleted); {dt / 60:.0f} min, average {total / 1e6 / dt:.1f} MB/s")
    return bad


def pull(name, src, dst, items):
    """src/<rel> on machine name → dst/<rel> here. items: [(rel, size, mtime_ns)] as listed there (a file no longer like that
    fails). A file here with that size and mtime is skipped; a received one gets that mtime. Retry files that did not
    arrive a few times (ROUNDS); return the ones still missing."""
    files = {r: (int(n), int(m)) for r, n, m in items}
    os.makedirs(dst, exist_ok=True)
    if local(name):
        log(f"local copy of {len(files)} files, {sum(v[0] for v in files.values()) / 1e9:.2f} GB from {src}")
        return local_copy(home_path(src), dst, files)
    files = {r: v for r, v in files.items() if not same(os.path.join(dst, r), *v)}
    if not files:
        return []
    total = sum(v[0] for v in files.values())
    lk = take_lock(name)
    serve = Session(files, dst=dst)
    try:
        url = serve.open()
        log(protocol().XFER_START.format(files=len(files), gb=total / 1e9, where=f"from {name}:{src}"))
        t0 = time.time()
        bad = rounds(name, "_send", serve, files, dict(base=url, token=serve.token, root=src, chunk=CHUNK, npar=NPAR), serve.done,
                     lambda bad, res: [r for r in bad if not serve.done.get(r)])
    finally:
        serve.close()
        lk.close()
        for r in files:
            p = os.path.join(dst, r) + ".tunnelpart"
            if os.path.exists(p):
                os.unlink(p)
    dt = time.time() - t0
    log(protocol().XFER_DONE + f"{len(files) - len(bad)} files match, {len(bad)} missing or mismatched; {dt / 60:.0f} min, average {total / 1e6 / dt:.1f} MB/s")
    return bad


def scan(top, rels=None):
    """Regular files under top (symlinks to files followed, symlinked dirs not entered, .tunnelpart files left out) →
    (kind, {rel: [size, mtime_ns]}), kind "dir", "file" (top is a file: its entry under "") or "none". rels: only these
    under top (any not a regular file left out). Also runs on the other side (listing)."""
    import os
    import stat

    def st(p):
        try:
            s = os.stat(p)
        except OSError:
            return None
        return [s.st_size, s.st_mtime_ns] if stat.S_ISREG(s.st_mode) else None
    if rels is not None:
        got = {r: st(os.path.join(top, r)) for r in rels}
        return "dir", {r: v for r, v in got.items() if v}
    if os.path.isdir(top):
        out = {}
        for d, _, names in os.walk(top):
            for n in names:
                p = os.path.join(d, n)
                v = None if n.endswith(".tunnelpart") else st(p)
                if v:
                    out[os.path.relpath(p, top)] = v
        return "dir", out
    v = st(top)
    return ("file", {"": v}) if v else ("none", {})


def remote(name, fn, top, arg, timeout=300):
    """fn(top, arg) on machine name (top relative to its home, or absolute; fn's source goes with one ssh command, arg as JSON
    on its stdin) → its result as JSON gives it back."""
    if local(name):
        return json.loads(json.dumps(fn(home_path(top), arg)))
    code = inspect.getsource(fn) + f"import json, sys\nprint(json.dumps({fn.__name__}(sys.argv[1], json.load(sys.stdin))))\n"
    return json.loads(ssh(name, f"python3 -c {shlex.quote(code)} {core().q(top)}", input=json.dumps(arg), timeout=timeout))


def listing(name, path, rels=None):
    """scan(path, rels) on machine name (path relative to its home, or absolute), with one ssh command → (kind, {rel: (size,
    mtime_ns)})."""
    kind, got = remote(name, scan, path or ".", rels)
    return kind, {r: tuple(v) for r, v in got.items()}


def check(name, here_dir, there, rels):
    """The rels whose file at there/<rel> on machine name is missing or differs in size or mtime (to the whole second) from
    here_dir/<rel>."""
    _, mine = scan(here_dir, rels)
    _, theirs = listing(name, there, rels)

    def key(v):
        return v and (v[0], v[1] // MTIME_RES)
    return [r for r in rels if r not in mine or key(theirs.get(r)) != key(mine[r])]


# ---------------- mirror: a tree copied to another machine, nothing deleted there ----------------
def tree(top, errors):
    """Regular files and symlinks under top, by path relative to it (symlinked dirs not entered, .tunnelpart files left out) →
    yields (rel, [size, mtime_ns]) or (rel, link target). A dir that cannot be read goes to errors."""
    stack = [""]
    while stack:
        d = stack.pop()
        try:
            got = sorted(os.scandir(os.path.join(top, d)), key=lambda e: e.name)
        except OSError as e:
            errors.append(f"{os.path.join(top, d)}: {e.strerror}")
            continue
        for e in reversed(got):
            r = os.path.join(d, e.name)
            try:
                if e.is_symlink():
                    yield r, os.readlink(e.path)
                elif e.is_dir(follow_symlinks=False):
                    stack.append(r)
                elif e.is_file(follow_symlinks=False) and not e.name.endswith(".tunnelpart"):
                    st = e.stat(follow_symlinks=False)
                    yield r, [st.st_size, st.st_mtime_ns]
            except FileNotFoundError:
                continue


def entries(top, rels):
    """Each of rels under top, not following symlinks → {rel: [size, mtime_ns]} for a regular file, {rel: target} for a
    symlink; anything else or missing is left out. Also runs on the other side (mirror)."""
    import os
    import stat
    out = {}
    for r in rels:
        p = os.path.join(top, r)
        try:
            st = os.lstat(p)
            if stat.S_ISREG(st.st_mode):
                out[r] = [st.st_size, st.st_mtime_ns]
            elif stat.S_ISLNK(st.st_mode):
                out[r] = os.readlink(p)
        except OSError:
            pass
    return out


def put_links(top, links):
    """links {rel: target}: make each top/rel a symlink to target (parent dirs made), replacing a file or symlink there; a dir
    there stays → the rels not made. Also runs on the other side (mirror)."""
    import os
    bad = []
    for r, t in links.items():
        p = os.path.join(top, r)
        part = p + ".tunnelpart"
        try:
            if os.path.isdir(p) and not os.path.islink(p):
                bad.append(r)
                continue
            os.makedirs(os.path.dirname(p), exist_ok=True)
            if os.path.lexists(part):
                os.unlink(part)
            os.symlink(t, part)
            os.replace(part, p)
        except OSError:
            bad.append(r)
    return bad


def relink(target, rel, dst, moved):
    """The target a symlink at dst/<rel> gets in a copy: an absolute target inside one of moved's dirs ({dir here: its copy
    there}) points to the same file in that copy, relative to the link; any other target stays as it is."""
    if not os.path.isabs(target):
        return target
    t = os.path.normpath(target)
    for here, there in moved.items():
        if t == here or t.startswith(here.rstrip("/") + "/"):
            return os.path.relpath(os.path.join(there, os.path.relpath(t, here)), os.path.dirname(os.path.join(dst, rel)))
    return target


def mirror(name, src, dst, moved=None):
    """The tree src here → dst on machine name: files missing there or different (size, mtime to the second) go through push
    in batches of at most BACKUP_BATCH bytes or BACKUP_LIST files, symlinks are made there as symlinks (relink, with moved); nothing there is deleted, and
    a file whose new version does not arrive keeps the old one. → dict(files, bytes, links, same, bad=[what was not copied])."""
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import itertools
    import proto
    out = dict(files=0, bytes=0, links=0, same=0, bad=[])
    batch, size = [], [0]

    def send():
        if batch:
            out["bad"] += push(name, src, dst, batch, link=False, backup=True)
            out["files"] += len(batch)
            out["bytes"] += size[0]
            batch.clear()
            size[0] = 0
    walk = tree(src, out["bad"])
    while True:
        part = list(itertools.islice(walk, proto.BACKUP_LIST))
        if not part:
            break
        there = remote(name, entries, dst, [r for r, _ in part], timeout=1800)
        links = {}
        for r, v in part:
            had = there.get(r)
            if isinstance(v, str):
                t = relink(v, r, dst, moved or {})
                if had != t:
                    links[r] = t
            elif isinstance(had, list) and had[0] == v[0] and had[1] // MTIME_RES == v[1] // MTIME_RES:
                out["same"] += 1
            else:
                batch.append(r)
                size[0] += v[0]
                if size[0] >= proto.BACKUP_BATCH or len(batch) >= proto.BACKUP_LIST:
                    send()
        if links:
            out["bad"] += remote(name, put_links, dst, links, timeout=1800)
            out["links"] += len(links)
    send()
    return out


# ---------------- remote side ----------------

def retry(f, what):
    for i in range(5):
        try:
            return f()
        except Exception as e:
            err = e
            time.sleep(RETRY * (i + 1))
    print(f"failed {what}: {getattr(err, 'stderr', '') or err}", flush=True)
    return None


def remote_fetch(plan):
    """Download the plan's files. One already there with the same size and mtime is not read ("=" in results.tsv); any other is
    put in place only when its size and MD5 match what the server sent (its MD5 in results.tsv)."""
    root = home_path(plan["root"])
    out = open("results.tsv", "a")
    lock = threading.Lock()
    bad = os.environ.get("TUNNEL_TEST_BADMD5")
    drop = (os.environ.get("TUNNEL_TEST_DROP") or "").split(",") if not plan.get("round") else []

    def curl(rel, query, output=None):
        cfg = {"url": plan["base"] + "/" + urllib.parse.quote(rel) + "?" + query, "user-agent": UA["User-Agent"]}
        if output:
            cfg["output"] = output
        if plan.get("token"):
            cfg["header"] = f"{TOKEN_HEADER}: {plan['token']}"
        cfg = "".join(f'{k} = "{v.replace(chr(92), chr(92) * 2).replace(chr(34), chr(92) + chr(34))}"\n' for k, v in cfg.items())
        return subprocess.run(["curl", "-sSf", "--retry", "5", "--retry-all-errors", "--speed-limit", "1024", "--speed-time", "180", "-K", "-"],
                              input=cfg, text=True, check=True, capture_output=True).stdout  # address and token stay out of the process list

    def one(item):
        rel, size, mtime, mode = item
        p = os.path.join(root, rel)
        part = p + ".tunnelpart"
        if rel in drop:
            print(f"failed {rel}: test", flush=True)
            return
        if same(p, size, mtime):
            digest = "="
        else:
            def get():
                os.makedirs(os.path.dirname(p), exist_ok=True)
                curl(rel, "r=" + RUN, part)
                n = os.path.getsize(part)
                if n != size:
                    raise IOError(f"received only {n} / {size} bytes")
                return md5_of(part), curl(rel, "md5=1").strip()
            got = retry(get, rel)
            if got is None:
                return
            digest, sent = got
            if rel == bad:
                digest = "0" * 32
            if digest != sent:
                os.unlink(part)
                print(f"failed {rel}: MD5 {digest} is not that of the bytes sent ({sent})", flush=True)
                return
            os.chmod(part, mode & MODE_BITS)
            os.utime(part, ns=(mtime, mtime))
            settle(part, p)
        with lock:
            out.write(f"{rel}\t{digest}\n")
            out.flush()

    with ThreadPoolExecutor(plan.get("npar", NPAR)) as ex:
        list(ex.map(one, plan["files"]))
    print("complete", flush=True)


def remote_send(plan):
    root = home_path(plan["root"])
    base = urllib.parse.urlsplit(plan["base"])
    chunk = plan["chunk"]
    bad = os.environ.get("TUNNEL_TEST_BADMD5")
    drop = (os.environ.get("TUNNEL_TEST_DROP") or "").split(",") if not plan.get("round") else []
    local = threading.local()

    def req(method, path, f=None, off=0, n=0, h=None):
        for i in range(5):
            try:
                c = getattr(local, "c", None)
                if c is None:
                    cls = http.client.HTTPSConnection if base.scheme == "https" else http.client.HTTPConnection
                    c = local.c = cls(base.netloc, timeout=300)
                hh = h.copy() if h else None
                c.putrequest(method, base.path + "/" + path)
                c.putheader("Content-Length", str(n))
                c.putheader("User-Agent", UA["User-Agent"])
                if plan.get("token"):
                    c.putheader(TOKEN_HEADER, plan["token"])
                c.endheaders()
                if f:
                    f.seek(off)
                    left = n
                    while left:
                        b = f.read(min(1 << 20, left))
                        if not b:
                            raise IOError("file shrank")
                        c.send(b)
                        hh.update(b)
                        left -= len(b)
                r = c.getresponse()
                r.read()
                return r.status, hh
            except Exception as e:
                err = e
                local.c = None
                time.sleep(RETRY * (i + 1))
        raise IOError(err)

    def one(item):
        rel, size, mtime = item
        p = os.path.join(root, rel)
        if rel in drop:
            print(f"failed {rel}: test", flush=True)
            return
        try:
            st = os.stat(p)
            if (st.st_size, st.st_mtime_ns) != (size, mtime):
                raise IOError(f"changed since it was listed (size {st.st_size}, mtime {st.st_mtime_ns}; list has {size}, {mtime})")
            h, off = hashlib.md5(), 0
            with open(p, "rb") as f:
                while True:
                    n = min(chunk, size - off)
                    code, h = req("PUT", urllib.parse.quote(rel) + f"?off={off}", f, off, n, h)
                    if code != 200:
                        raise IOError(f"chunk {off // chunk + 1} failed ({code})")
                    off += n
                    if off >= size:
                        break
            q = urllib.parse.urlencode(dict(md5="0" * 32 if rel == bad else h.hexdigest(), mtime=st.st_mtime_ns, mode=st.st_mode & MODE_BITS))
            if req("POST", urllib.parse.quote(rel) + "?" + q)[0] != 200:
                raise IOError("checksum mismatch")
        except Exception as e:
            print(f"failed {rel}: {e}", flush=True)

    with ThreadPoolExecutor(plan.get("npar", NPAR)) as ex:
        list(ex.map(one, plan["files"]))
    print("complete", flush=True)


# ---------------- taskq copy ----------------

def picked(rel, pats):
    """Whether a component of rel matches one of pats (fnmatch; a pattern ending in / matches directory components only)."""
    parts = rel.split("/")
    return any(fnmatch.fnmatchcase(c, p.rstrip("/")) for p in pats for c in (parts[:-1] if p.endswith("/") else parts))


def copy_main(argv):
    import argparse
    ap = argparse.ArgumentParser(
        prog=f"{os.path.basename(sys.argv[0])} copy", usage="%(prog)s [-n] [-u] [--exclude PAT]... [--only PAT]... SRC DST",
        description="Copy a file or a directory tree between this machine and another one through the tunnel (push or pull by "
                    "relative path; the same machine: hard link or local copy). Exactly one of SRC and DST is <machine or ssh "
                    "name>:<path> (relative to home there, or absolute). A directory SRC lands in DST as DST/<its name>, or "
                    "its contents do with a trailing /; a file SRC goes into the directory DST. A file at DST with the same "
                    "size and mtime is skipped. Exits 1 when any file is still missing or mismatched.")
    ap.add_argument("-n", "--dry-run", action="store_true", help="print what would be copied, copy nothing")
    ap.add_argument("-u", "--update", action="store_true", help="also skip a file whose copy at DST is newer (mtime) than the source")
    ap.add_argument("--exclude", action="append", default=[], metavar="PAT",
                    help="leave out files with a path component matching PAT (fnmatch; with a trailing /, directories only)")
    ap.add_argument("--only", action="append", default=[], metavar="PAT",
                    help="copy only files with a path component matching PAT (matched like --exclude, which wins)")
    ap.add_argument("src", metavar="SRC")
    ap.add_argument("dst", metavar="DST")
    a = ap.parse_args(argv)
    rs, rd = (re.match(r"^([^/:]+):(.*)$", x) for x in (a.src, a.dst))
    if bool(rs) == bool(rd):
        ap.error("exactly one of SRC and DST is <machine or ssh name>:<path>")
    M = machines()
    host = (rs or rd).group(1)
    name = host if host in M.MACHINES else M.by_ssh(host)
    if name is None:
        ap.error(f"{host} is neither a machine nor a machine's ssh name in the machine table")
    spath, dpath = (rs.group(2) if rs else os.path.expanduser(a.src)), (rd.group(2) if rd else os.path.expanduser(a.dst))
    kind, found = listing(name, spath) if rs else scan(spath or ".")
    if kind == "none":
        print(f"{ap.prog}: {a.src}: no such file or directory", file=sys.stderr)
        return 1
    base = os.path.basename(spath.rstrip("/"))
    if kind == "file" or not (spath.endswith("/") or base in ("", ".", "..", "~")):
        sroot, pre = os.path.dirname(spath.rstrip("/")) or ".", base + "/"
    else:
        sroot, pre = spath or ".", ""
    src = {(pre + r).rstrip("/"): v for r, v in found.items()}
    src = {r: v for r, v in src.items() if not picked(r, a.exclude) and (not a.only or picked(r, a.only))}
    _, have = (scan(dpath or ".", list(src)) if rs else listing(name, dpath, list(src)))
    todo = sorted(r for r, v in src.items() if not (tuple(have.get(r, ())) == tuple(v) or a.update and r in have and have[r][1] > v[1]))
    gb = sum(src[r][0] for r in todo) / 1e9
    if a.dry_run:
        for r in todo:
            print(r)
        print(f"would copy {len(todo)} files ({gb:.2f} GB), skip {len(src) - len(todo)}")
        return 0
    bad = []
    if todo:
        bad = pull(name, sroot, dpath, [(r, *src[r]) for r in todo]) if rs else push(name, sroot, dpath, todo)
    print(f"copied {len(todo) - len(bad)} files ({gb:.2f} GB), skipped {len(src) - len(todo)}, {len(bad)} missing or mismatched")
    return 1 if bad else 0


def main(argv):
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    cmd, a = argv[0], argv[1:]
    if cmd == "copy":
        try:
            return copy_main(a)
        except RuntimeError as e:
            print(f"{os.path.basename(sys.argv[0])} copy: {e}", file=sys.stderr)
            return 1
    if cmd in ("-h", "--help") or (cmd in ("push", "pull", "check") and set(a) & {"-h", "--help"}):
        print(__doc__.strip())
        return 0
    if cmd == "_serve" and len(a) == 2:
        return serve_main(*a)
    if cmd in ("_fetch", "_send"):
        print(f"at {os.uname().nodename}: {'download' if cmd == '_fetch' else 'upload'}", flush=True)
        plan = json.load(open(a[0]))
        (remote_fetch if cmd == "_fetch" else remote_send)(plan)
        return 0
    if cmd in ("push", "pull", "check") and len(a) == 4:
        M = machines()
        from proto import EXIT
        prog = f"{os.path.basename(sys.argv[0])} {cmd}"
        try:
            m = M.machine(a[0])
        except KeyError:
            print(f"{prog}: no {a[0]} in the machine table", file=sys.stderr)
            return EXIT["gone"]
        if not m.get("ssh") and not m.get("root"):
            print(f"{prog}: {a[0]} has no ssh, cannot transfer", file=sys.stderr)
            return 2
        try:
            lines = [ln for ln in open(a[3]).read().splitlines() if ln]
        except OSError as e:
            print(f"{prog}: cannot read list {a[3]}: {e.strerror}", file=sys.stderr)
            return 2
        try:
            if cmd == "push":
                return 1 if push(a[0], a[1], a[2], lines) else 0
            if cmd == "pull":
                return 1 if pull(a[0], a[1], a[2], [ln.split("\t") for ln in lines]) else 0
            diff = check(a[0], a[1], a[2], lines)
        except RuntimeError as e:
            print(f"{prog}: {e}", file=sys.stderr)
            return 1
        for r in diff:
            print(r)
        return 1 if diff else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

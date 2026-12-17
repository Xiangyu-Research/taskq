#!/usr/bin/env python3
"""Transfer large files between this machine (the store, or the hub when sending env bundles) and other machines over a
Cloudflare tunnel from here. The other side opens the connection and runs no service; this machine's address is its
`transfer` entry in the machine table. push: the other side downloads from the file server here; pull: it uploads in 90 MB
chunks (Cloudflare caps one request at 100 MB). The other side's part runs where its ssh lands (the login node on Slurm).
A file already at the target with the source's size and mtime is skipped without reading; any other file is written to
<name>.tunnelpart, checked by size and MD5, flushed, renamed into place and given the source's mtime. Transfers for one
machine run one at a time; different machines share one file server process.

  taskq copy [-n] [-u] [--exclude PAT]... [--only PAT]... SRC DST   a file or a tree by relative path (taskq copy --help)
  tunnel.py push [--archive] <machine> <source dir here> <target dir there> <list>   list: one path relative to the source dir
  tunnel.py pull <machine> <source dir there> <target dir here> <list>   list: one "relpath<TAB>bytes<TAB>mtime_ns" per line
  tunnel.py check [--archive] <machine> <dir here> <dir there> <list>   print the listed files whose size or mtime differ there (exit 1)
--archive: use an independent copy and always contact an agent-backed destination, even when it has no ssh name.
mirror (store operation backup) copies a whole tree the same way, symlinks as symlinks, and deletes nothing at the target.
"""
import fcntl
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
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from itertools import islice
from contextlib import contextmanager, nullcontext, suppress

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # scheduler code root
# A running transfer must keep sending the same worker and helper code after an update.
with open(__file__, encoding="utf-8") as _source:
    _SOURCE = _source.read()
# Import scheduler modules only on demand: _fetch and _send run with just this file.
sys.path.insert(0, os.path.join(CORE, "queue"))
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
SERVER_VERSION = 20  # 20: queue snapshots and conditional GET, hub API 6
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


def transfer_line(msg, at=None):
    """An absolute-clock annotation plus the byte-compatible human line."""
    import proto
    at = time.time() if at is None else at
    readable = f"{time.strftime('%F %T', time.localtime(at))} {msg}"
    digest = hashlib.sha256(readable.encode("utf-8", "replace")).hexdigest()[:20]
    return f"{proto.XFER_CLOCK}{at:.6f} {digest}\n{readable}"


def transfer_event(msg):
    print(transfer_line(msg), flush=True)


def core():
    """queue/common.py, imported on first use: the other side runs this file alone."""
    import common
    return common


def machines():
    import cfg
    return cfg.mtab()


def account_state(*parts):
    """A path in this account's own state dir, the same whether or not this process runs inside an executor root
    (TASKQ_ROOT): the file server, its keys, agent mailboxes and transfer locks are one per account, shared by the hub's
    commands and store operations running from the hub machine's bundle."""
    import cfg
    return cfg.local_state(*parts)


def ssh(name, cmd, check=True, input=None, timeout=300):
    """Run one short command on machine name (common.run_on, bounded there too) → its output; it fails → RuntimeError with
    check, else the output it gave ("" on a timeout)."""
    rc, out, err = core().run_on(name, cmd, timeout, input=input)
    if check and rc:
        raise RuntimeError(f"ssh {name} failed ({rc}): {err.strip()[-300:]}")
    return out


def read_chunks(read, size):
    """Yield cumulative offset and bytes up to the requested length."""
    count = 0
    while count < size and (data := read(min(1 << 20, size - count))):
        count += len(data)
        yield count, data


def md5_of(path):
    m = hashlib.md5()
    with open(path, "rb") as f:
        while b := f.read(1 << 20):
            m.update(b)
    return m.hexdigest()


def same(path, size, mtime, resolution=MTIME_RES):
    """Match a regular file by size and mtime. Use whole seconds for scratch caches, exact nanoseconds for taskq copy."""
    if resolution is None:  # mirror already compared both sides, including the source ctime
        return False
    try:
        st = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode) and st.st_size == int(size) and st.st_mtime_ns // resolution == int(mtime) // resolution


def settle(part, path, mode=None, mtime=None):
    """Move a fully received file into place, flushed to disk first: after a power cut the name never points at data
    that was not written yet (results are marked done on the strength of these files)."""
    if mode is not None:  # a hard link already has the right metadata, changing it would change the source
        os.chmod(part, mode & MODE_BITS)
        os.utime(part, ns=(mtime, mtime))
    with open(part, "rb") as f:
        os.fsync(f.fileno())
    os.replace(part, path)


PART_SUFFIX = ".tunnelpart"


def transfer_names(rels):
    """Validate the whole file listing before any transfer or filesystem mutation."""
    seen = set()
    for rel in rels:
        if (not isinstance(rel, str) or "\x00" in rel or any(x in ("", ".", "..") for x in rel.split("/"))):
            raise ValueError("transfer inventory contains a noncanonical relative filename")
        try:
            rel.encode("utf-8")
        except UnicodeEncodeError:
            raise ValueError("transfer filenames must be representable in UTF-8") from None
        if rel in seen:
            raise ValueError("transfer inventory repeats a filename")
        seen.add(rel)


def part_path(destination, owner):
    """A bounded sibling filename unique to one transfer and destination."""
    parent, name = os.path.split(destination)
    ident = hashlib.sha256(owner.encode() + b"\0" + os.fsencode(name)).hexdigest()[:40]
    return os.path.join(parent, ".tq-" + ident + PART_SUFFIX)


@contextmanager
def owned_parent(root, rel, create=False):
    """Open each target subdirectory below the configured root without following aliases."""
    transfer_names([rel])
    root = os.path.realpath(root)
    if create:
        os.makedirs(root, exist_ok=True)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(root, flags)
    try:
        nodes = rel.split("/")
        for component in nodes[:-1]:
            if create:
                with suppress(FileExistsError):
                    os.mkdir(component, dir_fd=fd)
            next_fd = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        yield fd, nodes[-1]
    finally:
        os.close(fd)


def file_at(fd, leaf):
    return os.stat(leaf, dir_fd=fd, follow_symlinks=False)


def matches_at(fd, leaf, size, mtime, resolution):
    if resolution is None:
        return False  # mirror already selected entries by identity, not only size and mtime
    try:
        st = file_at(fd, leaf)
        return (stat.S_ISREG(st.st_mode) and st.st_size == size
                and st.st_mtime_ns // (resolution or 1) == mtime // (resolution or 1))
    except FileNotFoundError:
        return False


def digest_at(fd, leaf):
    h = hashlib.md5()
    with os.fdopen(os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd), "rb") as f:
        for data in iter(lambda: f.read(1 << 20), b""):
            h.update(data)
    return h.hexdigest()


def place_at(fd, staging, leaf, mode=None, mtime=None):
    staged = os.open(staging, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    try:
        if not stat.S_ISREG(os.fstat(staged).st_mode):
            raise OSError("staging entry is not a regular file")
        if mode is not None:
            os.fchmod(staged, mode & MODE_BITS)
            os.utime(staged, ns=(mtime, mtime))
        os.fsync(staged)
    finally:
        os.close(staged)
    os.replace(staging, leaf, src_dir_fd=fd, dst_dir_fd=fd)


def clear_at(fd, leaf):
    with suppress(FileNotFoundError):
        os.unlink(leaf, dir_fd=fd)


def clear_owned_part(root, rel, owner):
    with suppress(OSError), owned_parent(root, rel) as (fd, leaf):
        clear_at(fd, part_path(leaf, owner))


def clear_part(part):
    with suppress(FileNotFoundError):
        os.unlink(part)


def prepare_part(part):
    os.makedirs(os.path.dirname(part), exist_ok=True)
    clear_part(part)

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


def server_key(d, *, create=True):
    """The secret this account's transfer processes and file server share (<server dir>/serve.key, 0600): a server proves it is
    ours with it. Made on first use (written to a temp name, then linked into place: readers never see it half-written)."""
    p = os.path.join(d, KEY_FILE)
    if create and not os.path.lexists(p):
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
        transfer_names(self.files)
        self.path = path
        self.owner = os.path.basename(path)[:-len(".json")]
        self.part_locks = tuple(threading.Lock() for _ in range(64))
        self.src, self.dst, self.chunk, self.pid = d.get("src"), d.get("dst"), d.get("chunk", CHUNK), d["pid"]
        self.out = path[:-len(".json")] + ".out"
        self.lock = threading.Lock()
        self.pending, self.flushed, self.sent = 0, time.time(), {}

    def part_of(self, rel):
        return part_path(os.path.join(self.dst, rel), self.owner)

    def part_lock(self, rel):
        return self.part_locks[hash(rel) % len(self.part_locks)]

    def clear_parts(self):
        if self.dst:
            for rel in self.files:
                lock = self.part_lock(rel)
                if lock.acquire(blocking=False):
                    try:
                        clear_owned_part(self.dst, rel, self.owner)
                    finally:
                        lock.release()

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
        self.lock = threading.Lock()

    def get(self, token):
        with self.lock:
            return self._get(token)

    def _get(self, token):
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
            with self.lock:
                self.cache.clear()
            return None
        visible = set(names)
        with self.lock:
            for t in list(self.cache):
                # Normal close removes the session file in the client process.
                # Recheck names absent from the scan in case a newer one just appeared.
                filename = t + ".json"
                if filename not in visible and not os.path.exists(os.path.join(self.d, filename)):
                    self.cache.pop(t, None)
        n = 0
        for f in names:
            if not f.endswith(".json"):
                continue
            t = f[:-len(".json")]
            with self.lock:
                s = self._get(t)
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
            if s:
                s.clear_parts()
        return n


def handler(reg, key, box=None, web=None):
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def __getattr__(self, attr):
            # The base handler discovers do_<method> dynamically. Only the
            # console owns unsupported methods on its mount; transfer paths,
            # including token-bearing paths, keep the base server's response.
            if attr.startswith("do_") and web and attr[3:] == getattr(self, "command", None):
                if TOKEN_HEADER not in self.headers and web.owns(self.path):
                    return lambda: web.handle(self, self.command)
            raise AttributeError(attr)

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
            try:
                stream = open(os.path.join(S.src, rel), "rb")
            except FileNotFoundError:
                return self.reply(410)
            with stream as f:
                self.send_response(200)
                self.send_header("Content-Length", str(size))
                self.send_header("Cache-Control", NO_CACHE)
                self.end_headers()
                for n, b in read_chunks(f.read, size):
                    h.update(b)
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
            self.receive("PUT")

        def do_POST(self):
            self.receive("POST")

        def receive(self, method):
            if self.routed(method):
                return
            S, rel, q = self.session()
            if S is None or S.dst is None or rel not in S.files:
                return self.reply(404)
            with S.part_lock(rel):
                if not os.path.isfile(S.path):
                    return self.reply(410)
                try:
                    return self.receive_part(S, rel, q, method)
                finally:
                    if not os.path.exists(S.path):
                        clear_owned_part(S.dst, rel, S.owner)

        def receive_part(self, S, rel, q, method):
            try:
                with owned_parent(S.dst, rel, create=method == "PUT") as (directory, leaf):
                    return self.receive_in(S, rel, q, method, directory, leaf)
            except OSError:
                return self.reply(409)

        def receive_in(self, S, rel, q, method, directory, leaf):
            part = part_path(leaf, S.owner)
            size = S.files[rel][0]
            if method == "POST":
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                g = {k: v[0] for k, v in q.items()}
                try:
                    st = file_at(directory, part)
                    ok = stat.S_ISREG(st.st_mode) and st.st_size == size and digest_at(directory, part) == g.get("md5")
                except FileNotFoundError:
                    ok = False
                if ok:
                    place_at(directory, part, leaf, int(g["mode"]), int(g["mtime"]))
                else:
                    clear_at(directory, part)
                S.emit("D", rel, ok)
                return self.reply(200 if ok else 409)
            n = int(self.headers.get("Content-Length", -1))
            off = int((q.get("off") or ["-1"])[0])
            if n < 0 or (size > 0 and n == 0) or off < 0 or off + n > size or n > S.chunk:
                return self.reply(400)
            fd = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=directory)
            try:
                got = 0
                for got, b in read_chunks(self.rfile.read, n):
                    if os.pwrite(fd, b, off + got - len(b)) != len(b):
                        return self.reply(409)
                    S.touch(len(b))
            finally:
                os.close(fd)
            S.touch(0, flush=True)
            return self.reply(200 if got == n else 400)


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
        if n or (gate and gate.wanted()) or agent_box.resident(d) or hub_run():  # the web side, like an agent, may be called at any time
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


def srv_dir(*, create=True):
    d = os.path.join(os.path.dirname(os.path.expanduser(LOCK)), "tunnel_srv") if LOCK is not None else account_state("tunnel_srv")
    if create:
        private = core().private_dir(d)
    else:
        st = os.lstat(d)
        private = stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not st.st_mode & 0o077
    if not private:
        raise RuntimeError(f"{d} is not a private dir of this account; not using the file server")
    return d


def hub_run():
    """The pid of the hub run up on this machine (taskq hub run, which owns the hub's services), or None."""
    import cfg
    return cfg.hub_run()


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
        transfer_names(files)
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
                for line in f:
                    if not line.endswith(b"\n"):
                        break  # another process has not written a complete receipt yet
                    k, a, c = json.loads(line)
                    if k == "M":
                        self.moved, self.last = self.moved + a, max(self.last, c)
                    elif k == "S":
                        self.sent[a] = c
                    elif k == "D":
                        self.done[a] = c
                    self.off += len(line)
        except FileNotFoundError:
            return

    def close(self):
        for ext in (".json", ".out"):
            try:
                os.unlink(self.base + ext)
            except FileNotFoundError:
                pass


def local(name):
    """Whether machine name shares this machine's files (itself, or one without ssh, which lives beside the hub): copy directly."""
    M = machines()
    return name == M.whoami() or M.local(name)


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


@contextmanager
def take_lock(name, background=False):
    """Foreground transfers register while queued. Backups wait for a gap between them."""
    path = lock_path(name)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path + ".foreground", "a") as gate:
        if background:
            try:
                fcntl.flock(gate, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                log(f"backup waiting for task transfers to {name}")
                fcntl.flock(gate, fcntl.LOCK_EX)
        else:
            fcntl.flock(gate, fcntl.LOCK_SH)
        with core().flock(path, waiting=lambda: log(f"another tunnel transfer to {name} is running, waiting for it")):
            if background:
                fcntl.flock(gate, fcntl.LOCK_UN)
            yield


CONTROL_MARK = "@@TQ_TUNNEL "
STATUS_MARK = "@@TQ_TUNNEL_STATUS "
PROGRESS_MARK = "@@TQ_TUNNEL_PROGRESS "


def control_reply(text):
    rows = [line[len(CONTROL_MARK):] for line in text.splitlines() if line.startswith(CONTROL_MARK)]
    if len(rows) != 1 or "\ufffd" in rows[0]:
        raise RuntimeError("the remote helper did not return one valid control reply")
    try:
        return json.loads(rows[0])
    except ValueError:
        raise RuntimeError("the remote helper returned an invalid control reply") from None


def transfer_state(text):
    rows = [line[len(STATUS_MARK):] for line in text.splitlines() if line.startswith(STATUS_MARK)]
    progress = [line[len(PROGRESS_MARK):] for line in text.splitlines() if line.startswith(PROGRESS_MARK)]
    if len(rows) != 1 or rows[0] not in ("done", "run", "dead", "starting", "unknown"):
        raise RuntimeError("the remote transfer status was not confirmed")
    return rows[0], progress[-1] if progress else ""


REMOTE_IDENTITY = """import json, os, socket, sys
def boot():
 try:
  with open(BOOT_PATH) as f: return f.read().strip()
 except OSError: return None
def started(pid):
 try:
  with open('/proc/%d/stat' % pid) as f: return f.read().rpartition(') ')[2].split()[19]
 except (FileNotFoundError, ProcessLookupError): return None
"""


def remote_identity_source():
    import proto
    return f"BOOT_PATH = {proto.BOOT_ID!r}\n" + REMOTE_IDENTITY


def receipt_rows(rows, planned):
    """Never accept a duplicate, unknown or unverified acknowledgement."""
    if not isinstance(rows, list):
        raise RuntimeError("invalid file acknowledgement")
    expected = {row[0] for row in planned}
    received = {}
    for row in rows:
        if (not isinstance(row, list) or len(row) != 2 or not isinstance(row[0], str)
                or row[0] not in expected or row[0] in received or not isinstance(row[1], str)
                or row[1] != "=" and re.fullmatch(r"[0-9a-f]{32}", row[1]) is None):
            raise RuntimeError("invalid, unexpected or repeated file acknowledgement")
        received[row[0]] = row[1]
    return received


def status_cmd(wd):
    """Use the exact child process recorded by this work directory, not a path pattern."""
    status = remote_identity_source() + f"""
wd = sys.argv[1]
done = os.path.join(wd, 'done')
state = 'starting'
if os.path.exists(done): state = 'done'
else:
 try:
  with open(os.path.join(wd, 'launch.json')) as f: row = json.load(f)
  if not row.get('boot') or row['boot'] != boot() or row.get('host') != socket.gethostname():
   state = 'unknown'
  else:
   state = 'run' if row.get('start') and row['start'] == started(row['pid']) else 'dead'
 except FileNotFoundError: pass
 except (KeyError, TypeError, ValueError, IndexError, OSError): state = 'unknown'
 if os.path.exists(done): state = 'done'
print({STATUS_MARK!r} + state)
try:
 with open(os.path.join(wd, 'log'), 'rb') as f:
  f.seek(max(0, f.seek(0, os.SEEK_END) - 65536))
  at = [line for line in f.read().decode('utf-8', 'replace').splitlines() if line.startswith('at ')]
  if at: print({PROGRESS_MARK!r} + at[-1])
except OSError: pass
"""
    return f"python3 -c {shlex.quote(status)} {shlex.quote(wd)}"


def run_remote(name, mode, plan, serve, total):
    """Run a transfer under its own remote tmp directory, tracked by exact path and allocation identity."""
    import proto
    m = machines().machine(name)
    base = m["root"].rstrip("/") + "/" + proto.ROOT["tmp"] if m.get("root") else proto.path("tmp", "tunnel", expand=False)
    seed = secrets.token_hex(6)
    make = ("import json, os, sys\n"
            "base=os.path.realpath(sys.argv[1]); os.makedirs(base, exist_ok=True)\n"
            "wd=os.path.join(base, sys.argv[2]); os.mkdir(wd, 0o700); st=os.stat(wd)\n"
            f"print({CONTROL_MARK!r}+json.dumps([base,wd,st.st_dev,st.st_ino]))")
    picked = control_reply(ssh(name, f"python3 -c {shlex.quote(make)} {core().q(base)} {seed}"))
    if not isinstance(picked, list) or len(picked) != 4:
        raise RuntimeError("the remote work directory was not confirmed")
    parent, wd, dev, ino = picked
    if (not isinstance(parent, str) or not isinstance(wd, str) or not os.path.isabs(parent)
            or wd != os.path.join(parent, seed) or any(type(n) is not int for n in (dev, ino))):
        raise RuntimeError("the remote work directory did not match this transfer")
    path = lambda leaf: shlex.quote(os.path.join(wd, leaf))  # noqa: E731
    launched, finished = False, False
    try:
        script = "xfer.py"
        ssh(name, f"cat > {path(script)}", input=_SOURCE)
        ssh(name, f"cat > {path('plan.json')}", input=json.dumps(dict(plan, receipt_format=2)))
        record = remote_identity_source() + """
pid = int(sys.argv[1])
with open('launch.tmp', 'w') as f:
 json.dump(dict(pid=pid, host=socket.gethostname(), boot=boot(), start=started(pid)), f)
os.replace('launch.tmp','launch.json')
"""
        ssh(name, f"cat > {path('run.sh')}", input=(
            f"cd {shlex.quote(wd)} || exit 1\n"
            f"python3 -c {shlex.quote(record)} \"$$\" || exit 1\n"
            f"python3 {script} {shlex.quote(mode)} plan.json >> log 2>&1\ntouch done\n"))
        serve.ensure()
        round_start, t0 = serve.moved, time.monotonic()
        if plan.get("round"):
            transfer_event(proto.XFER_ROUND.format(round=plan["round"], moved=round_start))
        launched = True
        ssh(name, f"nohup bash {path('run.sh')} > /dev/null 2>&1 < /dev/null &")
        seen, where, wait = time.time(), "", 2
        while True:
            time.sleep(min(wait, POLL))
            wait *= 2
            try:
                state, progress = transfer_state(ssh(name, status_cmd(wd)))
                if state not in ("starting", "unknown"):
                    seen = time.time()
            except RuntimeError:
                state, progress = "", ""
            serve.ensure()
            serve.poll()
            if progress and progress != where:
                where = progress
                log(f"remote {where}")
            if state == "done":
                finished = True
                break
            if state == "dead":
                finished = True
                raise RuntimeError("the transfer process on the other side is gone without writing done: " +
                                   ssh(name, f"tail -5 -- {path('log')}", check=False))
            if time.time() - seen > STALL:
                raise RuntimeError(f"cannot reach {name} for {STALL // 60} minutes")
            if time.time() - serve.last > STALL:
                raise RuntimeError(f"no data through the tunnel for {STALL // 60} minutes")
            if wait >= POLL:
                transfer_event(round_progress(serve.moved, round_start, total, time.monotonic() - t0))
        read = ("import json, os, sys\n"
                "def read(name, prefix=''):\n"
                " try:\n"
                "  with open(os.path.join(sys.argv[1],name),encoding='utf-8') as f:\n"
                "   return [l.rstrip('\\n') for l in f if l.startswith(prefix)]\n"
                " except FileNotFoundError: return []\n"
                f"print({CONTROL_MARK!r}+json.dumps([read('results.v2.jsonl'), read('log', 'failed')]))")
        try:
            result = control_reply(ssh(name, f"python3 -c {shlex.quote(read)} {shlex.quote(wd)}"))
            if (not isinstance(result, list) or len(result) != 2
                    or any(not isinstance(values, list) or any(not isinstance(v, str) for v in values) for values in result)):
                return {}
            rows, failures = result
        except RuntimeError:
            return {}
        for line in failures:
            log(line)
        try:
            return receipt_rows([json.loads(line) for line in rows], plan.get("files") or [])
        except (ValueError, RuntimeError):
            return {}
    finally:
        if not launched or finished:
            cleanup = ("import os, shutil, stat, sys\n"
                       "wd,base,dev,ino=sys.argv[1:]\n"
                       "st=os.lstat(wd)\n"
                       "if (os.path.dirname(wd)==base and stat.S_ISDIR(st.st_mode) "
                       "and (st.st_dev,st.st_ino)==(int(dev),int(ino))): shutil.rmtree(wd)")
            ssh(name, f"python3 -c {shlex.quote(cleanup)} {shlex.quote(wd)} {shlex.quote(parent)} {dev} {ino}", check=False)


def home_path(p):
    """A path on the other side (~, absolute, or relative to home) → absolute path."""
    return os.path.join(os.path.expanduser("~"), os.path.expanduser(p))


def local_copy(src, dst, files, link=False, resolution=MTIME_RES):
    """Copy verified source bytes into an opened target parent, never through a parent alias."""
    transfer_names(files)
    bad = []
    for r, (size, mtime, *extra) in files.items():
        a = os.path.join(src, r)
        try:
            st = os.stat(a)
            if not stat.S_ISREG(st.st_mode) or (st.st_size, st.st_mtime_ns) != (size, mtime):
                raise IOError("changed since it was listed")
            with owned_parent(dst, r, create=True) as (fd, leaf):
                if matches_at(fd, leaf, size, mtime, resolution) and (link or file_at(fd, leaf).st_nlink == 1):
                    continue
                part = part_path(leaf, RUN + secrets.token_hex(4))
                try:
                    linked = False
                    if link and os.fstat(fd).st_dev == st.st_dev:
                        try:
                            os.link(os.path.realpath(a), part, follow_symlinks=False, dst_dir_fd=fd)
                            linked = True
                        except OSError:
                            pass
                    if linked:
                        got = file_at(fd, part)
                        if (got.st_dev, got.st_ino, got.st_size) != (st.st_dev, st.st_ino, size):
                            raise IOError("the hard link is not the source file")
                        place_at(fd, part, leaf)
                    else:
                        with open(a, "rb") as inp:
                            with os.fdopen(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                                   0o600, dir_fd=fd), "wb") as out:
                                shutil.copyfileobj(inp, out, 1 << 20)
                        expected = extra[1] if len(extra) > 1 else md5_of(a)
                        if file_at(fd, part).st_size != size or digest_at(fd, part) != expected:
                            raise IOError("the copy's size or MD5 differs from the source's")
                        place_at(fd, part, leaf, st.st_mode, mtime)
                finally:
                    clear_at(fd, part)
        except OSError as e:
            log(f"failed {r}: {e}")
            bad.append(r)
    return bad


def hard_link(a, b):
    try:
        os.link(a, b)
        return True
    except OSError:
        return False


def round_progress(moved, round_start, total, duration):
    import proto
    delta = moved - round_start
    return proto.XFER_MOVED.format(moved=delta / 1e9, total=total / 1e9, rate=delta / 1e6 / max(duration, 1e-6))


def transfer_summary(files, bad, moved, duration):
    import proto
    bad = set(bad)
    good = sum(v[0] for r, v in files.items() if r not in bad)
    return (proto.XFER_DONE + f"{len(files) - len(bad)} files match ({good / 1e9:.2f} GB), {len(bad)} missing or mismatched; "
            f"{moved / 1e9:.2f} GB sent, {duration / 60:.0f} min, average {moved / 1e6 / max(duration, 1e-6):.1f} MB/s"
            + proto.XFER_DONE_BYTES.format(moved=moved))


def upload_chunk(value):
    if type(value) is not int or value <= 0:
        raise RuntimeError("upload chunk size must be a positive integer")
    return value


def transfer(name, src, dst, files, *, sending, resolution, link=False, force_remote=False, background=False):
    """Both directions use the same machine lock, session and retry loop. Finish cleanup before releasing the lock."""
    import proto
    transfer_names(files)
    if not files:
        return []
    direction, root = ("to", dst) if sending else ("from", src)
    if not force_remote and local(name):
        with take_lock(name, background):
            log(f"local copy of {len(files)} files, {sum(v[0] for v in files.values()) / 1e9:.2f} GB {direction} {root}")
            return local_copy(src if sending else home_path(src), home_path(dst) if sending else dst, files, link=link, resolution=resolution)
    if not sending:
        upload_chunk(CHUNK)
    with take_lock(name, background):
        if not sending:
            needed = {}
            for r, v in files.items():
                try:
                    with owned_parent(dst, r) as (fd, leaf):
                        if matches_at(fd, leaf, *v, resolution):
                            continue
                except FileNotFoundError:
                    pass
                needed[r] = v
            files = needed
            if not files:
                return []
        total = sum(v[0] for v in files.values())
        serve = Session(files, src=src) if sending else Session(files, dst=dst)
        try:
            plan = dict(base=serve.open(), token=serve.token, root=root, npar=NPAR, resolution=resolution, chunk=CHUNK, background=background)
            transfer_event(proto.XFER_START.format(files=len(files), gb=total / 1e9, where=f"{direction} {name}:{root}"))
            t0 = time.monotonic()
            bad = rounds(name, serve, plan)
        finally:
            serve.close()
            if not sending:
                for r in files:
                    clear_owned_part(dst, r, serve.token)
    transfer_event(transfer_summary(files, bad, serve.moved, time.monotonic() - t0))
    return bad


def rounds(name, serve, plan):
    """Retry only incomplete files. A pull uses local receipts, a push checks the remote MD5 or skip acknowledgement."""
    files = serve.files
    mode, got = ("_fetch", serve.sent) if serve.src is not None else ("_send", serve.done)
    bad = list(files)
    for k in range(ROUNDS + 1):
        if k and plan.get("background") and serve.src:
            if any(not os.path.isfile(os.path.join(serve.src, r)) for r in bad):
                break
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
        if serve.src is None:
            bad = [r for r in bad if not got.get(r)]
        else:
            bad = [r for r in bad if not (res.get(r) == "=" or r in res and res[r] == (got.get(r) or md5_of(os.path.join(serve.src, r))))]
        if not bad or stop:
            break
    return bad


def copy_aliases(top, aliases, resolution):
    """Materialize verified aliases as independent copies within known target parents."""
    transfer_names(row[0] for row in aliases)
    for row in aliases:
        transfer_names([row[1]])
    bad = []
    for name, original, size, mtime in aliases:
        try:
            with owned_parent(top, original) as (src_fd, src_leaf):
                with owned_parent(top, name, create=True) as (dst_fd, dst_leaf):
                    part = part_path(dst_leaf, secrets.token_hex(16))
                    try:
                        source = os.open(src_leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=src_fd)
                        with os.fdopen(source, "rb") as inp:
                            st = os.fstat(inp.fileno())
                            if (not stat.S_ISREG(st.st_mode) or st.st_size != size
                                    or st.st_mtime_ns // resolution != mtime // resolution):
                                bad.append(name)
                                continue
                            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
                            with os.fdopen(os.open(part, flags, 0o600, dir_fd=dst_fd), "wb") as out:
                                shutil.copyfileobj(inp, out, 1 << 20)
                            if file_at(dst_fd, part).st_size != size or os.fstat(inp.fileno()).st_ctime_ns != st.st_ctime_ns:
                                bad.append(name)
                                continue
                            place_at(dst_fd, part, dst_leaf, st.st_mode, mtime)
                    finally:
                        clear_at(dst_fd, part)
        except OSError:
            bad.append(name)
    return bad


def push(name, src, dst, rels, link=True, backup=False, resolution=MTIME_RES, inputs=False, *, force_remote=False):
    """This machine's src/<rel> (a symlink is followed) → dst/<rel> on machine name (dst relative to its home, or absolute).
    A file there with the source's size and mtime is skipped without reading. Retry files that did not arrive or do not
    match a few times (ROUNDS); return the ones still bad. A missing receipt never deletes a destination file.
    link: on the same machine, hard links where possible. backup: a source file gone meanwhile is left out."""
    rels = tuple(rels)
    transfer_names(rels)
    files, sources, aliases = {}, {}, []
    # The caller already filtered writable workspace inputs; an existing file
    # with matching timestamps may still be a link to another task's input.
    if inputs and not link:
        resolution = None
    dedup = inputs and link and (force_remote or not local(name))
    for r in rels:
        try:
            st = os.stat(os.path.join(src, r))
        except FileNotFoundError:
            if backup:
                continue
            raise
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"{r}: the transfer source is not a regular file")
        files[r] = (st.st_size, st.st_mtime_ns, st.st_mode & MODE_BITS)
        if dedup:
            original = sources.setdefault((st.st_dev, st.st_ino, st.st_ctime_ns, st.st_size, st.st_mtime_ns), r)
            if original != r:
                aliases.append([r, original, st.st_size, st.st_mtime_ns])
                del files[r]
    bad = transfer(name, src, dst, files, sending=True, resolution=resolution, link=link, force_remote=force_remote)
    if aliases and not bad:
        log(f"reusing {len(aliases)} input aliases on {name}, {sum(a[2] for a in aliases) / 1e9:.2f} GB saved")
        bad = remote(name, copy_aliases, dst, aliases, resolution or 1, timeout=3600, force_remote=force_remote)
    return bad


def pull(name, src, dst, items, resolution=MTIME_RES):
    """src/<rel> on machine name → dst/<rel> here. items: [(rel, size, mtime_ns)] as listed there (a file no longer like that
    fails). A file here with that size and mtime is skipped; a received one gets that mtime. Retry files that did not
    arrive a few times (ROUNDS); return the ones still missing."""
    items = tuple(items)
    transfer_names(row[0] for row in items)
    files = {r: (int(n), int(m)) for r, n, m in items}
    os.makedirs(dst, exist_ok=True)
    return transfer(name, src, dst, files, sending=False, resolution=resolution)


def scan(top, rels=None, links=False, pending=None, limit=0, regular=False):
    """Stat an inventory, or one paged source inventory with ctime and mode. Also sent over SSH."""
    import os
    import stat

    page = pending is not None
    entries = {}

    def entry(rel, st=None, required=False):
        path = os.path.join(top, rel) if rel or rels is not None else top
        try:
            if regular and rel:
                ancestor = os.path.dirname(rel)
                while ancestor:
                    if os.path.islink(os.path.join(top, ancestor)):
                        return
                    ancestor = os.path.dirname(ancestor)
            st = st or os.stat(path, follow_symlinks=not (links or page or regular))
            if stat.S_ISREG(st.st_mode) and (not page or not rel.endswith(".tunnelpart")):
                row = [st.st_size, st.st_mtime_ns]
                entries[rel] = row + [st.st_ctime_ns, st.st_mode & 0o777] if page else row
            elif (links or page) and stat.S_ISLNK(st.st_mode):
                entries[rel] = os.readlink(path)
            elif page and stat.S_ISDIR(st.st_mode):
                if rels is not None:
                    raise RuntimeError(f"backup source became a directory: {rel}")
                pending.append(rel)
        except FileNotFoundError:
            if required:
                raise

    if rels is not None:
        checked = set()
        for rel in rels:
            if links and not page:  # A former backup link must not redirect writes.
                parent = os.path.dirname(rel)
                while parent not in checked:
                    if os.path.islink(os.path.join(top, parent) if parent else top):
                        raise RuntimeError(f"backup parent is a symlink: {top}/{parent}")
                    checked.add(parent)
                    parent = os.path.dirname(parent)
            entry(rel)
    elif page:
        while pending and len(entries) < limit:
            d = pending.pop()
            if d and os.path.islink(os.path.join(top, d)):
                raise RuntimeError(f"backup source directory changed: {d}")
            with os.scandir(os.path.join(top, d)) as it:
                for e in it:
                    try:
                        entry(os.path.join(d, e.name), e.stat(follow_symlinks=False))
                    except FileNotFoundError:
                        continue
    elif not os.path.isdir(top):
        entry("")
        return ("file" if entries else "none"), entries
    else:
        def failed(error):
            raise error

        for d, _, names in os.walk(top, onerror=failed):
            top_rel = os.path.relpath(d, top)
            for name in names:
                if not name.endswith(".tunnelpart"):
                    entry(name if top_rel == "." else os.path.join(top_rel, name), required=True)
    return (pending if page else "dir"), entries


def remote_source(fn):
    def source(f):
        f = inspect.unwrap(f)
        if getattr(f, "__module__", None) == __name__:
            return "".join(inspect.getblock(_SOURCE.splitlines(keepends=True)[f.__code__.co_firstlineno - 1:]))
        return inspect.getsource(f)
    plain = source(fn)
    if fn in (copy_aliases, put_links):
        prefix = ("import hashlib, os, secrets, shutil, stat\nfrom contextlib import contextmanager, suppress\n"
                  f"PART_SUFFIX = {PART_SUFFIX!r}\nMODE_BITS = {MODE_BITS!r}\n")
        helpers = (transfer_names, part_path, owned_parent, file_at, place_at, clear_at)
        plain = prefix + "\n".join(source(f) for f in helpers) + "\n" + plain
    return plain


def remote(name, fn, top, *args, timeout=300, force_remote=False):
    """Run the same operation locally, or send its source with JSON arguments over one ssh command."""
    if not force_remote and local(name):
        return fn(home_path(top), *args)
    code = remote_source(fn) + (f"import json, sys\nprint({CONTROL_MARK!r} + "
                                f"json.dumps({fn.__name__}(sys.argv[1], *json.load(sys.stdin))))\n")
    return control_reply(ssh(name, f"python3 -c {shlex.quote(code)} {core().q(top)}", input=json.dumps(args), timeout=timeout))


def listing(name, path, rels=None, *, force_remote=False, regular=False):
    """scan(path, rels) on machine name (path relative to its home, or absolute), with one ssh command → (kind, {rel: (size,
    mtime_ns)})."""
    if rels is not None:
        rels = list(rels)
        transfer_names(rels)
    kind, got = remote(name, scan, path or ".", rels, False, None, 0, regular, force_remote=force_remote)
    return kind, {r: tuple(v) for r, v in got.items()}


def check(name, here_dir, there, rels, *, force_remote=False):
    """The rels whose file at there/<rel> on machine name is missing or differs in size or mtime (to the whole second) from
    here_dir/<rel>."""
    _, mine = scan(here_dir, rels)
    _, theirs = listing(name, there, rels, force_remote=force_remote, regular=True)

    def key(v):
        return v and (v[0], v[1] // MTIME_RES)
    return [r for r in rels if r not in mine or key(theirs.get(r)) != key(mine[r])]


# ---------------- mirror: a tree copied to another machine, nothing deleted there ----------------
def put_links(top, links):
    """Replace only explicit link leaves within verified mirror destination parents."""
    transfer_names(links)
    bad = []
    for rel, target in links.items():
        try:
            with owned_parent(top, rel, create=True) as (fd, leaf):
                part = part_path(leaf, secrets.token_hex(16))
                try:
                    try:
                        is_directory = stat.S_ISDIR(file_at(fd, leaf).st_mode)
                    except FileNotFoundError:
                        is_directory = False
                    if is_directory:
                        bad.append(rel)
                        continue
                    os.symlink(target, part, dir_fd=fd)
                    os.replace(part, leaf, src_dir_fd=fd, dst_dir_fd=fd)
                finally:
                    clear_at(fd, part)
        except OSError:
            bad.append(rel)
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


def mirror(name, src, dst, moved=None, *, source=None, index=None, full=False):
    """Non-deleting tree backup. The store owns the index and relays remote sources a batch at a time.
    Lock each destination through acknowledgement. Interrupted writes force a destination check next time."""
    import proto

    index = os.fspath(index) if index else None
    src, dst = os.path.normpath(src), os.path.normpath(dst)
    if index and not source and core().inside(index, src):
        raise RuntimeError("backup index must be outside the source tree")
    with core().flock(index + ".lock") if index else nullcontext():
        identity = [source, src, name, dst]
        dirty, completed = None, set()
        old, checked, now = None, None, time.time()
        if index:
            try:
                with open(index) as f:
                    record = json.load(f)
                if isinstance(record, dict) and record.get("tree") == identity and isinstance(record.get("entries"), dict):
                    old, checked = record["entries"], record.get("checked")
            except (FileNotFoundError, ValueError):
                pass
            dirty = index + ".dirty"
            fresh = isinstance(checked, (int, float)) and 0 <= now - checked < proto.BACKUP_VERIFY_EVERY
            interrupted = os.path.exists(dirty)
            if interrupted and not full:
                try:
                    with open(dirty) as f:
                        since = float(f.readline())
                        if 0 <= now - since < proto.BACKUP_VERIFY_EVERY:
                            completed = set(f.read().splitlines())
                except ValueError:  # legacy empty marker or incomplete write
                    pass
            full = full or not fresh or interrupted
            if not completed:
                core().atomic_write(dirty, f"{now}\n", mode=0o600)
        else:
            full = True
        current = {} if index else None
        try:
            out = _mirror(name, src, dst, moved or {}, source, old, current, full, dirty, completed)
            if not index:
                del out["cached"]
                return out
            out["full"] = full
            if not out["bad"]:
                # Entries left in old were changed or removed since the previous scan.
                if full or old or len(current) != out["cached"]:
                    saved = dict(tree=identity, checked=now if full else checked, entries=current)
                    core().atomic_write(index, json.dumps(saved, separators=(",", ":")), mode=0o600)
                os.unlink(dirty)
            return out
        except (OSError, ValueError) as e:
            raise RuntimeError(f"backup of {src}: {e}") from e


def _mirror(name, src, dst, moved, source, old, current, full, dirty, completed):
    import proto
    out = dict(files=0, bytes=0, links=0, same=0, cached=0, bad=[])
    # A no-ssh agent may share the host without sharing the store's container mounts.
    agent = bool(machines().MACHINES.get(name, {}).get("agent") and name != machines().whoami())

    pending = [""]

    def read(rels=None):
        # Do not send the whole outstanding directory stack back on each remote page.
        n = proto.BACKUP_LIST
        if not source:
            return scan(src, rels, pending=pending, limit=n)[1]
        dirs = []
        if rels is None:
            dirs = pending[-n:]
            del pending[-n:]
        rest, page = remote(source, scan, src, rels, False, dirs, n, timeout=1800, force_remote=True)
        pending.extend(rest)
        return page

    batch, replacing = {}, set()
    size, throughput_limit, count = 0, proto.BACKUP_BATCH, proto.BACKUP_FILES
    staging = proto.path("tmp", "backup") if source else None
    if staging is not None:
        os.makedirs(staging, exist_ok=True)
    space_limit = shutil.disk_usage(staging).free if staging is not None else proto.BACKUP_BATCH

    def still_present():
        seen = read(list(batch))
        for r in list(batch):
            if r not in seen:
                log(f"backup source gone, keeping any existing copy: {r}")
                del batch[r]
                replacing.discard(r)
                if current is not None:
                    current.pop(r, None)
            elif seen[r] != batch[r]:
                raise RuntimeError(f"backup source changed during transfer: {r}")

    def send_one():
        nonlocal size, throughput_limit, count
        if not batch:
            return
        still_present()
        size = sum(v[0] for v in batch.values())
        if not batch:
            return
        started = time.monotonic()
        with tempfile.TemporaryDirectory(dir=staging) if source else nullcontext(src) as here:
            if source:
                files = {r: v[:2] for r, v in batch.items()}
                failed = transfer(source, src, here, files, sending=False, resolution=1, force_remote=True, background=True)
                still_present()
                for r in failed:
                    if r in batch:
                        raise RuntimeError(f"{source}: failed to stage {r}")
            files = {r: (v[0], v[1], v[3]) for r, v in batch.items()}
            # Remote sources already have a private staged snapshot. For mutable local replacements
            # also pin the digest before transfer so a concurrent rewrite cannot displace a good backup.
            for r in replacing:
                try:
                    files[r] += (md5_of(os.path.join(here, r)),)
                except FileNotFoundError:
                    files.pop(r)
            if len(files) != len(batch):
                still_present()
                if files.keys() != batch.keys():
                    raise RuntimeError("backup source changed during checksumming")
            failed = transfer(name, here, dst, files, sending=True, resolution=None, force_remote=agent, background=True)
            still_present()
            out["bad"] += [r for r in failed if r in batch]
        elapsed = max(time.monotonic() - started, 1)
        ratio = proto.BACKUP_SECONDS / elapsed
        effective = min(throughput_limit, space_limit)
        if size >= effective or elapsed >= proto.BACKUP_SECONDS or size >= effective // 2:
            throughput_limit = min(proto.BACKUP_BATCH, max(1, int(size * ratio)))
        if len(batch) >= count or elapsed >= proto.BACKUP_SECONDS:
            count = min(proto.BACKUP_FILES, max(1, int(len(batch) * ratio)))
        out["files"] += len(batch)
        out["bytes"] += sum(v[0] for v in batch.values())
        batch.clear()
        replacing.clear()
        size = 0

    def send():
        nonlocal batch, size, space_limit
        if staging is None:
            send_one()
            return
        remaining = batch
        while remaining:
            space_limit = shutil.disk_usage(staging).free
            batch, used = {}, 0
            for path, row in remaining.items():
                if used + row[0] > space_limit:
                    if not batch:
                        raise RuntimeError(f"not enough free space at {staging} to relay {path} ({row[0]} bytes)")
                    break
                batch[path] = row
                used += row[0]
            for path in batch:
                del remaining[path]
            send_one()
        batch, size = {}, 0
        space_limit = shutil.disk_usage(staging).free

    def compare(changed):
        nonlocal size
        # Only reuse acknowledged pages of a recent interrupted audit, with identical
        # source signatures, rewritten links and endpoints. Forced audits start empty.
        if full and dirty:
            page = json.dumps([source, src, name, dst, changed], sort_keys=True)
            digest = hashlib.sha256(page.encode()).hexdigest()
            if digest in completed:
                out["cached"] += len(changed)
                out["same"] += sum(not isinstance(v, str) for v in changed.values())
                return
        _, there = remote(name, scan, dst, list(changed), True, timeout=1800, force_remote=agent)
        links = {}
        for r, v in changed.items():
            had = there.get(r)
            if isinstance(v, str):
                if had != v:
                    links[r] = v
            elif ((old is None or old.get(r) == v) and isinstance(had, list)
                  and had[0] == v[0] and had[1] // MTIME_RES == v[1] // MTIME_RES):
                out["same"] += 1
            else:
                if size + v[0] > min(throughput_limit, space_limit) or len(batch) >= min(count, proto.BACKUP_LIST):
                    send()
                batch[r] = v
                if not source and had is not None:
                    replacing.add(r)
                size += v[0]
        if links:
            out["bad"] += remote(name, put_links, dst, links, timeout=1800, force_remote=agent)
            out["links"] += len(links)
        if full and dirty:
            send()
            if not out["bad"] and changed.keys() <= current.keys():
                with open(dirty, "a") as journal:
                    journal.write(digest + "\n")

    changed = {}
    while pending:
        for r, v in read().items():
            if not r or os.path.isabs(r) or ".." in r.split("/") or any(c in r for c in "\t\r\n"):
                raise RuntimeError(f"unsafe backup path: {r!r}")
            if isinstance(v, str):
                v = relink(v, r, dst, moved)
            if not full and v == old.get(r):
                current[r] = old.pop(r)
                out["cached"] += 1
                out["same"] += int(not isinstance(v, str))
                continue
            if current is not None:
                current[r] = v
            changed[r] = v
            if len(changed) == proto.BACKUP_LIST:
                compare(changed)
                changed.clear()
    if changed:
        compare(changed)
    send()
    return out


# ---------------- remote side ----------------

def retry(f, what, attempts=5):
    for i in range(attempts):
        try:
            return f()
        except FileNotFoundError:
            return None
        except Exception as e:
            err = e
            if i + 1 < attempts:
                time.sleep(RETRY * (i + 1))
    print(f"failed {what}: {getattr(err, 'stderr', '') or err}", flush=True)
    return None


def visit_bounded(items, visit, workers):
    """Retain at most two batches of work, processing fast completions ahead of slow files."""
    work = iter(items)
    with ThreadPoolExecutor(workers) as pool:
        pending = {pool.submit(visit, item) for item in islice(work, workers * 2)}
        while pending:
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            slots = len(done)
            while done:
                done.pop().result()
            pending.update(pool.submit(visit, item) for item in islice(work, slots))


def copy_batch(plan, copy_one):
    """A transfer round visits every requested file, reporting test-injected loss as an unacknowledged file."""
    drop = set((os.environ.get("TUNNEL_TEST_DROP") or "").split(",")) if not plan.get("round") else set()

    def one(item):
        if item[0] in drop:
            print(f"failed {item[0]}: test", flush=True)
        else:
            copy_one(item)

    visit_bounded(plan["files"], one, plan.get("npar", NPAR))
    print("complete", flush=True)


def remote_fetch(plan):
    """Download the plan's files. One already there with the same size and mtime is not read ("=" in results.tsv); any other is
    put in place only when its size and MD5 match what the server sent. New plans use JSON file receipts."""
    transfer_names(row[0] for row in plan["files"])
    root = home_path(plan["root"])
    lock = threading.Lock()
    structured = plan.get("receipt_format") == 2
    bad = os.environ.get("TUNNEL_TEST_BADMD5")

    def curl(rel, query, output=None):
        cfg = {"url": plan["base"] + "/" + urllib.parse.quote(rel) + "?" + query, "user-agent": UA["User-Agent"]}
        if plan.get("token"):
            cfg["header"] = f"{TOKEN_HEADER}: {plan['token']}"
        cfg = "".join(f'{k} = "{v.replace(chr(92), chr(92) * 2).replace(chr(34), chr(92) + chr(34))}"\n' for k, v in cfg.items())
        retries = [] if plan.get("background") else ["--retry", "5", "--retry-all-errors"]
        p = subprocess.run(["curl", "-sSf", *retries, "--speed-limit", "1024", "--speed-time", "180", "-K", "-"],
                           input=cfg, text=True, stdout=output if output is not None else subprocess.PIPE, stderr=subprocess.PIPE)
        if p.returncode == 22 and "410" in p.stderr:
            raise FileNotFoundError(rel)
        p.check_returncode()
        return p.stdout  # address and token stay out of the process list

    def one(item):
        rel, size, mtime, mode, *expected = item
        try:
            with owned_parent(root, rel, create=True) as (fd, leaf):
                if matches_at(fd, leaf, size, mtime, plan.get("resolution", MTIME_RES)):
                    digest = "="
                else:
                    part = part_path(leaf, RUN)

                    def get():
                        clear_at(fd, part)
                        part_fd = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                          0o600, dir_fd=fd)
                        with os.fdopen(part_fd, "wb") as stream:
                            curl(rel, "r=" + RUN, stream)
                        n = file_at(fd, part).st_size
                        if n != size:
                            raise IOError(f"received only {n} / {size} bytes")
                        return digest_at(fd, part), curl(rel, "md5=1").strip()

                    try:
                        got = retry(get, rel, 1 if plan.get("background") else 5)
                        if got is None:
                            return
                        digest, sent = got
                        if rel == bad:
                            digest = "0" * 32
                        if expected and digest != expected[0]:
                            print(f"failed {rel}: changed while copying", flush=True)
                            return
                        if digest != sent:
                            print(f"failed {rel}: MD5 {digest} is not that of the bytes sent ({sent})", flush=True)
                            return
                        place_at(fd, part, leaf, mode, mtime)
                    finally:
                        clear_at(fd, part)
        except OSError as e:
            print(f"failed {rel}: cannot write its target directory ({e})", flush=True)
            return
        with lock:
            out.write((json.dumps([rel, digest]) if structured else f"{rel}\t{digest}") + "\n")
            out.flush()

    with open("results.v2.jsonl" if structured else "results.tsv", "a", encoding="utf-8") as out:
        copy_batch(plan, one)


def remote_send(plan):
    transfer_names(row[0] for row in plan["files"])
    chunk = upload_chunk(plan.get("chunk"))
    root = home_path(plan["root"])
    base = urllib.parse.urlsplit(plan["base"])
    bad = os.environ.get("TUNNEL_TEST_BADMD5")
    local = threading.local()

    headers = {"User-Agent": UA["User-Agent"]}
    if plan.get("token"):
        headers[TOKEN_HEADER] = plan["token"]

    def req(method, path, f=None, off=0, n=0, h=None):
        def body():
            f.seek(off)
            count = 0
            for count, block in read_chunks(f.read, n):
                hh.update(block)
                yield block
            if count != n:
                raise IOError("file shrank")

        for i in range(5):
            try:
                c = getattr(local, "c", None)
                if c is None:
                    cls = http.client.HTTPSConnection if base.scheme == "https" else http.client.HTTPConnection
                    c = local.c = cls(base.netloc, timeout=300)
                hh = h.copy() if h else None
                c.request(method, base.path + "/" + path, body() if f else None, {**headers, "Content-Length": str(n)})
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

    copy_batch(plan, one)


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
    try:
        name = host if host in M.MACHINES else M.by_ssh(host)
    except ValueError as e:
        ap.error(str(e))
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
    _, have = (scan(dpath or ".", list(src), regular=True) if rs
               else listing(name, dpath, list(src), regular=True))
    todo = sorted(r for r, v in src.items() if not (tuple(have.get(r, ())) == tuple(v) or a.update and r in have and have[r][1] > v[1]))
    gb = sum(src[r][0] for r in todo) / 1e9
    if a.dry_run:
        for r in todo:
            print(r)
        print(f"would copy {len(todo)} files ({gb:.2f} GB), skip {len(src) - len(todo)}")
        return 0
    bad = []
    if todo:
        bad = pull(name, sroot, dpath, [(r, *src[r]) for r in todo], resolution=1) if rs else push(name, sroot, dpath, todo, resolution=1)
    failed = set(bad)
    done_gb = sum(src[r][0] for r in todo if r not in failed) / 1e9
    print(f"copied {len(todo) - len(bad)} files ({done_gb:.2f} GB), skipped {len(src) - len(todo)}, {len(bad)} missing or mismatched")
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
    archive = cmd in ("push", "check") and a[:1] == ["--archive"]
    if archive:
        a = a[1:]
    if cmd in ("push", "pull", "check") and len(a) == 4:
        M = machines()
        from proto import EXIT
        prog = f"{os.path.basename(sys.argv[0])} {cmd}"
        try:
            m = M.machine(a[0])
        except KeyError:
            print(f"{prog}: no {a[0]} in the machine table", file=sys.stderr)
            return EXIT["gone"]
        force_remote = archive and bool(m.get("agent"))
        if not m.get("ssh") and not m.get("root") and not force_remote:
            print(f"{prog}: {a[0]} has no ssh, cannot transfer", file=sys.stderr)
            return 2
        try:
            lines = [ln for ln in open(a[3]).read().splitlines() if ln]
        except OSError as e:
            print(f"{prog}: cannot read list {a[3]}: {e.strerror}", file=sys.stderr)
            return 2
        try:
            if cmd == "push":
                return 1 if push(a[0], a[1], a[2], lines, link=not archive, force_remote=force_remote) else 0
            if cmd == "pull":
                return 1 if pull(a[0], a[1], a[2], [ln.split("\t") for ln in lines]) else 0
            diff = check(a[0], a[1], a[2], lines, force_remote=force_remote)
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

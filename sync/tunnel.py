#!/usr/bin/env python3
"""Transfer large files between this machine (the store, or the hub when sending env bundles) and other machines over a
Cloudflare tunnel from here. The other side opens the connection and runs no service; this machine's address is its
`transfer` entry in the machine table. push: the other side downloads from the file server here; pull: it uploads in 90 MB
chunks (Cloudflare caps one request at 100 MB). A configured compute job handles remote file operations.
A file already at the target with the source's size and mtime is skipped without reading; any other file is written to
<name>.tunnelpart, checked by size and MD5, flushed, renamed into place and given the source's mtime. Transfers for one
machine share one server. Backups and foreground transfers each lock one direction per peer.

  taskq copy [-n] [-u] [--exclude PAT]... [--only PAT]... SRC DST   a file or a tree by relative path (taskq copy --help)
  tunnel.py push <machine> <source dir here> <target dir there> <list>   list: one path relative to the source dir
  tunnel.py pull <machine> <source dir there> <target dir here> <list>   list: one "relpath<TAB>bytes<TAB>mtime_ns" per line
  tunnel.py check <machine> <dir here> <dir there> <list>   print the listed files whose size or mtime differ there (exit 1)
mirror (store operation backup) copies a whole tree the same way, symlinks as symlinks, and deletes nothing at the target.
"""
import contextvars
import errno
import io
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
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from itertools import chain, islice
from collections import deque, namedtuple
from contextlib import ExitStack, closing, contextmanager, nullcontext, suppress

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # scheduler code root
# A running transfer must keep sending the same worker and helper code after an update.
with open(__file__, encoding="utf-8") as _source:
    _SOURCE = _source.read()
# Import scheduler modules only on demand: _fetch and _send run with just this file.
sys.path.insert(0, os.path.join(CORE, "queue"))
CHUNK = int(os.environ.get("TUNNEL_CHUNK", 90 * 2 ** 20))
STALL = int(os.environ.get("TUNNEL_STALL", 3600))
ROUNDS = 3  # retry missing or mismatched files within the same run (a few drop when there are many)
POLL = float(os.environ.get("TUNNEL_POLL", 60))
RETRY = float(os.environ.get("TUNNEL_RETRY", 10))
LOCK = os.environ.get("TUNNEL_LOCK")
IDLE = float(os.environ.get("TUNNEL_IDLE", 300))
ABORT = float(os.environ.get("TUNNEL_ABORT", 120))
EXITING = 3  # seconds our server that is exiting (idle) may still hold bind without answering; "other" only if it lasts
TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{16,}")
UA = {"User-Agent": "xfer/1"}
MTIME_RES = 10 ** 9  # proto.MTIME_RES: mtimes compared to the whole second
# file server protocol (this file runs on both sides; the other side gets it from the transfer process each run):
# The token travels in TOKEN_HEADER. File data and checksums share a framed body.
# GET / with CHALLENGE_HEADER: a nonce -> "ok <LEVEL> <proof>", proof = HMAC of the nonce with the key only this
# account can read (<server dir>/serve.key): a transfer process uses a server only when it proves it is ours, and restarts
# our server of an older version
SERVER_VERSION = 32  # 32: keep a newer target at install (copy -u), hub API 10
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


XFER_STREAM = None  # site_ops streams events to the Hub. Direct taskq copy uses only the readable log.
WRITTEN, SKIPPED, FAILED = "written", "skipped", "failed"
KEPT = "="


class Kept(Exception):
    """The installed copy turned newer than the source while this one was on its way."""


class Rule(namedtuple("Rule", "same update link", defaults=(MTIME_RES, False, False))):
    """When an existing target counts as this file: same size and mtime (to `same` ns; None: always write), newer (update),
    and whether it may be a hard link (link: also the target may be one)."""

    def keeps(self, row, had):
        if not isinstance(had, list):
            return False
        if self.update and had[1] > row[1]:
            return True
        return (self.same is not None and had[0] == row[0] and had[1] // self.same == row[1] // self.same
                and (self.link or len(had) < 3 or had[2] == 1))


COPY, LINK, REQUIRED = Rule(), Rule(link=True), Rule(same=None)


def transfer_event(**fields):
    if XFER_STREAM is not None:
        import proto
        with suppress(OSError):
            print(proto.XFER_MARK + json.dumps(fields, separators=(",", ":")), file=XFER_STREAM, flush=True)
    elif os.environ.get("TASKQ_XFER"):
        import jobs
        jobs.transfer_update(fields)


class Progress:
    """One continuous stream including retries. Only body bytes count, including on disk copies."""

    def __init__(self, channel, receiving, total):
        self.channel, self.receiving = channel, receiving
        self.stream_started, self.traffic = time.time(), 0
        self.number, self.total, self.confirmed = 0, total, 0
        self.over = False
        self.start = self.previous = time.monotonic()
        self.active_seconds = 0
        self.window = deque([(self.start, 0)])
        self.sample(0, "preparing")

    def sample(self, traffic, phase="copying", active_seconds=None):
        import proto
        if self.over:
            return
        self.over = phase in ("finished", "failed")
        now = time.monotonic()
        if traffic > self.traffic:
            self.active_seconds = active_seconds if active_seconds is not None else now - self.start
            self.traffic = traffic
        delta = now - self.previous
        if phase == "copying" and delta < proto.XFER_SAMPLE:
            return
        elapsed = self.active_seconds
        # A rate over the last ten seconds, idle time included: 0 only after ten seconds without a byte.
        if not self.window[-1][1]:
            self.window = deque([self.window[-1]])
        while len(self.window) > 1 and self.window[1][0] <= now - 10:
            self.window.popleft()
        then, previous = self.window[0]
        self.window.append((now, traffic))
        # On retry a fresh body is traffic but does not complete a second file.
        moved = self.confirmed if self.number else traffic
        if self.total is not None:
            moved = min(moved, self.total)
        speed = int((traffic - previous) / (now - then)) if traffic and now > then else None
        transfer_event(channel=self.channel, receiving=self.receiving, phase=phase, round=self.number, waiting=None,
                       last=time.time(), stream_started=self.stream_started, total=self.total, moved=moved, traffic=traffic, confirmed=self.confirmed,
                       speed=speed if phase == "copying" else None, active_seconds=elapsed,
                       average=int(traffic / elapsed) if elapsed else None)
        self.previous = now

    @contextmanager
    def watch(self, serve):
        """Read acknowledgements independently of the remote status poll."""
        import proto
        stop = threading.Event()

        def read():
            while not stop.wait(min(.1, proto.XFER_SAMPLE)):
                serve.poll()
                self.sample(serve.moved, active_seconds=getattr(serve, "active_seconds", None))

        reader = threading.Thread(target=read, daemon=True)
        reader.start()
        try:
            yield
        finally:
            stop.set()
            reader.join()
            serve.poll()
            self.sample(serve.moved, "verifying", getattr(serve, "active_seconds", None))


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


def peer(name, cmd, check=True, input=None, timeout=300, say=None):
    """Run on the transfer peer selected for this operation."""
    import transfer_job
    rc, out, err = transfer_job.run_on(name, cmd, timeout=timeout, input=input, say=say)
    if check and rc:
        raise RuntimeError(f"remote command on {name} failed (exit {rc}): {err.strip()[-300:]}")
    return out


def read_chunks(read, size):
    """Yield cumulative offset and bytes up to the requested length."""
    count = 0
    while count < size and (data := read(min(1 << 20, size - count))):
        count += len(data)
        yield count, data


PART_SUFFIX = ".tunnelpart"


def admit(names, rel):
    """One more name for a listing that already holds names: valid and not listed before, or ValueError."""
    transfer_names((rel,))
    if rel in names:
        raise ValueError("transfer inventory repeats a filename")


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
            try:
                next_fd = os.open(component, flags, dir_fd=fd)
            except FileNotFoundError:
                if not create:
                    raise
                with suppress(FileExistsError):
                    os.mkdir(component, dir_fd=fd)
                next_fd = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        if create:
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_SH)
        yield fd, nodes[-1]
    finally:
        os.close(fd)


def file_at(fd, leaf):
    return os.stat(leaf, dir_fd=fd, follow_symlinks=False)


def target_at(fd, leaf):
    """The installed regular file as [size, mtime, links], or None."""
    try:
        st = file_at(fd, leaf)
    except FileNotFoundError:
        return None
    return [st.st_size, st.st_mtime_ns, st.st_nlink] if stat.S_ISREG(st.st_mode) else None


def newer_at(fd, leaf, mtime):
    had = target_at(fd, leaf)
    return had is not None and had[1] > mtime


def target_row(root, rel):
    try:
        with owned_parent(root, rel) as (fd, leaf):
            return target_at(fd, leaf)
    except (FileNotFoundError, NotADirectoryError):
        return None


def digest_at(fd, leaf, sha=None):
    h = hashlib.md5()
    with os.fdopen(os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd), "rb") as f:
        for data in iter(lambda: f.read(1 << 20), b""):
            h.update(data)
            if sha is not None:
                sha.update(data)
    return h.hexdigest()


def verify_part(fd, part, leaf, size, digest, mode, mtime, evidence=None, newer=None):
    """Read the private part once for both checksums, then stamp the installed file."""
    st = file_at(fd, part)
    sha = hashlib.sha256() if evidence is not None else None
    if not stat.S_ISREG(st.st_mode) or st.st_size != size or digest_at(fd, part, sha) != digest:
        raise OSError("received size or MD5 differs from the source")
    stamp = place_at(fd, part, leaf, mode, mtime, checked=st if sha else None, newer=newer)
    if stamp:
        evidence.extend(stamp + [sha.hexdigest()])


def place_at(fd, staging, leaf, mode=None, mtime=None, *, checked=None, newer=None):
    """newer: an mtime; a regular target newer than it stays (Kept)."""
    staged = os.open(staging, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    try:
        if not stat.S_ISREG(os.fstat(staged).st_mode):
            raise OSError("staging entry is not a regular file")
        protected = False
        if checked is not None:
            # Only the Store requests local evidence. Remote workers run this file alone.
            import mounted
            protected = mounted.protect_version(staged, mounted.version(checked))
        if mode is not None:
            os.fchmod(staged, mode & MODE_BITS)
            os.utime(staged, ns=(mtime, mtime))
        os.fsync(staged)
        if newer is not None and newer_at(fd, leaf, newer):
            raise Kept(leaf)
        os.replace(staging, leaf, src_dir_fd=fd, dst_dir_fd=fd)
        if protected:
            return mounted.protected_version(staged)
    finally:
        os.close(staged)


def clear_at(fd, leaf):
    with suppress(FileNotFoundError):
        os.unlink(leaf, dir_fd=fd)


def clear_owned_part(root, rel, owner):
    with suppress(OSError), owned_parent(root, rel) as (fd, leaf):
        clear_at(fd, part_path(leaf, owner))


# ---------------- file server on this machine ----------------
# All transfers share one file server process on bind (_serve): the first transfer starts it, another starts it again if
# it died, and it exits after IDLE seconds without sessions (never while a hub run is up: that one alone starts it then).
# The client owns a locked .json descriptor, a SQLite manifest of outstanding files
# and an append-only .out receipt log. The server can restart without losing these.
# A challenge proves the listener belongs to this account before sharing a token.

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
        tmp = f"{p}.{secrets.token_hex(12)}.tmp"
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
        row = core().proc_stat(pid, strict=True)
        return bool(row and row[0] not in ("Z", "X"))
    except (OSError, ValueError):
        return True


# A bounded wire frame amortizes HTTP overhead. Each member is still checked,
# committed and acknowledged independently. A large download streams by itself.
OUTSTANDING = 4096
FRAME = 4 << 20
MEMBERS = 128
HEADER = 1 << 20


def exact(inp, n):
    data = inp.read(n)
    if len(data) != n:
        raise IOError("truncated transfer")
    return data


def source_file(src, rel):
    """A named workspace input can live outside a common directory tree."""
    return src[rel] if isinstance(src, dict) else os.path.join(src, rel)


def source_matches(st, row):
    return (stat.S_ISREG(st.st_mode) and (st.st_size, st.st_mtime_ns) == tuple(row[:2])
            and (len(row) < 4 or st.st_ctime_ns == row[3]))


def receive_file(root, rel, size, mtime, mode, inp, owner, *, corrupt=False, evidence=None, update=False):
    """Consume one frame member even when its destination is unwritable. → MD5, or KEPT where update keeps a newer target."""
    part = part_path(os.path.basename(rel), owner)
    left = size + 16
    newer = mtime if update else None
    try:
        with owned_parent(root, rel, create=True) as (fd, leaf):
            if update and newer_at(fd, leaf, mtime):
                raise Kept(leaf)
            staging = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
            try:
                with os.fdopen(staging, "wb") as out:
                    fcntl.flock(out, fcntl.LOCK_SH)
                    for _, data in read_chunks(inp.read, size):
                        left -= len(data)
                        out.write(data)
                digest = exact(inp, 16)
                left -= 16
                if left or corrupt:
                    raise IOError("MD5 is not that of the bytes sent")
                verify_part(fd, part, leaf, size, digest.hex(), mode, mtime, evidence, newer)
                return digest.hex()
            finally:
                clear_at(fd, part)
    except (OSError, Kept) as e:
        for _, data in read_chunks(inp.read, left):
            pass
        if isinstance(e, Kept):
            return KEPT
        raise


def work_db(path):
    import sqlite3
    return sqlite3.connect("file:" + urllib.parse.quote(path) + "?mode=rw", uri=True, timeout=30)


class Served:
    """One session inside the server process."""

    def __init__(self, path, d):
        self.path = path
        self.db = path[:-5] + ".db"
        self.owner = os.path.basename(path)[:-len(".json")]
        self.part_locks = tuple(threading.Lock() for _ in range(64))
        self.src, self.dst, self.chunk = d.get("src"), d.get("dst"), d.get("chunk", CHUNK)
        self.out = path[:-len(".json")] + ".out"
        self.lock = threading.Lock()
        self.pending, self.flushed = 0, time.time()
        self.body_start = self.body_end = None

        self.verify_results, self.update = d.get("verify_results", False), d.get("update", False)
        self.committed, self.parts = {}, set()
        if self.dst:
            if os.path.exists(self.db):
                with closing(work_db(self.db)) as db:
                    self.parts.update(r for r, in db.execute("SELECT rel FROM work WHERE rel IS NOT NULL"))
            with open(self.out) as events:
                for line in events:
                    kind, rel, value = json.loads(line)
                    if kind == "D":
                        self.committed[rel] = value

    def lookup(self, names):
        with closing(work_db(self.db)) as db:
            rows = db.execute("SELECT rel,meta FROM work WHERE rel IN (" + ",".join("?" for _ in names) + ")", names)
            files = {r: json.loads(meta) for r, meta in rows}
        if len(files) != len(names):
            raise KeyError("unlisted file")
        return files

    def active(self):
        """The client holds this lock even across file server restarts."""
        try:
            with open(self.path) as f:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except FileNotFoundError:
            return False
        except OSError:
            return True  # held, or we cannot prove the owner has exited
        return False

    def part_lock(self, rel):
        return self.part_locks[hash(rel) % len(self.part_locks)]

    def clear_parts(self):
        if self.dst:
            for rel in self.parts.copy():
                lock = self.part_lock(rel)
                if lock.acquire(blocking=False):
                    try:
                        clear_owned_part(self.dst, rel, self.owner)
                    finally:
                        lock.release()

    def emit(self, *ev):
        try:
            fd = os.open(self.out, os.O_WRONLY | os.O_APPEND)
        except FileNotFoundError:
            return  # a late response must never recreate a closed session
        try:
            data = (json.dumps(ev) + "\n").encode()
            if os.write(fd, data) != len(data):
                raise OSError("short transfer receipt")
        finally:
            os.close(fd)

    def commit(self, rel, receipt, evidence):
        # H is local evidence. A remote acknowledgement can only emit an A event.
        if evidence:
            self.emit("H", rel, evidence)
        self.emit("D", rel, receipt)
        self.committed[rel] = receipt

    def begin_body(self):
        # All concurrent requests share one clock. Start before the first
        # body read/write, after allocation, discovery and worker startup.
        with self.lock:
            if self.body_start is None:
                self.body_start = time.monotonic()

    def touch(self, n, flush=False):
        import proto
        with self.lock:
            if n:
                self.body_end = time.monotonic()
            self.pending += n
            if self.pending and (flush or time.time() - self.flushed >= proto.XFER_SAMPLE):
                self.emit("T", self.body_start, self.body_end)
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
                if s and s.active():
                    n += 1
                    continue
                if s:
                    for ext in (".json", ".out", ".db", ".db-journal"):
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
            return reg.get(self.headers.get(TOKEN_HEADER) or ""), urllib.parse.unquote(p.path[1:]), urllib.parse.parse_qs(p.query, keep_blank_values=True)

        def routed(self, method):
            """A request for the agents' mailboxes or the web side, told by its path, is answered there (True). One carrying a
            session token is a transfer's whatever its path: a session's files may be named anything."""
            if TOKEN_HEADER in self.headers:
                return False
            if box and method in ("GET", "POST") and self.path.startswith("/agent/"):
                try:
                    box.handle(self, method)
                except FileNotFoundError:  # a transfer mailbox closed during a long poll
                    self.reply(403)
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
                    return
                n = self.headers.get(CHALLENGE_HEADER) or ""
                return self.reply(200, f"ok {2 * SERVER_VERSION + int(web is not None)} {proof(key, n)}".encode() if NONCE_RE.fullmatch(n) else b"ok")
            S, rel, q = self.session()
            if S is None or rel:
                return self.reply(404)
            if "after" not in q:
                return self.reply(200, b"ok")
            if not re.fullmatch("[0-9]{1,18}", q["after"][0]):
                return self.reply(400)
            after = int(q["after"][0])
            with closing(work_db(S.db)) as db:
                for _ in range(10):
                    if not os.path.exists(S.path):
                        return self.reply(410)
                    rows = db.execute("SELECT id,rel,meta FROM work WHERE id>? ORDER BY id LIMIT 512", (after,)).fetchall()
                    if rows:
                        return self.reply(200, json.dumps([[i, r, json.loads(m)] for i, r, m in rows]).encode())
                    time.sleep(.1)
            self.reply(200, b"[]")

        def frames(self, S, q):
            """Requests can only address the owner's manifest, never arbitrary paths."""
            n = int(self.headers.get("Content-Length", -1))
            if not 0 < n <= HEADER + FRAME:
                raise ValueError
            head = self.rfile.readline(min(n, HEADER))
            if not head.endswith(b"\n"):
                raise ValueError
            items = json.loads(head)
            if not isinstance(items, list) or not 0 < len(items) <= MEMBERS:
                raise ValueError
            if "ack" in q and n == len(head):
                if any(not isinstance(row, list) or len(row) != 3 or type(row[0]) is not int or not isinstance(row[1], str)
                       or not isinstance(row[2], str) or not re.fullmatch(r"[0-9a-f]{32}|=|-", row[2]) for row in items):
                    raise ValueError
                S.emit("A", items, time.time())
                return self.reply(200)
            if S.src and "read" in q and n == len(head):
                transfer_names(items)
                files = S.lookup(items)
                self.send_response(200)
                self.send_header("Content-Length", str(sum(files[r][0] + 16 for r in items)))
                self.send_header("Cache-Control", NO_CACHE)
                self.send_header("Content-Type", "application/octet-stream")
                self.end_headers()
                for rel in items:
                    row = files[rel]
                    h = hashlib.md5()
                    try:
                        with open(source_file(S.src, rel), "rb") as f:
                            if not source_matches(os.fstat(f.fileno()), row):
                                raise IOError("source changed")
                            if row[0]:
                                S.begin_body()
                            for _, data in read_chunks(f.read, row[0]):
                                h.update(data)
                                self.wfile.write(data)
                                S.touch(len(data))
                            if f.tell() != row[0] or not source_matches(os.fstat(f.fileno()), row):
                                raise IOError("source changed")
                    except OSError:
                        self.close_connection = True
                        return
                    S.emit("S", rel, h.hexdigest())
                    self.wfile.write(h.digest())
                S.touch(0, flush=True)
                return
            if not S.dst or "write" not in q:
                raise ValueError
            transfer_names(r for r, mode in items)
            files = S.lookup([r for r, mode in items])
            if n != len(head) + sum(files[r][0] + 16 for r, mode in items) or n - len(head) > min(FRAME, S.chunk):
                raise ValueError
            if any(row[0] for row in files.values()):
                S.begin_body()
            payload = io.BytesIO(exact(self.rfile, n - len(head)))
            for r, mode in items:
                size, mtime = files[r][:2]
                with S.part_lock(r):
                    if not os.path.exists(S.path):
                        return self.reply(410)
                    if r in S.committed:
                        payload.seek(size + 16, 1)
                        continue
                    try:
                        evidence = [] if S.verify_results else None
                        digest = receive_file(S.dst, r, size, mtime, int(mode), payload, S.owner, evidence=evidence,
                                              update=S.update)
                    except OSError:
                        continue
                    S.touch(size)
                    S.commit(r, KEPT if digest == KEPT else [digest, mode], evidence)
            S.touch(0, flush=True)
            self.reply(200)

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
            try:
                if S is not None and method == "POST" and not rel:
                    return self.frames(S, q)
                if S is None or S.dst is None:
                    raise KeyError
                self.row = S.lookup([rel])[rel]
            except (KeyError, TypeError, ValueError):
                self.close_connection = True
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
            size, mtime = self.row[:2]
            if method == "POST":
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                try:
                    digest, mode = q["md5"][0], int(q["mode"][0]) & MODE_BITS
                    if int(q["mtime"][0]) != mtime:
                        return self.reply(409)
                except (KeyError, ValueError):
                    return self.reply(400)
                receipt = [digest, mode]
                if rel in S.committed:
                    # Lost POST reply. Check the destination again, without publishing twice.
                    ok = S.committed[rel] == KEPT or (S.committed[rel] == receipt and (target_at(directory, leaf) or [])[:2] == [size, mtime]
                                                      and stat.S_IMODE(file_at(directory, leaf).st_mode) == mode
                                                      and digest_at(directory, leaf) == digest)
                    return self.reply(200 if ok else 409)
                evidence = [] if S.verify_results else None
                try:
                    verify_part(directory, part, leaf, size, digest, mode, mtime, evidence, mtime if S.update else None)
                except Kept:
                    clear_at(directory, part)
                    S.commit(rel, KEPT, None)
                    S.parts.discard(rel)
                    return self.reply(200)
                except OSError:
                    clear_at(directory, part)
                    raise
                S.commit(rel, receipt, evidence)
                S.parts.discard(rel)
                return self.reply(200)
            if rel in S.committed:
                self.close_connection = True
                return self.reply(409)
            n = int(self.headers.get("Content-Length", -1))
            off = int((q.get("off") or ["-1"])[0])
            if n < 0 or (size > 0 and n == 0) or off < 0 or off + n > size or n > S.chunk:
                return self.reply(400)
            S.parts.add(rel)
            fd = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=directory)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH)
                got = 0
                if n:
                    S.begin_body()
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
    # Short read leases are checked synchronously and released on close.
    signal.signal(signal.SIGIO, signal.SIG_IGN)
    box = agent_box.Box(d)
    gate = None
    if os.path.isfile(os.path.join(HERE, "web.py")):
        import web
        gate = web.Gateway(d, log=log)
    else:
        log("executor bundle: no hub API or web console")
    reg = Registry(d)
    key = server_key(d)
    host, port = bind.rsplit(":", 1)
    # The launcher can already queue connections during Python startup.
    fd = os.environ.pop("TASKQ_LISTENER_FD", None)
    srv = http.server.ThreadingHTTPServer((host, int(port)), handler(reg, key, box, gate), bind_and_activate=fd is None)
    if fd is not None:
        srv.socket.close()
        srv.socket = socket.socket(fileno=int(fd))
        srv.socket.set_inheritable(False)
        srv.server_address = srv.socket.getsockname()
        srv.server_name, srv.server_port = srv.server_address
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
        resident = box.prune()
        if n or (gate and gate.wanted()) or resident or hub_run():  # the web side, like an agent, may be called at any time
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
    import cfg
    if os.environ.get("TASKQ_DRY"):
        return False
    pid = hub_run()
    if pid is not None:
        return pid == os.getpid()
    # A store with its own TASKQ_STATE still shares the account's server.
    try:
        with open(cfg.account_lock_path()) as f:
            fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except FileNotFoundError:
        pass
    except OSError:
        return False
    return True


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
    # Process exit and port release need not coincide. Reserve the port here
    # and pass the listener to the child, including on a cold start. A racing
    # launcher is accepted only after the same authenticated readiness check.
    host, port = bind.rsplit(":", 1)
    deadline = time.monotonic() + 10
    child = None
    while time.monotonic() < deadline:
        if child is None or child.poll() is not None:
            try:
                listener = socket.create_server((host, int(port)), backlog=128)
            except OSError as e:
                if e.errno != errno.EADDRINUSE:
                    raise
            else:
                with listener, open(os.path.join(d, "serve.log"), "a") as lf:
                    fd = listener.fileno()
                    child = subprocess.Popen([sys.executable, os.path.abspath(__file__), "_serve", bind, d],
                                             cwd=d, stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT,
                                             pass_fds=(fd,), env=dict(os.environ, TASKQ_LISTENER_FD=str(fd)),
                                             start_new_session=True)
        if probe(bind, d, key) == "ours":
            return True
        time.sleep(.05 if child is None else .2)
    raise RuntimeError(f"file server on {bind} did not become ready, see {d}/serve.log")


class Session:
    """One transfer's session on the shared file server (transfer-process side)."""

    def __init__(self, files, src=None, dst=None, verified=None, update=False):
        self.verified = verified
        self.token = secrets.token_urlsafe(24)
        transfer_names(files)
        self.src, self.dst = src, dst
        self.sent, self.done, self.moved, self.last, self.off = {}, {}, 0, time.time(), 0
        self.active_seconds, self.timed_until = 0, 0
        self.url, self.bind = url(), bind()
        if not url_ok(self.url):
            raise RuntimeError(f"the file server address {self.url} is not https (session tokens and files cross the network; plain http only to this machine)")
        self.dir = srv_dir()
        self.key = server_key(self.dir)
        self.base = os.path.join(self.dir, self.token)
        tmp = os.path.join(self.dir, f".{self.token}.tmp")
        self.owner = os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w")
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX)
            import sqlite3
            with closing(sqlite3.connect(self.base + ".db")) as db, db:
                db.execute("CREATE TABLE work(id INTEGER PRIMARY KEY, rel TEXT UNIQUE, meta TEXT)")
                db.executemany("INSERT INTO work(rel,meta) VALUES(?,?)", ((r, json.dumps(row)) for r, row in files.items()))
            self.acks, self.end = deque(), threading.Event()
            json.dump(dict(src=src if isinstance(src, dict) else src and os.path.abspath(src),
                           dst=dst and os.path.abspath(dst), chunk=CHUNK, verify_results=verified is not None,
                           update=update), self.owner)
            self.owner.flush()
            os.close(os.open(self.base + ".out", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
            os.replace(tmp, self.base + ".json")
        except BaseException:
            self.close()
            os.unlink(tmp)
            raise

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
                    if k == "T":
                        # Receipts span overlapping requests. Count their union.
                        self.active_seconds += max(0, c - max(self.timed_until, a))
                        self.timed_until = max(self.timed_until, c)
                    elif k == "M":
                        self.moved, self.last = self.moved + a, max(self.last, c)
                    elif k == "A":
                        self.last = c
                        self.acks.extend(a)
                    elif k == "S":
                        self.sent[a] = c
                    elif k == "H" and self.verified is not None:
                        self.verified[a] = c
                    elif k == "D":
                        self.done[a] = c
                    self.off += len(line)
        except FileNotFoundError:
            return

    def close(self):
        """Remove every session file, each tried even when another fails, and close the owner; raise the first failure."""
        error = None
        try:
            for ext in (".json", ".out", ".db", ".db-journal"):
                try:
                    os.unlink(self.base + ext)
                except FileNotFoundError:
                    pass
                except OSError as e:
                    error = error or e
        finally:
            self.owner.close()
        if error:
            raise error


def local(name):
    """Direct filesystem access is independent of how commands reach the target."""
    return machines().shares_files(name)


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


def lock_path(name=None, *, sending=True, background=False):
    """Keep the original push paths. Put pulls in a separate namespace before the peer name."""
    base = os.path.expanduser(LOCK) if LOCK is not None else account_state("tunnel_push.lock")
    if not sending:
        base += "-pull"
    if background:
        base += "-backup"
        # A relay locks two names at once. Distinct names must never map to one file.
        return base if name is None else f"{base}.{urllib.parse.quote(name, safe='')}"
    return base if name is None else f"{base}.{re.sub(r'[^A-Za-z0-9_.-]', '_', name)}"


@contextmanager
def take_lock(name, background=False, *, sending=True):
    """Only transfers of the same kind and direction queue behind each other."""
    kind = "backup" if background else "tunnel transfer"
    with queue_lock(lock_path(name, sending=sending, background=background), name, sending,
                    f"another {kind} {'to' if sending else 'from'} {name} is running, waiting for it"):
        yield


def queue_lock(path, name, sending, message=None):
    """Take the flock at path; while it is held elsewhere, the channel shows a transfer wait."""
    waited = []

    def waiting():
        waited.append(True)
        transfer_event(channel=name, receiving=not sending, phase="waiting", waiting="transfer", last=time.time())
        if message:
            log(message)

    f = core().flock(path, waiting=waiting)
    if waited:
        transfer_event(channel=name, waited="transfer", last=time.time())
    return f


CONTROL_MARK = "@@TQ_TUNNEL "
STATUS_MARK = "@@TQ_TUNNEL_STATUS "
PROGRESS_MARK = "@@TQ_TUNNEL_PROGRESS "


def control_reply(text):
    try:
        return core().json_frame(text, CONTROL_MARK)
    except ValueError:
        raise RuntimeError("the remote helper returned an invalid control reply") from None


def transfer_state(text):
    rows = [line[len(STATUS_MARK):] for line in text.splitlines() if line.startswith(STATUS_MARK)]
    progress = [line[len(PROGRESS_MARK):] for line in text.splitlines() if line.startswith(PROGRESS_MARK)]
    if len(rows) != 1 or rows[0] not in ("done", "failed", "run", "dead", "starting", "unknown"):
        raise RuntimeError("the remote transfer status was not confirmed")
    return rows[0], progress[-1] if progress else ""


REMOTE_IDENTITY = """import json, os, socket, sys
def boot():
 try:
  with open(BOOT_PATH) as f: return f.read().strip()
 except OSError: return None
def started(pid):
 try:
  with open('/proc/%d/stat' % pid) as f: fields = f.read().rpartition(') ')[2].split()
  return None if fields[0] == 'Z' else fields[19]
 except (FileNotFoundError, ProcessLookupError): return None
"""


def remote_identity_source():
    import proto
    return f"BOOT_PATH = {proto.BOOT_ID!r}\n" + REMOTE_IDENTITY


def status_cmd(wd):
    """A peer on another login node can observe completion, but cannot inspect the worker PID."""
    status = remote_identity_source() + f"""
os.chdir(sys.argv[1])
state = 'starting'
try:
 with open('launch.json') as f: row = json.load(f)
 if not row.get('boot') or row['boot'] != boot() or row.get('host') != socket.gethostname() or not row.get('start'):
  state = 'unknown'
 else:
  state = 'run' if row['start'] == started(row['pid']) else 'dead'
except FileNotFoundError: pass
except (KeyError, TypeError, ValueError, IndexError, OSError, AttributeError): state = 'unknown'
try:
 with open('done.json') as f: ok = json.load(f)['ok']
 state = 'done' if ok is True else 'failed' if ok is False else 'unknown'
except FileNotFoundError: pass
print({STATUS_MARK!r} + state)
try:
 with open('log', 'rb') as f:
  f.seek(max(0, f.seek(0, os.SEEK_END) - 65536))
  at = [line for line in f.read().decode('utf-8', 'replace').splitlines() if line.startswith('at ')]
  if at: print({PROGRESS_MARK!r} + at[-1])
except OSError: pass
"""
    return f"python3 -c {shlex.quote(status)} {shlex.quote(wd)}"


def launch_remote(name, base, mode, plan):
    """One command stages and starts a detached Python worker. Never replay an uncertain start."""
    seed = secrets.token_hex(16)
    worker = remote_identity_source() + """
def publish(name, **data):
 with open(name + '.tmp', 'w') as f: json.dump(data, f)
 os.replace(name + '.tmp', name + '.json')
ok = False
try:
 pid = os.getpid()
 publish('launch', pid=pid, host=socket.gethostname(), boot=boot(), start=started(pid))
 import runpy
 ok = runpy.run_path('xfer.py')['main'](sys.argv[1:]) == 0
except Exception:
 import traceback
 traceback.print_exc()
finally:
 sys.stdout.flush()
 sys.stderr.flush()
 publish('done', ok=ok)
sys.exit(0 if ok else 1)
"""
    launch = f"""import json, os, shutil, subprocess, sys
base = os.path.realpath(sys.argv[1])
wd = os.path.join(base, sys.argv[2])
if len(sys.argv) > 3:
 source, plan, worker = json.load(sys.stdin)
 os.makedirs(base, exist_ok=True)
 os.mkdir(wd, 0o700)
 st = os.lstat(wd)
 allocation = [base, wd, st.st_dev, st.st_ino]
 child = None
 try:
  with open(wd + '/xfer.py', 'w', encoding='utf-8') as f: f.write(source)
  with open(wd + '/plan.json', 'w') as f: json.dump(plan, f)
  with open(wd + '/allocation.json', 'w') as f: json.dump(allocation, f)
  with open(wd + '/log', 'w') as log:
   child = subprocess.Popen([sys.executable, '-c', worker, sys.argv[3], 'plan.json'], cwd=wd,
                            start_new_session=True, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
 except Exception:
  if child is None and os.path.samestat(st, os.lstat(wd)): shutil.rmtree(wd)
  raise
else:
 with open(wd + '/allocation.json') as f: allocation = json.load(f)
print({CONTROL_MARK!r} + json.dumps(allocation))
"""
    def allocation(reply):
        picked = control_reply(reply)
        if not isinstance(picked, list) or len(picked) != 4:
            raise RuntimeError("the remote work directory was not confirmed")
        parent, wd, dev, ino = picked
        if (not isinstance(parent, str) or not os.path.isabs(parent)
                or wd != os.path.join(parent, seed) or any(type(n) is not int for n in (dev, ino))):
            raise RuntimeError("the remote work directory did not match this transfer")
        return wd, dev, ino

    cmd = f"python3 -c {shlex.quote(launch)} {core().q(base)} {seed}"
    try:
        return allocation(peer(name, f"{cmd} {shlex.quote(mode)}", input=json.dumps([_SOURCE, plan, worker])))
    except RuntimeError as error:
        try:
            return allocation(peer(name, cmd))
        except RuntimeError:
            raise error from None


def run_remote(name, mode, plan, serve):
    """Track the remote process to a confirmed terminal state before reclaiming its work directory."""
    import proto
    m = machines().machine(name)
    base = m["root"].rstrip("/") + "/" + proto.ROOT["tmp"] if m.get("root") else proto.path("tmp", "tunnel", expand=False)
    serve.ensure()
    with serve.progress.watch(serve):
        wd, dev, ino = launch_remote(name, base, mode, plan)
        status = status_cmd(wd)
        seen, where, wait = time.time(), "", 2
        while True:
            if serve.end.wait(min(wait, POLL)):
                time.sleep(min(.2, POLL))
            wait = min(2 * wait, POLL)
            try:
                state, progress = transfer_state(peer(name, status))
                if state not in ("starting", "unknown"):
                    seen = time.time()
            except RuntimeError:
                state, progress = "", ""
            if progress and progress != where:
                where = progress
                log(f"remote {where}")
            if state in ("done", "dead", "failed"):
                break
            if getattr(serve, "aborted", None) and time.monotonic() > serve.aborted:
                raise RuntimeError(f"{name} still runs a transfer this side abandoned")
            serve.ensure()
            if time.time() - seen > STALL:
                raise RuntimeError(f"cannot reach {name} for {STALL // 60} minutes")
            if time.time() - serve.last > STALL and not getattr(serve, "idle", False):
                raise RuntimeError(f"no data through the tunnel for {STALL // 60} minutes")
    try:
        if state != "done":
            detail = peer(name, f"tail -n 5 -- {shlex.quote(os.path.join(wd, 'log'))}", check=False)
            raise RuntimeError(f"remote transfer process {state}: {detail}")
        serve.ensure()
        serve.poll()
        detail = peer(name, f"tail -n 20 -- {shlex.quote(os.path.join(wd, 'log'))}", check=False)
        for line in detail.splitlines():
            if line.startswith("failed "):
                log(line)
    finally:
        cleanup = """import os, shutil, stat, sys
base, wd, dev, ino = sys.argv[1:]
st = os.lstat(wd)
if (os.path.dirname(wd) == os.path.realpath(base) and stat.S_ISDIR(st.st_mode)
    and (st.st_dev, st.st_ino) == (int(dev), int(ino))):
 shutil.rmtree(wd)
"""
        peer(name, f"python3 -c {shlex.quote(cleanup)} {core().q(base)} {shlex.quote(wd)} {dev} {ino}", check=False)


def home_path(p):
    """A path on the other side (~, absolute, or relative to home) → absolute path."""
    return os.path.join(os.path.expanduser("~"), os.path.expanduser(p))


def copy_body(inp, out, progress):
    digest = hashlib.md5()
    if progress:
        progress.start = time.monotonic() - progress.active_seconds
    while data := inp.read(1 << 20):
        digest.update(data)
        n = out.write(data)
        if progress:
            progress.sample(progress.traffic + n)
    return digest.hexdigest()


def local_copy(src, dst, files, rule=COPY, progress=None, verified=None):
    """Copy verified source bytes into an opened target parent, never through a parent alias. → {rel: outcome}"""
    transfer_names(files)
    outcomes = {}
    for r, row in files.items():
        size, mtime = row[:2]
        a = source_file(src, r)
        newer = mtime if rule.update else None
        try:
            st = os.stat(a)
            if not source_matches(st, row):
                raise IOError("changed since it was listed")
            with owned_parent(dst, r, create=True) as (fd, leaf):
                if rule.keeps(row, target_at(fd, leaf)):
                    outcomes[r] = SKIPPED
                    continue
                part = part_path(leaf, RUN + secrets.token_hex(4))
                owned = False
                try:
                    linked = False
                    if rule.link and os.fstat(fd).st_dev == st.st_dev:
                        try:
                            os.link(os.path.realpath(a), part, follow_symlinks=False, dst_dir_fd=fd)
                            linked = owned = True
                        except OSError:
                            pass
                    if linked:
                        got = file_at(fd, part)
                        if (got.st_dev, got.st_ino, got.st_size) != (st.st_dev, st.st_ino, size):
                            raise IOError("the hard link is not the source file")
                        place_at(fd, part, leaf, newer=newer)
                    else:
                        with open(a, "rb") as inp:
                            with os.fdopen(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                                   0o600, dir_fd=fd), "wb") as out:
                                owned = True
                                fcntl.flock(out, fcntl.LOCK_SH)
                                expected = copy_body(inp, out, progress)
                            for current in (os.fstat(inp.fileno()), os.stat(a)):
                                if not os.path.samestat(st, current) or st.st_ctime_ns != current.st_ctime_ns:
                                    raise IOError("changed during copy")
                        evidence = [] if verified is not None else None
                        verify_part(fd, part, leaf, size, expected, st.st_mode, mtime, evidence, newer)
                        if evidence:
                            verified[r] = evidence
                    outcomes[r] = WRITTEN
                except Kept:
                    outcomes[r] = SKIPPED
                finally:
                    if owned:
                        clear_at(fd, part)
        except OSError as e:
            log(f"failed {r}: {e}")
            outcomes[r] = FAILED
    return outcomes


def transfer_summary(matched, matched_bytes, failed, moved, duration):
    return (f"done: {matched} files match ({matched_bytes / 1e9:.2f} GB), {failed} missing or mismatched; "
            f"{moved / 1e9:.2f} GB sent, {duration / 60:.0f} min, average {moved / 1e6 / max(duration, 1e-6):.1f} MB/s"
            f" (bytes sent: {moved})")


def upload_chunk(value):
    if type(value) is not int or value <= 0:
        raise RuntimeError("upload chunk size must be a positive integer")
    return value


def pipeline(discover, check, consume, *, idle=None):
    """Pass one file at a time. A slow peer can spill work to disk without stalling discovery."""
    import sqlite3
    stop = threading.Event()

    class Cancelled(Exception):
        pass

    class Channel:
        def __init__(self):
            self.cv = threading.Condition()
            self.done = False
            # Private temporary database. No durability needed here: only the
            # inventory of acknowledged files survives an interrupted run.
            self.db = stack.enter_context(closing(sqlite3.connect("", check_same_thread=False)))
            self.db.execute("PRAGMA journal_mode=OFF")
            self.db.execute("CREATE TABLE pending(id INTEGER PRIMARY KEY, item TEXT)")

        def put(self, row):
            if stop.is_set():
                raise Cancelled
            data = json.dumps(row)
            with self.cv:
                self.db.execute("INSERT INTO pending(item) VALUES(?)", (data,))
                self.cv.notify()

        def run(self, produce, *args):
            try:
                produce(*args)
            except Cancelled:
                pass
            finally:
                with self.cv:
                    self.done = True
                    self.cv.notify()

        def read(self, worker, tick=None):
            last = time.monotonic()
            while not stop.is_set():
                with self.cv:
                    # Drain what's ready without waiting for a batch to fill.
                    rows = self.db.execute("SELECT id,item FROM pending ORDER BY id LIMIT ?", (MEMBERS,)).fetchall()
                    if rows:
                        self.db.execute("DELETE FROM pending WHERE id<=?", (rows[-1][0],))
                    elif self.done:
                        break
                    else:
                        self.cv.wait(.05)
                for row in rows or (None,):
                    if stop.is_set():
                        return
                    if row:
                        yield json.loads(row[1])
                    if tick and time.monotonic() - last >= .05:
                        tick()
                        last = time.monotonic()
            if not stop.is_set():
                worker.result()

    with ExitStack() as stack:
        scanned = Channel()
        ready = Channel() if check else scanned
        pool = stack.enter_context(ThreadPoolExecutor(2))
        try:
            source = pool.submit(contextvars.copy_context().run, scanned.run, discover, scanned.put, stop)
            worker = source
            if check:
                worker = pool.submit(contextvars.copy_context().run, ready.run, check, scanned.read(source), stop, ready.put)
            for item in ready.read(worker, idle):
                consume(*item)
        finally:
            stop.set()


Result = namedtuple("Result", "written bytes skipped failed todo")


def transfer(name, src, dst, items, *, sending, rule=COPY, versions=None, compare=None, verified=None, report="check",
             dry_run=False):
    """One leg between this machine and name. items: {rel: row or None (stat the source)} or such (rel, row) pairs, all
    checked before anything is written, or a function that emits
    (rel, row) as it discovers them. Targets are checked by rule (or compare: True keeps it) under the transfer lock, and
    again where a newer one must stay. report: the inventory events (check, scan for a listing, None). → Result; dry_run:
    nothing copied, todo = {rel: size} that would be."""
    if not callable(items):
        listed = {}
        for r, row in items.items() if isinstance(items, dict) else items:
            admit(listed, r)
            listed[r] = row
        items = listed
    if not items:
        return Result(0, 0, 0, [], {})
    if not sending and not dry_run:
        os.makedirs(dst, exist_ok=True)
    here = local(name)
    if not here and not sending:
        upload_chunk(CHUNK)
    counts = dict(scanned=0, checked=0, reused=0, found=0, batch=time.time())
    kept = dict(files=0, bytes=0)
    todo = {}
    checking = compare is not None or rule.same is not None or rule.update
    state = dict(reported=0, listed=False)

    def event(force=False):
        now = time.monotonic()
        if report and (force or now - state["reported"] >= 1):
            state["reported"] = now
            if report == "scan":
                transfer_event(channel=name, phase="scanning", op="scan", receiving=True, last=time.time(), **counts)
            else:
                transfer_event(channel=name, phase="checking", op="check", last=time.time(),
                               check_total=counts["scanned"] if state["listed"] else None, **counts)

    def discover(emit, stop):
        seen = set()

        def found(item):
            if callable(items):
                admit(seen, item[0])
                seen.add(item[0])
            counts["scanned"] += 1
            emit(item)
        if callable(items):
            items(found)
            return
        for r, row in items.items():
            if row is None:
                path = source_file(src, r)
                st = os.stat(path)
                if not stat.S_ISREG(st.st_mode):
                    raise ValueError(f"{r}: the transfer source is not a regular file")
                row = (st.st_size, st.st_mtime_ns, st.st_mode & MODE_BITS)
                if versions and r in versions:
                    if st.st_ctime_ns != versions[r]:
                        raise RuntimeError(f"read-only source changed during staging: {path}")
                    row += (st.st_ctime_ns,)
            found((r, row))

    def check(rows, stop, emit):
        if compare:
            for r, row in rows:
                counts["checked"] += 1
                emit((r, row[:2], bool(compare(r, row))))
        elif sending and not here:
            for r, row, had in compare_files(name, dst, rows, stop, False):
                counts["checked"] += 1
                emit((r, row, rule.keeps(row, had)))
        else:
            root = home_path(dst) if sending else dst
            for r, row in rows:
                counts["checked"] += 1
                emit((r, row, rule.keeps(row, target_row(root, r))))

    def consume(r, row, same=False):
        if not checking:
            counts["checked"] += 1
        if same:
            kept["files"] += 1
            kept["bytes"] += row[0]
        else:
            counts["found"] += row[0]
            if dry_run:
                todo[r] = row[0]
            else:
                if not stream.started and not here:
                    log(f"tunnel transfer of {'selected' if callable(items) else len(items)} files "
                        f"{'to' if sending else 'from'} {name}:{dst if sending else src}")
                stream.put(r, row)
        event()

    def idle():
        stream.drain()
        event()

    import transfer_job
    with ExitStack() as stack:
        stack.enter_context(transfer_job.scope(name, sending=sending))
        if not dry_run:
            stack.enter_context(take_lock(name, sending=sending))
        stream = stack.enter_context(Stream(name, src, dst, sending, rule=rule, verified=verified, shared=here))
        pipeline(discover, check if checking else None, consume, idle=idle)
        state["listed"] = True
        event(force=True)
        stream.listed()
        stream.close()
    if dry_run:
        return Result(0, sum(todo.values()), kept["files"], [], todo)
    if not stream.traffic and not stream.failed:
        body = "none" if not stream.written else "empty" if not stream.bytes else "shared" if here else None
        if body:
            transfer_event(channel=name, body=body, last=time.time())
    skipped = kept["files"] + stream.skipped
    if stream.started or skipped:
        log(transfer_summary(stream.written + skipped, stream.bytes + kept["bytes"], len(stream.failed), stream.traffic,
                             stream.active_seconds or 0))
    return Result(stream.written, stream.bytes, skipped, stream.failed, {})


def push(name, src, dst, rels, *, link=True, versions=None):
    """Push named regular files, following source aliases. link=False: a writable copy, always written."""
    return transfer(name, src, dst, [(r, None) for r in rels], sending=True, rule=LINK if link else REQUIRED,
                    versions=versions).failed


def pull(name, src, dst, items, *, have=None, verified=None):
    """Pull listed (rel, size, mtime) files, skipping those already here with that size and mtime; or a function that emits
    (rel, row) as it finds them, each written unless have(rel, row) says this side already has it. → the files that failed"""
    if callable(items):
        return transfer(name, src, dst, items, sending=False, rule=REQUIRED, compare=have, verified=verified,
                        report="scan" if have else None).failed
    return transfer(name, src, dst, [(r, (int(n), int(m))) for r, n, m in items], sending=False, verified=verified).failed


def transient(path):
    """A name is only a hint. Exclude an actual locked transfer, including in the standalone scanner."""
    import fcntl
    import os
    import re
    import stat
    parent, name = os.path.split(path)
    if name.startswith(".fetch-") and os.path.basename(parent) == ".taskq":
        st = os.lstat(path)
        return stat.S_ISDIR(st.st_mode) and bool(re.fullmatch(rf"\.fetch-{st.st_dev}-{st.st_ino}-[0-9a-f]{{64}}", name))
    if not name.startswith(".tq-") or not re.fullmatch(r"\.tq-[0-9a-f]{40}\.tunnelpart", name):
        return False
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        if stat.S_ISREG(os.fstat(fd).st_mode):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False


def walk_files(top):
    """Visit each directory once, without sorting, following links or restarting a directory cursor."""
    import os
    import stat

    def walk(directory):
        with os.scandir(os.path.join(top, directory)) as entries:
            for item in entries:
                if transient(item.path):
                    continue
                rel = os.path.join(directory, item.name)
                try:
                    st = item.stat(follow_symlinks=False)
                    if stat.S_ISREG(st.st_mode):
                        yield rel, [st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_mode & 0o777]
                    elif stat.S_ISLNK(st.st_mode):
                        yield rel, os.readlink(item.path)
                    elif stat.S_ISDIR(st.st_mode):
                        if os.path.islink(item.path):
                            raise RuntimeError(f"backup source directory changed: {rel}")
                        yield from walk(rel)
                except FileNotFoundError:
                    continue
    yield from walk("")


def examine(top, rel, previous):
    """Return the target leaf without ever accepting a link in a mirror parent."""
    import os
    import stat
    parent = os.path.dirname(rel)
    if previous != parent:
        d = parent
        while True:
            if os.path.islink(os.path.join(top, d) if d else top):
                raise RuntimeError(f"backup parent is a symlink: {top}/{d}")
            if not d:
                break
            d = os.path.dirname(d)
    path = os.path.join(top, rel)
    try:
        st = os.lstat(path)
        if stat.S_ISREG(st.st_mode):
            return [st.st_size, st.st_mtime_ns]
        if stat.S_ISLNK(st.st_mode):
            return os.readlink(path)
    except FileNotFoundError:
        pass


def inventory_peer(top, checking):
    import json
    import os
    import sys
    import threading
    from concurrent.futures import ThreadPoolExecutor

    write = threading.Lock()
    def reply(i, value):
        with write:
            print("@@FILE " + json.dumps([i, value]), flush=True)

    if not checking:
        total = 0
        for rel, row in walk_files(top):
            reply(rel, row)
            total += 1
        reply(None, total)
        return

    read = threading.Lock()

    def worker():
        previous = None
        while True:
            with read:
                line = sys.stdin.buffer.readline()
            if not line:
                return
            i, rel = json.loads(line)
            reply(i, examine(top, rel, previous))
            previous = os.path.dirname(rel)

    with ThreadPoolExecutor(8) as pool:
        futures = [pool.submit(worker) for _ in range(8)]
        for future in futures:
            future.result()
    reply(None, None)


def peer_files(name, top, stop, rows=None):
    """One duplex command for the tree. Match out-of-order answers to individual requests."""
    import proto
    import transfer_job
    checking = rows is not None
    code = remote_source(examine if checking else walk_files) + "\n" + remote_source(inventory_peer)
    code += f"\nimport sys\ninventory_peer(sys.argv[1], {checking})"
    cmd = f"python3 -c {shlex.quote(code)} {core().q(top)}"
    pending = {}
    slots = threading.Semaphore(OUTSTANDING)
    done = threading.Event()

    def feed():
        with proc.stdin:
            if checking:
                for i, row in enumerate(rows):
                    while not slots.acquire(timeout=.1):
                        if done.is_set() or stop.is_set():
                            return
                    pending[i] = row
                    proc.stdin.write((json.dumps([i, row[0]]) + "\n").encode())
                    proc.stdin.flush()

    def watch():
        deadline = time.monotonic() + proto.MOVE_TIMEOUT
        while not done.wait(.2):
            if stop.is_set() or time.monotonic() >= deadline:
                proc.terminate()
                return

    with transfer_job.scope(name, sending=checking), tempfile.TemporaryFile() as err:
        argv = transfer_job.argv_on(name, cmd, proto.MOVE_TIMEOUT)
        with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err) as proc, ThreadPoolExecutor(2) as pool:
            sender = pool.submit(feed)
            pool.submit(watch)
            try:
                complete, received = False, 0
                for line in proc.stdout:
                    if not line.startswith(b"@@FILE "):
                        continue
                    key, value = json.loads(line[7:])
                    if complete:
                        raise RuntimeError(f"{name}: inventory data after end")
                    if key is None:
                        if not checking and received != value:
                            raise RuntimeError(f"{name}: incomplete source listing")
                        complete = True
                        continue
                    received += 1
                    if checking:
                        if key not in pending:
                            raise RuntimeError(f"{name}: unexpected file receipt")
                        row = pending.pop(key)
                        slots.release()
                        yield (*row, value)
                    else:
                        yield key, value
                if proc.wait():
                    err.seek(max(0, err.tell() - 500))
                    raise RuntimeError(f"{name}: inventory failed: {err.read().decode(errors='replace')}")
                done.set()
                sender.result()
                if pending or not complete:
                    raise RuntimeError(f"{name}: incomplete inventory ({len(pending)} missing receipts, end={complete})")
            finally:
                done.set()
                if proc.poll() is None:
                    proc.terminate()


def scan(top, rels=None, links=False, regular=False):
    """Stat a specified file list or tree for listing and comparison commands."""
    import os
    import stat
    entries = {}

    def entry(rel, required=False):
        if rels is None and transient(os.path.join(top, rel)):
            return
        path = os.path.join(top, rel) if rel or rels is not None else top
        try:
            if regular and rel:
                ancestor = os.path.dirname(rel)
                while ancestor:
                    if os.path.islink(os.path.join(top, ancestor)):
                        return
                    ancestor = os.path.dirname(ancestor)
            st = os.stat(path, follow_symlinks=not (links or regular))
            if stat.S_ISREG(st.st_mode):
                entries[rel] = [st.st_size, st.st_mtime_ns]
            elif links and stat.S_ISLNK(st.st_mode):
                entries[rel] = os.readlink(path)
        except FileNotFoundError:
            if required:
                raise

    if rels is not None:
        for rel in rels:
            entry(rel)
    elif not os.path.isdir(top):
        entry("")
        return ("file" if entries else "none"), entries
    else:
        def failed(error):
            raise error

        for d, dirs, names in os.walk(top, onerror=failed):
            dirs[:] = [n for n in dirs if not transient(os.path.join(d, n))]
            top_rel = os.path.relpath(d, top)
            for name in names:
                entry(name if top_rel == "." else os.path.join(top_rel, name), required=True)
    return "dir", entries


def remote_source(fn):
    def source(f):
        f = inspect.unwrap(f)
        if getattr(f, "__module__", None) == __name__:
            return "".join(inspect.getblock(_SOURCE.splitlines(keepends=True)[f.__code__.co_firstlineno - 1:]))
        return inspect.getsource(f)
    plain = source(fn)
    if fn in (walk_files, scan):
        plain = source(transient) + "\n" + plain
    if fn is put_links:
        prefix = ("import hashlib, os, secrets, stat\nfrom contextlib import contextmanager, suppress\n"
                  f"PART_SUFFIX = {PART_SUFFIX!r}\n")
        helpers = (transfer_names, part_path, owned_parent, file_at, clear_at)
        plain = prefix + "\n".join(source(f) for f in helpers) + "\n" + plain
    return plain


def pack(value):
    """Inventory paths share long prefixes. Compress before crossing the command channel."""
    import base64
    import json
    import zlib
    return base64.b64encode(zlib.compress(json.dumps(value, separators=(",", ":")).encode(), 1)).decode()


def unpack(payload):
    import base64
    import json
    import zlib
    try:
        return json.loads(zlib.decompress(base64.b64decode(payload, validate=True)))
    except (ValueError, TypeError, zlib.error) as exc:
        raise RuntimeError("invalid inventory payload") from exc


def remote(name, fn, top, *args, timeout=300, force_remote=False):
    """Use the same inventory operations locally and on remote peers."""
    if not force_remote and local(name):
        return fn(home_path(top), *args)
    code = "\n".join(map(remote_source, (fn, pack, unpack))) + (
        f"import json, sys\nprint({CONTROL_MARK!r} + "
        f"json.dumps(pack({fn.__name__}(sys.argv[1], *unpack(sys.stdin.read())))))\n")
    import transfer_job
    with transfer_job.scope(name):
        try:
            text = peer(name, f"python3 -c {shlex.quote(code)} {core().q(top)}", input=pack(args), timeout=timeout)
            return unpack(control_reply(text))
        except RuntimeError as e:
            raise RuntimeError(f"{fn.__name__} on {name}: {e}") from e


def listing(name, path, rels=None, *, regular=False):
    """scan(path, rels) on machine name (path relative to its home, or absolute), with one remote command → (kind, {rel: (size,
    mtime_ns)})."""
    if rels is not None:
        rels = list(rels)
        transfer_names(rels)
    kind, got = remote(name, scan, path or ".", rels, False, regular)
    return kind, {r: tuple(v) for r, v in got.items()}


def check(name, here_dir, there, rels):
    """The rels whose file at there/<rel> on machine name is missing or differs in size or mtime (to the whole second) from
    here_dir/<rel>."""
    _, mine = scan(here_dir, rels)
    _, theirs = listing(name, there, rels, regular=True)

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
                    is_directory = stat.S_ISDIR(file_at(fd, leaf).st_mode)
                except FileNotFoundError:
                    is_directory = False
                if is_directory:
                    bad.append(rel)
                    continue
                os.symlink(target, part, dir_fd=fd)
                try:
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


class Stream:
    """One leg's files in flight, owned here: put() hands each over (a copy on a shared filesystem, else a growing manifest
    with one worker on the peer) and settles it exactly once, after any retry: a missing or mismatched file goes again, and
    in a background send (a backup's live tree) a file whose source changed goes again with its new signature (a source gone
    keeps the target: skipped). It counts what it settled (written, bytes, skipped, failed) and calls done(rel, row, outcome)
    when given. close() waits for all, abort() (and an exception inside `with`) revokes the session and stops the worker."""
    def __init__(self, name, src, dst, sending, done=None, rule=COPY, *, background=False, verified=None, shared=False):
        self.name, self.src, self.dst, self.sending = name, src, dst, sending
        self.done, self.rule, self.background, self.verified, self.shared = done, rule, background, verified, shared
        self.pending, self.used, self.serial, self.queued = {}, 0, 0, 0
        self.written = self.bytes = self.skipped = 0
        self.failed = []
        self.serve = self.progress = None
        self.ended = self.draining = False

    def __enter__(self):
        return self

    @property
    def started(self):
        return self.progress is not None

    @property
    def traffic(self):
        return self.serve.moved if self.serve else self.progress.traffic if self.progress else 0

    @property
    def active_seconds(self):
        return getattr(self.serve, "active_seconds", None) if self.serve else self.progress.active_seconds if self.progress else 0

    def listed(self):
        """Everything is put: the stream's total is the bytes put, or on a shared disk (copied as they are put) the bytes copied."""
        if self.progress:
            self.progress.total = self.progress.confirmed if self.shared else self.queued

    def start(self):
        if self.shared:
            self.progress = Progress(self.name, not self.sending, None)
            return
        s = self.serve = Session({}, src=self.src if self.sending else None, dst=None if self.sending else self.dst,
                                 verified=self.verified, update=self.rule.update)
        s.aborted = None
        self.progress = s.progress = Progress(self.name, not self.sending, None)
        try:
            # Small task inputs on shared filesystems spend most of their time
            # waiting for each durable rename. Spread them across more writers.
            foreground_push = self.sending and not self.background
            workers = int(os.environ.get("TUNNEL_NPAR", 16 if foreground_push else 8))
            plan = dict(base=s.open(), token=s.token, root=self.dst if self.sending else self.src,
                        npar=workers, members=16 if foreground_push else MEMBERS,
                        chunk=CHUNK, background=self.background, update=self.rule.update)
            if self.background:
                log(f"continuous tunnel transfer {'to' if self.sending else 'from'} {self.name}:{plan['root']}")
            self.db = work_db(s.base + ".db")
            # This is a live session, discarded when the owner exits. Make every
            # file visible immediately without a disk barrier for its metadata.
            self.db.execute("PRAGMA journal_mode=MEMORY")
            self.db.execute("PRAGMA synchronous=OFF")
            self.worker = Future()
            run = contextvars.copy_context().run

            def work():
                try:
                    self.worker.set_result(run(run_remote, self.name, "_fetch" if self.sending else "_send", plan, s))
                except BaseException as e:
                    self.worker.set_exception(e)
            threading.Thread(target=work, daemon=True).start()
        except BaseException:
            s.close()
            self.serve = None
            raise

    def put(self, rel, row, retries=0):
        if self.ended:
            raise RuntimeError(f"transfer {'to' if self.sending else 'from'} {self.name} already ended")
        if not self.progress:
            self.start()
        if not retries:
            self.queued += row[0]
        if self.shared:
            src, dst = (self.src, home_path(self.dst)) if self.sending else (home_path(self.src), self.dst)
            before = self.progress.traffic
            outcome = local_copy(src, dst, {rel: row}, self.rule, self.progress, self.verified)[rel]
            self.finish(rel, row, retries, outcome, self.progress.traffic - before)
            return
        while not self.draining and len(self.pending) >= OUTSTANDING:
            self.drain(True)
        if not self.pending:
            self.serve.last, self.serve.idle = time.time(), False
        self.serial += 1
        with self.db:
            self.db.execute("INSERT INTO work VALUES(?,?,?)", (self.serial, rel, json.dumps(row)))
        self.pending[rel] = row, retries, self.serial
        self.used += row[0]

    def finish(self, rel, row, retries, outcome, body=None):
        """Settle one attempt, or put it again; body: the bytes this attempt copied, when not every written byte was (a
        shared disk links some). → True when it goes again over the network."""
        again = None
        if self.sending and self.background:
            current = self.source_row(rel)
            if current is None:
                log(f"backup source gone, keeping any existing copy: {rel}")
                outcome = SKIPPED
            elif current != tuple(row):
                if retries >= ROUNDS:
                    raise RuntimeError(f"backup source changed during transfer: {rel}")
                log(f"backup source changed, retry {retries + 1}/{ROUNDS}: {rel}")
                self.queued += current[0] - row[0]
                if self.progress.total is not None and not self.shared:
                    self.progress.total = self.queued
                again = current
        if again is None and outcome == FAILED and not self.shared and retries < ROUNDS and (
                not self.sending or self.background or os.path.isfile(source_file(self.src, rel))):
            again = row
        if again is not None:
            self.progress.number = max(self.progress.number, retries + 1)
            self.put(rel, again, retries + 1)
            return again is row
        if outcome == WRITTEN:
            self.written += 1
            self.bytes += row[0]
            self.progress.confirmed += row[0] if body is None else body
        elif outcome == SKIPPED:
            self.skipped += 1
        else:
            self.failed.append(rel)
        if self.done:
            self.done(rel, row, outcome)
        return False

    def source_row(self, rel):
        """The live source as a row (size, mtime, mode, ctime), never through a parent alias; None when it is gone. A source
        that is no longer a regular file, or no longer reached through plain directories, raises: its new content is not sent."""
        try:
            with owned_parent(self.src, rel) as (fd, leaf):
                st = file_at(fd, leaf)
        except FileNotFoundError:
            return None
        except OSError as e:
            raise RuntimeError(f"backup source changed during transfer: {rel} ({e.strerror})") from e
        if not stat.S_ISREG(st.st_mode):
            raise RuntimeError(f"backup source changed during transfer: {rel} is no longer a regular file")
        return st.st_size, st.st_mtime_ns, st.st_mode & 0o777, st.st_ctime_ns

    def outcome(self, rel, digest):
        """Only the side that installs proves the file: the peer's receipt when sending, this side's when receiving."""
        s = self.serve
        if self.sending:
            receipt = s.sent.pop(rel, None)
            if receipt is not None and digest == receipt:
                return WRITTEN
            proof = digest
        else:
            proof = s.done.pop(rel, None)
            if isinstance(proof, list):
                return WRITTEN
        return SKIPPED if proof == KEPT and self.rule.update else FAILED

    def drain(self, wait=False):
        """Settle every acknowledged file; wait: until at least one is."""
        s = self.serve
        if not s:
            return
        while self.pending and not s.acks and wait:
            if self.worker.done():
                self.worker.result()
                raise RuntimeError(f"{self.name} stopped before confirming all files")
            time.sleep(.05)
        released, settled = [], []
        while s.acks:
            i, r, digest = s.acks.popleft()
            if r not in self.pending or self.pending[r][2] != i:
                continue
            row, retries, _ = self.pending.pop(r)
            self.used -= row[0]
            released.append((i,))
            outcome = self.outcome(r, digest)
            if outcome != WRITTEN and not self.sending:
                clear_owned_part(self.dst, r, s.token)
            settled.append((r, row, retries, outcome))
        if released:
            with self.db:
                self.db.executemany("DELETE FROM work WHERE id=?", released)
        self.draining = True
        try:
            again = sum(self.finish(*item) for item in settled)
        finally:
            self.draining = False
        if again:
            log(f"retry {again} missing (round {self.progress.number})")
        if not self.pending:
            s.idle = True

    def close(self, failed=False):
        """Wait for every file put here; the stream then reports finished, or failed when any file (or the caller) failed."""
        if self.ended:
            return
        try:
            while self.pending:
                self.drain(True)
            if self.serve:
                with self.db:
                    self.db.execute("INSERT INTO work VALUES(?,NULL,'null')", (self.serial + 1,))
                self.serve.end.set()
                self.worker.result()
                self.serve.poll()
        except BaseException as e:
            self.abort(e)
            raise
        self.end("failed" if failed or self.failed else "finished")

    def abort(self, cause=None):
        """Revoke the session (the peer's requests are refused, so its worker exits) and wait a bounded time for it. A cleanup
        failure is noted on cause, the failure that stopped the stream, instead of replacing it."""
        if self.ended:
            return
        if self.serve:
            self.serve.aborted = time.monotonic() + ABORT
            self.serve.end.set()
        try:
            self.end("failed", wait=True)
        except Exception as e:
            if cause is None:
                raise
            log(f"cleanup after a failed transfer with {self.name}: {e}")
            with suppress(AttributeError):
                cause.add_note(f"cleanup also failed: {e!r}")

    def __exit__(self, kind, value, tb):
        if kind is None:
            self.close()
        else:
            self.abort(value)

    def end(self, phase, wait=False):
        """The one ending: free the session, its private parts and work table (each tried), then report phase once, failed
        when cleanup failed; raise the first cleanup failure."""
        self.ended = True
        errors = []

        def attempt(step, *args):
            try:
                step(*args)
            except Exception as e:
                errors.append(e)
        try:
            if self.serve:
                attempt(self.db.close)
                attempt(self.serve.close)
                if wait:
                    with suppress(BaseException):
                        self.worker.exception(ABORT)
                if not self.sending:
                    for r in self.pending:
                        attempt(clear_owned_part, self.dst, r, self.serve.token)
        finally:
            if self.progress:
                self.progress.sample(self.traffic, "failed" if errors else phase, self.active_seconds)
        if errors:
            raise errors[0]


class Inventory:
    """A complete snapshot and one resumable SQLite file, both private to the Store."""
    def __init__(self, path, identity, force, stack):
        import sqlite3

        self.path, self.pending = path, path + ".pending"
        self.run, now = secrets.randbits(63), time.time()
        identity = json.dumps(identity)

        def existing(filename):
            if os.path.isfile(filename):
                db = stack.enter_context(closing(work_db(filename)))
                try:
                    row = db.execute("SELECT checked FROM inventory WHERE tree=?", (identity,)).fetchone()
                    if row and isinstance(row[0], (int, float)):
                        return db, row[0]
                except sqlite3.DatabaseError:
                    pass
                db.close()
            return None, None

        self.old, checked = existing(path)
        self.db, pending_checked = existing(self.pending)
        self.resume = not force and self.db is not None
        # Incremental runs inherit the last audit time. An interrupted audit
        # must finish checking entries that only the older index confirms.
        self.full = force or self.old is None or (self.resume and pending_checked != checked)
        if not self.resume:
            if self.db:
                self.db.close()
            # Replace only the unfinished snapshot. An incomplete scan can never
            # change the published signatures used to detect restored mtimes.
            with suppress(FileNotFoundError):
                os.unlink(self.pending)
            os.close(os.open(self.pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
            self.db = stack.enter_context(closing(work_db(self.pending)))
            with self.db:
                self.db.execute("CREATE TABLE inventory(tree TEXT, checked REAL, started REAL)")
                self.db.execute("INSERT INTO inventory VALUES(?,?,?)", (identity, now if self.full else checked, now))
                self.db.execute("CREATE TABLE files(path TEXT PRIMARY KEY, signature TEXT, seen INTEGER) WITHOUT ROWID")
        self.buffer = []

    @staticmethod
    def lookup(db, path):
        if db:
            row = db.execute("SELECT signature FROM files WHERE path=?", (path,)).fetchone()
            if row:
                return json.loads(row[0])

    def confirm(self, path, signature):
        self.buffer.append((path, json.dumps(signature, separators=(",", ":")), self.run))

    def flush(self):
        if self.buffer:
            with self.db:
                self.db.executemany("INSERT OR REPLACE INTO files VALUES(?,?,?)", self.buffer)
            self.buffer.clear()

    def publish(self):
        self.flush()
        if self.resume:
            with self.db:
                self.db.execute("DELETE FROM files WHERE seen != ?", (self.run,))
        self.db.close()
        os.replace(self.pending, self.path)
        core().fsync_paths([os.path.dirname(os.path.abspath(self.path))])


def mirror(name, src, dst, moved=None, *, source=None, index=None, full=False, counts=None, final=True):
    """Keep the last complete inventory intact until every change is verified."""
    import sqlite3
    import transfer_job
    src, dst = os.path.normpath(src), os.path.normpath(dst)
    with ExitStack() as stack:
        try:
            # Reuse the site's backup allocation across trees when called by site_ops.
            peers = sorted({name, source}) if source else [name]
            for peer in peers:
                stack.enter_context(transfer_job.scope(peer, sending=peer == name, background=True))
            # A relayed backup uses both peers. Always take their locks in the
            # same order, including when the reverse route is running.
            for peer in peers:
                stack.enter_context(take_lock(peer, sending=peer == name, background=True))
            cache = None
            if index:
                index = os.fspath(index)
                if not source and core().inside(index, src):
                    raise RuntimeError("backup index must be outside the source tree")
                stack.enter_context(core().flock(index + ".lock"))
                cache = Inventory(index, [source, src, name, dst], full, stack)
            out = _mirror(name, src, dst, moved or {}, source, cache, counts, final)
            if cache:
                out["full"] = cache.full
                if not out["bad"]:
                    cache.publish()
            else:
                del out["cached"]
            return out
        except (OSError, ValueError, sqlite3.Error) as e:
            raise RuntimeError(f"backup of {src}: {e}") from e


def backup_sources(_, paths):
    """Validate all sources before copying."""
    import os
    for path in paths:
        if os.path.realpath(path) == "/" or not os.path.isdir(path):
            raise ValueError(f"{path} must be a directory other than /")
        with os.scandir(path):
            pass
    return True


def backup_destinations(top, paths):
    """Reject unsafe parents and report trees that require a full check. Runs at destination."""
    import os
    if os.path.realpath(top) == "/":
        raise ValueError("the backup directory must not be /")
    missing = []
    for path in paths:
        dest = top
        for part in path.split("/"):
            dest = os.path.join(dest, part)
            if os.path.islink(dest) or os.path.lexists(dest) and not os.path.isdir(dest):
                raise ValueError(f"unsafe backup directory {dest}")
        if not os.path.isdir(dest):
            missing.append(path)
    return missing


def backup(target, into, groups, host, cache, full=False):
    """Mirror every source tree (groups: {machine: {path: rel under into}}) to target under into, as one stream: links
    between trees of one machine follow them, each tree keeps its index in cache (by source, tree, target and place) unless
    cache lies inside a source tree. → per-tree results; RuntimeError naming every tree that failed."""
    cacheable = not any(core().inside(cache, path) for path in groups.get(host, {}))
    for name, paths in groups.items():
        if name == host:
            backup_sources("/", paths)
        elif remote(name, backup_sources, "/", list(paths), force_remote=True) is not True:
            raise RuntimeError(f"cannot verify source {name}")
    missing = remote(target, backup_destinations, into, [p for paths in groups.values() for p in paths.values()],
                     force_remote=bool(machines().machine(target)["agent"]))
    if not isinstance(missing, list):
        raise RuntimeError(f"cannot verify destination {target}")
    out, errs = [], []
    counts, remaining = {}, sum(map(len, groups.values()))
    for name, paths in groups.items():
        moved = {p: os.path.join(into, rel) for p, rel in paths.items()}
        for here, there in moved.items():
            remaining -= 1
            label = f"{name}:{here}"
            print(f"backup of {label} to {target}:{there}", file=sys.stderr, flush=True)
            digest = hashlib.sha256(json.dumps([name, here, target, there]).encode()).hexdigest()
            index = os.path.join(cache, digest + ".sqlite") if cacheable else None
            try:
                r = mirror(target, here, there, moved, source=None if name == host else name,
                           index=index, full=full or paths[here] in missing, counts=counts, final=not remaining)
            except (OSError, ValueError, RuntimeError) as e:
                errs.append(f"{label}: {e}")
                continue
            bad = r.pop("bad")
            out.append(dict(r, path=label))
            print(f"{label}: {r['files']} files ({r['bytes'] / 1e9:.2f} GB) and {r['links']} links copied, {r['same']} files already there"
                  + (f", {len(bad)} not copied" if bad else ""), file=sys.stderr, flush=True)
            if bad:
                errs.append(f"{label}: {len(bad)} not copied ({', '.join(bad[:5])}{' ...' if len(bad) > 5 else ''})")
    if errs:
        raise RuntimeError("; ".join(errs))
    if not any(r["bytes"] for r in out):
        body = "empty" if any(r["files"] for r in out) else "links" if any(r["links"] for r in out) else "none"
        transfer_event(channel=target, body=body, last=time.time())
    return out


def compare_files(name, dst, rows, stop, shared):
    previous = None
    for row in rows:
        r = row[0]
        if shared:
            yield (*row, examine(home_path(dst), r, previous))
            previous = os.path.dirname(r)
        else:
            yield from peer_files(name, dst, stop, chain((row,), rows))
            return


def _mirror(name, src, dst, moved, source, cache, counts=None, final=True):
    import proto
    out = dict(files=0, bytes=0, links=0, same=0, cached=0, bad=[])
    agent = bool(machines().MACHINES.get(name, {}).get("agent") and name != machines().whoami())
    staging = proto.path("tmp", "backup") if source else None
    if staging:
        os.makedirs(staging, exist_ok=True)

    def confirm(r, row):
        if cache:
            cache.confirm(r, row)

    def finish(r, row, outcome):
        v = inflight.pop(r)
        counts["found"] += row[0] - v[0]
        if source:
            os.unlink(os.path.join(here, r))
        if outcome == WRITTEN:
            out["files"] += 1
            out["bytes"] += row[0]
            confirm(r, v if source else [row[0], row[1], row[3], row[2]])
        elif outcome == FAILED:
            out["bad"].append(r)

    def send(r):
        size, mtime, ctime, mode = inflight[r]
        if source:
            ctime = os.lstat(os.path.join(here, r)).st_ctime_ns
        writer.put(r, (size, mtime, mode, ctime))

    def staged(r, row, outcome):
        if outcome != WRITTEN:
            _, found = remote(source, scan, src, [r], True, force_remote=True)
            if r not in found:
                inflight.pop(r)
                return
            raise RuntimeError(f"{source}: failed to stage {r}")
        send(r)

    def advance(wait=False):
        nonlocal last_commit
        if reader:
            reader.drain(wait and not writer.pending)
        writer.drain(wait and bool(writer.pending))
        report()
        if cache and time.monotonic() - last_commit >= 1:
            cache.flush()
            last_commit = time.monotonic()

    if counts is None:
        counts = {}
    for key in ("scanned", "checked", "reused", "found"):
        counts.setdefault(key, 0)
    counts.setdefault("batch", time.time())

    last_report = last_commit = 0
    listed = False

    def report(*, force=False):
        nonlocal last_report
        now = time.monotonic()
        if force or now - last_report >= 1:
            last_report = now
            transfer_event(channel=name, phase="checking", op="check", last=time.time(),
                           check_total=counts["scanned"] - counts["reused"] if listed else None, **counts)

    def discover(emit, stop):
        entries = peer_files(source, src, stop) if source else walk_files(src)
        with closing(entries), ExitStack() as readers:
            def connect(path):
                return readers.enter_context(closing(work_db(path)))
            old = connect(cache.path) if cache and cache.old else None
            resumed = connect(cache.pending) if cache and cache.resume else None
            for r, v in entries:
                if any(c in r for c in "\t\r\n"):
                    raise RuntimeError(f"unsafe backup path: {r!r}")
                transfer_names([r])
                if isinstance(v, str):
                    v = relink(v, r, dst, moved)
                previous = Inventory.lookup(old, r)
                state = "changed" if old and previous != v else "check"
                if (cache and not cache.full and previous == v) or Inventory.lookup(resumed, r) == v:
                    state = "cached"
                    counts["reused"] += 1
                counts["scanned"] += 1
                emit((r, v, state))

    def check(rows, stop, emit):
        def requests():
            for row in rows:
                if row[2] == "cached":
                    emit((*row, None))
                else:
                    yield row

        for result in compare_files(name, dst, requests(), stop, shared):
            counts["checked"] += 1
            emit(result)

    # Keep links queued across intervening files so mixed trees don't pay
    # for a remote Python invocation per link. Only index acknowledged leaves.
    links = {}

    def flush_links():
        if not links:
            return
        bad = remote(name, put_links, dst, links, timeout=1800, force_remote=agent)
        if not isinstance(bad, list) or any(r not in links for r in bad):
            raise RuntimeError(f"{name}: invalid symlink response")
        out["bad"].extend(bad)
        for r, target in links.items():
            if r not in bad:
                out["links"] += 1
                confirm(r, target)
        links.clear()

    def consume(r, v, state, had):
        if state == "cached":
            out["cached"] += 1
            out["same"] += int(not isinstance(v, str))
        elif isinstance(v, str):
            if had != v:
                links[r] = v
                if len(links) >= MEMBERS:
                    flush_links()
                return
        elif state != "changed" and LINK.keeps(v, had):
            out["same"] += 1
        else:
            if reader:
                while v[0] + reader.used > shutil.disk_usage(staging).free:
                    if not inflight:
                        raise RuntimeError(f"not enough free space at {staging} to relay {r} ({v[0]} bytes)")
                    advance(True)
            inflight[r] = v
            counts["found"] += v[0]
            if reader:
                reader.put(r, (v[0], v[1], v[3], v[2]))
            else:
                send(r)
            return
        confirm(r, v)

    shared = not agent and local(name)
    inflight = {}
    with tempfile.TemporaryDirectory(dir=staging) if source else nullcontext(src) as here, ExitStack() as stack:
        writer = stack.enter_context(Stream(name, here, dst, True, finish, REQUIRED, background=True, shared=shared))
        reader = stack.enter_context(Stream(source, src, here, False, staged, REQUIRED, background=True)) if source else None
        report(force=True)
        try:
            pipeline(discover, check, consume, idle=advance)
            flush_links()
        finally:
            if cache:
                cache.flush()
        listed = final
        report(force=True)
        if final and not source:
            writer.listed()
        if reader:
            reader.close()
        writer.close(failed=bool(out["bad"]))
        if cache:
            cache.flush()
    if shared and out["bytes"]:
        transfer_event(channel=name, body="shared", last=time.time())
    return out


# ---------------- remote side ----------------

def retry(plan, request):
    """Retry one transient request; backups leave recovery to the missing-file rounds."""
    attempts = 1 if plan.get("background") else 5
    for attempt in range(1, attempts):
        try:
            return request()
        except FileNotFoundError:
            raise
        except (OSError, http.client.HTTPException, subprocess.CalledProcessError):
            time.sleep(RETRY * attempt)
    return request()


def visit_bounded(items, visit, workers):
    """Bound queued work, processing fast completions ahead of slow files."""
    work = iter(items)
    with ThreadPoolExecutor(workers) as pool:
        pending = {pool.submit(visit, item) for item in islice(work, workers * 2)}
        while pending:
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            slots = len(done)
            while done:
                done.pop().result()
            pending.update(pool.submit(visit, item) for item in islice(work, slots))


class Wire:
    """One reusable HTTP connection per worker thread, shared by both directions."""
    def __init__(self, plan):
        self.plan, self.local = plan, threading.local()
        self.failed = threading.Event()
        self.base = urllib.parse.urlsplit(plan["base"])
        self.headers = dict(UA)
        if plan.get("token"):
            self.headers[TOKEN_HEADER] = plan["token"]

    def request(self, path, data=b"", method="POST", consume=None, length=None):
        def attempt():
            c = getattr(self.local, "c", None)
            # An upstream proxy may have retired idle connections while
            # discovery was busy. Don't spend file retries probing each one.
            if c is not None and time.monotonic() - self.local.last >= 60:
                c.close()
                c = None
            if c is None:
                cls = http.client.HTTPSConnection if self.base.scheme == "https" else http.client.HTTPConnection
                c = self.local.c = cls(self.base.netloc, timeout=300)
            try:
                size = len(data) if length is None else length
                c.request(method, self.base.path + "/" + path, data() if callable(data) else data,
                          {**self.headers, "Content-Length": str(size), "Accept-Encoding": "identity"})
                response = c.getresponse()
                if response.status != 200:
                    if response.status in (403, 404, 410):
                        raise FileNotFoundError("transfer session closed or file unavailable")
                    raise IOError(f"transfer HTTP {response.status}")
                result = consume(response) if consume else response.read()
                # A member can report a short read without raising out of
                # consume(). Its connection cannot serve the next frame.
                if consume and response.length:
                    self.local.c = None
                    c.close()
                self.local.last = time.monotonic()
                return result
            except Exception:
                self.local.c = None
                c.close()
                raise
        # Discovery and confirmation have no later file-level fallback.
        control = path.startswith(("?ack", "?after="))
        return retry({} if control else self.plan, attempt)


def frames(rows, limit, members=MEMBERS):
    """Coalesce nearby small files without delaying large ones or reading their bodies."""
    pending, size, header = [], 0, 0
    for row in rows:
        n, width = row[1] + 16, len(json.dumps(row[0])) + 32
        if n > min(1 << 20, limit):
            yield [row]
            continue
        if pending and (size + n > limit or len(pending) >= members or header + width > HEADER):
            yield pending
            pending, size, header = [], 0, 0
        pending.append(row)
        size += n
        header += width
    if pending:
        yield pending


def work(wire, limit):
    """Read ahead bounded metadata only. The owner can keep discovering files."""
    drop = set((os.environ.get("TUNNEL_TEST_DROP") or "").split(","))
    after = 0
    while not wire.failed.is_set():
        page = json.loads(wire.request(f"?after={after}", method="GET"))
        if not page:
            time.sleep(.25)
            continue
        after = page[-1][0]
        rows = [[r, *v] for i, r, v in page if r is not None]
        ids = {r: i for i, r, v in page}
        transfer_names(row[0] for row in rows)
        for group in frames(rows, limit, wire.plan.get("members", MEMBERS)):
            omitted = drop.intersection(row[0] for row in group)
            drop.difference_update(omitted)
            for rel in omitted:
                print(f"failed {rel}: test", flush=True)
            yield group, omitted, ids
        if page[-1][1] is None:
            return


@contextmanager
def acknowledgements(wire):
    """Overlap receipt round trips with the next bodies in either direction."""
    ready = threading.Condition()
    pending = []
    closed = False

    def send(batch):
        data = json.dumps(batch, separators=(",", ":")).encode() + b"\n"
        if len(data) > HEADER and len(batch) > 1:
            mid = len(batch) // 2
            send(batch[:mid])
            send(batch[mid:])
            return
        try:
            wire.request("?ack", data)
        except BaseException:
            # The owner cannot release these files or finish discovery.
            wire.failed.set()
            raise

    def drain():
        nonlocal pending
        while True:
            with ready:
                ready.wait_for(lambda: pending or closed)
                if not pending:
                    return
                batch, pending = pending, []
            send(batch)

    def submit(rows):
        nonlocal pending
        with ready:
            # At most one frame queued. Under sustained load let the data
            # worker send a full frame instead of building an unbounded queue.
            batch = None
            if len(pending) + len(rows) > MEMBERS:
                batch, pending = pending, []
            pending.extend(rows)
            ready.notify()
        if batch:
            send(batch)

    with ThreadPoolExecutor(1) as pool:
        sender = pool.submit(drain)
        try:
            yield submit
        finally:
            with ready:
                closed = True
                ready.notify()
            sender.result()


def remote_copy(plan, fetching):
    root = home_path(plan["root"])
    limit = FRAME if fetching else min(FRAME, upload_chunk(plan.get("chunk")))
    wire = Wire(plan)
    bad = os.environ.get("TUNNEL_TEST_BADMD5")

    def download(rows, receipts):
        def receive(response):
            for rel, size, mtime, mode, *_ in rows:
                try:
                    receipts[rel] = receive_file(root, rel, size, mtime, mode, response, RUN, corrupt=rel == bad,
                                                 update=plan.get("update", False))
                except OSError as e:
                    print(f"failed {rel}: {e}", flush=True)
            if response.read(1):
                raise IOError("excess transfer bytes")

        wire.request("?read", json.dumps([r[0] for r in rows]).encode() + b"\n", consume=receive)

    def upload(rows):
        if len(rows) == 1 and rows[0][1] + 16 > limit:
            rel, size, mtime, *_ = rows[0]
            path = urllib.parse.quote(rel)
            with open(os.path.join(root, rel), "rb") as f:
                st = os.fstat(f.fileno())
                if not source_matches(st, rows[0][1:]):
                    raise IOError("changed since it was listed")
                h, off = hashlib.md5(), 0
                def body():
                    nonlocal updated
                    updated = h.copy()
                    f.seek(off)
                    for _, block in read_chunks(f.read, n):
                        updated.update(block)
                        yield block
                    if f.tell() != off + n:
                        raise IOError("file shrank")
                while True:
                    updated = None
                    n = min(plan["chunk"], size - off)
                    wire.request(path + f"?off={off}", body, "PUT", length=n)
                    h = updated
                    off += n
                    if off >= size:
                        break
                if not source_matches(os.fstat(f.fileno()), rows[0][1:]):
                    raise IOError("changed during upload")
                query = dict(md5="0"*32 if rel == bad else h.hexdigest(), mtime=mtime, mode=st.st_mode & MODE_BITS)
                wire.request(path + "?" + urllib.parse.urlencode(query))
            return
        header, data = [], bytearray()
        for rel, size, mtime, *extra in rows:
            try:
                with open(os.path.join(root, rel), "rb") as f:
                    st = os.fstat(f.fileno())
                    if not source_matches(st, (size, mtime, *extra)):
                        raise IOError("changed since it was listed")
                    b = exact(f, size)
                    if not source_matches(os.fstat(f.fileno()), (size, mtime, *extra)):
                        raise IOError("changed during upload")
            except OSError as e:
                print(f"failed {rel}: {e}", flush=True)
                continue
            header.append([rel, st.st_mode & MODE_BITS])
            data.extend(b)
            data.extend(bytes(16) if rel == bad else hashlib.md5(b).digest())
        if header:
            wire.request("?write", json.dumps(header).encode() + b"\n" + data)

    def exchange(item):
        group, drop, ids = item
        rows = [row for row in group if row[0] not in drop]
        receipts = {}
        try:
            if rows and fetching:
                download(rows, receipts)
            elif rows:
                upload(rows)
        except (OSError, http.client.HTTPException) as e:
            print(f"failed {rows[0][0]}: {e}", flush=True)
        acknowledge([[ids[row[0]], row[0], receipts.get(row[0], "-")] for row in group])

    def copy(item):
        try:
            exchange(item)
        except Exception:
            # Stop reading work even if the owner is awaiting this acknowledgement.
            wire.failed.set()
            raise

    with acknowledgements(wire) as acknowledge:
        visit_bounded(work(wire, limit), copy, plan["npar"])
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
    try:
        name = M.by_ssh(host)
    except ValueError as e:
        ap.error(str(e))
    if name is None:
        ap.error(f"{host} is neither a machine nor a machine's ssh name in the machine table")
    spath, dpath = (rs.group(2) if rs else os.path.expanduser(a.src)), (rd.group(2) if rd else os.path.expanduser(a.dst))
    import transfer_job
    with transfer_job.scope(name, sending=bool(rd)):
        return copy_files(a, ap, name, rs, spath, dpath)


def copy_files(a, ap, name, rs, spath, dpath):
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
    items = {r: tuple(v[:2]) for r, v in src.items()} if rs else dict.fromkeys(src)
    res = transfer(name, sroot, dpath, items, sending=not rs, rule=Rule(same=1, update=a.update, link=not rs),
                   dry_run=a.dry_run)
    if a.dry_run:
        for r in sorted(res.todo):
            print(r)
        print(f"would copy {len(res.todo)} files ({res.bytes / 1e9:.2f} GB), skip {res.skipped}")
        return 0
    print(f"copied {res.written} files ({res.bytes / 1e9:.2f} GB), skipped {res.skipped}, {len(res.failed)} missing or mismatched")
    return 1 if res.failed else 0


def main(argv):
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    cmd, a = argv[0], argv[1:]
    if cmd == "copy":
        import transfer_job
        try:
            return transfer_job.retry_timeouts(copy_main)(a)
        except (RuntimeError, ValueError) as e:
            print(f"{os.path.basename(sys.argv[0])} copy: {e}", file=sys.stderr)
            return 1
    if cmd in ("-h", "--help") or (cmd in ("push", "pull", "check") and set(a) & {"-h", "--help"}):
        print(__doc__.strip())
        return 0
    if cmd == "_serve" and len(a) == 2:
        return serve_main(*a)
    if cmd in ("_fetch", "_send"):
        print(f"at {os.uname().nodename}: {'download' if cmd == '_fetch' else 'upload'}", flush=True)
        with open(a[0]) as f:
            plan = json.load(f)
        remote_copy(plan, cmd == "_fetch")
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

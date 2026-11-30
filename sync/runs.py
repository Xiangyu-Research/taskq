#!/usr/bin/env python3
"""Runs: a command typed on a signed-in machine, run on the hub by the file service (protocol: proto.py, API_RUN and around it).

The file service (sync/web.py) takes POST runs, GET runs/<id> and POST runs/<id>/stop from devices and hands them to Runs.
Each run has a private dir under <server dir>/proto.RUN_DIR: run.json (the request as the hub took it), stdin, files/, out and
err (what the command prints, as it prints it), pid (the wrapper's), pgid (the command's process group), rc (its exit code,
written once it ends), stop (when a stop was asked and which signal went last), seen (its mtime: the device's last read).

The file service starts `runs.py _wrap <dir>` in a session of its own; the wrapper starts taskq --project <dir> <argv> in a
process group of its own, waits for it, writes rc (tmp file and rename) and, for a command of scope operate or admin that does
not record itself (proto.OP_SELF), one proto.EV_OP event. So a run goes on and ends with its exit code even when the
file service restarts meanwhile; a run without rc whose wrapper is gone is lost. A stop signals the command's process group
only. tick() (from the file service's loop) carries stops on, stops follow-style runs their device no longer reads, and
removes runs proto.RUN_KEEP after they ended and checkouts of commits beyond the proto.RUN_TREES most recently used.

A run's project: the hub's live project (proto.LIVE), or for a request naming a commit and a command whose tree is commit, a
checkout of that commit made with git worktree add --detach in the live project's clone under <server dir>/proto.RUN_TREES_DIR.
"""
import json
import os
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
import project  # noqa: E402
import proto as P  # noqa: E402

RID_RE = re.compile(P.RUN_ID)
COMMIT_RE = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
FILE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]")
ALIVE = ("running", "stopping")
STARTING = 30  # seconds a run without its wrapper's pid still counts as starting
PRUNE_EVERY = 60
TREE_FRESH = 600  # a checkout used this recently is kept
FETCH_WAIT = 60
SIGS = dict(INT=signal.SIGINT, TERM=signal.SIGTERM, KILL=signal.SIGKILL)


class Refused(Exception):
    def __init__(self, kind, text):
        super().__init__(text)
        self.kind, self.text = kind, text


def read_json(p):
    try:
        with open(p) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def live_project(live=None):
    """The hub's live project as its health round records it (live: that file, default proto.LIVE) -> (its dir, its origin);
    raises Refused (failed) when there is none."""
    o = read_json(live or os.path.expanduser(P.LIVE))
    repo = o.get("repo") if isinstance(o, dict) else None
    if not repo or not os.path.isfile(os.path.join(repo, project.NAME)):
        raise Refused("failed", "the hub has no live project yet (its health check records it)")
    return repo, o.get("origin")


def write_json(p, o):
    tmp = f"{p}.{os.getpid()}.{threading.get_ident()}.tmp"
    with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        json.dump(o, f, ensure_ascii=False)
    os.replace(tmp, p)


def write_text(p, text):
    with open(os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as f:
        f.write(text)


def chunk(path, off, final):
    """What the file at path holds from byte off on, at most RUN_CHUNK bytes, as text that never ends inside a character (unless
    final: the writer is done and this reaches the end) -> (text, next offset, whether more is there already)."""
    try:
        with open(path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            f.seek(off)
            b = f.read(P.RUN_CHUNK)
    except OSError:
        return "", off, False
    cut = len(b)
    if b and not (final and off + cut >= size):
        i = cut - 1
        while i > 0 and cut - i < 4 and b[i] & 0xC0 == 0x80:
            i -= 1
        lead = b[i]
        need = 2 if lead >> 5 == 6 else 3 if lead >> 4 == 14 else 4 if lead >> 3 == 30 else 1
        if cut - i < need:
            cut = i
    return b[:cut].decode("utf-8", "replace"), off + cut, off + cut < size


def alive_pid(pid, mark):
    """Whether process pid is there and its command line names mark (pids are reused)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return False
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return mark.encode() in f.read()
    except OSError:
        return not os.path.isdir("/proc")


def read_int(p):
    try:
        with open(p) as f:
            return int(f.read().split()[0])
    except (OSError, ValueError, IndexError):
        return None


class Runs:
    def __init__(self, d, log=None, live=None, changed=None):
        """d: the file service's dir; live: the file naming the hub's live project (default proto.LIVE); changed: called once a
        run of scope operate or admin is seen ended (the documents made before no longer serve)."""
        self.d = d
        self.root = os.path.join(d, P.RUN_DIR)
        self.trees = os.path.join(d, P.RUN_TREES_DIR)
        self.log = log or (lambda msg: None)
        self.live_file = live
        self.lock = threading.RLock()
        self.tree_lock = threading.Lock()
        self.kids = {}  # id -> Popen of the wrapper this file service started (reaped here)
        self.changed = changed or (lambda: None)
        self.settled = set()
        self.pruned = 0.0

    # ---- one run on disk ----
    def dir(self, rid):
        return os.path.join(self.root, rid)

    def meta(self, rid):
        return read_json(os.path.join(self.dir(rid), "run.json")) if RID_RE.fullmatch(rid or "") else None

    def wrapper_alive(self, rid):
        with self.lock:
            p = self.kids.get(rid)
            if p is not None:
                if p.poll() is None:
                    return True
                del self.kids[rid]
                return False
        rd = self.dir(rid)
        pid = read_int(os.path.join(rd, "pid"))
        if pid is None:
            m = self.meta(rid)
            return bool(m) and time.time() - m.get("started", 0) < STARTING
        return alive_pid(pid, rd)

    def state(self, rid):
        """-> (state, rc, ended)."""
        p = os.path.join(self.dir(rid), "rc")
        r = read_json(p)
        if r is None and self.wrapper_alive(rid):
            return ("stopping" if os.path.lexists(os.path.join(self.dir(rid), "stop")) else "running"), None, None
        r = r or read_json(p)
        if isinstance(r, dict):
            return "done", r.get("rc"), r.get("ended")
        return "lost", None, None

    def ids(self):
        try:
            return [n for n in os.listdir(self.root) if RID_RE.fullmatch(n)]
        except OSError:
            return []

    def running(self):
        """-> ids of runs that have not ended."""
        return [r for r in self.ids() if not os.path.exists(os.path.join(self.dir(r), "rc")) and self.state(r)[0] in ALIVE]

    def active(self):
        return bool(self.running())

    # ---- the hub's project ----
    def live(self):
        return live_project(self.live_file)

    def git(self, cwd, *args, timeout=30):
        env = {k: v for k, v in os.environ.items() if k not in project.REBASE and not k.startswith("GIT_")}
        try:
            return subprocess.run(["git", "-C", cwd, *args], capture_output=True, text=True, timeout=timeout, env=env, stdin=subprocess.DEVNULL)
        except (OSError, subprocess.SubprocessError) as e:
            return subprocess.CompletedProcess(args, 1, "", str(e))

    def pushed(self, live, commit):
        """Whether commit is on origin/main of the live project's clone, fetching once when not -> (bool, why it could not fetch
        or "")."""
        def on_main():
            return self.git(live, "merge-base", "--is-ancestor", commit, "origin/main").returncode == 0
        if on_main():
            return True, ""
        r = self.git(live, "fetch", "-q", "origin", timeout=FETCH_WAIT)
        if on_main():
            return True, ""
        return False, f" (the hub could not fetch it: {(r.stderr.strip().splitlines() or ['?'])[-1][:200]})" if r.returncode else ""

    def tree(self, live, commit):
        """A checkout of commit, which is on origin/main of the live project's clone -> (the project dir in it, commits of
        origin/main after it); raises Refused."""
        n = self.git(live, "rev-list", "--count", f"{commit}..origin/main").stdout.strip()
        top = self.git(live, "rev-parse", "--show-toplevel").stdout.strip() or live
        rel = os.path.relpath(os.path.realpath(live), os.path.realpath(top))
        path = os.path.join(self.trees, commit)
        with self.tree_lock:
            os.makedirs(self.trees, mode=0o700, exist_ok=True)
            if not os.path.isfile(os.path.join(path, rel, project.NAME)):
                if os.path.lexists(path):
                    self.drop_tree(live, path)
                r = self.git(live, "worktree", "add", "--detach", "-q", path, commit, timeout=120)
                if r.returncode or not os.path.isfile(os.path.join(path, rel, project.NAME)):
                    raise Refused("failed", f"the hub could not check out {commit[:12]}: {(r.stderr.strip().splitlines() or ['?'])[-1][:200]}")
            os.utime(path)
        return os.path.normpath(os.path.join(path, rel)), int(n) if n.isdigit() else None

    def drop_tree(self, live, path):
        if self.git(live, "worktree", "remove", "--force", path).returncode:
            shutil.rmtree(path, ignore_errors=True)
        self.git(live, "worktree", "prune")

    # ---- what the file service asks ----
    def start(self, caller, raw):
        """POST runs: the body raw (bytes) for caller (web.Caller) -> API_RUN; raises Refused."""
        try:
            o = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            o = None
        if not isinstance(o, dict) or "argv" not in o or set(o) - set(P.RUN_START):
            raise Refused("bad_request", f"a run's body is a JSON object with the fields {', '.join(P.RUN_START)} (argv needed)")
        argv = o["argv"]
        if not (isinstance(argv, list) and argv and all(isinstance(a, str) and "\0" not in a for a in argv)):
            raise Refused("bad_request", "argv is a list of text: the command words, then their arguments")
        if argv[0].startswith("-"):
            raise Refused("bad_request", f"{argv[0]}: global options do not travel; the hub runs the command in its own project")
        try:
            words, rest, c = P.command(argv)
        except KeyError:
            raise Refused("not_found", f"no command taskq {' '.join(argv[:2])} that the hub runs") from None
        if c is None:
            raise Refused("bad_request", f"taskq {words} runs where it is typed, not on the hub")
        need = P.command_scope(c, rest)
        if not P.covers(caller.scope, need):
            raise Refused("forbidden", f"taskq {' '.join(argv[:len(words.split())])} needs scope {need}"
                                       + (f" with {', '.join(P._given(rest, c['raises']))}" if need != c["scope"] else "")
                                       + f"; {caller.kind} {caller.name} has {caller.scope}")
        stdin, files, proj, cols = o.get("stdin"), o.get("files") or {}, o.get("project"), o.get("cols")
        if stdin is not None and not (isinstance(stdin, str) and len(stdin.encode()) <= P.RUN_TEXT):
            raise Refused("bad_request", f"stdin is text of at most {P.RUN_TEXT} bytes, or null")
        if cols is not None and not (isinstance(cols, int) and not isinstance(cols, bool) and 0 < cols < 10000):
            raise Refused("bad_request", "cols is the terminal's width (a whole number), or null")
        slots = P.command_files(argv, len(words.split()), c["files"])
        if not isinstance(files, dict) or set(files) != set(slots):
            raise Refused("bad_request", "files must hold the content of each file option's file, keyed by its place in argv"
                                         + (f" ({', '.join(argv[int(i)] for i in sorted(slots, key=int))})" if slots else " (here: none)"))
        for i, f in files.items():
            if not (isinstance(f, dict) and set(f) == set(P.RUN_FILE) and isinstance(f["name"], str) and isinstance(f["text"], str)
                    and len(f["text"].encode()) <= P.RUN_TEXT):
                raise Refused("bad_request", f"files[{i}] is {{name, text}}, text of at most {P.RUN_TEXT} bytes")
        if proj is not None and not (isinstance(proj, dict) and set(proj) == set(P.RUN_PROJECT[:2]) and isinstance(proj.get("origin"), str)
                                     and COMMIT_RE.fullmatch(str(proj.get("commit")))):
            raise Refused("bad_request", "project is {origin, commit} (a full commit id), or null")
        if len(self.running()) >= P.RUN_MOST:
            raise Refused("busy", f"not started: the hub already runs {P.RUN_MOST} commands for devices; try again shortly")
        live, origin = self.live()
        if proj is not None and proj["origin"] != origin:
            raise Refused("bad_request", f"this checkout's origin is {proj['origin']}, the hub's project's is {origin or 'unknown'}: "
                                         "run it where that project is checked out, or with --here for this machine")
        where, state = live, None
        if proj is not None and c["tree"] == "commit":
            ok, why = self.pushed(live, proj["commit"])
            state = dict(origin=origin, commit=proj["commit"], pushed=ok, behind=None)
            if ok:
                where, state["behind"] = self.tree(live, proj["commit"])
            elif need != "read":
                raise Refused("bad_request", f"commit {proj['commit'][:12]} is not on origin/main of {origin}: push it first{why}")
        return self.spawn(caller, argv, words, rest, need, P.command_follows(c, rest), state, where, stdin, files, cols)

    def spawn(self, caller, argv, words, rest, need, follow, state, where, stdin, files, cols):
        with self.lock:
            if len(self.running()) >= P.RUN_MOST:
                raise Refused("busy", f"not started: the hub already runs {P.RUN_MOST} commands for devices; try again shortly")
            os.makedirs(self.root, mode=0o700, exist_ok=True)
            os.chmod(self.root, 0o700)
            rid = secrets.token_hex(8)
            rd = self.dir(rid)
            os.mkdir(rd, 0o700)
            run_argv = list(argv)
            slots = P.command_files(argv, len(words.split()), P.API_COMMANDS[words][2])
            if files:
                os.mkdir(os.path.join(rd, "files"), 0o700)
            for i, f in files.items():
                name = FILE_NAME_RE.sub("_", os.path.basename(f["name"]))[:100].lstrip(".") or "file"
                p = os.path.join(rd, "files", f"{i}-{name}")
                write_text(p, f["text"])
                run_argv[int(i)] = slots[i] + p
            if stdin is not None:
                write_text(os.path.join(rd, "stdin"), stdin)
            by = f"{caller.kind} {caller.name}"
            meta = dict(id=rid, device=caller.name, by=by, argv=argv, run_argv=run_argv, words=words, rest=rest, scope=need,
                        follow=follow, project=state, dir=where, cols=cols, started=time.time(), core=CORE)
            write_json(os.path.join(rd, "run.json"), meta)
            env = {k: v for k, v in os.environ.items() if k not in project.REBASE}
            out = os.open(os.path.join(rd, "out"), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            err = os.open(os.path.join(rd, "err"), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "_wrap", rd], cwd=self.d, env=env, stdin=subprocess.DEVNULL,
                                     stdout=out, stderr=err, start_new_session=True)
            except OSError as e:
                shutil.rmtree(rd, ignore_errors=True)
                raise Refused("failed", f"the hub could not start it: {e}")
            finally:
                os.close(out)
                os.close(err)
            self.kids[rid] = p
            with open(os.open(os.path.join(rd, "pid"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
                f.write(f"{p.pid}\n")
        self.log(f"run {rid} for {by} ({need}): taskq {shlex.join(argv)}"[:500] + (f" at {state['commit'][:12]}" if state and state["pushed"] else ""))
        return self.view(rid, meta, 0, 0)

    def read(self, caller, rid, query):
        """GET runs/<rid>?<query> for caller -> API_RUN; raises Refused."""
        try:
            q = dict(urllib.parse.parse_qsl(query, strict_parsing=True, max_num_fields=3)) if query else {}
            if set(q) - {"out", "err", "wait"} or not all(re.fullmatch(r"\d{1,15}", v) for v in q.values()):
                raise ValueError
        except ValueError:
            raise Refused("bad_request", "a run is read with out=<byte offset>&err=<byte offset>&wait=<seconds>, all optional") from None
        meta = self.mine(caller, rid)
        try:
            os.utime(os.path.join(self.dir(rid), "seen"))
        except FileNotFoundError:
            with open(os.open(os.path.join(self.dir(rid), "seen"), os.O_WRONLY | os.O_CREAT, 0o600)):
                pass
        off = int(q.get("out", 0)), int(q.get("err", 0))
        until = time.monotonic() + min(int(q.get("wait", 0)), P.RUN_WAIT)
        while time.monotonic() < until and self.state(rid)[0] in ALIVE and not self.grown(rid, off):
            time.sleep(0.2)
        return self.view(rid, meta, *off)

    def grown(self, rid, off):
        sizes = []
        for k in ("out", "err"):
            try:
                sizes.append(os.path.getsize(os.path.join(self.dir(rid), k)))
            except OSError:
                sizes.append(0)
        return sizes[0] > off[0] or sizes[1] > off[1]

    def stop(self, caller, rid, raw):
        """POST runs/<rid>/stop for caller -> API_RUN; raises Refused."""
        if raw.strip() not in (b"", b"{}"):
            raise Refused("bad_request", "a stop takes no parameters (an empty body)")
        meta = self.mine(caller, rid)
        if self.state(rid)[0] in ALIVE:
            self.halt(rid, f"asked by {caller.kind} {caller.name}")
        return self.view(rid, meta, 0, 0, texts=False)

    def mine(self, caller, rid):
        meta = self.meta(rid)
        if not isinstance(meta, dict) or meta.get("device") != caller.name or caller.kind != "device":
            raise Refused("not_found", f"no run {rid} of {caller.kind} {caller.name}")
        return meta

    def view(self, rid, meta, off_out, off_err, texts=True):
        st, rc, ended = self.state(rid)
        final = st not in ALIVE
        if final and meta.get("scope") != "read" and rid not in self.settled:
            self.settled.add(rid)
            self.changed()
        out, n_out, more_out = chunk(os.path.join(self.dir(rid), "out"), off_out, final) if texts else ("", off_out, False)
        err, n_err, more_err = chunk(os.path.join(self.dir(rid), "err"), off_err, final) if texts else ("", off_err, False)
        o = dict(version=P.API_VERSION, id=rid, argv=meta["argv"], by=meta["by"], scope=meta["scope"], follow=meta["follow"],
                 project=meta["project"], started=int(meta["started"]), ended=int(ended) if isinstance(ended, (int, float)) else None,
                 rc=rc, state=st, out=out, err=err, next=dict(out=n_out, err=n_err), more=more_out or more_err)
        return {k: o[k] for k in P.API_RUN}

    # ---- stopping ----
    def halt(self, rid, why):
        """Ask a run to stop: SIGINT now, then on to SIGTERM and SIGKILL (escalate)."""
        p = os.path.join(self.dir(rid), "stop")
        if os.path.lexists(p):
            return
        write_json(p, dict(t=time.time(), sent="INT", why=why))
        self.log(f"run {rid}: stop ({why})")
        self.signal(rid, "INT")
        g0, g1 = P.RUN_GRACE
        for wait in (g0 + 0.2, g0 + g1 + 0.4):
            t = threading.Timer(wait, self.escalate, (rid,))
            t.daemon = True
            t.start()

    def signal(self, rid, name):
        rd = self.dir(rid)
        pgid = read_int(os.path.join(rd, "pgid"))
        if pgid is None or os.path.exists(os.path.join(rd, "rc")) or not self.wrapper_alive(rid):
            return
        try:
            os.killpg(pgid, SIGS[name])
        except (ProcessLookupError, PermissionError):
            pass

    def escalate(self, rid):
        p = os.path.join(self.dir(rid), "stop")
        s = read_json(p)
        if not isinstance(s, dict) or self.state(rid)[0] not in ALIVE:
            return
        age, g0, g1 = time.time() - s.get("t", 0), *P.RUN_GRACE
        want = "KILL" if age >= g0 + g1 else "TERM" if age >= g0 else None
        if want and want != s.get("sent") and not (want == "TERM" and s.get("sent") == "KILL"):
            s["sent"] = want
            write_json(p, s)
            self.signal(rid, want)

    # ---- the file service's loop ----
    def tick(self):
        now = time.time()
        for rid in self.running():
            rd = self.dir(rid)
            if os.path.lexists(os.path.join(rd, "stop")):
                self.escalate(rid)
                continue
            meta = self.meta(rid) or {}
            if meta.get("follow"):
                try:
                    last = os.path.getmtime(os.path.join(rd, "seen"))
                except OSError:
                    last = meta.get("started", now)
                if now - last > P.RUN_IDLE:
                    self.halt(rid, f"not read for {P.RUN_IDLE} s")
        if now - self.pruned >= PRUNE_EVERY:
            self.pruned = now
            self.prune(now)

    def prune(self, now=None):
        now = now or time.time()
        used = set()
        for rid in self.ids():
            meta = self.meta(rid)
            st, _, ended = self.state(rid)
            if st in ALIVE:
                used.add(os.path.realpath((meta or {}).get("dir") or ""))
                continue
            t = ended if isinstance(ended, (int, float)) else (meta or {}).get("started")
            if not isinstance(t, (int, float)):
                try:
                    t = os.path.getmtime(self.dir(rid))
                except OSError:
                    continue
            if now - t > P.RUN_KEEP:
                shutil.rmtree(self.dir(rid), ignore_errors=True)
                with self.lock:
                    self.kids.pop(rid, None)
                    self.settled.discard(rid)
        try:
            trees = [os.path.join(self.trees, n) for n in os.listdir(self.trees) if COMMIT_RE.fullmatch(n)]
        except OSError:
            return
        trees.sort(key=lambda p: os.path.getmtime(p) if os.path.exists(p) else 0, reverse=True)
        old = [p for p in trees[P.RUN_TREES:] if not any(u == os.path.realpath(p) or u.startswith(os.path.realpath(p) + os.sep) for u in used)
               and now - os.path.getmtime(p) > TREE_FRESH]
        if old:
            try:
                live = self.live()[0]
            except Refused:
                return
            with self.tree_lock:
                for p in old:
                    self.drop_tree(live, p)


# ---------------- the wrapper (runs.py _wrap <run dir>) ----------------
def wrap(rd):
    meta = read_json(os.path.join(rd, "run.json"))
    env = {k: v for k, v in os.environ.items() if k not in project.REBASE and k not in ("TASKQ_DRY", "TASKQ_BY", "TASKQ_RUN", "COLUMNS")}
    env.update(TASKQ_BY=meta["by"], TASKQ_RUN=meta["id"])
    if meta.get("cols"):
        env["COLUMNS"] = str(meta["cols"])
    sin = os.path.join(rd, "stdin")
    argv = [sys.executable, os.path.join(meta["core"], "bin", "taskq"), "--project", meta["dir"], *meta["run_argv"]]
    try:
        with open(sin, "rb") if os.path.exists(sin) else open(os.devnull, "rb") as f:
            p = subprocess.Popen(argv, cwd=meta["dir"], env=env, stdin=f, start_new_session=True)
    except OSError as e:
        print(f"taskq: the hub could not start the command: {e}", file=sys.stderr)
        rc = 127
    else:
        with open(os.open(os.path.join(rd, "pgid"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
            f.write(f"{p.pid}\n")
        if os.path.lexists(os.path.join(rd, "stop")):
            try:
                os.killpg(p.pid, signal.SIGINT)
            except ProcessLookupError:
                pass
        rc = p.wait()
        rc = 128 - rc if rc < 0 else rc
    write_json(os.path.join(rd, "rc"), dict(rc=rc, ended=time.time()))
    if meta["scope"] != "read" and meta["words"] not in P.OP_SELF:
        record(meta, rc)
    return 0


def record(meta, rc):
    """One proto.EV_OP event for a run of scope operate or admin."""
    try:
        project.export(meta["dir"], force=True)
        import events
        rest = meta["rest"]
        msg = f"taskq {meta['words']} {shlex.join(rest)}".strip()[:300] + f" by {meta['by']}" + (f" (exit {rc})" if rc else "")
        data = dict(zip(P.OP_DATA, (meta["by"], meta["words"], rest, rc, meta["id"])))
        events.add("taskq", msg, kind=P.EV_OP, data=data)
    except Exception as e:  # noqa: BLE001
        print(f"taskq: the hub could not record this run in its event log: {e}", file=sys.stderr)


def main(argv):
    if argv[:1] == ["_wrap"] and len(argv) == 2:
        return wrap(argv[1])
    print("usage: runs.py _wrap <run dir> (started by the file service)", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

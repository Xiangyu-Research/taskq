#!/usr/bin/env python3
"""Task queue consumer (worker): claim tasks from the queue, start run_task.sh, collect exit codes, heartbeat, stop and release.
Differences between executors (Slurm, resident, GPU pad, several per GPU, waiting for a free GPU) live in the plugins under queue/consumers/; see the consumer section in queue/README.md.

    python3 consume.py              (worker_start.sh → here)
    python3 consume.py --selftest   run in a new bundle before switching: exit 0 when imports, script syntax and the handoff format are fine
"""
import json
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback

# In worker.pyz the neighbouring scripts live beside the archive.
HERE = os.path.dirname(os.path.abspath(__file__))
if os.path.basename(HERE) == "worker.pyz":
    HERE = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto  # noqa: E402

CORE = cfg.CORE
X = proto.EXIT
PY = sys.executable or "python3"
TASKQ = os.path.join(HERE, "taskq.py")
RUN_TASK = os.path.join(HERE, "run_task.sh")
# what the worker does instead when a hook raises (Worker.guard; idle and get_end say it where they are called)
HOOK_FALLBACK = dict(active="using the plugin anyway, so its admit still decides", setup="keeping the plugin, its settings may be incomplete",
                     admit="not claiming now", before_start="starting anyway", env="env vars for run_task.sh unchanged",
                     tick="skipped this round", on_exit="going on with the exit")
HOOK_ERR_EVERY = 1800  # the same hook error is logged again at most this often (seconds)
CURRENT = os.path.basename(proto.ROOT["current"])

WORK_LIMITS = dict(ADD_AFTER=900, UTIL_MAX=90, MIN_LEFT=proto.MIN_LEFT, ERR_MAX=600,
                       IDLE_MAX=2400, IDLE_POLL=60, IDLE_EXIT=1800, EARLY_FAIL=600, FAIL_WINDOW=3600,
                       STALL_MAX=1800, GIVEUP=180, BEAT=proto.BEAT, STOP_POLL=proto.STOP_POLL,
                       STOP_WAIT=proto.STOP_WAIT, TERM_WAIT=15, POLL=30)


def ts():
    return time.strftime("%F %T")


def say(msg):
    print(f"{ts()} {msg}", flush=True)


def num(name, default):
    v = os.environ.get(name, "")
    try:
        f = float(v)
    except ValueError:
        return default
    return int(f) if f == int(f) else f


def out_of(cmd, timeout=60, any_rc=False, **kw):
    try:
        r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=timeout, **kw)
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 or any_rc else None


def _pst(st):
    return st[0], int(st[1]), int(st[2]), int(st[3])


def pstat(pid):
    """→ (state, ppid, process group, session); None when there is no such process."""
    st = C.proc_stat(pid)
    return _pst(st) if st else None


def procs():
    return ((p, _pst(st)) for p, st in C.proc_scan())


def session_state(sid):
    if not sid:
        return False
    try:
        return any(int(st[3]) == sid and st[0] != "Z" for _, st in C.proc_scan(strict=True))
    except (OSError, ValueError):
        return None


def session_alive(sid):
    return session_state(sid) is not False


def tree(pid):
    """pid and its descendants, leaves first."""
    kids = {}
    for p, st in procs():
        kids.setdefault(st[1], []).append(p)
    out = []

    def walk(p):
        for c in kids.get(p, ()):
            walk(c)
        out.append(p)
    walk(pid)
    return out


def oom_kills(proc="/proc/self/cgroup", root="/sys/fs/cgroup"):
    """Processes of this cgroup (a Slurm job, a session) killed by an out-of-memory killer so far: memory.events (cgroup v2) or
    memory.oom_control (v1) of this process's own cgroup; unreadable -> None."""
    try:
        with open(proc) as f:
            rows = [ln.rstrip("\n").split(":", 2) for ln in f]
    except OSError:
        return None
    for row in rows:
        if len(row) != 3:
            continue
        ctl, path = row[1], row[2]
        if ctl == "":
            p = os.path.join(root + path, "memory.events")
        elif "memory" in ctl.split(","):
            p = os.path.join(root, "memory" + path, "memory.oom_control")
        else:
            continue
        try:
            with open(p) as f:
                for ln in f:
                    k, _, v = ln.partition(" ")
                    if k == "oom_kill" and v.strip().isdigit():
                        return int(v)
        except OSError:
            continue
    return None


def signame(rc):
    """Exit code of a death by signal (128 + n, as the shell and run_task.sh report it) → the signal's name; None for any other code."""
    try:
        return signal.Signals(rc - 128).name if isinstance(rc, int) and rc > 128 else None
    except ValueError:
        return None


def kill(pid, sig):
    if not isinstance(pid, int) or pid <= 1:  # 0 / 1 / negative would hit our own group or every process of the account
        return
    try:
        os.kill(pid, sig)
    except OSError:
        pass


def plugin_list():
    """→ [(name, plugin)]: the core consumers/, in the order their hooks run."""
    from consumers import drain, gpu_idle, gpu_pad, gpu_share, resident, slurm
    return [(m.__name__.rpartition(".")[2], m) for m in (slurm, resident, gpu_pad, drain, gpu_idle, gpu_share)]


def hook(p, name):
    return getattr(p, name, None)


def worker_base_env(env):
    """Restore the recorded cold-launch context, including for a rollback to an older launcher."""
    out = dict(env)
    prefix = "TASKQ_WORKER_ORIGIN_"
    if out.get("TASKQ_WORKER_ORIGIN") != "1" or not out.get(prefix + "PATH"):
        return out  # do not invent an origin for a legacy worker still supervising users' jobs
    keys = ("PATH", "VIRTUAL_ENV", "VIRTUAL_ENV_PROMPT", "PYTHONHOME", "_OLD_VIRTUAL_PATH",
            "_OLD_VIRTUAL_PYTHONHOME", "CONDA_PREFIX", "CONDA_DEFAULT_ENV", "CONDA_SHLVL")
    for key in keys:
        if prefix + key in out:
            out[key] = out[prefix + key]
        else:
            out.pop(key, None)
    return out


class Run:
    """A run_task.sh and the training it started."""

    def __init__(self, pid, key, proc=None, started=None, outdir="", safe="", jtag="", stalled=None, why="", sid=None, ooms=None, quiet=None, token=None):
        self.pid, self.key, self.proc, self.quiet, self.token = pid, key, proc, quiet, token or None
        self.ooms = ooms if ooms is not None else oom_kills()
        self.started = started if started is not None else time.time()
        self.outdir, self.safe, self.jtag = outdir or "", safe or proto.safe(key), jtag or ""
        self.stalled, self.why, self.sid = stalled, why or "", sid
        self.ended, self.rc, self.detached = False, None, False
        self.sid_fd = None  # pending launch, never handed to new code
        self.activity, self.sampled, self.idle_since = None, 0, None
        self.active_at = self.started
        self.lease_seen, self.lease_unknown = time.monotonic(), False


class Worker:
    def __init__(self):
        self.t0 = int(time.time())
        self.repo = cfg.REPO
        self.qdir = os.environ.get("TASKQ_DIR") or cfg.state("taskq")
        self.device = os.environ.get(proto.RUN_VARS["device"]) or "gpu"
        self.W = os.environ.get(proto.RUN_VARS["worker"], "")
        self.host = socket.gethostname().split(".")[0]
        self._m = None
        self.data = cfg.data_dir()
        os.environ["TASKQ_DATA"] = self.data
        self.envs = os.environ.get("TASKQ_ENVS") or ",".join(self.mget("envs").split())
        try:
            self.ncpu = len(os.sched_getaffinity(0))
        except (AttributeError, OSError):
            self.ncpu = os.cpu_count() or 1
        self.mem_mb = 0
        self.slots = None
        self.end, self.end_text, self.get_end = 0, "none", None
        cards = C.gpu_ids(os.environ.get("CUDA_VISIBLE_DEVICES", ""))
        self.nvsel = ["-i", ",".join(cards)] if cards else []
        self.tag_each = False
        self.term_rc, self.term_why = 0, "its job was stopped"
        self.pad_now = lambda: 0
        for name, default in WORK_LIMITS.items():
            setattr(self, name, num("TASKQ_" + name, default))
        self.PATIENCE = num("TASKQ_PATIENCE", 0 if self.device == "cpu" else 1200)
        self.MAX_OWN_FAIL = float("inf")
        self.runs = {}
        self.later, self.excl, self.fail_at = {}, [], []
        self.pending_missing, self.missing_retry_at = {}, 0
        self.pending_stopped, self.stopped_retry_at = {}, 0
        self.changed = self.t0
        self.own = 0
        self.why_not = ""
        self.err = ""
        self.blocked = ""
        self.stopping = False
        self.bad = set()
        self.mon_stop = threading.Event()
        self.plugins = []
        self.hook_err = {}  # (plugin, hook) → (last error, when it was logged)
        self.end_by = "?"   # the plugin that set get_end
        for name, p in plugin_list():
            a = hook(p, "active")
            if a is not None:
                ok, on = self.guard(name, "active", a, self)
                if ok and not on:
                    continue
            self.plugins.append((name, p))
            s = hook(p, "setup")
            if s:
                had = self.get_end
                self.guard(name, "setup", s, self)
                if self.get_end is not had:
                    self.end_by = name
        if not self.W:
            print(f"set {proto.RUN_VARS['worker']} (a worker in machines.py in the config dir)", file=sys.stderr)
            sys.exit(1)
        if self.slots is None or self.device == "cpu":
            self.slots = 1
        self.task_cpus = C.slot_cpus(self.ncpu, self.slots)
        self.logdir = os.path.join(self.data, proto.WORKER_LOGS)
        os.makedirs(self.logdir, exist_ok=True)
        self.gpucsv = os.path.join(self.logdir, f"worker_{self.W}_gpu.csv")
        self.clean_old()
        self.commit = os.path.basename(os.path.realpath(self.repo))
        self.head0 = self.head_now() if os.environ.get("TASKQ_HEAD_CMD") else os.path.realpath(self.repo)
        self.idle_since = 0
        if self.bundle_cur():
            self.touch_repo()
        self.adopt()

    # ---------- machine table, code ----------
    def table_worker(self, pick):
        """This machine's machine table worker that pick(item) selects (mtab.workers: a resident worker by id, a Slurm jobs entry
        by kind), read when the worker starts → its dict (slots, cpus, ...); unreadable or not in the table → {} (1 at once,
        no core limit), said in the log."""
        try:
            m = cfg.mtab()
            name = m.whoami()
            x = next((x for x in m.workers(name) if pick(x)), None) if name else None
            why = None if x else f"no such worker of machine {name or '(unknown)'} in the machine table"
        except Exception as e:  # noqa: BLE001
            x, why = None, f"cannot read the machine table ({type(e).__name__}: {e})"
        if why:
            self.say(f"!! {why}; running 1 at once")
            return {}
        return x

    def mget(self, field):
        try:
            if self._m is None:
                self._m = cfg.mtab()
            return self._m._value(self._m.whoami(), field)
        except Exception:  # noqa: BLE001
            return ""

    def bundle_cur(self):
        c = os.path.join(os.path.dirname(self.repo), CURRENT)
        return os.path.realpath(c) if os.path.islink(c) else None

    def new_core(self, cur=None):
        cur = cur or self.bundle_cur()
        if not cur:
            return None
        rel = os.path.relpath(CORE, self.repo) if CORE.startswith(self.repo.rstrip("/") + "/") else ""
        c = os.path.normpath(os.path.join(cur, rel))
        return c if os.path.isfile(os.path.join(c, "queue", "worker_start.sh")) else None

    def head_now(self):
        cmd = os.environ.get("TASKQ_HEAD_CMD")
        if cmd:
            return (out_of(["bash", "-c", cmd]) or "").strip()
        return self.bundle_cur()

    def code_changed(self, head):
        if not head or head == self.head0 or head in self.bad:
            return False
        return bool(self.bundle_cur())

    def touch_repo(self):
        try:
            os.utime(self.repo)
        except OSError:
            pass

    def clean_old(self):
        cut = time.time() - 7 * 86400
        try:
            for e in os.scandir(self.logdir):
                if re.fullmatch(r"worker_.*_next\.err", e.name) and e.stat().st_mtime < cut:
                    os.unlink(e.path)
        except OSError:
            pass

    # ---------- plugins ----------
    def hooks(self, name):
        """→ (plugin name, hook) for each active plugin that has hook name, in order."""
        for pname, p in self.plugins:
            f = hook(p, name)
            if f:
                yield pname, f

    def guard(self, pname, hname, f, *args, fallback=None):
        """Call one plugin hook → (True, its result), or (False, None) when it raised: a broken plugin never stops the worker, the caller
        falls back. The error is logged with the plugin and hook names and what the worker does instead (fallback, else
        HOOK_FALLBACK); the same error again at most every HOOK_ERR_EVERY seconds."""
        k = (pname, hname)
        try:
            r = f(*args)
        except Exception as e:  # noqa: BLE001
            err, now = f"{type(e).__name__}: {e}", time.time()
            last = self.hook_err.get(k)
            if not last or last[0] != err or now - last[1] >= HOOK_ERR_EVERY:
                say(f"!! consumer plugin {pname}: {hname} failed ({err}); {fallback or HOOK_FALLBACK.get(hname, 'going on')}")
                self.hook_err[k] = (err, now)
            return False, None
        if self.hook_err.pop(k, None):
            say(f"consumer plugin {pname}: {hname} works again")
        return True, r

    def end_of(self):
        """Time limit from the plugin that set get_end (epoch seconds); 0 when unknown or it failed (asked again next round)."""
        if not self.get_end:
            return 0
        ok, end = self.guard(self.end_by, "get_end", self.get_end, self, fallback="time limit unknown for now, asking again next round")
        return (end or 0) if ok else 0

    def idle_wait(self, why, now, err_since):
        """Nothing running: the first plugin with an idle hook decides → seconds to sleep, None = exit. When that hook fails: check
        again in POLL seconds and exit once idle for IDLE_MAX (not while unstoppable training is still followed)."""
        for pname, f in self.hooks("idle"):
            ok, d = self.guard(pname, "idle", f, self, why, now, self.idle_since, err_since,
                               fallback=f"checking again in {self.POLL} seconds, exiting once idle for {self.IDLE_MAX // 60} minutes")
            if ok:
                return d
            return self.POLL if self.following() or now - self.idle_since < self.IDLE_MAX else None
        return None

    def say(self, msg):
        say(msg)

    def busy(self):
        return sum(not r.detached for r in self.runs.values())

    def following(self):
        return [r for r in self.runs.values() if r.detached]

    def left(self):
        return 999999 if not self.end else self.end - time.time()

    # ---------- queue ----------
    def tq(self, c, key, *args, quiet=False, token=None, timeout=None):
        cmd = [PY, TASKQ, c, "--worker", self.W, *(["--token", token] if token else []), *args, "--", key]  # -- : a name is never an option
        sys.stdout.flush()
        child_out = subprocess.DEVNULL if quiet else None
        if timeout is None:
            return subprocess.run(cmd, stdout=child_out).returncode
        # A queue child stuck in storage may not exit immediately even when
        # killed. The worker must resume its own lease/stop loop without wait().
        pending = [p for p in getattr(self, "_queue_children", ()) if p.poll() is None]
        self._queue_children = pending
        if pending:
            return X["timeout"]
        try:
            p = subprocess.Popen(cmd, stdout=child_out)
            try:
                return p.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    p.kill()
                except ProcessLookupError:
                    pass
                if p.poll() is None:
                    pending.append(p)
                return X["timeout"]
        except OSError:
            return X["refused"]

    def exclude(self, key):
        if key not in self.excl:
            self.excl.append(key)

    def own_fails(self):
        now = time.time()
        self.fail_at = [t for t in self.fail_at if now - t < self.FAIL_WINDOW]
        self.own = len(self.fail_at)

    def oom_note(self, r):
        """The OOM kills in this job since r started, as text for a failure reason (proto.FAIL_CLASSES reads it as out of memory)."""
        n = oom_kills()
        if r is None or n is None or r.ooms is None or n <= r.ooms:
            return ""
        d = n - r.ooms
        return f"; out of memory: {d} process{'es' if d > 1 else ''} of this job killed by the OOM killer since it started"

    def record_exit(self, cmd, key, *args, token=None, exclude_on_failure=True):
        """Retry the same settlement only while the queue confirms this lease."""
        for attempt in range(3):
            if self.tq(cmd, key, *args, token=token) == 0:
                return True
            if attempt == 2 or token is None or self.tq("beat", key, "--strict", token=token, quiet=True) != 0:
                break
        if exclude_on_failure:
            self.exclude(key)
        say(f"{key}: could not confirm {cmd}; not converting it to an ordinary release")
        return False

    def record_missing(self, key, token):
        if not self.record_exit("missing", key, "--why", f"job {self.W} checked before start", token=token,
                                exclude_on_failure=not token) and token:
            self.pending_missing[key] = token

    def retry_missing(self):
        """Retry one uncertain missing-input settlement for the same still-owned claim."""
        now = time.monotonic()
        if not self.pending_missing or now < self.missing_retry_at:
            return
        self.missing_retry_at = now + max(1, self.POLL)
        key = next(iter(self.pending_missing))
        token = self.pending_missing.pop(key)
        rc = self.tq("beat", key, "--strict", token=token, quiet=True)
        if rc == 0:
            self.record_missing(key, token)
        elif rc != X["lost"]:
            self.pending_missing[key] = token

    def fail(self, key, why, ran, r=None, token=None):
        self.record_exit("release", key, "--failed", why + self.oom_note(r), token=r.token if r else token)
        if ran >= self.EARLY_FAIL:
            return
        self.fail_at.append(time.time())
        self.own_fails()
        if self.own >= self.MAX_OWN_FAIL:
            say(f"{self.own} tasks failed shortly after starting on this job within {self.FAIL_WINDOW // 60} minutes; not claiming new ones (likely a problem on this node or its env)")

    def task_log(self, r):
        return os.path.join(self.data, proto.TASK_LOGS, f"{r.safe}{proto.SAFE}{r.jtag or self.W}_{proto.LOG_PART}1.log")

    def limit(self, r):
        return r.quiet or self.STALL_MAX

    def check_activity(self, r, now):
        """An advisory only. Compare work by this process tree, not utilization of the entire node."""
        limit = self.limit(r)
        if now - r.sampled < min(limit, 60):
            return
        r.sampled = now
        # The wrapper's watchdog and background input copy are not training.
        pids = {pid for pid, st in procs() if st[3] == r.sid and st[0] != "Z"} if r.sid else set()
        signature = []
        for pid in sorted(pids):
            st = C.proc_stat(pid)
            if not st:
                continue
            io = []
            try:
                with open(f"/proc/{pid}/io") as f:
                    io = [line for line in f if line.startswith(("rchar:", "wchar:"))]
            except OSError:
                pass
            signature.append((pid, st[19], st[11:15], io))
        for path in (self.task_log(r), r.outdir, os.path.join(r.outdir, proto.PROGRESS_FILE) if r.outdir else ""):
            if path:
                try:
                    signature.append(os.stat(path).st_mtime_ns)
                except OSError:
                    pass
        if signature != r.activity:
            r.active_at = now
        r.activity = signature
        if now - r.active_at >= limit and self.device == "gpu":
            rows = out_of(["nvidia-smi", "pmon", "-c", "1", "-s", "u"], timeout=3) or ""
            for line in rows.splitlines():
                f = line.split()
                if len(f) >= 4 and f[1].isdigit() and int(f[1]) in pids and f[3].isdigit() and int(f[3]):
                    r.active_at = now
                    break
        idle = r.active_at if now - r.active_at >= limit else None
        if idle and not r.idle_since:
            say(f"{r.key}: no observed activity for {int(now-idle)} seconds; keeping the task running")
        r.idle_since = idle

    # ---------- processes ----------
    def ended(self, r):
        """Whether run_task.sh exited (exit code in r.rc; None when another process reaped it during a handoff)."""
        if r.ended:
            return True
        if r.proc is not None:
            rc = r.proc.poll()
            if rc is None:
                return False
        else:
            try:
                p, st = os.waitpid(r.pid, os.WNOHANG)
                if p == 0:
                    return False
                rc = os.waitstatus_to_exitcode(st)
            except ChildProcessError:
                s = pstat(r.pid)
                if s and s[0] != "Z":
                    return False
                rc = None
        if rc is not None and rc < 0:
            rc = 128 - rc
        r.ended, r.rc = True, rc
        return True

    def sid_of(self, r):
        if r.sid:
            return
        if r.sid_fd is not None:
            try:
                raw = os.read(r.sid_fd, 64)
            except BlockingIOError:
                return  # startup pending; the worker must retain this slot and claim
            os.close(r.sid_fd)
            r.sid_fd = None
            if raw.strip().isdigit() and int(raw) > 1:
                r.sid = int(raw)
                return
        if r.ended:
            return
        # Older bundles handed over without a session id.
        for p, st in procs():
            if st[1] == r.pid and st[3] == p:
                r.sid = p
                return

    def alive(self, r):
        ended = self.ended(r)
        self.sid_of(r)
        return not ended or r.sid_fd is not None or session_alive(r.sid)

    def stop_tree(self, r, sig=signal.SIGTERM):
        """Signal the training's process group and session first, then run_task.sh and anything outside the session along the process tree."""
        self.sid_of(r)
        if isinstance(r.sid, int) and r.sid > 1:  # killpg(1) is kill(-1): every process of the account
            try:
                os.killpg(r.sid, sig)
            except OSError:
                pass
            subprocess.run(["pkill", f"-{sig.name[3:]}", "-s", str(r.sid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not r.ended:
            for p in tree(r.pid):
                kill(p, sig)

    def all_runs(self):
        return sorted(self.runs.values(), key=lambda r: r.detached)

    def let_go(self):
        for key, (token, _) in getattr(self, "pending_stopped", {}).items():
            if self.tq("release", key, "--lock-wait", "0", token=token, quiet=True):
                say(f"{key}: stopped but not released at shutdown; its original claim will expire")
        for r in self.all_runs():
            if r.why in ("lost", "lease-unconfirmed"):
                continue
            if not self.alive(r):
                if self.tq("release", r.key, "--lock-wait", "5", token=r.token) != 0:
                    say(f"{r.key} not released (cannot get the queue lock); once the claim expires someone else can take it")
            else:
                say(f"{r.key} still running after the force kill; not releasing (someone else can take it only after the claim expires)")

    def finish(self):
        self.mon_stop.set()
        for pname, f in self.hooks("on_exit"):
            self.guard(pname, "on_exit", f, self)

    def terminate(self, runs, wait, forced_wait, complain):
        """A stopped wrapper is not proof that its training session is gone."""
        def remaining():
            return [r for r in runs if self.alive(r)]

        def await_stop(secs):
            for _ in range(int(secs)):
                live = remaining()
                if not live:
                    return live
                time.sleep(1)
            return remaining()

        for r in runs:
            self.stop_tree(r)
        live = await_stop(wait)
        if live:
            say(complain)
            for r in live:
                self.stop_tree(r, signal.SIGKILL)
            live = await_stop(forced_wait)
        return live

    def settle_finished_before_shutdown(self):
        """Keep genuine exit outcomes separate from the jobs we are about to stop."""
        now = time.time()
        for r in self.all_runs():
            try:
                if not self.alive(r):
                    self.close_run(r, now)
            except Exception as e:  # one unreadable task must not stop shutdown for the remaining sessions
                say(f"{r.key}: could not settle its existing exit before shutdown: {type(e).__name__}")

    def shutdown(self, msg, rc):
        """Stop everything running, release what is confirmed stopped, run on_exit, then exit rc (whatever fails on the way)."""
        if self.stopping:
            return
        self.stopping = True
        try:
            for s in (signal.SIGTERM, signal.SIGINT):
                signal.signal(s, signal.SIG_IGN)
            say(msg)
            self.settle_finished_before_shutdown()
            self.terminate(self.all_runs(), self.TERM_WAIT, 3, f"did not stop within {self.TERM_WAIT} seconds; forcing")
            self.let_go()
        except Exception as e:  # noqa: BLE001
            say(f"!! stopping failed ({type(e).__name__}: {e}); tasks not released yet can be taken once their claim expires")
        finally:
            self.finish()
            sys.stdout.flush()
            os._exit(rc)

    def on_signal(self, *_):
        self.shutdown(f"got stop signal ({self.term_why}); stopping training and releasing tasks", self.term_rc)

    # ---------- stop a task (taskq.py stop) ----------
    def check_stops(self):
        n = False
        for pid, r in list(self.runs.items()):
            if r.detached or r.stalled or not os.path.exists(os.path.join(self.qdir, proto.QUEUE["stopped"], proto.safe(r.key))):
                continue
            say(f"{r.key} stopped (taskq.py stop); stopping training and releasing")
            if not self.terminate([r], self.STOP_WAIT, 1, f"{r.key} did not stop within {self.STOP_WAIT} seconds; forcing"):
                if self.tq("release", r.key, "--lock-wait", "0", token=r.token):
                    if r.token:
                        self.pending_stopped[r.key] = (r.token, time.monotonic() + 30)
                    else:
                        say(f"{r.key}: could not release an old claim without generation information")
                del self.runs[pid]
                n = True
            else:
                say(f"{r.key} still running after the force kill; treating it as unstoppable")
                r.stalled, r.why = r.stalled or time.time(), "stop"
        return n

    def retry_stopped(self):
        """Clear the stopped run's original lease without renewing it or blocking other runs."""
        now = time.monotonic()
        if not self.pending_stopped or now < self.stopped_retry_at:
            return
        self.stopped_retry_at = now + max(1, self.STOP_POLL)
        key = next(iter(self.pending_stopped))
        token, deadline = self.pending_stopped.pop(key)
        if now >= deadline:
            say(f"{key}: stopped but could not release its claim within 30s; the old claim will expire")
        elif self.tq("release", key, "--lock-wait", "0", token=token, quiet=True):
            # Rotate so one unreadable key cannot block every other stopped release.
            self.pending_stopped[key] = (token, deadline)

    def nap(self, secs=None):
        end = time.time() + (self.POLL if secs is None else secs)
        while True:
            d = end - time.time()
            if d <= 0:
                break
            if self.check_stops():
                return
            self.retry_stopped()
            time.sleep(min(d, self.STOP_POLL))
        self.check_stops()

    # ---------- GPU records ----------
    def nvsmi(self, *q, timeout=60):
        """common.gpu_query on this worker's GPUs (nvsel) → rows, or None when nvidia-smi cannot tell."""
        return C.gpu_query(*self.nvsel, *q, timeout=timeout)

    def monitor(self):
        while not self.mon_stop.is_set():
            rows = self.nvsmi("--query-gpu=timestamp,index,memory.used,memory.total,utilization.gpu", "--format=csv,noheader")
            if rows:
                try:
                    with open(self.gpucsv, "a") as f:
                        f.write("".join(", ".join(r) + "\n" for r in rows))
                except OSError:
                    pass
            self.mon_stop.wait(60)

    # ---------- starting training ----------
    def can_add(self):
        """→ (whether another task can be claimed, what blocks it); with training running the reason goes to why_not."""
        n = len(self.runs)
        self.why_not = ""
        if any(r.lease_unknown for r in self.runs.values()):
            self.why_not = "waiting for confirmation of an existing lease"
            return False, self.why_not
        if n >= self.slots:
            self.why_not = f"already {n} running"
            return False, self.why_not
        for pname, f in self.hooks("admit"):
            ok, why = self.guard(pname, "admit", f, self)
            if not ok:
                why = f"consumer plugin {pname}: admit failed"
            if why:
                if n:
                    self.why_not = why
                return False, why
        return True, None

    def start(self, out, jt):
        lines = (out.split("\n") + ["", "", ""])[:3]
        key, args, tok = lines
        for pname, f in self.hooks("before_start"):
            _, ready = self.guard(pname, "before_start", f, self)
            if ready is False:  # an explicit veto, not an optional hook's absent return
                say(f"{pname} is not ready; releasing {key} without starting it")
                self.tq("release", key, token=tok)
                self.later[key] = time.time() + self.POLL
                return
        V = proto.RUN_VARS
        env = dict(os.environ, **{V["key"]: key, V["jobtag"]: jt, V["part"]: "1", V["cpus"]: str(self.task_cpus)})
        for pname, f in self.hooks("env"):
            e = dict(env)  # a hook that fails half way leaves nothing behind
            if self.guard(pname, "env", f, self, e)[0]:
                env = e
        sys.stdout.flush()
        try:
            # run_task.sh (and spec.py from it) get the arguments on stdin, from a file only this account can read that is already
            # unlinked: the spec (tokens in vars) never goes on a command line, which every user of the node can read
            arg = json.dumps(shlex.split(args), ensure_ascii=False)
            with tempfile.TemporaryFile("w+", encoding="utf-8") as f, tempfile.TemporaryFile("w+", encoding="utf-8") as permit:
                f.write(arg)
                f.flush()
                f.seek(0)
                launch = dict(worker=self.W, token=tok)
                if control := getattr(self, "control_worker_id", None):
                    launch["control_worker_id"] = control
                json.dump(launch, permit)
                permit.flush()
                permit.seek(0)
                rd, wr = os.pipe()
                try:
                    os.set_blocking(rd, False)
                    env["TASKQ_SESSION_FD"] = str(wr)
                    env["TASKQ_LAUNCH_FD"] = str(permit.fileno())
                    proc = subprocess.Popen(["bash", RUN_TASK, "--stdin"], stdin=f, env=env, pass_fds=(wr, permit.fileno()))
                except BaseException:
                    os.close(rd)
                    raise
                finally:
                    os.close(wr)
        except (OSError, ValueError, TypeError) as e:  # TypeError: an env hook put in a value that is not a string
            say(f"!! {key}: cannot start run_task.sh ({type(e).__name__}: {e}); releasing and recording a failure")
            self.fail(key, f"cannot start run_task.sh: {type(e).__name__}: {e}", 0, token=tok)
            return
        r = Run(proc.pid, key, proc=proc, jtag=jt, token=tok)  # registered before anything else can fail: the run is always followed
        r.sid_fd = rd
        self.runs[proc.pid] = r
        self.changed = int(time.time())
        say(f"started {key} (pid {proc.pid})")  # the task name only: the spec does not go into logs either
        sh = out_of([PY, os.path.join(HERE, "spec.py"), "shell", "--stdin"], any_rc=True, input=arg) or ""
        out_var, safe_var, quiet_var = proto.SHELL_VARS["out"], proto.SHELL_VARS["safe"], proto.SHELL_VARS["quiet"]
        for ln in sh.split("\n"):
            m = re.match(rf"({out_var}|{safe_var}|{quiet_var})=(.*)$", ln)
            if m:
                try:
                    v = (shlex.split(m.group(2)) or [""])[0]
                except ValueError:
                    v = ""
                if m.group(1) == out_var:
                    r.outdir = v
                elif m.group(1) == quiet_var:
                    r.quiet = int(v) * 60 if v.isdigit() and int(v) > 0 else None
                elif v:
                    r.safe = v

    def claim(self, jt):
        now = time.time()
        self.later = {k: t for k, t in self.later.items() if t > now}
        res = ["--cpus", str(self.task_cpus)]
        # Pass the deadline privately, leaving worker-next arguments compatible
        # with an older queue. Zero permits only resumable or untimed work.
        env = dict(os.environ, TASKQ_ALLOC_END=str(int(self.end))) if getattr(self, "get_end", None) else None
        if self.mem_mb > 0:
            res += ["--mem-mb", str(self.mem_mb // self.slots)]
        if self.gpu_gb:
            res += ["--gpu-mem", str(self.gpu_gb)]
        cmd = [PY, TASKQ, "next", "--worker", self.W, *(["--log-tag", jt] if self.tag_each else []), "--envs", self.envs,
               "--device", self.device, *res, "--free-slots", "1", "--patience-until", str(self.t0 + self.PATIENCE),
               "--exclude", *self.excl, *self.later, *self.pending_missing, *getattr(self, "pending_stopped", {})]
        try:
            p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        except OSError as e:
            return 127, "", str(e)
        return p.returncode, p.stdout, p.stderr

    # ---------- bundle switch ----------
    def handoff(self):
        # "zomb" remains the disk/wire name read by previously installed workers.
        tasks = [{k: r.detached if k == "zomb" else getattr(r, k) for k in proto.HANDOFF_TASK} for r in self.all_runs()]
        return dict(v=proto.HANDOFF, t0=self.t0, changed=self.changed, excl=self.excl, later=self.later, fail_at=self.fail_at,
                    idle_since=0 if self.busy() else self.idle_since, tasks=tasks,
                    lease_seen={str(r.pid): r.lease_seen for r in self.all_runs()},
                    lease_unknown={str(r.pid): r.token for r in self.all_runs() if r.lease_unknown},
                    pending_missing=self.pending_missing,
                    pending_stopped=getattr(self, "pending_stopped", {}))

    def adopt(self):
        h = os.environ.pop("TASKQ_HANDOFF", None)
        if h:
            try:
                d = json.loads(h)
                if d.get("v") != proto.HANDOFF:
                    raise ValueError(f"version {d.get('v')}")
            except ValueError as e:
                say(f"!! cannot read the handoff ({e}); running tasks were not adopted, and once their claim expires someone else can take them")
                d = {}
            self.t0 = int(d.get("t0") or self.t0)
            self.changed = int(d.get("changed") or self.changed)
            self.excl = list(d.get("excl") or [])
            self.later = dict(d.get("later") or {})
            self.pending_missing = dict(d.get("pending_missing") or {})
            self.pending_stopped = dict(d.get("pending_stopped") or {})
            self.fail_at = list(d.get("fail_at") or [])
            s = int(d.get("idle_since") or 0)
            if self.t0 <= s <= time.time():
                self.idle_since = s
                say(f"idle time carried over: idle for {int(time.time()) - s} s")
            for t in d.get("tasks") or []:
                fields = {k: t.get(k) for k in proto.HANDOFF_TASK if k not in ("pid", "key", "zomb", "ended")}
                r = Run(int(t["pid"]), t["key"], **fields)
                r.ended = bool(t.get("ended"))
                r.detached = bool(t.get("zomb"))
                # Old workers did not send this optional field. Refresh immediately
                # and avoid assuming the whole lease is still available on failure.
                seen = (d.get("lease_seen") or {}).get(str(r.pid))
                if isinstance(seen, (int, float)) and 0 < seen <= time.monotonic():
                    r.lease_seen = seen
                else:
                    r.lease_seen = None
                pending = d.get("lease_unknown") or {}
                r.lease_unknown = str(r.pid) in pending and pending[str(r.pid)] == r.token
                self.runs[r.pid] = r
                say(f"{'following unstoppable' if r.detached else 'taking over'} {r.key} (pid {r.pid})")

    def selftest(self, core):
        try:
            r = subprocess.run([PY, os.path.join(core, "queue", "consume.py"), "--selftest"], stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, timeout=60)
        except (OSError, subprocess.SubprocessError) as e:
            return False, str(e)
        last = (r.stdout.strip().split("\n") or [""])[-1][:300]
        return r.returncode == 0, last or f"exit code {r.returncode}"

    def prepare_launcher(self, launcher, env):
        """Check and capture a modern launcher's actual interpreter environment without starting a worker."""
        try:
            with tempfile.TemporaryFile() as private:
                fd = private.fileno()
                p = subprocess.run(["bash", launcher, "--probe"], env=dict(env, TASKQ_PREFLIGHT_FD=str(fd)),
                                   pass_fds=(fd,), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=18)
                if p.returncode != 0:
                    return None
                private.seek(0)
                r = json.loads(private.read(512 * 1024))
            path, prepared = r["python"], r["env"]
            if not os.path.isabs(path) or not os.access(path, os.X_OK) or not isinstance(prepared, dict):
                return None
            if any(not isinstance(k, str) or not isinstance(v, str) for k, v in prepared.items()):
                return None
            prepared["TASKQ_CHECKED_WORKER_PY"] = path
            return prepared
        except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError):
            return None

    def switch(self, head):
        """The bundle changed: selftest the new bundle, exec its worker_start.sh when it passes and hand over the running tasks; False when it cannot switch."""
        if (getattr(self, "pending_stopped", {}) or any(r.sid_fd is not None for r in self.all_runs())
                or any(p.poll() is None for p in getattr(self,"_queue_children",()))):
            return False  # preserve pending settlement, launch handshake and un-reaped queue probes
        target = self.bundle_cur()
        core = self.new_core(target) if target else None
        if not core:
            return False
        name = os.path.basename(target)
        env = worker_base_env(os.environ)
        launcher = os.path.join(core, "queue", "worker_start.sh")
        launch = ["bash", launcher]
        try:
            with open(launcher) as f:
                probe_aware = any(s.strip() == "# taskq-worker-preflight-v1" for s in f)
        except OSError:
            probe_aware = False
        if probe_aware:
            retry = getattr(self, "_launch_retry", None)
            if retry is None:
                self._launch_retry = retry = {}
            if time.monotonic() < retry.get(head, 0):
                return False
            prepared = self.prepare_launcher(launcher, env)
            if prepared is None:
                say(f"new bundle {name} could not validate its worker environment; staying on {self.commit}")
                retry.clear()
                retry[head] = time.monotonic() + 30
                return False
            retry.clear()
            env = prepared
            launch.append("--prepared")
        else:
            ok, why = self.selftest(core)
            if not ok:
                say(f"new bundle {name} failed its selftest ({why}); staying on {self.commit}")
                self.bad.add(head)
                return False
        if self.bundle_cur() != target:
            return False  # a different bundle was selected during selftest
        env["TASKQ_HANDOFF"] = json.dumps(self.handoff(), ensure_ascii=False)
        say("code updated")
        n = self.busy()
        say(f"switching to new code {name} and continuing" + (f" ({n} running handed to the new code)" if n else ""))
        sys.stdout.flush()
        try:
            os.execvpe("bash", launch, env)
        except OSError as e:
            say(f"!! cannot switch to new code ({e}); staying on {self.commit}")
            self.bad.add(head)
        return False

    # ---------- main loop ----------
    def reap(self, now):
        for r in self.all_runs():
            if r.detached:
                continue
            ended = self.ended(r)
            self.sid_of(r)
            if not ended or r.sid_fd is not None:
                continue
            live = session_state(r.sid)
            if live is False:
                self.close_run(r, now)
            elif live and not r.stalled:
                self.detach(r, now)
        for r in self.following():
            if not self.alive(r):
                self.close_run(r, now)
            elif r.stalled and now - r.stalled >= self.STOP_WAIT and (
                    not self.ended(r) or session_state(r.sid) is True):
                self.stop_tree(r, signal.SIGKILL)

    def close_run(self, r, now):
        del self.runs[r.pid]
        self.settle(r, now)

    def detach(self, r, now):
        # The wrapper is gone but the slot still owns a live training session.
        subprocess.run(["pkill", "-TERM", "-s", str(r.sid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if r.rc is None:
            say(f"{r.key} ended during the code switch (exit code not received) but training is still running: stopping it and releasing once it stops (not a failure); this job will not claim it again")
            r.why = "killed"
        else:
            say(f"{r.key}'s run_task.sh was killed ({signame(r.rc) or f'exit code {r.rc}'}), not by this worker, but training is still running: stopping it, then releasing and recording a failure; this job will not claim it again")
            r.why = "signal"
        r.stalled = now
        self.follow(r)

    def follow(self, r):
        r.detached = True
        self.runs[r.pid] = self.runs.pop(r.pid)
        self.exclude(r.key)

    def settle(self, r, now):
        """A session is gone; only its still-owned lease may change."""
        rc, key, sig = r.rc, r.key, signame(r.rc) if r.rc is not None else None
        stopped = f"unstoppable {key} finally stopped" if r.detached else f"{key} stopped"
        reason = None
        if r.why in ("lost", "lease-unconfirmed"):
            say(f"{stopped} (the claim is no longer this job's; not releasing)")
            return
        if r.detached and r.why == "signal":
            sig = sig or "a signal"
            say(f"{key} finally stopped; releasing and recording a failure (its run_task.sh was killed by {sig}, not by this worker)")
            reason = f"run_task.sh killed by {sig} while training ran, not stopped by the worker"
        elif r.detached or r.stalled:
            say(f"{stopped}; releasing")
        elif rc is None:
            say(f"{key} ended during the code switch and its exit code was not received: releasing (not a failure)")
        elif rc == X["run_done"]:
            say(f"done {key}")
        elif rc == X["run_missing"]:
            say(f"{key} has missing inputs and did not start; releasing and recording missing inputs (not a failure, not claimed until they are there)")
            self.record_missing(key, r.token)
            return
        elif rc == X["run_unreadable"]:
            say(f"{key}: input or result check could not complete; releasing (not a training failure), this job can claim it again in {proto.span(proto.UNREADABLE_WAIT)}")
            self.tq("release", key, token=r.token)
            self.later[key] = time.time() + proto.UNREADABLE_WAIT
            return
        elif rc == X["run_not_done"]:
            say(f"{key} command ended normally but training is not done; releasing and recording a failure")
            reason = "exit code 0 but not done"
        elif sig:
            say(f"{key} was killed by {sig} (run_task.sh exit code {rc}), not stopped by this worker (an out-of-memory killer, an admin, ...); releasing and recording a failure")
            reason = f"killed by {sig} (exit code {rc}), not stopped by the worker"
        else:
            say(f"{key} training failed (run_task.sh exit code {rc}); releasing and recording a failure")
            reason = f"exit code {rc}"
            if rc == X["run_bad"]:
                last = next((line for line in reversed(C.tail_lines(self.task_log(r))) if line), "")
                if last:
                    reason += (": " + re.sub(r"^[-0-9: ]*", "", last))[:300]
        if reason:
            self.fail(key, reason, now - r.started, r)
        else:
            self.tq("release", key, token=r.token)

    def watch_runs(self, now):
        for r in self.all_runs():
            if r.detached:
                continue
            if r.stalled:
                if now - r.stalled >= self.GIVEUP:
                    say(f"{r.key} has not stopped for {self.GIVEUP} seconds (likely stuck in I/O); holding its slot, still heartbeating, releasing once it stops")
                    self.follow(r)
                elif now - r.stalled >= self.GIVEUP // 3:
                    self.stop_tree(r, signal.SIGKILL)
                continue
            self.check_activity(r, now)

    def beat(self, now):
        ttl = num("TASKQ_STALE_BEAT", proto.STALE_BEAT)
        reserve = min(ttl / 2, self.TERM_WAIT + self.POLL + 5)
        runs = [r for r in self.all_runs() if r.why not in ("lost", "lease-unconfirmed")]
        todo = sorted(runs, key=lambda r: r.lease_seen if r.lease_seen is not None else float("-inf"))
        for r in todo:
            # A bounded probe may not wait beyond a known lease's stop margin.
            # Older handoffs with no observed renewal get one short initial probe.
            now_mono = time.monotonic()
            stop_at = r.lease_seen + ttl - reserve if r.lease_seen is not None else None
            left = stop_at - now_mono if stop_at is not None else min(ttl / 8, 5)
            # Scheduler polling can be much faster than starting and loading the
            # isolated queue CLI. Keep a separate bounded I/O budget per probe.
            budget = min(5, max(2, self.POLL))
            rc = (self.tq("beat", r.key, "--strict", "--idle-since", str(r.idle_since or 0), quiet=True,
                          token=r.token, timeout=min(budget, left))
                  if left > 0 else X["timeout"])
            if rc == 0 and (stop_at is None or time.monotonic() <= stop_at):
                # The child may have written the record well before it exited.
                # Its start is the conservative lower bound on renewal time.
                r.lease_seen, r.lease_unknown = now_mono, False
                continue
            if rc != X["lost"]:
                r.lease_unknown = True
                if stop_at is not None and time.monotonic() < stop_at:
                    continue
                r.why = "lease-unconfirmed"
                say(f"{r.key}: lease renewal unconfirmed before expiry; stopping without releasing")
            else:
                r.why = "lost"
                say(f"{r.key}: claim is no longer this job's (taken over after expiry, or gone); stopping this training and not releasing")
            self.exclude(r.key)
            r.stalled = r.stalled or now
            self.stop_tree(r)
        if self.bundle_cur():
            self.touch_repo()

    def run(self):
        """The main loop. Anything unexpected in it goes through the normal shutdown path (stop the runs, release what is confirmed
        stopped, on_exit) and exits 1, instead of dying with claims held and training left unattended."""
        try:
            return self.loop()
        except BaseException as e:  # noqa: BLE001
            traceback.print_exc(file=sys.stdout)
            self.shutdown(f"!! worker error ({type(e).__name__}: {e}); stopping training and releasing tasks", 1)
            raise  # only when already shutting down (shutdown exits)

    def loop(self):
        if self.get_end:
            self.end = self.end_of()
        lim = time.strftime("%F %T", time.localtime(self.end)) if self.end else self.end_text
        say(f"task queue worker ({self.device}): job {self.W} @ {self.host}, at most {self.slots} at once, CPU {self.ncpu}, "
            f"memory {self.mem_mb}M ({self.task_cpus} CPUs per training), envs {self.envs}, time limit {lim}, code {self.commit}")
        self.gpu_gb = None
        if self.device == "gpu":
            for r in self.nvsmi("--query-gpu=index,name,memory.total", "--format=csv,noheader") or []:
                print(", ".join(r), flush=True)
            threading.Thread(target=self.monitor, daemon=True).start()
            memory = C.gpu_memory(self.nvsel)
            if memory:
                self.gpu_gb = (min(total for _, total in memory.values()) + 512) // 1024
        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)
        last_beat = time.monotonic() if not self.runs else float("-inf")
        err_since = 0
        self.idle_since = self.idle_since or int(time.time())
        last_why = ""
        while True:
            now = time.time()
            self.reap(now)
            now = time.time()
            self.watch_runs(now)
            if not self.end:
                self.end = self.end_of()
            ttl = num("TASKQ_STALE_BEAT", proto.STALE_BEAT)
            interval = min(self.BEAT, ttl / 4)
            if any(r.lease_unknown for r in self.runs.values()):
                interval = min(interval, self.POLL)
            if time.monotonic() - last_beat >= interval:
                self.beat(now)
                last_beat = time.monotonic()
            self.retry_missing()
            self.retry_stopped()
            for pname, f in self.hooks("tick"):
                self.guard(pname, "tick", f, self)
            head = self.head_now()
            changed = self.code_changed(head)
            why, tried = None, False
            self.own_fails()
            while self.left() > self.MIN_LEFT and self.own < self.MAX_OWN_FAIL:
                ok, block = self.can_add()
                if not ok:
                    if not self.busy():
                        why, self.blocked = "admit", block
                    break
                if changed:
                    self.switch(head)
                    changed = self.code_changed(head)
                    if head in self.bad:
                        # A rejected bundle's selftest can outlast the idle timeout.
                        # Recheck admission on the current code before deciding to exit.
                        continue
                    break
                tried = True
                jt = f"{self.W}-{time.strftime('%Y%m%d%H%M%S')}" if self.tag_each else self.W  # several workers on one machine starting in the same minute do not collide
                rc, out, err = self.claim(jt)
                if rc == X["next_ok"]:
                    err_since = 0
                    self.start(out, jt)
                    continue
                if rc in (X["nothing"], X["wait"], X["paused"]):
                    err_since = 0
                    why = {X["nothing"]: "nothing", X["wait"]: "wait", X["paused"]: "paused"}[rc]
                    break
                self.err = (err.strip().split("\n") or [""])[-1]
                if not err_since:
                    err_since = now
                    say(f"queue error (taskq.py exit code {rc}: {self.err}); retrying every round")
                why = "error"
                break
            if not tried:
                err_since = 0
            if self.why_not and self.why_not != last_why:
                say(f"not adding more training: {self.why_not}")
            last_why = self.why_not
            if self.busy():
                self.idle_since = 0
            else:
                self.idle_since = self.idle_since or int(now)
                if changed and self.new_core():
                    self.switch(head)
                    changed = self.code_changed(head)
                d = self.idle_wait(why, time.time(), err_since)  # claiming can block; do not wait again on an expired idle timer
                if d is None and self.runs:
                    d = self.POLL  # a plugin cannot give a live session's slot back
                if d is None:
                    break
                self.nap(d)
                continue
            self.nap()
        self.let_go()
        self.finish()
        sys.stdout.flush()
        return 0


def selftest():
    plugin_list()
    for s in ("run_task.sh", "worker_start.sh"):
        subprocess.run(["bash", "-n", os.path.join(HERE, s)], check=True)
    for s in ("taskq.py", "spec.py"):
        with open(os.path.join(HERE, s)) as f:
            compile(f.read(), s, "exec")
    w = Worker.__new__(Worker)
    w.t0 = w.changed = 1
    w.excl, w.later, w.fail_at, w.idle_since, w.pending_missing = ["a/c"], {}, [], 0, {"a/d": "u"}
    w.runs = {1: Run(1, "a/b", sid=2, why="stall", token="t")}
    w.runs[1].lease_unknown = True
    w.pending_stopped = {"a/z": {"status": "test"}}
    h = json.loads(json.dumps(w.handoff()))
    assert set(h) == set(proto.HANDOFF_TOP), "worker handoff fields differ from the protocol"
    assert set(h["tasks"][0]) == set(proto.HANDOFF_TASK) and h["tasks"][0]["token"] == "t"
    assert h["lease_unknown"] == {"1": "t"} and h["pending_stopped"] == w.pending_stopped
    print("selftest passed")
    return 0


def main(argv):
    if argv[:1] == ["--selftest"]:
        try:
            return selftest()
        except Exception as e:  # noqa: BLE001
            print(f"selftest failed: {type(e).__name__}: {e}")
            return 1
    return Worker().run()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

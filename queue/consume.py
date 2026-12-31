#!/usr/bin/env python3
"""Task queue consumer (worker): claim tasks from the queue, start run_task.sh, collect exit codes, heartbeat, stop and release.
Slurm and resident workers share the drain, GPU admission and pad policies in queue/consumers/.

    python3 consume.py              (worker_start.sh → here)
    python3 consume.py --dry-read PID   worker_start.sh --probe: this bundle's verdict on the handoff on stdin
"""
from collections import namedtuple
from contextlib import contextmanager
import hashlib
import json
import math
import os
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
from common import session_state  # noqa: E402
import proto  # noqa: E402
from consumers import drain, gpu_busy, gpu_pad, gpu_share, resident, slurm  # noqa: E402
import spec  # noqa: E402

CORE = cfg.CORE
X = proto.EXIT
PY = sys.executable or "python3"
TASKQ = os.path.join(HERE, "taskq.py")
RUN_TASK = os.path.join(HERE, "run_task.sh")
CURRENT = os.path.basename(proto.ROOT["current"])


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


def out_of(cmd, timeout=60):
    try:
        r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 else None


def _pst(st):
    return st[0], int(st[1]), int(st[2]), int(st[3])


def procs():
    return ((p, _pst(st)) for p, st in C.proc_scan())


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
    for path, _, v2 in C.memory_groups(proc, root) or ():
        p = os.path.join(path, "memory.events" if v2 else "memory.oom_control")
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


def worker_base_env(env):
    """Restore the recorded cold-launch context, including for a rollback to an older launcher."""
    out = dict(env)
    prefix = "TASKQ_WORKER_ORIGIN_"
    if out.get("TASKQ_WORKER_ORIGIN") != "1" or not out.get(prefix + "PATH"):
        return None
    for key in proto.WORKER_ORIGIN_KEYS:
        if prefix + key in out:
            out[key] = out[prefix + key]
        else:
            out.pop(key, None)
    return out


class HandoffError(ValueError):
    pass


WHYS = ("", "stop", "shutdown", "killed", "signal", "lost", "lease-unconfirmed")


def _fields(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise HandoffError(f"field {k} appears twice")
        d[k] = v
    return d


def _num(x, lo=0, hi=float("inf")):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and lo <= x <= hi


def _pid(x):
    return type(x) is int and 1 < x < 2**31


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def valid_birth(sid, start):
    if sid is None:
        return start is None
    return start == "" or isinstance(start, str) and start.isascii() and start.isdecimal() and not start.startswith("0")


def decode_handoff(text):
    """The one reading of a bundle-switch handoff: the whole document checked, or HandoffError naming the first fault (never a value)."""
    try:
        d = json.loads(text, object_pairs_hook=_fields)
    except HandoffError:
        raise
    except (ValueError, TypeError):
        raise HandoffError("not JSON") from None
    if not isinstance(d, dict) or type(d.get("v")) is not int or d["v"] != proto.HANDOFF:
        raise HandoffError(f"not version {proto.HANDOFF}")
    top = set(proto.HANDOFF_TOP)
    if set(d) != top:
        raise HandoffError("its fields differ from the protocol")
    if d["pending_missing"] != {} or d["pending_stopped"] != {}:
        raise HandoffError("it carries unsettled exits")
    now, mono = time.time() + 5, time.monotonic()
    tasks = d["tasks"]
    if not isinstance(tasks, list) or type(d["n"]) is not int or d["n"] != len(tasks):
        raise HandoffError("its task list is incomplete")
    for f, good in (("t0", type(d["t0"]) is int and 0 < d["t0"] <= now), ("changed", type(d["changed"]) is int and d["changed"] >= 0),
                    ("idle_since", type(d["idle_since"]) is int and d["idle_since"] >= 0),
                    ("excl", isinstance(d["excl"], list) and all(isinstance(k, str) for k in d["excl"])),
                    ("later", isinstance(d["later"], dict) and all(_num(t) for t in d["later"].values())),
                    ("fail_at", isinstance(d["fail_at"], list) and all(_num(t, 0, now) for t in d["fail_at"])),
                    ("lease_seen", isinstance(d["lease_seen"], dict) and all(_num(t, 1e-9, mono) for t in d["lease_seen"].values())),
                    ("lease_unknown", isinstance(d["lease_unknown"], dict))):
        if not good:
            raise HandoffError(f"bad {f}")
    pids, sids, keys = set(), set(), set()
    for i, t in enumerate(tasks):
        if not isinstance(t, dict) or set(t) != set(proto.HANDOFF_TASK):
            raise HandoffError(f"task {i}: its fields differ from the protocol")
        for f, good in (("pid", _pid(t["pid"]) and t["pid"] not in pids),
                        ("key", isinstance(t["key"], str) and not spec.bad_key(t["key"]) and t["key"] not in keys),
                        ("token", isinstance(t["token"], str) and t["token"] and not any(c.isspace() for c in t["token"])),
                        ("started", _num(t["started"], 1e-9, now)), ("stalled", t["stalled"] is None or _num(t["stalled"], 1e-9, now)),
                        ("outdir", isinstance(t["outdir"], str)), ("safe", isinstance(t["safe"], str)), ("jtag", isinstance(t["jtag"], str)),
                        ("why", t["why"] in WHYS), ("sid", t["sid"] is None or (_pid(t["sid"]) and t["sid"] not in sids)),
                        ("session_start", valid_birth(t["sid"], t["session_start"])),
                        ("zomb", type(t["zomb"]) is bool), ("ended", type(t["ended"]) is bool and (t["zomb"] or not t["ended"])),
                        ("ooms", t["ooms"] is None or (type(t["ooms"]) is int and t["ooms"] >= 0)),
                        ("quiet", t["quiet"] in (None, False) or _num(t["quiet"]))):
            if not good:
                raise HandoffError(f"task {i}: bad {f}")
        pids.add(t["pid"])
        keys.add(t["key"])
        sids.add(t["sid"])
    by_pid = {str(t["pid"]): t["token"] for t in tasks}
    if set(d["lease_seen"]) != set(by_pid):
        raise HandoffError("its lease records differ from its tasks")
    if any(by_pid.get(p) != tok for p, tok in d["lease_unknown"].items()):
        raise HandoffError("an unconfirmed lease names no task")
    return d


def check_identity(tasks, owner):
    """Every wrapper still running must be a child of owner, the process that will supervise it."""
    for t in tasks:
        st = None if t["ended"] else C.proc_stat(t["pid"])
        if not t["ended"] and (not st or int(st[1]) != owner):
            raise HandoffError(f"{t['key']}: its run_task.sh is not this worker's child")


def dry_read(text, owner):
    """A new bundle's verdict on a handoff before the old process execs it: {"n", "digest"} or {"error"}; it changes nothing."""
    try:
        d = decode_handoff(text)
        check_identity(d["tasks"], owner)
    except HandoffError as e:
        return {"error": str(e)[:300]}
    return {"n": len(d["tasks"]), "digest": digest(text)}


def can_probe(path):
    try:
        with open(path) as f:
            return any(s.strip() == "# taskq-worker-preflight-v2" for s in f)
    except (OSError, UnicodeError):
        return False


Occupancy = namedtuple("Occupancy", "held cleaning settling")


class Run:
    """One claim: its lease and token from the claim reply on, then the run_task.sh and the training it started. It settles once."""

    def __init__(self, pid, key, proc=None, started=None, outdir="", safe="", jtag="", stop_requested_at=None, why="", sid=None, ooms=None, quiet=None, token=None):
        self.pid, self.key, self.proc, self.quiet, self.token = pid, key, proc, quiet, token or None
        self.ooms = ooms if ooms is not None else oom_kills()
        self.started = started if started is not None else time.time()
        self.outdir, self.safe, self.jtag = outdir or "", safe or proto.safe(key), jtag or ""
        self.stop_requested_at, self.why, self.sid = stop_requested_at, why or "", sid
        self.session_start = None
        self.ended, self.rc, self.detached = False, None, False
        self.bad_session = False
        self.sid_fd = None  # pending launch, never handed to new code
        self.activity, self.sampled, self.idle_since = None, 0, None
        self.active_at = self.started
        self.lease_seen, self.lease_unknown = time.monotonic(), False
        self.frozen, self.unstarted, self.settled = None, None, False
        self.stop_mono = self.kill_at = self.signalled = None
        self.kill_sent, self.lost, self.stop_first, self.unreadable = 0, "", False, False


def claiming(gate, full, busy):
    """The worker's own verdict on whether it takes new work now → (flag, why not): a gate stops it unless the gate only says its
    running work holds all its slots (full)."""
    return (True, None) if gate is None or full and busy else (False, gate)


class Worker:
    deferring = termination_pending = False
    claim_state = (None, None)
    can_replace = False
    replace_refused = None
    successor = None

    def __init__(self):
        self.t0 = int(time.time())
        self.repo = cfg.REPO
        self.qdir = os.environ.get("TASKQ_DIR") or cfg.state("taskq")
        self.device = os.environ.get(proto.RUN_VARS["device"]) or "gpu"
        self.W = os.environ.get(proto.RUN_VARS["worker"], "")
        self.host = socket.gethostname().split(".")[0]
        self.data = cfg.data_dir()
        os.environ["TASKQ_DATA"] = self.data
        self.envs = ""
        self.mem_mb = self.mem_alloc = self.gpu_gb = None
        self.slots = 1
        self.end, self.end_text, self.get_end = 0, "none", None
        cards = C.gpu_ids(os.environ.get("CUDA_VISIBLE_DEVICES", ""))
        self.nvsel = ["-i", ",".join(cards)] if cards else []
        self.tag_each = False
        self.gpu_fill = False
        self.term_rc, self.term_why = 0, "its job was stopped"
        self.pad_base = gpu_pad.pad_base() if self.device == "gpu" else None
        self.gpu_wait, self.gpu_quiet, self.gpu_samples, self.gpu_mem = None, None, (), None
        self.usage_due, self.usage_ticks, self.usage_at = 0, {}, None
        self.refused, self.scanned, self.gate, self.said_gate, self.said_cleaning = None, None, None, None, []
        for name, default in proto.WORK_LIMITS.items():
            setattr(self, name, num("TASKQ_" + name, default))
        self.PATIENCE = num("TASKQ_PATIENCE", 0 if self.device == "cpu" else 1200)
        self.MAX_OWN_FAIL = float("inf")
        self.runs = {}
        self.later, self.excl, self.fail_at = {}, [], []
        self.pending_exits, self.exit_retry_at = {}, 0
        self.changed = self.t0
        self.own = 0
        self.err = ""
        self.stopping = False
        self.hold_until, self.held, self.held_since = {}, None, None
        self.mon_stop = threading.Event()
        self.backend = slurm if os.environ.get("SLURM_JOB_ID") else resident
        self.setup_error = None
        self.configure()
        if not self.W:
            print(f"set {proto.RUN_VARS['worker']} (a worker in machines.py in the config dir)", file=sys.stderr)
            sys.exit(1)
        self.logdir = os.path.join(self.data, proto.WORKER_LOGS)
        os.makedirs(self.logdir, exist_ok=True)
        self.gpucsv = os.path.join(self.logdir, proto.WORKER_GPU_LOG.format(self.W))
        self.commit = os.path.basename(os.path.realpath(self.repo))
        # Start the idle clock only on cold start. A handoff may restore zero
        # when the last run ended just before the switch, before the next claim.
        self.idle_since = self.t0
        if self.bundle_cur():
            self.touch_repo()
        self.adopt()

    # ---------- machine table, code ----------
    def configure(self):
        """A failed setup blocks new work, including after a handoff, but never prevents supervision."""
        try:
            self.ncpu = len(os.sched_getaffinity(0))
        except (AttributeError, OSError):
            self.ncpu = os.cpu_count() or 1
        try:
            self.backend.setup(self)
            if self.slots < 1:
                raise ValueError("invalid worker slots")
        except Exception as e:  # noqa: BLE001
            msg = f"cannot configure worker ({type(e).__name__}: {e})"
            if self.setup_error != msg:
                say(f"!! {msg}; waiting before claiming")
            self.setup_error, self.slots = msg, 1
        else:
            self.setup_error = None
        if self.device == "cpu":
            self.slots = 1
        self.task_cpus = C.slot_cpus(self.ncpu, self.slots)

    def table_worker(self, pick):
        """Read one resident worker or Slurm jobs entry and its machine's environments."""
        m = cfg.mtab()
        name = m.whoami()
        self.gpu_fill = bool(m.machine(name).get("gpu_fill"))
        self.envs = os.environ.get("TASKQ_ENVS") or ",".join(m.machine(name)["envs"])
        for row in m.workers(name):
            if pick(row):
                return row
        raise ValueError(f"no matching worker on {name}")

    def bundle_cur(self):
        c = os.path.join(os.path.dirname(self.repo), CURRENT)
        return os.path.realpath(c) if os.path.islink(c) else None

    def new_core(self, cur):
        rel = os.path.relpath(CORE, self.repo) if CORE.startswith(self.repo.rstrip("/") + "/") else ""
        c = os.path.normpath(os.path.join(cur, rel))
        return c if os.path.isfile(os.path.join(c, "queue", "worker_start.sh")) else None

    def code_changed(self, head):
        return bool(head and head != os.path.realpath(self.repo))

    def touch_repo(self):
        try:
            os.utime(self.repo)
        except OSError:
            pass

    def end_of(self):
        """The Slurm allocation deadline, or zero to check again next round."""
        try:
            return self.get_end(self) if self.get_end else 0
        except (OSError, ValueError, OverflowError):
            return 0

    def idle_wait(self, why, now, err_since):
        try:
            return self.backend.idle(self, why, now, self.idle_since, err_since)
        except Exception as e:  # noqa: BLE001
            say(f"!! cannot determine idle timeout ({e})")
            return self.POLL if self.runs or now - self.idle_since < self.IDLE_MAX else None

    def say(self, msg):
        say(msg)

    def busy(self):
        if getattr(self, "gpu_busy", None) is None:
            self.gpu_busy = gpu_busy.Manager(self, os.environ.get("TASKQ_GPU_BUSY_SCRIPT") or os.path.join(HERE, "gpu_busy.py"))
        return self.gpu_busy

    def occupancy(self):
        """The one reading of what this worker holds. Every Run keeps its slot until its session is verified clear, a session left
        after its wrapper is cleaning, and results still being delivered (settling) hold no slot but keep their key excluded."""
        runs = self.runs.values()
        return Occupancy(sorted(r.key for r in runs), sorted(r.key for r in runs if r.detached), sorted(self.pending_exits))

    def left(self):
        return 999999 if not self.end else self.end - time.time()

    # ---------- queue ----------
    def tq(self, c, key, *args, quiet=False, token=None, timeout=None):
        cmd = [PY, TASKQ, c, "--worker", self.W, *(["--token", "-"] if token else []), *args, "--", key]  # -- : a name is never an option
        sys.stdout.flush()
        child_out = subprocess.DEVNULL if quiet else None
        if timeout is None:
            timeout = 5
            if self.runs and not getattr(self, "stopping", False):
                if self.termination_pending:
                    return X["timeout"]  # signal live tasks first, then settle at shutdown
                timeout = min(timeout, getattr(self, "next_beat", float("inf")) - time.monotonic())
            if timeout <= 0:
                return X["timeout"]
        pending = {p: op for p, op in getattr(self, "_queue_children", {}).items() if p.poll() is None}
        self._queue_children = pending
        if (c, key) in pending.values():
            return X["timeout"]
        try:
            p = subprocess.Popen(cmd, stdout=child_out, stdin=subprocess.PIPE if token else None)
            if token:
                try:
                    p.stdin.write(f"{token}\n".encode())
                    p.stdin.close()
                except OSError:
                    pass
            try:
                return p.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    p.kill()
                except ProcessLookupError:
                    pass
                if p.poll() is None:
                    pending[p] = c, key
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

    def write_exit(self, key, token, cmd, args, quiet=False):
        """Only the original token may settle. Both commands check it under the queue lock; never renew a finished run."""
        if not token:
            say(f"{key}: no lease token; leaving the old claim to expire")
            return True
        options = ("--lock-wait", "0") if cmd == "release" else ("--why", f"job {self.W} checked before start")
        rc = self.tq(cmd, key, *args, *options, token=token, quiet=quiet)
        return rc in (0, X["lost"]) or (cmd == "missing" and rc == 1)

    def record_exit(self, cmd, key, *args, token):
        if not self.write_exit(key, token, cmd, args):
            self.pending_exits[key] = token, time.monotonic() + 30, cmd, args
            say(f"{key}: could not confirm {cmd}; retrying with the original lease")

    def retry_exits(self, final=False):
        """Rotate uncertain outcomes so one slow queue key cannot hold up the others."""
        now = time.monotonic()
        if not self.pending_exits or (not final and now < self.exit_retry_at):
            return
        self.exit_retry_at = now + max(1, self.STOP_POLL)
        for key in list(self.pending_exits):
            token, deadline, cmd, args = self.pending_exits[key]
            expired = now >= deadline
            done = not expired and self.write_exit(key, token, cmd, args, quiet=True)
            pending = self.pending_exits.pop(key)
            if not done and (expired or final):
                say(f"{key}: could not confirm {cmd}; the original claim will expire")
                self.exclude(key)
            elif not done:
                self.pending_exits[key] = pending
            if not final and not expired:
                break

    def fail(self, key, why, ran, r):
        self.record_exit("release", key, "--failed", proto.log_line(why) + self.oom_note(r), token=r.token)
        if ran >= self.EARLY_FAIL:
            return
        self.fail_at.append(time.time())
        self.own_fails()
        if self.own >= self.MAX_OWN_FAIL:
            say(f"{self.own} tasks failed shortly after starting on this job within {self.FAIL_WINDOW // 60} minutes; not claiming new ones (likely a problem on this node or its env)")

    def task_log(self, r):
        return os.path.join(self.data, proto.task_log(r.key, r.jtag or self.W))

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
        if r.ended or r.pid is None:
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
                # exec preserves parenthood. A non-child with this pid is a
                # different process. Only the separate session can remain ours.
                rc = None
        if rc is not None and rc < 0:
            rc = 128 - rc
        r.ended, r.rc = True, rc
        return True

    def sid_of(self, r):
        """Read the training session's number and check what it names now -> True only when verified: its leader is present with
        the birth recorded at launch, or gone (then only members of that session can hold the number). A failed or short read, or a
        leader whose birth was never recorded, leaves the session unverified: kept, never signalled, never taken as cleared. A number
        seen reused proves the old session empty and is dropped."""
        if r.sid_fd is not None:
            try:
                raw = os.read(r.sid_fd, 64)
            except OSError:
                return False  # startup pending or temporarily unreadable
            os.close(r.sid_fd)
            r.sid_fd = None
            if raw:  # EOF without publication means the launcher aborted before user code.
                fields = raw.split()
                if (len(fields) != 2 or not raw.endswith(b"\n") or not fields[0].isdigit() or int(fields[0]) <= 1
                        or not fields[1].isdigit() or fields[1].startswith(b"0")):
                    r.bad_session = True
                    say(f"!! {r.key}: invalid session identity, keeping lease and slot")
                    return False
                r.sid, r.session_start = int(fields[0]), fields[1].decode()
        if not r.sid or not valid_birth(r.sid, r.session_start):
            return False
        try:
            st = C.proc_stat(r.sid, strict=True)
        except (OSError, ValueError):
            return False
        if st is None:
            r.session_start = ""
        elif not st[3].isdigit() or not st[19] or not valid_birth(r.sid, st[19]):
            return False
        elif int(st[3]) != r.sid or r.session_start != st[19]:
            r.sid = r.session_start = None
            return False
        return True

    def state(self, r):
        """The one reading of exit evidence: True while run_task.sh runs or its session lives, False once both are verified gone,
        None while that cannot be verified (the slot stays occupied and supervised)."""
        with self.defer_shutdown():
            ended = self.ended(r)
            verified = self.sid_of(r)
        if not ended:
            return True
        if r.pid is None:
            return False
        if r.sid_fd is not None or r.bad_session or r.sid and not verified:
            return None
        return session_state(r.sid)

    def stop_tree(self, r, sig=signal.SIGTERM):
        """Signal the training's process group and session first, then run_task.sh and anything outside the session along the process tree."""
        with self.defer_shutdown():
            self.ended(r)
            verified = self.sid_of(r)
        if verified and r.sid > 1 and r.sid != os.getsid(0):
            try:
                os.killpg(r.sid, sig)
            except OSError:
                pass
            subprocess.run(["pkill", f"-{sig.name[3:]}", "-s", str(r.sid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not r.ended and r.pid and r.pid > 1:
            for p in tree(r.pid):
                kill(p, sig)

    def all_runs(self):
        return sorted(self.runs.values(), key=lambda r: r.detached)

    def finish(self):
        self.busy().stop()
        self.mon_stop.set()
        for path in (self.usage_file(), proto.replacement_path(self.qdir, self.W)):
            try:
                os.unlink(path)
            except OSError:
                pass

    def note_refused(self, rc, err):
        """The claim scan's result for the usage report: its most common refusal (said when it changes) and its time; unknown when
        the queue could not be scanned."""
        if rc == X["next_ok"]:
            self.refused, self.scanned = {}, int(time.time())
            return
        if rc != X["nothing"]:
            if rc != X["wait"] and err:
                self.refused = None
            return
        self.scanned = int(time.time())
        line = next((ln for ln in reversed((err or "").splitlines()) if ln.startswith(proto.NEXT_REFUSED)), None)
        try:
            counts = json.loads(line[len(proto.NEXT_REFUSED):]) if line else {}
        except ValueError:
            counts = None
        if not isinstance(counts, dict) or not all(c in proto.MISFIT and type(n) is int for c, n in counts.items()):
            return
        top = dict(zip(("code", "n"), max(counts.items(), key=lambda kv: (kv[1], kv[0])))) if counts else {}
        if top and top.get("code") != (self.refused or {}).get("code"):
            say(f"nothing to claim: {top['n']} task{'s' if top['n'] > 1 else ''} {proto.MISFIT[top['code']]} this worker")
        self.refused = top

    # ---------- usage report (proto.QUEUE["usage"]) ----------
    def usage_file(self):
        return os.path.join(self.qdir, proto.QUEUE["usage"], proto.safe(self.W) + ".json")

    def cpu_ticks(self):
        """{pid: CPU ticks} of this worker, its descendants and its tasks' sessions, and their resident memory in bytes."""
        stats = dict(C.proc_scan())
        kids, sessions = {}, {r.sid for r in self.runs.values() if isinstance(r.sid, int) and r.sid > 1}
        for p, st in stats.items():
            kids.setdefault(int(st[1]), []).append(p)
        roots = [os.getpid(), *(r.pid for r in self.runs.values() if r.pid)]
        todo, mine = roots + [p for p, st in stats.items() if int(st[3]) in sessions], set()
        while todo:
            p = todo.pop()
            if p not in mine:
                mine.add(p)
                todo.extend(kids.get(p, ()))
        ticks, rss, page = {}, 0, os.sysconf("SC_PAGE_SIZE")
        for p in mine:
            if st := stats.get(p):
                ticks[p] = int(st[11]) + int(st[12])
                rss += int(st[21]) * page
        return ticks, rss

    def report_usage(self):
        if time.monotonic() < self.usage_due:
            return
        self.usage_due = time.monotonic() + proto.WORKER_USAGE_EVERY
        try:
            ticks, rss = self.cpu_ticks()
        except (OSError, ValueError, IndexError):
            ticks, rss = None, None
        now, cpu = time.time(), None
        if ticks is not None and self.usage_at:
            used = sum(t - self.usage_ticks.get(p, 0) for p, t in ticks.items() if t >= self.usage_ticks.get(p, 0))
            cpu = round(100 * used / os.sysconf("SC_CLK_TCK") / max(now - self.usage_at, 1) / max(self.ncpu, 1), 1)
        self.usage_ticks, self.usage_at = ticks or {}, now
        recent, occ = self.gpu_samples[-1][1] if self.gpu_samples else {}, self.occupancy()
        report = dict(worker=self.W, host=self.host, gpus=os.environ.get("CUDA_VISIBLE_DEVICES") or None,
                      tasks=occ.held, cleaning=occ.cleaning, gate=self.gate, scanned=self.scanned, sampled=int(now), ends=self.end or None,
                      gpu_util=round(sum(recent.values()) / len(recent)) if recent else None,
                      gpu_used=self.gpu_mem[0] if self.gpu_mem else None, gpu_total=self.gpu_mem[1] if self.gpu_mem else None,
                      cpu=cpu, cpus=self.ncpu, mem_used=None if rss is None else rss // 2**20, mem_limit=C.memory_limit_mb(self.mem_alloc) or None,
                      refused=self.refused, idle_since=None if occ.held else self.idle_since or None, held_since=self.held_since,
                      can_replace=self.can_replace, replace_refused=self.replace_refused, replacing=bool(self.successor),
                      claiming=self.claim_state[0], claiming_why=self.claim_state[1],
                      stopping_since=min((r.stop_requested_at for r in self.runs.values() if r.stop_mono is not None and r.stop_requested_at),
                                         default=None))
        path = self.usage_file()
        tmp = f"{path}.{os.getpid()}.tmp"
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(tmp, "w") as f:
                json.dump({k: report[k] for k in proto.WORKER_USAGE}, f)
            os.replace(tmp, path)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass

    def grace(self, why):
        return {"stop": self.STOP_WAIT, "killed": self.STOP_WAIT, "signal": self.STOP_WAIT, "shutdown": self.TERM_WAIT}.get(why, self.GIVEUP // 3)

    def request_stop(self, r, why, grace=None):
        """Only a request: the first reason and time stay, the kill deadline can only move closer. supervise() escalates."""
        with self.defer_shutdown():
            ended = self.ended(r)
        now = time.monotonic()
        if r.stop_mono is None:
            r.stop_mono, r.stop_first = now, not ended
            r.stop_requested_at, r.why = r.stop_requested_at or time.time(), r.why or why
        r.kill_at = min(r.kill_at if r.kill_at is not None else float("inf"), now + (self.grace(why) if grace is None else grace))

    def supervise(self):
        """Signal every newly stopping run first, then force each by its own deadline; a run past GIVEUP is followed."""
        runs = [r for r in self.all_runs() if r.stop_mono is not None and r.pid is not None]
        for r in runs:
            if r.signalled is None:
                r.signalled = "TERM"
                self.stop_tree(r)
        now = time.monotonic()
        for r in runs:
            if now < r.kill_at or self.state(r) is False:
                continue
            if r.signalled != "KILL":
                r.signalled = "KILL"
                say(f"{r.key} did not stop within {int(r.kill_at - r.stop_mono)} seconds; forcing")
            if now - r.kill_sent >= 1:
                r.kill_sent = now
                self.stop_tree(r, signal.SIGKILL)
            if not r.detached and now - r.stop_mono >= self.GIVEUP:
                say(f"{r.key} has not stopped for {self.GIVEUP} seconds (likely stuck in I/O); holding its slot, still heartbeating, releasing once it stops; to give up, kill this worker with SIGKILL and its claim expires")
                self.follow(r)

    def stop_all(self):
        """Request a stop of every run, then keep supervising and renewing until each session is verified clear; settle only then."""
        for r in self.all_runs():
            self.request_stop(r, "shutdown")
        while self.runs:
            if time.monotonic() >= getattr(self, "next_beat", float("-inf")):
                self.beat(time.time())
            self.supervise()
            for r in self.all_runs():
                try:
                    clear = self.state(r) is False
                except Exception as e:  # noqa: BLE001
                    if not r.unreadable:
                        r.unreadable = True
                        say(f"{r.key}: could not read its session during shutdown ({type(e).__name__}); still supervising it")
                    continue
                if not clear:
                    continue
                try:
                    self.close_run(r, time.time())
                except Exception as e:  # noqa: BLE001
                    self.runs = {k: v for k, v in self.runs.items() if v is not r}
                    say(f"{r.key}: could not settle its exit during shutdown ({type(e).__name__}); its claim will expire")
            self.report_usage()
            self.retry_exits()
            if self.runs:
                time.sleep(min(1, self.STOP_POLL))
        self.retry_exits(final=True)

    def shutdown(self, msg, rc):
        """Stop everything running, release what is confirmed stopped, then exit rc."""
        if self.stopping:
            return
        self.stopping = True
        try:
            for s in (signal.SIGTERM, signal.SIGINT):
                signal.signal(s, signal.SIG_IGN)
            say(msg)
            self.busy().stop()
            self.stop_all()
        except Exception as e:  # noqa: BLE001
            say(f"!! stopping failed ({type(e).__name__}: {e}); tasks not released yet can be taken once their claim expires")
        finally:
            self.finish()
            sys.stdout.flush()
            os._exit(rc)

    @contextmanager
    def defer_shutdown(self):
        """Finish recording the claim, exit code or session id before a signal can trigger shutdown."""
        prior, self.deferring = self.deferring, True
        try:
            yield
        finally:
            self.deferring = prior
            if self.termination_pending and not prior and not getattr(self, "stopping", False):
                self.on_signal()

    def on_signal(self, *_):
        self.termination_pending = True
        if not self.deferring:
            self.shutdown(f"got stop signal ({self.term_why}); stopping training and releasing tasks", self.term_rc)

    # ---------- stop a task (taskq.py stop) ----------
    def check_stops(self):
        stopped = os.path.join(self.qdir, proto.QUEUE["stopped"])
        requests = [r for r in self.runs.values() if r.pid is not None and not r.detached and r.stop_mono is None
                    and os.path.exists(os.path.join(stopped, proto.safe(r.key)))]
        for r in requests:
            say(f"{r.key} stopped (taskq.py stop); stopping training and releasing")
            self.request_stop(r, "stop")
        if requests:
            self.supervise()
        return bool(requests)

    def nap(self, secs=None):
        end = time.monotonic() + (self.POLL if secs is None else secs)
        if self.runs:
            end = min(end, self.next_beat)
        while True:
            n = len(self.runs)
            stopped = self.check_stops()
            self.supervise()
            self.reap(time.time())
            self.retry_exits()
            if stopped or len(self.runs) < n:
                return
            d = end - time.monotonic()
            if d <= 0:
                return
            time.sleep(min(d, self.STOP_POLL))

    # ---------- GPU records ----------
    def monitor(self):
        """Publish a snapshot for admission. CSV logs span restarts and are for diagnostics only."""
        while not self.mon_stop.is_set():
            sampled = int(time.time())  # same second as a launch is not reliably after it
            rows = C.gpu_query(*self.nvsel, "--query-gpu=timestamp,index,memory.used,memory.total,utilization.gpu,uuid",
                               "--format=csv,noheader", timeout=5)
            values, mem = {}, [0, 0]
            for row in rows or ():
                if len(row) != 6 or row[-1] in values:
                    values, mem = {}, None
                    break
                value = row[4].rstrip(" %")
                if value.isdecimal() and int(value) <= 100:
                    values[row[-1]] = int(value)
                try:
                    mem = [a + int(b.split()[0]) for a, b in zip(mem, row[2:4])] if mem else None
                except (ValueError, IndexError):
                    mem = None
            self.gpu_samples = (*self.gpu_samples[-9:], (sampled, values))
            self.gpu_mem = mem if rows and mem else None
            if rows:
                try:
                    with open(self.gpucsv, "a") as f:
                        f.write("".join(", ".join(r[:5]) + "\n" for r in rows))
                except OSError:
                    pass
            self.mon_stop.wait(60)

    # ---------- starting training ----------
    def full(self):
        """What says every slot is held, else None."""
        occ = self.occupancy()
        if len(occ.held) < self.slots:
            return None
        return self.held_text() + (f" ({len(occ.cleaning)} still cleaning up)" if occ.cleaning else "")

    def held_text(self):
        return f"all {self.slots} slot{'s' if self.slots > 1 else ''} held"

    def admission(self):
        """→ (gate, kind): can_add's gate, kind None when another task can be claimed, "full" when only held slots stop it, else "admit"."""
        ok, gate = self.can_add()
        return gate, None if ok else "full" if gate.startswith(self.held_text()) else "admit"

    def can_add(self, *, replacing=False):
        """→ (whether another task can be claimed, what blocks it)."""
        if any(r.lease_unknown for r in self.runs.values()):
            why = "waiting for confirmation of an existing lease"
        elif full := self.full():
            why = full
        else:
            try:
                why = self.setup_error or drain.admit(self)
                if not why and self.device == "gpu":
                    why = gpu_share.admit(self, resident=self.backend is resident, replacing=replacing)
            except Exception as e:  # noqa: BLE001
                return False, f"cannot check worker eligibility ({e})"
        return not why, why

    def make_room(self):
        if not self.pad_base:
            return True
        wait = min(30, max(0, self.next_beat - time.monotonic())) if self.runs else 30
        try:
            return gpu_pad.make_room(self.pad_base, say, wait, cancelled=lambda: self.termination_pending)
        except Exception as e:  # noqa: BLE001
            say(f"!! cannot confirm GPU pad release ({e})")
            return False

    def start(self, r):
        """Start the exact frozen task of a claimed Run. Every way out before a launch settles the Run through close_run."""
        key, tok = r.key, r.token
        ready = self.busy().stop() and not self.termination_pending and self.make_room()
        if not ready or self.termination_pending:
            self.later[key] = time.time() + self.POLL
            self.close_run(r, time.time())
            return False
        V = proto.RUN_VARS
        env = dict(os.environ, **{V["key"]: key, V["jobtag"]: r.jtag, V["part"]: "1", V["cpus"]: str(self.task_cpus)})
        try:
            s = spec.from_sent(r.frozen, stored=True)
            outdir = os.path.join(self.data, spec.expand(s["out"], self.data))
            quiet = s.get("quiet_min") and s["quiet_min"] * 60
            launch = dict(worker=self.W, token=tok)
            if control := getattr(self, "control_worker_id", None):
                launch["control_worker_id"] = control
            if self.get_end:
                launch.update(alloc_end=int(self.end))
        except (ValueError, TypeError, KeyError, spec.SpecError):
            # Never include a parser error in the log or failure record: it may quote secrets in the spec.
            r.unstarted = "invalid frozen task from next"
            self.close_run(r, time.time())
            return False
        r.outdir, r.quiet = outdir, quiet
        proc = None
        try:
            # Both inputs are private, already unlinked files. The command and token stay off the process list.
            with tempfile.TemporaryFile("w+", encoding="utf-8") as f, tempfile.TemporaryFile("w+", encoding="utf-8") as permit:
                json.dump(r.frozen, f, ensure_ascii=False)
                f.seek(0)
                json.dump(launch, permit)
                permit.seek(0)
                rd, wr = os.pipe()
                try:
                    os.set_blocking(rd, False)
                    env["TASKQ_SESSION_FD"] = str(wr)
                    env["TASKQ_LAUNCH_FD"] = str(permit.fileno())
                    proc = subprocess.Popen(["bash", RUN_TASK, "--stdin"], stdin=f, env=env, pass_fds=(wr, permit.fileno()))
                    r.pid, r.proc, r.sid_fd, r.started = proc.pid, proc, rd, time.time()
                    self.runs = {k: v for k, v in self.runs.items() if v is not r}
                    self.runs[proc.pid] = r
                except BaseException:
                    if proc is None:
                        os.close(rd)
                    raise
                finally:
                    os.close(wr)
        except (OSError, ValueError, TypeError) as e:
            if proc is None:
                r.unstarted = f"cannot start run_task.sh: {type(e).__name__}: {e}"
                say(f"!! {key}: {r.unstarted}; releasing and recording a failure")
                self.close_run(r, time.time())
                return False
            # Closing a temporary file can fail after Popen. That run still owns its slot and token.
            say(f"!! {key}: could not close launch files ({e})")
        self.changed = int(time.time())
        say(f"started {key} (pid {proc.pid})")
        return True

    def claimed(self, rc, out, err, jt):
        """A complete reply from next becomes a registered Run holding the lease and token before there is a process."""
        if rc != X["next_ok"]:
            return rc, None, err
        try:
            key, token, frozen = spec.read_claim(out)
        except spec.SpecError:
            say("!! incomplete claim from next; no safe token to release")
            return rc, None, err
        r = Run(None, key, jtag=jt, token=token)
        r.frozen, r.lease_seen = frozen, self.claim_started
        self.runs[("claim", r.key)] = r
        return rc, r, err

    def claim(self, jt, *, replace=None):
        for child in getattr(self, "_queue_children", ()):
            if child.poll() is None:
                return X["paused"], None, ""
        now = time.time()
        self.later = {k: t for k, t in self.later.items() if t > now}
        self.mem_mb = C.memory_limit_mb(self.mem_alloc)
        mem = C.slot_memory_mb(self.mem_mb, self.slots)
        res = [*(["--mem-mb", str(mem)] if mem is not None else []), *(["--gpu-mem", str(self.gpu_gb)] if self.gpu_gb else [])]
        # Pass the deadline privately, leaving worker-next arguments compatible with an older queue.
        env = dict(os.environ, **({"TASKQ_ALLOC_END": str(int(self.end))} if getattr(self, "get_end", None) else {}),
                   **({"TASKQ_CONTROL_WORKER": control} if (control := getattr(self, "control_worker_id", None)) else {}))
        if replace:
            env["TASKQ_REPLACE"] = proto.digest(replace)
        else:
            env.pop("TASKQ_REPLACE", None)
        cmd = [PY, TASKQ, "next", "--worker", self.W, *(["--log-tag", jt] if self.tag_each else []), "--envs", self.envs,
               "--device", self.device, *res, "--free-slots", "1", "--patience-until", str(self.t0 + self.PATIENCE),
               "--exclude", *self.excl, *self.later, *getattr(self, "pending_exits", {})]
        self.claim_started = time.monotonic()
        deadline = self.claim_started + 10
        if self.runs:
            deadline = min(deadline, getattr(self, "next_beat", float("inf")))
        if deadline <= self.claim_started or self.termination_pending:
            return X["paused"], None, ""
        try:
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
            while not self.termination_pending and (left := deadline - time.monotonic()) > 0:
                try:
                    out, err = p.communicate(timeout=min(1, left))
                    return self.claimed(p.returncode, out, err, jt)
                except subprocess.TimeoutExpired:
                    continue
            # next handles TERM by dropping an unprinted claim. A complete
            # reply that raced TERM belongs to us and needs its exact token.
            p.terminate()
            try:
                out, _ = p.communicate(timeout=1)
            except subprocess.TimeoutExpired as e:
                out = (e.output or b"").decode(errors="replace")
                p.stdout.close()
                p.stderr.close()
                self._queue_children = {p: "next"}
            if out.endswith("\n") and (r := self.claimed(X["next_ok"], out, "", jt)[1]):
                self.close_run(r, time.time())
            if self.termination_pending or deadline < self.claim_started + 10:
                return X["paused"], None, ""
            return X["timeout"], None, "timed out waiting for next"
        except UnicodeDecodeError:
            return X["refused"], None, "incomplete reply from next"
        except OSError as e:
            return 127, None, str(e)

    # ---------- bundle switch ----------
    def handoff(self):
        names = {"zomb": "detached", "stalled": "stop_requested_at"}
        runs = [r for r in self.all_runs() if r.pid is not None]
        tasks = [dict({k: getattr(r, names.get(k, k)) for k in proto.HANDOFF_TASK}, why=r.lost or r.why) for r in runs]
        return dict(v=proto.HANDOFF, n=len(tasks), t0=self.t0, changed=self.changed, excl=self.excl, later=self.later,
                    fail_at=self.fail_at, idle_since=0 if self.runs else self.idle_since, tasks=tasks,
                    lease_seen={str(r.pid): r.lease_seen for r in runs},
                    lease_unknown={str(r.pid): r.token for r in runs if r.lease_unknown},
                    pending_missing={}, pending_stopped={})

    def adopt(self):
        """Take over all of a handoff or none of it: a fault leaves this worker claiming nothing, and loop() exits."""
        self.handoff_error = None
        h = os.environ.pop("TASKQ_HANDOFF", None)
        if not h:
            return
        try:
            d = decode_handoff(h)
            check_identity(d["tasks"], os.getpid())
        except HandoffError as e:
            self.handoff_error = f"cannot take over the previous worker's tasks ({e})"
            say(f"!! {self.handoff_error}; claiming nothing and exiting: their training stops without the old worker and their claims expire")
            return
        self.take(d)

    def take(self, d):
        self.t0, self.changed, self.excl, self.later, self.fail_at = d["t0"], d["changed"], d["excl"], d["later"], d["fail_at"]
        s = d["idle_since"]
        if s == 0:
            self.idle_since = 0
        elif self.t0 <= s <= time.time():
            self.idle_since = s
            say(f"idle time carried over: idle for {int(time.time()) - s} s")
        for t in d["tasks"]:
            fields = {k: t[k] for k in proto.HANDOFF_TASK if k not in ("pid", "key", "zomb", "ended", "stalled", "session_start")}
            r = Run(t["pid"], t["key"], stop_requested_at=t["stalled"], **fields)
            r.session_start, r.ended, r.detached = t["session_start"], t["ended"], t["zomb"]
            if r.why in ("lost", "lease-unconfirmed"):
                r.lost = r.why
            if r.stop_requested_at:
                r.stop_mono = time.monotonic() - max(0, time.time() - r.stop_requested_at)
                r.kill_at, r.stop_first = r.stop_mono + self.grace(r.lost or r.why), True
            r.lease_seen = d["lease_seen"][str(r.pid)]
            r.lease_unknown = d["lease_unknown"].get(str(r.pid)) == r.token
            self.runs[r.pid] = r
            say(f"{'following unstoppable' if r.detached else 'taking over'} {r.key} (pid {r.pid})")

    def prepare_launcher(self, launcher, env, text):
        """Run the candidate launcher's probe: its checked interpreter environment, and its dry read of text -> (env, verdict)."""
        try:
            with tempfile.TemporaryFile() as private, tempfile.TemporaryFile() as hand:
                fds, penv = [private.fileno()], dict(env, TASKQ_PREFLIGHT_FD=str(private.fileno()))
                penv.pop("TASKQ_HANDOFF", None)
                hand.write(text.encode())
                hand.seek(0)
                fds.append(hand.fileno())
                penv["TASKQ_HANDOFF_FD"] = str(hand.fileno())
                penv["TASKQ_HANDOFF_PID"] = str(os.getpid())
                p = subprocess.run(["bash", launcher, "--probe"], env=penv, pass_fds=fds,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=18)
                if p.returncode != 0:
                    return None, None
                private.seek(0)
                r = json.loads(private.read(512 * 1024))
            path, prepared, verdict = r["python"], r["env"], r.get("handoff")
            if not os.path.isabs(path) or not os.access(path, os.X_OK) or not isinstance(prepared, dict):
                return None, None
            if any(not isinstance(k, str) or not isinstance(v, str) for k, v in prepared.items()):
                return None, None
            prepared["TASKQ_CHECKED_WORKER_PY"] = path
            return prepared, verdict if isinstance(verdict, dict) else None
        except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError):
            return None, None

    def unswitchable(self):
        """What must finish its own flow before the running tasks can be handed over; None when nothing."""
        if self.pending_exits:
            return "an exit is not settled yet"
        if any(p.poll() is None for p in getattr(self, "_queue_children", ())):
            return "a queue command is still running"
        for r in self.runs.values():
            if r.pid is None or r.sid_fd is not None:
                return f"{r.key} is still being claimed or started"
            if r.lease_unknown:
                return f"{r.key}'s lease renewal is unconfirmed"
            if r.ended and not (r.detached and r.why == "stop"):
                return f"{r.key}'s exit is not settled yet"
            if r.bad_session or not valid_birth(r.sid, r.session_start):
                return f"{r.key}'s session is not verified"
        return None

    def hold(self, target, why):
        """Keep supervising and renewing here, claim nothing new, and try the switch again later; say each reason once."""
        self.hold_until[target] = time.monotonic() + 30, set(self.runs)
        self.held_since = self.held_since or int(time.time())
        if why != self.held:
            self.held = why
            say(f"{why}; staying on {self.commit}, finishing what runs here and claiming nothing new")

    def switch(self, target):
        """Exec the new bundle's launcher once its probe has checked its environment and dry-read this exact handoff; False otherwise."""
        until, held = self.hold_until.get(target, (0, None))
        if (time.monotonic() < until and held == set(self.runs)) or self.unswitchable():
            return False
        name, core = os.path.basename(target), self.new_core(target)
        launcher = os.path.join(core or target, "queue", "worker_start.sh")
        if not core or not can_probe(launcher):
            self.hold(target, f"new bundle {name} has no v2 worker probe")
            return False
        text = json.dumps(self.handoff(), ensure_ascii=False)
        base = worker_base_env(os.environ)
        env, verdict = self.prepare_launcher(launcher, base, text) if base else (None, None)
        if env is None:
            self.hold(target, f"new bundle {name} could not validate its worker environment")
            return False
        if (not verdict or verdict.get("digest") != digest(text)
                or type(verdict.get("n")) is not int or verdict["n"] != len(self.runs)):
            self.hold(target, f"new bundle {name} cannot take over the running tasks ({(verdict or {}).get('error') or 'no verdict'})")
            return False
        with self.defer_shutdown():
            if not self.busy().stop() or self.termination_pending or self.bundle_cur() != target:
                return False
            for r in self.runs.values():
                self.ended(r)
                self.sid_of(r)
            if self.unswitchable() or json.dumps(self.handoff(), ensure_ascii=False) != text:
                return False
            env["TASKQ_HANDOFF"] = text
            n = len(self.runs)
            say("code updated")
            say(f"switching to new code {name} and continuing" + (f" ({n} running handed to the new code)" if n else ""))
            sys.stdout.flush()
            try:
                os.execvpe("bash", ["bash", launcher, "--prepared"], env)
            except OSError as e:
                self.hold(target, f"!! cannot switch to new code {name} ({e})")
        return False

    # ---------- main loop ----------
    def reap(self, now):
        for r in self.all_runs():
            if self.successor and r is self.successor[1]:
                continue
            live = self.state(r)
            if live is False:
                self.close_run(r, now)
            elif live and r.ended and r.stop_mono is None:
                self.detach(r, now)

    def close_run(self, r, now):
        self.settle(r, now)
        self.runs = {k: v for k, v in self.runs.items() if v is not r}

    def detach(self, r, now):
        # The wrapper is gone but the slot still owns a live training session.
        if r.rc is None:
            say(f"{r.key} ended during the code switch (exit code not received) but training is still running: stopping it and releasing once it stops (not a failure); this job will not claim it again")
            why = "killed"
        elif r.rc == X["run_unreadable"]:
            say(f"{r.key}: run_task.sh could not confirm its training session ended (exit code {r.rc}) and training is still running: stopping it and releasing once it stops (not a failure); this job will not claim it again")
            why = "killed"
        else:
            say(f"{r.key}'s run_task.sh was killed ({signame(r.rc) or f'exit code {r.rc}'}), not by this worker, but training is still running: stopping it, then releasing and recording a failure; this job will not claim it again")
            why = "signal"
        self.request_stop(r, why)
        self.follow(r)
        self.supervise()

    def follow(self, r):
        r.detached = True
        self.exclude(r.key)

    def settle(self, r, now):
        """The one settlement of a Run whose session is verified gone: only its still-owned lease may change, once."""
        if r.settled:
            return
        r.settled = True
        rc, key, sig = r.rc, r.key, signame(r.rc) if r.rc is not None else None
        stopped = f"unstoppable {key} finally stopped" if r.detached else f"{key} stopped"
        reason = None
        if r.lost:
            say(f"{stopped} (the claim is no longer this job's; not releasing)")
            return
        if r.pid is None:
            reason = r.unstarted
            if not reason:
                say(f"releasing {key} without starting it")
        elif r.detached and r.why == "signal":
            sig = sig or "a signal"
            say(f"{key} finally stopped; releasing and recording a failure (its run_task.sh was killed by {sig}, not by this worker)")
            reason = f"run_task.sh killed by {sig} while training ran, not stopped by the worker"
        elif r.stop_mono is not None and r.stop_first:
            say(f"{stopped}; releasing")
        elif rc is None:
            say(f"{key} ended during the code switch and its exit code was not received: releasing (not a failure)")
        elif rc == X["run_done"]:
            say(f"done {key}")
        elif rc == X["run_missing"]:
            say(f"{key} has missing inputs and did not start; releasing and recording missing inputs (not a failure, not claimed until they are there)")
            self.record_exit("missing", key, token=r.token)
            return
        elif rc == X["run_unreadable"] and r.detached:
            say(f"{stopped}; run_task.sh could not confirm its session ended: releasing (not a failure)")
        elif rc == X["run_unreadable"]:
            say(f"{key}: input or result check could not complete; releasing (not a training failure), this job can claim it again in {proto.span(proto.UNREADABLE_WAIT)}")
            self.later[key] = time.time() + proto.UNREADABLE_WAIT
        elif rc == X["run_not_done"]:
            say(f"{key} command ended normally but training is not done; releasing and recording a failure")
            reason = "exit code 0 but not done"
        elif sig:
            say(f"{key} was killed by {sig} (run_task.sh exit code {rc}), not stopped by this worker (an out-of-memory killer, an admin, ...); releasing and recording a failure")
            reason = f"killed by {sig} (exit code {rc}), not stopped by the worker"
        else:
            say(f"{key} training failed (run_task.sh exit code {rc}); releasing and recording a failure")
            reason = f"exit code {rc}"
        if reason:
            self.fail(key, reason, 0 if r.pid is None else now - r.started, r)
        else:
            self.record_exit("release", key, token=r.token)

    def watch_runs(self, now):
        for r in self.all_runs():
            if r.pid is not None and r.stop_mono is None and not r.detached:
                self.check_activity(r, now)

    def beat(self, now):
        ttl = num("TASKQ_STALE_BEAT", proto.STALE_BEAT)
        self.next_beat = time.monotonic() + min(getattr(self, "BEAT", proto.BEAT), ttl / 4)
        reserve = min(ttl / 2, self.TERM_WAIT + self.POLL + 5)
        runs = [r for r in self.all_runs() if not r.lost and (r.pid is not None or self.successor and r is self.successor[1])]
        for r in sorted(runs, key=lambda r: r.lease_seen):
            # A bounded probe may not wait beyond the lease's stop margin.
            now_mono = time.monotonic()
            stop_at = r.lease_seen + ttl - reserve
            left = stop_at - now_mono
            # Scheduler polling can be much faster than starting and loading the
            # isolated queue CLI. Keep a separate bounded I/O budget per probe.
            budget = min(5, max(2, self.POLL))
            rc = (self.tq("beat", r.key, "--strict", "--idle-since", str(r.idle_since or 0), quiet=True,
                          token=r.token, timeout=min(budget, left))
                  if left > 0 else X["timeout"])
            if rc == 0 and time.monotonic() <= stop_at:
                # The child may have written the record well before it exited.
                # Its start is the conservative lower bound on renewal time.
                r.lease_seen, r.lease_unknown = now_mono, False
                continue
            if rc != X["lost"]:
                r.lease_unknown = True
                if time.monotonic() < stop_at:
                    self.next_beat = min(self.next_beat, now_mono + self.POLL, stop_at)
                    continue
                r.lost = "lease-unconfirmed"
                say(f"{r.key}: lease renewal unconfirmed before expiry; stopping without releasing")
            else:
                r.lost = "lost"
                say(f"{r.key}: claim is no longer this job's (taken over after expiry, or gone); stopping this training and not releasing")
            self.exclude(r.key)
            self.request_stop(r, r.lost)
        self.supervise()
        if self.bundle_cur():
            self.touch_repo()

    def run(self):
        """The main loop. Anything unexpected in it goes through the normal shutdown path (stop the runs, release what is confirmed
        stopped) and exits 1, instead of dying with claims held and training left unattended."""
        try:
            return self.loop()
        except BaseException as e:  # noqa: BLE001
            traceback.print_exc(file=sys.stdout)
            self.shutdown(f"!! worker error ({type(e).__name__}: {e}); stopping training and releasing tasks", 1)
            raise  # only when already shutting down (shutdown exits)

    def replace(self):
        """Execute only the Hub's pair. next checks both under the queue lock before claiming the successor."""
        try:
            with open(proto.replacement_path(self.qdir, self.W)) as f:
                plan = json.load(f)
            old = next((r for r in self.runs.values() if r.key == plan["old"]["key"] and r.token
                        and proto.digest(r.token) == plan["run"]), None)
            if not old or not 0 <= time.time() - plan["issued"] <= proto.WORKER_USAGE_EVERY:
                return
        except (OSError, KeyError, ValueError, TypeError):
            return
        if old.detached or old.stop_mono is not None or self.ended(old) or drain.admit(self):
            return
        if self.device == "gpu":
            try:
                if not self.sid_of(old) or gpu_share.admit(self, resident=self.backend is resident, releasing=old.sid):
                    if self.replace_refused != plan["run"]:
                        self.replace_refused, self.usage_due = plan["run"], 0
                    return
                self.replace_refused = None
            except (OSError, ValueError):
                return
        jt = f"{self.W}-{time.strftime('%Y%m%d%H%M%S')}" if self.tag_each else self.W
        with self.defer_shutdown():
            _, new, _ = self.claim(jt, replace=plan)
            if new is None:
                return
            if (new.key != plan["new"]["key"] or self.termination_pending or self.ended(old)
                    or time.monotonic() >= self.next_beat or drain.admit(self)):
                self.close_run(new, time.time())
                return
            self.successor = old, new
            self.can_replace, self.usage_due = False, 0
            say(f"Hub replaces {old.key} with {new.key}; successor claimed, stopping training")
            self.request_stop(old, "stop")
            self.supervise()

    def finish_replacement(self):
        """Keep renewing both claims until the outgoing session is gone. Never start over a surviving process."""
        old, new = self.successor
        if old in self.runs.values() and not old.detached and not new.lost and not new.lease_unknown:
            return
        self.successor = None
        self.runs.pop(("claim", new.key), None)
        self.usage_due = 0
        with self.defer_shutdown():
            if (old in self.runs.values() or new.lost or new.lease_unknown or self.left() <= self.MIN_LEFT
                    or not self.can_add(replacing=True)[0]):
                self.close_run(new, time.time())
                return
            self.runs[("claim", new.key)] = new
            self.start(new)

    def loop(self):
        if getattr(self, "handoff_error", None) and not self.runs:
            self.finish()
            return 1
        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)
        self.next_beat = float("-inf")  # renew adopted leases before any slow probes
        first = True
        err_since = 0
        while True:
            now = time.time()
            if time.monotonic() >= self.next_beat:
                self.beat(now)
            self.reap(now)
            self.check_stops()
            self.supervise()
            if self.setup_error:
                self.configure()
            drain.tick(self)
            self.retry_exits()
            self.watch_runs(time.time())
            if self.successor:
                self.finish_replacement()
                if self.successor:
                    self.report_usage()
                    self.nap()
                    continue
            self.report_usage()
            if self.get_end and not self.end:
                self.end = self.end_of()
            if first:
                first = False
                lim = time.strftime("%F %T", time.localtime(self.end)) if self.end else self.end_text
                say(f"task queue worker ({self.device}): job {self.W} @ {self.host}, at most {self.slots} at once, CPU {self.ncpu}, "
                    f"memory {f'{self.mem_alloc}M allocated' if self.mem_alloc else 'of the host'}, read at each claim ({self.task_cpus} CPUs per training), envs {self.envs}, time limit {lim}, code {self.commit}")
                if self.device == "gpu":
                    threading.Thread(target=self.monitor, daemon=True).start()
            head = self.bundle_cur()
            changed = self.code_changed(head)
            occ = self.occupancy()
            if changed and (len(occ.held) == len(occ.cleaning) or len(occ.held) < self.slots):
                self.switch(head)
                changed = self.code_changed(head)
            if not (changed and self.held and head in self.hold_until):
                self.held = self.held_since = None
            elif not occ.held and not occ.settling:
                say("new bundle unusable; ending")
                break
            why, gate = None, None
            self.own_fails()
            # A veto (e.g. pad timeout) can outlast another task's cooldown.
            # Never retry without making progress on filling this round's slots.
            while True:
                if changed:
                    gate = self.held or "waiting to switch to new code"
                elif self.left() <= self.MIN_LEFT:
                    gate = f"less than {int(self.MIN_LEFT // 60)} minutes left"
                elif self.own >= self.MAX_OWN_FAIL:
                    gate = "too many failures on this job"
                else:
                    gate, why = self.admission()
                if gate:
                    break
                jt = f"{self.W}-{time.strftime('%Y%m%d%H%M%S')}" if self.tag_each else self.W
                with self.defer_shutdown():
                    rc, r, err = self.claim(jt)
                    self.note_refused(rc, err)
                    if rc == X["next_ok"]:
                        err_since, why = 0, None
                        if r is None or not self.start(r):
                            break
                        continue
                if rc in (X["nothing"], X["wait"], X["paused"]):
                    why = {X["nothing"]: "nothing", X["wait"]: "wait", X["paused"]: "paused"}[rc]
                    gate = {X["wait"]: "a task ahead just stopped", X["paused"]: "the queue refuses claims"}.get(rc)
                    break
                self.err = (err.strip().split("\n") or [""])[-1]
                if not err_since:
                    err_since = now
                    say(f"queue error (taskq.py exit code {rc}: {self.err}); retrying every round")
                why, gate = "error", "cannot read the task queue"
                break
            if why != "error":
                err_since = 0
            self.gate = gate
            occ = self.occupancy()
            self.claim_state = claiming(gate, why == "full", bool(occ.held))
            ready = bool(self.device == "gpu" and occ.held and why in ("full", "admit") and not changed
                         and not self.setup_error and not any(r.lease_unknown or r.detached or r.stop_mono is not None
                                                             for r in self.runs.values()))
            if self.can_replace != ready:
                self.can_replace, self.usage_due = ready, 0
            if ready:
                self.replace()
            if occ.held and gate and gate != self.said_gate:
                say(f"not adding more training: {gate}")
            self.said_gate = gate if occ.held else None
            if occ.cleaning != self.said_cleaning and occ.cleaning:
                say(f"unstoppable training still running ({' '.join(occ.cleaning)}); waiting for it to stop (still heartbeating), not exiting yet")
            self.said_cleaning = occ.cleaning
            if occ.held:
                self.idle_since = 0
                self.busy().update(False)
                self.nap()
            else:
                self.idle_since = self.idle_since or int(now)
                d = self.idle_wait(why, time.time(), err_since)  # claiming can block; do not wait again on an expired idle timer
                if d is None and occ.settling:
                    d = self.STOP_POLL
                if d is None:
                    self.busy().update(False)
                    break
                busy = gpu_busy.eligible(self) and why == "nothing" and gate is None and not self.termination_pending
                self.busy().update(busy)
                if busy and self.busy().running():
                    d = min(d, self.STOP_POLL)
                self.nap(d)
        self.retry_exits(final=True)
        self.finish()
        sys.stdout.flush()
        return 0


def main(argv):
    if argv[:1] == ["--dry-read"] and len(argv) == 2:
        print(json.dumps(dry_read(sys.stdin.read(), int(argv[1]))))
        return 0
    if argv:
        return 2
    return Worker().run()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

"""Small helpers shared by scheduler scripts, standard library only (executors use the system python3)."""
import json
import os
from contextlib import nullcontext


def _proto():
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import proto
    return proto


def _env_marker(path):
    try:
        with open(path, encoding="ascii") as f:
            return f.read(256).strip()
    except FileNotFoundError:
        return ""


def env_prefix_state(env_root, name, digest):
    """Probe the exact version directory used for launch, independently of the moving alias."""
    import proto
    import re
    import stat
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        return "", False
    prefix = proto.env_prefix(env_root, name, digest)
    try:
        if not stat.S_ISDIR(os.lstat(prefix).st_mode):
            return "", False
        built = _env_marker(os.path.join(prefix, ".built"))
        active = stat.S_ISREG(os.stat(os.path.join(prefix, proto.ENV_ACTIVATE)).st_mode)
    except FileNotFoundError:
        return "", False
    return built, active


def env_markers(state_dir, env_root, name):
    """Evidence for one environment. A read error differs from an absent marker."""
    import proto
    try:
        row = {k: _env_marker(os.path.join(state_dir, name + proto.ENV_MARK[k])) for k in ("ok", "failed", "building")}
        row["built"], row["active"] = env_prefix_state(env_root, name, row["ok"])
        return row
    except (OSError, UnicodeError):
        return None


def controls_digest(doc):
    """A canonical marker for worker controls, independent of JSON formatting."""
    import hashlib
    return hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()


def observed_controls(path):
    """Missing controls mean an empty document; unknown/corrupt controls must be reconciled."""
    try:
        with open(path, "rb") as f:
            data = f.read(1 << 20)
            if len(data) == 1 << 20:
                return None
        doc = json.loads(data)
        return controls_digest(doc) if isinstance(doc, dict) else None
    except FileNotFoundError:
        return controls_digest({})
    except (OSError, ValueError, RecursionError):
        return None


def _cfg():
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import cfg
    return cfg


def walk_files(top, skip=(), *, exclude=(), dirs=None):
    """Yield (path, lstat) for every non-directory entry. Skip these top-level names, never follow links or swallow read errors."""
    import stat
    with os.scandir(top) as entries:
        for e in entries:
            if e.name in skip or e.path in exclude:
                continue
            st = e.stat(follow_symlinks=False)
            if stat.S_ISDIR(st.st_mode):
                if dirs is not None:
                    dirs.append(e.path)
                yield from walk_files(e.path, exclude=exclude, dirs=dirs)
            else:
                yield e.path, st


def source_files(top, ancestors=frozenset(), *, dirs=None):
    """Yield every regular file, following links. Fail the entire inventory on a loop or a partial read."""
    import stat
    st = os.stat(top)
    if stat.S_ISREG(st.st_mode):
        if not os.access(top, os.R_OK):
            raise PermissionError(f"unreadable file: {top}")
        yield top, st
        return
    if not stat.S_ISDIR(st.st_mode):
        raise OSError(f"not a regular file or directory: {top}")
    if dirs is not None:
        dirs.append(top)
    identity = st.st_dev, st.st_ino
    if identity in ancestors:
        raise OSError(f"directory link loop at {top}")
    with os.scandir(top) as entries:
        children = sorted(e.path for e in entries)
    chain = ancestors | {identity}
    for path in children:
        yield from source_files(path, chain, dirs=dirs)


def open_log(path, flags):
    """Opener shared by log readers. Never follow a log link or block opening a pipe."""
    import stat
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise OSError("not a regular log file")
    return fd


def tail_lines(path):
    """Bound all log probes, including on a growing file. Discard a truncated first line."""
    size = _proto().FAIL_TAIL_READ
    try:
        with open(path, "rb", opener=open_log) as f:
            start = max(0, f.seek(0, os.SEEK_END) - size)
            f.seek(start)
            lines = f.read(size).decode("utf-8", "replace").split("\n")
            return lines[1:] if start else lines
    except OSError:
        return []


def atomic_put(path, write=None, *, mode=0o666, link=None, hard=False, guard=nullcontext, expected=None):
    """Own a short exclusive name until publication. Only an identical entry may be reclaimed."""
    import secrets
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    for _ in range(64):
        tmp = os.path.join(d, "." + secrets.token_hex(16) + _proto().TMP)
        try:
            if link is None:
                fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
            else:
                (os.link if hard else os.symlink)(link, tmp)
                fd = os.open(tmp, os.O_PATH | os.O_NOFOLLOW)
            break
        except FileExistsError:
            continue
        except OSError:
            if not hard:
                raise
            hard, link = False, None
    else:
        raise FileExistsError("cannot reserve atomic write")
    try:
        identity = os.fstat(fd)
        if link is None:
            with os.fdopen(fd, "wb", closefd=False) as f:
                write(f)
                f.flush()
                os.fsync(fd)
        with guard():
            if not os.path.samestat(os.lstat(tmp), identity):
                raise OSError("staged file replaced")
            if expected is not None and os.readlink(path) != expected:
                raise OSError("link changed before replacement")
            os.replace(tmp, path)
        return hard
    finally:
        try:
            try:
                if os.path.samestat(os.lstat(tmp), os.fstat(fd)):
                    os.unlink(tmp)
            except FileNotFoundError:
                pass
        finally:
            os.close(fd)


def atomic_write(path, data, mode=0o666, *, guard=nullcontext):
    """Publish a flushed regular file. Creation honors the caller's mode and umask."""
    payload = data.encode() if isinstance(data, str) else data
    atomic_put(path, lambda f: f.write(payload), mode=mode, guard=guard)


def fsync_paths(paths, *, missing_ok=False):
    """Flush files and directory entries; don't hide writeback failures."""
    import errno
    import stat
    for p in paths:
        try:
            fd = os.open(p, os.O_RDONLY)
        except (FileNotFoundError, NotADirectoryError):
            if missing_ok:  # a directory may have been removed or replaced in this transaction
                continue
            raise
        try:
            os.fsync(fd)
        except OSError as e:
            if e.errno not in (errno.EINVAL, errno.ENOTSUP) or not stat.S_ISDIR(os.fstat(fd).st_mode):
                raise
        finally:
            os.close(fd)


def atomic_link(target, path, *, expected=None):
    atomic_put(path, link=target, expected=expected)


def atomic_copy(src, dst, link=False):
    """Return True only if a hardlink was installed. Copy through the exclusive descriptor otherwise."""
    import shutil
    def copy(f):
        with open(src, "rb") as source:
            st = os.fstat(source.fileno())
            shutil.copyfileobj(source, f)
            f.flush()
            os.fchmod(f.fileno(), st.st_mode & 0o7777)
            os.utime(f.fileno(), ns=(st.st_atime_ns, st.st_mtime_ns))
    return atomic_put(dst, copy, link=src if link else None, hard=link)


def flock(path, wait=True, waiting=None):
    """Open path (made, with its dir, when missing) and take an exclusive flock on it -> the open file; the lock goes when it is
    closed or the process ends. Held by another: wait=False -> None at once; else waiting() when given, then wait for it."""
    import fcntl
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    f = open(path, "a+")
    try:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if not wait:
                f.close()
                return None
            if waiting:
                waiting()
            fcntl.flock(f, fcntl.LOCK_EX)
        return f
    except BaseException:
        f.close()
        raise


def pass_lock_path():
    """The scheduling pass lock (proto.PASS): passes and taskq self migrate hold it (flock), one at a time."""
    return os.path.join(_cfg().state("health"), _proto().PASS + ".lock")


def write_json(path, obj, indent=1, *, mode=0o666):
    atomic_write(path, json.dumps(obj, ensure_ascii=False, indent=indent), mode=mode)


def sha256(path):
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def private_dir(path):
    """Make path a dir only this account can use (node-local dirs with predictable names, such as under /tmp): created 0700 (missing
    parents as usual) when absent; one that exists must be a real dir (not a symlink) owned by this account, and is then closed to
    group and others. -> True; False when it is not ours (another account made it first, or a symlink is planted there): do not
    use it."""
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:  # a symlink or not a dir
        return False
    try:
        st = os.fstat(fd)
        if st.st_uid != os.getuid():
            return False
        if st.st_mode & 0o077:
            os.fchmod(fd, 0o700)
        return True
    finally:
        os.close(fd)


def exists(p):
    """The path exists (also after following symlinks); errors other than "not there" (an unreadable disk) propagate."""
    try:
        os.stat(p)
        return True
    except (FileNotFoundError, NotADirectoryError):
        return False


def q(path):
    """Shell form of a path: a leading ~ is left for the other side to expand (roots carry no user name), the rest is quoted."""
    import shlex
    if path == "~":
        return "~"
    if path.startswith("~/"):
        return "~/" + shlex.quote(path[2:])
    return shlex.quote(path)


def json_frame(out, marker=None):
    """Require exactly one valid reply. Escaped replacement characters are data, raw ones may be decoding loss."""
    marker = marker or _proto().JSON_MARK
    frames = [line for line in out.splitlines() if line.startswith(marker)]
    if len(frames) != 1 or "\ufffd" in frames[0]:
        raise ValueError("missing, ambiguous or invalid UTF-8 reply")
    value = json.loads(frames[0][len(marker):])
    if value is None:
        raise ValueError("empty reply")
    return value


def inside(path, base):
    """path (after resolving symlinks) is base itself or under it."""
    p, b = os.path.realpath(path), os.path.realpath(base)
    return p == b or p.startswith(b.rstrip("/") + "/")


def under(p, d):
    """Relative path p equals d or is under d (by path components, symlinks not resolved)."""
    return p == d or p.startswith(d.rstrip("/") + "/")


def rel_under(r, depth=1):
    """A path relative to a dir and strictly inside it -> its normalised form; None when it is not a string, empty, absolute, holds
    a .. (checked before normalising: a/b/.. would become a), is the dir itself, or has fewer than depth levels."""
    if not isinstance(r, (str, os.PathLike)):
        return None
    s = os.fspath(r)
    if not isinstance(s, str) or not s or s.startswith("/") or ".." in s.split("/"):
        return None
    n = os.path.normpath(s)
    if n == "." or len(n.split("/")) < depth:
        return None
    return n


def proc_stat(pid, *, strict=False):
    """A process stat row, or None if no such process; strict distinguishes other failures."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            _, sep, rest = f.read().rpartition(")")
    except (FileNotFoundError, ProcessLookupError):
        return None
    except OSError:
        if strict:
            raise
        return None
    r = rest.split()
    if sep and len(r) > 19:
        return r
    if strict:
        raise ValueError("incomplete process status")
    return None


def process_identity(pid):
    """A process lifetime on this boot, independent of the command line or PID reuse."""
    row = proc_stat(pid)
    if not row or row[0] in ("Z", "X"):
        return None
    with open(_proto().BOOT_ID) as f:
        boot = f.read().strip()
    return f"{boot}/{row[19]}" if boot else None


def _owned(path, pid):
    import fcntl
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return os.read(fd, 64).strip() == str(pid).encode()
        return False
    finally:
        os.close(fd)


def hub_run(beat=None):
    """Return the live supervisor holding both locks. Heartbeat freshness is a separate health check."""
    try:
        cfg = _cfg()
        b = cfg.hub_run_state() if beat is None else beat
        pid = b.get("pid")
        if type(pid) is int and pid > 0 and not b.get("stopped") and b.get("identity") and b["identity"] == process_identity(pid):
            if _owned(cfg.account_lock_path(), pid) and _owned(cfg.hub_lock_path(), pid):
                return pid
    except (OSError, ValueError, OverflowError):
        pass
    return None


def proc_scan(*, strict=False):
    """Every readable process in /proc; strict reports incomplete scans of this account."""
    try:
        names = os.listdir("/proc")
    except OSError:
        if strict:
            raise
        return
    for n in names:
        if n.isdigit():
            try:
                st = proc_stat(n, strict=True) if strict else proc_stat(n)
            except PermissionError:
                try:
                    if os.stat(f"/proc/{n}").st_uid != os.geteuid():
                        continue  # a hidden process from another account cannot be this worker's session
                except (FileNotFoundError, ProcessLookupError):
                    continue
                raise
            if st:
                yield int(n), st


def session_state(sid):
    """True for live training, False for a cleared session, None for an incomplete scan."""
    if not sid:
        return False
    try:
        return any(int(st[3]) == sid and st[0] != "Z" for _, st in proc_scan(strict=True))
    except (OSError, ValueError):
        return None


def memory_mb(value, *, tres=False):
    """Slurm and task RAM sizes in MB. Only Slurm TRES reports fractional amounts."""
    import re
    amount = r"\d+(?:\.\d+)?" if tres else r"\d+"
    match = re.fullmatch(f"({amount})([KMGT]?)", str(value))
    if not match:
        return None
    size, unit = match.groups()
    return (float(size) if tres else int(size)) * {"K": 1 / 1024, "": 1, "M": 1, "G": 1024, "T": 1024 ** 2}[unit]


def slot_memory_mb(mb, slots):
    """RAM per task. An unspecified capacity stays unknown, an explicit zero stays zero."""
    return int(mb // slots) if mb is not None else None


def gpu_gb(mib):
    """A card's memory in MiB as the whole GB a task's res.gpu_mem is compared with."""
    return (mib + 512) // 1024


def slot_cpus(cpus, slots):
    """CPUs per concurrent task, or None when the host's CPU count is not known yet."""
    return max(1, int(cpus) // slots) if str(cpus).isdigit() and int(cpus) > 0 else None


def memory_groups(proc="/proc/self/cgroup", root="/sys/fs/cgroup"):
    """List this process's memory cgroups (path, controller root, v2), or None on a read error."""
    groups = []
    try:
        with open(proc) as f:
            for line in f:
                _, controllers, path = line.rstrip("\n").split(":", 2)
                if not path.startswith("/"):
                    return None
                if controllers and "memory" not in controllers.split(","):
                    continue
                base = os.path.normpath(os.path.join(root, "memory") if controllers else root)
                current = os.path.normpath(path).lstrip("/")
                groups.append((os.path.join(base, current) if current else base, base, not controllers))
    except (OSError, ValueError):
        return None
    return groups


def memory_limit_mb(allocated=None):
    """Resident physical RAM or Slurm allocation, capped by all ancestor cgroups; None when unknown."""
    groups = memory_groups()
    if groups is None:
        return None
    try:
        limit = allocated * 2**20 if allocated is not None else os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        for path, base, v2 in groups:
            while True:
                try:
                    with open(os.path.join(path, "memory.max" if v2 else "memory.limit_in_bytes")) as f:
                        value = f.read().strip()
                    if value != "max":
                        limit = min(limit, int(value))
                except FileNotFoundError:  # No memory controller at this level.
                    pass
                if path == base:
                    break
                path = os.path.dirname(path)
        return max(0, limit // 2**20)
    except (OSError, ValueError):
        return None


def gpu_ids(cvd):
    """CUDA_VISIBLE_DEVICES as a list of nvidia-smi indices or UUIDs."""
    return [g.strip() for g in cvd.split(",") if g.strip()]


def gpu_memory(nvsel, *, timeout=2, activity=None):
    """Allocated GPUs → {UUID: (used, total) MiB}. Optionally collect {index: (util %, total MiB)} in the same probe."""
    ids = gpu_ids(nvsel[1]) if nvsel else []
    fields = "--query-gpu=index,uuid,memory.used,memory.total"
    if activity is not None:
        fields += ",utilization.gpu"
    rows = gpu_query(*nvsel, fields, "--format=csv,noheader,nounits", timeout=timeout)
    if not rows or len(rows) != (len(ids) or 1):
        return {}
    out, indices = {}, set()
    for row in rows:
        if len(row) != (4 if activity is None else 5):
            return {}
        idx, uuid, used, total = row[:4]
        if not (idx.isdecimal() and used.isdecimal() and total.isdecimal()):
            return {}
        used, total = int(used), int(total)
        if not total or used > total or idx in indices or not uuid.startswith("GPU-") or uuid in out:
            return {}
        if ids:
            match = [g for g in ids if g == idx or g.startswith("GPU-") and uuid.startswith(g)]
            if len(match) != 1:
                return {}
            ids.remove(match[0])
        indices.add(idx)
        out[uuid] = used, total
        if activity is not None:
            if not row[4].isdecimal() or int(row[4]) > 100:
                return {}
            activity[idx] = int(row[4]), total
    return out


def gpu_query(*q, timeout=60):
    """nvidia-smi with arguments q (GPU selection, a --query-..., its --format=csv,...) -> one row per line of output, fields split at
    commas and stripped; None when it cannot tell (missing, timed out, failed)."""
    import subprocess
    try:
        r = subprocess.run(["nvidia-smi", *q], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    if r.returncode != 0:
        return None
    return [[x.strip() for x in ln.split(",")] for ln in r.stdout.splitlines() if ln.strip()]


def du(paths, skip_top=(), follow=False, seen=None):
    """Allocated bytes (total, outside skip_top subtrees). Charge each file to its first path, even across calls sharing seen."""
    import stat
    used, rest = 0, 0
    seen = set() if seen is None else seen
    visited = set()
    for top in paths:
        walk = [(os.path.dirname(top), [], [os.path.basename(top)])] if os.path.isfile(top) else os.walk(top, followlinks=follow)
        for dp, dirs, fns in walk:
            if follow and dirs:  # os.walk does not guard against symlink cycles
                target = os.path.realpath(dp)
                if target in visited:
                    dirs.clear()
                    continue
                visited.add(target)
            skip = skip_top and os.path.relpath(dp, top).split(os.sep, 1)[0] in skip_top
            prefix = os.path.join(dp, "")
            for f in fns:
                try:
                    x = os.stat(prefix + f, follow_symlinks=follow)
                except OSError:
                    continue
                if not stat.S_ISREG(x.st_mode) or (x.st_dev, x.st_ino) in seen:
                    continue
                seen.add((x.st_dev, x.st_ino))
                used += x.st_blocks * 512
                if not skip:
                    rest += x.st_blocks * 512
    return used, rest


# ---------------- Run commands (locally or over ssh) ----------------
# ssh stand-in: machines with agent=True go through their resident agent, the rest through ssh (sync/agent_box.py)
XSSH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sync", "xssh")
SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=20"]


def real_ssh_argv(entry=None):
    """ssh, optionally restricted to the existing ControlPath. Never reconnect if the master disappears after a check."""
    opts = ["-o", "ControlMaster=no", "-o", "ProxyCommand=false"] if entry and entry.get("ssh_master") else []
    return [os.environ.get("TASKQ_SSH") or "ssh", *SSH_OPTS, *opts]


def master_up(to, timeout=30):
    """Whether the persistent ssh connection (ssh_master) to ssh name to is up: the real ssh's -O check, which never signs in."""
    return run([real_ssh_argv()[0], "-O", "check", to], timeout=timeout)[0] == 0


def remote_timeout(cmd, timeout):
    """Wrap a command run over ssh in that side's timeout: after this side times out and disconnects, a process stuck in storage there also ends instead of lingering on the login node."""
    return f"timeout -k 10 {max(int(timeout) - 15, 10)} {cmd}"


def run(cmd, *, timeout=120, input=None, say=None):
    """Run local argv or a bash command. Return (code, stdout, stderr), optionally forwarding stderr lines as they arrive."""
    import signal
    import subprocess
    import threading
    from contextlib import suppress
    if isinstance(cmd, str):
        cmd = ["bash", "-c", cmd]
    if isinstance(input, str):
        input = input.encode()
    try:
        p = subprocess.Popen(cmd, stdin=subprocess.PIPE if input is not None else subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
    except OSError as e:
        return 255, "", f"could not start command: {e}"

    lines, observer = [], []

    def pump(stream):
        with stream:
            for raw in stream:
                line = raw.decode("utf-8", "replace")
                if not line.startswith(_proto().XFER_MARK):
                    lines.append(line)
                if not observer:
                    try:
                        say(line.rstrip("\n"))
                    except Exception as e:  # progress must never stop pipe drainage
                        observer.append(type(e).__name__)

    if say is not None:
        reader = threading.Thread(target=pump, args=(p.stderr,), daemon=True)
        p.stderr = None  # only the reader owns stderr, communicate drains stdout while feeding stdin
        reader.start()
    try:
        out, err = p.communicate(input, timeout=timeout)
        rc = p.returncode
    except BaseException as e:
        # Give xssh a chance to cancel its agent request, then reap even a stuck shell and its children.
        if p.stdin:
            p.stdin.close()
        with suppress(ProcessLookupError, subprocess.TimeoutExpired):
            os.killpg(p.pid, signal.SIGTERM)
            p.communicate(timeout=1)  # wait for descendants holding the pipes, even if their shell exited
        with suppress(ProcessLookupError, subprocess.TimeoutExpired):
            os.killpg(p.pid, signal.SIGKILL)
            p.wait(timeout=1)
        p.stdout.close()
        if p.stderr:
            p.stderr.close()
        if not isinstance(e, subprocess.TimeoutExpired):
            raise
        out, err, rc = e.stdout, e.stderr, _proto().EXIT["timeout"]
        lines.append(f"\ntimed out after {timeout} s")
    if say is not None:
        reader.join(1 if rc else 10)
        if reader.is_alive() and not rc:
            rc = 255
            lines.append("\ncommand exited but its output did not close")
        if observer:
            lines.append(f"\nprogress callback stopped ({observer[0]}); remote diagnostics were still collected")
    return rc, (out or b"").decode("utf-8", "replace"), (err or b"").decode("utf-8", "replace") + "".join(lines)


def argv_on(name, cmd, timeout=300):
    """Argument list that runs one shell command on machine name, as mtab.via says: here in the home dir with the hub-only
    variables removed (proto.HUB_ONLY_ENV), as a login over ssh has it; through its agent; or over ssh. Away from
    here the command is also limited there (remote_timeout). mtab.Unreachable propagates."""
    import shlex
    machines = _cfg().mtab()
    how, to = machines.via(name)
    if how == "here":
        return ["env", *[a for v in _proto().HUB_ONLY_ENV for a in ("-u", v)], "bash", "-c", f"cd ~ && {cmd}"]
    wrapped = remote_timeout(f"bash -c {shlex.quote(cmd)}", timeout)
    if how == "agent":
        return [XSSH, "--machine", to, wrapped]
    return real_ssh_argv(machines.machine(name)) + [to, wrapped]


def run_on(name, cmd, timeout=120, input=None, say=None):
    """Run one shell command on machine name (argv_on) -> (exit code, stdout, stderr) as run(); no way there -> (255, "", why)."""
    try:
        argv = argv_on(name, cmd, timeout)
    except LookupError as e:
        return 255, "", str(e)
    return run(argv, timeout=timeout, input=input, say=say)


# ---------------- Skip the log when nothing changed ----------------
def last_path(name):
    import re
    d = os.path.expanduser(os.environ.get("TASKQ_LAST") or _cfg().state(_proto().LAST, expand=False))  # env var for tests only
    return os.path.join(d, re.sub(r"[^\w.-]", "_", name) + ".json")


def changed(name, value):
    """Record only changes in last/<name>.json in the state dir."""
    p = last_path(name)
    try:
        if json.load(open(p)) == value:
            return False
    except (OSError, ValueError):
        pass
    write_json(p, value)
    return True


# ---------------- on-disk format stamp (proto.FORMAT_FILE; taskq self migrate writes it) ----------------
def format_path():
    """The format stamp of the state this process uses: <state dir>/format on the hub, <root>/state/format (proto.ROOT format)
    in an executor or store root (TASKQ_ROOT)."""
    return _cfg().state(_proto().FORMAT_FILE)


def format_on_disk(path=None):
    """The format version a stamp records -> int; 0 when there is none (state from before stamps); None when unreadable."""
    try:
        with open(path or format_path(), encoding="utf-8") as f:
            return int(f.read().strip())
    except FileNotFoundError:
        return 0
    except (OSError, ValueError):
        return None


def write_format(v, path=None):
    atomic_write(path or format_path(), f"{v}\n")


def format_problem(path=None, fresh=False):
    """Is the state here in this code's on-disk format (proto.FORMAT)? -> None when it is, else what to tell the user.
    fresh: nothing here was written by an older taskq (a new hub): stamp it with this code's format instead. Not checked
    (tests only): TASKQ_FORMAT_ANY=1 (state built by hand), or a queue dir given by TASKQ_DIR (outside the state the stamp
    describes)."""
    P = _proto()
    if os.environ.get("TASKQ_FORMAT_ANY") == "1" or os.environ.get("TASKQ_DIR"):
        return None
    p = path or format_path()
    if fresh and not os.path.lexists(p):
        write_format(P.FORMAT, p)
    v = format_on_disk(p)
    if v == P.FORMAT:
        return None
    if v is None:
        return f"cannot read the on-disk format stamp {p}; expected {P.FORMAT} (check the mount and taskq self migrate --list)"
    if v < P.FORMAT:
        return (f"the state here is in on-disk format {v} ({p}{', no stamp' if v == 0 else ''}), this taskq needs format {P.FORMAT}: "
                "run `taskq self migrate --list` on the hub to check compatibility")
    return (f"the state here is in on-disk format {v} ({p}), newer than this taskq (format {P.FORMAT}): update taskq "
            "(an older bundle or checkout cannot run on it)")

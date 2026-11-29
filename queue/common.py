"""Small helpers shared by scheduler scripts, standard library only (executors use the system python3)."""
import json
import os


def _proto():
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import proto
    return proto


def _cfg():
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import cfg
    return cfg


def tmp_of(path):
    """Name of a half-written path (same dir, with pid, ending in proto.TMP): rename over it when done."""
    return f"{path}.{os.getpid()}{_proto().TMP}"


def atomic_put(path, make):
    """make(tmp) builds a file or link at a temp name in the same dir, then moves it to path: path is either the old or the new one. If make raises, the exception propagates and path is untouched."""
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    tmp = tmp_of(path)
    try:
        if os.path.lexists(tmp):
            os.remove(tmp)
        make(tmp)
        os.replace(tmp, path)
    finally:
        if os.path.lexists(tmp):
            os.remove(tmp)


def atomic_write(path, data):
    """Write the whole payload to a temp name, fsync, then move it over: after a power cut or kill the file is either old or new, never half-written. data: str or bytes."""
    def make(tmp):
        with open(tmp, "wb") as f:
            f.write(data.encode() if isinstance(data, str) else data)
            f.flush()
            os.fsync(f.fileno())
    atomic_put(path, make)


def fsync_paths(paths):
    """Flush files and directories (their entries) to disk, so a marker written after them never lands before the data it
    marks; paths that are gone, and directories a filesystem refuses to sync, are skipped."""
    for p in paths:
        try:
            fd = os.open(p, os.O_RDONLY)
        except OSError:
            continue
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)


def atomic_link(target, path):
    """Replace path with a symlink to target."""
    atomic_put(path, lambda tmp: os.symlink(target, tmp))


def atomic_copy(src, dst, link=False, size=None, sha=None):
    """Put src at dst: with link=True try a hardlink first (same disk only), else copy (with mtime); write to a temp name,
    check size (size) and sha256 (sha, computed while copying), then move it over. Mismatch -> OSError, dst untouched.
    Returns whether it is a hardlink."""
    import hashlib
    import shutil
    linked = []

    def make(tmp):
        if link:
            try:
                os.link(src, tmp)
                linked.append(1)
            except OSError:
                pass
        if not linked:
            h = hashlib.sha256() if sha else None
            with open(src, "rb") as fi, open(tmp, "wb") as fo:
                for b in iter(lambda: fi.read(1 << 22), b""):
                    fo.write(b)
                    if h:
                        h.update(b)
            shutil.copystat(src, tmp)
            if h and h.hexdigest() != sha:
                raise OSError(f"{src}: content does not match sha256 {sha[:12]}...")
        elif sha and sha256(tmp) != sha:
            raise OSError(f"{src}: content does not match sha256 {sha[:12]}...")
        got = os.path.getsize(tmp)
        if size is not None and got != size:
            raise OSError(f"{src}: size {got}, expected {size}")
    atomic_put(dst, make)
    return bool(linked)


def write_json(path, obj, indent=1):
    atomic_write(path, json.dumps(obj, ensure_ascii=False, indent=indent))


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


def inside(path, base):
    """path (after resolving symlinks) is base itself or under it."""
    p, b = os.path.realpath(path), os.path.realpath(base)
    return p == b or p.startswith(b.rstrip("/") + "/")


def under(p, d):
    """Relative path p equals d or is under d (by path components, symlinks not resolved)."""
    return p == d or p.startswith(d.rstrip("/") + "/")


def du(paths, skip_top=(), follow=False):
    """Disk used (bytes) by paths (files or dirs): hardlinks count once -> (total, the part outside skip_top).
    skip_top: top-level names under the first path (the root's blobs, code) are not counted in the second number.
    follow: symlinks count as their target's content (how much to transfer: the content is transferred); otherwise not."""
    used, rest, seen = 0, 0, set()
    for top in paths:
        if os.path.isfile(top) and (follow or not os.path.islink(top)):
            walk = [(os.path.dirname(top), [], [os.path.basename(top)])]
        else:
            walk = os.walk(top, followlinks=follow)
        for dp, _, fns in walk:
            first = os.path.relpath(dp, top).split(os.sep)[0]
            for f in fns:
                p = os.path.join(dp, f)
                try:
                    x = os.stat(p) if follow else os.lstat(p)
                except OSError:
                    continue
                if not os.path.isfile(p) or os.path.islink(p) and not follow:
                    continue
                if (x.st_dev, x.st_ino) in seen:
                    continue
                seen.add((x.st_dev, x.st_ino))
                used += x.st_blocks * 512
                if first not in skip_top:
                    rest += x.st_blocks * 512
    return used, rest


# ---------------- Run commands (locally or over ssh) ----------------
# ssh stand-in: machines with agent=True go through their resident agent, the rest through ssh (sync/agent_box.py)
XSSH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sync", "xssh")
SSH = [XSSH, "-o", "BatchMode=yes", "-o", "ConnectTimeout=20"]


def remote_timeout(cmd, timeout):
    """Wrap a command run over ssh in that side's timeout: after this side times out and disconnects, a process stuck in storage there also ends instead of lingering on the login node."""
    return f"timeout -k 10 {max(int(timeout) - 15, 10)} {cmd}"


def run(cmd, host=None, timeout=120, input=None, ssh=None):
    """Run a command -> (exit code, stdout, stderr). A list runs locally; a string runs via bash -c locally, or on host (ssh name)
    when given. Timeout or failed to start -> (124, "", reason). A broken ssh returns 255. Remote commands are also limited there
    (remote_timeout), so no stuck process is left behind."""
    import shlex
    import subprocess
    if isinstance(cmd, str):
        cmd = ["bash", "-c", cmd] if host is None else (ssh or SSH) + [host, remote_timeout(f"bash -c {shlex.quote(cmd)}", timeout)]
    elif host is not None:
        raise ValueError("list commands run locally only")
    try:
        r = subprocess.run(cmd, input=input, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout, r.stderr
    except Exception as e:  # noqa: BLE001
        return _proto().EXIT["timeout"], "", str(e)


def argv_on(name, cmd, timeout=300, ssh=None):
    """Argument list that runs one shell command on machine name, as mtab.via says: here in the home dir with the hub-only
    variables removed (proto.HUB_ONLY_ENV), as a login over ssh has it; through its agent; or over ssh (ssh: the ssh argument
    list, default SSH). Away from here the command is also limited there (remote_timeout). mtab.Unreachable propagates."""
    import shlex
    how, to = _cfg().mtab().via(name)
    if how == "here":
        return ["env", *[a for v in _proto().HUB_ONLY_ENV for a in ("-u", v)], "bash", "-c", f"cd ~ && {cmd}"]
    wrapped = remote_timeout(f"bash -c {shlex.quote(cmd)}", timeout)
    return [XSSH, "--machine", to, wrapped] if how == "agent" else (ssh or SSH) + [to, wrapped]


def run_on(name, cmd, timeout=120, input=None, ssh=None):
    """Run one shell command on machine name (argv_on) -> (exit code, stdout, stderr) as run(); no way there -> (255, "", why)."""
    try:
        argv = argv_on(name, cmd, timeout, ssh)
    except LookupError as e:
        return 255, "", str(e)
    return run(argv, None, timeout, input=input)


def pueue_time(x):
    """pueue time (with timezone; the fractional part may have 0, 3, 6 or 9 digits) -> timestamp; missing -> None."""
    import re
    from datetime import datetime
    if not x:
        return None
    m = re.fullmatch(r"(.+T\d\d:\d\d:\d\d)(\.\d+)?(.*)", x)
    return datetime.fromisoformat(m.group(1) + (m.group(2) or "")[:7] + m.group(3)).timestamp() if m else None


def local_time(x):
    """pueue time -> a naive datetime in local time; missing -> None."""
    from datetime import datetime
    ts = pueue_time(x)
    return None if ts is None else datetime.fromtimestamp(ts)


# ---------------- Skip the log when nothing changed ----------------
def changed(name, value):
    """value differs from the recorded one -> record it and return True; same -> False. Stored at last/<name>.json in the state dir (such as ~/.local/state/taskq/last/)."""
    import re
    d = os.path.expanduser(os.environ.get("TASKQ_LAST") or _cfg().state("last", expand=False))  # env var for tests only
    p = os.path.join(d, re.sub(r"[^\w.-]", "_", name) + ".json")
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
        return f"cannot read the on-disk format stamp {p}; it should hold {P.FORMAT} (taskq self migrate writes it)"
    if v < P.FORMAT:
        return (f"the state here is in on-disk format {v} ({p}{', no stamp' if v == 0 else ''}), this taskq needs format {P.FORMAT}: "
                "run `taskq self migrate` on the hub (it lists the steps; --apply runs them)")
    return (f"the state here is in on-disk format {v} ({p}), newer than this taskq (format {P.FORMAT}): update taskq "
            "(an older bundle or checkout cannot run on it)")


# ---------------- task records: the only way to know who a pueue task the core added (transfer, fetch, archive, env build in the hub core group) is ----------------
# (kept in the hub database, hubstate.records; none elsewhere)
def load_records():
    import hubstate
    return hubstate.records()


def update_records(fn):
    """fn(records) -> new list, read-modify-write in one transaction -> new list."""
    import hubstate
    return hubstate.update_records(fn)


def new_record(machine, label, step, key, **kw):
    """Record it before adding the task (id still None) -> the record; fill in the task id with set_record_id after adding."""
    import time
    rec = dict(machine=machine, id=None, label=label, added=time.time(), step=step, key=key,
               **{k: v for k, v in kw.items() if v is not None})
    update_records(lambda recs: recs + [rec])
    return rec


def set_record_id(rec, tid):
    def f(recs):
        for r in recs:
            if r["machine"] == rec["machine"] and r["label"] == rec["label"] and r["added"] == rec["added"]:
                r["id"] = tid
        return recs
    rec["id"] = tid
    update_records(f)


def drop_records(pred):
    update_records(lambda recs: [r for r in recs if not pred(r)])


SKEW = 300  # clock skew between machines
LOST = 3600  # how long to keep records of tasks whose add failed or that cannot be found


def sync_records(pueue, recs, now=None):
    """Each machine's pueue (qs --json) + records -> new records (not written): a missing task id is recovered by "same machine,
    same label, created no earlier than the record"; records for tasks that are gone are dropped. Records of unreadable machines
    are left alone."""
    import time
    now = now or time.time()
    taken = {(r["machine"], r["id"]) for r in recs if r.get("id") is not None}
    out = []
    for r in recs:
        tasks = (pueue.get(r["machine"]) or {}).get("tasks")
        if tasks is None:
            out.append(r)
            continue
        if r.get("id") is None:
            hit = sorted((t for t in tasks if (t.get("label") or "") == r["label"] and (r["machine"], t["id"]) not in taken
                          and (pueue_time(t.get("created_at")) or 0) >= r["added"] - SKEW), key=lambda t: t["id"])
            if hit:
                r = dict(r, id=hit[0]["id"])
                taken.add((r["machine"], r["id"]))
            elif now - r["added"] > LOST:
                continue
            out.append(r)
            continue
        if any(t["id"] == r["id"] and (t.get("label") or "") == r["label"] for t in tasks):
            out.append(r)
    return out


def identify(machine, task, recs):
    """Who a pueue task on this machine is -> its record dict(step, key, ...) (id and label both match); no record (added by hand) -> None."""
    label = task.get("label") or ""
    return next((r for r in recs if r["machine"] == machine and r.get("id") == task["id"] and r["label"] == label), None)


def backup_down(ok=None):
    """A backup machine (role backup in machines.py) is paused (policy.py's PAUSE) or unreachable this check (ok: the snapshot's
    s["ok"]) -> the reason; usable -> None. When unreachable, do not queue archives so queued ones do not all fail and stick."""
    M = _cfg().mtab()
    for b in M.backups():
        if b == M.hub():
            continue
        if M.paused(b):
            return f"{b} is paused ({M.paused(b)})"
        if ok is not None and ok.get(b) is False:
            return f"{b} is unreachable this time"
    return None

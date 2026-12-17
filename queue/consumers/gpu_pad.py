"""GPU pad (queue/gpu_pad.py): make room before starting; its share is subtracted when computing free GPU memory.
The handshake files sit in this account's private dir (proto.gpu_pad_base); they are read and touched only as regular files of this
account, never through a link."""
import fcntl
import os
import stat
import sys
import time

import proto

MIB, READY, START = proto.GPU_PAD_FILES


def active(w):
    return bool(os.environ.get("TASKQ_GPU_PAD_BASE") or os.environ.get("SLURM_JOB_ID"))


def setup(w):
    w.pad_base = pad_base(w.W)
    w.pad_now = lambda: pad_now(w.pad_base)


def before_start(w):
    return make_room(w.pad_base, w.say)


def pad_base(job=None):
    """This job's pad handshake prefix: TASKQ_GPU_PAD_BASE, else in this account's private dir (proto.gpu_pad_base); no job → None."""
    b = os.environ.get("TASKQ_GPU_PAD_BASE")
    if b:
        return b
    job = job or os.environ.get("SLURM_JOB_ID")
    return proto.gpu_pad_base(job, os.getuid()) if job else None


def _own(p):
    """os.lstat(p) when p is a regular file of this account (not a link), else None."""
    try:
        st = os.lstat(p)
    except OSError:
        return None
    return st if stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() else None


def _read(p):
    """Contents of p when it is a regular file of this account (opened without following a link), else ""."""
    try:
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return ""
    try:
        st = os.fstat(fd)
        return os.read(fd, 100).decode(errors="replace").strip() if stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() else ""
    finally:
        os.close(fd)


def pad_now(base):
    """MiB the pad currently holds; 0 when <base>.mib has not been updated for 60 seconds (the pad is gone) or is not this account's file."""
    st = _own(base + MIB) if base else None
    if st is None:
        return 0
    v = _read(base + MIB)
    return int(v) if v.isdigit() and time.time() - st.st_mtime <= 60 else 0


def make_room(base, say, wait=30):
    """Serialize requests per job and acknowledge only the exact timestamp we sent."""
    st = _own(base + MIB) if base else None
    if st is None or time.time() - st.st_mtime > 60:
        return True
    until = time.monotonic() + max(float(wait), 0)
    request = base + START

    def pause():
        left = until - time.monotonic()
        if left <= 0:
            return False
        time.sleep(min(left, 0.25))
        return True

    try:
        fd = os.open(request, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    except OSError:
        fd = None
    if fd is not None:
        try:
            m = os.fstat(fd)
            if stat.S_ISREG(m.st_mode) and m.st_uid == os.getuid():
                held = False
                while not held:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        held = True
                    except BlockingIOError:
                        if not pause():
                            break
                if held:
                    try:
                        os.unlink(base + READY)
                    except OSError:
                        pass
                    # Keep the original timestamp handshake compatible with existing pads.
                    t = max(time.time_ns(), os.fstat(fd).st_mtime_ns + 1_000_000)
                    os.utime(fd, ns=(t, t))
                    token = str(os.fstat(fd).st_mtime)
                    while True:
                        if _read(base + READY) == token or _read(base + MIB) == "0":
                            return True
                        if not pause():
                            break
        except OSError:
            pass
        finally:
            os.close(fd)
    if _read(base + MIB) == "0":
        return True
    say(f"GPU pad did not respond within {int(wait)} seconds ({base}{MIB} = {_read(base + MIB)}); room not confirmed")
    return False


def main(argv):
    """taskq pad room [--wait sec]: when a job's command needs GPU memory itself, first let the pad drop to floor and wait until it is ready.
    With no running pad (not in a Slurm job, no <base>.mib, or not updated for 60 seconds) do nothing and exit 0; exit 1 when it did not respond in time."""
    import argparse
    ap = argparse.ArgumentParser(description="let this job's GPU pad drop to floor and wait until it is ready")
    ap.add_argument("--wait", type=float, default=30, help="seconds to wait at most (default 30)")
    a = ap.parse_args(argv)
    base = pad_base()
    st = _own(base + MIB) if base else None
    if st is None or time.time() - st.st_mtime > 60:
        return 0
    say = lambda m: print(f"taskq pad: {m}", file=sys.stderr)  # noqa: E731
    return 0 if make_room(base, say, a.wait) else 1

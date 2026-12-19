"""GPU pad (queue/gpu_pad.py): make room before starting; its share is subtracted when computing free GPU memory.
The handshake files sit in this account's private dir (proto.gpu_pad_base); they are read and touched only as regular files of this
account, never through a link."""
import fcntl
import os
import stat
import sys
import time
from contextlib import suppress

import proto

MIB, READY, START = proto.GPU_PAD_FILES


def pad_base():
    """This job's pad handshake prefix: TASKQ_GPU_PAD_BASE, else in this account's private dir (proto.gpu_pad_base); no job → None."""
    b = os.environ.get("TASKQ_GPU_PAD_BASE")
    if b:
        return b
    job = os.environ.get("SLURM_JOB_ID")
    return proto.gpu_pad_base(job, os.getuid()) if job else None


def _fresh(base):
    """Only the pad's own recent memory report indicates a running pad."""
    if not base:
        return False
    try:
        st = os.lstat(base + MIB)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() and time.time() - st.st_mtime <= 60


def _read(p):
    """Contents of p when it is a regular file of this account (opened without following a link), else ""."""
    try:
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return ""
    try:
        st = os.fstat(fd)
        return os.read(fd, 100).decode(errors="replace").strip() if stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() else ""
    except OSError:
        return ""
    finally:
        os.close(fd)


def pad_now(base):
    """MiB the pad currently holds; 0 when <base>.mib has not been updated for 60 seconds (the pad is gone) or is not this account's file."""
    v = _read(base + MIB) if _fresh(base) else ""
    return int(v) if v.isdecimal() else 0


def _request(base, fd, until, cancelled):
    """Hold the start lock until this request's timestamp is acknowledged or the pad is empty."""
    def pause():
        left = until - time.monotonic()
        if left <= 0 or cancelled():
            return False
        time.sleep(min(left, 0.25))
        return not cancelled()

    m = os.fstat(fd)
    if not stat.S_ISREG(m.st_mode) or m.st_uid != os.getuid():
        return False
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if not pause():
                return False
    if cancelled():
        return False
    with suppress(OSError):
        os.unlink(base + READY)
    t = max(time.time_ns(), os.fstat(fd).st_mtime_ns + 1_000_000)
    os.utime(fd, ns=(t, t))
    token = str(os.fstat(fd).st_mtime)
    while not cancelled():
        if _read(base + READY) == token or _read(base + MIB) == "0":
            return True
        if not pause():
            break
    return False


def make_room(base, say, wait=30, cancelled=lambda: False):
    if cancelled():
        return False
    if not _fresh(base):
        return True
    until = time.monotonic() + max(float(wait), 0)
    with suppress(OSError):
        fd = os.open(base + START, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            if _request(base, fd, until, cancelled):
                return True
        finally:
            os.close(fd)
    if cancelled():
        return False
    reported = _read(base + MIB)
    if reported == "0":
        return True
    say(f"GPU pad did not respond within {int(wait)} seconds ({base}{MIB} = {reported}); room not confirmed")
    return False


def main(argv):
    """taskq pad room [--wait sec]: when a job's command needs GPU memory itself, first let the pad drop to floor and wait until it is ready.
    With no running pad (not in a Slurm job, no <base>.mib, or not updated for 60 seconds) do nothing and exit 0; exit 1 when it did not respond in time."""
    import argparse
    ap = argparse.ArgumentParser(description="let this job's GPU pad drop to floor and wait until it is ready")
    ap.add_argument("--wait", type=float, default=30, help="seconds to wait at most (default 30)")
    a = ap.parse_args(argv)
    say = lambda m: print(f"taskq pad: {m}", file=sys.stderr)  # noqa: E731
    return 0 if make_room(pad_base(), say, a.wait) else 1

"""One optional compute allocation for all file operations of a transfer.

The regular Agent submits the job. The job borrows the existing signed command
protocol with a private mailbox for the lifetime of the job. No second machine registration.
"""
import contextlib
import contextvars
import fcntl
from functools import wraps
import json
import os
import re
import secrets
import shlex
import shutil
import sys
import threading
import time

import cfg
import common as C
import proto

_active = contextvars.ContextVar("transfer", default={})


class AllocationTimeout(RuntimeError):
    """Slurm confirmed that the transfer job exhausted its wall time."""


def retry_timeouts(operation):
    """Re-enter through the owner's normal checks after releasing all transfer locks."""
    @wraps(operation)
    def run(*args, **kwargs):
        for attempt in range(3):
            try:
                return operation(*args, **kwargs)
            except AllocationTimeout as e:
                if attempt == 2:
                    raise
                print(f"{e}; retrying transfer ({attempt + 1}/2)", file=sys.stderr, flush=True)
    return run


def sync():
    path = cfg.local("sync")
    if path not in sys.path:
        sys.path.insert(0, path)
    import agent_box
    return agent_box


@contextlib.contextmanager
def scope(name, *, borrow=None, background=False):
    """Nested calls, including a Store subprocess, use the owner's allocation."""
    if not name or name in _active.get():
        yield
        return
    M = cfg.mtab()
    entry = M.MACHINES.get(name, {})
    if not borrow and not entry.get("transfer_job"):
        yield
        return
    with contextlib.ExitStack() as stack:
        if borrow:
            if not re.fullmatch(r"io-[0-9a-f]{32}", borrow) or M.whoami() != M.store():
                raise RuntimeError("invalid transfer session")
            box = sync()
            with open(box.mailbox(box.server(), borrow, proto.XFER_OWNER)) as owner:
                if owner.read() != name:
                    raise RuntimeError("transfer session target mismatch")
            address = borrow
        else:
            adapter = M.capability(entry)
            if not getattr(adapter, "transfer_submit", None) or not entry.get("agent") or M.whoami() != M.store():
                raise RuntimeError(f"{name}: transfer_job needs a Slurm Agent and a local Store")
            # Reserve at most one foreground slot per account. A queued backup
            # leaves the foreground slot free.
            slot = None if background else stack.enter_context(foreground(name))
            address = stack.enter_context(allocation(name, slot, entry, adapter))
        # The Store's stderr reader can finish the network part of a publish
        # while the owning thread is still waiting for the local commit.
        active = _active.get().copy()
        lock = threading.Lock()

        def release():
            with lock:
                if active.pop(name, None):
                    stack.close()

        active[name] = (address, None if borrow or background else release)
        token = _active.set(active)
        try:
            yield
        finally:
            # Disarm any late callback. Normal unwinding must still pass the
            # original exception to allocation() for timeout classification.
            with lock:
                active.pop(name, None)
            _active.reset(token)


def current(name):
    return _active.get().get(name, (None, None))[0]


def on_received(name, address):
    """Capture the owner's release callback before starting the pipe reader."""
    peer, release = _active.get().get(name, (None, None))
    return release if peer == address else None


@contextlib.contextmanager
def foreground(name):
    """Register before blocking. The kernel drops the registration if a waiter dies."""
    path = sync().tunnel().lock_path(name) + ".slot"
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path + ".waiting", "a") as waiting:
        fcntl.flock(waiting, fcntl.LOCK_SH)
        def report_wait():
            import jobs
            jobs.transfer_update(dict(channel=name, phase="waiting", waiting="transfer", last=time.time()))
        slot = C.flock(path, waiting=report_wait)
    with slot:
        yield slot


def has_waiters(slot):
    probe = C.flock(slot.name + ".waiting", wait=False)
    if probe is None:
        return True
    probe.close()
    return False


def resume(box, d, slot, name, profile, adapter, stack):
    """Consume a clean handoff once, before issuing any command for the new task."""
    slot.seek(0)
    address = slot.read()
    slot.truncate(0)
    if not re.fullmatch(r"io-[0-9a-f]{32}", address):
        return None
    root = box.mailbox(d, address)
    try:
        owner = stack.enter_context(open(os.path.join(root, proto.XFER_OWNER)))
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if owner.read() != name:
            return None
    except OSError:
        return None
    try:
        path = os.path.join(root, proto.XFER_HANDOFF)
        age = box.age(path)
        with open(path) as f:
            receipt = json.load(f)
        os.unlink(path)
        if (age is not None and 0 <= age < proto.XFER_HANDOFF_TTL and isinstance(receipt, dict)
                and receipt.get("profile") == profile and isinstance(job := receipt.get("job"), str)
                and box.read_key(d, address) and adapter.transfer_reusable(name, address, job)
                and C.run([sys.executable, __file__, address, "true"], timeout=20)[0] == 0):
            print(f"{name}: reusing transfer job {job}", file=sys.stderr, flush=True)
            return address, job
    except (OSError, ValueError):
        pass
    shutil.rmtree(root, ignore_errors=True)
    return None


def connect(box, d, root, address, name, profile, adapter, stack):
    owner = stack.enter_context(open(os.path.join(root, proto.XFER_OWNER), "x"))
    fcntl.flock(owner, fcntl.LOCK_EX)
    owner.write(name)
    owner.flush()
    config = dict(machine=address, key=box.make_key(d, address), url=profile["url"])
    job, present = stack.enter_context(adapter.transfer_submit(name, config, profile["resources"]))
    print(f"{name}: waiting for transfer job {job}", file=sys.stderr, flush=True)
    box.tunnel().transfer_event(channel=name, phase="waiting", waiting="allocation", last=time.time())
    end = time.monotonic() + proto.META_MAX
    check = time.monotonic() + 30
    while not os.path.exists(os.path.join(root, "seen")):
        now = time.monotonic()
        if now >= check or now >= end:
            if now >= end or not present():
                if adapter.transfer_timed_out(name, address, job):
                    raise AllocationTimeout(f"{name}: transfer job {job} timed out before connecting")
                reason = "did not connect in time" if now >= end else "ended before connecting"
                raise RuntimeError(f"{name}: transfer job {job} {reason}")
            check = time.monotonic() + 30
        time.sleep(1)
    print(f"{name}: transfer job {job} connected", file=sys.stderr, flush=True)
    box.tunnel().transfer_event(channel=name, phase="preparing", last=time.time())
    return job


@contextlib.contextmanager
def allocation(name, slot, entry, adapter):
    box = sync()
    d = box.server()
    resources = entry.get("backup_transfer_job") if slot is None else None
    profile = dict(resources=resources or entry["transfer_job"], root=entry["root"], url=box.tunnel().url(), ssh=entry.get("ssh"))
    with contextlib.ExitStack() as stack:
        previous = resume(box, d, slot, name, profile, adapter, stack) if slot else None
        address = previous[0] if previous else "io-" + secrets.token_hex(16)
        root = box.mailbox(d, address)
        handed = False
        if not previous:
            os.makedirs(root, mode=0o700)
        try:
            box.tunnel().transfer_event(channel=name, phase="preparing", last=time.time())
            if previous:
                job = previous[1]
            else:
                job = connect(box, d, root, address, name, profile, adapter, stack)
            try:
                yield address
            except AllocationTimeout:
                raise
            except Exception as e:
                if adapter.transfer_timed_out(name, address, job):
                    raise AllocationTimeout(f"{name}: transfer job {job} timed out") from e
                raise
            # Never hand off an interrupted transfer or an outstanding command.
            with contextlib.suppress(OSError):
                if (slot and has_waiters(slot) and not os.listdir(os.path.join(root, "inbox"))
                        and not os.listdir(os.path.join(root, "run"))):
                    C.write_json(os.path.join(root, proto.XFER_HANDOFF), dict(job=job, profile=profile), mode=0o600)
                    slot.write(address)
                    slot.flush()
                    handed = True
        finally:
            if not handed:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(os.path.join(root, "key"))
                shutil.rmtree(root, ignore_errors=True)


def argv_on(name, cmd, timeout):
    address = current(name)
    if not address:
        return C.argv_on(name, cmd, timeout)
    wrapped = C.remote_timeout(f"bash -c {shlex.quote(cmd)}", timeout)
    return [sys.executable, __file__, address, wrapped]


def run_on(name, cmd, timeout, input=None, say=None):
    try:
        argv = argv_on(name, cmd, timeout)
    except LookupError as e:
        return 255, "", str(e)
    return C.run(argv, timeout=timeout, input=input, say=say)


if __name__ == "__main__":
    box = sync()
    sys.exit(box.Call(box.server(), sys.argv[1], sys.argv[2]).run())

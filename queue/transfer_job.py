"""One optional compute allocation for all file operations of a transfer.

The regular Agent submits the job. The job borrows the existing signed command
protocol with a private, single-use mailbox. No second machine registration.
"""
import contextlib
import contextvars
import fcntl
import os
import re
import secrets
import shlex
import shutil
import sys
import time

import cfg
import common as C
import proto

_active = contextvars.ContextVar("transfer", default={})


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
            submit = getattr(M.capability(entry), "transfer_submit", None)
            if not submit or not entry.get("agent") or M.whoami() != M.store():
                raise RuntimeError(f"{name}: transfer_job needs a Slurm Agent and a local Store")
            # Reserve at most one foreground slot per account. A queued backup
            # leaves the foreground slot free.
            if not background:
                stack.enter_context(C.flock(sync().tunnel().lock_path(name) + ".slot"))
            address = stack.enter_context(allocation(name, submit))
        token = _active.set({**_active.get(), name: address})
        try:
            yield
        finally:
            _active.reset(token)


def current(name):
    return _active.get().get(name)


@contextlib.contextmanager
def allocation(name, submit):
    box = sync()
    d = box.server()
    address = "io-" + secrets.token_hex(16)
    root = box.mailbox(d, address)
    os.makedirs(root, mode=0o700)
    try:
        with open(os.path.join(root, proto.XFER_OWNER), "x") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX)
            owner.write(name)
            owner.flush()
            config = dict(machine=address, key=box.make_key(d, address), url=box.tunnel().url())
            box.tunnel().transfer_event(channel=name, phase="preparing", last=time.time())
            with submit(name, config) as (job, present):
                print(f"{name}: waiting for transfer job {job}", file=sys.stderr, flush=True)
                end = time.monotonic() + proto.META_MAX
                check = time.monotonic() + 30
                while not os.path.exists(os.path.join(root, "seen")):
                    if time.monotonic() >= end:
                        raise RuntimeError(f"{name}: transfer job {job} did not connect in time")
                    if time.monotonic() >= check:
                        if not present():
                            raise RuntimeError(f"{name}: transfer job {job} ended before connecting")
                        check = time.monotonic() + 30
                    time.sleep(1)
                print(f"{name}: transfer job {job} connected", file=sys.stderr, flush=True)
                try:
                    yield address
                finally:
                    # Stop accepting new commands before returning the CPU slot.
                    with contextlib.suppress(FileNotFoundError):
                        os.unlink(os.path.join(root, "key"))
    finally:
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

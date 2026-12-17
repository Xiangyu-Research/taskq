#!/usr/bin/env python3
"""taskq hub run: keep the hub's own services running and schedule, in the foreground (the main process of the hub's container,
deploy/hub/, or of a service on a bare host).

    taskq hub run            run until SIGTERM or SIGINT
    taskq hub run --check    exit 0 when a hub run is up here and its last step is recent (the container's health check)

What it runs each HUB_STEP, how it stops and the hub loop it holds: queue/README.md "Agents" (the hub takes no agent) and
"The hub loop".
"""
import argparse
import fcntl
import json
import math
import os
import signal
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for _d in ("queue", "sites", "sync"):
    sys.path.insert(0, os.path.join(CORE, _d))
import agent as A  # noqa: E402  sync/agent.py: the clock
import cfg  # noqa: E402
import common as C  # noqa: E402
import proto as P  # noqa: E402
import hubloop as HL  # noqa: E402

SETUP_TIMEOUT = 900
HEARTBEAT = ("pid", "identity", "started", "stopped", "step", "setup", "boot", "server", "code", "loop", "last_pass", "timers", "git")


class Stop(BaseException):
    pass


def log(msg):
    sys.stdout.write(f"{time.strftime('%F %T')} hub run: {msg}\n")
    sys.stdout.flush()


def paths():
    return cfg.hub_run_path(), cfg.state(P.HUB_RUN + ".lock")


def account_lock_path():
    """The live project and clock belong to the account, independent of TASKQ_STATE."""
    return os.path.join(os.path.expanduser(P.BASE_DIR), P.HUB_RUN + ".account.lock")


def _run_lock(path):
    """The caller holds this descriptor for the lifetime of the process."""
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    return os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)


def boot():
    """What names this start of the machine or of the hub's container for the clock's @reboot: the kernel's boot and the start
    of pid 1 (in clock ticks), so a container restart counts as one."""
    try:
        with open("/proc/1/stat") as f:
            start = f.read().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        start = "none"
    return f"{A.boot_id()}/{start}"


def setup():
    """taskq site setup for this machine → its exit code (its output goes to ours)."""
    env = dict(os.environ, TASKQ_PROG="taskq site setup")
    try:
        return subprocess.run(["bash", os.path.join(CORE, "queue", "setup.sh")], env=env, stdin=subprocess.DEVNULL,
                              timeout=SETUP_TIMEOUT).returncode
    except subprocess.TimeoutExpired:
        log(f"taskq site setup did not finish within {SETUP_TIMEOUT} s")
        return P.EXIT["timeout"]


def transfer(me):
    import mtab as M
    import tunnel as T
    return T.bind() if M.machine(me).get("transfer") else None


def server(bind):
    """Make sure the file server answers on bind → "up", "started" or why not."""
    import tunnel as T
    try:
        d = T.srv_dir()
        return "up" if T.ensure_server(bind, d, T.server_key(d), start=True) else "started"
    except (OSError, RuntimeError) as e:
        return f"not running: {e}"


def reap(keep=()):
    """Collect children that ended: the file server is started as ours (after starting again in place no Popen knows it), and
    as a container's pid 1 this process adopts the hub's job wrappers once the pass that started them has exited.
    keep: pids the loop waits for itself (left for it, and with them whoever ended after them, until next time)."""
    if keep is None:  # another thread owns subprocesses
        return
    while True:
        try:
            r = os.waitid(os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            return
        if r is None or r.si_pid in keep:
            return
        os.waitpid(r.si_pid, 0)


def stop_server(bind):
    import tunnel as T
    try:
        pid = T.server_pid(bind, T.srv_dir())
    except (OSError, RuntimeError):
        return
    if pid:
        os.kill(pid, signal.SIGTERM)
        for _ in range(100):
            reap()
            if not T.alive(pid):
                return
            time.sleep(0.1)


def code():
    r = subprocess.run(["git", "-C", CORE, "rev-parse", "HEAD"], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None


def argv():
    """This process's command line, to start it again (bin/taskq replaces sys.argv while a command runs)."""
    return [sys.executable, *sys.orig_argv[1:]]


def loads():
    """The actual scheduler entry points load this machine's configuration."""
    try:
        HL.project.preflight(CORE, None if cfg.standalone() else cfg.project_dir(), hub=True)
        return True
    except RuntimeError:
        return False


@contextmanager
def update_locks():
    with ExitStack() as locks:
        roots = [CORE]
        if not cfg.standalone() and os.path.realpath(cfg.project_dir()) != os.path.realpath(CORE):
            roots.append(cfg.project_dir())
        for root in roots:
            if os.path.lexists(os.path.join(root, ".git")):
                locks.enter_context(HL.project.update_lock(root, wait=False))
        yield


def step(me, beat, bind, now, keep=()):
    """One step at time now (beat: the heartbeat so far, updated; keep: see reap)."""
    reap(keep)
    if beat["setup"] != 0:
        log("taskq site setup")
        beat["setup"] = setup()
        if beat["setup"]:
            log(f"taskq site setup: exit {beat['setup']}; again at the next step")
    beat["boot"] = beat["boot"] or boot()
    try:
        # An old clock may still call the previous project until setup replaces it.
        if not beat["setup"] or not cfg.standalone():
            for when, cmd in A.clock_tick(me, now, start=A.clock_start, boot=beat["boot"]):
                log(f"clock {when}: {cmd}")
    except Exception as e:  # noqa: BLE001  the clock keeps going whatever one step does
        log(f"clock: step failed: {e}")
    if bind:
        s = server(bind)
        if s != "up":
            log(f"file server on {bind}: {s}")
        beat["server"] = s
    beat["step"] = int(now)
    A.write_json(paths()[0], beat, mode=0o644)


def stopping(me, bind):
    if bind:
        stop_server(bind)
    log("stopped")


def process_identity(pid):
    """Identity for a live process on this boot, not just a reusable numeric PID."""
    row = C.proc_stat(pid)
    boot_id = A.boot_id()
    if not row or row[0] in ("Z", "X") or not boot_id:
        return None
    return f"{boot_id}/{row[19]}"


def holds_hub_lock(pid, lock_path):
    fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return os.read(fd, 64).strip() == str(pid).encode()
        return False
    finally:
        os.close(fd)


def check():
    beat_path, lock_path = paths()
    try:
        with open(beat_path) as f:
            b = json.load(f)
        pid, step = b["pid"], b["step"]
        if type(pid) is not int or pid <= 0 or b.get("stopped"):
            raise ValueError("hub run stopped or has no valid PID")
        if type(step) not in (int, float) or not math.isfinite(step):
            raise ValueError("hub run has not completed a valid first step")
        late = time.time() - step
        if late < -5:
            raise ValueError("hub run step is ahead of the local clock")
        identity = process_identity(pid)
        if not identity or b.get("identity") != identity or not holds_hub_lock(pid, lock_path):
            raise ValueError("the recorded process does not hold the hub lock")
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as e:
        print(f"taskq hub run is not up here ({e})", file=sys.stderr)
        return 1
    if late > P.HUB_LATE:
        print(f"taskq hub run (pid {pid}) last stepped {late:.0f} s ago", file=sys.stderr)
        return 1
    print(f"taskq hub run up (pid {pid}): file server {b.get('server') or 'not here'}")
    return 0


def run():
    import mtab as M
    me = M.whoami()
    try:
        hub = M.hub()
    except LookupError:
        hub = None
    if me is None or me != hub:
        print(f"taskq hub run: runs on the hub ({hub}); this is {me}", file=sys.stderr)
        return P.EXIT["no_queue"]
    repo = M.machine(me).get("repo")
    if repo and not cfg.standalone() and os.path.realpath(os.path.expanduser(repo)) != os.path.realpath(cfg.REPO):
        print(f"taskq hub run: runs with the project {cfg.REPO}, but {me}'s repo in the machine table is {repo} (the clone its "
              f"timed commands use and keep up to date): run it with --project {repo}", file=sys.stderr)
        return 1
    account = _run_lock(account_lock_path())
    try:
        try:
            fcntl.flock(account, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            who = os.read(account, 32).decode(errors="replace").strip() or "unknown"
            print(f"taskq hub run: another project is using this account's Hub lock (pid {who})", file=sys.stderr)
            return 1
        os.ftruncate(account, 0)
        os.write(account, f"{os.getpid()}\n".encode())
        fd = _run_lock(paths()[1])  # Keep the older per-state lock, always acquired second.
        try:
            return locked(me, fd)
        finally:
            os.close(fd)
    finally:
        os.close(account)


def locked(me, fd):
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(f"taskq hub run: another one is up here (pid {os.read(fd, 32).decode().strip()})", file=sys.stderr)
        return 1
    os.ftruncate(fd, 0)
    os.write(fd, f"{os.getpid()}\n".encode())
    HL.mark_live()

    loop, polling, requested = None, False, False

    def stop(*_):
        nonlocal requested
        if polling:  # allow Popen to return and the loop to register its child
            requested = True
        else:
            raise Stop
    bind, fp = transfer(me), code()
    beat = dict.fromkeys(HEARTBEAT)
    beat.update(pid=os.getpid(), identity=process_identity(os.getpid()), started=int(time.time()), code=fp)
    save = lambda: A.write_json(paths()[0], beat, mode=0o644)  # noqa: E731
    try:
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        log(f"up on {me} (pid {os.getpid()}, code {fp and fp[:12]})")
        loop = Loop(beat, save, log, time.time(), prev=cfg.hub_run_state())
        next_step, retry_load, moved = 0, 0, None
        while True:
            now = time.time()
            if now >= next_step:
                step(me, beat, bind, now, loop.children())
                next_step = now - now % P.HUB_STEP + P.HUB_STEP + 1
                new = code()
                if new and fp and new != fp and not moved and loop.git is None and not loop.sync_pending:
                    if loads():
                        moved = f"scheduler code changed ({fp[:12]} -> {new[:12]})"
                        loop.restart = True
                    else:
                        log(f"scheduler code changed to {new[:12]} but does not load; pausing new passes")
                        loop.restart = True
                        retry_load = next_step
            polling = True
            loop.poll(now)
            polling = False
            if requested:
                raise Stop
            if (moved or loop.restart) and loop.proc is None and loop.git is None and not loop.sync_pending and now >= retry_load:
                try:
                    with update_locks():
                        # An earlier successful check is not sufficient: a pass
                        # may have kept this process alive while the checkout changed.
                        if loads():
                            restart(moved or "the project clone changed")
                        log("updated checkout does not load; pausing new passes until the next check")
                except (RuntimeError, OSError) as e:
                    log(f"cannot switch checkout while its update is unsettled: {e}")
                retry_load = next_step
            time.sleep(1 - time.time() % 1)
    except Stop:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        beat["stopped"] = int(time.time())
        if loop is not None and loop.git is not None:
            loop.stop_git()
        try:
            save()
        except OSError as e:
            log(f"could not record stopped heartbeat: {e}")
        stopping(me, bind)
        return 0
    finally:
        if loop is not None and loop.proc:
            loop.stop_pass()


Loop = HL.Loop


def restart(why):
    log(f"{why}: starting again in place")
    sys.stdout.flush()
    os.execv(sys.executable, argv())


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq hub run", description=__doc__.split("\n\n")[0].split(": ", 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__.split("\n\n", 2)[2])
    ap.add_argument("--check", action="store_true", help="exit 0 when a hub run is up here, its last step within "
                                                         f"{P.span(P.HUB_LATE)}")
    a = ap.parse_args(argv)
    return check() if a.check else run()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

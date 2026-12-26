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
import hashlib
import json
import math
import os
import signal
import sqlite3
import subprocess
import sys
import time
import threading
from contextlib import ExitStack

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for _d in ("queue", "sites", "sync"):
    sys.path.insert(0, os.path.join(CORE, _d))
import agent as A  # noqa: E402  sync/agent.py: the clock
import common as C  # noqa: E402
import cfg  # noqa: E402
import proto as P  # noqa: E402
import hubloop as HL  # noqa: E402

SETUP_TIMEOUT = 900
HEARTBEAT = ("pid", "identity", "started", "stopped", "step", "setup", "clock_paused", "boot", "server", "code", "loop", "last_pass", "timers", "git")


class Stop(BaseException):
    pass


def log(msg):
    sys.stdout.write(f"{time.strftime('%F %T')} hub run: {msg}\n")
    sys.stdout.flush()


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


def start_setup():
    cmd = ["bash", os.path.join(CORE, "queue", "setup.sh")]
    return subprocess.Popen(cmd, env=dict(os.environ, TASKQ_PROG="taskq site setup"),
                            stdin=subprocess.DEVNULL, start_new_session=True)


def clock_allowed():
    """A clock can start commands too. An incompatible Hub waits for migration."""
    import db
    try:
        if not os.path.exists(db.path()):
            return not os.path.exists(HL.C.format_path()) or not HL.C.format_problem()
        if HL.C.format_problem():
            return False
        conn = db.connect(ro=True, timeout=0)
        if conn is None:
            return False
        try:
            return db.user_version(conn) == db.VERSION and not db.get_meta(conn, P.REPATH_PENDING)
        finally:
            conn.close()
    except (OSError, sqlite3.Error, ValueError):
        return False


def prepare_clock(me, beat, now):
    """Only a real clock needs the shell setup. Invalidate ownership before attempting replacement."""
    beat["clock_paused"] = True
    try:
        metadata = A.path("clock", me) + ".owner.json"
        try:
            os.unlink(metadata)
        except FileNotFoundError:
            pass
        if cfg.mtab().machine(me).get("gpu_log") or (not cfg.standalone() and cfg.cron(me)):
            log("taskq site setup")
            return dict(p=start_setup(), start=now, mode="clock setup")
        A.set_clock(me, [])
        setup_result(me, beat, 0)
    except (OSError, ValueError) as err:
        setup_result(me, beat, 1)
        log(f"cannot prepare clock: {err}")


def transfer(me):
    import mtab as M
    import tunnel as T
    return T.bind() if M.machine(me).get("transfer") else None


def server(bind):
    """Report up only after an authenticated response on bind."""
    import tunnel as T
    try:
        d = T.srv_dir()
        T.ensure_server(bind, d, T.server_key(d), start=True)
        return "up"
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
        os.waitpid(r.si_pid, os.WNOHANG)


def stop_server(bind):
    import tunnel as T
    try:
        pid = T.server_pid(bind, T.srv_dir())
    except (OSError, RuntimeError):
        return
    if pid:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        for _ in range(100):
            reap()
            if not T.alive(pid):
                return
            time.sleep(0.1)


def code():
    try:
        r = subprocess.run(["git", "-C", CORE, "rev-parse", "HEAD"], capture_output=True, text=True, timeout=1)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return r.stdout.strip() if r.returncode == 0 else None


def argv():
    """This process's command line, to start it again (bin/taskq replaces sys.argv while a command runs)."""
    return [sys.executable, *sys.orig_argv[1:]]


def configuration():
    """Identify the inputs cached by cfg and the machine table, including atomic replacements."""
    paths = [os.path.join(cfg.config_dir(), "machines.py")]
    if not cfg.standalone():
        paths.append(os.path.join(cfg.project_dir(), ".taskq.toml"))
    stamps = []
    for path in paths:
        try:
            st = os.stat(path)
            stamps.append((st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size))
        except OSError as e:
            stamps.append(e.errno)
    return stamps


def clock_owner():
    return dict(mode="standalone", project=None) if cfg.standalone() else dict(mode="project", project=os.path.realpath(cfg.project_dir()))


def clock_snapshot(me):
    clock = A.path("clock", me)
    with open(clock, "rb") as f:
        raw = f.read()
    stamp = dict(clock_owner(), sha256=hashlib.sha256(raw).hexdigest())
    return A.check_clock(json.loads(raw)), stamp, clock + ".owner.json"


def remember_clock(me):
    _, stamp, metadata = clock_snapshot(me)
    A.write_json(metadata, stamp, mode=0o600)


def checked_clock(me):
    try:
        items, stamp, metadata = clock_snapshot(me)
        return items if A.read_json(metadata, None) == stamp else None
    except (OSError, ValueError):
        return None


def setup_result(me, beat, rc):
    beat["setup"] = rc
    if not rc:
        try:
            remember_clock(me)
        except (OSError, ValueError) as err:
            beat["setup"] = 1
            log(f"could not record clock ownership: {err}")
    if beat["setup"]:
        log(f"taskq site setup: exit {beat['setup']}; again after the retry interval")


def step(me, beat, now):
    """Only tick a checked, nonempty clock on a settled checkout."""
    beat["boot"] = beat["boot"] or boot()
    try:
        entries = checked_clock(me)
        if entries == []:
            beat["clock_paused"] = False
        elif entries is not None and clock_allowed():
            for when, cmd in A.clock_tick(me, now, start=A.clock_start, boot=beat["boot"], entries=entries):
                log(f"clock {when}: {cmd}")
            beat["clock_paused"] = False
        elif not beat["clock_paused"]:
            beat["clock_paused"] = True
            log("clock paused: no checked clock for this project and mode or Hub state unavailable")
    except Exception as e:  # noqa: BLE001  the clock keeps going whatever one step does
        beat["clock_paused"] = True
        log(f"clock: step failed: {e}")


def stopping(bind):
    if bind:
        stop_server(bind)
    log("stopped")


def check():
    try:
        b = cfg.hub_run_state()
        pid, step = C.hub_run(b), b.get("step")
        if not pid:
            raise ValueError("the recorded process does not hold both Hub locks")
        if type(step) not in (int, float) or not math.isfinite(step):
            raise ValueError("hub run has not completed a valid first step")
        late = time.time() - step
        if late < -5:
            raise ValueError("hub run step is ahead of the local clock")
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as e:
        print(f"taskq hub run is not up here ({e})", file=sys.stderr)
        return 1
    if late > P.HUB_LATE:
        print(f"taskq hub run (pid {pid}) last stepped {late:.0f} s ago", file=sys.stderr)
        return 1
    print(f"taskq hub run up (pid {pid}): file server {b.get('server') or 'not here'}")
    status = cfg.schedule_status(b)
    if status:
        stamp = status["last_success"]
        when = time.strftime("%F %T", time.localtime(stamp)) if stamp else "none"
        print(f"Last valid schedule: {when}. {status['blocked'] or 'Scheduling current'}")
    return 0


def validate_startup(live_repo=None):
    """Check the selected machine and final checkout without acquiring locks or starting services."""
    import mtab as M
    me = M.whoami()
    try:
        hub = M.hub()
    except LookupError:
        hub = None
    if me is None or me != hub:
        raise LookupError(f"runs on the hub ({hub}); this is {me}")
    cfg.settings()  # validate global settings even with explicit state and no clock
    repo = M.machine(me).get("repo")
    root = live_repo or cfg.REPO
    if repo and not cfg.standalone() and os.path.realpath(os.path.expanduser(repo)) != os.path.realpath(root):
        raise ValueError(f"runs with the project {root}, but {me}'s repo in the machine table is {repo} (the clone its "
                         f"timed commands use and keep up to date): run it with --project {repo}")
    return me


def run():
    try:
        me = validate_startup()
    except (LookupError, ValueError) as error:
        print(f"taskq hub run: {error}", file=sys.stderr)
        return P.EXIT["no_queue"] if isinstance(error, LookupError) else 1
    account = _run_lock(cfg.account_lock_path())
    try:
        try:
            fcntl.flock(account, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            who = os.read(account, 32).decode(errors="replace").strip() or "unknown"
            print(f"taskq hub run: another project is using this account's Hub lock (pid {who})", file=sys.stderr)
            return 1
        os.ftruncate(account, 0)
        os.write(account, f"{os.getpid()}\n".encode())
        fd = _run_lock(cfg.hub_lock_path())  # Keep the older per-state lock, always acquired second.
        try:
            with ExitStack() as uses:
                repo = None if cfg.standalone() else cfg.project_dir()
                for root in HL.publication_roots(repo).values():
                    uses.enter_context(HL.project.checkout_use(root))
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

    loop, polling, requested = None, False, False
    installer = service = None

    def stop(*_):
        nonlocal requested
        if polling:  # allow Popen to return and the loop to register its child
            requested = True
        else:
            raise Stop
    bind, fp, config = transfer(me), code(), configuration()
    beat = dict.fromkeys(HEARTBEAT)
    beat.update(pid=os.getpid(), identity=C.process_identity(os.getpid()), started=int(time.time()), code=fp)
    save = lambda: A.write_json(cfg.hub_run_path(), beat, mode=0o644)  # noqa: E731
    def maintain():
        try:
            beat["server"] = server(bind)
        except Exception as err:  # noqa: BLE001
            beat["server"] = f"not running: {err}"
        if beat["server"] != "up":
            log(f"file server on {bind}: {beat['server']}")

    try:
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        log(f"up on {me} (pid {os.getpid()}, code {fp and fp[:12]})")
        wall, origin = time.time(), time.monotonic()
        loop = Loop(beat, save, log, wall, prev=cfg.hub_run_state())
        next_step = clock_retry = 0
        moved = None
        if not loop.blocked():
            HL.mark_live()
        while True:
            polling = True  # TERM cannot lose a child between Popen and registration.
            mono = time.monotonic()
            now, calendar = wall + (mono - origin), time.time()
            loop.offset = calendar - now
            if installer:
                rc = HL.child_exit(installer, now, SETUP_TIMEOUT, log)
                if rc is not None:
                    installer = None
                    setup_result(me, beat, P.EXIT["timeout"] if rc == "killed" else rc)
                    clock_retry = now + P.HUB_STEP
                    if not beat["setup"] and not loop.blocked() and configuration() == config:
                        step(me, beat, calendar)
            if service and not service.is_alive():
                service = None
            due = now >= next_step
            if due:
                if not service:
                    children = loop.children()
                    if children is not None and installer:
                        children.add(installer["p"].pid)
                    reap(children)
                if not loop.blocked():
                    new = code()
                    if new and fp and new != fp:
                        moved = f"scheduler code changed ({fp[:12]} -> {new[:12]})"
                    elif configuration() != config:
                        moved = "Hub configuration changed"
                    if moved:
                        loop.sync_pending = True
                        loop.timers["git"] = 0
                beat["step"] = int(calendar)
                next_step = now + P.HUB_STEP
            if loop.blocked():
                beat["clock_paused"] = True
            elif not loop.ready.is_set():
                if installer is None and beat["setup"] != 0 and now >= clock_retry:
                    installer = prepare_clock(me, beat, now)
                    clock_retry = now + P.HUB_STEP
                if due:
                    if beat["setup"] == 0:
                        step(me, beat, calendar)
                    if bind and not service:
                        service = threading.Thread(target=maintain, daemon=True)
                        service.start()
            if due:
                fault = P.alert_id("health", "clock")
                if beat["setup"] or beat["setup"] == 0 and beat["clock_paused"] and not loop.blocked():
                    loop.alert(fault, "Hub clock unavailable. Check taskq site setup and restart the Hub after correcting its configuration.", now)
                elif not beat["clock_paused"]:
                    loop.clear(fault, now)
                loop.publish(now)
            if not requested:
                loop.poll(now, local_busy=bool(installer or service))
            polling = False
            if requested:
                raise Stop
            if loop.restart:
                try:
                    restart(moved or "verified checkout update")
                except OSError as e:
                    log(f"exec failed: {e}")
                    loop.restart, loop.sync_pending = False, True
                    beat["git"] = dict(incomplete=True, error=f"exec failed: {e}")
                    loop.publish(now)
            time.sleep(max(0, mono + 1 - time.monotonic()))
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
        if service:
            service.join(timeout=20)
        stopping(bind)
        return 0
    finally:
        if installer and not HL.kill(installer["p"], grace=2):
            log("site setup still awaiting reap")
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

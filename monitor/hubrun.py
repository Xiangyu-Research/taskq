#!/usr/bin/env python3
"""taskq hub run: keep the hub's own services running, in the foreground. The main process of the hub's container (deploy/hub/):
on a hub that no agent runs, nothing else runs its clock.

    taskq hub run            run until SIGTERM or SIGINT
    taskq hub run --check    exit 0 when a hub run is up here and its last step is recent (the container's health check)

Once a minute, one step:
  setup   taskq site setup for this machine (queue/setup.sh: the pueue daemon, the hub's groups, this machine's clock entries):
          at the first step, after one that failed, and when the daemon is gone (crashed, killed), which starts it again
  clock   this machine's timed commands (the entries setup wrote, run as an agent runs them: sync/agent.py clock_tick), with
          @reboot meaning once per start of the pueue daemon, since that is when the hub's tasks were interrupted
  server  the file server on this machine's transfer bind (the hub API, the web console, agents' mailboxes, transfers): started
          again when it does not answer as ours
  code    the scheduler code changed (taskq self update): this command starts itself again in place once the new code loads;
          the daemon and the file server keep running
and records itself in <state>/hub-run.json (HEARTBEAT fields). Each part's failure is logged and tried again at the next step.
Stop (SIGTERM, SIGINT): pueue shutdown (the boot step of the next start puts back what it interrupted), the file server stopped
by its pid file, exit 0. One per account (lock <state>/hub-run.lock); refused where this machine is not the hub, an agent runs
its clock (agent in the machine table), or the project it runs with is not the hub's repo in the machine table.
"""
import argparse
import fcntl
import json
import os
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for _d in ("queue", "sites", "sync"):
    sys.path.insert(0, os.path.join(CORE, _d))
import agent as A  # noqa: E402  sync/agent.py: the clock
import cfg  # noqa: E402
import proto as P  # noqa: E402

STEP = 60
LATE = 3 * STEP
SETUP_TIMEOUT = 900
HEARTBEAT = ("pid", "started", "step", "setup", "pueued", "boot", "server", "code")


class Stop(BaseException):
    pass


def log(msg):
    sys.stdout.write(f"{time.strftime('%F %T')} hub run: {msg}\n")
    sys.stdout.flush()


def paths():
    return cfg.state("hub-run.json"), cfg.state("hub-run.lock")


def pueued():
    """This account's pueue daemon (pid file in the runtime directory setup.sh gives it) → (pid, start in clock ticks), or None."""
    try:
        with open(os.path.join(os.path.expanduser("~"), ".local", "share", "pueue", "pueue.pid")) as f:
            pid = int(f.read().strip())
        with open(f"/proc/{pid}/stat") as f:
            stat = f.read()
    except (OSError, ValueError):
        return None
    name, rest = stat[stat.index("(") + 1:stat.rindex(")")], stat[stat.rindex(")") + 2:].split()
    return (pid, int(rest[19])) if name.startswith("pueued") and rest[0] != "Z" else None


def boot_of(d):
    """The pueue daemon's start → what names the current boot for the clock (the kernel's boot and that start)."""
    return f"{A.boot_id()}/{d[0]}.{d[1]}" if d else f"{A.boot_id()}/none"


def setup():
    """taskq site setup for this machine → its exit code (its output goes to ours)."""
    env = dict(os.environ, TASKQ_PROG="taskq site setup")
    try:
        return subprocess.run(["bash", os.path.join(CORE, "queue", "setup.sh")], env=env, stdin=subprocess.DEVNULL,
                              timeout=SETUP_TIMEOUT).returncode
    except subprocess.TimeoutExpired:
        log(f"taskq site setup did not finish within {SETUP_TIMEOUT} s")
        return 124


def transfer(me):
    import mtab as M
    t = M.machine(me).get("transfer")
    return t[1] if t else None


def server(bind):
    """Make sure the file server answers on bind → "up", "started" or why not."""
    import tunnel as T
    try:
        d = T.srv_dir()
        return "up" if T.ensure_server(bind, d, T.server_key(d)) else "started"
    except (OSError, RuntimeError) as e:
        return f"not running: {e}"


def reap():
    """Collect children that ended: the file server is started as ours, and after starting again in place no Popen knows it."""
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if not pid:
            return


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
    """The scheduler code on disk now loads this command → True."""
    r = subprocess.run([*argv(), "--help"], capture_output=True, timeout=120)
    return r.returncode == 0


def step(me, beat, bind, now):
    """One step at time now (beat: the heartbeat so far, updated)."""
    reap()
    d = pueued()
    if d is None or beat["setup"] != 0:
        log("taskq site setup" + ("" if d else " (the pueue daemon is not running)"))
        beat["setup"] = setup()
        d = pueued()
        if beat["setup"] or d is None:
            log(f"taskq site setup: exit {beat['setup']}, pueue daemon {d[0] if d else 'not running'}; again at the next step")
    beat.update(pueued=d and d[0], boot=boot_of(d))
    try:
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
    import mtab as M
    if pueued():
        log("stopping: pueue shutdown")
        subprocess.run([os.path.expanduser(M.machine(me)["pueue"]), "shutdown"], capture_output=True, timeout=60)
    if bind:
        stop_server(bind)
    log("stopped")


def check():
    beat_path, _ = paths()
    try:
        with open(beat_path) as f:
            b = json.load(f)
        os.kill(b["pid"], 0)
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"taskq hub run is not up here ({e})", file=sys.stderr)
        return 1
    late = time.time() - b["step"]
    if late > LATE:
        print(f"taskq hub run (pid {b['pid']}) last stepped {late:.0f} s ago", file=sys.stderr)
        return 1
    print(f"taskq hub run up (pid {b['pid']}): pueue daemon {b['pueued'] or 'not running'}, file server {b['server'] or 'not here'}")
    return 0 if b["pueued"] else 1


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
    if M.machine(me).get("agent"):
        print(f"taskq hub run: {me}'s agent runs its clock (agent in the machine table); hub run is for a hub without one",
              file=sys.stderr)
        return 1
    repo = M.machine(me).get("repo")
    if repo and os.path.realpath(os.path.expanduser(repo)) != os.path.realpath(cfg.REPO):
        print(f"taskq hub run: runs with the project {cfg.REPO}, but {me}'s repo in the machine table is {repo} (the clone its "
              f"timed commands use and keep up to date): run it with --project {repo}", file=sys.stderr)
        return 1
    lock_path = paths()[1]
    os.makedirs(os.path.dirname(lock_path), exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        return locked(me, fd)
    finally:
        os.close(fd)


def locked(me, fd):
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(f"taskq hub run: another one is up here (pid {os.read(fd, 32).decode().strip()})", file=sys.stderr)
        return 1
    os.ftruncate(fd, 0)
    os.write(fd, f"{os.getpid()}\n".encode())

    def stop(*_):
        raise Stop
    bind, fp = transfer(me), code()
    beat = dict.fromkeys(HEARTBEAT)
    beat.update(pid=os.getpid(), started=int(time.time()), code=fp)
    try:
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        log(f"up on {me} (pid {os.getpid()}, code {fp and fp[:12]})")
        while True:
            step(me, beat, bind, time.time())
            new = code()
            if new and fp and new != fp:
                if loads():
                    log(f"scheduler code changed ({fp[:12]} -> {new[:12]}): starting again in place")
                    sys.stdout.flush()
                    os.execv(sys.executable, argv())
                log(f"scheduler code changed to {new[:12]} but does not load; staying on {fp[:12]}")
                fp = new
            time.sleep(STEP - time.time() % STEP + 1)
    except Stop:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        stopping(me, bind)
        return 0


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq hub run", description=__doc__.split("\n\n")[0].split(": ", 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__.split("\n\n", 2)[2])
    ap.add_argument("--check", action="store_true", help="exit 0 when a hub run is up here, its last step within "
                                                         f"{LATE} s and the pueue daemon running")
    a = ap.parse_args(argv)
    return check() if a.check else run()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

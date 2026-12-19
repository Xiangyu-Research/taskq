#!/usr/bin/env python3
"""Tests for the resident agent (sync/agent.py) and its hub side (sync/agent_box.py, xssh): the file server on 127.0.0.1, an agent
installed under a temp HOME through a fake ssh, commands through xssh. Run on the hub."""
import atexit
import hashlib
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import agent as A  # noqa: E402

T = fixture.tmpdir(prefix="test_agent_")
os.chmod(T, 0o700)
HOME = os.path.join(T, "home")
os.makedirs(HOME)
INST = os.path.join(HOME, ".taskq/agent/agent.py")
CONF = os.path.join(HOME, ".taskq/config/agent-site-res.json")
LOCK = os.path.join(HOME, ".taskq/state/agent-site-res.lock")
LOG = os.path.join(HOME, ".taskq/logs/agent-site-res.log")
OLD_LOCK = os.path.join(HOME, ".local/state/taskq/agent-site-res.lock")
SRV = os.path.join(T, "tunnel_srv")
MB = os.path.join(SRV, "agent", "site-res")
XSSH = os.path.join(HERE, "xssh")
HOST = "fake-res-host"
FAKE = os.path.join(T, "fake_ssh")
with open(FAKE, "w") as f:  # drop ssh options, then the host; run the rest in HOME (marks that the real ssh was used)
    f.write('#!/bin/bash\nwhile [[ $1 == -* ]]; do [[ $1 == -o ]] && shift; shift; done\nshift\ntouch "$HOME/used_ssh"\n'
            'cd "$HOME" && exec bash -c "$*"\n')
os.chmod(FAKE, 0o755)
with open(os.path.join(T, "sitecustomize.py"), "w") as f:  # site-res goes through its agent in child processes
    f.write(f"import sys\nsys.path.insert(0, {fixture.CONFIG!r})\nimport machines\n"
            "machines.MACHINES['site-res'].update(agent=True, root='~/agent hint')\n")
PORT = fixture.free_port(32000, 32700)
CODE = os.path.join(T, "agent.py")  # the agent.py the hub serves (a copy: the update test changes it)
shutil.copy(os.path.join(HERE, "agent.py"), CODE)
ENV = dict(os.environ, HOME=HOME, PYTHONPATH=T, TUNNEL_LOCK=os.path.join(T, "lock"), TUNNEL_BIND=f"127.0.0.1:{PORT}",
           TASKQ_AGENT_URL=f"http://127.0.0.1:{PORT}", TASKQ_SSH=FAKE, TASKQ_AGENT_HOME=HOME, TASKQ_AGENT_CODE=CODE, TASKQ_AGENT_GONE="1.5",
           TASKQ_AGENT_ALIVE="1", TASKQ_AGENT_WAIT="5", TASKQ_AGENT_CLAIM="4", TASKQ_AGENT_STALE="8", TUNNEL_IDLE="3")


def pid_of(path):
    try:
        return int(open(path).read().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def cleanup():  # stop the agent and the server this test started (only these pids)
    for p in (LOCK, OLD_LOCK, os.path.join(SRV, "serve.pid")):
        pid = pid_of(p)
        if pid:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass


atexit.register(cleanup)


ok = fixture.ok


def x(*args, inp=None, timeout=60, binary=False):
    return subprocess.run([XSSH, *args], input=inp, capture_output=True, text=not binary, env=ENV, timeout=timeout)


def box(*args):
    return subprocess.run([sys.executable, os.path.join(HERE, "agent_box.py"), *args], capture_output=True, text=True, env=ENV, timeout=120)


def bx(expr):
    """agent_box.<expr> in a child process with the test's environment → its value through JSON."""
    code = f"import json, sys; sys.path.insert(0, {HERE!r}); import agent_box as B; print(json.dumps({expr}))"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=ENV, timeout=180)
    try:
        return json.loads(r.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return ["error", r.stdout + r.stderr]


def wait_info(cond, timeout=15):
    """The hub's info.json for site-res once cond(info) holds, None if it does not within timeout."""
    end = time.time() + timeout
    while time.time() < end:
        try:
            i = json.load(open(os.path.join(MB, "info.json")))
            if cond(i):
                return i
        except (OSError, ValueError):
            pass
        time.sleep(0.3)
    return None


def remote_procs(word):
    out = subprocess.run(["ps", "-eo", "pid,args"], capture_output=True, text=True).stdout
    return [ln for ln in out.splitlines() if ln.split(None, 1)[-1].strip() == f"sleep {word}"]


def signed(method, path, body=b"", key=None, ts=None, nonce=None, headers=None):
    key = key or open(os.path.join(MB, "key")).read().strip()
    ts = str(int(time.time())) if ts is None else ts
    nonce = nonce or os.urandom(16).hex()
    full = "/agent/site-res" + path
    h = {"User-Agent": A.UA, "X-Agent-Ts": ts, "X-Agent-Nonce": nonce,
         "X-Agent-Sig": A.sign(key, "req", "site-res", ts, nonce, method, full, A.sha256(body)), **(headers or {})}
    req = urllib.request.Request(f"http://127.0.0.1:{PORT}{full}", data=body if method == "POST" else None, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, nonce
    except urllib.error.HTTPError as e:
        return e.code, nonce


def clock_tests():
    """The clock (in process, its own HOME): crontab times, @reboot once per boot, catch-up after a gap, the clock and cron
    subcommands."""
    h = os.path.join(T, "clock_home")
    os.makedirs(h)
    old_home, old_boot = os.environ.get("TASKQ_AGENT_HOME"), A.BOOT_ID
    os.environ["TASKQ_AGENT_HOME"] = h
    bid = os.path.join(T, "boot_id")
    A.BOOT_ID = bid
    try:
        def at(s):  # local time "YYYY-mm-dd HH:MM" → seconds
            return time.mktime(time.strptime(s, "%Y-%m-%d %H:%M"))
        due = [A.cron_due(w, at(t)) for w, t in (("5,35 * * * *", "2026-11-22 10:35"), ("5,35 * * * *", "2026-11-22 10:36"),
                                                 ("30 8-20/2 * * *", "2026-11-22 10:30"), ("30 8-20/2 * * *", "2026-11-22 09:30"),
                                                 ("30 8-20/2 * * *", "2026-11-22 22:30"), ("*/15 * * * 0", "2026-11-22 10:45"),
                                                 ("*/15 * * * 7", "2026-11-22 10:45"), ("0 0 1 * 1", "2026-11-23 00:00"),
                                                 ("0 0 1 * 1", "2026-11-24 00:00"), ("0 0 1 * *", "2026-11-23 00:00"))]
        ok("cron_due: lists, ranges with steps, day of week 0 and 7 = Sunday (11/22 is one), day of month OR day of week when both are set",
           due == [True, False, True, False, False, True, True, True, False, False], due)
        bad = []
        for w in ("5 * * *", "60 * * * *", "* 24 * * *", "*/0 * * * *", "x * * * *", "5-3 * * * *"):
            try:
                A.cron_due(w, 0)
                bad.append(w)
            except ValueError:
                pass
        ok("cron_due: wrong field count, out of range, zero step, junk → ValueError", not bad, bad)

        def put_boot(b):
            with open(bid, "w") as f:
                f.write(b + "\n")
        put_boot("boot-1")
        A.set_clock("m", [["@reboot", "echo boot"], ["5,35 * * * *", "echo health"], ["30 8-20/2 * * *", "echo registry"]])
        got = []

        def tick(t):
            got.clear()
            return A.clock_tick("m", at(t), start=lambda m, w, c: got.append(c))
        tick("2026-11-22 10:04")
        ok("clock: the very first start (no record of an earlier boot) runs no @reboot entry", got == [], got)
        tick("2026-11-22 10:05")
        ok("clock: a crontab entry runs in its minute", got == ["echo health"], got)
        tick("2026-11-22 10:05")
        ok("clock: the same minute twice (restart, execv) runs it once", got == [], got)
        tick("2026-11-22 10:31")
        ok("clock: after a gap, entries due in the last CATCHUP run once each", got == ["echo registry"], got)
        tick("2026-11-22 10:40")
        ok("clock: and one due just inside the window too", got == ["echo health"], got)
        tick("2026-11-22 13:31")
        ok("clock: entries due before the window are not made up", got == [], got)
        put_boot("boot-2")
        tick("2026-11-22 13:32")
        ok("clock: a new boot id runs the @reboot entries once", got == ["echo boot"], got)
        tick("2026-11-22 13:33")
        ok("clock: and not again in that boot", got == [], got)
        got.clear()
        A.clock_tick("m", at("2026-11-22 13:34"), start=lambda m, w, c: got.append(c), boot="daemon-1")
        A.clock_tick("m", at("2026-11-22 13:35"), start=lambda m, w, c: got.append(c), boot="daemon-1")
        ok("clock: a boot given by the caller (taskq hub run: the kernel's boot id and pid 1's start) runs @reboot once when it changes",
           got == ["echo boot", "echo health"], got)

        A.clock_start("m", "* * * * *", "echo started-$((1+1)) > clock_out")
        out, end = "", time.time() + 30
        while not out.endswith("\n") and time.time() < end:
            time.sleep(0.1)
            out = open(os.path.join(h, "clock_out")).read() if os.path.exists(os.path.join(h, "clock_out")) else ""
        ok("clock_start: runs the command in bash from HOME and logs it", out == "started-2\n" and "echo started" in
           open(A.path("clock_log", "m")).read(), out)

        env = dict(os.environ, TASKQ_AGENT_HOME=h)
        r = subprocess.run([sys.executable, CODE, "clock", "m"], input='[["5 * * *", "x"]]', capture_output=True, text=True, env=env)
        ok("agent.py clock: a bad crontab time → exit 2 and the clock is kept", r.returncode == 2 and json.load(
            open(A.path("clock", "m")))[0] == ["@reboot", "echo boot"], r.stderr)
        r = subprocess.run([sys.executable, CODE, "clock", "m"], input='[["@reboot", "a"], ["*/5 * * * *", "b"]]', capture_output=True,
                           text=True, env=env)
        ok("agent.py clock: stores the entries", r.returncode == 0 and json.load(open(A.path("clock", "m"))) == [["@reboot", "a"], ["*/5 * * * *", "b"]],
           r.stderr)

        fb = os.path.join(T, "clock_bin")
        os.makedirs(fb)
        with open(os.path.join(fb, "crontab"), "w") as f:
            f.write(f'#!/bin/bash\nf={h}/crontab.txt\nif [[ $1 == -l ]]; then [[ -f $f ]] && cat "$f"; else cat > "$f"; fi\n')
        os.chmod(os.path.join(fb, "crontab"), 0o755)
        with open(os.path.join(h, "crontab.txt"), "w") as f:
            f.write("0 3 * * * backup\n@reboot py old ensure m > /dev/null 2>&1 # taskq-agent m\n*/10 * * * * py old ensure m > /dev/null 2>&1 # taskq-agent m\n")
        inst = os.path.join(h, ".taskq", "agent", "agent.py")
        r = subprocess.run([sys.executable, CODE, "cron", "m", "/usr/bin/python3"], capture_output=True, text=True,
                           env=dict(env, PATH=fb + os.pathsep + os.environ["PATH"]))
        ok("agent.py cron: one line every minute replaces the earlier ones with the mark, other lines stay",
           open(os.path.join(h, "crontab.txt")).read().splitlines() == [
               "0 3 * * * backup", f"* * * * * /usr/bin/python3 {inst} ensure m > /dev/null 2>&1 # taskq-agent m"], r.stdout + r.stderr)
        before = open(os.path.join(h, "crontab.txt")).read()
        for why, rc_ok in (("crontab: cannot open spool", False), ("no crontab for me", True)):
            with open(os.path.join(fb, "crontab"), "w") as f:
                f.write(f'#!/bin/bash\nf={h}/crontab.txt\nif [[ $1 == -l ]]; then echo "{why}" >&2; exit 1; else cat > "$f"; fi\n')
            with open(os.path.join(h, "crontab.txt"), "w") as f:
                f.write(before)
            r = subprocess.run([sys.executable, CODE, "cron", "m", "/usr/bin/python3"], capture_output=True, text=True,
                               env=dict(env, PATH=fb + os.pathsep + os.environ["PATH"]))
            after = open(os.path.join(h, "crontab.txt")).read()
            if rc_ok:
                ok("agent.py cron: no crontab yet -> just the agent line", r.returncode == 0 and after.splitlines() == [
                    f"* * * * * /usr/bin/python3 {inst} ensure m > /dev/null 2>&1 # taskq-agent m"], r.stderr)
            else:
                ok("agent.py cron: crontab -l failing otherwise -> exit 1, the crontab is left as it was",
                   r.returncode == 1 and after == before and "left unchanged" in r.stderr, r.stderr)
        p = subprocess.run([sys.executable, CODE, "path"], capture_output=True, text=True, env=env)
        r = subprocess.run([sys.executable, CODE, "cron", "m", "/usr/bin/python3"], capture_output=True, text=True,
                           env=dict(env, PATH=fb + os.pathsep + os.environ["PATH"]))
        ok("agent.py path: the installed agent, outside the taskq clone; cron without <agent.py> points at it",
           p.stdout == inst + "\n" and r.returncode == 0 and open(os.path.join(h, "crontab.txt")).read().splitlines() == [
               f"* * * * * /usr/bin/python3 {inst} ensure m > /dev/null 2>&1 # taskq-agent m"], (p.stdout, r.stderr))
        # A partially upgraded machine: old files still used individually, even after other files moved.
        for key, old, path in [("clock", ".config/taskq", "config/agent-m.clock.json"),
                              ("tick", ".local/state/taskq", "state/agent-m.clock"),
                              ("clock_log", ".local/state/taskq", "logs/agent-m.clock.log")]:
            current = os.path.join(h, ".taskq", path)
            previous = os.path.join(h, old, os.path.basename(path))
            os.makedirs(os.path.dirname(previous), exist_ok=True)
            os.replace(current, previous)
            ok(f"clock: existing {path} kept at the old location", A.path(key, "m") == previous)
        A.set_clock("m", [["* * * * *", "echo tick"]])
        tick("2026-11-22 13:35")
        ok("clock: an old state keeps its last minute, other machines start in the new layout",
           not got and A.path("clock", "other") == os.path.join(h, ".taskq/config/agent-other.clock.json"))
        old_lock = os.path.join(h, ".local/state/taskq/agent-m.lock")
        new_lock = os.path.join(h, ".taskq/state/agent-m.lock")
        open(old_lock, "a").close()
        held = A.hold_lock("m")
        try:
            open(new_lock, "a").close()
            ok("a new empty lock does not mask an older running agent",
               A.running_pid("m") == os.getpid() and A.hold_lock("m") is None and A.ensure("m") == 0)
        finally:
            for fd in held:
                os.close(fd)
        held = A.hold_lock("m")
        ok("both names are locked to prevent a second launch", A.lock_pid(old_lock) == A.lock_pid(new_lock) == os.getpid())
        for fd in held:
            os.close(fd)
        os.unlink(new_lock)
        os.symlink(old_lock, new_lock)
        held = A.hold_lock("m")
        ok("a link to the original lock is locked only once", held and len(held) == 1 and A.running_pid("m") == os.getpid())
        for fd in held:
            os.close(fd)
    finally:
        A.BOOT_ID = old_boot
        if old_home is None:
            os.environ.pop("TASKQ_AGENT_HOME", None)
        else:
            os.environ["TASKQ_AGENT_HOME"] = old_home


def main():
    import tunnel
    import proto
    ok("agent.py's copy of tunnel.py's User-Agent is the same (tunnel.py runs alone on the other side, it cannot import agent.py)",
       A.UA == tunnel.UA["User-Agent"], (A.UA, tunnel.UA))
    clock_tests()
    # before install: no agent, so site-res (agent=True) has no mailbox -> 255 at once, without falling back to ssh
    r = box("status")
    ok("status before install lists the enabled machine as not installed", "not installed" in r.stdout and not os.path.exists(SRV), r.stdout + r.stderr)
    ok("reading hints cannot start a server or create a mailbox", bx("B.change_hints()") == {} and not os.path.exists(SRV))
    claims = os.path.join(HOME, "agent hint", proto.ROOT["queue"], proto.QUEUE["claims"])
    os.makedirs(claims)

    r = box("install", "site-res", "--no-cron")
    ok("install starts the agent and sees it call", r.returncode == 0 and "calling the hub" in r.stdout, r.stdout + r.stderr)
    ok("install puts code, private config, locks and logs under .taskq",
       all(os.path.isfile(p) for p in (INST, CONF, LOCK, LOG)) and os.stat(CONF).st_mode & 0o077 == 0 and LOG in r.stdout)
    os.unlink(os.path.join(HOME, "used_ssh"))  # install itself uses ssh (the bootstrap); nothing after it may

    r = x("-o", "BatchMode=yes", HOST, "echo should-not-run")
    ok("SSH options on an agent destination fail without running the command",
       r.returncode == 255 and not r.stdout and "SSH options" in r.stderr, repr(r))
    r = x(HOST, "echo out; echo err >&2; exit 7")
    ok("command runs through the agent: stdout, stderr, exit code", (r.stdout, r.stderr, r.returncode) == ("out\n", "err\n", 7), repr(r))
    ok("the real ssh is not used for an agent machine", not os.path.exists(os.path.join(HOME, "used_ssh")))
    first = A.claim_hint(claims)
    ok("the signed heartbeat watches the machine table's executor path",
       wait_info(lambda i: (i.get("change") or [None])[-1] == first, 6) and bx("B.change_hints()") == {"site-res": first})
    os.mkdir(os.path.join(claims, "new-task"))
    second = A.claim_hint(claims)
    ok("creating a claim updates the hint without a new command",
       second != first and wait_info(lambda i: (i.get("change") or [None])[-1] == second, 6)
       and bx("B.change_hints()") == {"site-res": second})

    r = x(HOST, "pwd; echo $USER; echo $BASH_ENV")
    lines = r.stdout.splitlines()
    ok("command runs in the home dir, with USER, without BASH_ENV leaking", lines[:1] == [HOME] and lines[1:2] != [""] and lines[2:] == [""], r.stdout)

    big = os.urandom(20 << 20)
    r = x(HOST, "sha256sum | cut -c1-64", inp=big, binary=True)
    ok("20 MiB stdin arrives intact", r.stdout.decode().strip() == hashlib.sha256(big).hexdigest(), r.stderr)
    f = os.path.join(T, "big")
    open(f, "wb").write(big)
    r = x(HOST, f"cat {f}", binary=True)
    ok("20 MiB stdout arrives intact", r.stdout == big and r.returncode == 0)

    r = x("-n", HOST, "cat; echo done", inp="ignored")
    ok("-n: no stdin", r.stdout == "done\n", repr(r.stdout))

    src, dst = os.path.join(T, "src"), os.path.join(T, "dst")
    os.makedirs(os.path.join(src, "a"))
    open(os.path.join(src, "a", "f1"), "wb").write(os.urandom(3 << 20))
    open(os.path.join(src, "f2"), "w").write("x\n")
    # Both endpoints are local fixtures; the agent starts with a clean login PATH.
    rsync = shutil.which("rsync") or "rsync"
    r = subprocess.run([rsync, "--rsync-path=" + shlex.quote(rsync), "-a", "-e", XSSH, src + "/", f"{HOST}:{dst}/"], capture_output=True, text=True, env=ENV, timeout=60)
    same = r.returncode == 0 and subprocess.run(["diff", "-r", src, dst]).returncode == 0
    ok("rsync -e xssh works through the agent (both directions at once)", same, r.stderr)

    ok("only -O check answers for the agent", x("-O", "check", HOST).returncode == 0 and x("-O", "exit", HOST).returncode == 255)

    # signatures: wrong key, replayed nonce, old timestamp are refused; a good one passes
    st, n = signed("POST", "/alive", b"[]")
    ok("signed request accepted", st == 200, st)
    ok("replayed nonce refused", signed("POST", "/alive", b"[]", nonce=n)[0] == 403)
    ok("wrong key refused", signed("POST", "/alive", b"[]", key="0" * 64)[0] == 403)
    ok("old timestamp refused", signed("POST", "/alive", b"[]", ts=str(int(time.time()) - 1000))[0] == 403)

    # a command with a bad hub signature is not run
    key = open(os.path.join(MB, "key")).read().strip()
    cid = os.urandom(12).hex()
    mark = os.path.join(T, "forged")
    for ext in (".alive", ".in", ".eof"):
        open(os.path.join(MB, "run", cid + ext), "w").close()
    spec = dict(id=cid, cmd=f"touch {mark}", ts=str(int(time.time())), sig=A.sign("0" * 64, "cmd", "site-res", cid, "0", "x"))
    json.dump(spec, open(os.path.join(MB, "inbox", cid + ".json"), "w"))
    end = time.time() + 10
    while os.path.exists(os.path.join(MB, "inbox", cid + ".json")) and time.time() < end:
        time.sleep(0.1)
    time.sleep(0.5)
    ok("a command without the hub's signature is refused", not os.path.exists(mark))
    del key

    # the caller killed (SIGKILL, no chance to cancel): the command is stopped once its .alive goes stale
    p = subprocess.Popen([XSSH, HOST, "sleep 3171"], env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    end = time.time() + 10
    while not remote_procs(3171) and time.time() < end:
        time.sleep(0.1)
    ok("long command running remotely", bool(remote_procs(3171)))
    p.kill()
    p.wait()
    end = time.time() + 20
    while remote_procs(3171) and time.time() < end:
        time.sleep(0.5)
    ok("killed caller -> remote command stopped", not remote_procs(3171))

    # subprocess timeout on the caller side (SIGTERM path through a shell's timeout)
    r = subprocess.run(["timeout", "2", XSSH, HOST, "sleep 3172"], env=ENV, capture_output=True)
    end = time.time() + 20
    while remote_procs(3172) and time.time() < end:
        time.sleep(0.5)
    ok("timed-out caller -> remote command stopped", r.returncode in (124, 255) and not remote_procs(3172), r.returncode)

    # info.json keeps the last few processes that called: two agents of one machine taking turns are seen by the file server
    pid0 = pid_of(LOCK)
    i = wait_info(lambda i: i.get("pairs"))
    ok("info.json keeps the process that called (pid, host, time); one process: no turns",
       i and [p[0] for p in i["pairs"]] == [pid0] and i["pairs"][0][1] and bx("B.observations()['site-res']['turns']") is None, (i, bx("B.observations()['site-res']['turns']")))
    host = i["pairs"][0][1] if i else ""

    def as_agent(pid, h):
        return signed("POST", "/alive", b"[]", headers={"X-Agent-Info": json.dumps(dict(pid=pid, host=h))})[0]

    os.kill(pid0, signal.SIGSTOP)
    time.sleep(0.5)
    st = as_agent(1, "other")
    i = wait_info(lambda i: i["pairs"][-1][:2] == [1, "other"], 3) or wait_info(bool, 1)
    ok("another process calls: kept after the first; a new process is no turns yet", st == 200 and [p[0] for p in i["pairs"]][:2] == [pid0, 1]
       and bx("B.observations()['site-res']['turns']") is None, (st, i))
    as_agent(pid0, host)
    tn = bx("B.observations()['site-res']['turns']")
    ok("the first one calls again: the two take turns, named for the pass", tn and set(tn.split(", ")) == {f"{host} pid {pid0}", "other pid 1"},
       (bx("B.observations()['site-res']['turns']"), wait_info(bool, 1)))
    os.kill(pid0, signal.SIGCONT)

    # self-update: the hub's agent.py changes -> the agent fetches, checks and restarts on it
    open(CODE, "ab").write(b"\n# test_agent update marker\n")
    want = hashlib.sha256(open(CODE, "rb").read()).hexdigest()
    end = time.time() + 30
    info = {}
    while time.time() < end:
        try:
            info = json.load(open(os.path.join(MB, "info.json")))
        except (OSError, ValueError):
            pass
        if info.get("sha") == want:
            break
        time.sleep(0.5)
    ok("agent updates itself to the hub's agent.py, written where it is installed",
       info.get("sha") == want and A.sha256(open(INST, "rb").read()) == want, info)
    ok("updated agent kept its lock (same pid after exec)", pid_of(LOCK) == pid0)
    r = x(HOST, "echo after-update")
    ok("commands still run after the update", r.stdout == "after-update\n", repr(r))

    r = box("status", "--json")
    rows = json.loads(r.stdout or "[]")
    ok("status --json: up, enabled, installed", rows and rows[0]["up"] and rows[0]["enabled"] and rows[0]["installed"], r.stdout)

    # agent stopped: once its heartbeat is stale, xssh fails at once with 255 (like ssh that cannot connect)
    subprocess.run([sys.executable, INST, "stop", "site-res"], env=ENV, timeout=30)
    os.utime(os.path.join(MB, "seen"), (time.time() - 100, time.time() - 100))
    t0 = time.time()
    r = x(HOST, "echo should-not-run", timeout=120)
    ok("agent down -> 255 quickly", r.returncode == 255 and "not seen" in r.stderr and time.time() - t0 < 30,
       (r.returncode, r.stderr, time.time() - t0))
    ok("-O check fails while the agent is down", x("-O", "check", HOST).returncode == 255)
    r = box("start", "site-res")
    t0 = time.time()
    r = x(HOST, "echo back")
    ok("start brings it back", r.stdout == "back\n", repr(r))

    # Move only the fixture's files to simulate a previous installation.
    subprocess.run([sys.executable, INST, "stop", "site-res"], env=ENV, timeout=30, check=True)
    old_log = os.path.join(HOME, ".local/state/taskq/agent-site-res.log")
    old_conf = os.path.join(HOME, ".config/taskq/agent-site-res.json")
    old_code = os.path.join(HOME, ".local/share/taskq-agent/agent.py")
    for p, previous in [(INST, old_code), (LOCK, OLD_LOCK), (CONF, old_conf), (LOG, old_log)]:
        os.makedirs(os.path.dirname(previous), exist_ok=True)
        os.replace(p, previous)
    r = box("start", "site-res")
    old = x(HOST, "echo old")
    ok("start finds the old code, config and lock", r.returncode == 0 and old.stdout == "old\n", (r, old))
    r = box("install", "site-res", "--no-cron")
    ok("reinstall keeps each existing file in place", r.returncode == 0 and old_log in r.stdout and not any(
        os.path.exists(p) for p in (INST, LOCK, CONF, LOG)) and os.stat(old_conf).st_mode & 0o077 == 0, repr(r))

    r = subprocess.run([sys.executable, os.path.join(HERE, "agent_box.py"), "install", "site-res"], capture_output=True,
                       text=True, env=dict(ENV, TASKQ_MACHINE="not-configured"), timeout=60)
    ok("install outside a configured machine explains where to run it", r.returncode == 2 and "run on the hub" in r.stderr, repr(r))

    # start and install over the real ssh for an ssh_master machine: refused while its persistent connection is down
    calls, down = os.path.join(T, "ssh_calls"), os.path.join(T, "ssh_master_down")
    with open(down, "w") as f:
        f.write(f'#!/bin/bash\necho "$*" >> {calls}\n[[ $1 != -O ]]\n')
    os.chmod(down, 0o755)
    r = [subprocess.run([sys.executable, os.path.join(HERE, "agent_box.py"), *a, "site-slurm"], capture_output=True, text=True,
                        env=dict(ENV, TASKQ_SSH=down), timeout=60) for a in (["start"], ["install", "--no-cron"])]
    seen = open(calls).read().splitlines() if os.path.exists(calls) else []
    ok("start and install with the ssh_master connection down: refused, no ssh opened (only -O check), no mailbox made",
       all(x.returncode == 2 and "persistent ssh connection" in x.stderr for x in r) and seen == ["-O check fake-slurm-login"] * 2
       and not os.path.exists(os.path.join(SRV, "agent", "site-slurm")), ([(x.returncode, x.stderr) for x in r], seen))

    # machines without agent=True still go through the real ssh
    r = x("fake-slurm-login", "echo via-ssh")
    ok("a machine without agent=True uses the real ssh", r.stdout == "via-ssh\n" and os.path.exists(os.path.join(HOME, "used_ssh")), repr(r))
    rec, rcalls = os.path.join(T, "ssh_rec"), os.path.join(T, "ssh_rec_calls")
    with open(rec, "w") as f:
        f.write(f'#!/bin/bash\necho "$*" >> {rcalls}\n')
    os.chmod(rec, 0o755)
    for a in (["site-slurm", "true"], ["--machine", "site-slurm", "true"]):
        subprocess.run([XSSH, "-o", "BatchMode=yes", *a], env=dict(ENV, TASKQ_SSH=rec), timeout=60)
    r = x("site-res", "echo by-name")
    seen = open(rcalls).read().splitlines() if os.path.exists(rcalls) else []
    ok("machines by name: one with agent=True through its agent, another to the real ssh at its ssh entry (options kept)",
       r.stdout == "by-name\n" and len(seen) == 2 and all("ProxyCommand=false" in line
        and line.endswith("-o BatchMode=yes fake-slurm-login true") for line in seen), (repr(r), seen))

    # common.argv_on: a machine without ssh but with agent=True goes through its agent with --machine, except from itself
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import relay_remote as RM
    RM.M.MACHINES["boxy"] = dict(RM.M.MACHINES["site-res"], hostname=r"(?!)", ssh=None, agent=True)
    was = os.environ.get("TASKQ_MACHINE")
    os.environ["TASKQ_MACHINE"] = "site-res"
    away = RM.C.argv_on("boxy", "true")
    os.environ["TASKQ_MACHINE"] = "boxy"
    here = RM.C.argv_on("boxy", "true")
    os.environ.pop("TASKQ_MACHINE") if was is None else os.environ.update(TASKQ_MACHINE=was)
    del RM.M.MACHINES["boxy"]
    ok("argv_on: ssh=None with agent=True -> xssh --machine from elsewhere, runs here on itself",
       away[:3] == [RM.C.XSSH, "--machine", "boxy"] and here[0] == "env" and here[-1] == "cd ~ && true", (away, here))

    # store operations run from the hub machine's bundle (TASKQ_ROOT set) use the same file server dir as the hub's commands
    probe = "import sys; sys.path.insert(0, sys.argv[1]); import tunnel; print(tunnel.srv_dir(), tunnel.lock_path())"
    env = {k: v for k, v in ENV.items() if k not in ("TUNNEL_LOCK", "TASKQ_ROOT", "TASKQ_STATE")}
    for extra, st in [({}, os.path.join(HOME, ".taskq/state")), ({"TASKQ_STATE": os.path.join(T, "acct_state")}, os.path.join(T, "acct_state"))]:
        dirs = [subprocess.run([sys.executable, "-c", probe, os.path.join(CORE, "sync")], capture_output=True, text=True,
                               env=dict(env, **extra, **root)) for root in ({}, {"TASKQ_ROOT": os.path.join(T, "someroot")})]
        ok("file server and transfer locks use account state independently of TASKQ_ROOT",
           all(r.returncode == 0 and r.stdout.strip() == f"{st}/tunnel_srv {st}/tunnel_push.lock" for r in dirs),
           [r.stdout + r.stderr for r in dirs])

    # the server's prune runs while a caller writes its command (write_atomic: a temp file, then a rename)
    pd = os.path.join(T, "prune_dir")
    ib = os.path.join(pd, "agent", "m1", "inbox")
    os.makedirs(ib)
    new, old = "a" * 24, "b" * 24
    for f in (f"{new}.json.1.2.tmp", f"{old}.json.3.4.tmp", f"{old}.json"):
        open(os.path.join(ib, f), "w").close()
    for f in (f"{old}.json.3.4.tmp", f"{old}.json"):
        os.utime(os.path.join(ib, f), (time.time() - 1000, time.time() - 1000))
    left = bx(f"(B.Box({pd!r}).prune(), sorted(__import__('os').listdir({ib!r})))[1]")
    ok("prune: an inbox command still being written (only its fresh temp file) stays, an unclaimed old one goes",
       left == [f"{new}.json.1.2.tmp"], left)



if __name__ == "__main__":
    main()
    fixture.finish()

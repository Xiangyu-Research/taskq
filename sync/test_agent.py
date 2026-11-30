#!/usr/bin/env python3
"""Tests for the resident agent (sync/agent.py) and its hub side (sync/agent_box.py, xssh): the file server on 127.0.0.1, an agent
installed under a temp HOME through a fake ssh, commands through xssh. Run on the hub."""
import atexit
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import agent as A  # noqa: E402

T = tempfile.mkdtemp(prefix="test_agent_")
os.chmod(T, 0o700)
HOME = os.path.join(T, "home")
os.makedirs(HOME)
SRV = os.path.join(T, "tunnel_srv")
MB = os.path.join(SRV, "agent", "site-pueue")
XSSH = os.path.join(HERE, "xssh")
HOST = "fake-pueue-host"
FAKE = os.path.join(T, "fake_ssh")
with open(FAKE, "w") as f:  # drop ssh options, then the host; run the rest in HOME (marks that the real ssh was used)
    f.write('#!/bin/bash\nwhile [[ $1 == -* ]]; do [[ $1 == -o ]] && shift; shift; done\nshift\ntouch "$HOME/used_ssh"\n'
            'cd "$HOME" && exec bash -c "$*"\n')
os.chmod(FAKE, 0o755)
with open(os.path.join(T, "sitecustomize.py"), "w") as f:  # site-pueue goes through its agent in child processes
    f.write(f"import sys\nsys.path.insert(0, {fixture.CONFIG!r})\nimport machines\nmachines.MACHINES['site-pueue']['agent'] = True\n")
PORT = fixture.free_port(32000, 32700)
CODE = os.path.join(T, "agent.py")  # the agent.py the hub serves (a copy: the update test changes it)
shutil.copy(os.path.join(HERE, "agent.py"), CODE)
ENV = dict(os.environ, HOME=HOME, PYTHONPATH=T, TUNNEL_LOCK=os.path.join(T, "lock"), TUNNEL_BIND=f"127.0.0.1:{PORT}",
           TASKQ_AGENT_URL=f"http://127.0.0.1:{PORT}", TASKQ_REAL_SSH=FAKE, TASKQ_AGENT_HOME=HOME, TASKQ_AGENT_CODE=CODE, TASKQ_AGENT_GONE="3",
           TASKQ_AGENT_ALIVE="1", TASKQ_AGENT_WAIT="5", TASKQ_AGENT_CLAIM="4", TASKQ_AGENT_STALE="8", TUNNEL_IDLE="3")
FAILS = []


def pid_of(path):
    try:
        return int(open(path).read().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def cleanup():  # stop the agent and the server this test started (only these pids), remove the temp dir
    for p in (os.path.join(HOME, ".local/state/taskq/agent-site-pueue.lock"), os.path.join(SRV, "serve.pid")):
        pid = pid_of(p)
        if pid:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
    shutil.rmtree(T, ignore_errors=True)


atexit.register(cleanup)


def ok(name, cond, detail=""):
    print(("PASS:" if cond else "FAIL:") + name + ("" if cond else f" {detail}"))
    if not cond:
        FAILS.append(name)


def x(*args, inp=None, timeout=60, binary=False):
    return subprocess.run([XSSH, "-o", "BatchMode=yes", *args], input=inp, capture_output=True, text=not binary, env=ENV, timeout=timeout)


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
    """The hub's info.json for site-pueue once cond(info) holds, None if it does not within timeout."""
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


def signed(method, path, body=b"", key=None, ts=None, nonce=None):
    key = key or open(os.path.join(MB, "key")).read().strip()
    ts = str(int(time.time())) if ts is None else ts
    nonce = nonce or os.urandom(16).hex()
    full = "/agent/site-pueue" + path
    h = {"User-Agent": A.UA, "X-Agent-Ts": ts, "X-Agent-Nonce": nonce,
         "X-Agent-Sig": A.sign(key, "req", "site-pueue", ts, nonce, method, full, A.sha256(body))}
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
        ok("clock: a boot given by the caller (taskq hub run: its pueue daemon's start) runs @reboot once when it changes",
           got == ["echo boot", "echo health"], got)

        A.clock_start("m", "* * * * *", "echo started-$((1+1)) > clock_out")
        out, end = "", time.time() + 30
        while not out.endswith("\n") and time.time() < end:
            time.sleep(0.1)
            out = open(os.path.join(h, "clock_out")).read() if os.path.exists(os.path.join(h, "clock_out")) else ""
        ok("clock_start: runs the command in bash from HOME and logs it", out == "started-2\n" and "echo started" in
           open(A.clock_log_path("m")).read(), out)

        env = dict(os.environ, TASKQ_AGENT_HOME=h)
        r = subprocess.run([sys.executable, CODE, "clock", "m"], input='[["5 * * *", "x"]]', capture_output=True, text=True, env=env)
        ok("agent.py clock: a bad crontab time → exit 2 and the clock is kept", r.returncode == 2 and json.load(
            open(A.clock_path("m")))[0] == ["@reboot", "echo boot"], r.stderr)
        r = subprocess.run([sys.executable, CODE, "clock", "m"], input='[["@reboot", "a"], ["*/5 * * * *", "b"]]', capture_output=True,
                           text=True, env=env)
        ok("agent.py clock: stores the entries", r.returncode == 0 and json.load(open(A.clock_path("m"))) == [["@reboot", "a"], ["*/5 * * * *", "b"]],
           r.stderr)

        fb = os.path.join(T, "clock_bin")
        os.makedirs(fb)
        with open(os.path.join(fb, "crontab"), "w") as f:
            f.write(f'#!/bin/bash\nf={h}/crontab.txt\nif [[ $1 == -l ]]; then [[ -f $f ]] && cat "$f"; else cat > "$f"; fi\n')
        os.chmod(os.path.join(fb, "crontab"), 0o755)
        with open(os.path.join(h, "crontab.txt"), "w") as f:
            f.write("0 3 * * * backup\n@reboot py old ensure m > /dev/null 2>&1 # taskq-agent m\n*/10 * * * * py old ensure m > /dev/null 2>&1 # taskq-agent m\n")
        r = subprocess.run([sys.executable, CODE, "cron", "m", "/usr/bin/python3", "/x/agent.py"], capture_output=True, text=True,
                           env=dict(env, PATH=fb + os.pathsep + os.environ["PATH"]))
        ok("agent.py cron: one line every minute replaces the earlier ones with the mark, other lines stay",
           open(os.path.join(h, "crontab.txt")).read().splitlines() == [
               "0 3 * * * backup", "* * * * * /usr/bin/python3 /x/agent.py ensure m > /dev/null 2>&1 # taskq-agent m"], r.stdout + r.stderr)
    finally:
        A.BOOT_ID = old_boot
        if old_home is None:
            os.environ.pop("TASKQ_AGENT_HOME", None)
        else:
            os.environ["TASKQ_AGENT_HOME"] = old_home


def watch_tests():
    """The watch (in process, its own HOME; intervals below WATCH_MIN written straight into the file): runs every N s, the sha
    of exit code and stdout changes only with them, one entry never overlaps itself, timeout, removal; agent.py watch; a
    change posts /alive at once."""
    h = os.path.join(T, "watch_home")
    os.makedirs(h)
    old_home, old_alive = os.environ.get("TASKQ_AGENT_HOME"), A.ALIVE_EVERY
    os.environ["TASKQ_AGENT_HOME"] = h
    changes, done = [], []
    w = A.Watch("m", lambda: changes.append(time.time()))
    ag = None

    def put(entries):
        A.write_json(A.watch_path("m"), entries)

    def drive(sec, wt=w):
        end = time.time() + sec
        while time.time() < end:
            wt.step(time.time())
            time.sleep(0.05)

    def words(f):
        p = os.path.join(h, f)
        return open(p).read().split() if os.path.exists(p) else []

    def write(f, text):
        with open(os.path.join(h, f), "w") as fh:
            fh.write(text)
    try:
        put([["n", 0.5, "echo x >> runs"]])
        drive(2.2)
        n = len(words("runs"))
        ok("watch: an entry runs every `every` seconds (every 0.5 for 2.2 s: about 5 runs)", 3 <= n <= 6, n)

        write("val", "a")
        put([["s", 0.3, "cat val"]])
        drive(1.5)
        r = w.report().get("s")
        ok("watch: reports sha256 of exit code and stdout with the end of the last run; an entry removed from the file drops its state",
           r and r[0] == A.sha256(b"0\na") and time.time() - r[1] < 1 and "n" not in w.report(), w.report())
        ok("watch: the same output again and again is one change", len(changes) == 2, changes)
        write("val", "b")
        drive(1)
        ok("watch: a changed output changes the sha, one change", w.report()["s"][0] == A.sha256(b"0\nb") and len(changes) == 3, (w.report(), changes))
        put([["s", 0.3, "cat val; exit 3"]])
        drive(1)
        ok("watch: an entry whose command changed runs at once; the exit code is in the sha",
           w.report()["s"][0] == A.sha256(b"3\nb") and len(changes) == 4, (w.report(), changes))

        write(".bashrc", "export WATCH_RC=1\n")
        put([["e", 0.3, "echo \"$PATH ${WATCH_RC:-none}\" > env"]])
        drive(1)
        ok("watch: commands run with the agent's clean environment, ~/.bashrc not read", words("env") == [A.BASE_PATH, "none"], words("env"))
        os.remove(os.path.join(h, ".bashrc"))

        put([["o", 0.5, "echo start >> olog; sleep 0.8; echo end >> olog"]])
        drive(3)
        put([])
        drive(0.3)
        lg = words("olog")
        ok("watch: one entry never runs twice at once (it runs longer than every: the next run starts after it ended)",
           lg.count("start") >= 2 and not any(a == b == "start" for a, b in zip(lg, lg[1:])), lg)

        put([["t", 0.5, "echo partial; sleep 3174"]])
        end = time.time() + 6
        while "t" not in w.report() and time.time() < end:
            drive(0.1)
        r = w.report().get("t")
        ok("watch: a run longer than 4 x every is killed and counts as exit code 124 with the output it had",
           r is not None and r[0] == A.sha256(b"124\npartial\n"), r)
        put([])
        drive(0.3)
        end = time.time() + 5
        while remote_procs(3174) and time.time() < end:
            time.sleep(0.1)
        ok("watch: removing an entry stops its running command and drops its state", not remote_procs(3174) and w.report() == {},
           (remote_procs(3174), w.report()))

        env = dict(os.environ, TASKQ_AGENT_HOME=h)
        good = [["queue", 30, "echo q"], ["sched", 120.5, "echo s"]]
        r = subprocess.run([sys.executable, CODE, "watch", "m"], input=json.dumps(good), capture_output=True, text=True, env=env)
        stored = open(A.watch_path("m"), "rb").read()
        ok("agent.py watch: stores json.dumps of the entries (watch_set = its sha256)", r.returncode == 0 and stored == json.dumps(good).encode()
           and A.watch_set("m") == A.sha256(stored), r.stderr)
        bad = ['{"q": 1}', '[["q", 4, "x"]]', '[["q", "30", "x"]]', '[["q", true, "x"]]', '[["q w", 30, "x"]]', '[["q", 30, " "]]',
               '[["q", 30]]', '[["q", 30, "x"], ["q", 60, "y"]]', '[["q", Infinity, "x"]]', 'not json']
        rs = [subprocess.run([sys.executable, CODE, "watch", "m"], input=b, capture_output=True, text=True, env=env) for b in bad]
        ok("agent.py watch: not a list, every below WATCH_MIN or not a number, a bad id, an empty command, a wrong length, a repeated "
           "id, not JSON → exit 2 with a message, the file kept", all(x.returncode == 2 and x.stderr.startswith("agent.py watch:") for x in rs)
           and open(A.watch_path("m"), "rb").read() == stored, [(x.returncode, x.stderr) for x in rs])

        A.write_json(A.conf_path("m"), dict(machine="m", key="k", url="http://127.0.0.1:9"))
        ag = A.Agent("m")
        posts = []

        class Stub:
            def call(self, method, path, body=b"", timeout=None, headers=None):
                if done:
                    raise SystemExit  # ends alive_loop's thread after the test
                posts.append((time.time(), path, json.loads((headers or {}).get("X-Agent-Info", "{}"))))
                return 200, {}, b"{}"
        ag.http = Stub()
        A.ALIVE_EVERY = 60
        threading.Thread(target=ag.alive_loop, daemon=True).start()
        write("val", "c")
        put([["v", 0.3, "cat val"]])
        t0 = time.time()

        def hit():
            return [p for p in posts if p[2].get("watch", {}).get("v", [None])[0] == A.sha256(b"0\nc")]
        while not hit() and time.time() < t0 + 10:
            drive(0.1, ag.watch)
        got = hit()
        ok("agent: a changed watch sha posts /alive at once (not after ALIVE_EVERY), X-Agent-Info carrying watch and watch_set",
           got and got[0][0] - t0 < 3 and got[0][1] == "/alive" and got[0][2].get("watch_set") == A.watch_set("m"), posts)
    finally:
        put([])
        done.append(1)
        w.stop(wait=True)
        if ag:
            ag.watch.stop(wait=True)
        A.ALIVE_EVERY = old_alive
        if old_home is None:
            os.environ.pop("TASKQ_AGENT_HOME", None)
        else:
            os.environ["TASKQ_AGENT_HOME"] = old_home


def main():
    clock_tests()
    watch_tests()
    # before install: no agent, so site-pueue (agent=True) has no mailbox -> 255 at once, without falling back to ssh
    r = box("status")
    ok("status before install lists the enabled machine as not installed", "not installed" in r.stdout, r.stdout + r.stderr)

    r = box("install", "site-pueue", "--no-cron")
    ok("install starts the agent and sees it call", r.returncode == 0 and "calling the hub" in r.stdout, r.stdout + r.stderr)
    ok("install puts the agent and its private config in HOME", os.path.isfile(os.path.join(HOME, ".local/share/taskq/agent.py")) and
       os.stat(os.path.join(HOME, ".config/taskq/agent-site-pueue.json")).st_mode & 0o077 == 0)
    os.unlink(os.path.join(HOME, "used_ssh"))  # install itself uses ssh (the bootstrap); nothing after it may

    r = x(HOST, "echo out; echo err >&2; exit 7")
    ok("command runs through the agent: stdout, stderr, exit code", (r.stdout, r.stderr, r.returncode) == ("out\n", "err\n", 7), repr(r))
    ok("the real ssh is not used for an agent machine", not os.path.exists(os.path.join(HOME, "used_ssh")))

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
    r = subprocess.run(["rsync", "-a", "-e", XSSH, src + "/", f"{HOST}:{dst}/"], capture_output=True, text=True, env=ENV, timeout=60)
    same = r.returncode == 0 and subprocess.run(["diff", "-r", src, dst]).returncode == 0
    ok("rsync -e xssh works through the agent (both directions at once)", same, r.stderr)

    ok("-O check answers for the agent", x("-O", "check", HOST).returncode == 0)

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
    spec = dict(id=cid, cmd=f"touch {mark}", ts=str(int(time.time())), sig=A.sign("0" * 64, "cmd", "site-pueue", cid, "0", "x"))
    json.dump(spec, open(os.path.join(MB, "inbox", cid + ".json"), "w"))
    time.sleep(3)
    ok("a command without the hub's signature is refused", not os.path.exists(mark))
    del key

    # the caller killed (SIGKILL, no chance to cancel): the command is stopped once its .alive goes stale
    p = subprocess.Popen([XSSH, HOST, "sleep 3171"], env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.5)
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

    # the watch through the running agent: agent_box sets it (agent.py watch through xssh) and reads what info.json carries
    wf = os.path.join(HOME, ".local/state/taskq/agent-site-pueue.watch.json")
    i = wait_info(lambda i: "watch" in i)
    ok("before any watch: info.json has an empty watch and no watch_set", i and i["watch"] == {} and i["watch_set"] is None, i)
    open(os.path.join(HOME, "wval"), "w").write("one")
    entries = [["w1", 5, "cat wval"]]
    r = bx(f"B.set_watch('site-pueue', {entries!r})")
    want = bx(f"B.watch_digest({entries!r})")
    ok("set_watch: agent.py watch runs there through its agent → (True, message)", r[0] is True and os.path.isfile(wf)
       and want == A.sha256(open(wf, "rb").read()), r)
    i = wait_info(lambda i: i.get("watch_set") == want and i.get("watch", {}).get("w1", [None])[0] == A.sha256(b"0\none"))
    ok("info.json on the hub carries watch_set (= watch_digest of the entries) and each entry's sha", i is not None, wait_info(bool, 1))
    st = bx("B.watch_state('site-pueue')")
    pid0 = pid_of(os.path.join(HOME, ".local/state/taskq/agent-site-pueue.lock"))
    ok("watch_state: watch, watch_set, pid and host from info.json, and its mtime", isinstance(st, dict) and st["watch_set"] == want
       and st["watch"]["w1"][0] == A.sha256(b"0\none") and st["pid"] == pid0 and st["host"] and time.time() - st["mtime"] < 10, st)
    open(os.path.join(HOME, "wval"), "w").write("two")
    ok("a changed output reaches info.json within every and a few seconds",
       wait_info(lambda i: i.get("watch", {}).get("w1", [None])[0] == A.sha256(b"0\ntwo")) is not None, wait_info(bool, 1))
    r = bx("B.set_watch('site-pueue', [['w1', 1, 'cat wval']])")
    ok("set_watch: entries agent.py refuses → (False, its message), the watch kept", r[0] is False and "at least" in r[1]
       and json.load(open(wf)) == entries, r)
    ok("watch_state: None for a machine whose agent never reported", bx("B.watch_state('site-slurm')") is None)
    r = bx("B.set_watch('site-pueue', [['slow', 60, 'sleep 3173']])")
    end = time.time() + 15
    while not remote_procs(3173) and time.time() < end:
        time.sleep(0.2)
    old = [ln.split()[0] for ln in remote_procs(3173)]
    ok("a long watch command runs on the agent's machine", r[0] is True and old, (r, old))

    # self-update: the hub's agent.py changes -> the agent fetches, checks and restarts on it (a running watch does not hold it back)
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
    ok("agent updates itself to the hub's agent.py while a watch command runs", info.get("sha") == want, info)
    ok("updated agent kept its lock (same pid after exec)", pid_of(os.path.join(HOME, ".local/state/taskq/agent-site-pueue.lock")) == pid0)
    ok("the update stopped the running watch command (none outlives the agent that started it)",
       not set(old) & {ln.split()[0] for ln in remote_procs(3173)}, (old, remote_procs(3173)))
    r = bx("B.set_watch('site-pueue', [])")
    end = time.time() + 10
    while remote_procs(3173) and time.time() < end:
        time.sleep(0.2)
    ok("an empty watch stops the running watch command and empties watch in info.json",
       r[0] is True and not remote_procs(3173) and wait_info(lambda i: i.get("watch") == {}) is not None, (r, remote_procs(3173)))
    r = x(HOST, "echo after-update")
    ok("commands still run after the update", r.stdout == "after-update\n", repr(r))

    r = box("status", "--json")
    rows = json.loads(r.stdout or "[]")
    ok("status --json: up, enabled, installed", rows and rows[0]["up"] and rows[0]["enabled"] and rows[0]["installed"], r.stdout)

    # agent stopped: once its heartbeat is stale, xssh fails at once with 255 (like ssh that cannot connect)
    subprocess.run([sys.executable, os.path.join(HOME, ".local/share/taskq/agent.py"), "stop", "site-pueue"], env=ENV, timeout=30)
    os.utime(os.path.join(MB, "seen"), (time.time() - 100, time.time() - 100))
    t0 = time.time()
    r = x(HOST, "echo should-not-run", timeout=120)
    ok("agent down -> 255 quickly", r.returncode == 255 and "not seen" in r.stderr and time.time() - t0 < 30,
       (r.returncode, r.stderr, time.time() - t0))
    ok("-O check fails while the agent is down", x("-O", "check", HOST).returncode == 255)
    r = box("start", "site-pueue")
    t0 = time.time()
    r = x(HOST, "echo back")
    ok("start brings it back", r.stdout == "back\n", repr(r))

    # start and install over the real ssh for an ssh_master machine: refused while its persistent connection is down
    calls, down = os.path.join(T, "ssh_calls"), os.path.join(T, "ssh_master_down")
    with open(down, "w") as f:
        f.write(f'#!/bin/bash\necho "$*" >> {calls}\n[[ $1 != -O ]]\n')
    os.chmod(down, 0o755)
    r = [subprocess.run([sys.executable, os.path.join(HERE, "agent_box.py"), *a, "site-slurm"], capture_output=True, text=True,
                        env=dict(ENV, TASKQ_REAL_SSH=down), timeout=60) for a in (["start"], ["install", "--no-cron"])]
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
        subprocess.run([XSSH, "-o", "BatchMode=yes", *a], env=dict(ENV, TASKQ_REAL_SSH=rec), timeout=60)
    r = x("site-pueue", "echo by-name")
    seen = open(rcalls).read().splitlines() if os.path.exists(rcalls) else []
    ok("machines by name: one with agent=True through its agent, another to the real ssh at its ssh entry (options kept)",
       r.stdout == "by-name\n" and seen == ["-o BatchMode=yes fake-slurm-login true"] * 2, (repr(r), seen))

    # relay_remote.site_argv: a machine without ssh but with agent=True goes through its agent with --machine, except from itself
    sys.path.insert(0, os.path.join(CORE, "queue"))
    import relay_remote as RM
    RM.M.MACHINES["boxy"] = dict(RM.M.MACHINES["site-pueue"], hostname=r"(?!)", ssh=None, agent=True)
    was = os.environ.get("TASKQ_MACHINE")
    os.environ["TASKQ_MACHINE"] = "site-pueue"
    away = RM.site_argv("boxy", "true")
    os.environ["TASKQ_MACHINE"] = "boxy"
    here = RM.site_argv("boxy", "true")
    os.environ.pop("TASKQ_MACHINE") if was is None else os.environ.update(TASKQ_MACHINE=was)
    del RM.M.MACHINES["boxy"]
    ok("site_argv: ssh=None with agent=True -> xssh --machine from elsewhere, runs here on itself",
       away[:3] == [RM.C.XSSH, "--machine", "boxy"] and here[0] == "env" and here[-1] == "cd ~ && true", (away, here))

    # store operations run from the hub machine's bundle (TASKQ_ROOT set) use the same file server dir as the hub's commands
    probe = "import sys; sys.path.insert(0, sys.argv[1]); import tunnel; print(tunnel.srv_dir(), tunnel.lock_path())"
    env = {k: v for k, v in ENV.items() if k not in ("TUNNEL_LOCK", "TASKQ_ROOT", "TASKQ_STATE")}
    st = os.path.join(T, "acct_state")
    os.makedirs(st, mode=0o700, exist_ok=True)
    dirs = [subprocess.run([sys.executable, "-c", probe, os.path.join(CORE, "sync")], capture_output=True, text=True,
                           env=dict(env, TASKQ_STATE=st, **extra)) for extra in ({}, {"TASKQ_ROOT": os.path.join(T, "someroot")})]
    ok("file server dir and transfer locks do not depend on TASKQ_ROOT",
       dirs[0].returncode == 0 and dirs[0].stdout == dirs[1].stdout and dirs[0].stdout.startswith(st), [r.stdout + r.stderr for r in dirs])

    print(f"\n{len(FAILS)} failed" if FAILS else "\nall passed")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Tests for sites/resident.py, slurm.py, remote.py, mtab.py (workers) and queue/setup.sh (taskq site setup): resident workers
really start, stop and get lost as jobs; Slurm parsing and submit commands from fake outputs; setup.sh and gpu_log.sh's single
instance really run with fake crontab, ssh and nvidia-smi."""
import ast
import inspect
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import remote as R  # noqa: E402
import resident as RS  # noqa: E402
import slurm as SL  # noqa: E402
import executors as EX  # noqa: E402
import mtab as M  # noqa: E402
import cfg  # noqa: E402
import proto  # noqa: E402
import refill  # noqa: E402
import jobs as J  # noqa: E402
import events  # noqa: E402
import taskq  # noqa: E402
QR = cfg.bundle_rel("queue")  # queue/ of the scheduler code in the bundle (always scripts/taskq/queue)
CORE = os.path.dirname(HERE)


ok = fixture.passed


class Fake:
    """Replay (exit code, output) by keyword in the command and record every command."""

    def __init__(self, replies):
        self.replies, self.calls = replies, []

    def __call__(self, cmd):
        self.calls.append(cmd)
        for key, rep in self.replies:
            if key in cmd:
                return rep
        return 0, ""


def wait_for(cond, what, t=15):
    t0 = time.time()
    while not cond():
        assert time.time() - t0 < t, f"timed out waiting for {what}"
        time.sleep(0.05)


FAKE_CRONTAB = """#!/bin/bash
f=$HOME/crontab.txt
[[ $1 != - || -z ${FAKE_CRONTAB_REJECT:-} ]] || exit 1
if [[ $1 == -l ]]; then if [[ -f $f ]]; then cat "$f"; else echo "no crontab for $(id -un)" >&2; exit 1; fi; elif [[ $1 == - ]]; then cat > "$f.new" && mv "$f.new" "$f"; fi
"""
# fake ssh: record the args, run the command here (swapping the bundle's core for this checkout)
FAKE_SSH = """#!/bin/bash
printf "%s\\n" "$@" > "$HOME/ssh.argv"
while [[ $1 == -o ]]; do shift 2; done
exec bash -c "${2//$SETUP_CODE/$SETUP_CORE}"
"""
# fake relay.py bundle (TASKQ_TEST_SETUP_BUNDLE): record the machine; fail or report unchanged on cue
FAKE_BUNDLE = """#!/bin/bash
echo "$@" >> "$HOME/bundle.argv"
[[ -e $HOME/bundle.fail ]] && { echo "relay.py bundle $1: could not push bundle b2 to $1: unreachable" >&2; exit 1; }
[[ -e $HOME/bundle.same ]] && { echo unchanged; exit 0; }
echo "$1 switched to code b2"
"""


FAKE_NVIDIA_SMI = """#!/bin/bash
[[ $* == *--query-gpu=* ]] && echo "0, GPU-a, 7, 100, 1000"
exit 0
"""


def setup():
    """taskq site setup (queue/setup.sh): this machine's clock gets an @reboot entry starting gpu_log.sh when gpu_log is set, and
    the cron setting's entries for it; crontab keeps only the agent's line; with a name, ssh over and run setup.sh from that bundle
    with TASKQ_MACHINE and the table's gpu_log. The @reboot entry really runs, twice: gpu_log.sh's lock keeps one instance."""
    home = fixture.tmpdir()
    fb = os.path.join(home, "fakebin")
    os.makedirs(fb)
    repo = os.path.join(home, "auto", "demo")
    os.makedirs(os.path.join(repo, ".git"))  # the hub's repo: already cloned
    os.makedirs(os.path.join(repo, "bin"))
    with open(os.path.join(repo, "bin", "loop.sh"), "w") as f:
        f.write("#!/bin/sh\nexit 0\n")
    for name, text in (("crontab", FAKE_CRONTAB), ("ssh", FAKE_SSH), ("fake-bundle", FAKE_BUNDLE), ("nvidia-smi", FAKE_NVIDIA_SMI)):
        with open(os.path.join(fb, name), "w") as f:
            f.write(text)
        os.chmod(os.path.join(fb, name), 0o755)
    base = dict(os.environ, HOME=home, PATH=fb + os.pathsep + os.environ["PATH"], TASKQ_REPO=CORE,
                SETUP_CODE=M.code("site-res") + "/" + proto.BUNDLE_CORE, SETUP_CORE=CORE, TASKQ_TEST_SETUP_BUNDLE=os.path.join(fb, "fake-bundle"))

    def run(me, *args, crontab=None, config=None, project=None, core=CORE, **env):
        for x in ("crontab.txt", "ssh.argv", "bundle.argv"):
            if os.path.exists(os.path.join(home, x)):
                os.remove(os.path.join(home, x))
        if crontab is not None:
            with open(os.path.join(home, "crontab.txt"), "w") as f:
                f.write(crontab)
        e = dict(base, TASKQ_MACHINE=me, **({"TASKQ_CONFIG": config} if config else {}), **({"TASKQ_PROJECT": project} if project else {}), **env)
        r = subprocess.run(["bash", os.path.join(core, "queue", "setup.sh"), *args], env=e, capture_output=True, text=True, timeout=120)
        cron = open(os.path.join(home, "crontab.txt")).read() if os.path.exists(os.path.join(home, "crontab.txt")) else ""
        return r, cron

    def clock(me):
        with open(os.path.join(home, ".taskq", "config", f"agent-{me}.clock.json")) as f:
            return json.load(f)

    spaced = os.path.join(home, "scheduler files")
    os.makedirs(os.path.join(spaced, "queue"))
    for d in ("sites", "monitor", "sync"):
        os.symlink(os.path.join(CORE, d), os.path.join(spaced, d))
    for name in os.listdir(os.path.join(CORE, "queue")):
        src, dest = (os.path.join(root, "queue", name) for root in (CORE, spaced))
        if name == "setup.sh":
            shutil.copy2(src, dest)
        else:
            os.symlink(src, dest)
    r, _ = run("site-res", core=spaced)
    assert r.returncode == 0, r.stdout + r.stderr
    assert shlex.split(clock("site-res")[0][1])[-1] == os.path.join(spaced, "monitor", "gpu_log.sh")
    ok("site setup: the real entry point and its saved clock keep the path with spaces intact")

    r, cron = run("site-res")
    assert r.returncode == 0, r.stdout + r.stderr
    c = clock("site-res")
    assert len(c) == 1 and c[0][0] == "@reboot" and c[0][1].startswith("TASKQ_MACHINE=site-res ") \
        and c[0][1].endswith(f"bash {CORE}/monitor/gpu_log.sh") and not cron.strip(), (c, cron)
    assert "no agent installed" in r.stderr, r.stderr
    ok("site setup (this machine, gpu_log): the clock gets an @reboot entry starting gpu_log.sh, naming its machine, not crontab; "
       "says when no agent is installed")

    gd = os.path.join(home, "gpu")
    env = dict(base, GPU_LOG_DIR=gd, GPU_LOG_INTERVAL="1")
    first = subprocess.Popen(["bash", "-c", c[0][1]], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        wait_for(lambda: any(n.endswith(".csv") and open(os.path.join(gd, n)).read().count("\n") >= 2 for n in os.listdir(gd))
                 if os.path.isdir(gd) else False, "gpu_log.sh's first row")
        again = subprocess.run(["bash", "-c", c[0][1]], env=env, capture_output=True, text=True, timeout=30)
        assert again.returncode == 0 and first.poll() is None, (again, first.poll())
        assert open(os.path.join(gd, proto.GPU_LOG_PID)).read().strip() == str(first.pid)
    finally:
        os.killpg(first.pid, signal.SIGTERM)
        first.wait(timeout=10)
    ok("gpu_log.sh from the clock's @reboot entry: records rows; started again while it runs (a second boot entry, a manual start) "
       "it exits at once and the first keeps the lock")

    ag = os.path.join(home, ".local", "share", "taskq-agent", "agent.py")  # an installed agent (ensure: already running)
    os.makedirs(os.path.dirname(ag))
    with open(ag, "w") as f:
        f.write("import os, pathlib, sys\n"
                "pathlib.Path.home().joinpath('ensure.called').touch()\n"
                "sys.exit(1 if os.environ.get('FAKE_ENSURE_REJECT') else 0)\n")
    r, cron = run("hub", crontab="MAILTO=x\n0 3 * * * /usr/bin/backup.sh\n")
    assert r.returncode == 0, r.stdout + r.stderr
    c = clock("hub")
    assert c == [[t, f"bash {home}/auto/demo/bin/loop.sh {sub}"] for t, sub in cfg.setting("cron")], c
    assert cron.splitlines() == ["MAILTO=x", "0 3 * * * /usr/bin/backup.sh"] and "its clock runs under taskq hub run" in r.stdout, (cron, r.stdout)
    ok("site setup (the hub, no gpu_log): the cron setting goes into its clock (run by taskq hub run), no @reboot entry, no agent "
       "is started there; crontab is left alone")

    r, cron = run("site-res", crontab="MAILTO=x\n")
    lines = cron.splitlines()
    assert r.returncode == 0 and lines[0] == "MAILTO=x" and len(lines) == 2 and lines[1].startswith("* * * * * ") \
        and f"{ag} ensure site-res" in lines[1] and lines[1].endswith("# taskq-agent site-res"), (r.stderr, lines)
    ok("site setup (an executor with the agent installed, without agent in the table): crontab gets the agent's one line every minute, "
       "which runs its clock")

    ensure = os.path.join(home, "ensure.called")
    os.unlink(ensure)
    r, kept = run("site-res", crontab=cron, FAKE_CRONTAB_REJECT="1")
    assert r.returncode == 1 and "clock saved" in r.stderr and "crontab entry" in r.stderr and kept == cron and os.path.exists(ensure)
    r, new_cron = run("site-res", crontab=kept, FAKE_ENSURE_REJECT="1")
    assert r.returncode == 1 and "clock saved" in r.stderr and "agent did not start" in r.stderr, (r, new_cron)
    r, new_cron = run("site-res", crontab=new_cron)
    assert r.returncode == 0 and new_cron.splitlines().count("MAILTO=x") == 1 and new_cron.count("# taskq-agent site-res") == 1
    minimal = os.path.join(home, "minimal-bin")
    os.mkdir(minimal)
    for name in ("python3", "bash", "readlink", "dirname", "hostname", "git"):
        path = shutil.which(name)
        if path:
            os.symlink(path, os.path.join(minimal, name))
    os.unlink(ensure)
    r, _ = run("site-res", PATH=minimal)
    assert r.returncode == 1 and "crontab is unavailable" in r.stderr and os.path.exists(ensure), r
    ok("site setup starts an installed agent even without crontab, reports partial failure and retries without duplicates")

    os.remove(os.path.join(home, ".taskq", "config", "agent-site-res.clock.json"))
    r, cron = run("hub", "site-res")
    assert r.returncode == 0, r.stdout + r.stderr
    a = open(os.path.join(home, "ssh.argv")).read().splitlines()
    command = shlex.split(a[-1])[-1]
    assert a[-2] == "fake-res-host" and a[-1].startswith("timeout -k ") and "TASKQ_MACHINE='site-res'" in command and "SETUP_GPU_LOG='1'" in command \
        and f"{M.code('site-res')}/{QR}/setup.sh" in command, a
    assert [x[0] for x in clock("site-res")] == ["@reboot"], clock("site-res")
    bundled = open(os.path.join(home, "bundle.argv")).read().split()
    assert bundled == ["site-res"] and "site-res switched to code b2" in r.stdout, (bundled, r.stdout)
    r, _ = run("site-res", SETUP_GPU_LOG="")
    assert r.returncode == 0 and clock("site-res") == [] and "(empty)" in r.stdout, (r.stdout, clock("site-res"))
    ok("site setup <name>: ssh over and run setup.sh from that bundle with TASKQ_MACHINE and the table's gpu_log as the hub reads it "
       "(the hub's table wins over the one there)")
    open(os.path.join(home, "bundle.same"), "w").close()
    r, _ = run("hub", "site-res")
    assert r.returncode == 0 and "unchanged" not in r.stdout and os.path.exists(os.path.join(home, "ssh.argv")), r.stdout + r.stderr
    os.remove(os.path.join(home, "bundle.same"))
    ok("site setup <name>: brings that machine's bundle up to date before running setup.sh there and says when it switched "
       "(so the clock comes from this core and the current settings)")
    open(os.path.join(home, "bundle.fail"), "w").close()
    r, _ = run("hub", "site-res")
    os.remove(os.path.join(home, "bundle.fail"))
    assert r.returncode == 1 and not os.path.exists(os.path.join(home, "ssh.argv")) and "unreachable" in r.stderr \
        and "site-res not set up" in r.stderr, r.stdout + r.stderr
    ok("site setup <name>: a bundle that cannot be brought up to date stops it there (nothing written from an old bundle) and says why")

    cc = os.path.join(home, "config2")
    shutil.copytree(fixture.CONFIG, cc)
    with open(os.path.join(cc, "machines.py")) as f:
        mt = f.read().replace('scheduler="resident", root=WS1_ROOT,', 'scheduler="resident", root=WS1_ROOT, repo="~/auto/demo",', 1)
    assert 'repo="~/auto/demo",' in mt.split('"site-res"')[1]
    with open(os.path.join(cc, "machines.py"), "w") as f:
        f.write(mt)
    pd = os.path.join(home, "project")
    os.makedirs(pd)
    for n in os.listdir(fixture.FIX):
        if n != ".taskq.toml":
            os.symlink(os.path.join(fixture.FIX, n), os.path.join(pd, n))
    with open(os.path.join(fixture.FIX, ".taskq.toml")) as f:
        pt = re.sub(r"^cron = \[(.*)\]$", r'cron = [\1, ["0 * * * *", "reg", "site-res"]]', f.read(), count=1, flags=re.M)
    with open(os.path.join(pd, ".taskq.toml"), "w") as f:
        f.write(pt)
    r, _ = run("site-res", config=cc, project=pd)
    assert r.returncode == 0, r.stdout + r.stderr
    c = clock("site-res")
    assert c[0][0] == "@reboot" and c[1:] == [["0 * * * *", f"bash {home}/auto/demo/bin/loop.sh reg"]], c
    r, _ = run("hub", config=cc, project=pd)
    assert r.returncode == 0 and not any(x[1].endswith(" reg") for x in clock("hub")) and len(clock("hub")) == len(cfg.setting("cron")), clock("hub")
    ok("site setup: a cron entry naming a machine goes into that machine's clock, calling entry in its repo, and not into the hub's")

    expected = clock("site-res")
    cron_before = "MAILTO=fixture\n"
    toml = os.path.join(pd, ".taskq.toml")
    with open(toml, "w") as f:
        f.write(re.sub(r"^entry\s*=.*\n", "", pt, flags=re.M))
    r, cron = run("site-res", config=cc, project=pd, crontab=cron_before)
    assert r.returncode and "cron needs an entry" in r.stderr and clock("site-res") == expected and cron == cron_before, r
    with open(toml, "w") as f:
        f.write(pt)
    missing = os.path.join(repo, "bin", "loop.sh")
    os.unlink(missing)
    r, cron = run("site-res", config=cc, project=pd, crontab=cron_before)
    assert r.returncode and "repair the checkout" in r.stderr and os.path.isdir(os.path.join(repo, ".git"))
    assert clock("site-res") == expected and cron == cron_before
    old_repo = repo + "-incomplete"
    os.rename(repo, old_repo)
    git = os.path.join(fb, "git")
    with open(git, "w") as f:
        f.write('''#!/bin/bash
[[ $1 == clone ]] || exit 2
mkdir -p "${!#}/.git" "${!#}/bin"
[[ ${FAKE_SETUP_CLONE:-} == good ]] || exit 1
: > "${!#}/bin/loop.sh"
''')
    os.chmod(git, 0o700)
    try:
        r, cron = run("site-res", config=cc, project=pd, crontab=cron_before, SETUP_ORIGIN="fixture")
        assert r.returncode and not os.path.exists(repo) and clock("site-res") == expected and cron == cron_before
        r, _ = run("site-res", config=cc, project=pd, crontab=cron_before, SETUP_ORIGIN="fixture", FAKE_SETUP_CLONE="good")
        assert r.returncode == 0 and os.path.isfile(missing) and clock("site-res") == expected, r
    finally:
        os.unlink(git)
    ok("site setup keeps prior schedules and the user's checkout after missing entry and clone failure; a verified clone can be published")

    r, _ = run("site-slurm")
    assert r.returncode == 0 and clock("site-slurm") == [] and "(empty)" in r.stdout, (r.returncode, r.stdout + r.stderr)
    r, _ = run("hub", "NOPE")
    assert r.returncode == proto.EXIT["gone"] and "no NOPE in the machine table" in r.stderr, r
    ok("site setup: a machine without gpu_log or cron entries (Slurm) gets an empty clock; a name not in the table → exit EXIT['gone']")


def machine_names():
    """Commands that take a machine accept its key or its label (machine_name.key)."""
    import machine_name as MN
    assert [MN.key(x) for x in ("site-slurm2", "Slurm2", "slurm2")] == ["site-slurm2"] * 3
    assert MN.key("NOPE") == "NOPE" and MN.key(None) is None
    old = M.MACHINES["hub"]["label"]
    M.MACHINES["hub"]["label"] = "Slurm2"
    try:
        assert MN.key("Slurm2") == "Slurm2"
        try:
            MN.user_key("SLURM2")
        except ValueError as e:
            assert "key:hub" in str(e) and "key:site-slurm2" in str(e)
        else:
            raise AssertionError("a duplicated label cannot select a target")
    finally:
        M.MACHINES["hub"]["label"] = old
    try:
        M.MACHINES["hub"]["label"] = "Site-Slurm2"
        for value in ("site-slurm2", "SITE-slurm2", "Site-Slurm2"):
            try:
                MN.user_key(value)
            except ValueError as e:
                assert "key:hub" in str(e) and "key:site-slurm2" in str(e)
            else:
                raise AssertionError("ambiguous display name selected a machine")
        assert MN.user_key("key:hub") == "hub" and MN.user_key("key:site-slurm2") == "site-slurm2"
        assert MN.key("site-slurm2") == "site-slurm2"
        assert ("hub", "site-slurm2", "Site-Slurm2") in MN.cross_kind_conflicts()
        import contextlib
        import io
        import relay
        with patch.object(relay, "status_cmd", return_value=0) as observed, contextlib.redirect_stderr(io.StringIO()):
            try:
                relay.main(["status", "SITE-SLURM2"])
            except SystemExit as e:
                assert e.code == 2 and not observed.called
            else:
                raise AssertionError("ambiguous status target went to the relay")
            assert relay.main(["status", "key:site-slurm2"]) == 0
            assert observed.call_args.args[-1] == "site-slurm2"
            with patch.object(relay.RT, "stage") as stage:
                assert relay.main(["stage", "Slurm", "x", "--nice", "1"]) == 2
                assert not stage.called

    finally:
        M.MACHINES["hub"]["label"] = old
    ok("overlapping labels and keys require explicit CLI selection regardless of case; internal exact keys are unchanged")
    ok("machine_name.key: a key stays, a label (any case) gives the key; an unknown or ambiguous label comes back as typed")


# a worker_start.sh in a fake bundle: records what it got, then runs until SIGTERM and exits 0 as a drained worker does
FAKE_WORKER = """trap 'echo stopped >> "$HOME/$WORKER_ID.log"; exit 0' TERM
printf "%s\\n" "$0" "$TASKQ_ROOT" "$TASKQ_MACHINE" "$WORKER_ID" "$WORKER_DEVICE" "${CUDA_VISIBLE_DEVICES-unset}" "${TASKQ_CONFIG-unset}" "$$" > "$HOME/$WORKER_ID.env"
while :; do sleep 0.1; done
"""


def fake_root(root):
    """A root whose bundle in use has the real jobs.py (and proto.py) and a fake worker_start.sh."""
    q = os.path.join(root, proto.ROOT["code"], "v1", QR)
    os.makedirs(q)
    for n in ("jobs.py", "proto.py"):
        os.symlink(os.path.join(CORE, "queue", n), os.path.join(q, n))
    with open(os.path.join(q, "worker_start.sh"), "w") as f:
        f.write(FAKE_WORKER)
    os.symlink(os.path.join(root, proto.ROOT["code"], "v1"), os.path.join(root, proto.ROOT["current"]))
    return q


class AtRoot:
    """site-res with its root at shown (a leading ~ as written in the table) and python3 from PATH, for the adapter's commands."""

    def __init__(self, shown):
        self.shown, self.old = shown, M.machine

    def __enter__(self):
        M.machine = lambda name: dict(self.old(name), root=self.shown + "/") if name == "site-res" else self.old(name)

    def __exit__(self, *_):
        M.machine = self.old


def resident():
    """A resident worker for real: started as a job through worker_cmd, run by bash as the other side does, with a fake
    worker_start.sh; read back with read_status / parse_status; stopped with stop_worker; lost; started twice."""
    ws = {w["name"]: w for w in M.workers("site-res")}
    w, cw = ws["gpu1"], ws["cpu"]
    home = fixture.tmpdir()
    root = os.path.join(home, "r o'ot")
    q = fake_root(root)
    jd = os.path.join(root, proto.ROOT["jobs"])
    env = dict(os.environ, HOME=home)

    def run(cmd):
        r = subprocess.run(["bash", "-c", cmd], env=env, capture_output=True, text=True, timeout=60)
        return r.returncode, r.stdout + r.stderr

    def status():
        old = {k: os.environ.get(k) for k in ("TASKQ_ROOT", "TASKQ_STATE")}
        os.environ["TASKQ_ROOT"] = root
        os.environ.pop("TASKQ_STATE", None)
        try:
            return RS.parse_status("site-res", RS.read_status({}))["jobs"]
        finally:
            for k, v in old.items():
                os.environ.pop(k, None) if v is None else os.environ.update({k: v})

    def got(wid):
        p = os.path.join(home, f"{wid}.env")
        wait_for(lambda: os.path.exists(p) and open(p).read().endswith("\n"), f"{wid} to start")
        return open(p).read().splitlines()

    try:
        with AtRoot(root):
            good, out = RS.start_worker("site-res", run, w)
            assert good and out == "1", out
            g = got(w["id"])
            assert g[:7] == [os.path.join(os.path.realpath(q), "worker_start.sh"), root, "site-res", w["id"], "gpu", "1", "unset"], g
            js = status()
            assert [(j["id"], j["name"], j["state"], j["pid"]) for j in js] == [(1, w["id"], "running", int(g[7]))], js
            ok("resident.start_worker: the worker runs as job <worker id> in the root's jobs dir (bundle's jobs.py), with TASKQ_ROOT, "
               "TASKQ_MACHINE, its card and kind, without the hub's own variables; exec all the way, so the job's main process is the "
               "worker itself; read_status / parse_status give the job, running")

            good, out = RS.start_worker("site-res", run, w)
            assert good and "already running" in out and len(status()) == 1, (good, out, status())
            ok("resident.start_worker: a worker already running counts as started, and no second job is made")

            good, out = RS.start_worker("site-res", run, cw)
            gc = got(cw["id"])
            assert good and out == "2" and gc[3:7] == [cw["id"], "cpu", "", "unset"], (out, gc)
            ok("resident: a CPU worker sees no GPUs (CUDA_VISIBLE_DEVICES empty), WORKER_DEVICE=cpu")

            assert RS.stop_worker("site-res", run, w) == (True, "")
            wait_for(lambda: status()[0]["state"] != "running", f"{w['id']} to stop")
            j = status()[0]
            assert j["state"] == "stopped" and j["rc"] == 0 and j["stop"], j
            assert open(os.path.join(home, f"{w['id']}.log")).read() == "stopped\n"
            assert RS.stop_worker("site-res", run, w) == (True, f"jobs.py: nothing running for {w['id']}")
            ok("resident.stop_worker: SIGTERM reaches the worker, which exits 0, and its job is stopped; stopping one that has ended "
               "is ok too")

            pids = json.load(open(J.path(jd, 2, "pid")))
            for k in ("wrapper", "main"):
                os.kill(pids[k][0], signal.SIGKILL)
            wait_for(lambda: status()[1]["state"] == "lost", f"{cw['id']} to be lost")
            assert status()[1]["rc"] is None
            ok("resident: a worker whose job wrapper and process are both gone without an exit code (reboot, kill -9) reads as lost")

            msgs, stuck = RS.start("site-res", [w], run)
            assert msgs == [f"{M.machine('site-res')['label']} started {w['id']} (job 3)"] and stuck == {}, (msgs, stuck)
            msgs, stuck = RS.start("site-res", [cw], lambda c: (1, "boom\n"))
            assert msgs == [] and list(stuck) == [proto.alert_id("site", "site-res", "worker", cw["id"])] \
                and "boom" in stuck[proto.alert_id("site", "site-res", "worker", cw["id"])]["msg"], stuck
            ok("resident.start: a started worker's message names its job; a failed start is an alert for that worker with the output")
    finally:
        for j in J.jobs(jd):
            if j["state"] == "running":
                J.stop(jd, j["id"], "KILL")

    real = os.path.join(home, "a b")
    fake_root(real)
    os.remove(os.path.join(home, f"{w['id']}.env"))
    try:
        with AtRoot("~/a b"):
            good, out = RS.start_worker("site-res", run, w)
            g = got(w["id"]) if good else out
            assert good and g[1] == real and g[2] == "site-res", (out, g)
            assert RS.stop_worker("site-res", run, w)[0]
    finally:
        for j in J.jobs(os.path.join(real, proto.ROOT["jobs"])):
            if j["state"] == "running":
                J.stop(os.path.join(real, proto.ROOT["jobs"]), j["id"], "KILL")
    ok("resident.worker_cmd: a root with spaces and a quote, or with a leading ~/ (expanded over there), still starts the worker with that root")


def slurm_job_ends():
    pair, star = SL.jobname(), SL.jobname("star")
    assert SL.worker_job(pair) and SL.worker_job(star) and not any(SL.worker_job(x) for x in ("bash", "a-b", "interactive", pair + "-x"))
    ok("slurm.worker_job: the names jobname makes (any style) and no others")

    def rs(rows, tasks=()):
        return dict(squeue=rows, taskq=dict(tasks=list(tasks)))
    t0 = 1e9
    k = SL.job_ends("site-slurm2", rs([["11", pair, "PENDING"], ["12", star, "RUNNING"], ["13", "bash", "RUNNING"]],
                                      [dict(key="e/a", worker="12", state="claimed"), dict(key="e/b", worker="12", state=proto.S_DONE)]),
                    {}, Fake([]), t0)
    assert k["ends"] == [] and k["running"] and k["known"] == {"11": dict(seen=t0, started=False, keys=[]),
                                                               "12": dict(seen=t0, started=True, keys=["e/a"])}, k
    out = ("UID|1000\n"
           "11|CANCELLED by 0|0:0|2026-12-01T10:00:00|2026-12-01T10:45:00|00:00:00|Priority\n"
           "12|TIMEOUT|0:0|2026-12-01T10:00:00|2026-12-04T10:00:00|3-00:00:00|None\n"
           "9|COMPLETED|0:0|x|x|00:01:00|None\n")
    fake = Fake([("sacct", (0, out))])
    r = SL.job_ends("site-slurm2", rs([]), k["known"], fake, t0 + 60)
    assert len(fake.calls) == 1 and "-j 11,12 " in fake.calls[0] and "id -u" in fake.calls[0] and "|| sacct" in fake.calls[0], fake.calls
    assert r["known"] == {} and not r["running"] and [e["job"] for e in r["ends"]] == ["11", "12"], r
    a, b = r["ends"]
    assert a == dict(job="11", keys=[], state="CANCELLED", why="was cancelled by the system (root) before it started after 45 min in the queue (Priority)",
                     started=False, before=True, cut=None, late=[]), a
    assert b == dict(job="12", keys=["e/a"], state="TIMEOUT", why="hit its time limit after 72.0 h", started=True, before=False, cut="limit", late=[], inconclusive=["e/a"]), b
    ok("slurm.job_ends: worker jobs followed from squeue (keys: the tasks held while running); those gone are read with one sacct call "
       "(own uid first, Reason when this sacct has it) and told in plain words")

    day = 86400
    k = SL.job_ends("site-slurm2", rs([["31", pair, "RUNNING"]], [dict(key="e/early", worker="31", state="claimed", since=t0 - 3 * day + 600),
                                                                 dict(key="e/late", worker="31", state="claimed", since=t0 - 7200)]),
                    {}, Fake([]), t0)["known"]
    assert k["31"]["since"] == {"e/early": t0 - 3 * day + 600, "e/late": t0 - 7200}, k
    r = SL.job_ends("site-slurm2", rs([]), k, Fake([("sacct", (0, "UID|1000\n31|TIMEOUT|0:0|x|2001-09-09T01:46:40|3-00:00:00|None\n"))]), t0 + 4 * day)
    assert [(e["cut"], e["keys"], e["late"]) for e in r["ends"]] == [("limit", ["e/early", "e/late"], ["e/late"])], r
    ok("slurm.job_ends: since (when the worker took each task) is kept; at the end, late names the tasks that held the job for under "
       "JOB_LIMIT_FULL of its run time")

    k = SL.job_ends("site-slurm2", rs([["21", pair, "RUNNING"]]), {}, Fake([]), t0)["known"]
    for rows in ("21|COMPLETING|0:0|x|x|01:00:00|None\n", "21||0:0|x|x|01:00:00|None\n", ""):
        r = SL.job_ends("site-slurm2", rs([]), k, Fake([("sacct", (0, "UID|1000\n" + rows))]), t0 + 60)
        assert r["ends"] == [] and "gone" in r["known"]["21"], r
    r = SL.job_ends("site-slurm2", rs([]), r["known"], Fake([("sacct", (1, "UID|1000\n"))]), t0 + proto.JOB_END_WAIT + 60)
    assert [(e["state"], e["started"]) for e in r["ends"]] == [(None, True)] and "could not be read" in r["ends"][0]["why"], r
    assert SL.job_ends("site-slurm2", dict(squeue=None), k, Fake([]), t0)["known"] == k
    ok("slurm.job_ends: still ending (COMPLETING) or not in sacct yet → asked again next pass; sacct silent for JOB_END_WAIT → ended, "
       "state unknown; squeue unreadable → nothing changes")

    def words(row, uid="1000", started=False):
        return SL.end_words(row.split("|"), uid, dict(started=started))
    for row, why, before, cut in (
            ("1|CANCELLED by 1000|0:0|x|x|00:00:00|None", "was cancelled by you before it started", False, None),
            ("1|CANCELLED by 1234|0:15|x|x|00:30:00|None", "was cancelled by user 1234 after running 30 min", False, "cancel"),
            ("1|CANCELLED+|0:15|x|x|00:00:00", "was cancelled by someone before it started", False, None),
            ("1|CANCELLED by 123+|0:15|x|x|00:30:00", "was cancelled by someone after running 30 min", False, None),
            ("1|CANCELLED by 0|0:15|x|x|00:00:00", "was cancelled by the system (root) before it started", True, None),
            ("1|PREEMPTED|0:0|x|x|1-02:00:00|None", "was preempted after 26.0 h", False, "preempt"),
            ("1|NODE_FAIL|0:0|x|x|01:00:00|None", "ended: its node failed", False, None),
            ("1|OUT_OF_MEMORY|0:125|x|x|01:00:00|None", "ran out of memory (its memory limit)", False, None),
            ("1|FAILED|2:0|x|x|00:00:05|None", "failed (exit code 2:0)", False, None),
            ("1|COMPLETED|0:0|x|x|10:00|None", "ended by itself", False, None)):
        w = words(row)
        assert (w["why"], w["before"], w["cut"]) == (why, before, cut), (row, w)
    for uid in (None, "", "unknown"):
        w = words("1|CANCELLED by 1000|0:15|x|x|00:30:00", uid=uid)
        assert not w["before"] and w["cut"] is None, w
    assert words("1|CANCELLED by 1234|0:15|x|x|00:00:00|None", started=True)["cut"] == "cancel"
    ok("slurm.end_words: each end state in plain words; cancelled by someone else before start → before; after start → cut "
       "(cancel); time limit → cut (limit); preemption → cut (preempt); your own cancels, node failures and the rest cut nothing")


def slurm_topup():
    """Exercise plan through the same queue, machine table and probe as relay."""
    name = "site-slurm"
    job = M.MACHINES[name]["jobs"]["gpu"]
    qos = {"long": "1-12:00:00", "normal": "08:00:00"}
    ready = dict(state="free", spec=dict(device="gpu"))

    def plan(counts="", *, tasks=None, limits=qos, paused=False, rc=0):
        run = Fake([("sacctmgr", (rc, counts))])
        rs = dict(taskq=dict(tasks=[ready] if tasks is None else tasks, paused=paused))
        with patch.dict(job, qos=limits):
            subs, why, alerts = SL.plan(name, rs, run, demand=refill.demand(name, rs, drains={}))
        assert bool(run.calls) == bool(counts or rc), run.calls
        return subs, why, alerts

    limits = {"short": "00:30:00", "edge": ("01:00:00", 0)}
    with patch.dict(job, qos=limits):
        assert proto.MIN_LEFT == 3600 and SL.job_hours(name) == 0 and not M.workers(name)
        assert plan(limits=limits)[:2] == ([], "no QOS has a time limit above 60 minutes")
        assert plan(limits={"x": 5})[:2] == ([], SL._qos_bad({"x": 5}))
        assert plan(limits={})[:2] == ([], "submits no worker jobs: no jobs kind has a qos in the machine table;"
                                          " workers started elsewhere: unknown (no worker reports read)")
        limits["ok"] = "01:30:00"
        errors = SL.check(name, M.machine(name))
        assert len(errors) == 2 and all(any(k in e for e in errors) for k in ("short", "edge")), errors
        assert SL.job_hours(name) == 1.5 and M.workers(name)
        assert plan("QOS|ok|1|0", limits=limits)[0] == [("ok", "01:30:00", 1, "gpu")]
        assert not SL.usable_limits({"bad": "100:00:00:00", "bad2": "0-"})
        assert SL.usable_limits({"a": "1-00", "b": "0-01:30", "c": "90"}) == {"a": 86400, "b": 5400, "c": 5400}
    ok("QOS at or below the worker claim threshold are excluded from placement and submission; no QOS, none long enough and an"
       " invalid qos entry each say so")

    work = [ready]
    env = "ws-" + "a" * proto.WS_ENV_HASH
    blocked = dict(ready, spec=dict(device="gpu", env=env, env_pins={env: "b" * 64}))
    assert not plan(tasks=[blocked])[0]
    assert [x[0] for x in plan("QOS|long|1|0\nQOS|normal|1|0", tasks=[blocked, *work])[0]] == ["long", "normal"]
    ok("only usable allocations are submitted, and every QOS above the claim threshold takes work")

    assert "full" in plan("QOS|long|10|216\nQOS|normal|10|138")[1]
    assert plan("QOS|long|10|9\nQOS|normal|10|3")[0] == [
        ("long", qos["long"], 1, "gpu"), ("normal", qos["normal"], 7, "gpu")]
    assert not plan("QOS|long|0|0\nQOS|normal|10|10")[0]
    assert plan("QOS|long||4\nQOS|normal|10|10")[0] == [("long", qos["long"], SL.SUBMIT_CAP - 4, "gpu")]
    reserved = {"long": ("3-00:00:00", 2)}
    assert plan("QOS|long|10|6", limits=reserved)[0] == [("long", "3-00:00:00", 2, "gpu")]
    assert "full" in plan("QOS|long|10|8", limits=reserved)[1]
    ok("fill each QOS independently, retaining reserved slots and the fallback cap")

    for tasks in ([], [dict(ready, state="done")], [dict(ready, spec=dict(device="cpu"))],
                  [dict(ready, state="claimed", claim_confirmed=False)]):
        assert not plan(tasks=tasks)[0]
    assert not plan(paused=True)[0]
    ok("no job-count probe without work or while paused")
    for state in ("stale", "claimed"):
        work = [dict(ready, state=state, worker="486191")]
        assert plan("QOS|long|10|0", tasks=work, limits=reserved)[0] == [("long", "3-00:00:00", 8, "gpu")]
    ok("stale claims can run again and ongoing training keeps accumulating queue time")
    for counts, rc in (("QOS|long|10|0", 0), ("QOS|long|10|0\nQOS|normal|10|", 0), ("", 255)):
        subs, why, alerts = plan(counts, rc=rc)
        assert not subs and "cannot read" in why and alerts
    ok("a failed or incomplete count probe stops submission for this pass")


def idle_slots():
    t = lambda key, state, worker=None: dict(key=key, state=state, worker=worker)  # noqa: E731
    now = time.time()

    def idle(rs, drains=None, name="site-res"):
        return refill.idle(name, rs, drains or {}, now)
    rs = dict(jobs=[dict(name="site-res-gpu1", state="running"), dict(name="site-res-cpu", state="failed", id="8", rc=1)],
              taskq=dict(tasks=[t("a", proto.S_BUSY, "site-res-gpu1"), t("b", proto.S_FREE)]))
    assert idle(rs) == dict(gpu1=[], gpu0=[None], cpu=[None])
    assert idle(rs, {"site-res/gpu0": dict(why="w", until=None)}) == dict(gpu1=[], gpu0=[], cpu=[None])
    assert idle(dict(rs, jobs=None)) is None and idle(dict(rs, taskq=None)) is None
    assert idle(dict(rs, taskq=dict(rs["taskq"], paused=True))) is None
    assert idle(dict(rs, taskq=dict(tasks=rs["taskq"]["tasks"] + [dict(t("c", proto.S_DONE, "site-res-gpu0"), worker_held=True)])))["gpu0"] == []
    failed = dict(rs, jobs=rs["jobs"] + [dict(name="site-res-gpu0", state="failed", id="9", rc=1)])
    with patch.object(events, "retries", lambda *a: [time.time()]):
        assert idle(failed)["gpu0"] == []
    with patch.object(events, "retries", lambda *a: [0] * len(proto.WORKER_WAITS)):
        assert idle(failed)["gpu0"] == []
    with patch.object(events, "retries", lambda *a: [time.time() - 1e6]):
        assert idle(failed)["gpu0"] == [None]
    ok("refill.idle on a resident executor: a worker that runs or that plan would start, holding no task, has its slots free"
       " (no allocation end); a busy or drained one, or a failed one waiting for its restart or out of restarts, has none;"
       " unreadable jobs or queue, or a queue refusing claims: nothing known")
    live = dict(jobs=[dict(name="site-res-gpu1", state="running")], taskq=dict(tasks=[]))
    assert idle(live, {"site-res/gpu1": dict(why="offline", until=None)})["gpu1"] == []
    assert idle(live, {"site-res": dict(why="paused", until=None, by=proto.PAUSE_BY)}) == dict(gpu1=[], gpu0=[], cpu=[])
    assert idle(live, {"site-res/gpu1": dict(why="later", until=now + 300)})["gpu1"] == []
    ok("case 7: a drained or paused worker whose process still runs has no free slot, nor one drained until a known time")
    timed = {"site-res/gpu0": dict(why="w", until=now + 300), "site-res": dict(why="m", until=now + 900, value="soft")}
    assert refill.openings("site-res", timed, now) == dict(gpu1=now + 900, gpu0=now + 900, cpu=now + 900)
    assert refill.openings("site-res", {"site-res/gpu0": dict(why="w", until=now + 300)}, now) == dict(gpu1=now, gpu0=now + 300, cpu=now)
    window = {"site-res/gpu0": dict(why="window", until=now + 300, by=proto.WINDOW_BY), "site-res": dict(why="m", until=now + 100)}
    assert refill.openings("site-res", window, now) == dict(gpu1=now + 100, gpu0=now + 300, cpu=now + 100)
    assert refill.openings("site-res", window, now, windows=False)["gpu0"] == now + 100
    paused = dict(window, **{"site-res": dict(why="paused", until=None, by=proto.PAUSE_BY)})
    assert set(refill.openings("site-res", paused, now).values()) == {None}
    ok("refill.openings: a worker opens at the latest end of the drains on it or its machine, a window's own drain left out on"
       " request; a pause never opens by the clock")
    job = lambda jid, state="RUNNING", name="late-plover", el="1:00", q="long": [jid, name, state, el, q, "node"]  # noqa: E731
    rs = dict(squeue=[job("1"), job("2"), job("3", "PENDING"), job("4", name="other")],
              taskq=dict(tasks=[t("a", proto.S_BUSY, "1"), t("b", proto.S_FREE)]))
    with patch.dict(M.MACHINES["site-slurm"]["jobs"]["gpu"], qos={"long": "10:00:00", "open": "UNLIMITED"}):
        [end] = idle(rs, name="site-slurm")["gpu"]
        assert abs(end - (time.time() - 60 + 36000)) < 5, end
        assert idle(dict(rs, squeue=[job("1")]), name="site-slurm") == dict(gpu=[])
        assert idle(rs, {"site-slurm": dict(why="w", until=None)}, name="site-slurm") == dict(gpu=[])
        assert idle(dict(rs, squeue=None), name="site-slurm") is None
        assert idle(dict(rs, squeue=[job("2", q="open")]), name="site-slurm") == dict(gpu=[None])
        assert idle(dict(rs, squeue=[job("2", q="gone")]), name="site-slurm") == dict(gpu=[0])
        near = idle(dict(rs, squeue=[job("2", el="9:30:00")]), name="site-slurm")["gpu"][0]
        assert taskq.allocation_fits(end, proto.MIN_LEFT) and not taskq.allocation_fits(near, proto.MIN_LEFT)
    ok("refill.idle on a Slurm executor: free slots of our running worker jobs, each with its allocation end from the QOS limit (unlimited: none,"
       " unknown: 0); one near its time limit is no free slot for a task its worker would refuse (taskq.allocation_fits); a"
       " queued job, another's job or a drained executor gives none")


def main():
    ws = {w["name"]: w for w in M.workers("site-res")}
    w, w0, cw = ws["gpu1"], ws["gpu0"], ws["cpu"]

    # ---- machine table → workers ----
    assert list(ws) == ["gpu1", "gpu0", "cpu"] and [x["id"] for x in ws.values()] == ["site-res-gpu1", "site-res-gpu0", "site-res-cpu"]
    assert [x["kind"] for x in ws.values()] == ["gpu", "gpu", "cpu"] and cw["cpus"] == 8
    ok("mtab.workers: one worker per workers entry on a resident machine, named gpu<card> / cpu, id = <machine>-<name>")
    lab = M.MACHINES["site-res"]["label"]
    assert M.machine_of_jobtag(f"{w['id']}-20261107120001") == lab and M.machine_of_jobtag(cw["id"]) == lab
    ok("mtab.machine_of_jobtag: a resident worker's job name (worker id-time) and the worker id itself → that machine")
    sl = M.workers("site-slurm")
    assert [(x["id"], x["kind"]) for x in sl] == [("site-slurm-gpu", "gpu")]
    assert M.kinds("site-res") == ("gpu", "cpu") and M.kinds("site-slurm") == ("gpu",) and M.kinds("site-slurm2") == ("gpu",) \
        and M.kinds("hub") == () and M.workers("site-res", "cpu") == [cw]
    assert M.executors() == ["site-res", "site-slurm", "site-slurm2"] and not M.is_exec("hub")
    for broken in (dict(root=None), dict(scheduler="unknown")):
        with patch.dict(M.MACHINES["site-res"], broken):
            assert not M.is_exec("site-res") and not M.resident("site-res") and not M.workers("site-res")
            assert "site-res" not in M.names("resident") and "site-res" not in M.probed()
    ok("mtab.kinds / executors: resident reads workers, Slurm reads jobs; an executor has root and scheduler")

    # ---- resident ----
    argv = shlex.split(RS.worker_cmd("site-res", w))
    i = argv.index("--")
    assert len(argv) == i + 2 and argv[argv.index("--name") + 1] == w["id"], argv
    run = argv[i + 1]
    assert run.startswith(f"unset {' '.join(proto.HUB_ONLY_ENV)}; ") and run.endswith(f'exec bash "$REPO/{QR}/worker_start.sh"'), run
    assert f"TASKQ_MACHINE=site-res WORKER_ID={w['id']} WORKER_DEVICE=gpu CUDA_VISIBLE_DEVICES=1;" in run, run
    r0, rc = (shlex.split(RS.worker_cmd("site-res", x))[-1] for x in (w0, cw))
    assert "WORKER_DEVICE=gpu CUDA_VISIBLE_DEVICES=0;" in r0 and f"WORKER_ID={cw['id']} WORKER_DEVICE=cpu CUDA_VISIBLE_DEVICES='';" in rc, (r0, rc)
    assert not any(x in r0 + rc for x in ("TASKQ_SLOTS", "TASKQ_CPUS"))
    ok("resident.worker_cmd: the whole run as one argument after --, job named by worker id; the card 0 worker carries its own GPU; "
       "no slots or cpus (the worker reads them from the table); entry point worker_start.sh")
    assert RS.start_worker("site-res", Fake([("jobs.py start", (1, "boom\n"))]), w) == (False, "boom")
    ok("resident.start_worker: failure → (False, output)")
    resident()
    idle_slots()

    setup()
    machine_names()

    # ---- slurm ----
    old = M.MACHINES["site-slurm2"]["jobs"]
    try:
        M.MACHINES["site-slurm2"]["jobs"] = dict(old, gpu=dict(old["gpu"], qos={"long": ("3-00:00:00", 0), "normal": "1-00:00:00"}))
        pr = SL.probe(SL.qos_of("site-slurm2"))
        assert "for q in long normal;" in pr and "%o" not in pr and pr.count("squeue") == 1 and "-r" in pr and "PD" not in pr
        assert SL.parse("QOS|long|10|8\nQOS|normal||1\n") == {"long": (10, 8), "normal": (None, 1)}
        assert SL.parse("QOS|long|10|\nQOS|normal|10\n") == {}
        ok("one squeue count per QOS includes queued and running jobs and expands job arrays")
        assert SL.squeue("101|w|RUNNING|1:00|long|n1\n\n") == [["101", "w", "RUNNING", "1:00", "long", "n1"]]
        ok("slurm.squeue: split each line on |, skip blank lines")
        assert SL.parse_status("site-slurm2", "incomplete\n103|w||1:00|long|n2\n101|w|RUNNING|1:00|long|n1\n")["squeue"] == [
            ["101", "w", "RUNNING", "1:00", "long", "n1"]]
        ok("slurm scheduler status ignores incomplete rows without losing valid jobs")

        fake = Fake([("sbatch", (0, "4711\n"))])
        res = SL.start_workers("site-slurm2", [("long", "3-00:00:00", 2, "gpu")], fake)
        assert res == [dict(qos="long", time="3-00:00:00", n=2, kind="gpu", ids=["4711", "4711"], err=None)]
        jn = [re.search(r" -J (\S+) ", c) for c in fake.calls]
        assert all(jn) and all(re.fullmatch(r"[a-z]+-[a-z]+", x.group(1)) for x in jn), fake.calls
        names = {SL.jobname() for _ in range(50)}
        assert len(names) > 40 and all(re.fullmatch(r"[a-z]+-[a-z]+", x) for x in names)
        old_jn = M.MACHINES["site-slurm2"].get("job_names")
        M.MACHINES["site-slurm2"]["job_names"] = "star"
        try:
            fake = Fake([("sbatch", (0, "4712\n"))])
            SL.start_workers("site-slurm2", [("long", "1", 1, "gpu")], fake)
        finally:
            M.MACHINES["site-slurm2"].pop("job_names")
            if old_jn is not None:
                M.MACHINES["site-slurm2"]["job_names"] = old_jn
        stars = {SL.jobname("star") for _ in range(50)}
        assert re.fullmatch(r".* -J [a-z]+[1-9][0-9] .*", fake.calls[0]) and len(stars) > 40 \
            and all(re.fullmatch(r"[a-z]+[1-9][0-9]", x) for x in stars) and not names & stars
        ok("slurm.start_workers: a random name per job, each machine using its own set from the table's job_names (pair: <word>-<word>, star: <star><two digits>)")

        # run the submit command in bash for real (a fake sbatch records the args): ~ in the root expands over there, all options on the sbatch command line
        sh = fixture.tmpdir()
        fb = os.path.join(sh, "bin")
        os.makedirs(fb)
        with open(os.path.join(fb, "sbatch"), "w") as f:
            f.write('#!/bin/bash\nprintf "%s\\n" "$@" > "$HOME/sbatch.argv"\necho 4713\n')
        os.chmod(os.path.join(fb, "sbatch"), 0o755)
        env = dict(PATH=fb + ":/usr/bin:/bin", HOME=sh)
        for name, kind, want, slots in (("site-slurm", "gpu", ["--partition=gpu-a", "--gres=gpu:a:1"], None),
                                        ("site-slurm", "gpu", ["--partition=gpu-a", "--gres=gpu:1"], "no gres"),
                                        ("site-slurm2", "gpu", ["--partition=gpu-a", "--gres=gpu:a:1", "--cpus-per-task=30", "--mem=60G"], None),
                                        ("site-slurm2", "gpu", ["--partition=gpu-a", "--gres=gpu:a:1", "--cpus-per-task=30", "--mem=60G"], 2)):
            jobs = M.MACHINES[name]["jobs"]
            if slots == "no gres":
                M.MACHINES[name]["jobs"] = dict(jobs, gpu={k: v for k, v in jobs["gpu"].items() if k != "gres"})
                slots = None
            elif slots:
                M.MACHINES[name]["jobs"] = dict(jobs, **{kind: dict(jobs[kind], slots=slots)})
            try:
                r = subprocess.run(["bash", "-c", SL.submit_cmd(name, "long", "3-00:00:00", kind)], env=env, capture_output=True, text=True)
                wk = M.workers(name, kind)
            finally:
                M.MACHINES[name]["jobs"] = jobs
            a = open(os.path.join(sh, "sbatch.argv")).read().splitlines()
            R_ = os.path.join(sh, "q")
            logs = f"{R_}/{proto.ROOT['data']}/{proto.WORKER_LOGS}"
            assert r.returncode == 0 and r.stdout.strip() == "4713", r
            assert a[:2] == ["--parsable", "-J"] and "--qos=long" in a and "--time=3-00:00:00" in a and f"--chdir={R_}" in a, a
            assert f"--output={logs}/%x_%j.out" in a and os.path.isdir(logs), a
            assert f"--export=ALL,TASKQ_ROOT={R_},TASKQ_MACHINE={name}" in a and not any("TASKQ_SLOTS" in x for x in a), a
            assert all(x in a for x in want) and "--nodes=1" in a and a[-2:] == [f"{R_}/{proto.ROOT['current']}/{QR}/{f}" for f in ("worker.sbatch", "worker_start.sh")], a
            assert not any("slots" in x for x in a if x.startswith("--") and not x.startswith("--export=")), a
            assert [w["slots"] for w in wk] == [slots or 1], wk
        start = os.path.join(R_, proto.ROOT["current"], QR, "worker_start.sh")
        os.makedirs(os.path.dirname(start))
        with open(start, "w") as f:
            f.write('echo "started $0"\n')
        shutil.copy2(os.path.join(CORE, "queue", "worker.sbatch"), a[-2])
        r = subprocess.run(["bash", a[-2], a[-1]], env=env, capture_output=True, text=True)
        assert r.returncode == 0 and r.stdout.strip() == f"started {start}", r
        ok("slurm.submit_cmd: sbatch with the job script file (never --wrap): one node, partition, cards (gpu:1 unless the jobs entry says), cpus, "
           "memory (jobs), QOS, time limit, logs, TASKQ_ROOT and TASKQ_MACHINE on the command line; worker.sbatch starts worker_start.sh "
           "found through code/current only when the job starts; the log dir is created first")
        ok("slurm jobs entry slots: in mtab.workers (default 1), where the worker reads it; neither an sbatch option nor passed as TASKQ_SLOTS")
        fake = Fake([("sbatch", (1, "QOSMaxSubmitJobPerUserLimit"))])
        res = SL.start_workers("site-slurm2", [("long", "1", 3, "gpu"), ("normal", "1", 1, "gpu")], fake)
        assert [r["ids"] for r in res] == [[], []] and res[0]["err"] == "QOSMaxSubmitJobPerUserLimit" and len(fake.calls) == 2
        ok("slurm.start_workers: a submit error stops that QOS and moves on to the next")
        for missing in ("", "no receipt", "4712\n4713"):
            outputs = iter([(0, "4711;cluster-a\n", "warning"), (0, missing, "check scheduler"),
                            (0, "4811\n", "")])
            res = SL.start_workers("site-slurm2", [("long", "1", 5, "gpu"), ("normal", "1", 1, "gpu")],
                                   lambda _: next(outputs))
            assert res[0]["ids"] == ["4711;cluster-a"] and "submission not confirmed" in res[0]["err"], res
            assert res[1]["ids"] == ["4811"] and not res[1]["err"], res
        ok("slurm.start_workers: receipts come only from stdout; missing or ambiguous success keeps prior IDs and next QOS")
        assert not any(hasattr(SL, f) for f in ("ensure_workers", "jobs", "sbatch_cmd"))
        import refill
        tree = list(ast.walk(ast.parse(inspect.getsource(refill))))
        imported = {a.name for n in tree if isinstance(n, ast.Import) for a in n.names} | {n.module for n in tree if isinstance(n, ast.ImportFrom)}
        assert not imported & set(EX.TYPES), imported
        ok("refill imports no executor types")
        slurm_topup()
        slurm_job_ends()
        running = subprocess.CompletedProcess([], 0, "123|14:30:23|30|128G\n")
        stats = subprocess.CompletedProcess([], 0, "123.batch|cpu=4-13:21:27,energy=0,mem=15165440K,pages=100\n")
        with patch.object(SL.subprocess, "run", side_effect=[running, stats]):
            assert SL.job_usage() == {"123": dict(left=52223, cpus=30, mem_limit=131072, cpu_time=393687, mem_used=14810)}
        with patch.object(SL.subprocess, "run", side_effect=[running, subprocess.TimeoutExpired("sstat", 30)]):
            assert SL.job_usage() == {"123": dict(left=52223, cpus=30, mem_limit=131072)}
        ok("slurm.job_usage: batch CPU and memory, keeping time left and limits even when sstat times out")
    finally:
        M.MACHINES["site-slurm2"]["jobs"] = old

    # ---- remote ----
    assert R.q("~") == "~" and R.q("~/st/a b") == "~/'st/a b'" and R.q("/scr/x") == "/scr/x"
    r = M.MACHINES["site-slurm"]["root"]
    assert R.q(r).startswith("~/") and os.path.basename(os.path.expanduser("~")) not in R.q(r)
    ok("remote.q: a leading ~ is left for the other side to expand, no user name in the command")
    assert all(M.machine(n)["ready"] is not None for n in M.MACHINES)
    ok("mtab.machine fills defaults for every machine")
    print("all passed")


if __name__ == "__main__":
    main()

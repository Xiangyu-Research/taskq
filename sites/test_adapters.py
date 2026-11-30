#!/usr/bin/env python3
"""Tests for sites/resident.py, slurm.py, remote.py, mtab.py (workers) and queue/setup.sh (taskq site setup): resident workers
really start, stop and get lost as jobs; Slurm parsing and submit commands from fake outputs; setup.sh and gpu_log.sh's single
instance really run with fake crontab, ssh and nvidia-smi."""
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

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import remote as R  # noqa: E402
import resident as RS  # noqa: E402
import slurm as SL  # noqa: E402
import mtab as M  # noqa: E402
import executors as EX  # noqa: E402
import cfg  # noqa: E402
import proto  # noqa: E402
import jobs as J  # noqa: E402
QR = cfg.bundle_rel("queue")  # queue/ of the scheduler code in the bundle (always scripts/taskq/queue)
CORE = os.path.dirname(HERE)


def ok(msg):
    print(f"PASS:{msg}")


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
if [[ $1 == -l ]]; then [[ -f $f ]] && cat "$f"; elif [[ $1 == - ]]; then cat > "$f.new" && mv "$f.new" "$f"; fi
"""
# fake ssh: record the args, run the command here (swapping the bundle's core for this checkout)
FAKE_SSH = """#!/bin/bash
printf "%s\\n" "$@" > "$HOME/ssh.argv"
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
    os.makedirs(os.path.join(home, "auto", "demo", ".git"))  # the hub's repo: already cloned
    for name, text in (("crontab", FAKE_CRONTAB), ("ssh", FAKE_SSH), ("fake-bundle", FAKE_BUNDLE), ("nvidia-smi", FAKE_NVIDIA_SMI)):
        with open(os.path.join(fb, name), "w") as f:
            f.write(text)
        os.chmod(os.path.join(fb, name), 0o755)
    base = dict(os.environ, HOME=home, PATH=fb + os.pathsep + os.environ["PATH"], TASKQ_REPO=CORE,
                SETUP_CODE=M.code("site-res") + "/" + proto.BUNDLE_CORE, SETUP_CORE=CORE, TASKQ_TEST_SETUP_BUNDLE=os.path.join(fb, "fake-bundle"))

    def run(me, *args, crontab=None, config=None, project=None, **env):
        for x in ("crontab.txt", "ssh.argv", "bundle.argv"):
            if os.path.exists(os.path.join(home, x)):
                os.remove(os.path.join(home, x))
        if crontab is not None:
            with open(os.path.join(home, "crontab.txt"), "w") as f:
                f.write(crontab)
        e = dict(base, TASKQ_MACHINE=me, **({"TASKQ_CONFIG": config} if config else {}), **({"TASKQ_PROJECT": project} if project else {}), **env)
        r = subprocess.run(["bash", os.path.join(CORE, "queue", "setup.sh"), *args], env=e, capture_output=True, text=True, timeout=120)
        cron = open(os.path.join(home, "crontab.txt")).read() if os.path.exists(os.path.join(home, "crontab.txt")) else ""
        return r, cron

    def clock(me):
        with open(os.path.join(home, ".config", "taskq", f"agent-{me}.clock.json")) as f:
            return json.load(f)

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

    ag = os.path.join(home, ".local", "share", "taskq", "agent.py")  # an installed agent (ensure: already running)
    os.makedirs(os.path.dirname(ag))
    with open(ag, "w") as f:
        f.write("import sys\nsys.exit(0)\n")
    old_cron = ("MAILTO=x\n0 3 * * * /usr/bin/backup.sh\n"
                "@reboot /usr/bin/python3 /old/agent.py ensure hub > /dev/null 2>&1 # taskq-agent hub\n"
                "*/10 * * * * /usr/bin/python3 /old/agent.py ensure hub > /dev/null 2>&1 # taskq-agent hub\n")  # the agent's lines + someone else's

    r, cron = run("hub", crontab=old_cron)
    assert r.returncode == 0, r.stdout + r.stderr
    c = clock("hub")
    assert c == [[t, f"bash {home}/auto/demo/bin/loop.sh {sub}"] for t, sub in cfg.setting("cron")], c
    assert cron.splitlines() == ["MAILTO=x", "0 3 * * * /usr/bin/backup.sh"] and "its clock runs under taskq hub run" in r.stdout, (cron, r.stdout)
    ok("site setup (the hub, no gpu_log): the cron setting goes into its clock (run by taskq hub run), no @reboot entry, no agent "
       "is started there; crontab loses the agent's lines, keeps others")

    r, cron = run("site-res", crontab="MAILTO=x\n")
    lines = cron.splitlines()
    assert r.returncode == 0 and lines[0] == "MAILTO=x" and len(lines) == 2 and lines[1].startswith("* * * * * ") \
        and f"{ag} ensure site-res" in lines[1] and lines[1].endswith("# taskq-agent site-res"), (r.stderr, lines)
    ok("site setup (an executor with the agent installed, without agent in the table): crontab gets the agent's one line every minute, "
       "which runs its clock")

    os.remove(os.path.join(home, ".config", "taskq", "agent-site-res.clock.json"))
    r, cron = run("hub", "site-res")
    assert r.returncode == 0, r.stdout + r.stderr
    a = open(os.path.join(home, "ssh.argv")).read().splitlines()
    assert a[0] == "fake-res-host" and "TASKQ_MACHINE='site-res'" in a[1] and "SETUP_GPU_LOG='1'" in a[1] \
        and f"{M.code('site-res')}/{QR}/setup.sh" in a[1], a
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
    finally:
        M.MACHINES["hub"]["label"] = old
    ok("machine_name.key: a key stays, a label (any case) gives the key; an unknown or ambiguous label comes back as typed")


FAKE_SQUEUE = """#!/bin/bash
[[ -n ${FAKE_FAIL:-} ]] && { echo down >&2; exit 1; }
echo "$*" > "$HOME/squeue.argv"
cat "$HOME/squeue.txt"
"""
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
        M.machine = lambda name: dict(self.old(name), root=self.shown + "/", conda=None) if name == "site-res" else self.old(name)

    def __exit__(self, *_):
        M.machine = self.old


def resident():
    """A resident worker for real: started as a job through worker_cmd, run by bash as the other side does, with a fake
    worker_start.sh; read back with read_status / parse_status; stopped with stop_worker; lost; started twice; the digest."""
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

            every, dig = RS.digest_cmd("site-res")
            d1, d2 = run(dig), run(dig)
            assert every == proto.WATCH_EVERY and d1 == d2 == (0, f"1 {w['id']} running\n"), (d1, d2)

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
            assert RS.stop_worker("site-res", run, w) == (False, f"jobs.py: nothing running for {w['id']}")
            d3 = run(dig)
            assert d3[0] == 0 and d3 != d1 and f"1 {w['id']} stopped\n" in d3[1], d3
            ok("resident.stop_worker: SIGTERM reaches the worker, which exits 0, and its job is stopped; stopping again is not ok "
               "(nothing runs); the digest changes when a job ends and stays the same while nothing changes")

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


def digests():
    """digest_cmd: the squeue counts the agent's watch hashes stay the same while nothing changes and change with a job; run for
    real in bash with a fake squeue (the resident one runs in resident())."""
    home = fixture.tmpdir()
    os.makedirs(os.path.join(home, "sbin"))
    with open(os.path.join(home, ".bashrc"), "w") as f:
        f.write('export PATH="$HOME/sbin:$PATH"\n')
    with open(os.path.join(home, "sbin", "squeue"), "w") as f:
        f.write(FAKE_SQUEUE)
    os.chmod(os.path.join(home, "sbin", "squeue"), 0o755)

    def run(cmd, **env):
        r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, env=dict(os.environ, HOME=home, USER="u1", **env))
        return r.returncode, r.stdout

    every, cmd = SL.digest_cmd("site-slurm")
    assert every == proto.WATCH_SCHED_EVERY and cmd.count("squeue ") == 1 and "%o" in cmd
    cur = f"/home/u1/q/code/current/{QR}"
    with open(os.path.join(home, "squeue.txt"), "w") as f:
        f.write(f"RUNNING|{cur}/worker.sbatch\nPENDING|{cur}/worker.sbatch\nRUNNING|/home/u1/q/code/b1/{QR}/worker.sbatch\n"
                f"RUNNING|{cur}/cpu_worker.sbatch\nRUNNING|bash -c sleep|9\nPENDING|{cur}/worker.sbatch.bak\n")
    rc, out = run(cmd)
    assert rc == 0 and out == "J cpu RUNNING 1\nJ gpu PENDING 1\nJ gpu RUNNING 2\nJ other PENDING 1\nJ other RUNNING 1\n", out
    assert open(os.path.join(home, "squeue.argv")).read().split()[:3] == ["-h", "-u", "u1"]
    assert run(cmd, FAKE_FAIL="1")[0] == 1
    ok("slurm.digest_cmd: every WATCH_SCHED_EVERY, one squeue -h -u $USER found through ~/.bashrc: sorted J <kind> <state> <count>, kind "
       "from the submitted script (FILES), other jobs as other; squeue failing exits 1, not read as no jobs")
    for name in M.MACHINES:
        mod = EX.of(name)
        assert mod is None or mod.digest_cmd(name) is None or isinstance(mod.digest_cmd(name)[1], str)
    ok("digest_cmd: every executor in the table gives (every, command) or None")


def main():
    ws = {w["name"]: w for w in M.workers("site-res")}
    w, w0, cw = ws["gpu1"], ws["gpu0"], ws["cpu"]

    # ---- machine table → workers ----
    assert list(ws) == ["gpu1", "gpu0", "cpu"] and [x["id"] for x in ws.values()] == ["site-res-gpu1", "site-res-gpu0", "site-res-cpu"]
    assert [x["kind"] for x in ws.values()] == ["gpu", "gpu", "cpu"] and w0["idle"] == 60 and cw["cpus"] == 8
    ok("mtab.workers: one worker per workers entry on a resident machine, named gpu<card> / cpu, id = <machine>-<name>")
    lab = M.MACHINES["site-res"]["label"]
    assert M.machine_of_jobtag(f"{w['id']}-20261107120001") == lab and M.machine_of_jobtag(cw["id"]) == lab
    ok("mtab.machine_of_jobtag: a resident worker's job name (worker id-time) and the worker id itself → that machine")
    sl = M.workers("site-slurm")
    assert [(x["id"], x["kind"]) for x in sl] == [("site-slurm-gpu", "gpu"), ("site-slurm-cpu", "cpu")]
    assert M.kinds("site-res") == ("gpu", "cpu") and M.kinds("site-slurm") == ("gpu", "cpu") and M.kinds("site-slurm2") == ("gpu",) \
        and M.kinds("hub") == () and M.workers("site-res", "cpu") == [cw]
    assert M.executors() == ["site-res", "site-slurm", "site-slurm2"] and not M.is_exec("hub")
    ok("mtab.kinds / executors: resident reads workers, Slurm reads jobs; an executor has root and scheduler")

    # ---- resident ----
    argv = shlex.split(RS.worker_cmd("site-res", w))
    i = argv.index("--")
    assert len(argv) == i + 2 and argv[argv.index("--name") + 1] == w["id"], argv
    run = argv[i + 1]
    assert run.startswith(f"unset {' '.join(proto.HUB_ONLY_ENV)}; ") and run.endswith(f'exec bash "$REPO/{QR}/worker_start.sh"'), run
    assert f"TASKQ_MACHINE=site-res WORKER_ID={w['id']} WORKER_DEVICE=gpu CUDA_VISIBLE_DEVICES=1;" in run, run
    r0, rc = (shlex.split(RS.worker_cmd("site-res", x))[-1] for x in (w0, cw))
    assert "CUDA_VISIBLE_DEVICES=0 TASK_GPU_IDLE=60;" in r0 and f"WORKER_ID={cw['id']} WORKER_DEVICE=cpu CUDA_VISIBLE_DEVICES='';" in rc, (r0, rc)
    assert not any(x in r0 + rc for x in ("TASKQ_SLOTS", "TASKQ_CPUS"))
    ok("resident.worker_cmd: the whole run as one argument after --, job named by worker id; the card 0 worker carries its own GPU "
       "rules; no slots or cpus (the worker reads them from the table); entry point worker_start.sh")
    assert RS.start_worker("site-res", Fake([("jobs.py start", (1, "boom\n"))]), w) == (False, "boom")
    ok("resident.start_worker: failure → (False, output)")
    resident()

    setup()
    machine_names()
    digests()

    # ---- slurm ----
    old = M.MACHINES["site-slurm2"]["jobs"]
    try:
        M.MACHINES["site-slurm2"]["jobs"] = dict(old, gpu=dict(old["gpu"], qos={"long": ("3-00:00:00", 0), "normal": "1-00:00:00"}))
        pr = SL.probe("site-slurm2")
        assert "for q in long normal;" in pr and "CPU|" not in pr
        st = SL.status("site-slurm2", Fake([("sacctmgr", (0, "QOS|long|10|8|1\nQOS|normal||1|0\n"))]))
        assert st == dict(counts={"long": (10, 8, 1), "normal": (None, 1, 0)}, cpu=None, free=None), st
        assert SL.status("site-slurm2", Fake([("sacctmgr", (255, "ssh"))])) is None
        assert SL.parse("QOS|long|10||0\nCPU|2\nALL|10|7\n") == dict(counts={}, cpu=2, free=3)
        ok("slurm.status / parse: each QOS's limit, job count and queued count; the CPU and ALL lines; unreadable → None")
        assert SL.squeue("101|w|RUNNING|1:00|long|n1\n\n") == [["101", "w", "RUNNING", "1:00", "long", "n1"]]
        ok("slurm.squeue: split each line on |, skip blank lines")

        qos = SL.qos_of("site-slurm2")["gpu"]
        assert SL.distribute(qos, st["counts"], 5, "gpu") == [("long", "3-00:00:00", 2, "gpu"), ("normal", "1-00:00:00", 3, "gpu")]
        assert SL.distribute(qos, st["counts"], 1, "gpu") == [("long", "3-00:00:00", 1, "gpu")]
        ok("slurm.distribute: in QOS order, each up to its own limit (SUBMIT_CAP when unreadable), never more than asked")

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
                                        ("site-slurm", "cpu", ["--partition=cpu-b"], None),
                                        ("site-slurm2", "gpu", ["--partition=gpu-a", "--gres=gpu:a:1", "--cpus-per-task=30", "--mem=60G"], None),
                                        ("site-slurm2", "gpu", ["--partition=gpu-a", "--gres=gpu:a:1", "--cpus-per-task=30", "--mem=60G"], 2)):
            jobs = M.MACHINES[name]["jobs"]
            if slots:
                M.MACHINES[name]["jobs"] = dict(jobs, **{kind: dict(jobs[kind], slots=slots)})
            try:
                r = subprocess.run(["bash", "-c", SL.submit_cmd(name, "long", "3-00:00:00", kind)], env=env, capture_output=True, text=True)
                wk = M.workers(name, kind)
            finally:
                M.MACHINES[name]["jobs"] = jobs
            a = open(os.path.join(sh, "sbatch.argv")).read().splitlines()
            R_ = os.path.join(sh, "q")
            cur = f"{R_}/{proto.ROOT['current']}"
            logs = f"{R_}/{proto.ROOT['data']}/{proto.WORKER_LOGS}"
            assert r.returncode == 0 and r.stdout.strip() == "4713", r
            assert a[:2] == ["--parsable", "-J"] and "--qos=long" in a and "--time=3-00:00:00" in a and f"--chdir={R_}" in a, a
            assert f"--output={logs}/%x_%j.out" in a and os.path.isdir(logs), a
            assert f"--export=ALL,TASKQ_ROOT={R_},TASKQ_MACHINE={name}" in a and not any("TASKQ_SLOTS" in x for x in a), a
            assert all(x in a for x in want) and a[-2:] == [f"{cur}/{QR}/{SL.FILES[kind]}", f"{cur}/{QR}/worker_start.sh"], a
            assert not any("slots" in x for x in a if x.startswith("--") and not x.startswith("--export=")), a
            assert [w["slots"] for w in wk] == [slots or 1], wk
        ok("slurm.submit_cmd: submits the core's fixed worker.sbatch / cpu_worker.sbatch, partition, cards, cpus, memory (jobs), QOS, time limit, logs, "
           "TASKQ_ROOT and TASKQ_MACHINE on the command line; worker_start.sh is found through code/current only when the job starts; "
           "the log dir is created first")
        ok("slurm jobs entry slots: in mtab.workers (default 1), where the worker reads it; neither an sbatch option nor passed as TASKQ_SLOTS")
        assert SL.kind_of(f"/home/user/a/q/code/current/{QR}/worker.sbatch") == "gpu" and SL.kind_of("cpu_worker.sbatch") == "cpu" \
            and SL.kind_of("/bin/sh") is None and SL.kind_of("/x/worker.sbatch.bak") is None and SL.kind_of(None) is None
        pr = SL.probe("site-slurm")
        assert "-n " not in pr and "%o" in pr and "cpu_worker[.]sbatch" in pr
        ok("slurm.kind_of / probe: workers are told apart by the submitted script, not by job name")
        fake = Fake([("sbatch", (1, "QOSMaxSubmitJobPerUserLimit"))])
        res = SL.start_workers("site-slurm2", [("long", "1", 3, "gpu"), ("normal", "1", 1, "gpu")], fake)
        assert [r["ids"] for r in res] == [[], []] and res[0]["err"] == "QOSMaxSubmitJobPerUserLimit" and len(fake.calls) == 2
        ok("slurm.start_workers: a submit error stops that QOS and moves on to the next")
        assert not any(hasattr(SL, f) for f in ("ensure_workers", "jobs", "sbatch_cmd"))
        assert "refill.slurm_plan(" in inspect.getsource(SL.plan) and "refill.resident_plan(" in inspect.getsource(RS.plan)
        ok("how many to start is computed only in refill (resident_plan, slurm_plan); the types' plan reads state and calls it")
    finally:
        M.MACHINES["site-slurm2"]["jobs"] = old

    # ---- remote ----
    assert R.q("~") == "~" and R.q("~/st/a b") == "~/'st/a b'" and R.q("/scr/x") == "/scr/x"
    r = M.MACHINES["site-slurm"]["root"]
    assert R.q(r).startswith("~/") and os.path.basename(os.path.expanduser("~")) not in R.q(r)
    ok("remote.q: a leading ~ is left for the other side to expand, no user name in the command")
    assert all(R.conf(n) == M.machine(n) and R.conf(n)["ready"] is not None for n in M.MACHINES)
    ok("remote.conf: every machine in the table is found, defaults filled in")
    print("all passed")


if __name__ == "__main__":
    main()

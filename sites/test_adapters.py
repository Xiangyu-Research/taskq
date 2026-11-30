#!/usr/bin/env python3
"""Tests for sites/pueue.py, slurm.py, remote.py, mtab.py (workers and groups) and queue/setup.sh (taskq site setup):
fake outputs, checking the parsing and the start / top-up commands; setup.sh really runs with fake pueue, crontab and ssh."""
import inspect
import json
import os
import re
import shlex
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import remote as R  # noqa: E402
import pueue as PQ  # noqa: E402
import slurm as SL  # noqa: E402
import mtab as M  # noqa: E402
import executors as EX  # noqa: E402
import cfg  # noqa: E402
import proto  # noqa: E402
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


def pueue_json(*tasks):
    return json.dumps(dict(tasks={str(i): dict(group=g, label=lbl, status=st) for i, g, lbl, st in tasks}))


FAKE_PUEUE = """#!/bin/bash
echo "$*" >> "$HOME/pueue.log"
case "$1 ${2:-}" in
    "group --json") cat "$HOME/groups.json" ;;
    "status --json") echo '{"tasks": {}}' ;;
esac
"""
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


def setup():
    """taskq site setup (queue/setup.sh): create all groups for the whole machine, set the concurrency, leave other groups
    alone; also set up the hub (core group, manual_groups); with a name, ssh over and run setup.sh from that bundle with
    TASKQ_MACHINE and the computed groups."""
    home = fixture.tmpdir()
    fb = os.path.join(home, "fakebin")
    os.makedirs(os.path.join(home, ".local", "bin"))
    os.makedirs(fb)
    os.makedirs(os.path.join(home, "auto", "demo", ".git"))  # the hub's repo: already cloned
    for path, text in ((os.path.join(home, ".local", "bin", "pueue"), FAKE_PUEUE), (os.path.join(fb, "crontab"), FAKE_CRONTAB),
                       (os.path.join(fb, "ssh"), FAKE_SSH), (os.path.join(fb, "fake-bundle"), FAKE_BUNDLE)):
        with open(path, "w") as f:
            f.write(text)
        os.chmod(path, 0o755)

    def run(me, *args, crontab=None, config=None, project=None):
        for x in ("pueue.log", "crontab.txt", "ssh.argv", "bundle.argv"):
            if os.path.exists(os.path.join(home, x)):
                os.remove(os.path.join(home, x))
        if crontab is not None:
            with open(os.path.join(home, "crontab.txt"), "w") as f:
                f.write(crontab)
        with open(os.path.join(home, "groups.json"), "w") as f:
            json.dump({"default": {}, "gpu1": {}, "other": {}}, f)  # gpu1 exists already; other was made by hand
        env = dict(os.environ, HOME=home, PATH=fb + os.pathsep + os.environ["PATH"], TASKQ_MACHINE=me, TASKQ_REPO=CORE,
                   TASKQ_STATE=os.path.join(home, "state"),  # the boot log goes here, not under the table's root (not writable on a test machine)
                   SETUP_CODE=M.code("site-pueue") + "/" + proto.BUNDLE_CORE, SETUP_CORE=CORE, TASKQ_TEST_SETUP_BUNDLE=os.path.join(fb, "fake-bundle"),
                   **({"TASKQ_CONFIG": config} if config else {}), **({"TASKQ_PROJECT": project} if project else {}))
        r = subprocess.run(["bash", os.path.join(CORE, "queue", "setup.sh"), *args], env=env, capture_output=True, text=True, timeout=120)
        log = open(os.path.join(home, "pueue.log")).read().splitlines() if os.path.exists(os.path.join(home, "pueue.log")) else []
        cron = open(os.path.join(home, "crontab.txt")).read() if os.path.exists(os.path.join(home, "crontab.txt")) else ""
        return r, log, cron

    def clock(me):
        with open(os.path.join(home, ".config", "taskq", f"agent-{me}.clock.json")) as f:
            return json.load(f)

    r, log, cron = run("site-pueue")
    assert r.returncode == 0, r.stdout + r.stderr
    par = [x for x in log if x.startswith("parallel ")]
    assert par == ["parallel -g gpu1 1", "parallel -g gpu0 1", "parallel -g cpu 1", f"parallel -g {proto.IO_GROUP} 0"], log
    assert [x for x in log if x.startswith("group add")] == ["group add gpu0", "group add cpu", f"group add {proto.IO_GROUP}"], log
    assert not any("remove" in x for x in log), log
    c = clock("site-pueue")
    assert len(c) == 1 and c[0][0] == "@reboot" and "--gpu-log" in c[0][1] and not cron.strip(), (c, cron)
    assert c[0][1].startswith("TASKQ_MACHINE=site-pueue "), c
    assert "no agent installed" in r.stderr, r.stderr
    ok("site setup (this machine): all worker groups plus the core group, existing ones only get their concurrency; other groups (other) "
       "are left alone; the boot step (with --gpu-log, naming its machine) goes into the agent clock, not crontab; says when no agent is installed")

    ag = os.path.join(home, ".local", "share", "taskq", "agent.py")  # an installed agent (ensure: already running)
    os.makedirs(os.path.dirname(ag))
    with open(ag, "w") as f:
        f.write("import sys\nsys.exit(0)\n")
    old_cron = ("MAILTO=x\n0 3 * * * /usr/bin/backup.sh\n"
                "@reboot /usr/bin/python3 /old/agent.py ensure hub > /dev/null 2>&1 # taskq-agent hub\n"
                "*/10 * * * * /usr/bin/python3 /old/agent.py ensure hub > /dev/null 2>&1 # taskq-agent hub\n")  # the agent's lines + someone else's

    r, log, cron = run("hub", crontab=old_cron)
    assert r.returncode == 0, r.stdout + r.stderr
    assert [x for x in log if x.startswith("parallel ")] == [f"parallel -g {proto.IO_GROUP} 0", "parallel -g gpu 1"], log
    assert not any("remove" in x for x in log), log
    c = clock("hub")
    assert c[0][0] == "@reboot" and "--gpu-log" not in c[0][1] and c[1:] == [[t, f"bash {home}/auto/demo/bin/loop.sh {sub}"]
                                                                            for t, sub in cfg.setting("cron")], c
    assert cron.splitlines() == ["MAILTO=x", "0 3 * * * /usr/bin/backup.sh"] and "its clock runs under taskq hub run" in r.stdout, (cron, r.stdout)
    ok("site setup (the hub, no scheduler): creates the core group and manual_groups; the boot step and the cron setting go into its "
       "clock (run by taskq hub run), no agent is started there; crontab loses the agent's lines, keeps others")

    r, _, cron = run("site-pueue", crontab="MAILTO=x\n")
    lines = cron.splitlines()
    assert r.returncode == 0 and lines[0] == "MAILTO=x" and len(lines) == 2 and lines[1].startswith("* * * * * ") \
        and f"{ag} ensure site-pueue" in lines[1] and lines[1].endswith("# taskq-agent site-pueue"), (r.stderr, lines)
    ok("site setup (an executor with the agent installed, without agent in the table): crontab gets the agent's one line every minute, "
       "which runs its clock")

    r, log, cron = run("hub", "site-pueue")
    assert r.returncode == 0, r.stdout + r.stderr
    a = open(os.path.join(home, "ssh.argv")).read().splitlines()
    assert a[0] == "fake-pueue-host" and "TASKQ_MACHINE='site-pueue'" in a[1] \
        and f"SETUP_GROUPS='gpu1:1 gpu0:1 cpu:1 {proto.IO_GROUP}:0 '" in a[1] and f"{M.code('site-pueue')}/{QR}/setup.sh" in a[1], a
    assert [x for x in log if x.startswith("parallel ")][-1] == f"parallel -g {proto.IO_GROUP} 0" and not any("remove" in x for x in log), log
    ok("site setup <name>: ssh over and run setup.sh from that bundle with TASKQ_MACHINE and the groups the hub computed; groups are not removed there either")
    bundled = open(os.path.join(home, "bundle.argv")).read().split()
    assert bundled == ["site-pueue"] and "site-pueue switched to code b2" in r.stdout, (bundled, r.stdout)
    open(os.path.join(home, "bundle.same"), "w").close()
    r, _, _ = run("hub", "site-pueue")
    assert r.returncode == 0 and "unchanged" not in r.stdout and os.path.exists(os.path.join(home, "ssh.argv")), r.stdout + r.stderr
    os.remove(os.path.join(home, "bundle.same"))
    ok("site setup <name>: brings that machine's bundle up to date before running setup.sh there and says when it switched "
       "(so the clock and groups come from this core and the current settings)")
    open(os.path.join(home, "bundle.fail"), "w").close()
    r, _, _ = run("hub", "site-pueue")
    os.remove(os.path.join(home, "bundle.fail"))
    assert r.returncode == 1 and not os.path.exists(os.path.join(home, "ssh.argv")) and "unreachable" in r.stderr \
        and "site-pueue not set up" in r.stderr, r.stdout + r.stderr
    ok("site setup <name>: a bundle that cannot be brought up to date stops it there (nothing written from an old bundle) and says why")

    cc = os.path.join(home, "config2")
    shutil.copytree(fixture.CONFIG, cc)
    with open(os.path.join(cc, "machines.py")) as f:
        mt = f.read().replace('scheduler="pueue", root=WS1_ROOT,', 'scheduler="pueue", root=WS1_ROOT, repo="~/auto/demo",', 1)
    with open(os.path.join(cc, "machines.py"), "w") as f:
        f.write(mt)
    pd = os.path.join(home, "project")
    os.makedirs(pd)
    for n in os.listdir(fixture.FIX):
        if n != ".taskq.toml":
            os.symlink(os.path.join(fixture.FIX, n), os.path.join(pd, n))
    with open(os.path.join(fixture.FIX, ".taskq.toml")) as f:
        pt = re.sub(r"^cron = \[(.*)\]$", r'cron = [\1, ["0 * * * *", "reg", "site-pueue"]]', f.read(), count=1, flags=re.M)
    with open(os.path.join(pd, ".taskq.toml"), "w") as f:
        f.write(pt)
    r, _, _ = run("site-pueue", config=cc, project=pd)
    assert r.returncode == 0, r.stdout + r.stderr
    c = clock("site-pueue")
    assert c[0][0] == "@reboot" and c[1:] == [["0 * * * *", f"bash {home}/auto/demo/bin/loop.sh reg"]], c
    r, _, _ = run("hub", config=cc, project=pd)
    assert r.returncode == 0 and not any(x[1].endswith(" reg") for x in clock("hub")) and len(clock("hub")) == 1 + len(cfg.setting("cron")), clock("hub")
    ok("site setup: a cron entry naming a machine goes into that machine's clock, calling entry in its repo, and not into the hub's")

    r, log, _ = run("site-slurm")
    assert r.returncode == 1 and "has no pueue groups" in r.stderr and not log, (r.returncode, r.stderr, log)
    r, _, _ = run("hub", "NOPE")
    assert r.returncode == proto.EXIT["gone"] and "no NOPE in the machine table" in r.stderr, r
    ok("site setup: a machine with no pueue groups (Slurm) → exit 1 and pueue untouched; a name not in the table → exit EXIT['gone']")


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


FAKE_SCHED = """#!/bin/bash
[[ -n ${FAKE_FAIL:-} ]] && { echo down >&2; exit 1; }
n=$(cat "$HOME/n" 2> /dev/null || echo 0); echo $((n + 1)) > "$HOME/n"
[[ $(basename "$0") == squeue ]] && { echo "$*" > "$HOME/squeue.argv"; cat "$HOME/squeue.txt"; exit 0; }
python3 -c 'import json, sys; d = json.load(open(sys.argv[1])); n = int(sys.argv[2])
for t in d["tasks"].values():
    t["envs"] = dict(sorted(t["envs"].items(), reverse=n % 2 == 1))
print(json.dumps(d))' "$HOME/status.json" "$n"
"""


def digests():
    """digest_cmd: the pueue status and the squeue counts the agent's watch hashes stay the same while nothing changes (pueue
    writes its maps in a new order on each call) and change with a task or job; run for real in bash with fake pueue and squeue."""
    home = fixture.tmpdir()
    os.makedirs(os.path.join(home, ".local", "bin"))
    os.makedirs(os.path.join(home, "sbin"))
    with open(os.path.join(home, ".bashrc"), "w") as f:
        f.write('export PATH="$HOME/sbin:$PATH"\n')
    for path in (os.path.join(home, ".local", "bin", "pueue"), os.path.join(home, "sbin", "squeue")):
        with open(path, "w") as f:
            f.write(FAKE_SCHED)
        os.chmod(path, 0o755)

    def run(cmd, **env):
        r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, env=dict(os.environ, HOME=home, USER="u1", **env))
        return r.returncode, r.stdout

    every, cmd = PQ.digest_cmd("site-pueue")
    assert every == proto.WATCH_EVERY and cmd.startswith("~/.local/bin/pueue status --json")
    task = dict(id=0, group="gpu1", label="worker:site-pueue-gpu1", envs={"A": "1", "B": "2", "C": "3"},
                status={"Running": {"enqueued_at": "t0", "start": "t1"}})
    with open(os.path.join(home, "status.json"), "w") as f:
        json.dump(dict(tasks={"0": task}, groups={"gpu1": dict(status="Running", parallel_tasks=1)}), f)
    a, b = run(cmd), run(cmd)
    assert a[0] == 0 and a == b and json.loads(a[1])["tasks"]["0"]["status"] == task["status"] and "envs" not in a[1], (a, b)
    task["status"] = {"Done": {"enqueued_at": "t0", "start": "t1", "end": "t2", "result": "Success"}}
    with open(os.path.join(home, "status.json"), "w") as f:
        json.dump(dict(tasks={"0": task}, groups={"gpu1": dict(status="Running", parallel_tasks=1)}), f)
    c = run(cmd)
    assert c[0] == 0 and c != a and run(cmd, FAKE_FAIL="1")[0] != 0, c
    ok("pueue.digest_cmd: every WATCH_EVERY, the table's pueue (a leading ~ left to the shell) status --json, keys sorted and envs dropped: "
       "the same output while nothing changes, another when a task ends, non-zero exit when pueue fails")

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
    ws = {w["name"]: w for w in M.workers("site-pueue")}
    w, w0, cw = ws["gpu1"], ws["gpu0"], ws["cpu"]
    wl = f"worker:{w['id']}"

    # ---- machine table → workers, groups ----
    assert list(ws) == ["gpu1", "gpu0", "cpu"] and [x["id"] for x in ws.values()] == ["site-pueue-gpu1", "site-pueue-gpu0", "site-pueue-cpu"]
    assert [x["group"] for x in ws.values()] == ["gpu1", "gpu0", "cpu"] and [x["kind"] for x in ws.values()] == ["gpu", "gpu", "cpu"]
    assert w0["idle"] == 60 and cw["cpus"] == 8
    ok("mtab.workers: one worker per workers entry on a pueue machine, named gpu<card> / cpu, id = <machine>-<name>, group of the same name (computed, not written by hand)")
    lab = M.MACHINES["site-pueue"]["label"]
    assert M.machine_of_jobtag(f"{w['id']}-20261107120001") == lab and M.machine_of_jobtag(cw["id"]) == lab
    ok("mtab.machine_of_jobtag: a resident worker's job name (worker id-time) and the worker id itself → that machine")
    assert M.groups("site-pueue") == {"gpu1": (1, "1", {}), "gpu0": (1, "0", {}), "cpu": (1, None, {}), proto.IO_GROUP: (0, None, {})}
    assert M.groups("hub") == {proto.IO_GROUP: (0, None, {}), "gpu": (1, "0", {"TASK_WAIT_GPU": "600"})}
    assert M.groups("site-slurm") == {} and M.groups("site-slurm2") == {}
    ok("mtab.groups: all groups of a machine = one per worker, the core group on pueue machines / hub / store, manual_groups; Slurm machines have none")
    sl = M.workers("site-slurm")
    assert [(x["id"], x["kind"], x["group"]) for x in sl] == [("site-slurm-gpu", "gpu", None), ("site-slurm-cpu", "cpu", None)]
    assert M.kinds("site-pueue") == ("gpu", "cpu") and M.kinds("site-slurm") == ("gpu", "cpu") and M.kinds("site-slurm2") == ("gpu",) \
        and M.kinds("hub") == () and M.workers("site-pueue", "cpu") == [cw]
    assert M.executors() == ["site-pueue", "site-slurm", "site-slurm2"] and not M.is_exec("hub")
    ok("mtab.kinds / executors: pueue reads workers, Slurm reads jobs; an executor has root and scheduler")

    # ---- pueue ----
    raw = pueue_json((3, w["group"], wl, {"Done": {"result": "Success"}}), (5, "gpu0", "train:x", "Running"),
                     (7, w["group"], wl, "Running"), (8, w["group"], "other", {"Done": {"result": {"Failed": 1}}}))
    jobs = PQ.parse(raw, w["group"])
    assert [j[0] for j in jobs] == [3, 7, 8] and jobs[0][3] == "Success" and jobs[1][2] == "Running" and jobs[2][3] == "{'Failed': 1}"
    assert PQ.parse(json.loads(raw), w["group"]) == jobs
    assert PQ.parse("not json", w["group"]) is None and PQ.parse(None, w["group"]) is None
    ok("pueue.parse: only the worker's group, the Done result is read out; unreadable → None")
    assert [j[0] for j in PQ.tasks_of(w, jobs)] == [3, 7]
    ok("pueue.workers: only the label worker:<id> counts")

    fake = Fake([("add -g", (0, "New task added (id 9).\n"))])
    good, out = PQ.start_worker("site-pueue", fake, w)
    assert good and out == "New task added (id 9)." and len(fake.calls) == 1
    argv = shlex.split(fake.calls[0])
    i = argv.index("--")
    assert len(argv) == i + 2, "only one argument after -- in pueue add"
    inner = shlex.split(argv[i + 1])[1:]
    assert shlex.split(argv[i + 1])[0] == "exec" and inner[:2] == ["bash", "-c"] and len(inner) == 3
    assert f"WORKER_ID={w['id']}" in inner[2] and "CUDA_VISIBLE_DEVICES=1" in inner[2] and "TASKQ_MACHINE=site-pueue" in inner[2]
    assert argv[argv.index("-g") + 1] == w["group"] and argv[argv.index("-l") + 1] == wl
    ok("pueue.start_worker: the whole bash -c as one argument; group, label, card and TASKQ_MACHINE come from mtab.workers")
    assert PQ.start_worker("site-pueue", Fake([("add -g", (1, "boom"))]), w) == (False, "boom")
    ok("pueue.start_worker: failure → (False, output)")
    c0 = PQ.worker_cmd("site-pueue", w0)
    assert "CUDA_VISIBLE_DEVICES=0" in c0 and w0["id"] in c0 and " TASK_GPU_IDLE=60" in c0 and "-g gpu0 " in c0
    ok("pueue: the card 0 worker carries its own rules (wait until idle if someone used it)")
    fake = Fake([("add -g", (0, "New task added (id 10).\n"))])
    assert PQ.start_worker("site-pueue", fake, cw) == (True, "New task added (id 10).")
    argv = shlex.split(fake.calls[0])
    run = shlex.split(argv[argv.index("--") + 1])[3]
    assert argv[argv.index("-g") + 1] == cw["group"] and argv[argv.index("-l") + 1] == f"worker:{cw['id']}"
    assert f"WORKER_ID={cw['id']} WORKER_DEVICE=cpu CUDA_VISIBLE_DEVICES='';" in run, run
    assert "TASKQ_SLOTS" not in run and "TASKQ_CPUS" not in run  # the worker reads its slots and cpus from the table
    assert run.endswith(f'exec bash "$REPO/{QR}/worker_start.sh"') and "WORKER_DEVICE=gpu" in PQ.worker_cmd("site-pueue", w)
    ok("pueue: a CPU worker in its own group, WORKER_DEVICE=cpu, no GPUs (no slots or cpus: the worker reads them from the table), entry point worker_start.sh")
    raw2 = pueue_json((3, w["group"], wl, "Running"), (4, cw["group"], f"worker:{cw['id']}", "Queued"), (5, "gpu0", "x", "Running"))
    jobs2 = PQ.parse(raw2, [w["group"], cw["group"]])
    assert [j[0] for j in jobs2] == [3, 4] and [j[0] for j in PQ.tasks_of(cw, jobs2)] == [4]
    assert [j[0] for j in PQ.tasks_of(w, jobs2)] == [3]
    ok("pueue.parse reads several groups; workers matches labels per worker")

    home = fixture.tmpdir()
    for root, shown in ((os.path.join(home, "r o'ot"), None), (os.path.join(home, "a b"), "~/a b")):
        code = os.path.join(root, "code", "v1", QR)
        os.makedirs(code)
        os.symlink(os.path.join(root, "code", "v1"), os.path.join(root, "code", "current"))
        with open(os.path.join(code, "worker_start.sh"), "w") as f:
            f.write('printf "%s\\n" "$0" "$TASKQ_ROOT" "$TASKQ_MACHINE" "$WORKER_ID" "$$" "$@" > "$HOME/argv"\n')
        old_machine = PQ.M.machine
        PQ.M.machine = lambda name: dict(old_machine(name), root=(shown or root) + "/")
        try:
            argv = shlex.split(PQ.worker_cmd("site-pueue", w))
        finally:
            PQ.M.machine = old_machine
        p = subprocess.Popen(["sh", "-c", argv[argv.index("--") + 1]], env=dict(PATH=os.environ["PATH"], HOME=home))  # how pueue runs it
        assert p.wait(timeout=30) == 0
        got = open(os.path.join(home, "argv")).read().splitlines()
        assert got == [os.path.join(code, "worker_start.sh"), root, "site-pueue", w["id"], str(p.pid)], got
    ok("pueue.worker_cmd: with a root that has spaces, a quote or starts with ~/ the worker still starts (all paths quoted), gets TASKQ_ROOT and TASKQ_MACHINE; "
       "sh execs all the way to worker_start.sh, so pueue waits for the worker to finish when stopping the task")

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
        assert not any(hasattr(PQ, f) for f in ("ensure_workers", "status"))
        assert "refill.slurm_plan(" in inspect.getsource(SL.plan) and "refill.pueue_plan(" in inspect.getsource(PQ.plan)
        ok("how many to start is computed only in refill (pueue_plan, slurm_plan); the types' plan reads state and calls it")
    finally:
        M.MACHINES["site-slurm2"]["jobs"] = old

    # ---- remote ----
    assert R.q("~") == "~" and R.q("~/st/a b") == "~/'st/a b'" and R.q("/scr/x") == "/scr/x"
    r = M.MACHINES["site-slurm"]["root"]
    assert R.q(r).startswith("~/") and os.path.basename(os.path.expanduser("~")) not in R.q(r)
    ok("remote.q: a leading ~ is left for the other side to expand, no user name in the command")
    assert all(R.conf(n) == M.machine(n) and R.conf(n)["pueue"] for n in M.MACHINES)
    ok("remote.conf: every machine in the table is found, defaults filled in")
    print("all passed")


if __name__ == "__main__":
    main()

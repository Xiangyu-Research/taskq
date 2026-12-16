#!/usr/bin/env python3
"""End-to-end test: add tasks → send to an executor → transfer data → train → fetch back → decide done → next step.
Three layouts (together: the hub is also the store and a resident executor; store: separate hub, store and executor; slurm:
a Slurm executor driven by fake sbatch/squeue commands) each run in their own subprocess. Everything (roots, data dirs, queue,
machine table) lives in a temp dir; ssh is a local bash -c and resident workers run as jobs under their root, so no real machine
or state is touched; the hub's own jobs (staging, fetches) run in-process.

    python3 sites/test_e2e.py (E2E_LAYOUT=together|store|slurm runs one layout; E2E_TMP dir; E2E_KEEP=1 keeps it)"""
import glob
import hashlib
import json
import os
import pwd
import re
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of this scheduler code
LAYOUTS = ("together", "store", "slurm")
LAYOUT = os.environ.get("E2E_LAYOUT")


def numpy_python():
    cands = [sys.executable] + sorted(glob.glob(os.path.expanduser("~/miniforge3/envs/*/bin/python"))) \
        + [os.path.expanduser("~/miniforge3/bin/python3")]
    return next((p for p in cands if p and os.path.exists(p)
                 and subprocess.run([p, "-c", "import numpy, venv"], capture_output=True).returncode == 0), None)


def runner():
    """Start one subprocess per layout at the same time and print each layout's output when done."""
    if not numpy_python():
        print("SKIP:no Python with numpy on this machine (a miniforge env)")
        return 77  # run_tests.py: skip
    ps = {n: subprocess.Popen([sys.executable, os.path.abspath(__file__)], env=dict(os.environ, E2E_LAYOUT=n),
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for n in LAYOUTS}
    bad = []
    for n, p in ps.items():
        out, _ = p.communicate()
        print(f"======== {n} ========\n{out.rstrip()}", flush=True)
        if p.returncode:
            bad.append(n)
    print("all passed" if not bad else f"layouts that failed: {', '.join(bad)}")
    return 1 if bad else 0


if __name__ == "__main__" and not LAYOUT:
    sys.exit(runner())

# ======================================================================================================
# The subprocess for one layout (E2E_LAYOUT)
# ======================================================================================================
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
sys.path.insert(0, os.path.join(CORE, "queue"))
import fixture  # noqa: E402
import proto  # noqa: E402  stdlib only, reads no config

fixture.use()
KEEP = bool(os.environ.get("E2E_KEEP"))
T = (tempfile.mkdtemp if KEEP else fixture.tmpdir)(prefix=f"e2e_{LAYOUT}_", dir=os.environ.get("E2E_TMP") or None)
LOCAL = re.escape(socket.gethostname().split(".")[0])
BIN = os.path.join(T, "bin")
FAKE = os.path.join(BIN, "ssh")
VENV = os.path.join(T, "venv")  # hand-made venv entry: activate only puts bin on PATH (bin/python3 is a local Python with numpy)
ORDER = os.path.join(T, "order")  # site_ops operations recorded by sitecustomize (which machine, which op) and the file order on fetch
HOOK = os.path.join(T, "hook")
CONF = os.path.join(T, "config")
HS = os.path.join(T, "hs")  # the hub's state dir (the state setting): hub queue, relay records, bundles
PROJ = os.path.join(T, "proj")  # the project dir (TASKQ_PROJECT): its .taskq.toml
for d in (BIN, ORDER, HOOK, PROJ, os.path.join(CONF, "specs"), os.path.join(HS, "taskq"), os.path.join(T, "tmp_hub")):
    os.makedirs(d)
# fake ssh: skip -o and the host name, run here; the hub's variables are not passed (like common.argv_on for ssh=None); each machine gets its own temp dir
with open(FAKE, "w") as f:
    f.write('#!/bin/bash\nwhile [[ $1 == -o ]]; do shift 2; done\nhost=$1; shift\n'
            f'export TMPDIR={T}/tmp_$host; mkdir -p "$TMPDIR"\n'
            f'cd "$HOME" && exec env {" ".join("-u " + v for v in proto.HUB_ONLY_ENV)} bash -c "$*"\n')
with open(os.path.join(BIN, "nvidia-smi"), "w") as f:  # never touch the real GPUs: every GPU asked for is free (index, memory used)
    f.write('#!/bin/bash\n[[ $1 == -i && $* == *query-gpu=index,memory.used* ]] && echo "$2, 0"\nexit 0\n')
for p in (FAKE, os.path.join(BIN, "nvidia-smi")):
    os.chmod(p, 0o755)
with open(os.path.join(HOOK, "sitecustomize.py"), "w") as f:  # record only, change nothing: which machine ran which site_ops op; os.replace targets during pull
    f.write('''import os, sys
_d = os.environ.get("E2E_ORDER")
if _d and sys.argv and sys.argv[0].endswith("site_ops.py") and len(sys.argv) > 1:
    with open(os.path.join(_d, "ops.log"), "a") as f:
        f.write("%s\\t%s\\t%d\\n" % (os.environ.get("TASKQ_MACHINE", ""), sys.argv[1], os.getpid()))
    if sys.argv[1] == "pull":
        _rep = os.replace
        def _r(a, b, *k, **kw):
            _rep(a, b, *k, **kw)
            with open(os.path.join(_d, "pull_%d.txt" % os.getpid()), "a") as f:
                f.write(os.path.abspath(b) + "\\n")
        os.replace = _r
''')
PORT = fixture.free_port(20000, 26000)  # not from bind(0): see fixture.free_port
TRANSFER = (f"http://127.0.0.1:{PORT}", f"127.0.0.1:{PORT}")
ENVS = {"sys": ("venv", VENV), "toy": "spec"}


# the site-res executor's root is really T/r, used through a symlink (so a root reached through a symlink is tested too)
os.makedirs(os.path.join(T, "r"))
RLINK = os.path.join(T, "rlink")
os.symlink(os.path.join(T, "r"), RLINK)
NAME = "site-res"
SITE = None
if LAYOUT == "slurm":
    NAME = "site-slurm"
    SR = os.path.join(T, "sr")  # the Slurm executor's root
    HR, HD = os.path.join(T, "hr"), os.path.join(T, "hd")  # the hub is also the store
    MACHINES = {
        # the hub's hostname matches nothing: jobs run on this host but model a compute node, which is in no machine table
        "hub": dict(label="hub", hostname=r"(?!)", ssh=None, roles=("hub", "store"), root=HR, data=HD, worker_env="sys", envs=ENVS,
                    transfer=TRANSFER, budget=(0, 0)),
        NAME: dict(label="slurm", hostname=r"node\d+", ssh="fake-slurm-host", scheduler="slurm", root=SR, worker_env="sys", envs=ENVS,
                   jobs=dict(gpu=dict(partition="gpu", gres="gpu:1", cpus=8, mem="8000M",
                                      qos={"gpu": ("02:00:00", 0)})),  # longer than MIN_LEFT, so a normal job may claim
                   job_names="star", env_job="-p cpu -c 2", ready=3, budget=(0, 0)),
    }
    EXPS = None
    SD = HD
elif LAYOUT == "together":
    SITE = dict(label="res", hostname=r"(?!)", ssh="fake-res-host", scheduler="resident", root=RLINK, worker_env="sys", envs=ENVS,
                workers=[dict(gpu="1")], ready=5, budget=(0, 0))
    HR, HD = os.path.join(T, "hr"), os.path.join(T, "hd")  # the hub's root, data dir (the hub is also the store)
    MACHINES = {
        "hub": dict(label="hub", hostname=LOCAL, ssh=None, roles=("hub", "store"), root=HR, data=HD, worker_env="sys", envs=ENVS,
                    scheduler="resident", workers=[dict(gpu="1"), dict(gpu="0")], transfer=TRANSFER, ready=1, budget=(0, 0)),
        NAME: SITE,
    }
    EXPS = None
    SD = HD  # the store's data dir
else:
    # the hub has no root or transfer, so it cannot put a spec env's packages on an executor: toy is a hand-made env here
    SITE = dict(label="res", hostname=r"(?!)", ssh="fake-res-host", scheduler="resident", root=RLINK, worker_env="sys",
                envs=dict(ENVS, toy=("venv", VENV)), workers=[dict(gpu="1")], ready=2, budget=(0, 0))
    SR, SD = os.path.join(T, "sr"), os.path.join(T, "sd")  # the store's root, data dir
    MACHINES = {
        "hub": dict(label="hub", hostname=LOCAL, ssh=None, roles=("hub",)),
        "store": dict(label="store", hostname=r"(?!)", ssh="fake-store", roles=("store",), root=SR, data=SD,
                      transfer=TRANSFER, budget=(0, 0)),
        NAME: SITE,
    }
    EXPS = os.path.join(T, "exps", "e2e", "experiments.py")
UNBUILT = {n for n, m in MACHINES.items() if (m.get("envs") or {}).get("toy") == "spec"}  # their env problem is expected until toy is built there
ENV_PROBLEMS = {}
with open(os.path.join(CONF, "machines.py"), "w") as f:
    f.write(f'"""Machine table for the end-to-end test ({LAYOUT}): written by test_e2e.py."""\nMACHINES = {MACHINES!r}\n')
_core_rel = os.path.relpath(CORE, os.environ["TASKQ_REPO"])
_bundle = os.path.relpath(os.path.join(os.environ["TASKQ_REPO"], os.path.dirname(_core_rel) or "."), PROJ)
with open(os.path.join(PROJ, ".taskq.toml"), "w") as f:
    f.write(f"state = {json.dumps(HS + '/')}\nbundle = {json.dumps([_bundle])}\n"
            + (f"experiments = {json.dumps(EXPS)}\n" if EXPS else "")
            + 'name = "e2e"\n\n[auto]\nadvance = true\nrevive = false\n')

os.environ.update(
    TASKQ_CONFIG=CONF, TASKQ_PROJECT=PROJ, PATH=BIN + ":" + os.environ["PATH"], TASKQ_SSH=FAKE, TUNNEL_POLL="0.1", TUNNEL_IDLE="5",
    TMPDIR=os.path.join(T, "tmp_hub"),  # temp files left by stopped workers go with T
    # test switches for worker (consume.py) and run_task.sh: shorter waits
    TASKQ_POLL="1", TASKQ_IDLE_POLL="1", TASKQ_PATIENCE="0", TASKQ_IDLE_EXIT="6", TASKQ_STOP_POLL="1", TASKQ_STOP_WAIT="5",
    TASKQ_HEAD_CMD="echo same",
    E2E_ORDER=ORDER, PYTHONPATH=HOOK)
for v in ("TASKQ_DIR", "TASKQ_DATA", "TASKQ_ROOT", "TASKQ_MACHINE", "TASKQ_STATE", "TUNNEL_LOCK", "TUNNEL_URL", "TUNNEL_BIND"):
    os.environ.pop(v, None)
if LAYOUT == "slurm":  # the hub's hostname matches nothing: this process is the hub only by name (see MACHINES above)
    os.environ["TASKQ_MACHINE"] = "hub"
os.environ.setdefault("USER", pwd.getpwuid(os.getuid()).pw_name)  # Slurm commands use $USER; run_tests.py does not pass it

import cfg  # noqa: E402
cfg.use_config()
REPO = cfg.REPO  # the user's repo root
for d in (cfg.rel("queue"), cfg.rel("sync"), cfg.rel("monitor"), cfg.rel("sites")):
    sys.path.insert(0, os.path.join(REPO, d))
import mtab as M  # noqa: E402
import common as C  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
import relay  # noqa: E402
import refill  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import relay_transfer as RT  # noqa: E402
import relay_bundle as RB  # noqa: E402
import envs as E  # noqa: E402
import jobs as J  # noqa: E402
import slurm as SL  # noqa: E402

HUB = M.hub()
LOG, FAILS = [], []
TOY = r'''import argparse, glob, json, os, time
import numpy as np
p = argparse.ArgumentParser()
p.add_argument("--data"); p.add_argument("--out"); p.add_argument("--rounds", type=int, default=3)
p.add_argument("--pause", type=float, default=0)
a = p.parse_args()
os.makedirs(a.out, exist_ok=True)
files = [a.data] if os.path.isfile(a.data) else sorted(os.path.join(d, f) for d, _, fs in os.walk(a.data) for f in fs)
text = "".join(open(f).read() for f in files)
start, total = 0, 0
ck = sorted(glob.glob(f"{a.out}/ckpt_*.json"))
if ck:
    st = json.load(open(ck[-1])); start, total = st["round"], st["total"]
for r in range(start, a.rounds):
    total += int(np.frombuffer(text.encode(), dtype=np.uint8).sum())
    json.dump(dict(round=r + 1, total=total), open(f"{a.out}/ckpt.tmp", "w"))
    os.replace(f"{a.out}/ckpt.tmp", f"{a.out}/ckpt_{r + 1:02d}.json")
    for old in sorted(glob.glob(f"{a.out}/ckpt_*.json"))[:-1]:
        os.remove(old)
    json.dump({"done": r + 1, "total": a.rounds}, open(f"{a.out}/PROGRESS.json", "w"))
    open(f"{a.out}/train.log", "a").write(f"round {r + 1}\n")
    time.sleep(0.3)
    if a.pause and r + 1 == 2 and start == 0:
        time.sleep(a.pause)
json.dump(dict(total=total, text=text, start=start), open(f"{a.out}/result.json", "w"))
open(f"{a.out}/DONE", "w").close()
'''


def step(msg, cond, why="", fatal=True):
    if not cond and callable(why):  # the expensive explanation is only computed on failure
        why = why()
    print(("PASS:" if cond else "FAIL:") + msg + ("" if cond else f" ({why})"), flush=True)
    if not cond:
        FAILS.append(msg)
        if fatal:
            raise AssertionError(msg)


def wb(p, data):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb" if isinstance(data, bytes) else "w") as f:
        f.write(data)


def toy_env():
    """Env spec toy: a Python env whose lock's standalone Python is a stand-in tarball (a venv-shaped dir: pyvenv.cfg, bin/python3
    linking to a local Python with numpy, a .pth adding numpy's site dir), put into the hub's wheelhouse; no pip packages."""
    full, site, real = subprocess.run([numpy_python(), "-c", "import sys, os, numpy; print('%d.%d.%d' % sys.version_info[:3]); "
                                       "print(os.path.dirname(os.path.dirname(numpy.__file__))); print(os.path.realpath(sys.executable))"],
                                      capture_output=True, text=True, check=True).stdout.split()
    src = os.path.join(T, "pbs", "python")
    wb(os.path.join(src, "pyvenv.cfg"), f"home = {os.path.dirname(real)}\ninclude-system-site-packages = false\nversion = {full}\n")
    wb(os.path.join(src, "lib", "python" + ".".join(full.split(".")[:2]), "site-packages", "e2e_numpy.pth"), site + "\n")
    os.makedirs(os.path.join(src, "bin"))
    os.symlink(real, os.path.join(src, "bin", "python3"))
    fn = f"cpython-{full}+e2e-x86_64-unknown-linux-gnu-install_only.tar.gz"
    tgz = os.path.join(T, "pbs", fn)
    with tarfile.open(tgz, "w:gz") as t:
        t.add(src, arcname="python")
    data = open(tgz, "rb").read()
    sha = hashlib.sha256(data).hexdigest()
    wb(os.path.join(HS, proto.wheel(sha)), data)
    spec = f'# test\npython: "{full}"\n'
    wb(os.path.join(CONF, "specs", "toy.yml"), spec)
    wb(os.path.join(CONF, "specs", "toy.check.py"), "import numpy\nprint('numpy', numpy.__version__)\n")
    lock = dict(format=proto.LOCK_FORMAT, name="toy", variant="default", spec_sha256=hashlib.sha256(spec.encode()).hexdigest(),
                platform=dict(python_full=full), base=None, python=dict(version=full, release="e2e", url=None, fn=fn, size=len(data), sha256=sha),
                micromamba=None, conda=[], pip=[], tools={}, created="2026-01-01T00:00:00+00:00")
    wb(os.path.join(CONF, "specs", "toy.default" + proto.LOCK_SUFFIX), json.dumps(lock, indent=1, sort_keys=True) + "\n")


def text_of(i):
    return f"data {i}\n" * i


def jobs_dir(root):
    return os.path.join(root, proto.ROOT["jobs"])


def worker_jobs(root):
    """The worker jobs in an executor root (queue/jobs.py dicts), oldest first."""
    return J.jobs(jobs_dir(root))


def run_local(name, cmd, timeout, input=None):
    return C.run_on(name, cmd, timeout, input=input)


def setup_common():
    py = numpy_python()
    os.makedirs(os.path.join(VENV, "bin"))
    for n in ("python3", "python"):
        os.symlink(py, os.path.join(VENV, "bin", n))
    wb(os.path.join(VENV, "bin", "activate"), f'export PATH="{VENV}/bin:$PATH"\n')
    toy_env()
    J.start = hub_start
    # the bundle: this worktree's code (new files not in git yet go in through a temporary index, the real index is untouched); each machine gets it deployed by the check
    idx = os.path.join(T, "index")
    shutil.copy(os.path.join(REPO, subprocess.run(["git", "-C", REPO, "rev-parse", "--git-path", "index"], capture_output=True,
                                                  text=True).stdout.strip()), idx)
    env = dict(os.environ, GIT_INDEX_FILE=idx)
    subprocess.run(["git", "-C", REPO, "add", "-N", "--", "queue", "sites", "sync", "monitor", "bin"], env=env, check=True, capture_output=True)
    os.environ["GIT_INDEX_FILE"] = idx
    try:
        bid, path = RB.build(None)
    finally:
        os.environ.pop("GIT_INDEX_FILE")
    commit = subprocess.run(["git", "-C", REPO, "rev-parse", "origin/main"], capture_output=True, text=True).stdout.strip()
    core = subprocess.run(["git", "-C", cfg.CORE, "rev-parse", RB.CORE_REF], capture_output=True, text=True).stdout.strip()
    relay.BUNDLE_REF = commit  # a push to main elsewhere during the test does not rebuild
    ST.update_state(lambda st: st.setdefault("bundle_for", {}).update({relay.bundle_key(commit, core): bid}))
    return bid


# ---------------- the hub's jobs: staging and fetches run in-process ----------------
START = J.start


def hub_start(d, name, cmd, cwd=None, env=None, **meta):
    """jobs.start: a job in the hub's jobs dir (refill.add) runs its step here and now, leaving no record; any other dir starts
    for real."""
    if os.path.realpath(d) != os.path.realpath(cfg.state(proto.JOBS)):
        return START(d, name, cmd, cwd=cwd, env=env, **meta)
    token = meta.get("claim_token")
    assert not token or f"--token {token}" in cmd, cmd
    if meta["step"] == "relay_stage":
        RT.stage(meta["to"], meta["key"], nice=int(re.search(r"--nice (-?\d+)", cmd).group(1)), say=LOG.append, token=token)
    elif meta["step"] == "relay_fetch":
        RT.fetch(meta["to"], meta["key"], say=LOG.append, token=token)
    else:
        raise AssertionError(f"unexpected hub job {name}")
    LOG.append(f"hub job {name}")
    return len(LOG)


def snapshot():
    """The parts of health.gather the scheduling needs (error handling as there): hub queue (unreadable → None, reason in
    why), the hub's jobs, remote task state on the store (errors → reason in collect, not treated as the store being down)."""
    s = dict(taskq={}, jobs={HUB: J.jobs(cfg.state(proto.JOBS))}, ok={HUB: True}, why={}, src={}, collect={})
    try:
        q = s["taskq"][HUB] = taskq.local_status()
    except taskq.DiskError as e:
        s["taskq"][HUB], s["why"]["taskq"] = None, str(e)
        return s
    try:
        s["src"][M.store()] = RM.store_op("collect", dict(specs=S.task_specs(q["tasks"]), wait=5), timeout=120)
    except RuntimeError as e:
        s["collect"][M.store()] = str(e)[-300:]
    return s


def check(adv=False, src_ok=True):
    """The scheduling part of one pass (relay.update_code → advance.run → relay.run_all); error messages, stuck problems,
    errors collecting remote task state on the store (when src_ok) → AssertionError. → (messages, this state)."""
    stuck = {}
    msgs = relay.update_code(stuck)
    LOG.extend(msgs)
    s = snapshot()
    if src_ok and (s["why"] or s["collect"]):
        raise AssertionError(f"check failed: {s['why']} {s['collect']}")
    if adv:
        import advance
        did, st = advance.run(s)
        LOG.extend(f"advance: {x}" for x in did)
        stuck.update(st)
        s["taskq"][HUB] = taskq.local_status()
    more, st = relay.run_all(s, False)
    LOG.extend(more)
    msgs += more
    stuck.update(st)
    for n in UNBUILT:
        if proto.alert_id("site", n, "env") in stuck:
            ENV_PROBLEMS[n] = stuck.pop(proto.alert_id("site", n, "env"))
    bad = [m for m in msgs if "failed" in m or "could not" in m]
    if bad or stuck:
        raise AssertionError(f"check failed: {bad}; stuck: {stuck}")
    return msgs, s


def hub_tasks():
    return {t["key"]: t for t in taskq.local_status()["tasks"]}


def keys(name=NAME):
    return ST.keys_of(ST.load_state(), name)


def central(args):
    rc, out, err = taskq.run(args)
    assert rc == 0, out + err
    return out


def ops():
    """The site_ops operations recorded by sitecustomize → [(machine, op)]."""
    try:
        return [tuple(ln.split("\t")[:2]) for ln in open(os.path.join(ORDER, "ops.log")).read().splitlines()]
    except OSError:
        return []


def pulled(out):
    """The order os.replace placed files into the data dir during the latest fetch of out (staging in .relay_in excluded)
    → paths relative to the data dir."""
    seq = []
    for f in sorted(glob.glob(os.path.join(ORDER, "pull_*.txt")), key=os.path.getmtime):
        lines = [ln for ln in open(f).read().splitlines() if f"/{proto.RELAY_INBOX}/" not in ln]
        hit = [os.path.relpath(ln, SD) for ln in lines if ln.startswith(os.path.join(SD, out) + "/")]
        if hit:
            seq = hit
    return seq


def wait(cond, timeout, what, every=1.0, act=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if act:
            act()
        if cond():
            return
        time.sleep(every)
    raise AssertionError(f"timed out after {timeout}s waiting for: {what}")


def plain(p):
    """(size, mtime ns, inode) of a regular file that is not a link, else None."""
    if not os.path.isfile(p) or os.path.islink(p):
        return None
    x = os.lstat(p)
    return x.st_size, x.st_mtime_ns, x.st_ino


def input_files(name=NAME):
    """The input files of every task staged to name (relative to its data dir) → plain() of the file over there."""
    D = os.path.join(M.MACHINES[name]["root"], "data")
    return {rel: plain(os.path.join(D, rel)) for k in keys(name).values() for rel in ST.files_of(k)}


def as_store(files):
    """Each of files ({relative path: plain()}) is a plain file with the store's size and mtime."""
    return bool(files) and all(v is not None and v[:2] == (plain(os.path.join(SD, rel)) or ())[:2] for rel, v in files.items())


def stages(since):
    """The stages logged since LOG[since] → [(key, input files, how many were not over there yet)]."""
    return [(k, int(n), int(m)) for x in LOG[since:] for k, n, m in re.findall(r"^(\S+): (\d+) input files, (\d+) not over there yet$", x)]


def step_deploy(bid):
    assert relay.RM.current_bundle(M.store()) == ""
    _, s = check()
    cur = relay.RM.current_bundle(M.store())
    step("the first check pushes the store's bundle before reading through it: the hub queue and job status on the store are read in that same pass",
         cur == bid and not s["why"] and not s["collect"] and all(s["ok"].values()), (cur, s["why"], s["collect"], s["ok"]))
    roots = [m["root"] for m in M.MACHINES.values() if m.get("root")]
    cur = {r: os.path.basename(os.path.realpath(os.path.join(r, proto.ROOT["current"]))) for r in roots}
    step(f"first check: bundle {bid} deployed to every machine with a root (store, executors; this machine too)", all(v == bid for v in cur.values()), cur)
    rs = relay.remote_status(NAME)
    step("the executor's queue is enabled and empty, no worker job yet, and the status shows this bundle",
         rs is not None and rs["bundle"] == bid and rs["taskq"]["enabled"] and rs["taskq"]["tasks"] == [] and rs["jobs"] == [], rs)


# ======================================================================================================
# together: the hub is also the store and an executor
# ======================================================================================================
KEYS = [f"guest/e2e/t{i}" for i in range(1, 6)]
SLOW = KEYS[0]
RROOT = RLINK


def sheet(key, inputs, cmd, out, place):
    return dict(key=key, env="toy", inputs=inputs, cmd=cmd, out=out, done=["DONE"], progress="progress_json",
                resume=["ckpt_*.json"], log="train.log", res={"gpus": 1}, place=place, nice=50,
                out_gb=0.01)  # space left for outputs when choosing an executor: anything fits on the test disk


def add_sheets(path):
    """Each task in the JSON list at path -> taskq add --recipe command (its nice from the entry)."""
    out = ""
    for x in json.load(open(path)):
        out += central(["add", "--nice", str(x["nice"]), "--recipe"] + S.kv_args("command", {k: v for k, v in x.items() if k != "nice"}))
    return out


def setup_together():
    # inputs on the store (hub): shared code, each task's own data (t5's is one file)
    wb(os.path.join(HD, "guest/e2e/code/toy.py"), TOY)
    for i in range(1, 5):
        wb(os.path.join(HD, f"guest/e2e/d{i}/a.txt"), text_of(i))
    wb(os.path.join(HD, "guest/e2e/one.txt"), text_of(5))
    sheets = []
    for i, k in enumerate(KEYS, 1):
        data = "{data}/guest/e2e/one.txt" if i == 5 else f"{{data}}/guest/e2e/d{i}"
        sheets.append(sheet(k, ["guest/e2e/code", "guest/e2e/one.txt" if i == 5 else f"guest/e2e/d{i}"],
                            f"python3 {{data}}/guest/e2e/code/toy.py --data {data} --out {{data}}/guest/e2e/r/t{i}"
                            + (" --pause 600" if k == SLOW else ""), f"guest/e2e/r/t{i}", [NAME]))
    wb(os.path.join(T, "sheets/job.json"), json.dumps(sheets, ensure_ascii=False))


def build_toy(name, **kw):
    """envs.build of toy (what the hub job taskq site env starts runs there); once built, its env problem is no longer expected."""
    rc, out = E.build(name, "toy", **kw)
    if rc == 0:
        UNBUILT.discard(name)
    return rc, out


def step_env_gate():
    out = add_sheets(f"{T}/sheets/job.json")
    bt = hub_tasks()
    step("5 tasks added, inputs sent whole (no pick)", sorted(bt) == KEYS and all(t["spec"]["pick"] is None for t in bt.values()), out)
    st = E.states(NAME)
    step("before the env is built: toy not built", st == {"sys": "not spec-built", "toy": "not built"}, st)
    check()
    bt, rs = hub_tasks(), relay.remote_status(NAME)
    step("no .ok: nothing is claimed or sent, the remote queue is empty, no worker is started",
         all(t["state"] == "free" and not t["worker"] for t in bt.values()) and rs["taskq"]["tasks"] == [] and worker_jobs(RROOT) == [],
         [(t["key"], t["state"], t["worker"]) for t in bt.values()])
    p = ENV_PROBLEMS.get(NAME) or {}
    step("no .ok: one problem for the machine lists toy as not built and names taskq site env; the pass starts no build",
         "toy (not built)" in p.get("msg", "") and p["msg"].endswith(f"taskq site env {NAME}") and p["data"]["envs"] == {"toy": "not built"}
         and not any("env_build" in x for x in LOG), p)
    rc, out = build_toy(NAME, run=run_local)
    okf = os.path.join(RROOT, "state/envs/toy.ok")
    step("how taskq site env builds (envs.build): built, checked, .ok written (= hash of the spec plus this machine's variant lock)",
         rc == 0 and open(okf).read().strip() == M.spec_hash("toy", M.spec_variant(NAME, "toy")), out)
    a = M.activate(NAME, "toy")
    r = subprocess.run(["bash", "-c", a + "\npython -c 'import numpy,sys; print(sys.prefix)'"], capture_output=True, text=True)
    step("after activation the built env is used and numpy imports", r.returncode == 0 and "/envs/toy-" in r.stdout, r.stdout + r.stderr)
    st = E.states(NAME)
    step("state: toy ok", st["toy"] == "ok", st)


def step_stage():
    n0 = len(LOG)
    check()
    bt, rs = hub_tasks(), relay.remote_status(NAME)
    step("with .ok: all 5 are claimed for site-res, sent over and added to the remote queue",
         all(t["state"] == "claimed" and t["worker"] == NAME for t in bt.values())
         and sorted(t["state"] for t in rs["taskq"]["tasks"]) == ["free"] * 5,
         lambda: ([(t["key"], t["state"]) for t in rs["taskq"]["tasks"]], LOG[n0:][-20:]))
    pushes = [o for o in ops() if o[1] == "push"]
    step("data goes from the store (hub) to the executor: push runs on the store, over the tunnel",
         pushes and all(m == HUB for m, _ in pushes) and any("tunnel transfer" in x for x in LOG[n0:]), (pushes, LOG[n0:][-20:]))
    fs, sg = input_files(), stages(n0)
    step(f"inputs arrive as plain files at the store's relative paths with the store's size and mtime ({len(fs)} files, the shared code sent only once)",
         len(fs) == 6 and as_store(fs) and len(sg) == 5 and sum(m for _, _, m in sg) == 6, (fs, sg))
    k1 = keys()[SLOW]
    step("same paths as the store: views are the input dirs, the record lists the input files, results stay at out, the remote keys are the hub queue keys",
         k1["views"] == ["guest/e2e/code", "guest/e2e/d1"] and ST.files_of(k1) == ["guest/e2e/code/toy.py", "guest/e2e/d1/a.txt"]
         and k1["params"]["out"] == "guest/e2e/r/t1" and k1["outs"] == ["guest/e2e/r/t1"]
         and sorted(t["key"] for t in rs["taskq"]["tasks"]) == KEYS, k1)
    step("no worker started over there yet (nothing was ready when this pass began)", worker_jobs(RROOT) == [], worker_jobs(RROOT))
    n1, before, npush = len(LOG), input_files(), len([o for o in ops() if o[1] == "push"])
    RT.stage(NAME, SLOW, nice=50, add=False, say=LOG.append, token=k1["claim_token"])
    step("restaging t1 sends nothing already there: no push, every input file untouched",
         stages(n1) == [(SLOW, 2, 0)] and len([o for o in ops() if o[1] == "push"]) == npush and input_files() == before,
         lambda: (stages(n1), input_files(), before))
    check()
    js = worker_jobs(RROOT)
    step("next pass: tasks are ready, so one worker is started, as a job named by its worker id",
         len(js) == 1 and js[0]["name"] == f"{NAME}-gpu1" and js[0]["state"] == "running", js)


def remote_out(key):
    return os.path.join(RROOT, "data", keys()[key]["params"]["out"])


def progress_of(key):
    try:
        return json.load(open(os.path.join(remote_out(key), "PROGRESS.json")))["done"]
    except (OSError, ValueError, KeyError):
        return 0


def step_stop():
    wait(lambda: progress_of(SLOW) == 2, 120, "t1 finishes round 2", every=0.2)
    central(f"stop --why test {SLOW}")

    def released():
        t = hub_tasks()[SLOW]
        return t["state"] == "stopped" and not t["worker"]
    wait(released, 90, "after t1 is stopped in the hub queue, it stops over there and the hub releases it", every=2, act=check)
    rs = relay.remote_status(NAME)
    a = next(t for t in rs["taskq"]["tasks"] if t["key"] == SLOW)
    f = (rs.get("tasks") or {}).get(SLOW)
    t = hub_tasks()[SLOW]
    skips = os.path.join(HS, "taskq", proto.QUEUE["skips"])
    step("after the stop: the remote task is stopped, unclaimed, has progress by its checkpoint, and the hub release carries no skip",
         a["state"] == "stopped" and not a.get("worker") and refill.site_progress(f) and t["skipped_by"] == []
         and not (os.path.isdir(skips) and os.listdir(skips)), (a, f, t["skipped_by"]))
    step("the remote side keeps the round-2 checkpoint and has no DONE",
         os.path.exists(os.path.join(remote_out(SLOW), "ckpt_02.json")) and not os.path.exists(os.path.join(remote_out(SLOW), "DONE")),
         os.listdir(remote_out(SLOW)))
    D = os.path.join(RROOT, "data")
    wb(os.path.join(D, "guest/e2e/old/a.txt"), text_of(1))
    used = sorted({p for k in keys().values() for p in ST.inputs_of(k)})
    before = input_files()
    ST.update_state(lambda st: st.setdefault("cold", {}).setdefault(NAME, {}).update({p: 0 for p in used + ["guest/e2e/old"]}))
    M.MACHINES[NAME]["budget"] = (1e6, 0)
    try:
        notes, freed = relay.cleanup(NAME, dict(free=0))
    finally:
        M.MACHINES[NAME]["budget"] = (0, 0)
        ST.update_state(lambda st: [ST.cold_of(st, NAME).pop(p, None) for p in used])
    step("cleanup with little free space while tasks still need their inputs (relay.cleanup): the unused cold path goes, no input a staged task uses, even one marked cold",
         freed and not os.path.exists(os.path.join(D, "guest/e2e/old")) and "guest/e2e/old" not in ST.cold_of(ST.load_state(), NAME)
         and as_store(before) and input_files() == before, lambda: (notes, before, input_files()))
    central(f"resume {SLOW}")


def step_finish():
    seen_drop = []

    def all_done():
        bt = hub_tasks()
        ks = keys()
        if ks and len(ks) < len(KEYS):  # some deleted, some still there: the remaining inputs are intact
            assert as_store(input_files()), "deleting one task touched another task's inputs"
            seen_drop.append(len(ks))
        return all(t["state"] == "done" for t in bt.values()) and not ks
    wait(all_done, 300, "all 5 done, fetched back, removed over there", every=2, act=check)
    step("when one done task is deleted, the other tasks' inputs stay", bool(seen_drop), "never saw a delete while others stayed")
    pulls = [o for o in ops() if o[1] == "pull"]
    step("fetch runs on the store (hub)", pulls and all(m == HUB for m, _ in pulls), pulls)
    for i, k in enumerate(KEYS, 1):
        out = os.path.join(HD, f"guest/e2e/r/t{i}")
        res = json.load(open(os.path.join(out, "result.json")))
        want = sum(text_of(i).encode())
        step(f"{k} fetched to the store: real paths, right content (3 rounds' sum, the inputs it read){', carried on from the round-2 checkpoint' if k == SLOW else ''}",
             res["text"] == text_of(i) and res["total"] == 3 * want and res["start"] == (2 if k == SLOW else 0)
             and json.load(open(os.path.join(out, "PROGRESS.json")))["done"] == 3 and os.path.exists(os.path.join(out, "DONE")), res)
        seq = pulled(f"guest/e2e/r/t{i}")
        step(f"{k} puts DONE last on fetch", seq and seq[-1] == f"guest/e2e/r/t{i}/DONE", seq)
        logs = [f for f in os.listdir(os.path.join(HD, proto.TASK_LOGS)) if f.startswith(proto.safe(k) + proto.SAFE)]
        step(f"{k}'s part log was fetched back", bool(logs), os.listdir(os.path.join(HD, proto.TASK_LOGS)))
    r = subprocess.run(["grep", "-rlF", HD, os.path.join(RROOT, "data")], capture_output=True, text=True)
    step("the executor's data dir has no absolute store paths ({data} is expanded over there)", r.stdout.strip() == "", r.stdout[:500])


def step_gc():
    D = os.path.join(RROOT, "data")
    ins = ["guest/e2e/code", "guest/e2e/one.txt"] + [f"guest/e2e/d{i}" for i in range(1, 5)]
    cold = ST.cold_of(ST.load_state(), NAME)
    step("after all tasks are done and dropped, their inputs still over there are cold, the shared code too",
         "guest/e2e/code" in cold and all((p in cold) == os.path.exists(os.path.join(D, p)) for p in ins),
         lambda: (sorted(cold), [p for p in ins if os.path.exists(os.path.join(D, p))]))
    M.MACHINES[NAME]["budget"] = (1e6, 0)  # a soft limit out of reach: delete everything possible
    check()
    left = [os.path.relpath(os.path.join(dp, f), D) for dp, _, fs in os.walk(D) for f in fs]
    cold = ST.cold_of(ST.load_state(), NAME)
    top = sorted(os.listdir(RROOT))
    step("cleanup in the pass with little free space after everything is done: cold inputs removed, only worker logs left in the data dir, nothing cold left",
         all(p.startswith("logs/workers/") for p in left) and not cold, (left[:10], cold))
    step("the root keeps only what is still needed: code, queue, data, pkgs, tmp, state, envs, machine",
         set(top) <= {"code", "queue", "data", "pkgs", "tmp", "state", "envs", proto.ROOT["machine"]}
         and os.path.isfile(os.path.join(RROOT, "state/envs/toy.ok")), top)
    M.MACHINES[NAME]["budget"] = (0, 0)


K8 = "guest/e2e/t8"


def step_stop_in_transfer():
    """Copied halfway, then stopped in the hub queue while the rest of its data is moving to the executor: each stage sends
    only what is not there yet, nothing is placed or added over there until every file is, the next pass releases it;
    resumed, it is sent and runs as usual."""
    wb(os.path.join(T, "sheets/job8.json"), json.dumps([sheet(
        K8, ["guest/e2e/code", "guest/e2e/d3"],
        "python3 {data}/guest/e2e/code/toy.py --data {data}/guest/e2e/d3 --out {data}/guest/e2e/r/t8", "guest/e2e/r/t8", [NAME])],
        ensure_ascii=False))
    add_sheets(f"{T}/sheets/job8.json")
    central(f"take --worker {NAME} -- {K8}")
    D = os.path.join(RROOT, "data")
    ins = ["guest/e2e/code/toy.py", "guest/e2e/d3/a.txt"]

    def absent():
        return K8 not in keys() and all(x["key"] != K8 for x in relay.remote_status(NAME)["taskq"]["tasks"])

    def there():
        return [r for r in ins if plain(os.path.join(D, r)) and plain(os.path.join(D, r))[:2] == plain(os.path.join(SD, r))[:2]]
    push = RM.store_op

    def half(what, data, *a, **kw):
        if what != "push":
            return push(what, data, *a, **kw)
        push(what, dict(data, files=data["files"][:1]), *a, **kw)
        return []
    RM.store_op = half
    try:
        RT.stage(NAME, K8, nice=50, say=LOG.append, token=taskq.claim_info(K8)["token"])
        err = None
    except RT.RelayError as e:
        err = str(e)
    finally:
        RM.store_op = push
    step("copied halfway (the push brought one of its two files): place finds the other missing, the stage fails (to be retried), nothing is recorded or added over there",
         err and "not over there after the transfer" in err and len(there()) == 1 and absent(), lambda: (err, there(), keys().get(K8)))

    def stop_after(what, data, *a, **kw):
        r = push(what, data, *a, **kw)
        if what == "push":
            central(f"stop --why test {K8}")
        return r
    n0, nops = len(LOG), len(ops())
    RM.store_op = stop_after
    try:
        check()
    finally:
        RM.store_op = push
    t = hub_tasks()[K8]
    step("the next pass sends only the file not there yet; stopped in the hub queue while it was moving: it arrived, nothing was placed or added over there",
         stages(n0) == [(K8, 2, 1)] and there() == ins and absent() and (NAME, "place") not in ops()[nops:]
         and t["state"] == "stopped" and t["worker"] == NAME and any(f"{K8} is stopped" in x and "not sending it" in x for x in LOG[n0:]),
         lambda: (t, stages(n0), there(), keys().get(K8), LOG[n0:][-10:]))
    check()
    t = hub_tasks()[K8]
    step("next pass: the hub releases it, still nothing over there", t["state"] == "stopped" and not t["worker"] and absent(), t)
    central(f"resume {K8}")
    n0 = len(LOG)
    wait(lambda: hub_tasks()[K8]["state"] == "done", 300, "after resume t8 is sent, runs and is fetched back", every=2, act=check)
    step("resumed: its stage sends nothing (every file is there already) and place finds them all",
         stages(n0) == [(K8, 2, 0)] and any(x.startswith("inputs placed over there (2 files") for x in LOG[n0:]), lambda: (stages(n0), LOG[n0:][-20:]))
    res = json.load(open(os.path.join(HD, "guest/e2e/r/t8/result.json")))
    step("resumed: sent, run and fetched with the right result", res["text"] == text_of(3) and res["total"] == 3 * sum(text_of(3).encode()), res)
    wait(lambda: K8 not in keys(), 60, "t8 is removed over there after the fetch", every=2, act=check)


def step_ws_links():
    """Two workspaces: B waits for A (after) and links to a file in A and to the shared code dir. B is not sent while A has its step
    left (show says why); then the link targets go to their own places over there, B's step reads them through the links in its copy,
    and fetched back B's links stay links with no conflict; the targets go cold once B is dropped."""
    wa, wbs = os.path.realpath(os.path.join(HD, "guest/e2e/wsA")), os.path.realpath(os.path.join(HD, "guest/e2e/wsB"))
    wb(os.path.join(wa, proto.WS_FILE), f'[[step]]\ncmd = "cat in.txt > made.txt"\nenv = "toy"\nplace = ["{NAME}"]\n')
    wb(os.path.join(wa, "in.txt"), "from A\n")
    wb(os.path.join(wbs, proto.WS_FILE), f'after = ["../wsA"]\n[[step]]\ncmd = ["cat a.txt code/toy.py > got.txt", "ls code > ls.txt"]\n'
                                         f'env = "toy"\nplace = ["{NAME}"]\n')
    os.symlink("../wsA/in.txt", os.path.join(wbs, "a.txt"))
    os.symlink("../code", os.path.join(wbs, "code"))
    ka, kb = wa.lstrip("/") + "@1", wbs.lstrip("/") + "@1"
    import contextlib
    import io
    import show as SH
    import ws as WS
    for w in (wa, wbs):
        with contextlib.redirect_stdout(io.StringIO()):
            assert WS.submit([w]) == 0, w
    n0 = len(LOG)
    check()
    show = SH.show(SH.gather(kb))
    step("B waits for A: A is sent, B is not, and taskq show gives the reason",
         ka in keys() and kb not in keys() and f"waiting for {wa} (0/1 steps done)" in show, lambda: (sorted(keys()), show[-1500:]))
    wait(lambda: hub_tasks()[kb]["state"] == "done", 300, "A then B run and are fetched back", every=2, act=check)
    D = os.path.join(RROOT, "data")
    step("B's step read the link targets through its links over there; back here its links are still links, nothing in conflict",
         open(os.path.join(wbs, "got.txt")).read() == "from A\n" + TOY and open(os.path.join(wbs, "ls.txt")).read() == "toy.py\n"
         and os.readlink(os.path.join(wbs, "a.txt")) == "../wsA/in.txt" and os.readlink(os.path.join(wbs, "code")) == "../code"
         and not os.path.exists(os.path.join(wbs, proto.WS_SENT)) and not any("changed both" in x for x in LOG[n0:]),
         lambda: LOG[n0:][-20:])
    wait(lambda: kb not in keys(), 60, "B is removed over there after the fetch", every=2, act=check)
    cold = ST.cold_of(ST.load_state(), NAME)
    step("the link targets sat at their own places over there as plain files and go cold with B, its copy is gone",
         plain(os.path.join(D, "guest/e2e/wsA/in.txt")) and "guest/e2e/wsA/in.txt" in cold and "guest/e2e/code" in cold
         and not os.path.exists(os.path.join(D, "guest/e2e/wsB")), lambda: sorted(cold))


K7 = "guest/e2e/t7"


def step_local():
    """The hub is also store and executor (ssh=None): no fake ssh, no tunnel, inputs are hard links of the store's files on the same disk."""
    rc, out = build_toy(HUB)  # no run given: run here per the machine table (ssh=None)
    step("local executor: build the env from its spec (under its own root)", rc == 0 and os.path.isfile(os.path.join(HR, "state/envs/toy.ok")), out)
    out_t7 = "{data}/guest/e2e/r/t7"
    wb(os.path.join(T, "sheets/job7.json"), json.dumps([sheet(
        K7, ["guest/e2e/code", "guest/e2e/d2"],
        f"mkdir -p {out_t7} && env > {out_t7}/env.txt && python3 {{data}}/guest/e2e/code/toy.py --data {{data}}/guest/e2e/d2 --out {out_t7}",
        "guest/e2e/r/t7", [HUB])], ensure_ascii=False))
    add_sheets(f"{T}/sheets/job7.json")
    n0, nlog = len(ops()), len(LOG)
    check()
    t7 = hub_tasks()[K7]
    fs = input_files(HUB)
    step("the local executor claimed t7, its inputs are hard links of the store data dir's files at the same paths (same disk, no copy, no tunnel)",
         t7["worker"] == HUB and K7 in keys(HUB) and sorted(fs) == ["guest/e2e/code/toy.py", "guest/e2e/d2/a.txt"]
         and all(v is not None and v[2] == os.stat(os.path.join(HD, p)).st_ino for p, v in fs.items())
         and {m for m, o in ops()[n0:] if o == "push"} == {HUB} and not any("tunnel transfer" in x for x in LOG[nlog:]), (t7, fs, LOG[nlog:][-8:]))
    wait(lambda: hub_tasks()[K7]["state"] == "done", 300, "local executor finishes t7 and fetches it back", every=2, act=check)
    out = os.path.join(HD, "guest/e2e/r/t7")
    res = json.load(open(os.path.join(out, "result.json")))
    step("t7 fetched: right result", res["text"] == text_of(2) and res["total"] == 3 * sum(text_of(2).encode()), res)
    step("t7 was fetched without a tunnel (local copy)", not any("tunnel transfer" in x for x in LOG[nlog:]), LOG[nlog:][-10:])
    env = dict(ln.split("=", 1) for ln in open(os.path.join(out, "env.txt")).read().splitlines() if "=" in ln)
    leaked = {v: env[v] for v in proto.HUB_ONLY_ENV if os.environ.get(v) and env.get(v) == os.environ[v]}
    data = os.path.realpath(env.get("TASKQ_DATA", ""))
    step("the local executor's task env has no hub config, data dir or queue; TASKQ_DATA is its own <root>/data",
         not leaked and data == os.path.realpath(os.path.join(HR, "data")), (leaked, env.get("TASKQ_DATA")))
    check()
    step("after the hub queue is done, t7's results on the local executor are deleted", K7 not in keys(HUB) and not os.path.exists(os.path.join(HR, "data/guest/e2e/r/t7")),
         keys(HUB))


def main_together():
    bid = setup_common()
    setup_together()
    step_deploy(bid)
    step_env_gate()
    step_stage()
    step_stop()
    step_finish()
    step_gc()
    step_stop_in_transfer()
    step_ws_links()
    step_local()


# ======================================================================================================
# slurm: a Slurm executor; sbatch/squeue/sacctmgr/scancel/sacct are fakes driven by the test
# ======================================================================================================
SLDIR = os.path.join(T, "slurm")
SL_JOBS = os.path.join(SLDIR, "jobs")
SL_LIMIT = 2  # maxsubmitpu of the fake QOS "gpu"
SL_PROCS, SL_PGIDS = {}, []
SF = None  # the fake Slurm's state module, written and imported by main_slurm

SL_FAKE = r'''"""State and command-line behaviour of the fake Slurm in sites/test_e2e.py: one JSON record per job under jobs/."""
import json
import os
import signal
import sys
import time

SL = os.path.dirname(os.path.abspath(__file__))
JOBS = os.path.join(SL, "jobs")
LIMITS = os.path.join(SL, "limits.json")


def path(jid):
    return os.path.join(JOBS, f"{int(jid)}.json")


def load(jid):
    with open(path(jid)) as f:
        return json.load(f)


def save(j):
    os.makedirs(JOBS, exist_ok=True)
    tmp = path(j["id"]) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(j, f)
    os.replace(tmp, path(j["id"]))


def remove(jid):
    try:
        os.remove(path(jid))
    except OSError:
        pass
    import shutil
    shutil.rmtree(os.path.join(JOBS, str(int(jid))), ignore_errors=True)


def ids():
    try:
        return sorted(int(n[:-5]) for n in os.listdir(JOBS) if n.endswith(".json"))
    except OSError:
        return []


def jobs():
    return [load(i) for i in ids()]


def limit(qos):
    try:
        with open(LIMITS) as f:
            return json.load(f).get(qos)
    except (OSError, ValueError):
        return None


def next_id():
    return max(ids(), default=999) + 1


def seconds(spec):
    """--time value -> seconds (none: 1 hour)."""
    if not spec:
        return 3600
    days = 0
    if "-" in spec:
        d, spec = spec.split("-", 1)
        days = int(d)
    p = [int(x) for x in spec.split(":")]
    h, m, s = (p if len(p) == 3 else (0, p[0], p[1]) if len(p) == 2 else (0, 0, p[0]))
    return days * 86400 + h * 3600 + m * 60 + s


def mb(spec):
    """--mem value -> MiB (M/G suffix; plain numbers are MiB)."""
    if not spec:
        return 0
    s = str(spec).upper()
    try:
        return int(float(s[:-1]) * (1024 if s.endswith("G") else 1)) if s[-1] in "MG" else int(float(s))
    except ValueError:
        return 0


def alive(j):
    """A pending job is alive; a running one is alive while its process is not a zombie."""
    if j["state"] == "PENDING":
        return True
    if j["state"] != "RUNNING":
        return False
    try:
        with open(f"/proc/{j['pid']}/stat") as f:
            return f.read().split()[2] != "Z"
    except OSError:
        return False


def stop(j, state, killwait=10.0):
    """SIGTERM the job's process group, SIGKILL after killwait seconds, then mark it state."""
    j["state"] = state
    if j.get("start"):
        j["end"] = time.time()
    save(j)
    pgid = j.get("pgid")
    if not pgid:
        return
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return
    end = time.time() + killwait
    while time.time() < end:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.1)
    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def elapsed(j):
    if j["state"] != "RUNNING" or not j.get("start"):
        return "0:00"
    s = int(time.time() - j["start"])
    if s >= 86400:
        return f"{s // 86400}-{s % 86400 // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"
    if s >= 3600:
        return f"{s // 3600}:{s % 3600 // 60:02d}:{s % 60:02d}"
    return f"{s // 60}:{s % 60:02d}"


def end_text(j):
    if j["state"] != "RUNNING" or not j.get("start"):
        return "N/A"
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(j["start"] + j["time_sec"]))


def field(j, code):
    return {"i": str(j["id"]), "j": j["name"], "T": j["state"], "M": elapsed(j), "q": j["qos"],
            "R": "node1" if j["state"] == "RUNNING" else "(Priority)",
            "e": end_text(j), "A": str(j["id"]), "a": "0"}.get(code, code)


def expand(fmt, j):
    out = []
    it = iter(range(len(fmt)))
    for i in it:
        if fmt[i] == "%" and i + 1 < len(fmt) and fmt[i + 1] != "%":
            out.append(field(j, fmt[i + 1]))
            next(it, None)
        else:
            out.append(fmt[i])
    return "".join(out)


def cmd_sbatch(argv):
    opts = {"-J": "name", "--job-name": "name", "--qos": "qos", "--time": "time", "--chdir": "chdir",
            "--output": "output", "--export": "export", "--partition": "partition", "--gres": "gres",
            "--cpus-per-task": "cpus", "--mem": "mem", "--nodes": "nodes", "--wrap": "wrap"}
    o = dict(name=None, qos=None, time="01:00:00", chdir=None, output=None, export="ALL", partition=None,
             gres=None, cpus=None, mem=None, nodes=None, wrap=None)
    pos, i = [], 0
    while i < len(argv):
        a = argv[i]
        if a == "--parsable":
            i += 1
            continue
        key = a.split("=", 1)[0]
        if key in opts:
            if "=" in a:
                v = a.split("=", 1)[1]
            else:
                i += 1
                v = argv[i] if i < len(argv) else ""
            o[opts[key]] = v
        elif a.startswith("-"):
            sys.stderr.write(f"sbatch: error: unrecognized option '{a}'\n")
            return 1
        else:
            pos = argv[i:]
            break
        i += 1
    if not pos and o["wrap"] is None:
        sys.stderr.write("sbatch: error: no script given\n")
        return 1
    user = os.environ.get("USER", "")
    live = [j for j in jobs() if j["state"] in ("PENDING", "RUNNING") and j["qos"] == o["qos"] and j["user"] == user]
    lim = limit(o["qos"])
    if lim is not None and len(live) >= lim:
        sys.stderr.write("sbatch: error: QOSMaxSubmitJobPerUserLimit\n")
        return 1
    jid = next_id()
    d = os.path.join(JOBS, str(jid))
    os.makedirs(d)
    if o["wrap"] is not None:
        pos, copy = [], os.path.join(d, "wrap.sh")
        with open(copy, "w") as f:
            f.write("#!/bin/sh\n" + o["wrap"] + "\n")
    else:
        copy = os.path.join(d, os.path.basename(pos[0]))
        import shutil
        shutil.copy2(pos[0], copy)
    j = dict(id=jid, name=o["name"] or os.path.basename(copy), qos=o["qos"], time=o["time"], time_sec=seconds(o["time"]),
             chdir=o["chdir"], output=o["output"], export=o["export"], partition=o["partition"], gres=o["gres"],
             cpus=int(o["cpus"]) if o["cpus"] else 0, mem=o["mem"], mem_mb=mb(o["mem"]), nodes=o["nodes"],
             script=copy, args=pos[1:], wrap=o["wrap"], argv=list(argv), cwd=os.getcwd(),
             env=dict(os.environ), user=user, state="PENDING", start=None, end=None, pid=None, pgid=None, submit=time.time())
    save(j)
    print(jid)
    return 0


def cmd_squeue(argv):
    fmt, states, qos, ids_, user, header = "%i|%j|%T|%M|%q|%R", [], [], [], None, True
    i = 0
    while i < len(argv):
        a = argv[i]
        if a == "-h":
            header = False
        elif a in ("-r", "--array"):
            pass
        elif a in ("-u", "--user", "-j", "--jobs", "-q", "--qos", "-t", "--states", "-o", "--format", "-p", "--partition"):
            i += 1
            v = argv[i] if i < len(argv) else ""
            if a in ("-u", "--user"):
                user = v
            elif a in ("-j", "--jobs"):
                ids_ += v.split(",")
            elif a in ("-q", "--qos"):
                qos.append(v)
            elif a in ("-t", "--states"):
                states += v.split(",")
            elif a in ("-o", "--format"):
                fmt = v
        elif a.startswith("-"):
            sys.stderr.write(f"squeue: error: unrecognized option '{a}'\n")
            return 1
        i += 1
    want = {"PD": "PENDING", "PENDING": "PENDING", "R": "RUNNING", "RUNNING": "RUNNING"}
    states = [want.get(x, x) for x in states]
    out = []
    for j in jobs():
        if not alive(j):
            if j["state"] == "RUNNING":
                j["state"], j["end"] = "COMPLETED", time.time()
                save(j)
            continue
        if user and j["user"] != user:
            continue
        if ids_ and str(j["id"]) not in ids_:
            continue
        if qos and j["qos"] not in qos:
            continue
        if states and j["state"] not in states:
            continue
        out.append(expand(fmt, j))
    if header and out:
        print("JOBID NAME STATE TIME QOS NODELIST(REASON)")
    print("\n".join(out))
    return 0


def cmd_sacctmgr(argv):
    qos = argv[argv.index("qos") + 1] if "qos" in argv and argv.index("qos") + 1 < len(argv) else None
    lim = limit(qos) if qos else None
    print("" if lim is None else lim)
    return 0 if lim is not None else 1


def cmd_scancel(argv):
    for a in argv:
        if a.startswith("-"):
            continue
        for part in a.split(","):
            try:
                j = load(part)
            except (OSError, ValueError):
                continue
            if j["state"] == "PENDING":
                remove(part)
            elif j["state"] == "RUNNING":
                stop(j, f"CANCELLED by {os.getuid()}")
    return 0


def cmd_sacct(argv):
    """One line per known job of -j: JobID|State|ExitCode|Submit|End|Elapsed|Reason (the -o fields relay asks for)."""
    def t(x):
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(x)) if x else "Unknown"
    out = []
    for i in (argv[argv.index("-j") + 1].split(",") if "-j" in argv else []):
        try:
            j = load(i)
        except (OSError, ValueError):
            continue
        ran = int(j["end"] - j["start"]) if j.get("start") and j.get("end") else 0
        out.append("|".join([str(j["id"]), j["state"], "0:0", t(j.get("submit")), t(j.get("end")),
                             f"{ran // 3600:02d}:{ran % 3600 // 60:02d}:{ran % 60:02d}", "None"]))
    print("\n".join(out))
    return 0


def cmd_srun(argv):
    """Run the job command here: skip srun options (and the -I wait), then exec the rest."""
    skip = {"-I", "-p", "--partition", "-J", "--job-name", "-c", "--cpus-per-task", "-t", "--time", "--mem",
            "-q", "--qos", "--gres", "--nodes", "-n", "--ntasks"}
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in skip:
            i += 2
            continue
        if a.startswith("-"):
            i += 1
            continue
        break
    if i >= len(argv):
        return 1
    os.execvp(argv[i], argv[i:])
    return 1


def main(cmd, argv):
    return {"sbatch": cmd_sbatch, "squeue": cmd_squeue, "sacctmgr": cmd_sacctmgr,
            "scancel": cmd_scancel, "srun": cmd_srun, "sacct": cmd_sacct}[cmd](argv)
'''


def setup_slurm_fake():
    os.makedirs(SL_JOBS, exist_ok=True)
    wb(os.path.join(SLDIR, "limits.json"), json.dumps({"gpu": SL_LIMIT}))
    wb(os.path.join(SLDIR, "slurm_fake.py"), SL_FAKE)
    for n in ("sbatch", "squeue", "sacctmgr", "scancel", "srun", "sacct"):
        p = os.path.join(BIN, n)
        wb(p, f'#!/usr/bin/env python3\nimport sys\nsys.path.insert(0, {SLDIR!r})\nimport slurm_fake\n'
              f'sys.exit(slurm_fake.main({n!r}, sys.argv[1:]))\n')
        os.chmod(p, 0o755)


def sjob(jid):
    return SF.load(jid)


def sjobs():
    return SF.jobs()


def sprobe():
    """The hub's probe over the fake ssh → sites/slurm.parse's result."""
    rc, out, err = RM.rsh(NAME, SL.probe(NAME))
    return SL.parse(out + err) if rc == 0 else None


def slurm_start(jid):
    """Start a pending job: run its copied script in a new session with Slurm's environment."""
    j = SF.load(jid)
    assert j["state"] == "PENDING", j
    env = dict(j["env"]) if str(j.get("export") or "ALL").split(",")[0] in ("ALL", "") else {}
    for v in proto.HUB_ONLY_ENV:
        env.pop(v, None)
    for part in str(j.get("export") or "").split(",")[1:]:
        if "=" in part:
            k, v = part.split("=", 1)
            env[k] = v
    env.update(SLURM_JOB_ID=str(jid), SLURM_JOB_NAME=j["name"], SLURM_SUBMIT_DIR=j["cwd"],
               SLURM_CPUS_ON_NODE=str(j["cpus"] or 1), SLURM_CPUS_PER_TASK=str(j["cpus"] or 1),
               SLURM_MEM_PER_NODE=str(j["mem_mb"]), SLURMD_NODENAME="node1")
    out = j["output"].replace("%x", j["name"]).replace("%j", str(jid)).replace("%A", str(jid))
    os.makedirs(os.path.dirname(out), exist_ok=True)
    f = open(out, "a")
    try:
        p = subprocess.Popen(["sh" if j.get("wrap") is not None else "bash", j["script"], *j["args"]], cwd=j["chdir"] or j["cwd"], env=env,
                             stdout=f, stderr=subprocess.STDOUT, start_new_session=True)
    finally:
        f.close()
    j.update(state="RUNNING", start=time.time(), end=None, pid=p.pid, pgid=os.getpgid(p.pid))
    SF.save(j)
    SL_PROCS[jid] = p
    SL_PGIDS.append(j["pgid"])
    threading.Thread(target=slurm_reap, args=(jid, p), daemon=True).start()
    return p


def slurm_reap(jid, p):
    rc = p.wait()
    try:
        j = SF.load(jid)
        if j["state"] == "RUNNING":
            j.update(state="COMPLETED", end=time.time(), rc=rc)
            SF.save(j)
    except OSError:
        pass


def slurm_wait(jid, timeout=60):
    p = SL_PROCS.get(jid)
    if p:
        p.wait(timeout)


def slurm_timeout(jid):
    """The time limit: SIGTERM, then SIGKILL after a few seconds."""
    j = SF.load(jid)
    SF.stop(j, "TIMEOUT")
    slurm_wait(jid)


def slurm_node_fail(jid):
    """The node died: SIGKILL at once, no release from the worker."""
    j = SF.load(jid)
    j.update(state="NODE_FAIL", end=time.time())
    SF.save(j)
    try:
        os.killpg(j["pgid"], signal.SIGKILL)
    except (ProcessLookupError, TypeError):
        pass
    slurm_wait(jid)


def slurm_cancel(jid):
    j = SF.load(jid)
    if j["state"] == "PENDING":
        SF.remove(jid)
    else:
        SF.stop(j, f"CANCELLED by {os.getuid()}")
        slurm_wait(jid)


def kill_running():
    """Kill running jobs (they are idle after their task is done); pending jobs stay."""
    for j in sjobs():
        if j["state"] == "RUNNING":
            slurm_node_fail(j["id"])


def clear_jobs():
    """Cancel every pending job and kill any left running (job failures keep no claims here)."""
    for j in sjobs():
        if j["state"] == "PENDING":
            SF.remove(j["id"])
    kill_running()


def remote_tasks():
    return {t["key"]: t for t in (relay.remote_status(NAME) or {}).get("taskq", {}).get("tasks", [])}


def slurm_output(jid):
    j = SF.load(jid)
    p = j["output"].replace("%x", j["name"]).replace("%j", str(jid)).replace("%A", str(jid))
    try:
        return open(p, errors="replace").read()
    except OSError:
        return ""


def add_slurm_task(key, pause=0, data="d1"):
    name = key.rsplit("/", 1)[-1]
    out = f"guest/e2e/r/{name}"
    cmd = f"python3 {{data}}/guest/e2e/code/toy.py --data {{data}}/guest/e2e/{data} --out {{data}}/{out}"
    if pause:
        cmd += f" --pause {pause}"
    p = os.path.join(T, "sheets", name + ".json")
    wb(p, json.dumps([sheet(key, ["guest/e2e/code", f"guest/e2e/{data}"], cmd, out, [NAME])], ensure_ascii=False))
    add_sheets(f"{p}")
    return out


def wait_task_done(key, timeout=180):
    wait(lambda: hub_tasks().get(key, {}).get("state") == "done", timeout, f"{key} done and fetched", every=1, act=check)


def part_logs(key):
    d = os.path.join(SR, proto.ROOT["data"], proto.TASK_LOGS)
    return sorted(os.path.join(d, f) for f in os.listdir(d) if f.startswith(proto.safe(key) + proto.SAFE)) if os.path.isdir(d) else []


def age_logs(key):
    """Age everything the queue looks at for 'still running': the part log, the training log and the output dir."""
    old = time.time() - 3600
    for p in part_logs(key):
        os.utime(p, (old, old))
    out = ((remote_tasks().get(key) or {}).get("params") or {}).get("out")
    d = os.path.join(SR, proto.ROOT["data"], out) if out else None
    if d and os.path.isdir(d):
        for dp, _, fs in os.walk(d):
            for f in fs:
                try:
                    os.utime(os.path.join(dp, f), (old, old))
                except OSError:
                    pass


def age_claim(key):
    """Make a dead job's claim stale: age the heartbeat and the part log (no 20-minute wait)."""
    d = os.path.join(SR, proto.ROOT["queue"], proto.QUEUE["claims"], proto.safe(key))
    info = os.path.join(d, proto.CLAIM_INFO)
    j = json.load(open(info))
    j["beat"] = time.time() - 3600
    wb(info, json.dumps(j))
    age_logs(key)


def setup_slurm():
    wb(os.path.join(HD, "guest/e2e/code/toy.py"), TOY)
    for i in (1, 2):
        wb(os.path.join(HD, f"guest/e2e/d{i}/a.txt"), text_of(i))


def step_slurm_deploy(bid):
    check(src_ok=False)
    check()
    roots = [m["root"] for m in M.MACHINES.values() if m.get("root")]
    cur = {r: os.path.basename(os.path.realpath(os.path.join(r, proto.ROOT["current"]))) for r in roots}
    step("first check: the bundle is deployed to the hub's store and to the Slurm executor",
         all(v == bid for v in cur.values()), cur)
    rs = relay.remote_status(NAME)
    step("the Slurm executor's queue is enabled and empty, it uses this bundle, and squeue shows no jobs",
         rs is not None and rs["bundle"] == bid and rs["taskq"]["enabled"] and rs["taskq"]["tasks"] == [] and rs["squeue"] == [], rs)


def step_slurm_submit(bid):
    K = "guest/e2e/sl1"
    add_slurm_task(K)
    check()  # stage only: topup reads the state from before the assignment
    step("the first check stages the task and submits no job", not [j for j in sjobs() if j["state"] in ("PENDING", "RUNNING")], sjobs())
    check()
    js = [j for j in sjobs() if j["state"] in ("PENDING", "RUNNING")]
    step(f"the next pass submits worker jobs for the staged task, up to the QOS limit ({SL_LIMIT})", len(js) == SL_LIMIT,
         [(j["id"], j["state"]) for j in js])
    j = js[0]
    a = j["argv"]
    step("sbatch argv: the job script and the start script, both under code/current",
         a[-2].endswith("/queue/worker.sbatch") and a[-1].endswith("/queue/worker_start.sh") and all("/code/current/" in x for x in a[-2:]), a)
    st = sprobe()
    step("the job is PENDING and the probe counts two queued of two allowed", j["state"] == "PENDING"
         and st is not None and st["counts"].get("gpu") == (SL_LIMIT, SL_LIMIT, SL_LIMIT), (j["state"], st))
    check()
    step("another check does not submit past the QOS limit",
         len([x for x in sjobs() if x["state"] in ("PENDING", "RUNNING")]) == SL_LIMIT, [(x["id"], x["state"]) for x in sjobs()])
    slurm_start(j["id"])
    wait_task_done(K)
    kill_running()  # the worker idles after finishing; leave only the pending job for the next case
    res = json.load(open(os.path.join(HD, "guest/e2e/r/sl1/result.json")))
    step("the started job claims the task, trains it and the hub fetches it back: real content",
         res["text"] == text_of(1) and res["total"] == 3 * sum(text_of(1).encode()) and res["start"] == 0, res)
    log = slurm_output(j["id"])
    step("the worker log names the job id and the bundle it runs from", f"job {j['id']} @" in log and f"code {bid}" in log, log[-800:])
    return j["id"]


def step_slurm_bundle_switch(oldbid, pending):
    """Switch bundles while a job is queued; it must start the new one (code/current is resolved then)."""
    K = "guest/e2e/sl2"
    add_slurm_task(K)
    check()  # stage
    check()  # one more job: one is still pending from the previous case
    pend = [j for j in sjobs() if j["state"] == "PENDING"]
    step("a queued job from before and a task staged now: the QOS is full again", len(pend) == SL_LIMIT,
         [(j["id"], j["state"]) for j in pend])
    with open(os.path.join(CONF, "machines.py"), "a") as f:  # harmless change: the bundle id changes
        f.write("\n# bundle switch test\n")
    nbid, _ = RB.build(None)
    commit = subprocess.run(["git", "-C", REPO, "rev-parse", "origin/main"], capture_output=True, text=True).stdout.strip()
    core = subprocess.run(["git", "-C", cfg.CORE, "rev-parse", RB.CORE_REF], capture_output=True, text=True).stdout.strip()
    ST.update_state(lambda st: st.setdefault("bundle_for", {}).update({relay.bundle_key(commit, core): nbid}))
    check()  # deploy the new bundle
    step("the executor switched to the new bundle while the job waits", relay.remote_status(NAME)["bundle"] == nbid,
         (relay.remote_status(NAME) or {}).get("bundle"))
    slurm_start(pending)
    wait_task_done(K)
    kill_running()
    log = slurm_output(pending)
    step("a job submitted before the switch starts the new bundle: the worker log shows its id", f"code {nbid}" in log, log[-800:])
    r = subprocess.run([sys.executable, os.path.join(CORE, "monitor", "show.py"), K, "--log", "--json"], capture_output=True, text=True)
    try:
        attempts = json.loads(r.stdout).get("attempts") or []
    except ValueError:
        attempts = []
    step("the task's part log records the new bundle as its code", r.returncode == 0 and attempts and attempts[0]["code"] == nbid,
         (r.stdout + r.stderr)[-500:])
    res = json.load(open(os.path.join(HD, "guest/e2e/r/sl2/result.json")))
    step("the task finishes on the new bundle with real content", res["text"] == text_of(1) and res["start"] == 0, res)
    return nbid


def step_slurm_timeout():
    clear_jobs()
    K = "guest/e2e/sl4"
    add_slurm_task(K, pause=600)
    check()  # stage
    check()  # submit
    pending = [j for j in sjobs() if j["state"] == "PENDING"]
    j = pending[0]
    slurm_start(j["id"])
    wait(lambda: os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl4/ckpt_02.json")), 120, "training finishes round 2", every=0.2)
    step("the job claims the task and trains", (remote_tasks().get(K) or {}).get("worker") == str(j["id"]), remote_tasks().get(K))
    slurm_timeout(j["id"])
    age_logs(K)  # a fresh part log counts as busy for FRESH_LOG; the test does not wait that long
    rq = remote_tasks().get(K) or {}
    log = slurm_output(j["id"])
    fail = os.path.join(SR, proto.ROOT["queue"], proto.QUEUE["failtail"], proto.safe(K))
    step("time limit: the job says so, training stopped, the claim is released, the checkpoint stays, no failure record",
         "got stop signal (likely the time limit)" in log and not os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl4/DONE"))
         and not rq.get("worker") and rq.get("state") == proto.S_FREE
         and os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl4/ckpt_02.json")) and not os.path.exists(fail),
         (rq, log[-800:]))
    slurm_start(pending[1]["id"])
    wait_task_done(K)
    res = json.load(open(os.path.join(HD, "guest/e2e/r/sl4/result.json")))
    step("a second job resumes from the checkpoint and finishes", res["start"] > 0 and res["total"] == 3 * sum(text_of(1).encode()), res)


def step_slurm_close_end():
    clear_jobs()
    K = "guest/e2e/sl5"
    add_slurm_task(K, pause=600)
    check()  # stage only
    cmd = SL.submit_cmd(NAME, "gpu", "00:10:00", "gpu")  # 10 minutes < MIN_LEFT (60): the job must end at once
    rc, out, err = RM.rsh(NAME, cmd)
    step("a job with a short time limit is submitted by hand", rc == 0 and out.strip().isdigit(), (rc, out, err))
    jid = int(out.strip().splitlines()[-1])
    slurm_start(jid)
    slurm_wait(jid, 60)
    log = slurm_output(jid)
    rq = remote_tasks().get(K) or {}
    step("a job close to its time limit claims nothing and says so", "less than 60 minutes left; ending the job" in log
         and not rq.get("worker") and not os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl5/ckpt_01.json")), (log[-800:], rq))
    return K


def step_slurm_node_fail(K):
    clear_jobs()
    check()  # topup sees the staged task from the previous case
    pend = [j for j in sjobs() if j["state"] == "PENDING"]
    j = pend[0]
    slurm_start(j["id"])
    wait(lambda: os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl5/ckpt_02.json")), 120, "training finishes round 2", every=0.2)
    slurm_node_fail(j["id"])
    rq = remote_tasks().get(K) or {}
    step("node failure: nobody released the claim", rq.get("worker") == str(j["id"]) and rq.get("state") == proto.S_CLAIMED, rq)
    fail = os.path.join(SR, proto.ROOT["queue"], proto.QUEUE["failtail"], proto.safe(K))
    step("node failure: no failure record (the worker never reported one; the claim only expires)",
         not os.path.exists(fail), os.listdir(os.path.dirname(fail)) if os.path.isdir(os.path.dirname(fail)) else [])
    age_claim(K)
    check()  # the stale claim is claimable again
    pend = [x for x in sjobs() if x["state"] == "PENDING"]
    step("the hub submits for the stale task", bool(pend), [(x["id"], x["state"]) for x in sjobs()])
    slurm_start(pend[0]["id"])
    wait_task_done(K)
    res = json.load(open(os.path.join(HD, "guest/e2e/r/sl5/result.json")))
    step("a new job reclaims the task and resumes from the checkpoint", res["start"] > 0, res)


def step_slurm_scancel():
    clear_jobs()
    K = "guest/e2e/sl7"
    add_slurm_task(K, pause=600)
    check()  # stage
    check()  # submit
    before = sprobe()["counts"]["gpu"][1]
    j = [x for x in sjobs() if x["state"] == "PENDING"][0]
    slurm_cancel(j["id"])
    after = sprobe()["counts"]["gpu"][1]
    step("scancel a pending job: the hub's next probe count drops", after == before - 1, (before, after))
    j = [x for x in sjobs() if x["state"] == "PENDING"][0]
    slurm_start(j["id"])
    wait(lambda: os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl7/ckpt_02.json")), 120, "training finishes round 2", every=0.2)
    check()  # the hub sees the job running K
    slurm_cancel(j["id"])
    age_logs(K)
    rq = remote_tasks().get(K) or {}
    step("scancel a running job follows the time-limit path: released, checkpoint kept, no failure",
         not rq.get("worker") and rq.get("state") == proto.S_FREE
         and os.path.exists(os.path.join(SR, "data/guest/e2e/r/sl7/ckpt_02.json"))
         and not os.path.exists(os.path.join(SR, proto.ROOT["queue"], proto.QUEUE["failtail"], proto.safe(K))), rq)
    check()
    import db as HDB
    import events as EV
    db = HDB.connect()
    try:
        ends = {json.loads(r["data"])["job"]: r["msg"] for r in EV.query(db, kind=proto.EV_JOB_END)}
    finally:
        db.close()
    step("the hub reads how the cancelled job ended (sacct) and records it once, in words", str(j["id"]) in ends
         and "was cancelled by you after running" in ends[str(j["id"])] and K in ends[str(j["id"])], ends)


def main_slurm():
    global SF
    setup_slurm_fake()
    sys.path.insert(0, SLDIR)
    import slurm_fake as SF  # noqa: E402  (written by setup_slurm_fake)
    bid = setup_common()
    setup_slurm()
    step_slurm_deploy(bid)
    rc, out = build_toy(NAME, run=run_local)
    step("the toy env is built on the Slurm executor", rc == 0 and os.path.isfile(os.path.join(SR, "state/envs/toy.ok")), out)
    step_slurm_submit(bid)
    pending = [j["id"] for j in sjobs() if j["state"] == "PENDING"][0]
    step_slurm_bundle_switch(bid, pending)
    step_slurm_timeout()
    left = step_slurm_close_end()
    step_slurm_node_fail(left)
    step_slurm_scancel()


# ======================================================================================================
# store: the hub, store and executor have different roots
# ======================================================================================================
KS = "guest/e2e/s1"
SRC_TXT = text_of(4)
EXP_PY = '''"""Experiment table for the end-to-end test (store): written by test_e2e.py. s1 done → mid (writes temp file a.part) → use (reads a.part); a.part is deleted after use is done."""
EXPERIMENTS = []
FINAL = [
    dict(name="mid", env="toy", inputs=["e2e/r/s1", "e2e/code"], out="e2e/mid", done="keep.txt", temp=["*.part"], out_gb=0.01,
         cmd="mkdir -p {data}/e2e/mid && python3 {data}/e2e/code/total.py {data}/e2e/r/s1/result.json > {data}/e2e/mid/a.part"
             " && echo ok > {data}/e2e/mid/keep.txt"),
    dict(name="use", env="toy", inputs=["e2e/mid", "e2e/code"], out="e2e/use", done="use.txt", out_gb=0.01,
         cmd="mkdir -p {data}/e2e/use && cat {data}/e2e/mid/a.part {data}/e2e/mid/keep.txt > {data}/e2e/use/use.txt"),
]
'''
TOTAL_PY = "import json, sys\nprint(json.load(open(sys.argv[1]))['total'])\n"
OUT_NAMES = ("result.json", "PROGRESS.json", "keep.txt", "use.txt", "train.log", "DONE")


def setup_store():
    wb(EXPS, EXP_PY)
    wb(os.path.join(SD, "e2e/code/toy.py"), TOY)
    wb(os.path.join(SD, "e2e/code/total.py"), TOTAL_PY)
    wb(os.path.join(SD, "e2e/d1/a.txt"), SRC_TXT)
    wb(os.path.join(T, "sheets/job.json"), json.dumps([dict(
        key=KS, env="toy", inputs=["e2e/code", "e2e/d1"],
        cmd="python3 {data}/e2e/code/toy.py --data {data}/e2e/d1 --out {data}/e2e/r/s1", out="e2e/r/s1", done=["DONE"],
        progress="progress_json", resume=["ckpt_*.json"], log="train.log", res={"gpus": 1}, nice=50, out_gb=0.01)], ensure_ascii=False))


def sha(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()


def files_under(d, skip=()):
    out = []
    for dp, dns, fs in os.walk(d):
        dns[:] = [x for x in dns if os.path.join(dp, x) not in skip]
        out += [os.path.join(dp, f) for f in fs]
    return out


def main_store():
    bid = setup_common()
    setup_store()
    step_deploy(bid)
    r = subprocess.run([sys.executable, os.path.join(CORE, "queue", "taskq.py"), "status", "--json"], capture_output=True, text=True)
    step("the hub is not the store and has no data dir: the hub queue state is computed on the store (site_ops facts) and readable (taskq status --json)",
         r.returncode == 0 and S.json_in(r.stdout) is not None, (r.stdout + r.stderr).strip()[-300:])
    M.MACHINES[NAME]["envs"] = ENVS
    try:
        E.build(NAME, "toy", run=run_local)
        got = None
    except E.EnvError as e:
        got = str(e)
    M.MACHINES[NAME]["envs"] = SITE["envs"]
    step("a spec env on an executor: the hub without root or transfer cannot put its packages there, and says so",
         got == f"the hub (hub) needs root and transfer to put toy's packages on {NAME}", got)
    add_sheets(f"{T}/sheets/job.json")
    import experiments as EX
    import migrate
    step("ordinary command submissions do not activate the legacy FINAL steps", EX.saved_plan() is None)
    migrate.freeze_tasks(True)
    step("explicit migration registers FINAL steps", {"mid", "use"} <= EX.saved_plan()["nodes"].keys())
    n0 = len(LOG)

    def finished():
        bt = hub_tasks()
        return all(bt.get(k, {}).get("state") == "done" for k in (KS, "mid", "use")) \
            and not os.path.exists(os.path.join(SD, "e2e/mid/a.part")) and not keys()
    wait(finished, 400, "s1 done → mid → use all done and fetched, a.part deleted, everything on the executor removed", every=2, act=lambda: check(adv=True))
    bt = hub_tasks()
    res = json.load(open(os.path.join(SD, "e2e/r/s1/result.json")))
    total = 3 * sum(SRC_TXT.encode())
    step("s1 fetched to the store: right content", res["text"] == SRC_TXT and res["total"] == total and res["start"] == 0, res)
    step("the two FINAL steps are queued by the experiment table (advance) and done on the executor",
         bt["mid"]["spec"].get("step") == "mid" and bt["use"]["spec"].get("step") == "use"
         and open(os.path.join(SD, "e2e/use/use.txt")).read() == f"{total}\nok\n", (bt.get("mid"), bt.get("use")))
    step("after the steps using mid are done, the temp file a.part is deleted on the store, keep.txt stays",
         not os.path.exists(os.path.join(SD, "e2e/mid/a.part")) and os.path.isfile(os.path.join(SD, "e2e/mid/keep.txt")),
         os.listdir(os.path.join(SD, "e2e/mid")))
    by = {}
    for m, o in ops():
        by.setdefault(o, set()).add(m)
    want = ("export", "push", "pull", "done", "rm", "collect", "probe")
    step("store operations (export, push, pull, done, rm, collect, probe) all run on the store", all(by.get(o) == {"store"} for o in want), by)
    step("the hub runs no site_ops operation itself (it has no root)", not any(m == HUB for m, _ in ops()), by)
    step("the store sends straight to the executor (over the tunnel)", any("tunnel transfer" in x and "site-res:" in x for x in LOG[n0:]), LOG[n0:][-30:])
    for out in ("e2e/r/s1", "e2e/mid", "e2e/use"):
        seq = pulled(out)
        done = {"e2e/r/s1": "DONE", "e2e/mid": "keep.txt", "e2e/use": "use.txt"}[out]
        step(f"{out} fetched into the store's data dir, the done marker placed last", seq and seq[-1] == f"{out}/{done}", seq)
    step("the executor's tasks and the hub's records of them are gone", not keys() and relay.remote_status(NAME)["taskq"]["tasks"] == [], keys())
    left = sorted(os.path.relpath(p, SD) for p in files_under(SD))
    extra = [p for p in left if not p.startswith(("e2e/code/", "e2e/d1/", "e2e/r/s1/", "e2e/mid/", "e2e/use/", proto.TASK_LOGS + "/", proto.SEGLOG_CACHE, proto.PROGRESS_CACHE))]
    step("the store's data dir has only inputs, results, part logs and what was read from them", not extra, extra)
    # the hub's disk: everything under T except the other machines (the store's and executor's root and data dir, their temp dirs)
    other = {os.path.join(T, x) for x in ("sr", "sd", "r")} | set(glob.glob(os.path.join(T, "tmp_fake-*")))
    datas = {sha(p): os.path.relpath(p, SD) for p in files_under(SD) if os.path.getsize(p) >= 16}
    mine = [p for p in files_under(T, skip=other | {ORDER}) if os.path.isfile(p) and not os.path.islink(p)]
    copies = [(os.path.relpath(p, T), datas[sha(p)]) for p in mine if os.path.getsize(p) >= 16 and sha(p) in datas]
    named = [os.path.relpath(p, T) for p in mine if os.path.basename(p) in OUT_NAMES
             or re.fullmatch(r"ckpt_\d+\.json|.*\.part", os.path.basename(p))]
    step("no data files were written on the hub's disk (no input or result copies on the hub, none in the state dir)", not copies and not named, (copies[:5], named[:5]))


# ======================================================================================================
def cleanup():
    # resident workers: stopped through their jobs (a worker stops its trainings), killed if still there after a while
    dirs = [jobs_dir(m["root"]) for m in M.MACHINES.values() if m.get("scheduler") == "resident"]
    for d in dirs:
        for j in J.jobs(d):
            if j["state"] == "running":
                J.stop(d, j["id"])
    t0 = time.time()
    while time.time() - t0 < 15 and any(j["state"] == "running" for d in dirs for j in J.jobs(d)):
        time.sleep(0.5)
    for d in dirs:
        for j in J.jobs(d):
            if j["state"] == "running":
                J.stop(d, j["id"], "KILL")
    # jobs the fake Slurm started: only the process groups it recorded
    for pgid in SL_PGIDS:
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(pgid, sig)
            except ProcessLookupError:
                break
            time.sleep(0.2)
    for p in list(SL_PROCS.values()):
        try:
            p.wait(5)
        except subprocess.TimeoutExpired:
            pass
    # stop only processes started from this temp dir (workers, training, tunnel servers)
    pids = set()
    pids |= set(subprocess.run(["pgrep", "-f", T], capture_output=True, text=True).stdout.split())
    for pid in pids:
        if int(pid) != os.getpid():
            try:
                os.kill(int(pid), signal.SIGTERM)
            except ProcessLookupError:
                pass


def main():
    try:
        if LAYOUT == "together":
            main_together()
        elif LAYOUT == "store":
            main_store()
        else:
            main_slurm()
    except Exception as e:  # noqa: BLE001
        if not isinstance(e, AssertionError) or str(e) not in FAILS:
            print(f"FAIL:{type(e).__name__}: {e}")
            traceback.print_exc(file=sys.stdout)
            FAILS.append(str(e))
        print("--- latest check messages ---\n" + "\n".join(LOG[-30:]))
        if KEEP:
            print(f"temp dir {T}")
    finally:
        cleanup()
    print("all passed" if not FAILS else f"{len(FAILS)} failures")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())

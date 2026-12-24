#!/usr/bin/env python3
"""Tests sites/envs.py and spec-built envs in the machine table: specs load, activation, no sending while .ok does not
match, build scripts from format-2 locks (a Python env from its standalone Python, a venv on its base, a conda env by
micromamba) run on the CPU only and offline, the sha256 check of each package; a venv is built for real on this machine.

    python3 sites/test_envs.py [--real]

--real: lock a Python env (standalone Python 3.12 + six) and a conda env (zlib) with the real network into a temp
wheelhouse, then build them and a venv on the Python env offline.
"""
import copy
import glob
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of this scheduler code
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import proto  # noqa: E402
import envs as E  # noqa: E402
M = E.M
import refill  # noqa: E402

ok = fixture.ok


# ---------- specs ----------
names = sorted(os.path.basename(p)[:-4] for p in glob.glob(os.path.join(M.SPECS, "*.yml")))
ok("specs for base, alt, alt2 and stats", {"base", "alt", "alt2", "stats"} <= set(names))
for n in names:
    try:
        sp = E.load(n)
        E.check_file(n)
        good = True
    except E.EnvError as e:
        print("  ", e)
        good = False
    ok(f"{n}.yml loads and has a check", good)
    ok(f"{n}.check.py compiles", bool(compile(open(E.check_file(n), encoding="utf-8").read(), n, "exec")))
ok("alt builds on base", E.load("alt")["base"] == "base")
def pin_env(root, rel):
    env, contents = E.workspace_spec(root, rel)
    return E.pin_workspace(env, rel, contents)


def env_error(fn, *args, **kw):
    try:
        fn(*args, **kw)
    except E.EnvError as e:
        return str(e)
    return ""


with patch.dict(sys.modules, yaml=None):
    msg = env_error(E.load, "alt")
ok("without PyYAML: reading a spec is an EnvError saying to install PyYAML on the hub", "install PyYAML on the hub" in msg
   and "alt.yml" in msg, msg)
ok("base has a cu128 variant", "cu128" in E.load("base")["torch"])

SAVE_SPECS = M.SPECS
M.SPECS = fixture.tmpdir(prefix="specs.", dir=os.environ.get("TMPDIR"))


def spec_err(text):
    open(f"{M.SPECS}/x.yml", "w").write(text)
    return env_error(E.load, "x")


ok("spec: exactly one of base, python, conda", "write one of base" in spec_err('python: "3.12"\nchannels: [c]\nconda: [x]\n')
   and "got none" in spec_err("pip: [six]\n") and "write one of base" in spec_err('base: b\npython: "3.12"\n'))
ok("spec: python is a version in quotes (3.10 unquoted is the number 3.1)", "in quotes" in spec_err("python: 3.10\n")
   and "in quotes" in spec_err('python: "3"\n') and spec_err('python: "3.10.12"\n') == "" and spec_err('python: "3.12"\n') == "")
ok("spec: a conda env needs channels and has no pip / torch", "needs channels" in spec_err("conda: [r-base]\n")
   and "needs channels" in spec_err("channels: [c]\nconda: [r-base]\npip: [six]\n") and spec_err("channels: [c]\nconda: [r-base]\n") == "")
ok("spec: channels only with conda; override_channels is gone (channels always override)",
   "only for a conda env" in spec_err('python: "3.12"\nchannels: [c]\n')
   and "unknown fields in x.yml: override_channels" in spec_err("channels: [c]\noverride_channels: true\nconda: [r-base]\n"))
ok("spec: a venv (base) has no torch", "no torch" in spec_err("base: b\ntorch:\n  default: {index_url: u, packages: [torch]}\n"))
for bad in ("pip: six", "pip_no_deps: [true]", "torch: {default: null}", "torch: {default: {packages: [torch]}}",
            "torch: {default: {index_url: u, packages: torch}}", "torch: {default: {index_url: u, packages: [torch], pkg: 1}}"):
    ok(f"reject malformed packages or torch variants before locking: {bad}", bool(spec_err('python: "3.12"\n' + bad)))
ok("reject an unknown placeholder even in a torch package list",
   "unknown package placeholder(s): bad" in spec_err('python: "3.12"\ntorch: {default: {index_url: u, packages: ["torch{bad}"]}}'))
ok("conda and channels require lists", bool(spec_err("channels: c\nconda: [x]")) and bool(spec_err("channels: [c]\nconda: x")))
M.SPECS = SAVE_SPECS

# ---------- fake machines ----------
SAVE_M = copy.deepcopy(M.MACHINES)
M.MACHINES["tsite"] = dict(label="test", hostname=r"tsite-host", ssh="tsite", scheduler="resident", root="/r/x1",
                           envs={"base": ("spec", "cu128"), "alt": "spec", "old": ("venv", "/opt/v/old")}, workers=[dict(gpu="0")])
M.MACHINES["tslurm"] = dict(label="test slurm", hostname=r"tslurm-host", ssh="tslurm", scheduler="slurm", root="/s/y",
                            envs={"base": "spec"}, jobs=dict(gpu=dict(partition="gpu-x")), env_job="-p cpu-x --qos=normal -c 4 --mem=4G")

a = M.activate("tsite", "alt")
ok("a spec env activates through .activate under the root, leaving any active venv first",
   a.endswith("source /r/x1/envs/alt/.activate") and "VIRTUAL_ENV" in a)
ok("a venv entry activates through its bin/activate", M.activate("tsite", "old").endswith("\nsource /opt/v/old/bin/activate"))
ok("an env not in envs → None", M.activate("tsite", "nosuch") is None)
ok("no worker_env → no worker activation (python3 from PATH)", M.worker_activate("tsite") is None)
M.MACHINES["tsite"]["worker_env"] = "alt"
ok("worker_env → activated as for tasks (spec: its .activate)", M.worker_activate("tsite") == M.activate("tsite", "alt"))
M.MACHINES["tsite"]["worker_env"] = "old"
ok("worker_env a venv entry → its bin/activate", M.worker_activate("tsite") == M.activate("tsite", "old"))
del M.MACHINES["tsite"]["worker_env"]
r = subprocess.run([sys.executable, os.path.join(HERE, "mtab.py"), "worker-activate", "site-res"], capture_output=True, text=True)
r2 = subprocess.run([sys.executable, os.path.join(HERE, "mtab.py"), "worker-activate", "hub-nosuch"], capture_output=True, text=True)
ok("mtab.py worker-activate: the worker_env's activation; an unknown machine → exit 4", r.returncode == 0
   and r.stdout.strip().endswith("/venv/w0/bin/activate") and r2.returncode == proto.EXIT["gone"], r.stdout + r.stderr)
ok("without .ok a spec env is not ready, a venv one always is", M.ready_envs("tsite") == {"old"})
# ---------- without a lock nothing is built; the runner ----------
for what, f in (("build_script", lambda: E.build_script("tsite", "alt", store="/r/x1/pkgs")),
                ("build (dry run)", lambda: E.build("tsite", "base", dry=True, run=lambda *a, **k: (_ for _ in ()).throw(AssertionError("ran"))))):
    msg = env_error(f)
    ok(f"no lock: {what} refuses, naming the lock command", "has no lock" in msg and "taskq env lock" in msg, msg)
ok("an env not built from a spec → error", env_error(E.build_script, "tsite", "old"))


def sha(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()


def write_lock(specs, env, v, python=None, micromamba=None, conda=(), pip=(), base=None):
    """A format-2 lock; base: the base env's name (its lock of the same variant must exist)."""
    if base:
        base = dict(name=base, variant=v, lock_sha256=hashlib.sha256(E.lock_bytes(f"{specs}/{base}.{v}.lock.json")).hexdigest())
    lk = dict(format=proto.LOCK_FORMAT, name=env, variant=v, spec_sha256=sha(f"{specs}/{env}.yml"), platform={}, base=base,
              python=python, micromamba=micromamba, conda=list(conda), pip=list(pip))
    json.dump(lk, open(f"{specs}/{env}.{v}.lock.json", "w"))
    return lk


ok("no lock cannot produce a ready version", E.spec_hash("base", "cu128") is None)
M.SPECS = fixture.tmpdir(prefix="locked-specs.")
for env in ("base", "alt"):
    shutil.copy(f"{SAVE_SPECS}/{env}.yml", M.SPECS)
for variant in ("default", "cu128"):
    write_lock(M.SPECS, "base", variant, python=dict(fn="python.tar.gz", sha256="1" * 64, size=1))
write_lock(M.SPECS, "alt", "cu128", base="base")
h = E.spec_hash("base", "cu128")


def ready(oks):
    return M.ready_envs("tsite", E.site_states("tsite", dict(envs_st={e: dict(ok=v, built=v, active=True) for e, v in (oks or {}).items()})))


ok("ready only when .ok matches", ready({"base": h}) == {"old", "base"} and ready({"base": E.spec_hash("base")}) == {"old"})
ok(".ok from an old spec → not ready", ready({"base": "0" * 64}) == {"old"})
ok("all envs of the existing machine entries (venvs) are ready",
   all(M.ready_envs(n) == set(M.machine(n).get("envs") or {}) for n in SAVE_M))

# ---------- sending gate (refill.choose: this machine's Site.envs = ready envs) ----------
TASKS = [dict(key=k, nice=0, order=i, spec=dict(env=e, device="gpu"))
         for i, (k, e) in enumerate(zip("abc", ("base", "old", "alt")))]


def got(oks):
    site = refill.Site("tsite", {"gpu": refill.Ready("gpu", 9)}, envs=ready(oks), root=(1, 1000.0))
    decisions = refill.choose(TASKS, {"tsite": site})
    return sorted(k for k, d in decisions.items() if d["op"] == "take")


ok("no .ok: only tasks for the venv env are sent", got(None) == ["b"])
ok("base .ok matches: base tasks are sent too", got({"base": h}) == ["a", "b"])
ok("alt .ok is old: not sent", got({"base": h, "alt": "x"}) == ["a", "b"])

cmd = E.runner("tsite")
ok("resident executor: nice, no GPUs visible, runs on that machine", "nice -n 10 env CUDA_VISIBLE_DEVICES=" in cmd and "srun" not in cmd)
cmd = E.runner("tslurm")
ok("Slurm: srun in the CPU partition, queue and wait (no -I)", cmd.count("srun -p cpu-x") == 1 and "gres" not in cmd and " -I" not in cmd)
M.MACHINES["tslurm"]["env_job"] = "-p gpu-a --gres=gpu:1"
ok("env_job asks for a GPU → error", env_error(E.runner, "tslurm"))

# ---------- states ----------
def fake(rows):
    def op(name, what, data, timeout=None):
        assert what == "env_states" and data["env_root"] == M.env_root(name) and sorted(data["envs"]) == ["alt", "base"], (what, data)
        return dict(envs_st={k: dict(dict(ok="", failed="", building="", active=False), **v) for k, v in rows.items()}, now=now)
    return op


def failed(name, what, data, timeout=None):
    raise RuntimeError("env_states failed")


now = 2_000_000_000
st = E.states("tsite", run_op=fake(dict(base=dict(ok=h, built=h, active=True), alt={})))
ok("states: ok, not built, a venv one is not spec-built", st == {"old": "not spec-built", "base": "ok", "alt": "not built"})
st = E.states("tsite", run_op=fake(dict(base=dict(ok=h, failed=f"{h} {now} 3", active=True))))
ok("a failed recheck beats a stale success for the same hash", st["base"] == "check failed" and "base" not in M.ready_envs("tsite", st))
uh = E.spec_hash("alt", E.spec_variant("tsite", "alt"))
st = E.states("tsite", run_op=fake(dict(base=dict(ok="0" * 64, active=True), alt=dict(failed=uh))))
ok("states: spec changed, check failed", st["base"] == "spec changed" and st["alt"] == "check failed")
st = E.states("tsite", run_op=fake(dict(base=dict(building=f"{h} {now - 60}"), alt=dict(building=f"{uh} {now - 7 * 3600}"))))
ok("states: building, building for a long time", st["base"] == "building" and st["alt"] == "building (may have stopped)")
for bad_building in ("digest", "digest never", "digest 1234567890123", "digest 999999999999"):
    bad_state = E.classify({"base": dict(building=bad_building)}, {"base": "default"}, now)
    ok("an invalid or far-future build marker never looks active forever",
       bad_state["base"] == proto.ENV_STATE["stopped"], bad_building)
ok("unreachable or the read failed → None", E.states("tsite", run_op=failed) is None)

verified, variants = {}, {}
observed = dict(envs_st={"base": dict(ok=h, built=h, active=True), "alt": dict(ok=uh, built=uh, active=True)})
st = E.site_states("tsite", observed, verified=verified, variants=variants)
ok("the same observation supplies the verified versions and inherited variants",
   st == {"base": "ok", "alt": "ok"} and verified == {"base": h, "alt": uh} and variants == {"base": "cu128", "alt": "cu128"})
for row in (None, dict(ok=h, active=True), dict(ok=h, built=h), dict(ok=h, built="0" * 64, active=True),
            dict(ok=h, built=h, active=False), dict(ok=h, built=h, active=True, building=123)):
    verified = {}
    st = E.site_states("tsite", dict(envs_st={"base": row}), verified=verified)
    ok("incomplete evidence cannot supply a placement pin", st["base"] != "ok" and not verified)
with patch.dict(M.MACHINES["tsite"]["envs"], unavailable="spec"):
    st = E.site_states("tsite", observed)
    ok("a missing declared spec remains visible and prevents false all-ready output",
       st["unavailable"] == proto.ENV_STATE["invalid"] and E.todo("tsite", st) == [("unavailable", "default")])
for bad_remote in (dict(envs_st=["base"], now=now), dict(envs_st=observed["envs_st"], now="bad")):
    ok("malformed remote observations cannot confirm readiness",
       set(E.site_states("tsite", bad_remote).values()) == {proto.ENV_STATE["unobserved"]})
M.SPECS = SAVE_SPECS

# ---------- taskq site env: one hub job per machine; --wait builds here, base envs first ----------
import envs_cli  # noqa: E402
import jobs  # noqa: E402


def cli(*argv, states=None, build=None, add=None):
    """envs_cli.main with states / build / jobs.add replaced → (exit code, stdout + stderr)."""
    save = E.states, E.build, jobs.add
    E.states = lambda name, run=None: dict(states) if states is not None else None
    E.build = build or (lambda *a, **k: (_ for _ in ()).throw(AssertionError("built")))
    jobs.add = add or (lambda *a: (_ for _ in ()).throw(AssertionError("started a job")))
    try:
        rc, out, _ = fixture.capture(envs_cli.main, list(argv), combined=True, exit_code=True)
        return rc, out
    finally:
        E.states, E.build, jobs.add = save


adds = []
rc, out = cli("env", "tsite", "--build", add=lambda *a, **k: adds.append(a) or 41)
ok("taskq site env <machine> --build: starts one hub job (step env_build, key the machine) that runs --wait, prints its id and how to follow it, returns",
   rc == 0 and len(adds) == 1 and adds[0][:2] == (proto.ENV_BUILD, "tsite") and adds[0][3] == "tsite"
   and adds[0][2].endswith("envs_cli.py env key:tsite --build --wait") and "job 41" in out and "taskq jobs" in out and "taskq site env tsite" in out, (adds, out))
adds.clear()
rc, out = cli("env", "tsite", "--build", "alt", "base", add=lambda *a, **k: adds.append(a) or 42)
ok("named envs go into the job's command", rc == 0 and adds[0][2].endswith("env key:tsite --build alt base --wait"), adds)
with patch.object(E.M, "pause_set", lambda n, t=None: "maintenance" if n == "tsite" else None):
    rc, out = cli("env", "tsite", "--build", add=lambda *a, **k: adds.append(a) or 43)
    rcw, outw = cli("env", "tsite", "--build", "--wait")
ok("a pausing or paused machine: taskq site env --build starts no job and --wait builds nothing, both with exit paused",
   rc == rcw == proto.EXIT["paused"] and len(adds) == 1 and "maintenance" in out and "maintenance" in outw, (rc, out, rcw, outw))


def busy(*a, **k):
    raise jobs.Busy("env_build:tsite is already running (job 41)")


rc, out = cli("env", "tsite", "--build", add=busy)
ok("a build of that machine is running: say so, exit non-zero, start nothing", rc == proto.EXIT["job_busy"] and "running already" in out, out)
ok("--variant with more than one env, or an unknown env: refused before starting anything",
   cli("env", "tsite", "--build", "alt", "base", "--variant", "x")[0] == 2 and cli("env", "tsite", "--build", "nosuch")[0] == proto.EXIT["gone"])
ok("manual environments without a spec cannot schedule a managed build",
   cli("env", "tsite", "--build", "old")[0] == proto.EXIT["gone"])
ok("an unobserved environment does not launch a default build",
   cli("env", "tsite", "--build", "--wait", states={"base": "ok", "alt": proto.ENV_STATE["unobserved"]})[0] == 1)
built = []


def fake_build(name, env, v=None, say=print, **kw):
    built.append((env, v))
    return (1, "check failed") if env in fail else (0, f"{env} built")


fail = set()
rc, out = cli("env", "tsite", "--build", "--wait", states={"old": "not spec-built", "base": "not built", "alt": "spec changed"}, build=fake_build)
ok("--wait, no env named: every spec env not ready, base env first, each with its variant", rc == 0 and built == [("base", "cu128"), ("alt", "cu128")], (built, out))
built.clear()
rc, out = cli("env", "tsite", "--build", "--wait", states={"old": "not spec-built", "base": "ok", "alt": "check failed"}, build=fake_build)
ok("--wait: envs already ok are left alone", rc == 0 and built == [("alt", "cu128")], built)
built.clear()
rc, out = cli("env", "tsite", "--build", "--wait", states={"old": "not spec-built", "base": "ok", "alt": "ok"}, build=fake_build)
ok("--wait: nothing to build → exit 0, says so", rc == 0 and built == [] and "ready" in out, out)
fail = {"base"}
rc, out = cli("env", "tsite", "--build", "--wait", states={"old": "not spec-built", "base": "no space", "alt": "not built"}, build=fake_build)
ok("--wait: a failed build fails the run; an env on that base is not built", rc == 1 and built == [("base", "cu128")]
   and "base env base is not ready" in out, (built, out))
built.clear()
fail = set()
rc, out = cli("env", "tsite", "--build", "alt", "base", "--wait", states={"old": "not spec-built", "base": "ok", "alt": "ok"}, build=fake_build)
ok("--wait with named envs: built even when ok, base env first", rc == 0 and built == [("base", "cu128"), ("alt", "cu128")], built)
built.clear()
rc, out = cli("env", "tsite", "--build", "--wait", states=None, build=fake_build)
ok("--wait: machine not reachable → exit 1, nothing built", rc == 1 and built == [] and "cannot reach" in out, out)
ok("a query never accepts implicit builds or abbreviated options",
   all(cli("env", "tsite", arg)[0] == 2 for arg in ("alt", "--wait", "--buil", "-n")))
rc, out = cli("env", "tsite", "--build", "-n", states={"base": "not built"})
ok("preview without a name lists planned builds", rc == 0 and "would build base" in out, out)
rc, out = cli("env", "tsite", states={"old": "not spec-built", "base": "ok"})
ok("query: each env's state, nothing started", rc == 0 and "base\tok" in out, out)

M.MACHINES.clear()
M.MACHINES.update(SAVE_M)

# ---------- an env named by a workspace's env file: locked once per content ----------
SAVE_STATE = os.environ.get("TASKQ_STATE")
os.environ["TASKQ_STATE"] = fixture.tmpdir(prefix="state.", dir=os.environ.get("TMPDIR"))
import envlock  # noqa: E402
import time  # noqa: E402
locked, lock_fail = [], []


class FakeLocker:
    def __init__(self, log=None, **kw):
        pass

    def lock(self, env, v="default"):
        if lock_fail:
            raise envlock.LockError(lock_fail[0])
        locked.append((env, v))
        y = open(M.spec_path(env), "rb").read()
        with open(M.lock_path(env, v), "w") as f:
            json.dump(dict(format=proto.LOCK_FORMAT, name=env, variant=v, spec_sha256=hashlib.sha256(y).hexdigest(),
                           python=dict(fn="python-fixture.tar.gz", sha256="0" * 64, size=0)), f)


SAVE_LK = envlock.Locker
envlock.Locker = FakeLocker
WSD = fixture.tmpdir(prefix="ws.", dir=os.environ.get("TMPDIR"))
open(f"{WSD}/environment.yml", "w").write('python: "3.12"\npip: [six]\n')
open(f"{WSD}/bad.yml", "w").write("pip: [six]\n")
try:
    e1 = pin_env(WSD, "environment.yml")
    e1b = pin_env(WSD, "environment.yml")
    ok("an env file: named ws- and the start of its sha256, spec kept in the hub state, locked once", proto.is_ws_env(e1)
       and e1 == proto.WS_ENV_PREFIX + hashlib.sha256(open(f"{WSD}/environment.yml", "rb").read()).hexdigest()[:proto.WS_ENV_HASH]
       and M.spec_path(e1).startswith(os.environ["TASKQ_STATE"]) and e1b == e1 and locked == [(e1, "default")], locked)
    W2 = fixture.tmpdir(prefix="ws2.", dir=os.environ.get("TMPDIR"))
    shutil.copy(f"{WSD}/environment.yml", W2)
    ok("same content from another workspace: the same env, no new lock", pin_env(W2, "environment.yml") == e1
       and len(locked) == 1)
    open(f"{WSD}/environment.yml", "a").write("# changed\n")
    e2 = pin_env(WSD, "environment.yml")
    ok("changed content: a new env, locked", e2 != e1 and locked[-1] == (e2, "default"))
    ok("workspace_spec: the name and bytes only, nothing locked", E.workspace_spec(WSD, "environment.yml")[0] == e2 and len(locked) == 2)
    path = M.lock_path(e1, "default")
    with open(path) as f:
        good = json.load(f)
    cases = ("{broken", "[]", json.dumps(dict(good, format="unsupported")),
             json.dumps(dict(good, variant="different")), json.dumps(dict(good, python={"fn": "missing-digest"})))
    for bad in cases:
        with open(path, "w") as f:
            f.write(bad)
        before = len(locked)
        ok("workspace env does not reuse an invalid lock: " + bad[:18], pin_env(W2, "environment.yml") == e1
           and len(locked) == before + 1 and E.load_lock(e1, "default") == good)
    with open(path, "w") as f:
        f.write("{broken")
    lock_fail.append("fixture could not regenerate the lock")
    msg = env_error(pin_env, W2, "environment.yml")
    ok("a workspace env is not published if rebuilding its invalid lock fails", "fixture could not regenerate" in msg, msg)
    lock_fail.clear()
    pin_env(W2, "environment.yml")
    from concurrent.futures import ThreadPoolExecutor
    open(f"{W2}/environment.yml", "a").write("# fresh parallel env\n")
    before = len(locked)
    import common as C
    original_write = C.atomic_write
    staged_specs = []

    def slow_spec_write(path, data, *a, **kw):
        if path.endswith(".yml"):
            staged_specs.append(path)
            time.sleep(0.05)
        return original_write(path, data, *a, **kw)

    with patch.object(C, "atomic_write", side_effect=slow_spec_write), ThreadPoolExecutor(2) as pool:
        out = list(pool.map(lambda _: pin_env(W2, "environment.yml"), range(2)))
    ok("parallel submissions of the same workspace environment publish the spec and solve only once",
       out[0] == out[1] and len(locked) == before + 1 and staged_specs == [M.spec_path(out[0])])
    msgs = {}
    for what, rel in (("missing", "nosuch.yml"), ("outside", "../x.yml"), ("bad spec", "bad.yml")):
        msgs[what] = env_error(pin_env, WSD, rel)
    ok("not a file in the workspace, or a bad spec → EnvError naming the file", "no such file inside the workspace" in msgs.get("missing", "")
       and "no such file inside the workspace" in msgs.get("outside", "") and "got none" in msgs.get("bad spec", "")
       and msgs["bad spec"].startswith("env bad.yml: "), msgs)
    open(f"{WSD}/environment.yml", "a").write("# again\n")
    lock_fail.append("no such package: six==99")
    msg = env_error(pin_env, WSD, "environment.yml")
    ok("a failed lock → EnvError with the lock's reason", "locking it (default) failed" in msg and "six==99" in msg, msg)
    lock_fail.clear()
    ok("a plain env name is not an env file", not E.ws_file("base") and E.ws_file("environment.yml") and E.ws_file("e.yaml")
       and not proto.is_ws_env("base") and not proto.is_ws_env("ws-xyz"))
    M.MACHINES["tsite"] = dict(label="test", hostname=r"tsite-host", ssh="tsite", scheduler="resident", root="/r/x1",
                               envs={"base": ("spec", "cu128")}, workers=[dict(gpu="0")])
    ok("a workspace env activates on any executor as a spec env", M.activate("tsite", e1).endswith(f"source /r/x1/envs/{e1}/.activate")
       and M.activate("tsite", "nosuch") is None)
    tq_ = [dict(state="free", spec=dict(env=[e1, "base"])), dict(state=proto.S_DONE, spec=dict(env=e2)), dict(state="free", spec=dict(env="base"))]
    ok("ws_of: the workspace envs of tasks not done", E.ws_of(tq_) == [e1])
    hv = E.spec_hash(e1)
    jobs_ = [dict(id="j1", name=f"{proto.ENV_BUILD}:tsite", envs=[e1], state="running", started=time.time() + 5)]
    row = dict(ok="", failed="", building="", active=False)
    v = E.ws_view("tsite", dict(envs_st={e1: row}, now=time.time()), [e1], jobs_)
    ok("ws_view: not built, a build job running → building", v[e1] == proto.ENV_STATE["building"], v)
    v = E.ws_view("tsite", dict(envs_st={e1: dict(row, ok=hv, active=True, built=hv)}, now=time.time()), [e1], jobs_)
    ok("ws_view: built (.ok matches) → ok", v[e1] == proto.ENV_STATE["ok"], v)
    failed_job = dict(jobs_[0], envs=[e1, e2], state="failed", rc=1, ended=time.time())
    rows = {e1: dict(row, failed=f"{hv} 100 rc 1"), e2: dict(row, failed=f"{hv} 100 rc 1")}
    v = E.ws_view("tsite", dict(envs_st=rows, now=time.time()), [e1, e2], [failed_job])
    ok("batch failure is attributed only to the version carrying the failure marker",
       v[e1] == proto.ENV_STATE["failed"] and v[e2] == proto.ENV_STATE["missing"], v)
    builds = []
    def schedule(*args, **kw):
        builds.append((args, kw))
        return 88
    ok("a failed batch does not immediately trigger another automatic build",
       envs_cli.submit("tsite", [e2], previous=[failed_job], add=schedule) is None and not builds)
    expired = dict(failed_job, ended=time.time() - proto.PASS_EVERY - 1)
    ok("automatic builds can retry after a pass and share manual job submission",
       envs_cli.submit("tsite", [e2], previous=[expired], add=schedule) == 88
       and builds[0][0][:2] == (proto.ENV_BUILD, "tsite") and builds[0][1] == {"envs": [e2]})
finally:
    envlock.Locker = SAVE_LK
    if SAVE_STATE is None:
        os.environ.pop("TASKQ_STATE", None)
    else:
        os.environ["TASKQ_STATE"] = SAVE_STATE

M.MACHINES.clear()
M.MACHINES.update(SAVE_M)

# ---------- lock files: offline builds ----------
import base64  # noqa: E402
import zipfile  # noqa: E402
import relay_remote as RM  # noqa: E402


def md5(p):
    return hashlib.md5(open(p, "rb").read()).hexdigest()


def tiny_wheel(d, name="tinypkg", ver="0.1"):
    """A minimal installable wheel (pure Python) → path."""
    fn = f"{d}/{name}-{ver}-py3-none-any.whl"
    di = f"{name}-{ver}.dist-info"
    files = {f"{name}/__init__.py": f"VERSION = {ver!r}\n",
             f"{di}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: {ver}\n",
             f"{di}/WHEEL": "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"}
    rec = [f"{k},sha256={base64.urlsafe_b64encode(hashlib.sha256(v.encode()).digest()).rstrip(b'=').decode()},{len(v.encode())}"
           for k, v in files.items()] + [f"{di}/RECORD,,"]
    with zipfile.ZipFile(fn, "w") as z:
        for k, v in files.items():
            z.writestr(k, v)
        z.writestr(f"{di}/RECORD", "\n".join(rec) + "\n")
    return fn


def put(wh, p):
    """Put a file into the wheelhouse (<first two>/<sha256>) → the common fields of a lock entry."""
    h = sha(p)
    os.makedirs(f"{wh}/{h[:2]}", exist_ok=True)
    shutil.copy(p, f"{wh}/{h[:2]}/{h}")
    return dict(fn=os.path.basename(p), size=os.path.getsize(p), sha256=h, url="file://" + p)


FAKE_PY = '#!/bin/bash\necho "fake python3 $* PIP_NO_INDEX=${PIP_NO_INDEX:-}"\nif [[ ${1:-} == - ]]; then cat > /dev/null; fi\n'
FAKE_MM = ('#!/bin/bash\necho "fake micromamba $* MAMBA_ROOT_PREFIX=${MAMBA_ROOT_PREFIX:-} CONDA_PKGS_DIRS=${CONDA_PKGS_DIRS:-}"\n'
           'cat "${@: -1}"\nexit 7\n')
LD = fixture.tmpdir(prefix="envlock.", dir=os.environ.get("TMPDIR"))
SAVE_ST = os.environ.get("TASKQ_STATE")
os.makedirs(f"{LD}/specs")
for n in ("pbase", "cbase", "tiny"):
    open(f"{LD}/specs/{n}.check.py", "w").write("import sys\nprint('ok', sys.prefix)\n")
open(f"{LD}/specs/pbase.yml", "w").write('python: "3.12"\npip:\n  - basepkg\n')
open(f"{LD}/specs/cbase.yml", "w").write("channels: [conda-forge]\nconda: [fake]\n")
open(f"{LD}/specs/tiny.yml", "w").write("base: pbase\npip:\n  - tinypkg\n")
M.SPECS = f"{LD}/specs"
os.environ["TASKQ_STATE"] = f"{LD}/state"
WH = f"{LD}/state/{proto.WHEELHOUSE}"
WD = fixture.tmpdir(prefix="whl.", dir=LD)
whl, bwhl, bwhl2 = tiny_wheel(WD), tiny_wheel(WD, "basepkg", "1.0"), tiny_wheel(WD, "basepkg", "2.0")
ok("wheel file name: the local version becomes the metadata version, nothing else changes", E.wheel_name(dict(fn="m_s-2.3.0+cu12torch2.5-cp311-cp311-linux_x86_64.whl", version="2.3.0"))
   == "m_s-2.3.0-cp311-cp311-linux_x86_64.whl" and E.wheel_name(dict(fn="a-1.0-py3-none-any.whl", version="1.0")) == "a-1.0-py3-none-any.whl"
   and E.wheel_name(dict(fn="x-1.0.conda", version="1.0")) == "x-1.0.conda")
pyt = fixture.write(f"{LD}/cpython-3.12.0+20990101-x86_64-unknown-linux-gnu-install_only.tar.gz",
                    fixture.tar_bytes([("python/bin/python3", FAKE_PY)], "w:gz"))
mmt = fixture.write(f"{LD}/micromamba-9.9.9-0.tar.bz2",
                    fixture.tar_bytes([("bin/micromamba", FAKE_MM), ("info/index.json", "{}\n")], "w:bz2"))
pkg = f"{LD}/fake-1.0-0.conda"
open(pkg, "wb").write(b"not really a conda package")
pye = dict(put(WH, pyt), version="3.12.0", release="20990101")
mme = dict(put(WH, mmt), version="9.9.9", md5=md5(mmt))
cpk = dict(put(WH, pkg), name="fake", version="1.0", build="0", channel="conda-forge", subdir="linux-64", md5=md5(pkg))
wpk = dict(put(WH, whl), name="tinypkg", version="0.1", no_deps=False)
bpk, bpk2 = (dict(put(WH, w), name="basepkg", version=v, no_deps=False) for w, v in ((bwhl, "1.0"), (bwhl2, "2.0")))
write_lock(M.SPECS, "pbase", "default", python=pye, pip=[bpk])
write_lock(M.SPECS, "pbase", "cu128", python=pye, pip=[bpk2])
write_lock(M.SPECS, "cbase", "default", micromamba=mme, conda=[cpk])
write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
M.MACHINES["lsite"] = dict(label="lock test", hostname=r"lsite-host", ssh="lsite", scheduler="resident", root="/r/l",
                           envs={"pbase": "spec", "cbase": "spec", "tiny": "spec"}, workers=[dict(cpus=4)], ssh_master=True)
s_ = E.build_script("lsite", "pbase", store="/r/l/pkgs")
ok("Python env: its standalone Python is checked like any package, then unpacked into the env without its top dir, python → python3",
   f"python {pye['sha256']} {pye['fn']} -" in s_ and f'tar -xzf "$T/python/{pye["fn"]}" -C "$P" --strip-components=1' in s_
   and 'ln -s python3 "$P/bin/python"' in s_ and s_.index("sha256sum") < s_.index("tar -xzf"))
ok("Python env: .activate leaves any venv and puts the env's bin first on PATH; no venv, no micromamba",
   '"export PATH=\\"$P/bin:\\$PATH\\"" > "$P/.activate"' in s_ and "-m venv" not in s_ and "micromamba" not in s_)
ok("Python env: pip offline (no index, no config, no cache), from local files only, by hash, without deps",
   "PIP_NO_INDEX=1 PIP_CONFIG_FILE=/dev/null PIP_NO_CACHE_DIR=1" in s_
   and "export PYTHONNOUSERSITE=1" in s_
   and 'python3 -m pip install --disable-pip-version-check --no-index --no-deps --require-hashes --no-build-isolation --find-links "$T/wheels" -r "$T/req.txt"' in s_
   and f"basepkg==1.0 --hash=sha256:{bpk['sha256']}" in s_ and f"wheels {bpk['sha256']} {bpk['fn']} -" in s_)
ok("the GPUs are not visible; built as <name>-<hash> under the root; the check gets the code dir",
   "export CUDA_VISIBLE_DEVICES=" in s_ and f"P=/r/l/envs/pbase-{E.spec_hash('pbase')[:12]}" in s_ and "ROOT=/r/l/envs" in s_ and "python3 - /r/l/code/current" in s_)
ok("write .built, switch the symlink and write .ok only after the check; the temp dir is removed in the trap",
   s_.index("CHECK_EOF") < s_.index('mv "$T/.built" "$P/.built"') < s_.index("mv -T") < s_.index('.ok.tmp.$$') < s_.rindex('.ok"') and 'rm -rf "$T"' in s_)
M.MACHINES["lsite"]["envs"]["pbase"] = ("spec", "cu128")
s_ = E.build_script("lsite", "pbase", store="/r/l/pkgs")
ok("the entry's variant picks the lock", f"basepkg==2.0 --hash=sha256:{bpk2['sha256']}" in s_ and bpk["sha256"] not in s_)
msgs = {
    "implicit": env_error(E.build, "lsite", "tiny", dry=True),
    "explicit": env_error(E.build, "lsite", "tiny", v="default", dry=True),
}
ok("a child missing the chosen base variant cannot fall back to default",
   "tiny.cu128.lock.json" in msgs["implicit"] and "uses cu128" in msgs["explicit"], msgs)
write_lock(M.SPECS, "tiny", "cu128", pip=[wpk], base="pbase")
s_ = E.build_script("lsite", "tiny", store="/r/l/pkgs")
hash_gpu = E.spec_hash("pbase", "cu128")
ok("a child with the chosen variant binds that immutable base", f"source /r/l/envs/pbase-{hash_gpu[:12]}/.activate" in s_)
M.MACHINES["lsite"]["envs"]["tiny"] = ("spec", "default")
import check as CK  # noqa: E402
check_report = CK.Report()
CK.check_specs(check_report, M, {"lsite": ["tiny"]})
ok("configuration check resolves the real child and base variants even when both locks exist",
   len(check_report.problems) == 1 and "but lsite uses cu128" in check_report.problems[0][1], check_report.problems)
h_old = E.spec_hash("tiny", "default")
ok("an explicitly mismatched child is not ready even if its previous build hash matches",
   E.site_states("lsite", dict(envs_st={"tiny": dict(active=True, ok=h_old, built=h_old)}))["tiny"] != "ok")
M.MACHINES["lsite"]["envs"]["tiny"] = "spec"
M.MACHINES["lsite"]["envs"]["pbase"] = "spec"
s_ = E.build_script("lsite", "tiny", store="/r/l/pkgs")
hash_cpu = E.spec_hash("pbase", "default")
ok("venv: the spec-built base is activated, then a venv on it with --system-site-packages; .activate does both",
   f"source /r/l/envs/pbase-{hash_cpu[:12]}/.activate" in s_ and hash_cpu in s_ and 'python3 -m venv --system-site-packages "$P"' in s_
   and "source '$P/bin/activate'" in s_ and "tar -x" not in s_ and f"tinypkg==0.1 --hash=sha256:{wpk['sha256']}" in s_)
s_ = E.build_script("lsite", "cbase", store="/r/l/pkgs")
ok("conda env: micromamba comes out of its package from the lock and creates the env offline from the explicit file, packages in the temp dir",
   f"tools {mme['sha256']} {mme['fn']} -" in s_ and f'tar -xjf "$T/tools/{mme["fn"]}" -C "$T/tools" bin/micromamba' in s_
   and 'export MAMBA_ROOT_PREFIX="$T/mamba" CONDA_PKGS_DIRS="$T/pkgs"' in s_
   and '"$T/tools/bin/micromamba" create --offline -y -q -p "$P" -f "$T/explicit.txt" < /dev/null' in s_
   and "conda-forge" not in s_ and "pip install" not in s_)
ok("conda env: each package is hard-linked from the package dir by sha256 under its original name, with md5 in explicit, after its sha256 check",
   f"pkgs {cpk['sha256']} {cpk['fn']} {cpk['md5']}" in s_ and "BL=/r/l/pkgs" in s_ and s_.index("sha256sum") < s_.index('ln -f "$s"')
   and 'file://$T/pkgs/$fn#$md5' in s_)
ok("every script passes bash -n", all(subprocess.run(["bash", "-n"], input=E.build_script("lsite", n, store="~/q/pkgs"), text=True).returncode == 0
                                  for n in ("pbase", "cbase", "tiny")))
ok("no package dir given → error", env_error(E.build_script, "lsite", "cbase"))
ok("space needed = packages x 2.5 + one temp copy", E.lock_need(E.load_lock("tiny", "default")) == int(wpk["size"] * 3.5)
   and E.lock_need(E.load_lock("cbase", "default")) == int((mme["size"] + cpk["size"]) * 3.5))
ok("paths in the wheelhouse: a venv's lock names only its own wheels; a Python env's includes its Python",
   E.lock_files(E.load_lock("tiny", "default")) == {wpk["sha256"]: f"{WH}/{wpk['sha256'][:2]}/{wpk['sha256']}"}
   and set(E.lock_files(E.load_lock("pbase", "default"))) == {pye["sha256"], bpk["sha256"]})


def lock_err(**kw):
    lk = dict(format=proto.LOCK_FORMAT, name="pbase", variant="v2", spec_sha256=sha(f"{M.SPECS}/pbase.yml"), base=None, python=None,
              micromamba=None, conda=[], pip=[])
    lk.update(kw)
    json.dump(lk, open(f"{M.SPECS}/pbase.v2.lock.json", "w"))
    try:
        return env_error(E.load_lock, "pbase", "v2")
    finally:
        os.remove(f"{M.SPECS}/pbase.v2.lock.json")


ok("lock: a path in fn → error", "bad sha256, fn or size" in lock_err(python=pye, pip=[dict(bpk, fn="../x")]))
ok("lock: an old format → error", f"format is not {proto.LOCK_FORMAT}" in lock_err(format=1, python=pye))
ok("lock: exactly one of base, python, micromamba", "exactly one of base" in lock_err(python=pye, micromamba=mme)
   and "exactly one of base" in lock_err(pip=[bpk]))
ok("lock: conda packages only with micromamba, pip packages only without it", "exactly one of base" in lock_err(python=pye, conda=[cpk])
   and "exactly one of base" in lock_err(micromamba=mme, conda=[cpk], pip=[bpk]))
ok("lock: micromamba must be a .tar.bz2 package; conda packages need an md5", ".tar.bz2" in lock_err(micromamba=dict(mme, fn="micromamba.conda"))
   and "bad md5" in lock_err(micromamba=mme, conda=[dict(cpk, md5=None)]))
ok("lock: the lock's own python and micromamba also need sha256 / fn / size", "bad sha256" in lock_err(python=dict(pye, size=None)))
ok("lock: a malformed base is rejected before resolving its variant", "cannot read" in lock_err(base="plain"))
ok("lock: malformed package rows are rejected before building",
   all("bad sha256" in lock_err(python=pye, pip=[item]) for item in [None, dict(bpk, size=-1), dict(bpk, fn=2), dict(bpk, fn="..")]))
ok("no lock for that variant → None", E.load_lock("tiny", "nolock") is None)

M.MACHINES["lsite"]["envs"] = {"cbase": "spec", "tiny": "spec", "pbase": "spec"}
ok("a spec entry's base env comes first", list(E.wanted("lsite")) == ["cbase", "pbase", "tiny"])
M.MACHINES["lsite"]["envs"] = {"cbase": "spec", "tiny": "spec"}
ok("a base env not in envs is built too when it has a spec", E.wanted("lsite") == {"cbase": "default", "pbase": "default", "tiny": "default"})
os.rename(f"{LD}/specs/pbase.yml", f"{LD}/specs/pbase.yml.off")
ok("a base env without a spec is not built", list(E.wanted("lsite")) == ["cbase", "tiny"])
os.rename(f"{LD}/specs/pbase.yml.off", f"{LD}/specs/pbase.yml")
M.MACHINES["lsite"]["envs"] = {"pbase": "spec", "cbase": "spec", "tiny": "spec"}

# states: the two forms of .failed
hc, ht = E.spec_hash("cbase", "default"), E.spec_hash("tiny", "default")
now = 2_000_000_000
rows = {"cbase": dict(failed=f"{hc} {now - 60} rc 1"), "tiny": dict(failed=f"{ht} {now - 60} nospace 900 100"),
        "pbase": dict(ok=hash_cpu, built=hash_cpu, active=True)}
st = E.classify(rows, {"cbase": "default", "tiny": "default"}, now)
ok("states: rc → check failed, nospace → no space", st == {"cbase": "check failed", "tiny": "no space"})
ok("site states: classify every needed env", E.site_states("lsite", dict(envs_st=rows, now=now))
   == {"pbase": "ok", "cbase": "check failed", "tiny": "no space"})

# build(): the executor checks the space first, the hub pushes the wheelhouse packages into its package dir, then it runs; no run
# without space or with packages not put there; not reachable means no connection
calls = []
free = [10 ** 12]
pushed = [[]]  # what the push returns (rels still bad) or raises


def run_op(name, what, data, timeout=None, say=None):
    if what == "send":
        calls.append(("send", name, data))
        if isinstance(pushed[0], Exception):
            raise pushed[0]
        return pushed[0]
    calls.append(("mark", data["mode"], data["need"], what))
    return dict(ok=free[0] >= data["need"], free=free[0], need=data["need"], owner=data["owner"])


def run_cmd(name, cmd, timeout, input=None):
    calls.append(("run", name, input))
    return 0, "built", ""


SAVE_UR = RM.unreachable
RM.unreachable = lambda name: None
rel = f"{wpk['sha256'][:2]}/{wpk['sha256']}"
PK = f"/r/l/{proto.ROOT['pkgs']}"
with patch.object(E, "read_lock", wraps=E.read_lock) as reads:
    rc, out = E.build("lsite", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
    ok("a build reads each lock once for the reservation, packages and generated script",
       [call.args[0] for call in reads.call_args_list] == [M.lock_path("tiny"), M.lock_path("pbase")], reads.call_args_list)
ok("executor: check space (site_ops env_mark) → push the packages → run", rc == 0 and [c[0] for c in calls] == ["mark", "send", "run", "mark"]
   and calls[0][3] == "env_mark", calls)
ok("executor: the hub pushes each package from its wheelhouse into the executor's pkgs as <first two>/<sha256>",
   calls[1][1] == M.hub() and calls[1][2] == dict(to="lsite", files=[[rel, f"{WH}/{rel}"]], into="pkgs"), calls)
ok("executor: the build reads the packages from <root>/pkgs", f"BL={PK}\n" in calls[2][2], calls[2][2][:2000])
calls.clear()
E.build("lsite", "pbase", run=run_cmd, run_op=run_op, say=lambda *_: None)
ok("executor: a Python env's standalone Python is pushed with its wheels",
   sorted(f[0] for f in calls[1][2]["files"]) == sorted(E.pkg_rel(x["sha256"]) for x in (pye, bpk)), calls[1:2])
calls.clear()
rc, out = E.build("lsite", "tiny", dry=True)
ok("dry run: says how many packages go where, from the hub's wheelhouse", rc == 0
   and out.startswith(f"first put 1 packages into {PK} from {M.hub()}'s wheelhouse\n") and f"BL={PK}" in out, out[:300])
for rejected, ret in ((True, [rel]), (False, RuntimeError("push failed on hub: tunnel down"))):
    calls.clear()
    pushed[0] = ret
    expected = [("mark", "reserve"), ("send", M.hub())] + ([("mark", "clear")] if rejected else [])
    wanted = wpk["fn"] if rejected else "reservation stays in place"
    try:
        E.build("lsite", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
        msg = ""
    except E.EnvError as e:
        msg = str(e)
    ok("executor: only a confirmed transfer failure releases its reservation", wanted in msg
       and [c[:2] for c in calls] == expected, (calls, msg))
pushed[0] = []
calls.clear()
free[0] = 10
rc, out = E.build("lsite", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
ok("executor: no space → no transfer, no run, exit 1", rc == 1 and [c[0] for c in calls] == ["mark"] and "no space" in out, (calls, out))
calls.clear()
free[0] = 10 ** 12
def run_unknown(name, cmd, timeout, input=None):
    calls.append(("run", name, input))
    return proto.EXIT["timeout"], "", ""

rc, out = E.build("lsite", "tiny", run=run_unknown, run_op=run_op, say=lambda *_: None)
ok("an unconfirmed build exit does not release the executor's reservation",
   rc == proto.EXIT["timeout"] and [c[0] for c in calls] == ["mark", "send", "run"]
   and "reservation stays in place" in out, (calls, out))
calls.clear()
M.MACHINES["lhubx"] = dict(label="like the hub", hostname=r"lh-host", ssh=None, root="/h/x", envs={"tiny": "spec"})
rc, out = E.build("lhubx", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
ok("not an executor (the hub): builds straight from its wheelhouse, no push", rc == 0 and [c[0] for c in calls] == ["mark", "run", "mark"]
   and f"BL={WH}\n" in calls[1][2], calls)
del M.MACHINES["lhubx"]
calls.clear()
RM.unreachable = lambda name: "its persistent ssh connection is down"
try:
    E.build("lsite", "tiny", run=run_cmd, run_op=run_op)
    ok("not reachable now (persistent ssh connection down) → error, no connection", False)
except E.EnvError:
    ok("not reachable now (persistent ssh connection down) → error, no connection", calls == [])
RM.unreachable = SAVE_UR

# the generated scripts run here (bash, local root): each package's sha256 is checked before use; a conda env stops at the
# fake micromamba (it prints how it was called); a Python env builds fully with a fake python3 (it prints its calls)
M.MACHINES["lpk"] = dict(label="pkg check", hostname=r"lpk-host", ssh=None, scheduler="resident", root=f"{LD}/pkroot",
                         envs={"cbase": "spec", "pbase": "spec"}, workers=[dict(cpus=1)])
BADS = f"{LD}/badpkgs"
for x, data in ((mme, None), (cpk, b"other bytes")):
    r_ = E.pkg_rel(x["sha256"])
    os.makedirs(os.path.dirname(f"{BADS}/{r_}"), exist_ok=True)
    if data is None:
        shutil.copy(f"{WH}/{r_}", f"{BADS}/{r_}")
    else:
        open(f"{BADS}/{r_}", "wb").write(data)
fl_ = f"{LD}/pkroot/{proto.ROOT['envs_ok']}/cbase"
P_ = f"{LD}/pkroot/envs/cbase-{E.spec_hash('cbase', 'default')[:12]}"
for store, bad in ((WH, False), (BADS, True)):
    r = subprocess.run(["bash"], input=E.build_script("lpk", "cbase", store=store), capture_output=True, text=True)
    msg = f"package {cpk['fn']} does not match its sha256"
    good_run = (r.returncode == 7 and f"fake micromamba create --offline -y -q -p {P_} -f " in r.stdout and "explicit.txt" in r.stdout
                and f"/pkgs/{cpk['fn']}#{cpk['md5']}" in r.stdout and "MAMBA_ROOT_PREFIX=" in r.stdout and "/mamba CONDA_PKGS_DIRS=" in r.stdout)
    ok("build script: a package that does not match its sha256 → stops there, .failed written, .building removed, nothing installed" if bad
       else "build script: matching packages pass the check; micromamba from the lock is called offline on the explicit file (md5 per package)",
       r.returncode != 0 and (msg in r.stdout) == bad and "missing package" not in r.stdout and (bad or good_run)
       and os.path.isfile(fl_ + proto.ENV_MARK["failed"]) and not os.path.exists(fl_ + proto.ENV_MARK["building"])
       and not glob.glob(f"{LD}/pkroot/envs/cbase-*") and not glob.glob(f"{LD}/pkroot/envs/.tmp-*"), r.stdout + r.stderr)
r = subprocess.run(["bash"], input=E.build_script("lpk", "pbase", store=WH), capture_output=True, text=True)
okp = f"{LD}/pkroot/{proto.ROOT['envs_ok']}/pbase{proto.ENV_MARK['ok']}"
ok("build script, Python env: unpacked, pip called offline with the lock's wheels by hash, check run, .ok written",
   r.returncode == 0 and "fake python3 -m pip install --disable-pip-version-check --no-index --no-deps --require-hashes" in r.stdout
   and "PIP_NO_INDEX=1" in r.stdout and "fake python3 - " in r.stdout and os.path.isfile(okp)
   and open(okp).read().strip() == E.spec_hash("pbase", "default"), r.stdout + r.stderr)
r = subprocess.run(["bash", "-c", M.activate("lpk", "pbase") + "\ncommand -v python3; command -v python"], capture_output=True, text=True)
pp = f"{LD}/pkroot/envs/pbase-{E.spec_hash('pbase', 'default')[:12]}/bin"
ok("Python env: after activation python3 and python are the env's", r.returncode == 0 and r.stdout.split() == [f"{pp}/python3", f"{pp}/python"],
   r.stdout + r.stderr)
del M.MACHINES["lpk"]
M.MACHINES["lremote"] = dict(label="remote", hostname=r"lr-host", ssh="lr", envs={"tiny": "spec"})
ok("a locked env is not built on a remote machine that is neither hub nor executor", env_error(E.build, "lremote", "tiny", run=run_cmd))
del M.MACHINES["lremote"]
del M.MACHINES["lsite"]

# A real build on this machine as executor (offline; the test runs as that machine, TASKQ_MACHINE): the venv builds on its base
# (here a hand-made <root>/envs/pbase/.activate putting a local Python on PATH), pip packages go from the hub's wheelhouse into
# this machine's pkgs (same machine as the hub: hard links). The site_ops operations (env_mark here, push on the hub) run in
# this process, with TASKQ_ROOT / TASKQ_MACHINE as relay_remote.op prefixes (the local entry exists only in this process's
# machine table, not in the config the child reads)
import site_ops as SO  # noqa: E402
with tempfile.TemporaryDirectory(prefix="env-machine-gate-") as gate_root:
    owner_a, owner_b = "a" * 32, "b" * 32
    args = dict(env_root=gate_root, sd=gate_root, env="tiny", hash="a" * 64, need=1, mode="reserve", owner=owner_a)
    mark_path = os.path.join(gate_root, "tiny.building")
    a = SO.op_env_mark(args)
    first = open(mark_path).read()
    ok("environment admission returns the exact reservation owner", a.get("owner") == owner_a)
    for change in ({}, {"hash": "b" * 64}, {"env": "other", "hash": "b" * 64}):
        b = SO.op_env_mark(dict(args, **(change | {"owner": owner_b})))
        ok("the shared package reservation rejects overlap across variants and environments", b.get("busy") is True
           and open(mark_path).read() == first and not os.path.exists(os.path.join(gate_root, "other.building")), b)
    ok("a non-owner cannot clear the first build", SO.op_env_mark(dict(args, mode="clear", owner=owner_b)).get("released") is False
       and open(mark_path).read() == first)
    with SO.C.flock(os.path.join(gate_root, proto.ENV_BUILD_GATE)):
        ok("the running builder gate blocks even owner cleanup until it stops",
           SO.op_env_mark(dict(args, mode="clear")).get("busy") is True and open(mark_path).read() == first)
    ok("exact owner clears its own reservation", SO.op_env_mark(dict(args, mode="clear")).get("released") is True
       and not os.path.exists(mark_path))
    b = SO.op_env_mark(dict(args, owner=owner_b))
    ok("late cleanup from a previous generation cannot remove the current reservation",
       b.get("owner") == owner_b and SO.op_env_mark(dict(args, mode="clear")).get("released") is False
       and os.path.exists(mark_path))
    ok("no reservation from a peer that cannot confirm ownership",
       SO.op_env_mark(dict(args, owner=None)).get("owner_required") is True)

with tempfile.TemporaryDirectory(prefix="env-read-") as root:
    sd = os.path.join(root, proto.ROOT["envs_ok"])
    er = os.path.join(root, "envs")
    digest = "c" * 64
    prefix = proto.env_prefix(er, "tiny", digest)
    os.makedirs(sd)
    os.makedirs(prefix)
    fixture.write(f"{sd}/tiny.ok", digest + "\n")
    fixture.write(f"{prefix}/.built", digest + "\n")
    fixture.write(f"{prefix}/.activate", "true\n")
    os.symlink("stale-alias", f"{er}/tiny")
    with open(f"{sd}/bad.ok", "wb") as f:
        f.write(b"\xff")
    rows = SO.env_states(root, dict(env_root=er, envs=["tiny", "bad", "empty"]))
    ok("check the pinned prefix, isolated from stale aliases and unreadable peer records",
       rows["bad"] is None and M.marker_state(rows["bad"], digest, now) == proto.ENV_STATE["unobserved"]
       and M.marker_state(rows["empty"], digest, now) == proto.ENV_STATE["missing"]
       and M.marker_state(rows["tiny"], digest, now) == proto.ENV_STATE["ok"])
    request = dict(env_root=er, sd=sd, env="tiny", hash=digest, need=10**20, mode="reserve", owner=owner_a)
    reuse = SO.op_env_mark(request)
    ok("a complete original prefix rechecks with no package reservation", reuse["reuse"] and reuse["ok"] and reuse["need"] == 0)
    SO.op_env_mark(dict(request, mode="clear"))
    fixture.write(f"{prefix}/.built", digest[:12] + "d" * 52 + "\n")
    incomplete = SO.op_env_mark(request)
    ok("a matching prefix name cannot substitute for the full version", not incomplete["reuse"] and not incomplete["ok"])

ops_run = []


def local_op(name, what, data=None, timeout=600, job=None, say=None):
    ops_run.append((name, what))
    keep = {k: os.environ.get(k) for k in ("TASKQ_ROOT", "TASKQ_MACHINE")}
    os.environ.update(TASKQ_ROOT=M.machine(name)["root"], TASKQ_MACHINE=name)
    try:
        return json.loads(json.dumps(SO.OPS[what](json.loads(json.dumps(data)))))
    except SO.Bad as e:
        raise RuntimeError(f"{what} failed on {name}: {e}") from None
    finally:
        for k, v in keep.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def restore(saved):
    for k, v in saved.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


SAVE_OP, SAVE_HUBROOT = RM.op, M.MACHINES[M.hub()]["root"]
RM.op = local_op
M.MACHINES[M.hub()]["root"] = f"{LD}/hubroot"  # the temp dir the hub uses for push lives under its root: never touch the real home
pyd = next((p for p in (os.path.dirname(sys.executable), "/usr/bin")
            if os.access(f"{p}/python3", os.X_OK)
            and subprocess.run([f"{p}/python3", "-c", "import venv, ensurepip"], capture_output=True).returncode == 0), None)
if pyd is None:  # the local builds below need a Python that can make venvs with pip
    RM.op, M.MACHINES[M.hub()]["root"] = SAVE_OP, SAVE_HUBROOT
    print("SKIP: no Python with venv and ensurepip: local env builds not checked")
    sys.exit(1 if fixture.fails else 77)
base_prefix = f"{LD}/root/envs/pbase-{hash_cpu[:12]}"
base_alt = f"{LD}/root/envs/pbase-{hash_gpu[:12]}"
base_alias = f"{LD}/root/envs/pbase"
for prefix, digest in ((base_prefix, hash_cpu), (base_alt, hash_gpu)):
    os.makedirs(f"{prefix}/bin")
    fixture.write(f"{prefix}/.built", digest + "\n")
    fixture.write(f"{prefix}/.activate", f'export PATH={prefix}/bin:{pyd}:"$PATH"\n')
    probe = f"{prefix}/bin/taskq-fixture-base"
    fixture.write(probe, '#!/bin/sh\nexit 0\n')
    os.chmod(probe, 0o755)
os.symlink(os.path.basename(base_prefix), base_alias)
open(f"{LD}/specs/tiny.check.py", "w").write("import tinypkg, sys\nprint('tinypkg', tinypkg.VERSION, sys.prefix)\n")
M.MACHINES["toff"] = dict(label="local", hostname=r"toff-host", ssh=None, scheduler="resident", root=f"{LD}/root",
                          envs={"tiny": "spec"}, workers=[dict(cpus=2)])
SAVE_ME = os.environ.get("TASKQ_MACHINE")
os.environ["TASKQ_MACHINE"] = "toff"
PX = {k: os.environ.get(k) for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "PIP_INDEX_URL")}
DEAD = dict(http_proxy="http://127.0.0.1:9", https_proxy="http://127.0.0.1:9", HTTP_PROXY="http://127.0.0.1:9",
            HTTPS_PROXY="http://127.0.0.1:9", PIP_INDEX_URL="http://127.0.0.1:9/simple")
os.environ.update(DEAD)
open(f"{LD}/specs/inherited.yml", "w").write("base: pbase\n")
open(f"{LD}/specs/inherited.check.py", "w").write("import sys\nassert sys.prefix != sys.base_prefix\n")
write_lock(M.SPECS, "inherited", "default", base="pbase")
for drop in (False, True):
    script = E.build_script("toff", "inherited", store=WH, drop=drop)
    proc = subprocess.run(["bash"], input=script, capture_output=True, text=True)
    ok(f"base env with no extra packages builds and cleans up (drop={drop})", proc.returncode == 0, proc.stdout + proc.stderr)
rc, out = E.build("toff", "tiny")
ok("offline build on this machine: exit 0", rc == 0, out)
ok("a local executor takes the executor path: env_mark here, then push on the hub", ops_run == [("toff", "env_mark"), (M.hub(), "send"), ("toff", "env_mark")], ops_run)
ok("local executor: once built, the packages it used are gone from this machine's pkgs, the wheelhouse keeps them",
   not os.path.exists(f"{LD}/root/{proto.ROOT['pkgs']}/{rel}") and os.path.isfile(f"{WH}/{rel}"))
okf = f"{LD}/root/state/envs/tiny.ok"
ok("offline build on this machine: .ok holds the hash, state ok, no temp dir left", os.path.isfile(okf) and open(okf).read().strip() == E.spec_hash("tiny", "default")
   and E.states("toff")["tiny"] == "ok" and not glob.glob(f"{LD}/root/envs/.tmp-*"))
r = subprocess.run(["bash", "-c", M.activate("toff", "tiny") + "\npython -c 'import tinypkg; print(tinypkg.__file__)'"],
                   capture_output=True, text=True)
ok("offline build on this machine: the wheelhouse package imports after activation", r.returncode == 0 and f"{LD}/root/envs/tiny-" in r.stdout, r.stdout + r.stderr)
os.unlink(base_alias)
os.symlink(os.path.basename(base_alt), base_alias)
pinned = subprocess.run(["bash", "-c", M.activate("toff", "tiny") + "\ncommand -v taskq-fixture-base"],
                        capture_output=True, text=True)
ok("switching the base alias leaves an already-built child bound to its original base",
   pinned.returncode == 0 and pinned.stdout.strip() == f"{base_prefix}/bin/taskq-fixture-base", pinned)
child_built = f"{LD}/root/envs/tiny/.built"
child_hash = E.spec_hash("tiny", "default")
fixture.write(child_built, "0" * 64 + "\n")
ok("matching state .ok but different active .built cannot mark the child ready", E.states("toff")["tiny"] != "ok")
rc, out = E.build("toff", "tiny")
ok("a conflicting version directory cannot be overwritten",
   rc != 0 and "refusing to overwrite" in out and open(child_built).read().strip() == "0" * 64, out)
fixture.write(child_built, child_hash + "\n")
ops_run.clear()
tracked = (child_built, f"{LD}/root/envs/tiny/.activate")
before = [os.stat(path).st_mtime_ns for path in tracked]
with patch.object(E, "lock_files", side_effect=AssertionError("recheck requested packages")):
    rc, out = E.build("toff", "tiny")
ok("rechecking a published version neither requests packages nor rewrites the environment",
   rc == 0 and ops_run == [("toff", "env_mark")] * 2 and [os.stat(path).st_mtime_ns for path in tracked] == before, (ops_run, out))
pins = {"tiny": E.resolve("toff", "tiny")[1]}
activation = M.pinned_activation("toff", "tiny", pins)
ok("a newly staged managed environment pins its full immutable prefix and avoids the active alias",
   pins == {"tiny": child_hash} and f"tiny-{child_hash[:12]}/.activate" in activation)
fixture.write(okf, "e" * 64 + "\n")
try:
    M.pinned_activation("toff", "tiny", pins)
except ValueError as e:
    ok("an environment switch cannot make a queued old placement start with the new version", "not ready" in str(e))
else:
    ok("an environment switch cannot make a queued old placement start with the new version", False)
fixture.write(okf, child_hash + "\n")
ok("the original digest becomes launchable after rollback without re-resolving its version",
   M.pinned_activation("toff", "tiny", pins) == activation)
SAVE_CHECK = open(f"{LD}/specs/tiny.check.py").read()
open(f"{LD}/specs/tiny.check.py", "w").write("raise SystemExit(3)\n")
assert open(okf).read().strip() == E.spec_hash("tiny", "default")
write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
rc, out = E.build("toff", "tiny")
fl = open(f"{LD}/root/state/envs/tiny{proto.ENV_MARK['failed']}").read() if os.path.isfile(f"{LD}/root/state/envs/tiny.failed") else ""
ok("failed check on this machine: .failed is one line in proto.ENV_FAILED_FMT (hash, time, rc), .building removed, state check failed, "
   "the old env stays in use", rc == 3 and len(fl.split()) > 1 and fl.split()[1].isdigit()
   and fl == proto.ENV_FAILED_FMT % (E.spec_hash("tiny", "default"), int(fl.split()[1]), 3) + "\n"
   and not os.path.exists(okf) and not os.path.exists(f"{LD}/root/state/envs/tiny.building")
   and E.states("toff")["tiny"] == proto.ENV_STATE["failed"] and os.path.isfile(f"{LD}/root/envs/tiny/.activate"), (rc, fl, out))
ok("failed recheck preserves the published environment",
   [os.stat(path).st_mtime_ns for path in tracked] == before)
open(f"{LD}/specs/tiny.yml", "a").write("# second version\n")
write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
rc, out = E.build("toff", "tiny")
ok("a failed fresh install leaves the active alias on the previous version",
   rc == 3 and open(child_built).read().strip() == child_hash, out)
ok("failed build: the packages stay in this machine's pkgs, hard links of the wheelhouse's (same machine)",
   os.path.samefile(f"{LD}/root/{proto.ROOT['pkgs']}/{rel}", f"{WH}/{rel}"))
open(f"{LD}/specs/tiny.check.py", "w").write(SAVE_CHECK)
host = f"{LD}/host-python-settings"
os.makedirs(host)
fixture.write(f"{host}/host_only_taskq_fixture.py", "value = 1\n")
with patch.dict(os.environ, PYTHONPATH=host, PIP_TARGET=f"{host}/target", PIP_USER="1"):
    fixture.write(f"{LD}/specs/tiny.check.py", "import host_only_taskq_fixture\n")
    write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
    rc, out = E.build("toff", "tiny")
    ok("host-only Python modules cannot satisfy environment validation",
       rc != 0 and "ModuleNotFoundError" in out and E.states("toff")["tiny"] == proto.ENV_STATE["failed"], (rc, out))
    fixture.write(f"{LD}/specs/tiny.check.py", SAVE_CHECK)
    write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
    rc, out = E.build("toff", "tiny")
    ok("host pip target and user modes are ignored while the locked base still works", rc == 0
       and not os.path.exists(f"{host}/target") and E.states("toff")["tiny"] == "ok", (rc, out))
    # The succeeding build cleans used packages. Admit a new source cache, independent of the wheelhouse bytes.
    os.makedirs(os.path.dirname(f"{LD}/root/{proto.ROOT['pkgs']}/{rel}"), exist_ok=True)
open(f"{LD}/specs/tiny.yml", "a").write("# third version\n")
write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
# A cache entry with valid size and modification time but different content must not be reused forever.
cached = f"{LD}/root/{proto.ROOT['pkgs']}/{rel}"
source = f"{WH}/{rel}"
source_id = os.stat(source)
good = open(source, "rb").read()
tmp_cache = cached + ".substitute"
with open(tmp_cache, "wb") as f:
    f.write(bytes([good[0] ^ 1]) + good[1:])
os.replace(tmp_cache, cached)
os.utime(cached, ns=(source_id.st_atime_ns, source_id.st_mtime_ns))
rc, out = E.build("toff", "tiny")
ok("a rejected executor cache entry with unchanged metadata is discarded but its source stays intact",
   rc == 1 and "does not match its sha256" in out and not os.path.exists(cached)
   and open(source, "rb").read() == good, (rc, out))
rc, out = E.build("toff", "tiny")
ok("the next ordinary build retransfers the discarded package and succeeds", rc == 0
   and E.states("toff")["tiny"] == "ok", (rc, out))
open(f"{LD}/specs/tiny.yml", "a").write("# fourth version\n")
write_lock(M.SPECS, "tiny", "default", pip=[wpk], base="pbase")
# Replacing just the cleanup command leaves the complete generated build and publish path in use.
script = E.build_script("toff", "tiny", store=WH, drop=True)
script = script.replace('xargs -r -d', 'false -r -d')
proc = subprocess.run(["bash"], input=script, capture_output=True, text=True)
ok("post-publication package cleanup failure warns without changing the successful environment",
   proc.returncode == 0 and "could not remove some cached packages" in proc.stderr + proc.stdout
   and E.states("toff")["tiny"] == "ok" and not os.path.exists(f"{LD}/root/state/envs/tiny.failed"),
   (proc.returncode, proc.stderr + proc.stdout))
hb = "0" * 64  # content does not match the hash in the lock
os.makedirs(f"{WH}/00", exist_ok=True)
shutil.copy(whl, f"{WH}/00/{hb}")
open(f"{LD}/specs/tiny.yml", "a").write("# changed\n")
write_lock(M.SPECS, "tiny", "default", pip=[dict(wpk, sha256=hb)], base="pbase")
rc, out = E.build("toff", "tiny")
st = E.states("toff")["tiny"]
ok("package hash mismatch → the build stops at that package's sha256 check, nothing built or installed, the old env stays in use",
   rc == 1 and f"package {wpk['fn']} does not match its sha256" in out and st == proto.ENV_STATE["failed"]
   and not glob.glob(f"{LD}/root/envs/tiny-{E.spec_hash('tiny', 'default')[:12]}") and os.path.isfile(f"{LD}/root/envs/tiny/.activate"), (rc, st, out))
ok("a damaged source wheelhouse entry is not removed by the executor's verification",
   os.path.isfile(f"{WH}/00/{hb}") and not os.path.exists(f"{LD}/root/{proto.ROOT['pkgs']}/00/{hb}"))
restore(PX)
del M.MACHINES["toff"]

# ---------- real locks and builds (--real): standalone Python 3.12 + six, a venv on it, a conda env (zlib), built offline ----------
if "--real" in sys.argv:
    import envlock as L
    d = fixture.tmpdir(prefix="envtest.", dir=os.environ.get("TMPDIR"))
    sd = f"{d}/specs"
    os.makedirs(sd)
    open(f"{sd}/preal.yml", "w").write('python: "3.12"\npip:\n  - six==1.16.0\n')
    open(f"{sd}/preal.check.py", "w").write("import sys, six\nassert sys.version_info[:2] == (3, 12), sys.version\nprint('ok', sys.version.split()[0], six.__version__)\n")
    open(f"{sd}/vreal.yml", "w").write("base: preal\npip:\n  - tinypkg\n")
    open(f"{sd}/vreal.check.py", "w").write("import sys, six, tinypkg\nassert sys.prefix != sys.base_prefix\nprint('ok', tinypkg.VERSION)\n")
    open(f"{sd}/creal.yml", "w").write("channels: [conda-forge]\nconda:\n  - zlib\n")
    open(f"{sd}/creal.check.py", "w").write("import glob, os\np = os.environ['PATH'].split(':')[0]\n"
                                            "assert glob.glob(os.path.join(os.path.dirname(p), 'lib', 'libz.so*')), p\nprint('ok', p)\n")
    M.SPECS = sd
    os.environ["TASKQ_STATE"] = f"{d}/state"
    wh = f"{d}/state/{proto.WHEELHOUSE}"
    lk = L.Locker(home=f"{d}/state", log=lambda m: None)
    try:
        _, pl = lk.lock("preal")
        _, cl = lk.lock("creal")
        lerr = ""
    except (L.LockError, E.EnvError) as e:
        pl = cl = None
        lerr = str(e)
    ok("real lock: standalone Python 3.12 and six; micromamba and zlib from conda-forge", pl is not None and pl["python"]["version"].startswith("3.12.")
       and [x["name"] for x in pl["pip"]] == ["six"] and cl is not None and cl["micromamba"] and any(x["name"] == "zlib" for x in cl["conda"]), lerr)
    if pl is not None and cl is not None:
        w2 = tiny_wheel(fixture.tmpdir(prefix="whl.", dir=d))
        w2l = w2.replace("tinypkg-0.1-", "tinypkg-0.1+local-")  # the file name has a local version, the metadata does not (like the mamba_ssm wheel)
        os.rename(w2, w2l)
        write_lock(sd, "vreal", "default", pip=[dict(put(wh, w2l), name="tinypkg", version="0.1", no_deps=True)], base="preal")
        M.MACHINES["treal"] = dict(label="local", hostname=r"treal-host", ssh=None, scheduler="resident", root=f"{d}/root",
                                   envs={"preal": "spec", "vreal": "spec", "creal": "spec"}, workers=[dict(cpus=2)])
        os.environ.update(DEAD, TASKQ_MACHINE="treal")
        res = {n: E.build("treal", n) for n in ("preal", "vreal", "creal")}
        restore(PX)
        os.environ["TASKQ_MACHINE"] = "toff"
        for n, (rc, out) in res.items():
            print(f"--- {n}: rc {rc}\n{out}")
        st = E.states("treal")
        ok("real builds (offline, wheelhouse only): all exit 0, state ok", all(rc == 0 for rc, _ in res.values())
           and st == {"preal": "ok", "vreal": "ok", "creal": "ok"}, st)
        r = subprocess.run(["bash", "-c", M.activate("treal", "preal") + "\npython -c 'import sys, six; print(sys.prefix, sys.version.split()[0])'"],
                           capture_output=True, text=True)
        ok("real Python env: activation gives its own Python 3.12 with six", r.returncode == 0 and f"{d}/root/envs/preal-" in r.stdout
           and r.stdout.split()[1] == pl["python"]["version"], r.stdout + r.stderr)
        r = subprocess.run(["bash", "-c", M.activate("treal", "vreal") + "\npython -c 'import sys, six, tinypkg; print(sys.prefix, sys.base_prefix)'"],
                           capture_output=True, text=True)
        ok("real venv: its own prefix on the Python env's base, sees the base's six and its own wheel", r.returncode == 0
           and r.stdout.split()[0].startswith(f"{d}/root/envs/vreal-") and r.stdout.split()[1].startswith(f"{d}/root/envs/preal-"), r.stdout + r.stderr)
        ok("real conda env: zlib installed, conda-meta there", glob.glob(f"{d}/root/envs/creal/lib/libz.so*") != []
           and os.path.isdir(f"{d}/root/envs/creal/conda-meta"))
        del M.MACHINES["treal"]
    shutil.rmtree(d, ignore_errors=True)

M.SPECS = SAVE_SPECS
restore(dict(TASKQ_MACHINE=SAVE_ME, TASKQ_STATE=SAVE_ST))
RM.op, M.MACHINES[M.hub()]["root"] = SAVE_OP, SAVE_HUBROOT

fixture.finish()

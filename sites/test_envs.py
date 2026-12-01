#!/usr/bin/env python3
"""Tests sites/envs.py and spec-built envs in the machine table: specs load, activation, no sending while .ok does not
match, build commands run on the CPU only; finally a real venv with only numpy is built in a temp dir.

    python3 sites/test_envs.py [--real]
"""
import copy
import glob
import hashlib
import os
import shutil
import subprocess
import sys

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

fails = 0


def ok(what, cond, info=None):
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond or info is None else f"\n   {info}"))
    fails += 0 if cond else 1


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
SAVE_YAML = sys.modules.get("yaml")
sys.modules["yaml"] = None  # import yaml now raises ImportError, as without PyYAML
try:
    E.load("alt")
    msg = ""
except E.EnvError as e:
    msg = str(e)
finally:
    if SAVE_YAML is None:
        sys.modules.pop("yaml", None)
    else:
        sys.modules["yaml"] = SAVE_YAML
ok("without PyYAML: reading a spec is an EnvError saying to install PyYAML on the hub", "install PyYAML on the hub" in msg
   and "alt.yml" in msg, msg)
ok("base has a cu128 variant", "cu128" in E.load("base")["torch"])
ok("no lock yet: the hash = sha256 of the spec (a lock is added when present, see test_envlock.py)",
   not os.path.exists(M.lock_path("base"))
   and M.spec_hash("base") == hashlib.sha256(open(os.path.join(M.SPECS, "base.yml"), "rb").read()).hexdigest())
ok("no such spec → hash None", M.spec_hash("no-such-spec") is None)

# ---------- fake machines ----------
SAVE_M = copy.deepcopy(M.MACHINES)
M.MACHINES["tsite"] = dict(label="test", hostname=r"tsite-host", ssh="tsite", scheduler="resident", root="/r/x1",
                           conda=("/opt/c", "base"), envs={"base": ("spec", "cu128"), "alt": "spec", "old": ("conda", "o")},
                           workers=[dict(gpu="0")])
M.MACHINES["tslurm"] = dict(label="test slurm", hostname=r"tslurm-host", ssh="tslurm", scheduler="slurm", root="/s/y",
                            conda=("/app/c", "pt"), envs={"base": "spec"}, jobs=dict(gpu=dict(partition="gpu-x")),
                            env_job="-p cpu-x --qos=normal -c 4 --mem=4G")

a = M.activate("tsite", "alt")
ok("a spec env activates through .activate under the root", "source /r/x1/envs/alt/.activate" in a)
ok("a conda entry works as before", "conda activate o" in M.activate("tsite", "old"))
M.MACHINES["tsite"]["conda"] = ("/opt/c", "w0")
ok("worker env not in envs → a conda env of that install",
   M.worker_activate("tsite") == "source /opt/c/etc/profile.d/conda.sh\nconda activate w0")
M.MACHINES["tsite"]["conda"] = ("/opt/c", "alt")
ok("worker env named in envs → activated as for tasks (spec: its .activate, no path to write)",
   M.worker_activate("tsite") == M.activate("tsite", "alt"))
M.MACHINES["tsite"]["conda"] = ("/opt/c", "base")
ok("without .ok a spec env is not ready, a conda one is", M.ready_envs("tsite") == {"old"})
h = M.spec_hash("base", "cu128")  # tsite builds base's cu128 variant: without a lock that is not the default variant's hash
ok("ready only when .ok matches", M.ready_envs("tsite", {"base": h}) == {"old", "base"}
   and M.ready_envs("tsite", {"base": M.spec_hash("base")}) == {"old"})
ok(".ok from an old spec → not ready", M.ready_envs("tsite", {"base": "0" * 64}) == {"old"})
ok("all envs of the existing machine entries are still ready (not turned into specs)",
   all(M.ready_envs(n) == set(M.machine(n).get("envs") or {}) for n in SAVE_M))

# ---------- sending gate (refill.choose: this machine's Site.envs = ready envs) ----------
TASKS = [dict(key=k, nice=0, order=i) for i, k in enumerate("abc")]
SPECS = {k: (None, dict(env=e, device="gpu")) for k, e in zip("abc", ("base", "old", "alt"))}


def got(oks):
    site = refill.Site("tsite", {"gpu": 9}, envs=M.ready_envs("tsite", oks), root=(1, 1000.0))
    refill.choose(TASKS, {"tsite": site}, SPECS)
    return sorted(t["key"] for t in site.take)


ok("no .ok: only tasks for the conda env are sent", got(None) == ["b"])
ok("base .ok matches: base tasks are sent too", got({"base": h}) == ["a", "b"])
ok("alt .ok is old: not sent", got({"base": h, "alt": "x"}) == ["a", "b"])

# ---------- build script and command ----------
s_ = E.build_script("tsite", "alt")
ok("venv: activate the base env first (its .activate)", "source /r/x1/envs/base/.activate" in s_)
ok("venv: --system-site-packages", "--system-site-packages" in s_)
M.MACHINES["tsite"]["envs"]["alt3"] = "spec"
s_ = E.build_script("tsite", "alt3")
del M.MACHINES["tsite"]["envs"]["alt3"]
ok("placeholders become variables computed from the env", "${SPEC_TORCH_MM}" in s_ and "{torch_mm}" not in s_)
ok("the GPUs are not visible", "export CUDA_VISIBLE_DEVICES=" in s_)
ok("write .ok and switch the symlink only after the check", s_.index("CHECK_EOF") < s_.index('mv -T') < s_.index('.ok"'))
s_ = E.build_script("tsite", "base")
ok("conda: install torch per variant (cu128)", "whl/cu128" in s_ and "torch==2.7.1" in s_)
ok("conda: built as <name>-<hash> under the root", 'P="$ROOT/$N-${H:0:12}"' in s_ and "ROOT=/r/x1/envs" in s_)
ok("the check gets the code dir", "python3 - /r/x1/code/current" in s_)
cmd, host = E.runner("tsite")
ok("resident executor: nice, no GPUs visible, runs on that machine", host == "tsite" and "nice -n 10 env CUDA_VISIBLE_DEVICES=" in cmd and "srun" not in cmd)
cmd, host = E.runner("tslurm")
ok("Slurm: srun in the CPU partition, queue and wait (no -I)", cmd.count("srun -p cpu-x") == 1 and "gres" not in cmd and " -I" not in cmd)
M.MACHINES["tslurm"]["env_job"] = "-p gpu-a --gres=gpu:1"
try:
    E.runner("tslurm")
    ok("env_job asks for a GPU → error", False)
except E.EnvError:
    ok("env_job asks for a GPU → error", True)
try:
    E.build_script("tsite", "old")
    ok("an env not built from a spec → error", False)
except E.EnvError:
    ok("an env not built from a spec → error", True)
M.MACHINES["tsite"]["envs"]["alt"] = "spec"
ok("dry run runs no command", E.build("tsite", "alt", dry=True,
                              run=lambda *a, **k: (_ for _ in ()).throw(AssertionError("ran")))[0] == 0)
ok("the generated script passes bash -n", all(subprocess.run(["bash", "-n"], input=E.build_script("tsite", n), text=True).returncode == 0
                                for n in ("base", "alt")))

# ---------- states ----------
def fake(rows):
    def op(name, what, data, timeout=None):
        assert what == "env_states" and data["env_root"] == M.env_root(name) and sorted(data["envs"]) == ["alt", "base"], (what, data)
        return dict(envs_st={k: dict(dict(ok="", failed="", building="", active=False), **v) for k, v in rows.items()}, now=now)
    return op


def failed(name, what, data, timeout=None):
    raise RuntimeError("env_states failed")


now = 2_000_000_000
st = E.states("tsite", run_op=fake(dict(base=dict(ok=h, active=True), alt={})))
ok("states: ok, not built, a conda one is not spec-built", st == {"old": "not spec-built", "base": "ok", "alt": "not built"})
uh = M.spec_hash("alt")
st = E.states("tsite", run_op=fake(dict(base=dict(ok="0" * 64, active=True), alt=dict(failed=uh))))
ok("states: spec changed, check failed", st["base"] == "spec changed" and st["alt"] == "check failed")
st = E.states("tsite", run_op=fake(dict(base=dict(building=f"{h} {now - 60}"), alt=dict(building=f"{uh} {now - 7 * 3600}"))))
ok("states: building, building for a long time", st["base"] == "building" and st["alt"] == "building (may have stopped)")
ok("unreachable or the read failed → None", E.states("tsite", run_op=failed) is None)

# ---------- taskq site env: one hub job per machine; --wait builds here, base envs first ----------
import contextlib  # noqa: E402
import io  # noqa: E402
import envs_cli  # noqa: E402
import jobs  # noqa: E402


def cli(*argv, states=None, build=None, add=None):
    """envs_cli.main with states / build / refill.add replaced → (exit code, stdout + stderr)."""
    save = E.states, E.build, refill.add
    E.states = lambda name, run=None: dict(states) if states is not None else None
    E.build = build or (lambda *a, **k: (_ for _ in ()).throw(AssertionError("built")))
    refill.add = add or (lambda *a: (_ for _ in ()).throw(AssertionError("started a job")))
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = envs_cli.main(list(argv))
    except SystemExit as e:
        rc = e.code
    finally:
        E.states, E.build, refill.add = save
    return rc, out.getvalue()


adds = []
rc, out = cli("env", "tsite", add=lambda *a: adds.append(a) or 41)
ok("taskq site env <machine>: starts one hub job (step env_build, key the machine) that runs --wait, prints its id and how to follow it, returns",
   rc == 0 and len(adds) == 1 and adds[0][:2] == (proto.ENV_BUILD, "tsite") and adds[0][3] == "tsite"
   and adds[0][2].endswith("envs_cli.py env tsite --wait") and "job 41" in out and "taskq jobs" in out and "taskq site env tsite -n" in out, (adds, out))
adds.clear()
rc, out = cli("env", "tsite", "alt", "base", add=lambda *a: adds.append(a) or 42)
ok("named envs go into the job's command", rc == 0 and adds[0][2].endswith("env tsite alt base --wait"), adds)


def busy(*a):
    raise jobs.Busy("env_build:tsite is already running (job 41)")


rc, out = cli("env", "tsite", add=busy)
ok("a build of that machine is running: say so, exit non-zero, start nothing", rc == proto.EXIT["job_busy"] and "running already" in out, out)
ok("--variant with more than one env, or an unknown env: refused before starting anything",
   cli("env", "tsite", "alt", "base", "--variant", "x")[0] == 2 and cli("env", "tsite", "nosuch")[0] == proto.EXIT["gone"])
built = []


def fake_build(name, env, v=None, say=print, **kw):
    built.append((env, v))
    return (1, "check failed") if env in fail else (0, f"{env} built")


fail = set()
rc, out = cli("env", "tsite", "--wait", states={"old": "not spec-built", "base": "not built", "alt": "spec changed"}, build=fake_build)
ok("--wait, no env named: every spec env not ready, base env first, each with its variant", rc == 0 and built == [("base", "cu128"), ("alt", "default")], (built, out))
built.clear()
rc, out = cli("env", "tsite", "--wait", states={"old": "not spec-built", "base": "ok", "alt": "check failed"}, build=fake_build)
ok("--wait: envs already ok are left alone", rc == 0 and built == [("alt", "default")], built)
built.clear()
rc, out = cli("env", "tsite", "--wait", states={"old": "not spec-built", "base": "ok", "alt": "ok"}, build=fake_build)
ok("--wait: nothing to build → exit 0, says so", rc == 0 and built == [] and "ready" in out, out)
fail = {"base"}
rc, out = cli("env", "tsite", "--wait", states={"old": "not spec-built", "base": "no space", "alt": "not built"}, build=fake_build)
ok("--wait: a failed build fails the run; an env on that base is not built", rc == 1 and built == [("base", "cu128")]
   and "base env base is not ready" in out, (built, out))
built.clear()
fail = set()
rc, out = cli("env", "tsite", "alt", "base", "--wait", states={"old": "not spec-built", "base": "ok", "alt": "ok"}, build=fake_build)
ok("--wait with named envs: built even when ok, base env first", rc == 0 and built == [("base", "cu128"), ("alt", "default")], built)
built.clear()
rc, out = cli("env", "tsite", "--wait", states=None, build=fake_build)
ok("--wait: machine not reachable → exit 1, nothing built", rc == 1 and built == [] and "cannot reach" in out, out)
rc, out = cli("env", "tsite", "-n", states={"old": "not spec-built", "base": "ok"})
ok("-n without an env: each env's state, nothing started", rc == 0 and "base\tok" in out, out)

M.MACHINES.clear()
M.MACHINES.update(SAVE_M)

# ---------- lock files: offline builds ----------
import base64  # noqa: E402
import json  # noqa: E402
import zipfile  # noqa: E402
import relay_remote as RM  # noqa: E402


def sha(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()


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


def write_lock(specs, env, v, conda=(), pip=(), base=None):
    lk = dict(format=1, name=env, variant=v, spec_sha256=sha(f"{specs}/{env}.yml"), platform={"subdir": "linux-64"}, base=base,
              conda=list(conda), pip=list(pip))
    json.dump(lk, open(f"{specs}/{env}.{v}.lock.json", "w"))
    return lk


LD = fixture.tmpdir(prefix="envlock.", dir=os.environ.get("TMPDIR"))
SAVE_SPECS, SAVE_BA, SAVE_ST = M.SPECS, E.base_activation, os.environ.get("TASKQ_STATE")
os.makedirs(f"{LD}/specs")
for n in ("cbase", "tiny"):
    open(f"{LD}/specs/{n}.check.py", "w").write("import sys\nprint('ok', sys.prefix)\n")
open(f"{LD}/specs/cbase.yml", "w").write("python: '3.12'\nchannels: [conda-forge]\n")
open(f"{LD}/specs/tiny.yml", "w").write("base: sysbase\npip:\n  - tinypkg\n")
M.SPECS = f"{LD}/specs"
os.environ["TASKQ_STATE"] = f"{LD}/state"
WH = f"{LD}/state/{proto.WHEELHOUSE}"
whl = tiny_wheel(fixture.tmpdir(prefix="whl.", dir=LD))
ok("wheel file name: the local version becomes the metadata version, nothing else changes", E.wheel_name(dict(fn="m_s-2.3.0+cu12torch2.5-cp311-cp311-linux_x86_64.whl", version="2.3.0"))
   == "m_s-2.3.0-cp311-cp311-linux_x86_64.whl" and E.wheel_name(dict(fn="a-1.0-py3-none-any.whl", version="1.0")) == "a-1.0-py3-none-any.whl"
   and E.wheel_name(dict(fn="x-1.0.conda", version="1.0")) == "x-1.0.conda")
pkg = f"{LD}/fake-1.0-0.conda"
open(pkg, "wb").write(b"not really a conda package")
cpk = dict(put(WH, pkg), name="fake", version="1.0", build="0", channel="https://x/linux-64", subdir="linux-64",
           md5=hashlib.md5(open(pkg, "rb").read()).hexdigest())
wpk = dict(put(WH, whl), name="tinypkg", version="0.1", no_deps=True)
write_lock(M.SPECS, "cbase", "default", conda=[cpk])
write_lock(M.SPECS, "tiny", "default", pip=[wpk])
M.MACHINES["lsite"] = dict(label="lock test", hostname=r"lsite-host", ssh="lsite", scheduler="resident", root="/r/l",
                           conda=("/opt/c", "base"), envs={"cbase": "spec", "tiny": "spec", "sysbase": ("conda", "s")},
                           workers=[dict(cpus=4)], ssh_master=True)
s_ = E.build_script("lsite", "cbase", store="/r/l/pkgs")
ok("lock: conda builds offline (--offline, explicit file, temp package dir)", 'conda create --offline -y -p "$P" --file "$T/explicit.txt"' in s_
   and 'CONDA_PKGS_DIRS="$T/pkgs"' in s_ and "CONDA_OFFLINE=1" in s_ and "conda-forge" not in s_)
ok("lock: each package is hard-linked from the package dir by sha256 under its original name, with md5 in explicit, after its sha256 check",
   f"pkgs {cpk['sha256']} {cpk['fn']} {cpk['md5']}" in s_ and "BL=/r/l/pkgs" in s_ and s_.index("sha256sum") < s_.index('ln -f "$s"')
   and 'file://$T/pkgs/$fn#$md5' in s_ and 'ln -f "$s"' in s_)
s_ = E.build_script("lsite", "tiny", store="/r/l/pkgs")
ok("lock: pip installs from local files only, by hash, without deps", "--no-index --no-deps --require-hashes" in s_ and '--find-links "$T/wheels"' in s_
   and f"tinypkg==0.1 --hash=sha256:{wpk['sha256']}" in s_ and "pip install --index-url" not in s_)
ok("lock: the temp dir is removed in the trap, .built is written before the symlink switch", 'rm -rf "$T"' in s_ and s_.index("CHECK_EOF") < s_.index('> "$P/.built"') < s_.index("mv -T"))
ok("lock: passes bash -n", all(subprocess.run(["bash", "-n"], input=E.build_script("lsite", n, store="~/q/pkgs"), text=True).returncode == 0
                       for n in ("cbase", "tiny")))
try:
    E.build_script("lsite", "cbase")
    ok("lock: no package dir given → error", False)
except E.EnvError:
    ok("lock: no package dir given → error", True)
ok("lock: space needed = packages x 2.5 + one temp copy", E.lock_need(E.load_lock("tiny", "default")) == int(wpk["size"] * 3.5))
ok("lock: paths in the wheelhouse", E.lock_files(E.load_lock("tiny", "default")) == {wpk["sha256"]: f"{WH}/{wpk['sha256'][:2]}/{wpk['sha256']}"})
json.dump(dict(format=1, name="tiny", variant="default", conda=[], pip=[dict(wpk, fn="../x")]), open(f"{M.SPECS}/tiny.v2.lock.json", "w"))
try:
    E.load_lock("tiny", "v2")
    ok("lock: a path in fn → error", False)
except E.EnvError:
    ok("lock: a path in fn → error", True)
os.remove(f"{M.SPECS}/tiny.v2.lock.json")
ok("no lock for that variant → None (builds from the network as before)", E.load_lock("tiny", "nolock") is None)

# entries still conda / venv can be built by hand (taskq site env), and a venv base uses the spec-built one
M.MACHINES["lsite"]["envs"]["tiny"] = ("venv", "/old/tiny", "sysbase")
open(f"{LD}/specs/sysbase.yml", "w").write("python: '3.12'\n")
open(f"{LD}/specs/sysbase.check.py", "w").write("print('ok')\n")
s_ = E.build_script("lsite", "tiny", store="/r/l/pkgs")
ok("an entry still venv can be built by hand, with the spec-built base under env_root", "source /r/l/envs/sysbase/.activate" in s_)
M.MACHINES["lsite"]["envs"].update(tiny="spec", sysbase="spec")
ok("a spec entry's base env comes first", list(E.wanted("lsite")) == ["cbase", "sysbase", "tiny"])
os.remove(f"{LD}/specs/sysbase.yml")
ok("a base env without a spec is not built", list(E.wanted("lsite")) == ["cbase", "tiny"])
M.MACHINES["lsite"]["envs"]["sysbase"] = ("conda", "s")
ok("every spec entry is built, with its variant from the entry", E.wanted("lsite") == {"cbase": "default", "tiny": "default"})

# states: the two forms of .failed
hc, ht = E.vhash("cbase", "default"), E.vhash("tiny", "default")
now = 2_000_000_000
W = {"cbase": "default", "tiny": "default"}
rows = {"cbase": dict(failed=f"{hc} {now - 60} rc 1"), "tiny": dict(failed=f"{ht} {now - 60} nospace 900 100")}
st = E.classify(rows, W, now)
ok("states: rc → check failed, nospace → no space", st == {"cbase": "check failed", "tiny": "no space"})
ok("not ready: every needed env whose state is not ok", E.not_ready("lsite", rows, now) == {"cbase": "check failed", "tiny": "no space"}
   and E.not_ready("lsite", {"cbase": dict(ok=hc, active=True), "tiny": dict(ok=ht, active=True)}, now) == {})

# build(): the executor checks the space first, the hub pushes the wheelhouse packages into its package dir, then it runs; no run
# without space or with packages not put there; not reachable means no connection
calls = []
free = [10 ** 12]
pushed = [[]]  # what the push returns (rels still bad) or raises


def run_op(name, what, data, timeout=None, say=None):
    if what == "push":
        calls.append(("push", name, data))
        if isinstance(pushed[0], Exception):
            raise pushed[0]
        return pushed[0]
    calls.append(("mark", data["mode"], data["need"], what))
    return dict(ok=free[0] >= data["need"], free=free[0], need=data["need"])


def run_cmd(name, cmd, timeout, input=None):
    calls.append(("run", name, input))
    return 0, "built", ""


SAVE_UR = RM.unreachable
RM.unreachable = lambda name: None
rel = f"{wpk['sha256'][:2]}/{wpk['sha256']}"
PK = f"/r/l/{proto.ROOT['pkgs']}"
rc, out = E.build("lsite", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
ok("executor: check space (site_ops env_mark) → push the packages → run", rc == 0 and [c[0] for c in calls] == ["mark", "push", "run"]
   and calls[0][3] == "env_mark", calls)
ok("executor: the hub pushes each package from its wheelhouse into the executor's pkgs as <first two>/<sha256>",
   calls[1][1] == M.hub() and calls[1][2] == dict(to="lsite", files=[[rel, f"{WH}/{rel}"]], into="pkgs"), calls)
ok("executor: the build reads the packages from <root>/pkgs", f"BL={PK}\n" in calls[2][2], calls[2][2][:2000])
rc, out = E.build("lsite", "tiny", dry=True)
ok("dry run: says how many packages go where, from the hub's wheelhouse", rc == 0
   and out.startswith(f"first put 1 packages into {PK} from {M.hub()}'s wheelhouse\n") and f"BL={PK}" in out, out[:300])
for what, ret in (("rels still bad", [rel]), ("an error", RuntimeError("push failed on hub: tunnel down"))):
    calls.clear()
    pushed[0] = ret
    try:
        rc, out = E.build("lsite", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
    except E.EnvError as e:
        rc, out = None, str(e)
    ok(f"executor: push gives {what} → EnvError (naming the packages left), .building cleared, no run", rc is None
       and "packages were not put on lsite" in out and (wpk["fn"] in out or what == "an error")
       and [c[:2] for c in calls] == [("mark", "reserve"), ("push", M.hub()), ("mark", "clear")], (calls, out))
pushed[0] = []
calls.clear()
free[0] = 10
rc, out = E.build("lsite", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
ok("executor: no space → no transfer, no run, exit 1", rc == 1 and [c[0] for c in calls] == ["mark"] and "no space" in out, (calls, out))
calls.clear()
free[0] = 10 ** 12
M.MACHINES["lhubx"] = dict(label="like the hub", hostname=r"lh-host", ssh=None, root="/h/x", conda=("/opt/c", "base"), envs={"tiny": "spec", "sysbase": ("conda", "s")})
rc, out = E.build("lhubx", "tiny", run=run_cmd, run_op=run_op, say=lambda *_: None)
ok("not an executor (the hub): builds straight from its wheelhouse, no push", rc == 0 and [c[0] for c in calls] == ["mark", "run"]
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

# the build script checks each package's sha256 before using it (runs the generated script up to the conda step, which fails
# here: no conda)
M.MACHINES["lpk"] = dict(label="pkg check", hostname=r"lpk-host", ssh=None, scheduler="resident", root=f"{LD}/pkroot",
                         conda=(f"{LD}/noconda", "base"), envs={"cbase": "spec"}, workers=[dict(cpus=1)])
cr = f"{cpk['sha256'][:2]}/{cpk['sha256']}"
BADS = f"{LD}/badpkgs"
os.makedirs(f"{BADS}/{cpk['sha256'][:2]}")
open(f"{BADS}/{cr}", "wb").write(b"other bytes")
fl_ = f"{LD}/pkroot/{proto.ROOT['envs_ok']}/cbase"
for store, bad in ((WH, False), (BADS, True)):
    r = subprocess.run(["bash"], input=E.build_script("lpk", "cbase", store=store), capture_output=True, text=True)
    msg = f"package {cpk['fn']} does not match its sha256"
    ok("build script: a package that does not match its sha256 → stops there, .failed written, .building removed, nothing installed" if bad
       else "build script: matching packages pass the check (stops later, at conda)",
       r.returncode != 0 and (msg in r.stdout) == bad and "missing package" not in r.stdout
       and os.path.isfile(fl_ + proto.ENV_MARK["failed"]) and not os.path.exists(fl_ + proto.ENV_MARK["building"])
       and not glob.glob(f"{LD}/pkroot/envs/cbase-*") and not glob.glob(f"{LD}/pkroot/envs/.tmp-*"), r.stdout + r.stderr)
del M.MACHINES["lpk"]
M.MACHINES["lremote"] = dict(label="remote", hostname=r"lr-host", ssh="lr", conda=None, envs={"tiny": "spec"})
try:
    E.build("lremote", "tiny", run=run_cmd)
    ok("a locked env is not built on a remote machine that is neither hub nor executor", False)
except E.EnvError:
    ok("a locked env is not built on a remote machine that is neither hub nor executor", True)
del M.MACHINES["lremote"]
del M.MACHINES["lsite"]

# A real build on this machine as executor (offline; the test runs as that machine, TASKQ_MACHINE): the venv builds on an
# existing Python, pip packages go from the hub's wheelhouse into this machine's pkgs (same machine as the hub: hard links). The site_ops operations (env_mark
# here, push on the hub) run in this process, with TASKQ_ROOT / TASKQ_MACHINE as relay_remote.op prefixes (the local entry
# exists only in this process's machine table, not in the config the child reads)
import site_ops as SO  # noqa: E402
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


SAVE_OP, SAVE_HUBROOT = RM.op, M.MACHINES[M.hub()]["root"]
RM.op = local_op
M.MACHINES[M.hub()]["root"] = f"{LD}/hubroot"  # the temp dir the hub uses for push lives under its root: never touch the real home
pyd = next((p for p in (os.path.expanduser("~/miniforge3/bin"), os.path.dirname(sys.executable))
            if os.access(f"{p}/python3", os.X_OK)
            and subprocess.run([f"{p}/python3", "-c", "import venv, ensurepip"], capture_output=True).returncode == 0), None)
if pyd is None:  # the local builds below need a Python that can make venvs with pip
    RM.op, M.MACHINES[M.hub()]["root"] = SAVE_OP, SAVE_HUBROOT
    print("SKIP: no Python with venv and ensurepip (~/miniforge3/bin or this one): local env builds not checked")
    sys.exit(1 if fails else 77)
E.base_activation = lambda name, base: f'export PATH={pyd}:"$PATH"'
open(f"{LD}/specs/tiny.check.py", "w").write("import tinypkg, sys\nprint('tinypkg', tinypkg.VERSION, sys.prefix)\n")
M.MACHINES["toff"] = dict(label="local", hostname=r"toff-host", ssh=None, scheduler="resident", root=f"{LD}/root", conda=None,
                          envs={"sysbase": ("conda", "unused"), "tiny": "spec"}, workers=[dict(cpus=2)])
SAVE_ME = os.environ.get("TASKQ_MACHINE")
os.environ["TASKQ_MACHINE"] = "toff"
PX = {k: os.environ.get(k) for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "PIP_INDEX_URL")}
os.environ.update(http_proxy="http://127.0.0.1:9", https_proxy="http://127.0.0.1:9", HTTP_PROXY="http://127.0.0.1:9",
                  HTTPS_PROXY="http://127.0.0.1:9", PIP_INDEX_URL="http://127.0.0.1:9/simple")
rc, out = E.build("toff", "tiny")
ok("offline build on this machine: exit 0", rc == 0, out)
ok("a local executor takes the executor path: env_mark here, then push on the hub", ops_run == [("toff", "env_mark"), (M.hub(), "push")], ops_run)
ok("local executor: once built, the packages it used are gone from this machine's pkgs, the wheelhouse keeps them",
   not os.path.exists(f"{LD}/root/{proto.ROOT['pkgs']}/{rel}") and os.path.isfile(f"{WH}/{rel}"))
okf = f"{LD}/root/state/envs/tiny.ok"
ok("offline build on this machine: .ok holds the hash, state ok, no temp dir left", os.path.isfile(okf) and open(okf).read().strip() == E.vhash("tiny", "default")
   and E.states("toff")["tiny"] == "ok" and not glob.glob(f"{LD}/root/envs/.tmp-*"))
r = subprocess.run(["bash", "-c", M.activate("toff", "tiny") + "\npython -c 'import tinypkg; print(tinypkg.__file__)'"],
                   capture_output=True, text=True)
ok("offline build on this machine: the wheelhouse package imports after activation", r.returncode == 0 and f"{LD}/root/envs/tiny-" in r.stdout, r.stdout + r.stderr)
SAVE_CHECK = open(f"{LD}/specs/tiny.check.py").read()
open(f"{LD}/specs/tiny.check.py", "w").write("raise SystemExit(3)\n")
open(f"{LD}/specs/tiny.yml", "a").write("# check fails\n")
write_lock(M.SPECS, "tiny", "default", pip=[wpk])
rc, out = E.build("toff", "tiny")
fl = open(f"{LD}/root/state/envs/tiny{proto.ENV_MARK['failed']}").read() if os.path.isfile(f"{LD}/root/state/envs/tiny.failed") else ""
ok("failed check on this machine: .failed is one line in proto.ENV_FAILED_FMT (hash, time, rc), .building removed, state check failed, "
   "the old env stays in use", rc == 3 and len(fl.split()) > 1 and fl.split()[1].isdigit()
   and fl == proto.ENV_FAILED_FMT % (E.vhash("tiny", "default"), int(fl.split()[1]), 3) + "\n"
   and not os.path.exists(f"{LD}/root/state/envs/tiny.building")
   and E.states("toff")["tiny"] == proto.ENV_STATE["failed"] and os.path.isfile(f"{LD}/root/envs/tiny/.activate"), (rc, fl, out))
ok("failed build: the packages stay in this machine's pkgs, hard links of the wheelhouse's (same machine)",
   os.path.samefile(f"{LD}/root/{proto.ROOT['pkgs']}/{rel}", f"{WH}/{rel}"))
open(f"{LD}/specs/tiny.check.py", "w").write(SAVE_CHECK)
hb = "0" * 64  # content does not match the hash in the lock
os.makedirs(f"{WH}/00", exist_ok=True)
shutil.copy(whl, f"{WH}/00/{hb}")
open(f"{LD}/specs/tiny.yml", "a").write("# changed\n")
write_lock(M.SPECS, "tiny", "default", pip=[dict(wpk, sha256=hb)])
rc, out = E.build("toff", "tiny")
st = E.states("toff")["tiny"]
ok("package hash mismatch → the build stops at that package's sha256 check, nothing built or installed, the old env stays in use",
   rc == 1 and f"package {wpk['fn']} does not match its sha256" in out and st == proto.ENV_STATE["failed"]
   and not glob.glob(f"{LD}/root/envs/tiny-{E.vhash('tiny', 'default')[:12]}") and os.path.isfile(f"{LD}/root/envs/tiny/.activate"), (rc, st, out))
for k, v in PX.items():
    if v is None:
        os.environ.pop(k, None)
    else:
        os.environ[k] = v
del M.MACHINES["toff"]
M.SPECS, E.base_activation = SAVE_SPECS, SAVE_BA
if SAVE_ME is None:
    os.environ.pop("TASKQ_MACHINE", None)
else:
    os.environ["TASKQ_MACHINE"] = SAVE_ME
if SAVE_ST is None:
    os.environ.pop("TASKQ_STATE", None)
else:
    os.environ["TASKQ_STATE"] = SAVE_ST

# ---------- a real small build (--real: temp dir, numpy only) ----------
if "--real" in sys.argv:
    d = fixture.tmpdir(prefix="envtest.", dir=os.environ.get("TMPDIR"))
    os.makedirs(f"{d}/specs")
    open(f"{d}/specs/tiny.yml", "w").write("# test\nbase: sysbase\npip:\n  - numpy\n")
    open(f"{d}/specs/tiny.check.py", "w").write("import numpy\nprint('numpy', numpy.__version__)\n")
    M.SPECS = f"{d}/specs"
    M.MACHINES["treal"] = dict(label="local test", hostname=r"treal-host", ssh=None, scheduler="resident", root=f"{d}/root",
                               conda=None, envs={"sysbase": ("conda", "unused"), "tiny": "spec"}, workers=[dict(cpus=2)])
    # base env: a local python with venv and without numpy (the hub uses miniforge's base)
    pyd = next(p for p in (os.path.expanduser("~/miniforge3/bin"), os.path.dirname(sys.executable))
               if subprocess.run([f"{p}/python3", "-c", "import venv, ensurepip"], capture_output=True).returncode == 0)
    E.base_activation = lambda name, base: f'export PATH={pyd}:"$PATH"'
    rc, out = E.build("treal", "tiny")
    print(out)
    ok("real build: exit 0", rc == 0)
    okf = f"{d}/root/state/envs/tiny.ok"
    ok("real build: .ok written with the spec hash", os.path.isfile(okf) and open(okf).read().strip() == M.spec_hash("tiny"))
    ok("real build: the symlink and .activate are there", os.path.isfile(f"{d}/root/envs/tiny/.activate"))
    r = subprocess.run(["bash", "-c", M.activate("treal", "tiny") + "\npython -c 'import numpy; print(numpy.__file__)'"],
                       capture_output=True, text=True)
    ok("real build: numpy imports after activation, from the new env", r.returncode == 0 and f"{d}/root/envs/tiny-" in r.stdout)
    ok("real build: state ok", E.states("treal") == {"sysbase": "not spec-built", "tiny": "ok"})
    open(f"{d}/specs/tiny.yml", "a").write("# changed\n")
    ok("real build: after a spec change → spec changed", E.states("treal")["tiny"] == "spec changed")
    open(f"{d}/specs/tiny.check.py", "w").write("import sys\nsys.exit('fails on purpose')\n")
    rc, out = E.build("treal", "tiny")
    st = E.states("treal")["tiny"]
    ok("real build: failed check → nonzero exit, state check failed, the old .ok unchanged", rc != 0 and st == "check failed"
       and open(okf).read().strip() != M.spec_hash("tiny"))
    shutil.rmtree(d)

    # conda + pip both from the lock, offline: first fetch the packages conda resolved from conda-forge into the wheelhouse, then build without a network
    import urllib.request
    cd_ = os.path.expanduser("~/miniforge3")
    d = fixture.tmpdir(prefix="envtestc.", dir=os.environ.get("TMPDIR"))
    os.makedirs(f"{d}/specs")
    open(f"{d}/specs/creal.yml", "w").write("python: '3.10.12'\nchannels: [conda-forge]\npip:\n  - tinypkg\n")
    open(f"{d}/specs/creal.check.py", "w").write("import sys, tinypkg\nassert sys.version.startswith('3.10.12'), sys.version\nprint('ok', tinypkg.VERSION)\n")
    M.SPECS = f"{d}/specs"
    os.environ["TASKQ_STATE"] = f"{d}/state"
    wh = f"{d}/state/{proto.WHEELHOUSE}"
    js = json.loads(subprocess.run([f"{cd_}/bin/conda", "create", "--dry-run", "--json", "-p", f"{d}/solve", "-c", "conda-forge",
                                    "--override-channels", "python=3.10.12"], capture_output=True, text=True, timeout=600).stdout)
    dl = fixture.tmpdir(prefix="dl.", dir=d)
    cpks = []
    for x in js["actions"]["LINK"]:
        fn = x["dist_name"] + ".conda"
        url = f"{x['base_url']}/{x['platform']}/{fn}"
        urllib.request.urlretrieve(url, f"{dl}/{fn}")
        cpks.append(dict(put(wh, f"{dl}/{fn}"), name=x["name"], version=x["version"], build=x["build_string"], url=url,
                         channel=x["base_url"], subdir=x["platform"], md5=hashlib.md5(open(f"{dl}/{fn}", "rb").read()).hexdigest()))
    w2 = tiny_wheel(fixture.tmpdir(prefix="whl.", dir=d))
    w2l = w2.replace("tinypkg-0.1-", "tinypkg-0.1+local-")  # the file name has a local version, the metadata does not (like the mamba_ssm wheel)
    os.rename(w2, w2l)
    w2 = w2l
    write_lock(M.SPECS, "creal", "default", conda=cpks, pip=[dict(put(wh, w2), name="tinypkg", version="0.1", no_deps=True)])
    shutil.rmtree(dl)
    M.MACHINES["creal"] = dict(label="local", hostname=r"creal-host", ssh=None, scheduler="resident", root=f"{d}/root", conda=(cd_, "base"),
                               envs={"creal": "spec"}, workers=[dict(cpus=2)])
    os.environ.update(http_proxy="http://127.0.0.1:9", https_proxy="http://127.0.0.1:9", HTTP_PROXY="http://127.0.0.1:9",
                      HTTPS_PROXY="http://127.0.0.1:9", PIP_INDEX_URL="http://127.0.0.1:9/simple", CONDA_OFFLINE="1")
    rc, out = E.build("creal", "creal")
    for k, v in dict(PX, CONDA_OFFLINE=None).items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    ok("real conda + pip build (offline, wheelhouse only): exit 0, state ok", rc == 0 and E.states("creal")["creal"] == "ok", out[-3000:])
    r = subprocess.run(["bash", "-c", M.activate("creal", "creal") + "\npython -c 'import sys, tinypkg; print(sys.prefix)'"],
                       capture_output=True, text=True)
    ok("real conda + pip build: activation gives the new env's Python 3.10.12 and imports the wheel", r.returncode == 0 and f"{d}/root/envs/creal-" in r.stdout,
       r.stdout + r.stderr)
    del M.MACHINES["creal"]
    M.SPECS = SAVE_SPECS
    if SAVE_ST is None:
        os.environ.pop("TASKQ_STATE", None)
    else:
        os.environ["TASKQ_STATE"] = SAVE_ST
    shutil.rmtree(d)

RM.op, M.MACHINES[M.hub()]["root"] = SAVE_OP, SAVE_HUBROOT

print("all passed" if not fails else f"{fails} failures")
sys.exit(1 if fails else 0)

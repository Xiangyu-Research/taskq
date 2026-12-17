#!/usr/bin/env python3
"""Test check.py: the fixed config has no problems; broken copies (machine table, project file, env descriptions), broken plugins and
broken experiment tables (edited in-process) are all reported; raw data is checked against the store's data dir (really runs
site_ops probe).

    python3 queue/test_check.py
"""
import copy
import os
import shutil
import sys
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()
sys.path.insert(0, HERE)

ok = fixture.ok


def run(*a, env=None):
    r = fixture.run(os.path.join(HERE, "check.py"), *a, env={**os.environ, **(env or {})})
    return r.returncode, r.stdout, r.stderr


import check as C  # noqa: E402
import relay_bundle as B  # noqa: E402
PLUG = os.path.relpath(os.path.join(HERE, "testdata", "plugins", "recipes.py"), B.REPO)
_files = B.contents(None)
ok("bundle: plugin modules left out of the bundle (bundle_skip) are reported; the full bundle misses none",
   C.missing_plugins(_files) == [] and C.missing_plugins({k: v for k, v in _files.items() if k != PLUG}) == [PLUG])
account = os.path.expanduser("~/.taskq/plugins/demo/readers")
os.makedirs(account)
with open(os.path.join(account, "extra.py"), "w") as f:
    f.write("PROGRESS = {}")
with patch.dict(os.environ, TASKQ_PLUGINS=os.path.dirname(account)):
    reader = f"{B.BC}/plugins/0/readers/extra.py"
    ok("bundle: check account progress readers at their packaged location",
       C.missing_plugins({}) == [reader] and C.missing_plugins(B.config_files()) == [])

_named = C.named_but_left_out({"a/run.sh": ("cat $HERE/model.digest; see LICENSE and notes.md\n", True), "a/x.py": ("open('big.json')", False)},
                              {"a/model.digest": "suffix", "a/LICENSE": "suffix", "a/notes.md": "suffix", "a/big.json": "too large",
                               "a/skip.py": "bundle_skip", "a/unused.dat": "suffix"})
ok("bundle: tracked files left out by suffix or size and named in bundled code are reported (not docs, extensionless names, bundle_skip)",
   _named == [("a/big.json", "too large", "a/x.py"), ("a/model.digest", "suffix", "a/run.sh")])
ok("bundle: left_out lists none of the bundle's files", not set(B.left_out(None)) & set(_files))

FAST = ("machines", "project", "plugins", "experiments", "flow", "tasks", "steps")
rc, out, err = run("--quick")
ok("fixed config: exit 0, every --quick group checked, no ERROR", rc == 0 and "ERROR [" not in err and all(g in out for g in FAST))
ok("--quick: does not run inputs, raw, bundle", not any(g in out for g in ("inputs ", "raw ", "bundle ")))
rc, out, err = run("--only", "inputs")
ok("inputs: every step with inputs_cmd really runs once (in an empty data dir) and lists inputs", rc == 0 and "inputs" in out and "ERROR [" not in err)
from unittest.mock import patch
with patch.object(C, "PLUGIN_ERR", RuntimeError("fixture plugin unavailable")):
    blocked = C.run(["tasks", "inputs"])
    ok("selected dependent checks fail if plugins block their execution",
       len(blocked.problems) == 1 and "blocked checks" in blocked.problems[0][1] and "fixture plugin unavailable" in blocked.problems[0][1])
    all_selected = C.run(["plugins", "tasks"])
    ok("the full prerequisite check does not count the same blocked group twice",
       sum("fixture plugin unavailable" in error for _, error in all_selected.problems) == 1)
rc, out, err = run("--only", "project")
ok("--only: checks just that group", rc == 0 and out.splitlines()[0].startswith("project") and "machines" not in out)
workflow = os.path.expanduser("~/.taskq/workflows/workflow.json")
os.makedirs(os.path.dirname(workflow))
with open(workflow, "w") as f:
    f.write('{"version":1,"tables":[],"settings":{"task_vars":{"nosuch":{"X":"1"}}}}')
rc, out, err = run("--only", "project", env={"TASKQ_STANDALONE": "1"})
ok("standalone: validate workflow settings and point at the account file",
   rc == 1 and "workflow.json task_vars names 'nosuch'" in err, err)

# broken config copies
bad = fixture.tmpdir()
cfgdir = os.path.join(bad, "config")
DATA = os.environ["DEMO_DATA_DIR"]
shutil.copytree(os.environ["TASKQ_CONFIG"], cfgdir, ignore=shutil.ignore_patterns("__pycache__"))


def edit(name, old, new, d=cfgdir):
    p = os.path.join(d, name)
    t = open(p, encoding="utf-8").read()
    assert old in t, (name, old)
    open(p, "w", encoding="utf-8").write(t.replace(old, new, 1))


pdir = fixture.project_reading("exps/*/experiments.py")
edit(".taskq.toml", '["30 8-20/2 * * *", "registry"]', '["30 8-20/2 * * *", "registry", "nosuch"], ["0 * * * *", "x", "site-slurm"]', d=pdir)
edit(".taskq.toml", 'name = "Demo"\n', 'name = "Demo"\norigin = "git@example.org:demo/demo.git"\n\n[auto]\nledger = true\nadvance = "yes"\n', d=pdir)
edit(".taskq.toml", 'site-res = ["DEMO_UNSET"]\n', 'site-res = ["DEMO_UNSET", "1X"]\nnosuch = ["X"]\n\n[task_vars.nosuch2]\nY = "1"\n', d=pdir)
edit("machines.py", "dict(gpu=\"1\"),", "dict(gpu=\"1\", slot=2), dict(gpu=\"1\"),")
edit("machines.py", 'dict(gpu="0"),', 'dict(gpu="0", window=("9:00", "17:00")),')
edit("machines.py", 'dict(cpus=8)', 'dict(cpus=8, window=("23:00", "09:00"))')
edit("machines.py", 'worker_env="base", envs={"base": venv("w0"),', 'worker_env="nope", envs={"base": venv("w0"), "old": ("conda", "x"),')
edit("machines.py", 'budget=(15, 30), worker_env="base", envs={"base": venv("pt")}', 'budget=(15, 30), worker_env="base", envs={"base": venv("pt")}, workers=[dict(gpu="0")], job_names="nosuch"')
edit("machines.py", 'ready=2,\n                        env_job=', 'ready=-1,\n                        env_job=')
edit("machines.py", 'qos={"long": ("3-00:00:00", 1)}', 'qos={"long": 3}')
edit("machines.py", 'qos={"long": ("3-00:00:00", 4)})),', 'qos={"long": ("3-00:00:00", 4)}), cpu=dict(partition="cpu-b")),')
edit("machines.py", 'disk=(DATA, 100, None),', 'disk=(DATA, 100, None), ready=1,')
edit("machines.py", 'roles=("backup",), backup="~/st",', 'roles=("backup",), backup="~/st", partition="gpu",')
edit("machines.py", 'backup="~/st", partition="gpu",', 'backup="~/st", partition="gpu", backup_paths=("rel/x", "hub:' + DATA + '", '
     '"/nosuch/DEMO_DATA", "hub:/nosuch/a", "hub:/nosuch/b/a/", "hub:/nosuch/a/y", "hub:/nosuch/a/", "site-res:/nosuch/a", "unknown:/x", "site-res:/fault/../a"),')
edit("machines.py", 'envs={"base": venv("pt")}, workers=', 'envs={"base": venv("pt")}, backup_paths=("/nosuch/z",), workers=')
edit("machines.py", "\n}\n", '\n    "loc1": dict(label="L1", hostname=r"x1", scheduler="resident", root="' + DATA + '/q", workers=[dict(gpu="0")]),\n'
     '    "loc2": dict(label="L2", hostname=r"x2", root="/tmp/loc2"),\n'
     '    "loc3": dict(label="L3", hostname=r"x3", ssh="fake-l3", scheduler="resident", workers=[dict(gpu="0")]),\n'
     '    "loc4": dict(label="L4", hostname=r"x4", scheduler="resident", root="/tmp/loc4", workers=[dict(gpu="0")]),\n'
     '    "loc5": dict(label="L5", hostname=r"x5", ssh="loc2"),\n}\n')
edit("machines.py", "budget=(100, 50), ready=2", "budget=None, ready=2")
edit("machines.py", "dict(gpu=\"1\", slot=2), dict(gpu=\"1\"),", "dict(gpu=\"1\", slot=2), dict(gpu=\"1\", slots=-1),")
edit("specs/alt.yml", "pip: []", 'pip: ["pkg{bogus}"]')
edit("specs/alt2.check.py", "import sys", "def (")
rc, out, err = run("--quick", env={"TASKQ_CONFIG": cfgdir, "TASKQ_PROJECT": pdir})
ok("broken config: exit 1", rc == 1)
ok("unknown field: names the machine and field, suggests taskq machines fields",
   "MACHINES['site-slurm']: unknown field partition" in err
   and "workers[0] of MACHINES['site-res']: unknown field slot" in err and "taskq machines fields" in err)
ok("budget must be two numbers, a worker's slots a positive integer",
   "MACHINES['site-res']: budget must be a 2-number tuple, got None" in err and "workers[1] of MACHINES['site-res']: slots must be a positive integer, got -1" in err, err)
ok("a worker's window: two HH:MM times; a bad one names the worker and the form",
   "workers[2] of MACHINES['site-res']: window must be (\"HH:MM\", \"HH:MM\") with two different times, or None, got ('9:00', '17:00')" in err
   and "workers[3] of MACHINES['site-res']" not in err, err)
B_ = "MACHINES['site-slurm'] backup_paths: "
ok("backup_paths: require qualified absolute paths, unique non-overlapping roots and existing local directories",
   "MACHINES['site-slurm2'] backup_paths: only a backup machine (role backup) takes backup_paths" in err
   and B_ + "'rel/x' must use machine:/absolute/path" in err
   and B_ + "'/nosuch/DEMO_DATA' must use machine:/absolute/path" in err
   and B_ + "duplicate backup source hub:/nosuch/a" in err
   and B_ + "/nosuch/a/y is inside /nosuch/a" in err
   and B_ + "/nosuch/a is not a dir here on hub" in err
   and B_ + "unknown source machine 'unknown'" in err and B_ + "'site-res:/fault/../a' must be an absolute path" in err
   and "site-res:/nosuch/a" not in err, err)
ok("one GPU written as two workers", "duplicate worker names" in err and "gpu1" in err)
ok("slurm executor writes no workers, job_names must be in STYLES", "MACHINES['site-slurm2']: a slurm executor does not write workers" in err
   and "job_names 'nosuch'" in err)
ok("at most one executor may have ssh=None (a root-only machine is not an executor)", "at most one executor may have ssh=None (same machine as the hub), now ['loc1', 'loc4']" in err)
ok("machines other than the hub with neither ssh nor agent=True: reported (a root-only machine runs nothing)",
   "loc1, loc4 have neither ssh nor agent=True" in err)
ok("a machine name that is another machine's ssh name: reported (xssh takes machine names first)",
   "loc2: also another machine's ssh name" in err)
ok("an executor's root cannot be inside the store's data dir", "root of MACHINES['loc1'] is inside the store's data dir" in err
   and "root of MACHINES['loc4']" not in err)
ok("scheduler requires root", "MACHINES['loc3']: an executor (scheduler is set) needs root" in err)
ok("root without scheduler: only store and hub may", "MACHINES['loc2']: root is set but scheduler is not" in err
   and "root of MACHINES['hub']" not in err)
ok("worker_env not among envs; an env entry other than spec or venv", "MACHINES['site-res']: worker_env 'nope' is not among this machine's envs" in err
   and "env old in MACHINES['site-res'] must be" in err)
ok("cron setting: an entry on a machine not in the table, or on one without a repo",
   ".taskq.toml cron entry ['30 8-20/2 * * *', 'registry', 'nosuch'] runs on 'nosuch', not a machine" in err
   and ".taskq.toml cron entry ['0 * * * *', 'x', 'site-slurm'] runs on site-slurm, which has no repo" in err)
ok("unknown pip placeholder in an env description, check.py does not compile", "['bogus']" in err and "env description alt2: SyntaxError" in err)
ok("ready: below 0 on an executor, set on a machine that is no executor", "MACHINES['site-slurm2']: ready must be 0 or more, got -1" in err
   and "MACHINES['hub']: ready is for executors" in err)
ok("Slurm jobs: the wrong qos shape; a kind other than gpu (Slurm runs only GPU worker jobs)", "MACHINES['site-slurm2']: jobs gpu: gpu qos must be" in err
   and "MACHINES['site-slurm']: jobs must be {gpu: dict(" in err)
ok(".taskq.toml: a field not in the schema (origin comes from git now), [auto] parts that do not exist or are not true / false",
   ".taskq.toml: unknown field origin (taskq machines fields shows what may be written)" in err
   and ".taskq.toml [auto] ledger is not an automatic part" in err and ".taskq.toml [auto] advance must be true or false, got 'yes'" in err)
ok(".taskq.toml task_vars / task_unset: a machine not in the machine table, a name that is not a shell variable name",
   ".taskq.toml task_unset names 'nosuch', not a machine in the machine table" in err
   and ".taskq.toml task_vars names 'nosuch2', not a machine in the machine table" in err
   and ".taskq.toml task_unset site-res: not shell variable names (letters, digits and _, not starting with a digit): '1X'" in err
   and "site-res, not a machine" not in err and "DEMO_UNSET'" not in err)
ok("problems on stderr, each group's result on stdout", "problems" in out and "ERROR [" not in out)

# only one error: with no store the rest is still checked and the check itself does not fail
one = os.path.join(fixture.tmpdir(), "config")
shutil.copytree(os.environ["TASKQ_CONFIG"], one, ignore=shutil.ignore_patterns("__pycache__"))
edit("machines.py", 'roles=("hub", "store")', 'roles=("hub",)', d=one)
rc, out, err = run("--only", "machines", env={"TASKQ_CONFIG": one})
ok("no store: reported, the check itself does not fail", rc == 1 and "exactly one machine must have role store, now none" in err and "the check of this group failed" not in err)

# hub and store rules: one config copy per case, only machines
HUB = 'roles=("hub", "store"), repo="~/auto/demo",\n                root="~/demo_root", data=DATA,'
TRANSFER = 'transfer=("https://transfer.example.org", "172.18.0.1:18090")'


def machines_err(*edits):
    d = os.path.join(fixture.tmpdir(), "config")
    shutil.copytree(os.environ["TASKQ_CONFIG"], d, ignore=shutil.ignore_patterns("__pycache__"))
    for old, new in edits:
        edit("machines.py", old, new, d=d)
    rc, out, err = run("--only", "machines", env={"TASKQ_CONFIG": d})
    return rc, err


rc, err = machines_err(('ssh=None, roles=("hub", "store")', 'ssh="fake-hub", roles=("hub", "store")'))
ok("hub ssh is not None: reported", rc == 1 and "hub (hub) must have ssh None" in err and "the check of this group failed" not in err)
rc, err = machines_err((HUB, 'roles=("hub", "store"), repo="~/auto/demo",'), (TRANSFER, ""))
ok("store without data, root; store without transfer when executors use a tunnel: all reported", rc == 1 and "store (hub) needs data" in err
   and "store (hub) needs root" in err and "store (hub) needs transfer: site-res" in err and "the check of this group failed" not in err)
# hub and store separate: the store is on another machine (over ssh), the hub only coordinates
ST = ('\n}\n', '\n    "st": dict(label="ST", hostname=r"st-host", ssh="fake-st", roles=("store",), root="~/st_root",'
      ' data="/data/st", transfer=("https://t.example.org", "10.0.0.1:18090")),\n}\n')
rc, err = machines_err((HUB, 'roles=("hub",), repo="~/auto/demo",'), (TRANSFER, ""), ST)
ok("hub and store separate, no local executor, no locked env: hub needs no root or transfer", rc == 0 and "ERROR [" not in err)
rc, err = machines_err((HUB, 'roles=("hub",), repo="~/auto/demo",'), (TRANSFER, ""), ST,
                       ('envs={"base": venv("w0"),', 'envs={"sp": "spec", "base": venv("w0"),'),
                       ('\n}\n', '\n    "loc": dict(label="L", hostname=r"xl", scheduler="resident", root="/tmp/locx", workers=[dict(gpu="0")]),\n}\n'))
ok("an executor with ssh=None and the store on another machine: the store must also be here", "loc share the hub's machine (ssh is None); store (st) on another machine" in err)
ok("an executor with a locked env: hub needs root, and transfer when sent over a tunnel",
   "hub (hub) needs root: site-res use locked envs" in err and "hub (hub) needs transfer: site-res" in err)
rc, err = machines_err(('roles=("hub", "store"), repo="~/auto/demo",', 'agent=True, roles=("hub", "store"), repo="~/auto/demo",'))
ok("the hub with agent=True: reported (taskq hub run runs its clock)", rc == 1 and "hub (hub) has agent=True" in err)
# the file service's public address carries session tokens and files: https, plain http only to this machine
rc, err = machines_err((TRANSFER, 'transfer=("http://transfer.example.org", "172.18.0.1:18090")'))
ok("transfer address over plain http to another host: reported", rc == 1
   and "MACHINES['hub']: transfer's address 'http://transfer.example.org' is not https" in err)
rc, err = machines_err((TRANSFER, 'transfer=("http://127.0.0.1:18090", "127.0.0.1:18090"),'))
ok("transfer address over plain http to this machine: fine", rc == 0 and "is not https" not in err)
# the hub API and web console sit on the store's file service and read the hub's files: ui_proxy only on the hub's machine,
# which is the store too and has transfer; requests are matched by source address, so each item is a plain IP literal
UI = TRANSFER + ', ui_proxy=("172.18.255.10", "fd00::1")'
rc, err = machines_err((TRANSFER, UI))
ok("ui_proxy on the hub that is the store and has transfer: fine", rc == 0 and "ui_proxy" not in err)
rc, err = machines_err((TRANSFER, TRANSFER + ', ui_proxy="172.18.255.10"'))
ok("ui_proxy as one string: fine", rc == 0 and "ui_proxy" not in err)
rc, err = machines_err((TRANSFER, TRANSFER + ', ui_proxy=("proxy.example.org", "172.018.255.10", "FD00::1", "10.0.0.0/8")'))
ok("ui_proxy items that are not plain IP addresses (a name, a leading zero, upper case IPv6, a network): each reported", rc == 1
   and all(f"hub: ui_proxy {a!r} is not an IP address" in err for a in ("proxy.example.org", "172.018.255.10", "FD00::1", "10.0.0.0/8")))
rc, err = machines_err((TRANSFER, TRANSFER + ', ui_proxy="proxy.example.org"'))
ok("ui_proxy as one string that is not an IP address: reported", rc == 1 and "hub: ui_proxy 'proxy.example.org' is not an IP address" in err)
rc, err = machines_err(('gpu_log=True, budget=(100, 50),', 'gpu_log=True, budget=(100, 50), ui_proxy=("172.18.255.10",),'))
ok("ui_proxy on an executor: reported", rc == 1 and "site-res has ui_proxy" in err and "hub has ui_proxy" not in err)
rc, err = machines_err((TRANSFER, 'ui_proxy=("172.18.255.10",),'))
ok("ui_proxy on a hub without transfer: reported", rc == 1 and "hub has ui_proxy" in err)
rc, err = machines_err((HUB, 'roles=("hub",), repo="~/auto/demo",'), (TRANSFER, 'ui_proxy=("172.18.255.10",),'), ST)
ok("ui_proxy on a hub whose store is another machine: reported", rc == 1 and "hub has ui_proxy" in err and "must be the store too" in err)

rc, err = machines_err(('gres="gpu:a:1", qos={"long": ("3-00:00:00", 4)}', 'gres="gpu:a:1", slots=0, qos={"long": ("3-00:00:00", 4)}'))
rc2, err2 = machines_err(('gres="gpu:a:1", qos={"long": ("3-00:00:00", 4)}', 'gres="gpu:a:1", slots=2, qos={"long": ("3-00:00:00", 4)}'))
ok("a Slurm jobs entry's slots must be a positive int (0 reported, 2 fine)", rc == 1 and "slots=trainings at once" in err
   and rc2 == 0 and "slots" not in err2)
rc, err = machines_err(("budget=(100, 50), ready=2", "budget=(100, 50), ready=0"))
ok(f"ready 0: fine ({err[-300:]})", rc == 0 and "ERROR [" not in err)

# the store's data dir and an executor's data dir (<root>/data) on the same machine must not overlap either way: a worker's done
# markers would make results count as already on the store, and the hub would delete the executor's copy (the only one)
OVER = "data dir {} and the store's data dir {} overlap"
EXEC = ('roles=("hub", "store"), repo="~/auto/demo",', 'roles=("hub", "store"), repo="~/auto/demo", scheduler="resident", workers=[dict(cpus=2)],')
dd = os.path.realpath(fixture.tmpdir())


def ok_err(what, cond, err):
    ok(what, cond)
    if not cond:
        print(err)


rc, err = machines_err(EXEC, ('data=DATA', f'data="{dd}/st"'), ('root="~/demo_root"', f'root="{dd}/root"'))
ok_err("the store is also an executor with a data dir of its own: nothing reported", "overlap" not in err and "inside the store's data dir" not in err, err)
rc, err = machines_err(EXEC, ('data=DATA', f'data="{dd}/root/data"'), ('root="~/demo_root"', f'root="{dd}/root"'))
ok_err("the store is also an executor and its data dir is the store's data dir: reported", rc == 1 and "MACHINES['hub']: its " + OVER.format(f"{dd}/root/data", f"{dd}/root/data") in err, err)
rc, err = machines_err(EXEC, ('data=DATA', f'data="{dd}/root/data/results"'), ('root="~/demo_root"', f'root="{dd}/root"'))
ok_err("the store's data dir inside the executor's data dir: reported", rc == 1 and OVER.format(f"{dd}/root/data", f"{dd}/root/data/results") in err, err)
rc, err = machines_err(EXEC, ('data=DATA', f'data="{dd}/root"'), ('root="~/demo_root"', f'root="{dd}/root"'))
ok_err("the executor's root (so its data dir) inside the store's data dir: reported", rc == 1 and "root of MACHINES['hub'] is inside the store's data dir" in err, err)
os.makedirs(f"{dd}/root2")
os.makedirs(f"{dd}/st2")
os.symlink(f"{dd}/st2", f"{dd}/root2/data")
rc, err = machines_err(EXEC, ('data=DATA', f'data="{dd}/st2"'), ('root="~/demo_root"', f'root="{dd}/root2"'))
ok_err("the executor's data dir is a link to the store's data dir: found after resolving links, reported",
       rc == 1 and OVER.format(f"{dd}/st2", f"{dd}/st2") in err, err)
rc, err = machines_err(('data=DATA', f'data="{dd}/loc/data"'),
                       ('\n}\n', f'\n    "loc": dict(label="L", hostname=r"xl", agent=True, scheduler="resident", root="{dd}/loc", workers=[dict(gpu="0")]),\n}}\n'))
ok_err("another executor on the store's machine (both ssh=None) whose data dir is the store's: reported",
       rc == 1 and "MACHINES['loc']: its " + OVER.format(f"{dd}/loc/data", f"{dd}/loc/data") in err, err)

# broken labels plugin: PLAN_TITLES() fails or returns the wrong thing; --only plugins reports them
lab = os.path.join(fixture.tmpdir(), "plugins")
os.makedirs(lab)
with open(os.path.join(lab, "labels.py"), "w", encoding="utf-8") as f:
    f.write('def PLAN_TITLES():\n    return 1 / 0\n')
rc, out, err = run("--only", "plugins", env={"TASKQ_PLUGINS": lab})
ok("broken labels plugin: PLAN_TITLES() failing is reported", rc == 1 and "ZeroDivisionError" in err)
with open(os.path.join(lab, "labels.py"), "w", encoding="utf-8") as f:
    f.write('def PLAN_TITLES():\n    return {"X1": 3}\n')
rc, out, err = run("--only", "plugins", env={"TASKQ_PLUGINS": lab})
ok("labels plugin: PLAN_TITLES() not returning {number: title} strings is reported", rc == 1 and "must return {number: title}" in err)
imp = os.path.join(fixture.tmpdir(), "plugins")
os.makedirs(imp)
with open(os.path.join(imp, "bad_import.py"), "w", encoding="utf-8") as f:
    f.write("import taskq_api\nimport refill\n")
rc, out, err = run("--only", "plugins", env={"TASKQ_PLUGINS": os.environ["TASKQ_PLUGINS"] + os.pathsep + imp})
ok("a plugin imports a core module directly: reported (import taskq_api only)", "bad_import.py imports core ['refill'] directly" in err)
fn = os.path.join(fixture.tmpdir(), "plugins")
os.makedirs(fn)
with open(os.path.join(fn, "recipes.py"), "w", encoding="utf-8") as f:
    f.write('RECIPES = {"odd": dict(params={}, key="odd", env="base", cmd="true", out="o/x", done="D", verify="nope", pick="toy")}\n'
            'VERIFY = {"half": 1}\n')
rc, out, err = run("--only", "plugins", env={"TASKQ_PLUGINS": os.environ["TASKQ_PLUGINS"] + os.pathsep + fn})
ok("recipes plugin: a VERIFY entry that is not a function and a recipe verify naming no VERIFY function are reported; a known pick is fine",
   rc == 1 and "VERIFY['half'] is not a function" in err and "recipe odd: verify nope is not in recipes.py VERIFY" in err
   and "pick toy" not in err)

# store operations really run: the store root's (~/demo_root) code/current is a hand-made bundle (fixture.store_bundle)
STORE_ROOT = os.path.join(os.environ["HOME"], "demo_root")
fixture.store_bundle(STORE_ROOT)

# raw data: really run probe on the store; the store's data dir points at a temp dir
data = fixture.tmpdir()
rawc = os.path.join(fixture.tmpdir(), "config")
shutil.copytree(os.environ["TASKQ_CONFIG"], rawc, ignore=shutil.ignore_patterns("__pycache__"))
edit("machines.py", 'data=DATA,', f'data={data!r},', d=rawc)
for p in ("raw/holdout/A/inputs/a.in", "raw/labels/x/1-lab.dat", "raw/ext/E/labels/1.dat", "demo/probe/p1/inputs/a",
          "demo/probe/p1/targets.csv", "demo/probe/p2/inputs/a", "demo/probe/p2/items/a"):
    os.makedirs(os.path.dirname(os.path.join(data, p)), exist_ok=True)
    open(os.path.join(data, p), "w").close()
rc, out, err = run("--only", "raw", env={"TASKQ_CONFIG": rawc})
miss = [ln for ln in err.splitlines() if ln.startswith("ERROR [raw]")]
ok("raw: files on the store (wildcards included) are not reported; missing ones are reported by path with who needs them",
   rc == 1 and miss and all("splits_final.json" in ln for ln in miss) and "prepared/D101_alpha/splits_final.json" in err
   and "p1/arch_m" in err and "raw/labels" not in err)
for d in ("D101_alpha", "D103_alpha_one", "D111_beta", "D116_gamma"):
    os.makedirs(os.path.join(data, "prepared", d))
    open(os.path.join(data, "prepared", d, "splits_final.json"), "w").close()
rc, out, err = run("--only", "raw", env={"TASKQ_CONFIG": rawc})
ok("raw: all there -> pass", rc == 0 and "ERROR [" not in err)

# broken experiment tables (edit cached experiments and order in-process)
import check as K  # noqa: E402
import experiments as E  # noqa: E402
exps, final = E.load()
saved = copy.deepcopy(exps), copy.deepcopy(final)


def problems(*groups):
    K._FLOW.clear()
    return "\n".join(m for _, m in K.run(only=list(groups)).problems)


def restore():
    exps[:], final[:] = copy.deepcopy(saved[0]), copy.deepcopy(saved[1])
    E._cache.pop("named", None)
    K._FLOW.clear()


ok("unchanged: experiments, flow, steps have no problems", not problems("experiments", "flow", "steps"))
e0 = exps[0]
e0["after"][0] = dict(e0["after"][0], device="tpu", out=[])
e0["after"][-1] = dict(e0["after"][-1], cmd="echo {nosuch}")
e0["each"] = dict(frag="0")
msgs = problems("experiments", "steps")
ok("step has the wrong type (device), out is empty, each is not a list", f"step {e0['after'][0]['name']}: device must be gpu or cpu" in msgs
   and "out and done each need at least one entry" in msgs and f"experiment {e0['id']}: each['frag'] must be a non-empty list" in msgs)
restore()
exps[0]["nice"] = "high"
ok("an experiment field of the wrong type (nice) is reported", f"experiment {exps[0]['id']}: nice must be an integer, got 'high'" in problems("experiments"))
restore()
e0 = exps[0]
e0["after"][-1] = dict(e0["after"][-1], cmd="echo {nosuch}")
ok("unknown name in a step command: reported when compiling the order (flow), not again under steps",
   "cmd: unknown {nosuch}" in problems("flow") and "{nosuch}" not in problems("steps"))
restore()

ev = next(st for st in exps[0]["after"] if st["name"] == "eval")
for st in exps[0]["after"]:
    if st["name"] == "lprob":
        st["out"] = [ev["out"][0] + "/sub"]               # output inside another step's output
        st["inputs"] = st["inputs"] + [st["out"][0] + "/x"]  # input inside its own output
msgs = problems("flow")
ok("order: overlapping outputs, an input inside its own output", "is inside output" in msgs and "of lprob/t0_f0" in msgs and "falls in its own output" in msgs)
restore()

oof = next(st for e in exps for st in e["group_after"] if st["name"] == "oof")
pai = next(st for e in exps for st in e["group_after"] if st["name"] == "paired")
oof["inputs"] = oof["inputs"] + [pai["out"][0]]  # oof <- paired <- oof
ok("order has a cycle", "cycle in the order" in problems("flow"))
restore()

for e in exps:
    for st in e["after"]:
        if st["name"] == "eval":
            st["env"] = ["base", "nosuch_env"]
ok("no executor with such a worker has all the envs a step needs", "nosuch_env" in problems("steps"))
restore()

for e in exps:
    for st in e["after"]:
        if st["name"] == "eval":
            st.update(place=["site-res"], env=["x3"])
msgs = problems("steps")
ok("a worker on the requested site and the right env only elsewhere do not qualify",
   "site-res" in msgs and "x3" in msgs and "no executor satisfies" in msgs, msgs)
restore()
expanded = [i for i in K.flow().instances.values() if i.step and i.rule == "eval"]
late = next(i for i in expanded[1:] if i.exp == expanded[0].exp)
late.step = dict(late.step, env=["missing_late_env"])
ok("a later instance of the same step with a different constraint is also checked",
   late.id in "\n".join(m for _, m in K.run(only=["steps"]).problems))
restore()

for e in exps:
    for st in e["after"]:
        if st["name"] == "eval":
            st["place"] = ["nosuch", "site-slurm2"]
msgs = problems("flow")
ok("step place: a name that is not an executor, executors none of which has a worker of the step's device",
   "step eval: place has ['nosuch'], not executors" in msgs and "step eval: none of its place ['site-slurm2'] has a cpu worker" in msgs)
restore()
evals = [st for e in exps for st in e["after"] if st["name"] == "eval"]
evals[-1]["label"], evals[-1]["quiet"], evals[-1]["place"] = "other words", True, ["site-res"]
msgs = problems("experiments")
ok("steps with one name that differ in place, label or quiet: reported (they share them)",
   len(evals) > 1 and "steps named eval differ in place, label, quiet" in msgs and "label 'evaluation' and 'other words'" in msgs)
restore()
ok("after restoring there are no problems", not problems("experiments", "flow", "steps"))

# tables with errors next to the test table (fixture.BAD_TABLES; last: experiments' cache is replaced): each entry left out is
# reported once under experiments, the later groups check what loaded
fixture.read_tables(fixture.exp_tables(fixture.BAD_TABLES))
K._FLOW.clear()
rep = K.run(only=["experiments", "flow", "tasks"])
by = {}
for g, m in rep.problems:
    by.setdefault(g, []).append(m)
ok(f"bad tables: experiments lists each entry left out, flow only the instances' errors, tasks still checked ({by})",
   len(by.get("experiments", [])) == 5 and any("SyntaxError" in m for m in by["experiments"])
   and sorted(m.split(":")[0] for m in by.get("flow", [])) == ["xa1/xa_f0", "xc1/xc_f0"] and "tasks" not in by)
fixture.read_tables(None)

# preflight: what taskq add refuses before an executor would find out
PF = fixture.tmpdir()
for f in ("scripts/run.py", "notshipped.py"):
    os.makedirs(os.path.dirname(os.path.join(PF, f)) or PF, exist_ok=True)
    open(os.path.join(PF, f), "w").close()
saved = (B.rules, B.project_entries, B._wanted, B.left_out, B.REPO)
B.rules = lambda ref: (["scripts"], [])
B.project_entries = lambda ref, tops=None: [("scripts/run.py", "100644", "blob", 10)]
B._wanted = lambda path, size, skip: True
B.left_out = lambda ref: {"data/big.npy": "over bundle_max_mb"}
B.REPO = PF
got = C.preflight([dict(key="k1", cmd="python3 scripts/run.py --cfg {cfg} --x=data/big.npy notshipped.py /abs/y {data}/z ${HOME}/w")])
ok(f"preflight: an unfilled {{name}}, a file the bundle leaves out (with why) and one it does not have; {{data}}, absolute paths, $vars pass ({got})",
   len(got) == 3 and "{cfg} in its cmd is not filled in" in got[0] and "data/big.npy in its cmd is left out of the bundle (over bundle_max_mb)" in got[1]
   and "notshipped.py in its cmd is not in the bundle" in got[2])
ok("preflight: a spec using only shipped files passes", C.preflight([dict(key="k2", cmd="python3 scripts/run.py", inputs_cmd="ls {data}")]) == [])
repo_alias = C.preflight([dict(key="typed", cmd="python3 {repo}/notshipped.py --cfg={repo}/data/big.npy",
                              inputs_cmd="python3 {repo}/notshipped.py {data}/big.npy")])
ok("known repository-root file aliases are checked in commands and inputs commands without checking data-root paths",
   len(repo_alias) == 3 and any("notshipped.py in its inputs_cmd" in msg for msg in repo_alias) and
   any("data/big.npy in its cmd" in msg for msg in repo_alias), repo_alias)
B.rules = lambda ref: (_ for _ in ()).throw(RuntimeError("no git"))
ok("preflight: its own error refuses nothing", C.preflight([dict(key="k3", cmd="python3 notshipped.py {nope}")]) == [])
shallow = [dict(key="short", out="one"), dict(key="secondary", out="two/main", fetch=dict(also=["one"])),
           dict(key="ok", out="two/main")]
got = C.preflight_by_key(shallow)
ok("preflight: shallow main and extra remote output rejected even if no Git bundle",
   set(got) == {"short", "secondary"} and all("at least two levels" in msg[0] for msg in got.values()), got)
B.rules, B.project_entries, B._wanted, B.left_out, B.REPO = saved

fixture.finish()

#!/usr/bin/env python3
"""Check the standalone fixture and broken machine, environment and plugin configurations.

    python3 queue/test_check.py
"""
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
account = os.path.expanduser("~/.taskq/plugins/demo/readers")
os.makedirs(account)
with open(os.path.join(account, "extra.py"), "w") as f:
    f.write("PROGRESS = {}")
with patch.dict(os.environ, TASKQ_PLUGINS=os.path.dirname(account)):
    reader = f"{B.BC}/plugins/0/readers/extra.py"
    ok("bundle: check account progress readers at their packaged location",
       C.missing_plugins({}) == [reader] and C.missing_plugins(B.config_files()) == [])

with open(os.path.join(fixture.tmpdir(), ".taskq.toml"), "w") as f:
    f.write('bundle = ["src"]\nbundle_skip = "*.py"\n')
rc, _, err = run("--only", "project", env={"TASKQ_PROJECT": os.path.dirname(f.name)})
ok("project code packaging settings are rejected", rc == 1 and all("unknown field " + k in err for k in ("bundle ", "bundle_skip")), err)

FAST = ("machines", "project", "plugins")
rc, out, err = run("--quick")
ok("fixed config: exit 0, every --quick group checked, no ERROR", rc == 0 and "ERROR [" not in err and all(g in out for g in FAST))
ok("--quick: does not run inputs, raw, bundle", not any(g in out for g in ("inputs ", "raw ", "bundle ")))
rc, out, err = run("--only", "project")
ok("--only: checks just that group", rc == 0 and out.splitlines()[0].startswith("project") and "machines" not in out)
legacy = os.path.expanduser("~/.taskq/envs")
os.makedirs(legacy)
with open(os.path.join(legacy, "old.yml"), "w") as f:
    f.write('python: "3.12"')
account_config = os.path.expanduser("~/.taskq/config")
shutil.copytree(os.environ["TASKQ_CONFIG"], account_config, ignore=shutil.ignore_patterns("__pycache__"))
rc, _, err = run("--only", "machines", env=dict(TASKQ_STANDALONE="1", TASKQ_CONFIG=""))
ok("default account: an old description outside the active directory is only a note",
   rc == 0 and legacy in err and "outside the active directory" in err, err)
rc, _, err = run("--only", "machines")
ok("an explicit configuration ignores independent account environments", rc == 0 and legacy not in err, err)

machines = C.cfg.mtab()
with patch.dict(machines.MACHINES, invalid_env=dict(envs={"broken": ("venv", None)})):
    try:
        machines.ready_envs("invalid_env")
    except ValueError as exc:
        ok("a malformed venv cannot be treated as ready during scheduling", "env broken must be" in str(exc))
    else:
        ok("a malformed venv cannot be treated as ready during scheduling", False)
workflow = os.path.expanduser("~/.taskq/runtime/settings.json")
os.makedirs(os.path.dirname(workflow))
with open(workflow, "w") as f:
    f.write('{"task_vars":{"nosuch":{"X":"1"}}}')
rc, out, err = run("--only", "project", env={"TASKQ_STANDALONE": "1"})
ok("standalone: validate workflow settings and point at the account file",
   rc == 1 and "settings.json" in err and "allowed settings are" in err, err)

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


pdir = fixture.tmpdir()
shutil.copy(os.path.join(fixture.FIX, ".taskq.toml"), pdir)
edit(".taskq.toml", '["15 9-21/3 * * *", "report_demo"]', '["15 9-21/3 * * *", "report_demo", "nosuch"], ["0 * * * *", "x", "site-slurm"]', d=pdir)
edit(".taskq.toml", 'name = "Demo"\n', 'name = "Demo"\norigin = "git@example.org:demo/demo.git"\n\n[auto]\nledger = true\nadvance = "yes"\n', d=pdir)
edit(".taskq.toml", "name = ", 'state = "  "\ntask_vars = {}\ntask_unset = {}\nname = ', d=pdir)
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
   and "MACHINES['site-res']: env old must be" in err)
ok("cron setting: an entry on a machine not in the table, or on one without a repo",
   ".taskq.toml cron entry ['15 9-21/3 * * *', 'report_demo', 'nosuch'] runs on 'nosuch', not a machine" in err
   and ".taskq.toml cron entry ['0 * * * *', 'x', 'site-slurm'] runs on site-slurm, which has no repo" in err)
ok("unknown pip placeholder in an env description, check.py does not compile", "unknown package placeholder(s): bogus" in err and "env description alt2: SyntaxError" in err)
ok("ready: below 0 on an executor, set on a machine that is no executor", "MACHINES['site-slurm2']: ready must be 0 or more, got -1" in err
   and "MACHINES['hub']: ready is for executors" in err)
ok("Slurm jobs: the wrong qos shape; a kind other than gpu (Slurm runs only GPU worker jobs)", "MACHINES['site-slurm2']: jobs gpu: gpu qos must be" in err
   and "MACHINES['site-slurm']: jobs must be {gpu: dict(" in err)
ok(".taskq.toml: a field not in the schema (origin comes from git now), [auto] parts that do not exist or are not true / false",
   ".taskq.toml: unknown field origin (taskq machines fields shows what may be written)" in err
   and ".taskq.toml [auto] ledger is not an automatic part" in err and ".taskq.toml [auto] advance must be true or false, got 'yes'" in err)
ok("removed task settings and a blank state are reported together",
   "unknown field task_vars" in err and "unknown field task_unset" in err and "state must be a non-empty path" in err, err)
ok("problems on stderr, each group's result on stdout", "problems" in out and "ERROR [" not in out)

# only one error: with no store the rest is still checked and the check itself does not fail
one = os.path.join(fixture.tmpdir(), "config")
shutil.copytree(os.environ["TASKQ_CONFIG"], one, ignore=shutil.ignore_patterns("__pycache__"))
edit("machines.py", 'roles=("hub", "store")', 'roles=("hub",)', d=one)
rc, out, err = run("--only", "machines", env={"TASKQ_CONFIG": one})
ok("no store: reported, the check itself does not fail", rc == 1 and "role store must match exactly one machine" in err and "the check of this group failed" not in err)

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


rc, err = machines_err(('envs={"base": venv("w0"),', 'envs={"bad": ("venv", None), "old": ("spec", "gpu", "extra"), "bad/label": "spec", "base": venv("w0"),'),
                       ('label="Slurm2"', 'label="SLURM"'), (TRANSFER, 'transfer=("https://example.org", "x:not-a-port")'))
ok("bad environment entries, an ambiguous label and a malformed transfer listener are all reported",
   rc == 1 and "env bad must be" in err and "env old must be" in err and "invalid environment name" in err
   and "duplicate display label" in err and "transfer must listen" in err and "Traceback" not in err, err)
rc, err = machines_err(('dict(gpu="1"),', 'None,'), ('envs=SLURM_ENVS', 'envs=["bad"]'),
                       ('scheduler="resident", root=WS1_ROOT,', 'scheduler="resident",'))
ok("an invalid environment table and worker list cannot suppress other diagnostics",
   rc == 1 and "envs must be" in err and "workers must be" in err and "needs root" in err and "Traceback" not in err, err)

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
fixture.finish()

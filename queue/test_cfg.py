#!/usr/bin/env python3
"""Tests for cfg.py: TASKQ_CONFIG / TASKQ_PLUGINS / TASKQ_STATE / TASKQ_ROOT unset, empty, missing, relative; state(), data_dir(),
project settings (setting, auto), env(); cfg.py get / state / cron; plugin merging (extend) duplicates. Temp files only, no machine connection.
    python3 queue/test_cfg.py
"""
import os
import subprocess
import sys
import textwrap

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import cfg as _cfg  # noqa: E402  the scheduler code root, the user's repo root
import schema  # noqa: E402
QR = _cfg.rel("queue")  # queue/ under the repo root (scripts/taskq/queue when embedded, queue in a standalone checkout)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402
import cfg  # noqa: E402

T = fixture.tmpdir()
HOME = os.path.expanduser("~")


ok = fixture.ok


def setenv(**kw):
    for k, v in kw.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(textwrap.dedent(text))
    return path


# config dir
setenv(TASKQ_CONFIG=None)
SITE = os.path.join(HOME, ".taskq", "config")  # the site settings dir
ok("TASKQ_CONFIG unset, no project naming one -> the site settings dir ~/.taskq/config", cfg.config_dir() == SITE)
setenv(TASKQ_CONFIG="")
ok("TASKQ_CONFIG empty -> the site settings dir", cfg.config_dir() == SITE)
setenv(TASKQ_CONFIG="~/cfgx")
ok("TASKQ_CONFIG expands ~", cfg.config_dir() == os.path.join(HOME, "cfgx"))
setenv(TASKQ_CONFIG="rel/cfg")
ok("TASKQ_CONFIG keeps a relative path as-is (relative to the current dir)", cfg.config_dir() == "rel/cfg")
setenv(TASKQ_CONFIG=os.path.join(T, "nonexistent"))
ok("TASKQ_CONFIG missing: still returned, no error", cfg.config_dir() == os.path.join(T, "nonexistent"))

# plugin dirs
setenv(TASKQ_PLUGINS=None)
ok("TASKQ_PLUGINS unset and no .taskq.toml -> no plugins", cfg.plugin_dirs() == [])
setenv(TASKQ_PLUGINS="")
ok("TASKQ_PLUGINS empty -> no plugins", cfg.plugin_dirs() == [] and cfg.plugins("recipes") == [])
setenv(TASKQ_PLUGINS="~/p1::/abs/p2:rel/p3")
ok("TASKQ_PLUGINS splits on :, expands ~, skips empty entries, keeps relative paths as-is",
   cfg.plugin_dirs() == [os.path.join(HOME, "p1"), "/abs/p2", "rel/p3"])


def plugin_error():
    try:
        cfg.plugins("recipes")
    except ValueError as e:
        return str(e)
    return None


setenv(TASKQ_PLUGINS=os.path.join(T, "nonexistent"))
ok("TASKQ_PLUGINS missing dir: error", "does not exist" in (plugin_error() or ""))
setenv(TASKQ_PLUGINS="rel/p3")
ok("TASKQ_PLUGINS relative path: error", "absolute path" in (plugin_error() or ""))
os.makedirs(os.path.join(T, "noplug"))
setenv(TASKQ_PLUGINS=os.path.join(T, "noplug"))
ok("TASKQ_PLUGINS empty dir: no plugins, no error", cfg.plugins("recipes") == [])

# where the scheduler code sits in the user's repo: embedded (<repo>/scripts/taskq) and standalone (the core is the repo)
lay = {}
for name, sub in (("embed", "scripts/taskq/queue"), ("alone", "queue")):
    d = os.path.join(T, "layout", name, sub)
    os.makedirs(d)
    for n in ("cfg.py", "project.py", "proto.py"):
        with open(os.path.join(HERE, n)) as src, open(os.path.join(d, n), "w") as dst:
            dst.write(src.read())
    lay[name] = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import cfg; "
                                "print(cfg.CORE_REL, cfg.rel('queue', 'taskq.py'), cfg.rel('queue'))", d],
                               capture_output=True, text=True, env={k: v for k, v in os.environ.items() if k != "TASKQ_REPO"}).stdout.split()
ok("cfg.rel: scripts/taskq/... when embedded, no prefix standalone (no ./)",
   lay["embed"] == ["scripts/taskq", "scripts/taskq/queue/taskq.py", "scripts/taskq/queue"]
   and lay["alone"] == [".", "queue/taskq.py", "queue"])

# state dir
os.makedirs(os.path.join(T, "c_none"))
setenv(TASKQ_CONFIG=os.path.join(T, "c_none"), TASKQ_STATE=None)  # no .taskq.toml: the default state dir
ok("TASKQ_STATE unset: taskq -> ~/.taskq/hub/state/taskq", cfg.state("taskq") == os.path.join(HOME, ".taskq/hub/state/taskq"))
ok("TASKQ_STATE unset: a path under taskq", cfg.state("taskq", "claims", "k") == os.path.join(HOME, ".taskq/hub/state/taskq/claims/k"))
ok("TASKQ_STATE unset: other names under ~/.taskq/hub/state/", cfg.state("tasks.json") == os.path.join(HOME, ".taskq/hub/state/tasks.json"))
ok("TASKQ_STATE unset: taskqx is not under taskq", cfg.state("taskqx") == os.path.join(HOME, ".taskq/hub/state/taskqx"))
ok("expand=False keeps ~ (for building remote commands)", cfg.state("taskq", expand=False) == "~/.taskq/hub/state/taskq")
setenv(TASKQ_STATE="")
ok("TASKQ_STATE empty -> same as unset", cfg.state("taskq") == os.path.join(HOME, ".taskq/hub/state/taskq"))
setenv(TASKQ_STATE=os.path.join(T, "st") + "/")
ok("TASKQ_STATE set: everything under it (trailing / dropped)",
   cfg.state("taskq") == os.path.join(T, "st/taskq") and cfg.state("tasks.json") == os.path.join(T, "st/tasks.json"))
ok("TASKQ_STATE set: no name -> itself, trailing /", cfg.state() == os.path.join(T, "st") + "/")
setenv(TASKQ_STATE="~/stx")
ok("TASKQ_STATE ~: expanded with expand, kept without",
   cfg.state("taskq") == os.path.join(HOME, "stx/taskq") and cfg.state("taskq", expand=False) == "~/stx/taskq")
setenv(TASKQ_STATE=None, TASKQ_ROOT="~/rt/")
ok("TASKQ_ROOT set (processes on an executor): taskq -> the root's queue",
   cfg.state("taskq", "claims") == os.path.join(HOME, "rt/queue/claims"))
ok("TASKQ_ROOT set: other names under the root's state/, taskqx is not under taskq",
   cfg.state("tasks.json") == os.path.join(HOME, "rt/state/tasks.json") and cfg.state("taskqx") == os.path.join(HOME, "rt/state/taskqx"))
ok("account state stays outside executor roots", cfg.local_state("serve") == os.path.join(HOME, ".taskq/state/serve"))
setenv(TASKQ_STATE=os.path.join(T, "st"))
ok("TASKQ_STATE beats TASKQ_ROOT and applies to account state too",
   cfg.state("taskq") == cfg.local_state("taskq") == os.path.join(T, "st/taskq"))
setenv(TASKQ_STATE=None)

# data_dir()
setenv(TASKQ_DATA="~/dd")
ok("data_dir: TASKQ_DATA first, ~ expanded", cfg.data_dir() == os.path.join(HOME, "dd"))
setenv(TASKQ_DATA=None)
ok("data_dir: TASKQ_ROOT set -> data under the root", cfg.data_dir() == os.path.join(HOME, "rt/data"))
setenv(TASKQ_ROOT=None)

# env()
setenv(TASKQ_DATA="/new")
ok("env: set -> its value", cfg.env("TASKQ_DATA") == "/new")
setenv(TASKQ_DATA="")
ok("env: empty -> the default", cfg.env("TASKQ_DATA", "d") == "d")
setenv(TASKQ_DATA=None)
ok("env: unset -> the default", cfg.env("TASKQ_DATA", "d") == "d" and cfg.env("TASKQ_DATA") is None)


# project settings (.taskq.toml in TASKQ_PROJECT, else the repo root): each case in its own process
def project(name, text):
    d = os.path.join(T, name)
    write(os.path.join(d, ".taskq.toml"), text)
    return d


def setting_in(proj, code, **env):
    e = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
    e.update({"TASKQ_REPO": fixture.REPO, "TASKQ_CONFIG": fixture.CONFIG, **env})
    if proj:
        e["TASKQ_PROJECT"] = proj
    r = subprocess.run([sys.executable, "-c", f"import sys; sys.path.insert(0, {HERE!r}); import cfg; print(repr({code}))"],
                       cwd=T, env=e, capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else "ERR " + r.stderr


ok("setting: name from the test project", setting_in(fixture.FIX, "cfg.setting('name')") == "'Demo'")
ok("setting: key not in schema -> error (lists the keys)",
   "ERR" in (o := setting_in(fixture.FIX, "cfg.setting('no_such_key')")) and "no_such_key" in o and "state" in o)
c1 = project("c_noname", 'config = "."\n')
ok("setting: .taskq.toml without it -> schema default", setting_in(c1, "cfg.setting('name')") == repr(schema.PROJECT_FIELDS["name"][1]))
ok("setting: no .taskq.toml at the repo root and no TASKQ_PROJECT -> schema default",
   setting_in(None, "cfg.setting('name')", TASKQ_REPO=T) == repr(schema.PROJECT_FIELDS["name"][1]))
os.makedirs(os.path.join(T, "c_empty"))
ok("setting: TASKQ_PROJECT naming a dir without .taskq.toml -> error, no default",
   "has no .taskq.toml" in setting_in(os.path.join(T, "c_empty"), "cfg.setting('name')"))
c2 = project("c_bad", 'name = "x\n')
ok("setting: a .taskq.toml that cannot be parsed -> error", "ERR" in setting_in(c2, "cfg.setting('name')"))
short = project("short", 'bundle = "bin"\nbundle_skip = "*.bak"\n[task_unset]\nhub = "NAME"\n')
ok("one string per list field is normalized once",
   setting_in(short, "(cfg.setting('bundle'), cfg.setting('bundle_skip'), cfg.setting('task_unset'))", TASKQ_REPO=short)
   == repr((["bin"], ["*.bak"], {"hub": ["NAME"]})))
cp = project(os.path.join("rr", "proj"), 'experiments = "exps/*.py"\nbundle = ["bin", "/abs/x"]\n')
ok("setting: paths are relative to the project dir, given relative to the repo root; absolute ones stay",
   setting_in(cp, "(cfg.setting('experiments'), cfg.setting('bundle'))", TASKQ_REPO=os.path.join(T, "rr"))
   == repr(("proj/exps/*.py", ["proj/bin", "/abs/x"])))
ca = project("c_auto", "[auto]\nrevive = false\n")
ok("auto: each part on unless set false", setting_in(ca, "[cfg.auto(k) for k in ('advance', 'revive')]") == "[True, False]"
   and setting_in(c1, "[cfg.auto(k) for k in ('advance', 'revive')]") == "[True, True]")
ok("settings: TASKQ_PROJECT changed after import -> that project's settings (read per project dir)",
   setting_in(fixture.FIX, "(cfg.setting('name'), __import__('os').environ.update(TASKQ_PROJECT=%r), cfg.setting('name'))[::2]" % c1)
   == repr(("Demo", schema.PROJECT_FIELDS["name"][1])))


def cfg_get(proj, *args, **env):
    e = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
    e.update({"TASKQ_PROJECT": proj, "TASKQ_REPO": fixture.REPO, "TASKQ_CONFIG": fixture.CONFIG, **env})
    return subprocess.run([sys.executable, os.path.join(HERE, "cfg.py"), *args], cwd=T, env=e, capture_output=True, text=True)


# this machine's own state dir (GPU usage records) for processes started without TASKQ_ROOT (the clock, by hand)
MENV = {k: v for k, v in os.environ.items() if k not in ("TASKQ_STATE", "TASKQ_ROOT", "TASKQ_MACHINE", "GPU_LOG_DIR")}


def cfg_at(core, *args, **env):
    return subprocess.run([sys.executable, os.path.join(core, "queue", "cfg.py"), *args], capture_output=True, text=True,
                          env=dict(MENV, TASKQ_CONFIG=fixture.CONFIG, **env)).stdout.strip()


import proto  # noqa: E402
CORE = os.path.dirname(HERE)
BR = os.path.join(T, "broot")
BCORE = os.path.join(BR, "code", "b1", *proto.BUNDLE_CORE.split("/"))
os.makedirs(os.path.dirname(BCORE))
os.symlink(CORE, BCORE)
os.symlink("b1", os.path.join(BR, "code", "current"))
TROOT = ("import sys; sys.path.insert(0, sys.argv[1]); import os, cfg; cfg.use_config(); "
         "print(os.path.expanduser(cfg.mtab().MACHINES[sys.argv[2]]['root']))")
WS, HUBR = (subprocess.run([sys.executable, "-c", TROOT, HERE, n], capture_output=True, text=True,
                           env=dict(MENV, TASKQ_CONFIG=fixture.CONFIG)).stdout.strip() for n in ("site-res", "hub"))
ok("machine_state: no root env, machine named (TASKQ_MACHINE) -> its table root's state/",
   cfg_at(CORE, "gpu-log-dir", TASKQ_MACHINE="site-res") == f"{WS}/state/gpu_usage")
ok("machine_state: a bundle in a dir without a root's machine file -> not taken for a root (the table root by hostname: the fixture hub matches whichever machine runs the tests)",
   cfg_at(os.path.join(BR, "code", "current", proto.BUNDLE_CORE), "gpu-log-dir") == f"{HUBR}/state/gpu_usage")
with open(os.path.join(BR, proto.ROOT["machine"]), "w") as f:
    f.write("site-res\n")
ok("machine_state: run from a root's bundle (through code/current or code/<bundle>), hostname matching no machine -> that root's state/",
   all(cfg_at(c, "gpu-log-dir") == f"{BR}/state/gpu_usage"
       for c in (BCORE, os.path.join(BR, "code", "current", proto.BUNDLE_CORE))))
ok("machine_state: TASKQ_ROOT still wins", cfg_at(BCORE, "gpu-log-dir", TASKQ_ROOT=WS) == f"{WS}/state/gpu_usage")
r = cfg_get(fixture.FIX, "get", "name")
ok("cfg.py get: a string as-is", r.returncode == 0 and r.stdout == "Demo\n")
r = cfg_get(fixture.FIX, "get", "plugins")
ok("cfg.py get: a list of paths, relative to the repo", r.returncode == 0 and r.stdout == f"{QR}/testdata/plugins\n")
r = cfg_get(fixture.FIX, "get", "no_such_key")
ok("cfg.py get: key not in schema -> error, non-zero exit", r.returncode != 0 and "no_such_key" in r.stderr)
r = cfg_get(c1, "get", "name")
ok("cfg.py get: not set -> schema default", r.returncode == 0 and r.stdout == schema.PROJECT_FIELDS["name"][1] + "\n")
r = cfg_get(fixture.FIX, "get")
r2 = cfg_get(fixture.FIX, "set", "name")
ok("cfg.py: bad args -> usage, non-zero exit", r.returncode != 0 and r2.returncode != 0 and "cfg.py get" in r.stderr)

cs = project("c_state", 'state = "~/st_o"\n')
ok("an explicit project state dir also applies to local services",
   setting_in(cs, "cfg.local_state('serve', expand=False)", TASKQ_ROOT="~/worker") == repr("~/st_o/serve"))
r = cfg_get(cs, "state", "taskq")
ok("cfg.py state: the state setting replaces the default", r.returncode == 0 and r.stdout == os.path.join(HOME, "st_o/taskq") + "\n")
r = cfg_get(cs, "state")
ok("cfg.py state: no name -> the dir itself, trailing /", r.returncode == 0 and r.stdout == os.path.join(HOME, "st_o") + "/\n")
r = cfg_get(cs, "state", "taskq", TASKQ_STATE=os.path.join(T, "st2"))
ok("cfg.py state: TASKQ_STATE beats the state setting", r.stdout == os.path.join(T, "st2/taskq") + "\n")
r = cfg_get(c1, "state", "taskq")
ok("cfg.py state: no state setting -> the core default", r.stdout == os.path.join(HOME, ".taskq/hub/state/taskq") + "\n")

# An existing account keeps one coherent hub state directory (locks, database and jobs).
old_home = fixture.tmpdir()
old_state = os.path.join(old_home, ".local/state/taskq")
new_state = os.path.join(old_home, ".taskq/hub/state")
write(os.path.join(old_state, "jobs", "1.json"), "{}")
os.makedirs(new_state)
ok("an empty new directory does not split old jobs from the database even before a db exists",
   setting_in(c1, "(cfg.state('jobs'), __import__('db').path(), cfg.local_state('serve'))", HOME=old_home)
   == repr(tuple(os.path.join(old_state, part) for part in ("jobs", proto.DB, "serve"))))
write(os.path.join(old_state, proto.DB), "")
write(os.path.join(new_state, "unrelated"), "")
ok("an existing database takes priority over incidental files",
   setting_in(c1, "cfg.state('jobs', expand=False)", HOME=old_home) == repr("~/.local/state/taskq/jobs"))
write(os.path.join(new_state, proto.DB), "")
ok("when both databases exist choose the new one, never mix in old jobs",
   setting_in(c1, "(cfg.state('jobs'), __import__('db').path())", HOME=old_home)
   == repr((os.path.join(new_state, "jobs"), os.path.join(new_state, proto.DB))))
ok("explicit database and state overrides still win",
   setting_in(cs, "(cfg.state('jobs'), __import__('db').path())", HOME=old_home, TASKQ_STATE="~/s", TASKQ_DB="/chosen.db")
   == repr((os.path.join(old_home, "s/jobs"), "/chosen.db")))
ccr = project("c_cron", 'cron = [["5 * * * *", "a"], ["@daily", "b"]]\nbundle = ["x", "y"]\n')
r, r2 = cfg_get(ccr, "get", "cron"), cfg_get(ccr, "get", "bundle", TASKQ_REPO=ccr)
ok("cfg.py get: a list of lists one per line, a flat list still joins with spaces", r.stdout == "5 * * * * a\n@daily b\n" and r2.stdout == "x y\n")
cc = project("c_cron2", 'cron = [["5 * * * *", "a"], ["30 8-20/2 * * *", "b", "site-res"], ["@daily", "c", "hub"]]\n')
r, r2, r3 = cfg_get(cc, "cron"), cfg_get(cc, "cron", "site-res"), cfg_get(cc, "cron", "site-slurm")
ok("cfg.py cron: entries without a machine and those naming the hub run on the hub; one naming a machine runs only there; "
   "time<TAB>subcommand", r.stdout == "5 * * * *\ta\n@daily\tc\n" and r2.stdout == "30 8-20/2 * * *\tb\n" and r3.stdout == "")

# plugin merging
NAME = "extmod"


def plugdir(tag, text):
    d = os.path.join(T, "plug_" + tag)
    write(os.path.join(d, NAME + ".py"), text)
    return d


def core_fn():
    return "core"


def merged(*dirs):
    setenv(TASKQ_PLUGINS=os.pathsep.join(dirs))
    ns = dict(TABLE={"core": 1}, LIST=["a"], core_fn=core_fn, CONST=1)
    try:
        cfg.extend(ns, NAME, ("TABLE", "LIST"))
        return ns
    except ValueError as e:
        return e


pa = plugdir("a", """
    import json
    from os.path import join
    TABLE = {"pa": 2}
    LIST = ["a", "b"]
    CONST = 2
    def helper():
        return "a"
    def _private():
        return "a"
    class Thing:
        pass
""")
pb = plugdir("b", """
    import json
    from os.path import join
    TABLE = {"pb": 3}
    LIST = ["b", "c"]
    def _private():
        return "b"
    def other():
        return "b"
""")
ns = merged(pa, pb)
ok("extend: merging two plugin dirs does not error", isinstance(ns, dict))
if isinstance(ns, dict):
    ok("extend: plugin dicts first, core last, all present", list(ns["TABLE"]) == ["pa", "pb", "core"])
    ok("extend: lists append without duplicates", ns["LIST"] == ["a", "b", "c"])
    ok("extend: only agreed tables merge; other plugin names (functions, classes, imported modules, constants) do not",
       not {"helper", "other", "Thing", "_private", "json", "join"} & set(ns))
    ok("extend: existing core constants and functions are not changed by plugins", ns["CONST"] == 1 and ns["core_fn"] is core_fn)

pc = plugdir("c", """
    TABLE = {"pa": 9}
""")
e = merged(pa, pc)
ok("extend: the same key in two plugins' tables -> error", isinstance(e, ValueError) and "pa" in str(e))
pd = plugdir("d", """
    TABLE = {"core": 9}
""")
e = merged(pd)
ok("extend: the same key in a plugin and the core table -> error", isinstance(e, ValueError) and "core" in str(e))
pe = plugdir("e", """
    def helper():
        return "e"
""")
e = merged(pe)
ok("extend: a plugin exporting none of the agreed tables -> error (usually a wrong dir or table name)", isinstance(e, ValueError) and "exports none" in str(e))
pf = plugdir("f", """
    TABLE = [1]
""")
e = merged(pf)
ok("extend: a table of the wrong type -> error", isinstance(e, ValueError) and "TABLE" in str(e) and "dict" in str(e))


def merged_fn(*dirs):
    setenv(TASKQ_PLUGINS=os.pathsep.join(dirs))
    ns = dict(TABLE={}, FN=None)
    try:
        cfg.extend(ns, NAME, ("TABLE", "FN"))
        return ns
    except ValueError as e:
        return e


pg = plugdir("g", """
    def FN():
        return "g"
""")
ph = plugdir("h", """
    TABLE = {"h": 1}
""")
ns = merged_fn(ph)
ok("extend: a name that is None in the core (a function) with no plugin -> stays None", isinstance(ns, dict) and ns["FN"] is None and ns["TABLE"] == {"h": 1})
ns = merged_fn(pg, ph)
ok("extend: a name that is None in the core -> uses the plugin's function", isinstance(ns, dict) and ns["FN"]() == "g")
e = merged_fn(pg, plugdir("i", """
    def FN():
        return "i"
"""))
ok("extend: two plugins both supply the same function -> error", isinstance(e, ValueError) and "FN" in str(e))
e = merged_fn(plugdir("j", """
    FN = {"x": 1}
"""))
ok("extend: a function given as something else -> error", isinstance(e, ValueError) and "FN" in str(e) and "function" in str(e))
# names exported by each plugin kind: cfg.KINDS matches the core modules and test plugins
ok("KINDS: recipes exports RECIPES, VERIFY, PICK; labels exports PLAN_TITLES",
   cfg.KINDS == {"recipes": ("RECIPES", "VERIFY", "PICK"), "labels": ("PLAN_TITLES",)})
setenv(TASKQ_PLUGINS=fixture.PLUGINS)
r = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import recipes; "
                    "print(sorted(recipes.RECIPES), sorted(recipes.VERIFY), sorted(recipes.PICK), "
                    "hasattr(recipes, 'check_toy'), hasattr(recipes, 'listed_inputs'))", HERE],
                   capture_output=True, text=True, env=dict(os.environ))
ok("test plugins: recipes and their verify and pick functions merge; plugin functions do not enter the core module",
   r.stdout.split() == ["['command',", "'toy',", "'ws']", "['toy',", "'toy_infer']", "['toy']", "False", "False"])

# project lookup (project.py): --project (passed to child processes via TASKQ_PROJECT) > find .taskq.toml upwards from the current dir; cfg's repo root: TASKQ_REPO > embedded > found project > CORE
import project  # noqa: E402
PJ = os.path.join(T, "proj")
write(os.path.join(PJ, ".taskq.toml"), """
    # test project
    config = "conf"
    plugins = ["p1", "p/two"]  # two
""")
os.makedirs(os.path.join(PJ, "a", "b"))
setenv(TASKQ_PROJECT=None, TASKQ_REPO=None, TASKQ_CONFIG=None, TASKQ_PLUGINS=None)
ok("project.find: finds .taskq.toml upwards from a subdir", project.find(start=os.path.join(PJ, "a", "b")) == PJ)
ok("project.find: nothing above -> None", project.find(start=os.path.join(T, "layout")) is None)
ok("project.find: an explicit dir wins (need not hold .taskq.toml)", project.find(os.path.join(T, "other"), start=PJ) == os.path.join(T, "other"))
setenv(TASKQ_PROJECT="~/pj")
ok("project.find: TASKQ_PROJECT beats searching upwards, ~ expanded", project.find(start=PJ) == os.path.join(HOME, "pj"))
ok("project.find: an explicit dir beats TASKQ_PROJECT", project.find(PJ) == PJ)
setenv(TASKQ_PROJECT=None)
ok("project.load: reads config, plugins", project.load(PJ) == {"config": "conf", "plugins": ["p1", "p/two"]})
ok("project.load: no .taskq.toml -> {}", project.load(T) == {})
ok("project.parse (without tomllib): strings, lists, empty lists, comments, blank lines",
   project.parse('# c\n\nconfig = "envs"  # comment\nplugins = ["a", "b/c"]\nx = []\ny = ["#not a comment"]\n')
   == {"config": "envs", "plugins": ["a", "b/c"], "x": [], "y": ["#not a comment"]})
ok("project.parse: true / false, integers, nested arrays over several lines, [table] headers",
   project.parse('a = true\nb = -3\nc = [["x", "y"],\n  ["z"]]\n[auto]\nrevive = false\n')
   == {"a": True, "b": -3, "c": [["x", "y"], ["z"]], "auto": {"revive": False}})
ok("project.parse: [table.sub] headers make nested tables, beside a key in the parent table",
   project.parse('[tv.site-res]\nA = "1"\n[ tv . b ]\nB = "2"\n[tu]\nm = ["X"]\n')
   == {"tv": {"site-res": {"A": "1"}, "b": {"B": "2"}}, "tu": {"m": ["X"]}})
for bad in ("x = {a = 1}\n", "[auto]\n[auto]\n", "x = 1\nx = 2\n", 'x = "a" y\n', "[a.b]\n[a.b]\n", "x = 1\n[x.y]\n",
            "[a]\nb = 1\n[a.b]\n", "[a.b]\n[a]\nb = 1\n"):
    try:
        project.parse(bad)
        ok(f"project.parse: {bad!r} is an error", False)
    except ValueError as e:
        ok(f"project.parse: {bad!r} is an error (names the line)", "line " in str(e))
_d = {"n": "a\"b", "l": [["x", "y"]], "i": 2, "auto": {"revive": False}, "tv": {"m-1": {"A": "1"}, "m2": {}}, "tu": {"m": ["X"]}}
ok("project.dump: loads back to the same (nested tables as [a.b])", project.parse(project.dump(_d)) == _d == project.loads(project.dump(_d))
   and "[tv.m-1]" in project.dump(_d) and "[tv]" not in project.dump(_d))
ok("project.env_of: TASKQ_REPO, TASKQ_PROJECT, TASKQ_CONFIG, TASKQ_PLUGINS (: separated)",
   project.env_of(PJ) == {"TASKQ_REPO": PJ, "TASKQ_PROJECT": PJ, "TASKQ_CONFIG": os.path.join(PJ, "conf"),
                          "TASKQ_PLUGINS": os.path.join(PJ, "p1") + ":" + os.path.join(PJ, "p/two")})
write(os.path.join(T, "proj_s", ".taskq.toml"), 'plugins = "one"\n')
ok("project.env_of: plugins may be one string; no config means no TASKQ_CONFIG",
   project.env_of(os.path.join(T, "proj_s")) == {"TASKQ_REPO": os.path.join(T, "proj_s"), "TASKQ_PROJECT": os.path.join(T, "proj_s"),
                                                 "TASKQ_PLUGINS": os.path.join(T, "proj_s", "one")})
setenv(TASKQ_CONFIG="/keep")
new = project.export(PJ)
ok("project.export: already set vars are unchanged, the rest are set", os.environ["TASKQ_CONFIG"] == "/keep" and os.environ["TASKQ_REPO"] == PJ
   and "TASKQ_CONFIG" not in new and "TASKQ_PLUGINS" in new)
_ps = os.path.join(T, "proj_s")
setenv(TASKQ_CONFIG="/other/conf", TASKQ_PLUGINS="/other/plugins")
project.export(_ps, force=True)
ok("project.export force (an explicit --project): set over, and another project's TASKQ_CONFIG it does not state is removed",
   "TASKQ_CONFIG" not in os.environ and os.environ["TASKQ_PLUGINS"] == os.path.join(_ps, "one") and os.environ["TASKQ_REPO"] == _ps)
setenv(TASKQ_CONFIG=None, TASKQ_REPO=None, TASKQ_PROJECT=None, TASKQ_PLUGINS=None)


def proj_sh(cwd, *args, **env):
    e = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
    e.update(env)
    return subprocess.run([sys.executable, os.path.join(HERE, "project.py"), "sh", *args], cwd=cwd, env=e, capture_output=True, text=True)


r = proj_sh(os.path.join(PJ, "a"))
ok("project.py sh: finds the project upwards, prints exports", r.returncode == 0 and f"export TASKQ_REPO={PJ}\n" in r.stdout
   and f"export TASKQ_CONFIG={PJ}/conf\n" in r.stdout and r.stdout.count("export ") == 4)
r = proj_sh(os.path.join(PJ, "a"), TASKQ_CONFIG="/x")
ok("project.py sh: does not print ones already set", r.returncode == 0 and "TASKQ_CONFIG" not in r.stdout and "TASKQ_REPO" in r.stdout)
r = proj_sh(T)
ok("project.py sh: not found -> prints nothing, exit 1", r.returncode == 1 and r.stdout == "" and ".taskq.toml" in r.stderr)
r = proj_sh(T, "--project", PJ)
ok("project.py sh --project", r.returncode == 0 and f"export TASKQ_REPO={PJ}\n" in r.stdout)
r = proj_sh(T, "--project", os.path.join(T, "proj_s"), TASKQ_CONFIG="/other/conf", TASKQ_REPO="/other")
ok("project.py sh --project: prints every one it states, unsets another project's leftovers",
   r.returncode == 0 and "unset TASKQ_CONFIG\n" in r.stdout and f"export TASKQ_REPO={T}/proj_s\n" in r.stdout)
r = proj_sh(T, "--project", T)
ok("project.py sh --project <a dir without .taskq.toml>: exit 1, prints nothing", r.returncode == 1 and r.stdout == "" and ".taskq.toml" in r.stderr)
r = subprocess.run([sys.executable, os.path.join(HERE, "project.py")], capture_output=True, text=True)
ok("project.py: bad args -> usage, exit 2", r.returncode == 2 and "project.py sh" in r.stderr)


def cfg_in(cwd, code, layout="alone", **env):
    """Import cfg in a copied core (alone: standalone checkout; embed: <repo>/scripts/taskq) and run code."""
    d = os.path.join(T, "disc_" + layout, "scripts/taskq/queue" if layout == "embed" else "queue")
    if not os.path.isdir(d):
        os.makedirs(d)
        for n in ("cfg.py", "project.py", "proto.py"):
            with open(os.path.join(HERE, n)) as src, open(os.path.join(d, n), "w") as dst:
                dst.write(src.read())
    e = {k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}
    e.update(env)
    r = subprocess.run([sys.executable, "-c", f"import sys; sys.path.insert(0, {d!r}); import cfg; print(repr({code}))"],
                       cwd=cwd, env=e, capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else "ERR " + r.stderr


ALONE = os.path.join(T, "disc_alone")
ok("cfg: standalone checkout, .taskq.toml above the current dir -> that project's config and plugins",
   cfg_in(os.path.join(PJ, "a"), "(cfg.REPO, cfg.config_dir(), cfg.plugin_dirs())")
   == repr((PJ, os.path.join(PJ, "conf"), [os.path.join(PJ, "p1"), os.path.join(PJ, "p/two")])))
ok("cfg: TASKQ_PROJECT is honoured too", cfg_in(T, "cfg.REPO", TASKQ_PROJECT=PJ) == repr(PJ))
ok("cfg: TASKQ_REPO beats searching upwards", cfg_in(os.path.join(PJ, "a"), "cfg.REPO", TASKQ_REPO=T) == repr(T))
ok("cfg: TASKQ_CONFIG and TASKQ_PLUGINS beat .taskq.toml",
   cfg_in(PJ, "(cfg.config_dir(), cfg.plugin_dirs())", TASKQ_CONFIG="/c", TASKQ_PLUGINS="/p") == repr(("/c", ["/p"])))
ok("cfg: no project found -> the core itself; config is the site settings dir and there are no plugins",
   cfg_in(T, "(cfg.REPO, cfg.config_dir(), cfg.plugin_dirs())")
   == repr((ALONE, SITE, [])))
write(os.path.join(T, "proj_e", ".taskq.toml"), "")
ok("cfg: .taskq.toml without config, plugins -> the site settings dir, no plugins",
   cfg_in(os.path.join(T, "proj_e"), "(cfg.config_dir(), cfg.plugin_dirs())") == repr((SITE, [])))
write(os.path.join(T, "proj_h", ".taskq.toml"), 'config = "~/site2"\nplugins = ["~/p", "./dir"]\n')
sys.path.insert(0, HERE)
import project  # noqa: E402
ok("cfg: a project's config may start with ~ (expanded); project.py exports the same dir",
   cfg_in(os.path.join(T, "proj_h"), "cfg.config_dir()") == repr(os.path.join(HOME, "site2"))
   == repr(project.env_of(os.path.join(T, "proj_h"))["TASKQ_CONFIG"]) and "TASKQ_CONFIG" not in project.env_of(os.path.join(T, "proj_e")))
proj_h = os.path.join(T, "proj_h")
ok("cfg: plugins resolve ~ and relative paths identically in Python and the shell",
   cfg_in(proj_h, "cfg.plugin_dirs()") == repr([os.path.join(HOME, "p"), os.path.join(proj_h, "dir")])
   == repr(project.env_of(proj_h)["TASKQ_PLUGINS"].split(os.pathsep)))
EMB = os.path.join(T, "disc_embed")
write(os.path.join(EMB, ".taskq.toml"), 'config = "cfgdir"\n')
ok("cfg: embedded in <repo>/scripts/taskq means that repo (no searching upwards); the repo root .taskq.toml is still read",
   cfg_in(os.path.join(PJ, "a"), "(cfg.REPO, cfg.config_dir())", layout="embed") == repr((EMB, os.path.join(EMB, "cfgdir"))))
os.remove(os.path.join(EMB, ".taskq.toml"))
ok("cfg: embedded, no .taskq.toml at the repo root -> the site settings dir",
   cfg_in(os.path.join(PJ, "a"), "(cfg.REPO, cfg.config_dir())", layout="embed") == repr((EMB, SITE)))

account = os.path.join(T, "account")
base = os.path.join(account, ".taskq")
plugins = os.path.join(base, "plugins")
workflows = os.path.join(base, "workflows")
workflow = write(os.path.join(workflows, "workflow.json"), "{}")
for rel in ("recipes.py", "a/recipes.py", "b/readers/r.py", "ignored/deeper/recipes.py", ".old/recipes.py"):
    write(os.path.join(plugins, rel), "RECIPES = {}")
ok("cfg: account plugins may be flat or one directory deep, in deterministic order",
   cfg_in(T, "(cfg.plugin_dirs(), len(cfg.plugins('recipes')))", HOME=account)
   == repr(([plugins, plugins + "/a", plugins + "/b"], 2)))
ok("cfg: named plugins or an explicit empty plugin list replace global plugins",
   cfg_in(PJ, "cfg.plugin_dirs()", HOME=account) == repr([os.path.join(PJ, "p1"), os.path.join(PJ, "p/two")])
   and cfg_in(T, "cfg.plugin_dirs()", HOME=account, TASKQ_PLUGINS="") == "[]")
ok("cfg: --no-project ignores a parent project and inherited repo, picks the account runtime",
   cfg_in(PJ, "(cfg.standalone(), cfg.REPO, cfg.project_dir(), cfg.workflow_file())", HOME=account,
          TASKQ_PROJECT=PJ, TASKQ_REPO=PJ, TASKQ_STANDALONE="1") == repr((True, workflows, workflows, workflow)))
ok("cfg: normal project selection isolates the workflow", cfg_in(PJ, "cfg.workflow_file()", HOME=account) == "None")
old = os.path.join(base, "config", "specs")
write(os.path.join(old, "base.yml"), "")
ok("cfg: legacy specs stay active until the new directory contains files",
   cfg_in(T, "cfg.specs_dir()", HOME=account) == repr(old))
write(os.path.join(base, "envs", "base.yml"), "")
ok("cfg: account env specs win over legacy files, explicit configs keep their own specs",
   cfg_in(T, "cfg.specs_dir()", HOME=account) == repr(os.path.join(base, "envs"))
   and cfg_in(PJ, "cfg.specs_dir()", HOME=account) == repr(os.path.join(PJ, "conf", "specs"))
   and cfg_in(T, "cfg.specs_dir()", HOME=account, TASKQ_CONFIG="/fixture") == repr("/fixture/specs"))

setenv(TASKQ_PLUGINS=None, TASKQ_CONFIG=None)
fixture.finish()

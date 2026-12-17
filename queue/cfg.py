"""Where config, plugins and state live: the project file .taskq.toml (settings, schema.PROJECT_FIELDS), TASKQ_CONFIG (the dir
holding machines.py), TASKQ_PLUGINS (dirs holding recipes and progress readers, several separated by :), TASKQ_STATE (this
machine's state dir), TASKQ_ROOT (processes on an executor: that machine's root). See "Switches and config" in queue/README.md.

    cfg.setting(key), cfg.auto(name) one project setting; machine table via cfg.mtab() (sites/mtab.py)
    cfg.py get <key>                 one project setting (for bash; a list joins with spaces, a list of lists one per line; empty when absent)
    cfg.py state [name...]           this machine's state dir (or a path in it, ~ expanded)
    cfg.py data                      this process's data dir (data_dir; empty when absent)
    cfg.py cron [machine]            the cron setting's entries that run on that machine (default the hub): "time<TAB>subcommand" per line
    cfg.py gpu-log-dir               this machine's GPU usage records dir (gpu_log_dir)
    cfg.py repo                      the project's root (REPO)
    cfg.py project                   active project root (empty in standalone mode)

Plugins: each TASKQ_PLUGINS dir is searched by filename and only the names below (KINDS) are taken for each kind; other names
(helpers, imports) do not enter the core; a plugin exporting none is an error. A plugin imports only taskq_api (taskq_api.py) from
the core, never other core modules.
  recipes.py         RECIPES  {recipe name: recipe} (fields at the top of recipes.py)
                     VERIFY   {name: function(spec, src, root)} checks fetched results (a recipe's or step's verify; optional)
                     PICK     {name: function(spec, root) -> [files]} which files of the input dirs to send (a recipe's pick; optional)
  labels.py          PLAN_TITLES  function() -> {analysis number: title} (a hub job label <number> or <number>_... becomes "analysis <number> <title>")
  readers/*.py       PROGRESS, INFO (read by spec.py; stdlib only, carried to executors in the bundle)
Merging duplicate keys is an error; a function (a name that is None in the core) may come from one plugin only.
"""
import importlib.util
import json
from functools import lru_cache
import os
import sys

QUEUE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(QUEUE)
if QUEUE not in sys.path:
    sys.path.insert(0, QUEUE)
import proto as P  # noqa: E402

_BUNDLED = (CORE.endswith(os.sep + P.BUNDLE_CORE) and os.path.isfile(os.path.join(CORE, "VERSION"))
            and os.path.isfile(os.path.join(CORE, "..", "..", ".taskq.toml")))


def _no_project():
    return not _BUNDLED and os.environ.get("TASKQ_STANDALONE") == "1"


@lru_cache(maxsize=1)
def _project():
    """project.py in the same dir (loaded by file, not via sys.path, so its name cannot collide with a user module)."""
    s = importlib.util.spec_from_file_location("taskq_project", os.path.join(QUEUE, "project.py"))
    m = importlib.util.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def _user_repo():
    """A bundle always uses its own root. Without a project, run account workflows from their own directory."""
    if not _no_project():
        v = os.environ.get("TASKQ_REPO")
        if v and not _BUNDLED:
            return os.path.abspath(os.path.expanduser(v))
        if CORE.endswith(os.sep + P.BUNDLE_CORE):
            return CORE[:-len(P.BUNDLE_CORE) - 1]
        project = _project().find()
        if project:
            return project
    return P.path("workflows") if os.path.isfile(P.path("workflows", P.WORKFLOW_FILE)) else CORE


REPO = _user_repo()
CORE_REL = os.path.relpath(CORE, REPO)  # where the scheduler code sits in the user's repo (for commands run at the repo root)


def rel(*parts):
    """Path of a scheduler file relative to the user's repo root: scripts/taskq/... when embedded, ... when a standalone checkout
    (with .. when the core is outside the repo). Only for commands run at this machine's repo root; use bundle_rel for executors
    and bundles, and local for commands run as jobs on the hub."""
    return os.path.normpath(os.path.join(CORE_REL, *parts))


def bundle_rel(*parts):
    """Path of a scheduler file inside a bundle (relative to the bundle root, i.e. code/current there): always proto.BUNDLE_CORE (scripts/taskq)/..."""
    return "/".join((P.BUNDLE_CORE,) + parts)


def local(*parts):
    """Absolute path of a scheduler file on this machine (for commands generated and run on the hub)."""
    return os.path.join(CORE, *parts)


# State dir: TASKQ_STATE > TASKQ_ROOT (processes on an executor: under the root, the task queue in queue/ and the rest in state/,
# proto.STATE_IN_ROOT) > the state setting


_PROJECT = {}
_SETTINGS = {}


def project_dir():
    """The dir holding .taskq.toml: TASKQ_PROJECT, else REPO."""
    v = None if _BUNDLED or _no_project() else os.environ.get("TASKQ_PROJECT")
    return os.path.abspath(os.path.expanduser(v)) if v else REPO


def project_conf():
    """The project file (project_dir()/.taskq.toml, project.py) as written -> dict; no such file -> None (TASKQ_PROJECT names a
    dir without one -> error: never fall back to the default state dir silently)."""
    if _no_project():
        return None
    d = project_dir()
    if d not in _PROJECT:
        pj = _project()
        if os.path.isfile(os.path.join(d, pj.NAME)):
            _PROJECT[d] = pj.load(d)
        elif os.environ.get("TASKQ_PROJECT"):
            raise ValueError(f"TASKQ_PROJECT {d} has no {pj.NAME}")
        else:
            _PROJECT[d] = None
    return _PROJECT[d]


def standalone():
    return project_conf() is None


def workflow_file():
    """Only a standalone account or its packaged copy can supply the default workflow."""
    p = os.path.join(REPO, P.WORKFLOW_FILE)
    return p if (_BUNDLED or standalone()) and os.path.isfile(p) else None


WORKFLOW_SETTINGS = ("bundle", "bundle_skip", "task_vars", "task_unset")


@lru_cache(maxsize=1)
def workflow():
    """Data only. The workflow cannot redirect the queue, site configuration or plugin loader."""
    path = workflow_file()
    if not path:
        return {}
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict) or data.get("version") != 1 or not isinstance(data.get("tables"), list):
        raise ValueError(f"{path}: expected version 1 and a list of tables")
    conf = data.get("settings", {})
    if not isinstance(conf, dict) or set(conf).difference(WORKFLOW_SETTINGS):
        raise ValueError(f"{path}: allowed settings are {', '.join(WORKFLOW_SETTINGS)}")
    for key in ("bundle", "bundle_skip"):
        value = conf.get(key, [])
        if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
            raise ValueError(f"{path}: {key} must be a list of paths")
    return data


def _repo_rel(p):
    return p if os.path.isabs(p) else os.path.normpath(os.path.relpath(os.path.join(project_dir(), p), REPO))


def settings():
    """The project settings (schema.PROJECT_FIELDS, defaults filled in, auto over all on); path fields relative to REPO."""
    d = project_dir()
    if d not in _SETTINGS:
        from schema import PROJECT_FIELDS, PROJECT_PATHS, defaults
        conf = project_conf()
        if conf is None:
            conf = workflow().get("settings", {})
        out = defaults(PROJECT_FIELDS, {k: v for k, v in conf.items() if k in PROJECT_FIELDS})
        if "state" not in conf:
            out["state"] = P.hub_state_dir(expand=False) + "/"
        out["auto"] = {**PROJECT_FIELDS["auto"][1], **(conf.get("auto") or {})}
        for k in PROJECT_PATHS:
            v = out[k]
            if isinstance(v, str):
                out[k] = _repo_rel(v)
            elif v:
                out[k] = [_repo_rel(x) for x in v]
        _SETTINGS[d] = out
    return _SETTINGS[d]


def setting(key):
    """One project setting (unknown key -> KeyError)."""
    s = settings()
    if key not in s:
        raise KeyError(f".taskq.toml has no field {key} (have: {', '.join(s)})")
    return s[key]


def auto(name):
    """Is the automatic part name on (the auto setting)."""
    return bool(settings()["auto"].get(name))


def config_dir():
    """Config dir: TASKQ_CONFIG > .taskq.toml's config > the site settings dir (proto.CONFIG_DIR)."""
    v = None if _BUNDLED else os.environ.get("TASKQ_CONFIG")
    if v:
        return os.path.expanduser(v)
    c = (project_conf() or {}).get("config")
    return _project().resolve(project_dir(), c) if c else P.path("config")


def specs_dir():
    """Specs and locks form one directory. Bundles and explicit configs always use their own copy."""
    if _BUNDLED or os.environ.get("TASKQ_CONFIG") or (project_conf() or {}).get("config"):
        return os.path.join(config_dir(), "specs")
    return P.path("envs")


def mtab():
    """The machine table (core sites/mtab.py, data from machines.py in the config dir)."""
    d = os.path.join(CORE, "sites")
    if d not in sys.path:
        sys.path.insert(0, d)
    import mtab as m
    return m


def executors():
    """The executor types (core sites/executors.py)."""
    d = os.path.join(CORE, "sites")
    if d not in sys.path:
        sys.path.insert(0, d)
    import executors as x
    return x


def use_config():
    d = config_dir()
    if d in sys.path:
        sys.path.remove(d)
    sys.path.insert(0, d)
    return d


def _state_from_project(path):
    """Anchor a project declaration, but never silently split an existing legacy Hub database."""
    if not path or path.startswith("~") or os.path.isabs(path):
        return path
    fixed = os.path.abspath(os.path.join(project_dir(), path))
    old = os.path.abspath(path)
    if (not os.environ.get("TASKQ_DB") and os.path.realpath(old) != os.path.realpath(fixed)
            and os.path.lexists(os.path.join(old, P.DB))):
        raise SystemExit(f"project state {path!r} resolves to {fixed}, but a legacy database exists in {old}. "
                         "Use an absolute TASKQ_STATE for that database or migrate it before switching.")
    return fixed


def state_home():
    """The configured hub state dir (without expanding ~, ending in /)."""
    base = setting("state")
    if (project_conf() or {}).get("state"):
        base = _state_from_project(base)
    return base.rstrip("/") + "/"


def local_state(*parts, expand=True):
    """Account state shared by local processes, independent of the executor root and the hub database."""
    base = os.environ.get("TASKQ_STATE") or _state_from_project((project_conf() or {}).get("state")) or P.path("state", expand=False)
    p = base.rstrip("/") + "/" + "/".join(parts)
    return os.path.expanduser(p) if expand else p


def state(*parts, expand=True):
    """A path in the state dir (see the state dir note above)."""
    rel = "/".join(parts)
    base, root = os.environ.get("TASKQ_STATE"), os.environ.get("TASKQ_ROOT")
    if root and not base:
        r = root.rstrip("/")
        p = next((f"{r}/{v}{rel[len(k):]}" for k, v in P.STATE_IN_ROOT.items() if rel == k or rel.startswith(k + "/")),
                 f"{r}/{P.ROOT['state']}/{rel}")
    else:
        p = (base or state_home()).rstrip("/") + "/" + rel
    return os.path.expanduser(p) if expand else p


def db_path():
    return os.environ.get("TASKQ_DB") or state(P.DB)


def refuse_in_task(cmd, path):
    """True (after saying why on stderr) when taskq <cmd>, which edits the hub's queue or database, runs inside a task's command
    (TASKQ_TASK, set by run_task.sh) and would write path under the executor root TASKQ_ROOT points at instead of on the hub."""
    task, root = os.environ.get("TASKQ_TASK"), os.environ.get("TASKQ_ROOT")
    if not (task and root):
        return False
    r = os.path.realpath(os.path.expanduser(root))
    if os.path.commonpath([r, os.path.realpath(path)]) != r:
        return False
    try:
        hub = f" ({mtab().hub()})"
    except Exception:  # noqa: BLE001  no hub in this machine table: the advice still holds
        hub = ""
    print(f"taskq {cmd} edits the hub, but this runs inside the command of task {task}, where TASKQ_ROOT points at this executor's own"
          f" copy ({path}); not changed. Run it on the hub{hub} without TASKQ_ROOT and TASKQ_STATE"
          f" (env -u TASKQ_ROOT -u TASKQ_STATE taskq {cmd} ...), for example over ssh", file=sys.stderr)
    return True


def on_executor():
    """This process runs on an executor (TASKQ_ROOT set): its data dir holds workspace copies at their out, not the store's workspace dirs."""
    return bool(os.environ.get("TASKQ_ROOT"))


def data_dir():
    """This process's data dir (expands ~): TASKQ_DATA (set by run_task.sh for a task's command) > data under TASKQ_ROOT (processes
    on an executor) > the store's data dir when this machine is the store; none -> ""."""
    v = os.environ.get("TASKQ_DATA")
    if v:
        return os.path.expanduser(v)
    root = os.environ.get("TASKQ_ROOT")
    if root:
        return os.path.expanduser(f"{root.rstrip('/')}/{P.ROOT['data']}")
    M = mtab()
    me = M.whoami()
    return M.expand(M.machine(me)["data"]) if me and M.machine(me).get("data") else ""


def hub_run_path():
    """hub-run.json in the state dir: taskq hub run's heartbeat and loop state (monitor/hubrun.py writes it)."""
    return state(P.HUB_RUN + ".json")


def hub_run_state():
    """hub-run.json as read; missing or unreadable -> {}."""
    try:
        with open(hub_run_path()) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def hub_run():
    """The pid of the hub run (taskq hub run) up on this machine: its heartbeat file names a live process running it; else None."""
    try:
        pid = int(hub_run_state()["pid"])
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return pid if b"\0hub\0run" in f.read() else None
    except Exception:  # noqa: BLE001  no config, no file, no such process: none up
        return None


def bundle_root():
    """The root this core runs from a bundle of (<root>/code/<bundle>/BUNDLE_CORE, with the root's machine file, as relay
    deploy leaves it) -> its path; not run from a root's bundle -> None."""
    if not CORE.endswith("/" + P.BUNDLE_CORE):
        return None
    code = os.path.dirname(CORE[:-len(P.BUNDLE_CORE) - 1])
    r = os.path.dirname(code)
    ok = os.path.basename(code) == P.ROOT["code"] and os.path.isfile(os.path.join(r, P.ROOT["machine"]))
    return r if ok else None


def machine_state(*parts):
    """A path in this machine's own state dir, for files of the machine rather than of a process (GPU usage records):
    TASKQ_STATE / TASKQ_ROOT when set (as state()), else the state/ of the root whose bundle this core runs from (the clock
    starts these without TASKQ_ROOT; the hostname need not match the table), else of the root the machine table gives this
    machine, else the state dir."""
    if not os.environ.get("TASKQ_STATE") and not os.environ.get("TASKQ_ROOT"):
        r = bundle_root()
        try:
            if not r:
                M = mtab()
                me = M.whoami()
                r = M.machine(me).get("root") if me else None
        except Exception:  # noqa: BLE001  (no machine table here: the state dir)
            r = None
        if r:
            return os.path.expanduser("/".join([r.rstrip("/"), P.ROOT["state"], *parts]))
        return local_state(*parts)
    return state(*parts)


def cron(machine=None):
    """The cron setting's entries that run on machine (default: the hub) → [(time, subcommand)]. An entry names its machine third,
    or runs on the hub."""
    hub = mtab().hub()
    return [(e[0], e[1]) for e in setting("cron") if (e[2] if len(e) > 2 else hub) == (machine or hub)]


def gpu_log_dir():
    """This machine's GPU usage records (monitor/gpu_log.sh writes them): GPU_LOG_DIR > GPU_LOG_SUB in
    this machine's own state dir (machine_state)."""
    return os.path.expanduser(os.environ.get("GPU_LOG_DIR") or "") or machine_state(P.GPU_LOG_SUB)


def env(name, default=None):
    v = os.environ.get(name)
    return v if v else default


def plugin_dirs():
    """Explicit lists (even empty) replace account plugins. Discover only the root and its immediate children."""
    v = None if _BUNDLED else os.environ.get("TASKQ_PLUGINS")
    if v is not None:
        return [os.path.expanduser(d) for d in v.split(os.pathsep) if d]
    conf = project_conf() or {}
    if _BUNDLED or "plugins" in conf:
        return _project().plugin_paths(project_dir(), conf.get("plugins"))
    root = P.path("plugins")
    if not os.path.isdir(root):
        return []
    dirs = [root] + [os.path.join(root, d) for d in sorted(os.listdir(root)) if not d.startswith((".", "_")) and d != "readers"]
    return [d for d in dirs if os.path.isdir(os.path.join(d, "readers"))
            or any(os.path.isfile(os.path.join(d, name + ".py")) for name in KINDS)]


KINDS = {
    "recipes": ("RECIPES", "VERIFY", "PICK"),
    "labels": ("PLAN_TITLES",),
}


def readers(plugin):
    """The same progress reader files are loaded on the hub and sent to executors."""
    d = os.path.join(plugin, "readers")
    for name in sorted(os.listdir(d) if os.path.isdir(d) else ()):
        path = os.path.join(d, name)
        if name.endswith(".py") and not name.startswith((".", "test_")) and os.path.isfile(path):
            yield name, path


def plugins(name):
    """<name>.py in each plugin dir -> [module]. Plugin dirs must be absolute; a stated one (TASKQ_PLUGINS, .taskq.toml) that is
    missing -> error."""
    mods = []
    named = os.environ.get("TASKQ_PLUGINS") is not None or project_conf() is not None
    for i, d in enumerate(plugin_dirs()):
        if not os.path.isabs(d):
            raise ValueError(f"a plugin dir must be an absolute path: {d}")
        if named and not os.path.isdir(d):
            raise ValueError(f"plugin dir {d} does not exist (TASKQ_PLUGINS or .taskq.toml plugins)")
        p = os.path.join(d, name + ".py")
        if not os.path.isfile(p):
            continue
        mn = f"taskq_plugin{i}_{name}"
        s = importlib.util.spec_from_file_location(mn, p)
        m = importlib.util.module_from_spec(s)
        sys.modules[mn] = m
        s.loader.exec_module(m)
        mods.append(m)
    return mods


def extend(ns, name, tables=None):
    """Merge the tables a plugin exports into the same-named tables in ns (tables defaults to KINDS[name]): plugin dicts go first
    and duplicate keys are an error; lists are appended without duplicates. A name that is None in ns is a function: a plugin's
    value must be callable and only one plugin may supply it. Only these tables merge; other plugin names do not enter ns. A
    plugin exporting none of the tables, or a table of the wrong type, is an error."""
    tables = tuple(tables or KINDS[name])
    add = {t: ({} if isinstance(ns[t], dict) else [] if isinstance(ns[t], list) else None) for t in tables}
    for m in plugins(name):
        got = [t for t in tables if t in vars(m)]
        if not got:
            raise ValueError(f"plugin {m.__file__} exports none of {', '.join(tables)}")
        for k in got:
            v = vars(m)[k]
            if ns[k] is None:
                if not callable(v):
                    raise ValueError(f"{k} in plugin {m.__file__} must be a function")
                if add[k] is not None:
                    raise ValueError(f"{k} in plugin {m.__file__} is a duplicate (another plugin already supplies it)")
                add[k] = v
                continue
            if not isinstance(v, type(add[k])):
                raise ValueError(f"{k} in plugin {m.__file__} must be a {'dict' if isinstance(add[k], dict) else 'list'}")
            if isinstance(add[k], dict):
                dup = sorted(set(add[k]) & set(v) | set(ns[k]) & set(v))
                if dup:
                    raise ValueError(f"duplicate {', '.join(map(str, dup))} in {k} of plugin {m.__file__}")
                add[k].update(v)
            else:
                add[k] += [x for x in v if x not in add[k] and x not in ns[k]]
    for t, v in add.items():
        if ns[t] is None:
            ns[t] = v
        else:
            ns[t] = {**v, **ns[t]} if isinstance(v, dict) else ns[t] + v


if __name__ == "__main__":
    a = sys.argv[1:]
    if a[:1] == ["state"]:
        print(state(*a[1:]))
    elif a == ["data"]:
        print(data_dir())
    elif a[:1] == ["cron"] and len(a) <= 2:
        for t, sub in cron(*a[1:]):
            print(f"{t}\t{sub}")
    elif a == ["gpu-log-dir"]:
        print(gpu_log_dir())
    elif a == ["repo"]:
        print(REPO)
    elif a == ["project"]:
        print("" if standalone() else project_dir())
    elif a[:1] == ["get"] and len(a) == 2:
        try:
            v = setting(a[1])
        except KeyError as e:
            sys.exit(f"cfg.py get: {e.args[0]}")
        if isinstance(v, (tuple, list)):
            seq = (tuple, list)
            print(("\n" if any(isinstance(x, seq) for x in v) else " ").join(" ".join(map(str, x)) if isinstance(x, seq) else str(x) for x in v))
        else:
            print("" if v is None else v)
    else:
        sys.exit(__doc__.split("\n\n")[1])

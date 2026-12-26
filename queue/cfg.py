"""Where config, plugins and state live: the project file .taskq.toml (settings, schema.PROJECT_FIELDS), TASKQ_CONFIG (the dir
holding machines.py), TASKQ_PLUGINS (dirs holding labels and progress readers, several separated by :), TASKQ_STATE (this
machine's state dir), TASKQ_ROOT (processes on an executor: that machine's root). See "Switches and config" in queue/README.md.

    cfg.setting(key), cfg.auto(name) one project setting; machine table via cfg.mtab() (sites/mtab.py)
    cfg.py get <key>                 one project setting (for bash; a list joins with spaces, a list of lists one per line; empty when absent)
    cfg.py state [name...]           this machine's state dir (or a path in it, ~ expanded)
    cfg.py data                      this process's data dir (data_dir; empty when absent)
    cfg.py cron [machine]            the cron setting's entries that run on that machine (default the hub): "time<TAB>subcommand" per line
    cfg.py gpu-log-dir               this machine's GPU usage records dir (gpu_log_dir)
    cfg.py repo                      the project's root (REPO)
    cfg.py project                   active project root (empty in standalone mode)

A labels.py plugin may provide PLAN_TITLES() -> {analysis id: title}. Only one provider is allowed.
readers/*.py supply PROGRESS and INFO to spec.py and are carried to executors.
Plugins import only taskq_api from the core.
"""
import fcntl
import importlib.util
import json
from functools import lru_cache
import os
import sys
import time

QUEUE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(QUEUE)
if QUEUE not in sys.path:
    sys.path.insert(0, QUEUE)
import proto as P  # noqa: E402


@lru_cache(maxsize=1)
def _project():
    """project.py in the same dir (loaded by file, not via sys.path, so its name cannot collide with a user module)."""
    s = importlib.util.spec_from_file_location("taskq_project", os.path.join(QUEUE, "project.py"))
    m = importlib.util.module_from_spec(s)
    s.loader.exec_module(m)
    return m


_BUNDLED = _project().BUNDLED


def _user_repo():
    """Bind the working tree once, using the same discovery as the shell and CLI."""
    pj = _project()
    if pj.BUNDLED:
        return pj.EMBEDDED
    if not pj.account_mode():
        if repo := os.environ.get("TASKQ_REPO"):
            return os.path.abspath(os.path.expanduser(repo))
        return pj.EMBEDDED or pj.find() or CORE
    return pj.RUNTIME or CORE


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


def project_dir():
    """The directory of .taskq.toml. Bundles always use their packaged project."""
    if not _BUNDLED and os.environ.get("TASKQ_STANDALONE") != "1" and (v := os.environ.get("TASKQ_PROJECT")):
        return os.path.abspath(os.path.expanduser(v))
    return REPO


_SETTINGS = {}  # directory -> (raw project for check, validated runtime settings). None denotes account mode.


def _source():
    pj = _project()
    d = None if pj.account_mode() else project_dir()
    if d not in _SETTINGS:
        raw = pj.load(d) if d and os.path.isfile(os.path.join(d, pj.NAME)) else None
        _SETTINGS[d] = raw, None
    raw, normalized = _SETTINGS[d]
    if d and raw is None and (_BUNDLED or os.environ.get("TASKQ_PROJECT")):
        raise ValueError(f"TASKQ_PROJECT {d} has no {pj.NAME}")
    return d, raw, normalized


def project_conf():
    """Return the original fields so taskq check can report all errors together."""
    return _source()[1]


def standalone():
    return project_conf() is None


def settings_file():
    """Only the standalone account selects extra runtime files."""
    path = P.path("runtime", P.SETTINGS_FILE)
    return path if REPO == os.path.dirname(path) and standalone() and os.path.isfile(path) else None


ACCOUNT_SETTINGS = ("bundle", "bundle_skip")


def account_settings():
    path = settings_file()
    if not path:
        return {}
    with open(path, encoding="utf-8") as f:
        conf = json.load(f)
    if not isinstance(conf, dict) or set(conf).difference(ACCOUNT_SETTINGS):
        raise ValueError(f"{path}: allowed settings are {', '.join(ACCOUNT_SETTINGS)}")
    for key, value in conf.items():
        if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
            raise ValueError(f"{path}: {key} must be a list of paths")
    return conf


def settings():
    """Validated project settings, cached separately from account defaults even in the same directory."""
    d, raw, out = _source()
    if out is None:
        from schema import PROJECT_FIELDS, PROJECT_PATHS, defaults, project_errors
        conf = raw or {}
        if errors := project_errors(conf):
            raise ValueError(f"{d}/{_project().NAME}: " + "; ".join(errors))
        out = defaults(PROJECT_FIELDS, {k: v for k, v in conf.items() if k in PROJECT_FIELDS})
        if "state" not in conf:
            out["state"] = P.hub_state_dir(expand=False) + "/"
        out["auto"] = {**PROJECT_FIELDS["auto"][1], **out["auto"]}

        def repo_rel(path):
            p = os.path.expanduser(path)
            return p if os.path.isabs(p) else os.path.relpath(os.path.join(d, p), REPO)

        for k in PROJECT_PATHS:
            v = out[k]
            if isinstance(v, str):
                out[k] = repo_rel(v)
            elif v:
                out[k] = [repo_rel(x) for x in v]
        _SETTINGS[d] = raw, out
    return out


def setting(key):
    """One project setting (unknown key -> KeyError)."""
    s = settings()
    if key not in s:
        raise KeyError(f".taskq.toml has no field {key} (have: {', '.join(s)})")
    return s[key]


def auto(name):
    """Is the automatic part name on (the auto setting)."""
    return settings()["auto"][name]


def config_dir():
    """Config dir: TASKQ_CONFIG > .taskq.toml's config > the site settings dir (proto.CONFIG_DIR)."""
    v = None if _BUNDLED else os.environ.get("TASKQ_CONFIG")
    if v:
        return os.path.expanduser(v)
    c = (project_conf() or {}).get("config")
    return _project().resolve(project_dir(), c) if c else P.path("config")


def specs_dir():
    """Environment specifications and their locks live beside the selected machine table."""
    return os.path.join(config_dir(), "specs")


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


def _state_home(*, local=False, project_root=None):
    """Honor explicit project state for both hub and local services. Keep distinct account defaults."""
    path = setting("state")
    if local and "state" not in (project_conf() or {}):
        return P.path("state", expand=False)
    if path.startswith("~") or os.path.isabs(path):
        return path
    fixed = os.path.abspath(os.path.join(project_root or project_dir(), path))
    old = os.path.abspath(path)
    if (not os.environ.get("TASKQ_DB") and os.path.realpath(old) != os.path.realpath(fixed)
            and os.path.lexists(os.path.join(old, P.DB))):
        raise SystemExit(f"project state {path!r} resolves to {fixed}, but a legacy database exists in {old}. "
                         "Use an absolute TASKQ_STATE for that database or migrate it before switching.")
    return fixed


def local_state(*parts, expand=True):
    """Account state shared by local processes, independent of the executor root and the hub database."""
    base = os.environ.get("TASKQ_STATE") or _state_home(local=True)
    p = base.rstrip("/") + "/" + "/".join(parts)
    return os.path.expanduser(p) if expand else p


def state(*parts, expand=True, project_root=None):
    """A path in the state dir (see the state dir note above)."""
    rel = "/".join(parts)
    base, root = os.environ.get("TASKQ_STATE"), os.environ.get("TASKQ_ROOT")
    if root and not base:
        r = root.rstrip("/")
        p = next((f"{r}/{v}{rel[len(k):]}" for k, v in P.STATE_IN_ROOT.items() if rel == k or rel.startswith(k + "/")),
                 f"{r}/{P.ROOT['state']}/{rel}")
    else:
        p = (base or _state_home(project_root=project_root)).rstrip("/") + "/" + rel
    return os.path.expanduser(p) if expand else p


def db_path(*, project_root=None):
    return os.environ.get("TASKQ_DB") or state(P.DB, project_root=project_root)


def hub_storage(project_root=None):
    """Resolve candidate settings at the eventual installation, never at a staging worktree."""
    return [os.path.realpath(state(project_root=project_root)), os.path.realpath(db_path(project_root=project_root))]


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


def account_lock_path():
    """The live project and clock belong to the account, independent of TASKQ_STATE."""
    return os.path.join(os.path.expanduser(P.BASE_DIR), P.HUB_RUN + ".account.lock")


def hub_lock_path():
    return state(P.HUB_RUN + ".lock")


def hub_run_path():
    """hub-run.json in the state dir: taskq hub run's heartbeat and loop state (monitor/hubrun.py writes it)."""
    return state(P.HUB_RUN + ".json")


def hub_run_state(path=None):
    """hub-run.json as read; missing or unreadable -> {}."""
    try:
        with open(path or hub_run_path()) as f:
            value = json.load(f)
            return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def schedule_status(beat=None):
    """Business freshness is independent of process liveness."""
    b = hub_run_state() if beat is None else beat
    loop = b.get("loop")
    if not isinstance(loop, dict):
        return None
    t = loop.get("last_success")
    if type(t) not in (int, float) or not 0 < t <= time.time() + 5:
        t = None
    reason = loop.get("blocked")
    if b.get("stopped"):
        reason = "Hub stopped"
    elif not reason and (not t or time.time() - t >= P.PASS_EVERY + P.PASS_SLOW):
        reason = "scheduling overdue" if t else "awaiting first scheduling decision"
    return dict(last_success=int(t) if t else None, blocked=reason)


def process_identity(pid):
    """A process lifetime on this boot, independent of the command line or PID reuse."""
    from common import proc_stat
    row = proc_stat(pid)
    if not row or row[0] in ("Z", "X"):
        return None
    with open(P.BOOT_ID) as f:
        boot = f.read().strip()
    return f"{boot}/{row[19]}" if boot else None


def _owned(path, pid):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return os.read(fd, 64).strip() == str(pid).encode()
        return False
    finally:
        os.close(fd)


def hub_run(beat=None):
    """Return the live supervisor holding both locks. Heartbeat freshness is a separate health check."""
    try:
        b = hub_run_state() if beat is None else beat
        pid = b.get("pid")
        if type(pid) is int and pid > 0 and not b.get("stopped") and b.get("identity") and b["identity"] == process_identity(pid):
            if _owned(account_lock_path(), pid) and _owned(hub_lock_path(), pid):
                return pid
    except (OSError, ValueError, OverflowError):
        pass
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
            or os.path.isfile(os.path.join(d, "labels.py"))]


def readers(plugin):
    """The same progress reader files are loaded on the hub and sent to executors."""
    d = os.path.join(plugin, "readers")
    for name in sorted(os.listdir(d) if os.path.isdir(d) else ()):
        path = os.path.join(d, name)
        if name.endswith(".py") and not name.startswith((".", "test_")) and os.path.isfile(path):
            yield name, path


def plan_titles():
    """The optional PLAN_TITLES function. Plugin helpers never enter the caller's namespace."""
    provider = None
    for i, d in enumerate(plugin_dirs()):
        if not os.path.isabs(d):
            raise ValueError(f"a plugin dir must be an absolute path: {d}")
        if not os.path.isdir(d):
            raise ValueError(f"plugin dir {d} does not exist (TASKQ_PLUGINS or .taskq.toml plugins)")
        path = os.path.join(d, "labels.py")
        if not os.path.isfile(path):
            continue
        spec = importlib.util.spec_from_file_location(f"taskq_plugin{i}_labels", path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        if not callable(getattr(module, "PLAN_TITLES", None)):
            raise ValueError(f"PLAN_TITLES in plugin {path} must be a function")
        if provider is not None:
            raise ValueError(f"PLAN_TITLES in plugin {path} is a duplicate (another plugin already supplies it)")
        provider = module.PLAN_TITLES
    return provider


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

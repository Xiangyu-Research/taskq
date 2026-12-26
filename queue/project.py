#!/usr/bin/env python3
"""Find the user's project: the project root holds .taskq.toml, the project's settings (fields: schema.PROJECT_FIELDS, taskq
machines fields PROJECT_FIELDS; dirs relative to the project root), e.g.

    config = "config"
    plugins = ["plugins"]

    [auto]
    advance = false

A bundle uses its own project. Otherwise, explicit project and account selections precede
the account runtime and automatic discovery from the current working directory.

    python3 project.py sh [--project dir]   export statements for bash (TASKQ_REPO, TASKQ_PROJECT, TASKQ_CONFIG, TASKQ_PLUGINS; ones already set
                                            are not printed; with --project all are, and those it does not state are unset); no
                                            project found, or a dir without .taskq.toml, prints nothing and exits 1
"""
import fcntl
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from tomllib import loads

import proto

NAME = ".taskq.toml"
_CORE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EMBEDDED = _CORE.removesuffix(os.sep + proto.BUNDLE_CORE) if _CORE.endswith(os.sep + proto.BUNDLE_CORE) else None
BUNDLED = bool(EMBEDDED and os.path.isfile(os.path.join(_CORE, "VERSION")) and os.path.isfile(os.path.join(EMBEDDED, NAME)))
RUNTIME = proto.path("runtime") if os.path.isfile(proto.path("runtime", proto.SETTINGS_FILE)) else None


def account_mode():
    """An account runtime wins over implicit project discovery. Explicit roots keep their own settings."""
    return not BUNDLED and (os.environ.get("TASKQ_STANDALONE") == "1" or (
        RUNTIME is not None and not os.environ.get("TASKQ_PROJECT") and not os.environ.get("TASKQ_REPO")))


def find(explicit=None, start=None):
    """The project root (absolute path); not found -> None."""
    if BUNDLED:
        return EMBEDDED
    if not explicit and account_mode():
        return None
    if root := explicit or os.environ.get("TASKQ_PROJECT"):
        return os.path.abspath(os.path.expanduser(root))
    if repo := os.environ.get("TASKQ_REPO") or EMBEDDED:
        root = os.path.abspath(os.path.expanduser(repo))
        return root if os.path.isfile(os.path.join(root, NAME)) else None
    d = os.path.abspath(start or os.getcwd())
    while True:
        if os.path.isfile(os.path.join(d, NAME)):
            return d
        up = os.path.dirname(d)
        if up == d:
            return None
        d = up


def dump(d):
    """{key: str, bool, int, list of them, or a table {key: ...} (nested ones too)} -> TOML text (tables last, [a.b] for nested)."""
    def val(v):
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, int):
            return str(v)
        if isinstance(v, str):
            return json.dumps(v, ensure_ascii=False)
        if isinstance(v, (list, tuple)):
            return "[" + ", ".join(val(x) for x in v) + "]"
        raise TypeError(f"{NAME} cannot hold {v!r}")

    def table(t, path):
        plain = "".join(f"{k} = {val(v)}\n" for k, v in t.items() if not isinstance(v, dict))
        sub = [(k, v) for k, v in t.items() if isinstance(v, dict)]
        head = f"\n[{'.'.join(path)}]\n" if path and (plain or not sub) else ""
        return head + plain + "".join(table(v, path + (k,)) for k, v in sub)
    return table(d, ())


def load(root):
    """The project root's .taskq.toml -> dict; no such file -> {}."""
    p = os.path.join(root, NAME)
    if not os.path.isfile(p):
        return {}
    with open(p, "rb") as f:
        return loads(f.read().decode("utf-8"))


def resolve(root, path):
    return os.path.normpath(os.path.join(root, os.path.expanduser(path)))


def plugin_paths(root, paths):
    return [resolve(root, p) for p in ([paths] if isinstance(paths, str) else paths or [])]


def env_of(root):
    """The project's env vars {name: value}: always TASKQ_REPO and TASKQ_PROJECT; TASKQ_CONFIG and TASKQ_PLUGINS only when
    .taskq.toml states them (without config, cfg.py takes the site settings dir)."""
    conf = load(root)
    out = {"TASKQ_REPO": root, "TASKQ_PROJECT": root}
    if conf.get("config"):
        out["TASKQ_CONFIG"] = resolve(root, conf["config"])
    if "plugins" in conf:
        out["TASKQ_PLUGINS"] = os.pathsep.join(plugin_paths(root, conf["plugins"]))
    return out


def origin(root):
    """The git origin of the repo at root, as host/path (no scheme, user or .git; lower case); None when unknown."""
    try:
        url = subprocess.run(["git", "-C", root, "remote", "get-url", "origin"], capture_output=True, text=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.fullmatch(r"(?:[a-z+]+://)?(?:[^@/]+@)?([^:/]+)[:/](.+?)(?:\.git)?/?", url)
    return f"{m.group(1)}/{m.group(2)}".lower() if m else (url.lower() or None)


@contextmanager
def checkout_use(root, *, manual=False):
    """Fence manual self update only in the actual checkout the Hub is using."""
    fd = os.open(root, os.O_DIRECTORY | os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if manual:
                raise RuntimeError("checkout in use: taskq hub run updates it automatically; check taskq hub run --check") from None
            raise RuntimeError("Hub checkout busy with an update") from None
        yield
    finally:
        os.close(fd)


_deadline = ContextVar("update_deadline", default=None)


@contextmanager
def budget(seconds):
    token = _deadline.set(time.monotonic() + seconds)
    try:
        yield
        remaining(seconds)
    finally:
        _deadline.reset(token)


def remaining(limit):
    end = _deadline.get()
    if end is None:
        return limit
    left = end - time.monotonic()
    if left <= 0:
        raise RuntimeError("Hub update deadline exceeded")
    return min(left, limit)


def _git(root, *args, strip=True):
    try:
        r = subprocess.run(["git", "-C", root, *args], capture_output=True, text=True, timeout=remaining(60))
    except subprocess.TimeoutExpired as e:
        raise RuntimeError(f"git {args[0]} in {root} timed out") from e
    if r.returncode:
        raise RuntimeError(f"git {args[0]} in {root}: {(r.stderr or r.stdout).strip()[-200:]}")
    return r.stdout.strip() if strip else r.stdout.rstrip("\n")


def checkout_location(root):
    """Project path inside its Git checkout (not the machine-specific absolute path)."""
    return _git(root, "rev-parse", "--show-prefix", strip=False).rstrip("/") or "."


class PublicationError(RuntimeError):
    """A checkout may have moved. The Hub must check both live revisions again before running any passes."""


_TRACKING = "refs/remotes/origin/main"


def _tracking(root):
    return _git(root, "for-each-ref", "--format=%(objectname)", _TRACKING)


class Update:
    """A pinned revision. Never merge FETCH_HEAD or a mutable remote branch."""

    def __init__(self, root, target, tracking):
        self.root = self.preview = root
        self.tracking, self.publishing = tracking, False
        self.before = _git(root, "rev-parse", "HEAD")
        self.target = target
        self.changed = target != self.before

    def check(self):
        if _git(self.root, "rev-parse", "HEAD") != self.before or _tracking(self.root) != self.tracking:
            raise RuntimeError(f"{self.root} changed during update")
        if self.changed:
            if _git(self.root, "status", "--porcelain"):
                raise RuntimeError(f"{self.root} has local changes, refusing to update")
            if _git(self.root, "merge-base", self.before, self.target) != self.before:
                raise RuntimeError(f"{self.root} has local commits, refusing to update")

    def publish(self):
        self.check()
        if self.changed:
            self.publishing = True
            _git(self.root, "merge", "-q", "--ff-only", "--no-overwrite-ignore", self.target)
        if self.tracking != self.target:
            _git(self.root, "update-ref", _TRACKING, self.target, self.tracking)
        return self.before, self.target


@contextmanager
def update_lock(root, *, wait=True):
    """The same checkout lock is used by publication and by the supervisor before exec."""
    gitdir = _git(root, "rev-parse", "--absolute-git-dir")
    with open(os.path.join(gitdir, "taskq-update.lock"), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        yield


def _cleanup(root, *args):
    # Even a timed-out candidate must release its private ref and worktree.
    with budget(15):
        _git(root, *args)


@contextmanager
def prepare(root, tries=1, *, isolated=False, target=None):
    """Hub staging uses unique refs and detached previews without holding either live lock."""
    with ExitStack() as stack:
        if not isolated:
            stack.enter_context(update_lock(root))
        tmp = stack.enter_context(tempfile.TemporaryDirectory(prefix="taskq-check-"))
        tracking = _tracking(root)
        if target is None:
            ref = "refs/taskq-check/" + os.path.basename(tmp)
            stack.callback(_cleanup, root, "update-ref", "-d", ref)
            for attempt in range(1, tries + 1):
                try:
                    _git(root, "fetch", "-q", "--no-write-fetch-head", "--no-tags", "--refmap=", "origin", f"refs/heads/main:{ref}")
                    break
                except RuntimeError:
                    if attempt == tries:
                        raise
                    time.sleep(remaining(attempt * 5))
            target = _git(root, "rev-parse", ref)
        change = Update(root, target, tracking)
        change.check()
        if change.changed:
            change.preview = os.path.join(tmp, "candidate")
            _git(root, "worktree", "add", "--quiet", "--detach", change.preview, change.target)
            stack.callback(_cleanup, root, "worktree", "remove", "--force", change.preview)
        try:
            yield change
        except Exception as e:
            if change.publishing and not isinstance(e, PublicationError):
                raise PublicationError(f"could not finish publishing {root}: {e}") from e
            raise


_CHECK_HUB_IMPORTS = r"""
import importlib
import json
import os
import sys

core = sys.argv[1]
for subdir in ('queue', 'sites', 'monitor', 'sync'):
    sys.path.insert(0, os.path.join(core, subdir))
import cfg
cfg.use_config()
# Include pass actions and services that startup imports only on first use.
for directory, entries in {
    'monitor': ('hubrun.main', 'health.main', 'hubapi.main', 'summary.read_local', 'overview.build'),
    'queue': ('advance.run', 'intents.run', 'relay.run_all', 'relay.observe', 'backup.run_due', 'db.connect'),
    'sync': ('tunnel.serve_main', 'web.Gateway', 'agent_box.change_hints'),
}.items():
    for entry in entries:
        name, fn = entry.split('.')
        mod = importlib.import_module(name)
        if os.path.realpath(mod.__file__) != os.path.join(core, directory, name + '.py'):
            raise SystemExit('wrong module loaded for ' + name)
        if not callable(getattr(mod, fn, None)):
            raise SystemExit('missing entry point: ' + entry)
        if getattr(mod, 'LOAD_ERROR', None) is not None:
            raise SystemExit('startup imports failed for ' + name)
import hubrun
import db
live_repo, expected = json.loads(sys.argv[2])
hubrun.validate_startup(live_repo)
path = db.path()
if expected is not None:
    storage = cfg.hub_storage(live_repo)
    if storage != expected:
        raise SystemExit(f'Hub state or database would change from {expected} to {storage}. Migrate offline first.')
    # Read the live database even when state is relative to the project.
    path = storage[1]
try:
    size = os.stat(path).st_size
except FileNotFoundError:
    size = 0  # first installation: the first pass owns creation
if size:
    conn = db.connect(ro=True, p=path)
    if conn is None:
        raise SystemExit('candidate cannot read the Hub database')
    try:
        if db.user_version(conn) != db.VERSION:
            raise SystemExit('Hub database schema does not match candidate')
        for table in ('task', 'claim', 'placed', 'site', 'problem', 'meta', 'log', 'progress'):
            conn.execute('SELECT 1 FROM ' + table + ' LIMIT 0')
    finally:
        conn.close()
print('taskq-preflight-ok')
"""


def preflight(core, repo=None, *, hub=False, live_repo=None, storage=None):
    """Check installed entry points and the actual Hub role without running services or a pass."""
    core = os.path.realpath(core)
    cmd = [sys.executable, "-B", os.path.join(core, "bin", "taskq")]
    try:
        for rel in ("queue/taskq.py", "queue/project.py", "monitor/health.py", "monitor/hubrun.py", "monitor/hubloop.py"):
            path = os.path.join(core, rel)
            if hub or os.path.isfile(path):
                with open(path, "rb") as f:
                    compile(f.read(), path, "exec")
        mode = ["--project", repo] if repo else ["--no-project"]
        checks = [["--version"]]
        if hub:
            checks.append(["--here", *mode, "hub", "run", "--help"])
        for args in checks:
            r = subprocess.run(cmd + args, cwd=core, capture_output=True, text=True, timeout=remaining(120), stdin=subprocess.DEVNULL)
            if r.returncode:
                raise RuntimeError(f"preflight {' '.join(args)} failed: {(r.stderr or r.stdout).strip()[-300:]}")
        if hub:
            child_env = {k: v for k, v in os.environ.items() if k not in ENV_VARS}
            child_env.pop("TASKQ_DRY", None)  # preflight checks the real schema without creating a private migration copy
            if repo:
                child_env.pop("TASKQ_STANDALONE", None)
                child_env.update(env_of(os.path.realpath(repo)))
            else:
                child_env["TASKQ_STANDALONE"] = "1"
                if os.environ.get("TASKQ_STANDALONE") == "1" and os.environ.get("TASKQ_CONFIG"):
                    child_env["TASKQ_CONFIG"] = os.environ["TASKQ_CONFIG"]
            target = json.dumps([live_repo or repo, storage])
            r = subprocess.run([sys.executable, "-B", "-c", _CHECK_HUB_IMPORTS, core, target], cwd=core, env=child_env,
                               capture_output=True, text=True, timeout=remaining(120), stdin=subprocess.DEVNULL)
            if r.returncode or (r.stdout.strip().splitlines() or [None])[-1] != "taskq-preflight-ok":
                raise RuntimeError(f"hub entry point preflight failed: {(r.stderr or r.stdout).strip()[-300:]}")
    except (OSError, SyntaxError, subprocess.TimeoutExpired, ValueError) as e:
        raise RuntimeError(f"preflight failed: {e}") from e


def fast_forward(root, tries=1, *, hub=False, repo=None, cancelling=lambda: False):
    with prepare(root, tries) as change:
        if change.changed:
            preflight(change.preview, repo, hub=hub)
        if cancelling():
            raise RuntimeError("Hub stopped before publishing checkout updates")
        return change.publish()


def export(root, force=False):
    """Set the project's env vars in os.environ (existing config overrides remain; selected roots are made absolute; force: --project was explicit, overwrite) -> the
    newly set {name: value}. With force, the ENV_VARS this project does not state are removed (left over from another project)."""
    env = env_of(root)
    new = {k: v for k, v in env.items() if force or k not in os.environ}
    if not force:
        # Bind both selected roots before a subprocess can interpret them from a different cwd.
        for k in ("TASKQ_REPO", "TASKQ_PROJECT"):
            if value := os.environ.get(k):
                absolute = os.path.abspath(os.path.expanduser(value))
                if absolute != value:
                    new[k] = absolute
            else:
                new[k] = env[k]
    if force:
        for k in set(ENV_VARS) - set(env):
            os.environ.pop(k, None)
    os.environ.update(new)
    return new


ENV_VARS = ("TASKQ_REPO", "TASKQ_PROJECT", "TASKQ_CONFIG", "TASKQ_PLUGINS")


def main(argv):
    if argv[:1] != ["sh"]:
        print(__doc__.split("\n\n")[-1].rstrip(), file=sys.stderr)
        return 2
    flags = argv[1:]
    explicit = None
    if flags:
        if len(flags) == 2 and flags[0] == "--project":
            explicit = flags[1]
        elif len(flags) == 1 and flags[0].startswith("--project="):
            explicit = flags[0].split("=", 1)[1]
        else:
            print(__doc__.split("\n\n")[-1].rstrip(), file=sys.stderr)
            return 2
        if not explicit.strip():
            print("project.py sh: --project needs a nonempty directory", file=sys.stderr)
            return 2
    force = BUNDLED or explicit is not None
    root = find(explicit)
    if not root:
        print(f"project.py: no {NAME} above {os.getcwd()} and TASKQ_PROJECT is not set", file=sys.stderr)
        return 1
    if not os.path.isfile(os.path.join(root, NAME)):
        print(f"project.py: {root} has no {NAME}", file=sys.stderr)
        return 1
    env = export(root, force=force)
    if force and "TASKQ_STANDALONE" in os.environ:
        print("unset TASKQ_STANDALONE")
    for k in sorted(set(ENV_VARS) - set(env)) if force else ():
        print(f"unset {k}")
    for k, v in env.items():
        print(f"export {k}={shlex.quote(v)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

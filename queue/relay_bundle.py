#!/usr/bin/env python3
"""Code bundles for executors: one bundle for all executors, named by content hash.
It contains the scheduler files executors need (RUNTIME), the core commit, a .taskq.toml pointing at the packaged machine
table, environment specs, progress readers and optional account runtime files. Task code lives in workspaces.
Nothing is generated per machine: TASKQ_MACHINE and TASKQ_ROOT
tell it which machine and root to use (cfg.py). A bundle is checked by compiling, bash -n and a secret scan; building is
content-addressed, and the hub keeps bundles in use plus the newest proto.CODE_KEEP (prune).

    relay_bundle.py build [--commit COMMIT] [--core-commit COMMIT] [--out DIR]   → print "bundle path"
    (--commit is the project repo's, default origin/main; --core-commit is the core repo's, default HEAD; --commit '' reads both worktrees, for tests only)
"""
import argparse
import fnmatch
import hashlib
import io
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
REPO = cfg.REPO  # project repo root
cfg.use_config()

OUT = cfg.state("relay", "bundles", expand=False)


def git_project():
    """A project must own its Git root. Never use a parent checkout or the core as an implicit project."""
    return not cfg.standalone() and os.path.exists(os.path.join(REPO, ".git"))


def project_ref(ref):
    """An empty ref means the account settings or a local project with no Git checkout."""
    return git("rev-parse", "--verify", ref).strip() if git_project() else ""


def conf_rel():
    """Keep the site config location for tracked files, otherwise package them under config/."""
    rel = _repo_dir(cfg.config_dir()) or "config"
    return "" if rel == "." else rel


def conf_path(name):
    return os.path.join(conf_rel(), name)


def _repo_dir(d):
    """A tracked project directory. Account files stay external even if installed with symlinks."""
    account = os.path.relpath(os.path.abspath(d), os.path.expanduser(proto.BASE_DIR)).split(os.sep)[0]
    if git_project() and account not in ("config", "plugins", "envs"):
        rel = os.path.relpath(os.path.realpath(d), os.path.realpath(REPO))
        if rel != ".." and not rel.startswith("../"):
            return rel


def config_in_repo():
    return _repo_dir(cfg.config_dir()) is not None


def own_project():
    """Is the project file the repo root's own (not one TASKQ_PROJECT names elsewhere, as tests do)."""
    return not cfg.standalone() and os.path.realpath(cfg.project_dir()) == os.path.realpath(REPO)


BC = proto.BUNDLE_CORE  # where the core sits in the bundle (fixed, independent of where the local core lives)
CORE_REF = "HEAD"  # core files come from this commit of the core repo (the installed checkout)
# Scheduler files executors need (relative to the core root; placed under BC/ in the bundle): worker entry point and loop,
# task runner, queue, task specs, GPU pad, local copies of inputs; the machine table and executor types (workers,
# the status op's scheduler read, the jobs resident workers run as); machine-level pieces (clock setup, GPU usage log and summary);
# bin/taskq (if present) and the taskq log it uses over there; the rest (hub planning, staging, passes, sync) does not go in.
RUNTIME = (
    "queue/worker_start.sh", "queue/run_task.sh", "queue/gpu_pad_start.sh", "queue/gpu_pad.py", "queue/gpu_busy.py",
    "queue/consume.py", "queue/consumers/__init__.py", "queue/consumers/slurm.py", "queue/consumers/resident.py",
    "queue/consumers/gpu_pad.py", "queue/consumers/gpu_share.py", "queue/consumers/gpu_idle.py", "queue/consumers/gpu_busy.py",
    "queue/consumers/drain.py",
    "queue/taskq.py", "queue/qstore.py", "queue/frozen.py", "queue/spec.py", "queue/common.py", "queue/cfg.py", "queue/taskq_api.py",
    "queue/site_ops.py", "queue/transfer_job.py", "queue/schema.py", "queue/worker.sbatch",
    "queue/setup.sh", "queue/jobs.py", "queue/layout.py", "queue/proto.py", "queue/project.py", "sites/mtab.py",
    "sites/executors.py", "sites/resident.py", "sites/slurm.py", "sites/remote.py",
    "monitor/gpu_log.sh", "monitor/show.py", "queue/tasklog.py", "queue/relay_flow.py", "bin/taskq",
    # used by store operations (site_ops inventory, send, publish, collect; workspace copies and merges)
    "sync/tunnel.py", "sync/agent_box.py", "sync/agent.py", "sync/xssh",
    "queue/delivery.py", "queue/ws_files.py", "queue/ws.py", "queue/mounted.py", "queue/pipeline.py")
CODE = (".py", ".sh", ".R", ".sbatch")
SMALL = (".json", ".csv", ".txt", ".yaml", ".yml")
SMALL_MAX = 8 << 20  # tables listing the items of each data split run past 1 MB; data proper is not git-tracked
PROJECT_FILE = cfg._project().NAME  # project description at the project repo root, included when present
VERSION = BC + "/VERSION"  # short core commit; not part of the bundle name: hub-only core changes keep the name and executors keep the bundle


class BundleError(Exception):
    pass


# ---------------- taking files ----------------
def git(*args, binary=False, input=None, repo=None):
    r = subprocess.run(["git", "-C", repo or REPO, *args], capture_output=True, input=input)
    if r.returncode:
        raise BundleError(f"git {' '.join(args)}: {r.stderr.decode(errors='replace').strip()}")
    return r.stdout if binary else r.stdout.decode()


def _wanted(path, size, skip):
    """Only applies to explicitly selected standalone account runtime files."""
    if path == proto.SETTINGS_FILE or "__pycache__" in path:
        return False
    if not (path.endswith(CODE) or path.endswith(SMALL) and size <= SMALL_MAX):
        return False
    return not any(fnmatch.fnmatchcase(path, x) for x in skip)


RUNTIME_B = frozenset(f"{BC}/{f}" for f in RUNTIME)


def _entries(commit, specs, repo, prefix=""):
    """Read only explicitly requested Git paths. Never enumerate the project or recurse into its submodules."""
    out = []
    if not specs:
        return out
    query = ("ls-files", "-z", "-s") if commit is None else ("ls-tree", "-r", "-l", "-z", commit)
    raw = git("--literal-pathspecs", *query, "--", *specs, repo=repo)
    for ent in raw.split("\0"):
        if not ent:
            continue
        meta, path = ent.split("\t", 1)
        f = meta.split()
        if f[0] == "160000":
            continue
        if commit is None:
            p = os.path.join(repo, path)
            if f[0].startswith("100") and os.path.isfile(p):
                out.append((prefix + path, f[0], None, os.path.getsize(p), repo, p))
        elif f[1] == "blob":
            out.append((prefix + path, f[0], f[2], int(f[3]), repo, None))
    return out


def _load(ents):
    """_entries result → {path: (content bytes, executable)}."""
    out, objs = {}, {}
    for path, mode, oid, _, repo, wd in ents:
        if oid is None:
            out[path] = (open(wd, "rb").read(), os.access(wd, os.X_OK))
        else:
            objs.setdefault(repo, []).append((path, oid, mode == "100755"))
    for repo, lst in objs.items():
        data = git("cat-file", "--batch", binary=True, input="".join(f"{o}\n" for _, o, _ in lst).encode(), repo=repo)
        pos = 0
        for path, oid, exe in lst:
            nl = data.index(b"\n", pos)
            n = int(data[pos:nl].split()[2])
            out[path] = (data[nl + 1:nl + 1 + n], exe)
            pos = nl + 1 + n + 1
    return out


def _core_owned(path):
    return path == BC or path.startswith(BC + "/")


def _local_entries(specs):
    """Only explicitly listed paths in the local runtime tree. Skip hidden data, symlinks and the packaged core."""
    files = {}
    root = os.path.realpath(REPO)
    # An explicit "." can include config/ and plugins/. These have narrower inclusion rules in config_files.
    separate = {os.path.realpath(d) for d in (cfg.config_dir(), cfg.specs_dir(), *cfg.plugin_dirs())} - {root}
    account = os.path.realpath(os.path.expanduser(proto.BASE_DIR))
    for spec in specs:
        top = os.path.normpath(spec)
        if os.path.isabs(top) or top == ".." or top.startswith("../"):
            raise BundleError(f"bundle path outside {REPO}: {spec}")
        if top != "." and any(x.startswith(".") for x in top.split(os.sep)):
            continue
        p = os.path.join(REPO, top)
        real = os.path.realpath(p)
        if real != os.path.normpath(os.path.join(root, top)):
            raise BundleError(f"bundle path crosses a symlink: {spec}")
        if os.path.commonpath([real, account]) == real:
            raise BundleError(f"cannot include the account directory in a bundle: {spec}")
        if any(os.path.commonpath([real, d]) == d for d in separate):
            continue
        try:
            topst = os.lstat(p)
        except FileNotFoundError:
            raise BundleError(f"missing bundle path: {top}") from None
        except OSError as err:
            raise BundleError(f"cannot inspect bundle path {top}: {err.strerror}") from None

        def unreadable(err):
            rel = os.path.relpath(err.filename or p, REPO)
            raise BundleError(f"cannot enumerate bundle path {rel}: {err.strerror}") from None

        walk = os.walk(p, onerror=unreadable) if stat.S_ISDIR(topst.st_mode) else [(os.path.dirname(p), [], [os.path.basename(p)])]
        for d, dirs, names in walk:
            dirs[:] = [x for x in dirs if not x.startswith(".") and x != "__pycache__" and os.path.realpath(os.path.join(d, x)) not in separate]
            for name in names:
                f = os.path.join(d, name)
                rel = os.path.relpath(f, REPO)
                if name.startswith(".") or _core_owned(rel):
                    continue
                try:
                    st = os.lstat(f)
                except OSError as err:
                    raise BundleError(f"cannot inspect bundle path {rel}: {err.strerror}") from None
                if stat.S_ISREG(st.st_mode):
                    files[rel] = (rel, "100755" if os.access(f, os.X_OK) else "100644", None, st.st_size, REPO, f)
    return list(files.values())


def source_files(commit, core=CORE_REF):
    """Only executor runtime files from the core checkout, regardless of project layout."""
    ents = _entries(None if commit is None else core, RUNTIME, CORE, prefix=BC + "/")
    return _load([e for e in ents if e[0] in RUNTIME_B and e[1].startswith("100")])


def read(commit, path):
    """One file from the project repo at commit (text)."""
    if commit is None:
        return open(os.path.join(REPO, path), "rb").read().decode()
    hit = _entries(commit, [path], REPO)
    if not hit:
        raise BundleError(f"{commit} has no {path}")
    return git("cat-file", "blob", hit[0][2], repo=hit[0][4])


def core_version(core):
    """Short core commit: the one HEAD points at when core is None (worktree)."""
    return git("rev-parse", "--short", core or "HEAD", repo=CORE).strip()


def project_file(commit):
    """.taskq.toml at the project repo root (its text when present)."""
    try:
        return read(commit, PROJECT_FILE)
    except (BundleError, FileNotFoundError):
        return None


def plugin_paths(commit=None):
    """Yield (bundle dir, required files, external). Only progress readers run on executors."""
    for i, d in enumerate(cfg.plugin_dirs()):
        rel = _repo_dir(d)
        if rel is not None and commit is not None:
            prefix = os.path.normpath(os.path.join(rel, "readers")) + "/"
            files = {"readers/" + base: path for path, mode, *_ in _entries(commit, [prefix], REPO)
                     if mode.startswith("100") and "/" not in (base := path[len(prefix):])
                     and base.endswith(".py") and not base.startswith((".", "test_"))}
        else:
            files = {"readers/" + name: path for name, path in cfg.readers(d)}
        if files or rel is not None:
            yield rel or f"{BC}/plugins/{i}", files, rel is None


def config_files(commit=None):
    """Collect allowlisted site files once for both cache key and build."""
    out = {}
    tracked = set()

    def add(dest, path, in_repo=False):
        if in_repo:
            tracked.add(dest)
        else:
            with open(path, "rb") as f:
                out[dest] = (f.read(), False)

    plugins = list(plugin_paths(commit))
    if account := cfg.account_settings():
        entries = _local_entries(account.get("bundle", []))
        out.update(_load([e for e in entries if _wanted(e[0], e[3], account.get("bundle_skip", []))]))
    out[PROJECT_FILE] = (project_text(commit, plugins).encode(), False)
    local = config_in_repo()
    machines = os.path.join(cfg.config_dir(), "machines.py")
    if local or os.path.isfile(machines):
        add(conf_path("machines.py"), machines, local)
    specs = cfg.specs_dir()
    suffixes = (".yml", ".check.py", proto.LOCK_SUFFIX)
    if local:
        # Discover specs at the selected commit, even if the worktree has moved on.
        prefix = conf_path("specs") + "/"
        for name, mode, *_ in _entries(commit, [prefix], REPO):
            tail = name[len(prefix):]
            if mode.startswith("100") and "/" not in tail and not tail.startswith(".") and tail.endswith(suffixes):
                tracked.add(name)
    elif os.path.isdir(specs):
        for name in sorted(os.listdir(specs)):
            p = os.path.join(specs, name)
            if not name.startswith(".") and name.endswith(suffixes) and os.path.isfile(p):
                add(conf_path("specs/" + name), p)
    for dest, files, external in plugins:
        for name, path in files.items():
            add(os.path.normpath(os.path.join(dest, name)), path, not external)
    if tracked:
        found = _load([e for e in _entries(commit, sorted(tracked), REPO) if e[0] in tracked and e[1].startswith("100")])
        missing = tracked - found.keys()
        if missing:
            raise BundleError("missing tracked runtime files: " + ", ".join(sorted(missing)))
        out.update(found)
    return out


def project_text(commit, plugins):
    """Pin config and plugins to the bundle, including the case where no plugins are installed."""
    from schema import PROJECT_FIELDS
    toml = project_file(commit if git_project() else None) if own_project() else None
    P = cfg._project()
    if toml is None:
        conf = {k: v for k, v in cfg.settings().items() if k not in ("state", "config", "plugins") and v != PROJECT_FIELDS[k][1]}
    else:
        conf = P.loads(toml)
        unknown = conf.keys() - PROJECT_FIELDS.keys()
        if unknown:
            raise BundleError(f"{PROJECT_FILE}: unknown settings {', '.join(sorted(unknown))}")
    conf["config"] = conf_rel() or "."
    conf["plugins"] = [name for name, _, _ in plugins]
    return P.dump(conf)


# ---------------- checks ----------------
def secret_hits(files):
    """{path: (text, ...)} → look-alike secrets as [(path, line number, first 12 chars of the match)]."""
    out = []
    for f, (text, *_) in sorted(files.items()):
        for n, ln in enumerate(text.split("\n"), 1):
            out += [(f, n, m.group(0)[:12]) for rx in proto.SECRETS for m in rx.finditer(ln)]
    return out


def check(d, files):
    pys = [os.path.join(d, f) for f in files if f.endswith(".py")]
    prog = "import sys\nfor f in sys.argv[1:]:\n    compile(open(f, 'rb').read(), f, 'exec')\n"
    r = subprocess.run([sys.executable, "-c", prog, *pys], capture_output=True, text=True)
    if r.returncode:
        raise BundleError(f"{sys.executable} cannot compile: {r.stderr.strip()[-500:]}")
    for f in files:
        if f.endswith((".sh", ".sbatch")):
            r = subprocess.run(["bash", "-n", os.path.join(d, f)], capture_output=True, text=True)
            if r.returncode:
                raise BundleError(f"bash -n {f}: {r.stderr.strip()}")


# ---------------- building ----------------
def contents(commit="origin/main", core=CORE_REF, config=None):
    """→ {path in the bundle: (text or archive bytes, executable)}. Site configuration comes from commit, worker code from core
    (commit None reads both worktrees)."""
    core = None if commit is None else core
    out = {}
    if config is None:
        config = config_files(commit)
    for path, (raw, exe) in {**source_files(commit, core), **config}.items():
        try:
            text = raw.decode()
        except UnicodeDecodeError as err:
            raise BundleError(f"{path} is not UTF-8: {err}") from None
        out[path] = (text, exe or path.endswith(".sh"))
    if conf_path("machines.py") not in out:
        raise BundleError(f"the bundle has no {conf_path('machines.py')}: the config dir {cfg.config_dir()} has no machines.py"
                          + (" tracked by git" if config_in_repo() else ""))
    hits = secret_hits(out)
    if hits:
        raise BundleError("the bundle contains something that looks like a secret: " + "; ".join(f"{f}:{n} {w}…" for f, n, w in hits[:10]))
    out[VERSION] = (core_version(core) + "\n", False)
    pack_worker(out)
    return out


def bundle_id(files):
    h = hashlib.sha256()
    for path in sorted(set(files) - {VERSION}):
        data = files[path][0]
        if isinstance(data, str):
            data = data.encode()
        h.update(f"{path}\0{len(data)}\0{int(bool(files[path][1]))}\0".encode() + data)
    return h.hexdigest()[:16]


def pack_worker(files):
    """Include the exact archive and self-test launcher in the content identity."""
    prefix = f"{BC}/queue/"
    entry = prefix + "consume.py"
    if entry not in files or "worker.pyz" not in files[entry][0]:
        return  # explicit builds of an older core
    app = io.BytesIO()
    app.write(b"#!/usr/bin/env python3\n")
    consumers = sorted(f for f in files if f.startswith(prefix + "consumers/") and f.endswith(".py"))
    with zipfile.ZipFile(app, "a") as z:
        for src in [entry, *consumers]:
            text, _ = files.pop(src)
            try:
                compile(text.encode(), src, "exec")
            except SyntaxError as e:
                raise BundleError(f"cannot compile {src}: {e}") from None
            name = "__main__.py" if src == entry else src[len(prefix):]
            z.writestr(zipfile.ZipInfo(name), text, zipfile.ZIP_DEFLATED)
    files[prefix + "worker.pyz"] = (app.getvalue(), True)
    files[entry] = ('import os, runpy\nrunpy.run_path(os.path.join(os.path.dirname(__file__), "worker.pyz"), run_name="__main__")\n', False)


def build(commit="origin/main", out=None, core=CORE_REF, config=None):
    """Build a bundle → (bundle name, path). commit=None: read the worktree (tests only). Reuse a bundle with the same name
    (touch it; prune uses the mtime to decide age)."""
    return publish(contents(commit, core, config), out)


def publish(files, out):
    bid = bundle_id(files)
    out = os.path.expanduser(out or OUT)
    path = os.path.join(out, bid)
    if os.path.isdir(path):
        os.utime(path)
        return bid, path
    os.makedirs(out, exist_ok=True)
    tmp = tempfile.mkdtemp(prefix=f".{bid}.", dir=out)
    try:
        for rel, (text, exe) in files.items():
            p = os.path.join(tmp, rel)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "wb") as f:
                f.write(text.encode() if isinstance(text, str) else text)
            os.chmod(p, 0o755 if exe else 0o644)
        check(tmp, sorted(files))
        os.chmod(tmp, 0o755)
        os.rename(tmp, path)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        if os.path.isdir(path):
            return bid, path
        raise
    return bid, path


def prune(keep, out=None, n=proto.CODE_KEEP):
    """On the hub keep only keep (bundles executors use) and the n newest built or used; remove half-built temp dirs after a
    day → [removed bundle names]."""
    out = os.path.expanduser(out or OUT)
    try:
        names = os.listdir(out)
    except OSError:
        return []
    now, gone = time.time(), []
    dirs = sorted((d for d in names if not d.startswith(".") and os.path.isdir(os.path.join(out, d))),
                  key=lambda d: os.stat(os.path.join(out, d)).st_mtime, reverse=True)
    for d in dirs[n:]:
        if d not in keep:
            shutil.rmtree(os.path.join(out, d), ignore_errors=True)
            gone.append(d)
    for d in names:
        p = os.path.join(out, d)
        if d.startswith(".") and os.path.isdir(p) and now - os.stat(p).st_mtime > 86400:
            shutil.rmtree(p, ignore_errors=True)
    return gone


def main(argv):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("build")
    p.add_argument("--commit", default="origin/main")
    p.add_argument("--core-commit", default=CORE_REF)
    p.add_argument("--out")
    a = ap.parse_args(argv)
    try:
        bid, path = build(a.commit or None, a.out, core=a.core_commit)
    except BundleError as e:
        print(f"cannot build the bundle: {e}", file=sys.stderr)
        return 1
    print(bid, path)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

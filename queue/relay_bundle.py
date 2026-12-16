#!/usr/bin/env python3
"""Code bundles for executors: one bundle for all executors, named by content hash.
It contains the scheduler files executors need (RUNTIME), the core commit, a .taskq.toml pointing at the packaged machine
table, specs and plugins, and the files the project or account workflow lists (minus bundle_skip).
Nothing is generated per machine: TASKQ_MACHINE and TASKQ_ROOT
tell it which machine and root to use (cfg.py). A bundle is checked by compiling, bash -n and a secret scan; building is
content-addressed, and the hub keeps bundles in use plus the newest proto.CODE_KEEP (prune).

    relay_bundle.py build [--commit COMMIT] [--core-commit COMMIT] [--out DIR]   → print "bundle path"
    (--commit is the project repo's, default origin/main; --core-commit is the core repo's, default HEAD; --commit '' reads both worktrees, for tests only)
"""
import argparse
import fnmatch
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
import schema  # noqa: E402
REPO = cfg.REPO  # project repo root
cfg.use_config()

OUT = cfg.state("relay", "bundles", expand=False)


def git_project():
    """A project must own its Git root. Never use a parent checkout or the core as an implicit project."""
    return not cfg.standalone() and os.path.exists(os.path.join(REPO, ".git"))


def project_ref(ref):
    """An empty ref means the account workflow or a local project with no Git checkout."""
    return git("rev-parse", "--verify", ref).strip() if git_project() else ""


def conf_rel():
    """Where the config dir sits in the bundle (relative to the bundle root): its place in the repo when it is inside it
    (included as is), otherwise config (config_files copies it in)."""
    rel = os.path.relpath(os.path.realpath(cfg.config_dir()), os.path.realpath(REPO)) if config_in_repo() else "config"
    return "" if rel == "." else rel


def conf_path(name):
    return f"{conf_rel()}/{name}" if conf_rel() else name


def _tops(bundle):
    """Dirs or files in the project repo that go into the bundle: the bundle setting, plus the config dir and the plugin dirs
    inside the repo when they are not already inside one of those."""
    tops = list(schema.strings(bundle))
    for c in ([conf_rel() or "."] if config_in_repo() else []) + plugin_tops():
        if not any(t in ("", ".") or c == t.rstrip("/") or c.startswith(t.rstrip("/") + "/") for t in tops):
            tops.append(c)
    return tuple(tops)


def _repo_dir(d):
    """A tracked project directory. Account files stay external even if installed with symlinks."""
    account = os.path.relpath(os.path.abspath(d), os.path.expanduser(proto.BASE_DIR)).split(os.sep)[0]
    if git_project() and account not in ("config", "plugins", "envs"):
        rel = os.path.relpath(os.path.realpath(d), os.path.realpath(REPO))
        if rel != ".." and not rel.startswith("../"):
            return rel


def plugin_tops():
    return [rel for d in cfg.plugin_dirs() if (rel := _repo_dir(d)) is not None]


def config_in_repo():
    return _repo_dir(cfg.config_dir()) is not None


TOPS = _tops(cfg.setting("bundle"))
SKIP = tuple(cfg.setting("bundle_skip"))  # globs kept out of the bundle (fnmatch, * crosses dirs)


def own_project():
    """Is the project file the repo root's own (not one TASKQ_PROJECT names elsewhere, as tests do)."""
    return not cfg.standalone() and os.path.realpath(cfg.project_dir()) == os.path.realpath(REPO)


def rules(commit):
    """(TOPS, SKIP) for a bundle of commit: read from .taskq.toml as of that commit, so the dirs and skips always match the files
    taken from it (a process that loaded an older .taskq.toml still builds the right bundle). The loaded ones when commit is
    None or the repo has no .taskq.toml of its own at commit."""
    text = project_file(commit) if commit and own_project() and git_project() else None
    if text is None:
        return TOPS, SKIP
    try:
        conf = cfg._project().loads(text)
    except Exception as err:
        raise BundleError(f"cannot read {PROJECT_FILE} at {commit}: {type(err).__name__}: {err}") from None
    return _tops(conf.get("bundle")), tuple(schema.strings(conf.get("bundle_skip")))
BC = proto.BUNDLE_CORE  # where the core sits in the bundle (fixed, independent of where the local core lives)
CORE_REF = "HEAD"  # core files come from this commit of the core repo (the installed checkout)
# Scheduler files executors need (relative to the core root; placed under BC/ in the bundle): worker entry point and loop,
# task runner, queue, task specs, experiment table, GPU pad, local copies of inputs; the machine table and executor types (workers,
# the status op's scheduler read, the jobs resident workers run as); machine-level pieces (clock setup, GPU usage log and summary);
# bin/taskq (if present) and the taskq log it uses over there; the rest (hub planning, staging, passes, sync) does not go in.
RUNTIME = (
    "queue/worker_start.sh", "queue/run_task.sh", "queue/gpu_pad_start.sh", "queue/gpu_pad.py",
    "queue/consume.py", "queue/consumers/__init__.py", "queue/consumers/slurm.py", "queue/consumers/resident.py",
    "queue/consumers/gpu_pad.py", "queue/consumers/gpu_share.py", "queue/consumers/gpu_idle.py",
    "queue/consumers/drain.py",
    "queue/taskq.py", "queue/qstore.py", "queue/spec.py", "queue/common.py", "queue/cfg.py", "queue/taskq_api.py", "queue/recipes.py", "queue/experiments.py",
    "queue/site_ops.py", "queue/schema.py", "queue/inputs.py", "queue/worker.sbatch",
    "queue/setup.sh", "queue/jobs.py", "queue/layout.py", "queue/proto.py", "queue/project.py", "sites/mtab.py",
    "sites/executors.py", "sites/resident.py", "sites/slurm.py", "sites/remote.py",
    "monitor/gpu_log.sh", "monitor/show.py", "queue/tasklog.py", "bin/taskq",
    # used by store operations (site_ops export, push, pull, collect, archive; workspace copies and merges)
    "sites/names.py", "sync/tunnel.py", "sync/agent_box.py", "sync/agent.py", "sync/xssh",
    "queue/archive_task.sh", "queue/ws_merge.py", "queue/ws.py",
    # run over there by self migrate (migrate.py root, from the new bundle before it is switched)
    "queue/migrate.py")
CODE = (".py", ".sh", ".R", ".sbatch")
SMALL = (".json", ".csv", ".txt", ".yaml", ".yml")
SMALL_MAX = 8 << 20  # tables listing the items of each data split run past 1 MB; data proper is not git-tracked
PROJECT_FILE = ".taskq.toml"  # project description at the project repo root, included when present
VERSION = BC + "/VERSION"  # short core commit; not part of the bundle name: hub-only core changes keep the name and executors keep the bundle
SECRETS = [  # look-alike secrets: a bundle holding one is refused (tokens with a fixed prefix; bare hex keys only next to their name)
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36}\b"),  # GitHub
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{60,}"),
    re.compile(r"\bglpat-[A-Za-z0-9_-]{20,}"),  # GitLab
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),  # AWS access key id, and the secret key next to its name
    re.compile(r"(?i)\baws_secret_access_key\b[\"'\]]*\s*[:=]\s*[\"']?[A-Za-z0-9/+]{40}(?![A-Za-z0-9/+])"),
    re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"),  # Slack
    re.compile(r"\bhooks\.slack\.com/services/T[A-Za-z0-9]+/B[A-Za-z0-9]+/[A-Za-z0-9]{20,}"),
    re.compile(r"\bdiscord(?:app)?\.com/api/webhooks/\d+/[A-Za-z0-9_-]{60,}"),
    re.compile(r"\b\d{8,10}:AA[A-Za-z0-9_-]{33}\b"),  # Telegram bot
    re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{32,}"),  # OpenAI, Anthropic
    re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"),  # Google API key, OAuth client secret
    re.compile(r"\bGOCSPX-[A-Za-z0-9_-]{28}\b"),
    re.compile(r"\btk_[a-z0-9]{29}\b"),  # ntfy
    re.compile(r"\bhf_[A-Za-z0-9]{34}\b"),  # Hugging Face (user and older org tokens)
    re.compile(r"\bapi_org_[A-Za-z0-9]{34}\b"),
    re.compile(r"(?i)\bwandb_api_key\b[\"'\]]*\s*[:=]\s*[\"']?(?:local-)?[0-9a-f]{40}\b"),  # Weights & Biases (40 hex) by name
    re.compile(r"(?i)\bwandb\.login\([^)]*\bkey\s*=\s*[\"'](?:local-)?[0-9a-f]{40}\b"),
    re.compile(r"(?i)\bapi\.wandb\.ai\b.*\bpassword\s+(?:local-)?[0-9a-f]{40}\b"),
    re.compile(r"\bnpm_[A-Za-z0-9]{36}\b"),  # npm, PyPI
    re.compile(r"\bpypi-AgEIcHlwaS5vcmc[A-Za-z0-9_-]{50,}"),
    re.compile(r"\b[rs]k_live_[0-9A-Za-z]{24,}\b"),  # Stripe
    re.compile(r"\beyJ[A-Za-z0-9_-]{20,}\.eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}"),  # JWT
]


class BundleError(Exception):
    pass


# ---------------- taking files ----------------
def git(*args, binary=False, input=None, repo=None):
    r = subprocess.run(["git", "-C", repo or REPO, *args], capture_output=True, input=input)
    if r.returncode:
        raise BundleError(f"git {' '.join(args)}: {r.stderr.decode(errors='replace').strip()}")
    return r.stdout if binary else r.stdout.decode()


def _wanted(path, size, skip=None):
    """path: path in the bundle; skip: bundle_skip globs (default SKIP)."""
    if "__pycache__" in path:
        return False
    if path in RUNTIME_B:
        return True
    if not (path.endswith(CODE) or path.endswith(SMALL) and size <= SMALL_MAX):
        return False
    return not any(fnmatch.fnmatchcase(path, x) for x in (SKIP if skip is None else skip))


RUNTIME_B = frozenset(f"{BC}/{f}" for f in RUNTIME)


def _inside(specs, sub):
    """Paths under the sub dir sub → paths relative to sub; sub itself or one of its parents → the whole sub (".")."""
    out = []
    for p in (x.rstrip("/") for x in specs):
        if p in ("", ".") or p == sub or sub.startswith(p + "/"):
            out.append(".")
        elif p.startswith(sub + "/"):
            out.append(p[len(sub) + 1:])
    return out


def core_in_repo():
    """Where the core sits in the project repo (relative to the repo root; "." = the core is this repo); None when outside."""
    r = os.path.relpath(os.path.realpath(CORE), os.path.realpath(REPO))
    return None if r == ".." or r.startswith("../") else r


def _entries(commit, specs, repo, prefix="", skip=()):
    """git-tracked files → [(path (relative to repo, with prefix), mode, oid, size, repo it lives in, file in the worktree)];
    recurse into submodules (gitlink) at their pinned commit; submodules whose prefixed path is in skip are left out (the core
    is taken separately, see CORE_REF). commit None reads the worktree (submodules read theirs, oid is None)."""
    out = []
    if not specs:
        return out
    if commit is None:
        raw = git("ls-files", "-z", "-s", "--", *specs, repo=repo)
        links = [e.split("\t", 1)[1] for e in git("ls-files", "-z", "-s", repo=repo).split("\0") if e.startswith("160000 ")]
    else:
        raw = git("ls-tree", "-r", "-l", "-z", commit, "--", *specs, repo=repo)
        links = [(e.split("\t", 1)[1], e.split()[2]) for e in git("ls-tree", "-r", "-z", commit, repo=repo).split("\0")
                 if e.startswith("160000 ")]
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
    for link in links:
        path, sha = (link, None) if commit is None else link
        if prefix + path in skip:
            continue
        sub = _inside(specs, path)
        if sub:
            out += _entries(sha, sub, os.path.join(repo, path), prefix + path + "/")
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
        if not os.path.exists(p):
            raise BundleError(f"missing bundle path: {p}")
        walk = os.walk(p) if os.path.isdir(p) else [(os.path.dirname(p), [], [os.path.basename(p)])]
        for d, dirs, names in walk:
            dirs[:] = [x for x in dirs if not x.startswith(".") and x != "__pycache__" and os.path.realpath(os.path.join(d, x)) not in separate]
            for name in names:
                f = os.path.join(d, name)
                rel = os.path.relpath(f, REPO)
                if name.startswith(".") or _core_owned(rel) or os.path.islink(f) or not os.path.isfile(f):
                    continue
                files[rel] = (rel, "100755" if os.access(f, os.X_OK) else "100644", None, os.path.getsize(f), REPO, f)
    return list(files.values())


def project_entries(commit, specs=None, tops=None):
    """Files in the project repo (specs defaults to TOPS, relative to the repo root, placed at the same path in the bundle). Skip
    the core when it is a submodule; BC/ in the bundle belongs to the core. When the core is this repo (a standalone checkout
    running the core's tests), take it as usual."""
    cr = core_in_repo()
    specs = list(TOPS if tops is None else tops) if specs is None else specs
    if not git_project():
        return _local_entries(specs)
    if cr == ".":
        return _entries(commit, specs, REPO)
    return [e for e in _entries(commit, specs, REPO, skip={x for x in (cr, BC) if x}) if not _core_owned(e[0])]


def core_entries(core, tops=None):
    """Core files from the core repo (core is a commit; None = worktree), placed under BC/ in the bundle: RUNTIME plus whatever
    in TOPS falls inside the core (when the core is in the project repo, such as test config)."""
    cr = core_in_repo()
    tops = TOPS if tops is None else tops
    extra = [] if cr is None or not git_project() else list(tops) if cr == "." else _inside(tops, cr)
    return _entries(core, list(RUNTIME) + extra, CORE, prefix=BC + "/")


def source_files(commit, core=CORE_REF):
    """{path in the bundle: (content bytes, executable)}: files from the project repo at commit + files from the core repo at
    core (commit None reads both worktrees)."""
    core = None if commit is None else core
    tops, skip = rules(commit)
    project = project_entries(commit, tops=tops) if git_project() else []  # config_files snapshots non-Git files for the cache
    ents = [e for e in project + core_entries(core, tops) if e[1].startswith("100") and _wanted(e[0], e[3], skip)]
    return dict(sorted(_load(ents).items()))


def left_out(commit=None):
    """Tracked project files under the bundle's dirs that the bundle leaves out -> {path: why} (why: bundle_skip, too large, suffix)."""
    tops, skip = rules(commit)
    out = {}
    for path, mode, _, size, _, _ in project_entries(commit, tops=tops):
        if not mode.startswith("100") or "__pycache__" in path or _wanted(path, size, skip):
            continue
        out[path] = ("bundle_skip" if (path.endswith(CODE) or path.endswith(SMALL) and size <= SMALL_MAX)
                     else "too large" if path.endswith(SMALL) else "suffix")
    return out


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


def plugin_paths():
    """Yield (bundle dir, required files, external). Only recipes and progress readers run on executors."""
    for i, d in enumerate(cfg.plugin_dirs()):
        rel = _repo_dir(d)
        files = {}
        recipe = os.path.join(d, "recipes.py")
        if os.path.isfile(recipe):
            files["recipes.py"] = recipe
        readers = os.path.join(d, "readers")
        if os.path.isdir(readers):
            for name in sorted(os.listdir(readers)):
                f = os.path.join(readers, name)
                if name.endswith(".py") and not name.startswith((".", "test_")) and os.path.isfile(f):
                    files["readers/" + name] = f
        if files or rel is not None:
            yield rel or f"{BC}/plugins/{i}", files, rel is None


def config_files():
    """Snapshot everything outside Git once for both the cache key and the build. Never walk the account root."""
    out = {}

    def add(dest, path):
        with open(path, "rb") as f:
            out[dest] = (f.read(), False)

    if not git_project():
        out.update(_load([e for e in project_entries(None) if _wanted(e[0], e[3])]))
        if workflow := cfg.workflow_file():
            add(proto.WORKFLOW_FILE, workflow)
        out[PROJECT_FILE] = (project_text(None).encode(), False)
    if not config_in_repo():
        machines = os.path.join(cfg.config_dir(), "machines.py")
        if os.path.isfile(machines):
            add(conf_path("machines.py"), machines)
        specs = cfg.specs_dir()
        if os.path.isdir(specs):
            for name in sorted(os.listdir(specs)):
                if name.startswith(".") or not name.endswith((".yml", ".check.py", proto.LOCK_SUFFIX)):
                    continue
                p = os.path.join(specs, name)
                if os.path.isfile(p):
                    add(conf_path("specs/" + name), p)
    for dest, files, external in plugin_paths():
        if external:
            for name, path in files.items():
                add(dest + "/" + name, path)
    return out


def project_text(commit):
    """Pin config and plugins to the bundle, including the case where no plugins are installed."""
    toml = project_file(commit if git_project() else None) if own_project() else None
    P = cfg._project()
    if toml is None:
        from schema import PROJECT_FIELDS
        conf = {k: v for k, v in cfg.settings().items() if k not in ("state", "config", "plugins") and v != PROJECT_FIELDS[k][1]}
    else:
        conf = P.loads(toml)
    conf["config"] = conf_rel() or "."
    conf["plugins"] = [name for name, _, _ in plugin_paths()]
    return P.dump(conf)


# ---------------- checks ----------------
def secret_hits(files):
    """{path: (text, ...)} → look-alike secrets as [(path, line number, first 12 chars of the match)]."""
    out = []
    for f, (text, *_) in sorted(files.items()):
        for n, ln in enumerate(text.split("\n"), 1):
            out += [(f, n, m.group(0)[:12]) for rx in SECRETS for m in rx.finditer(ln)]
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
    """→ {path in the bundle: (text, executable)}. Project files come from commit, core files from core in the core repo
    (commit None reads both worktrees)."""
    core = None if commit is None else core
    out = {}
    if config is None:
        config = config_files()
    for path, (raw, exe) in {**source_files(commit, core), **config}.items():
        try:
            text = raw.decode()
        except UnicodeDecodeError as err:
            raise BundleError(f"{path} is not UTF-8: {err}") from None
        out[path] = (text, exe or path.endswith(".sh"))
    if conf_path("machines.py") not in out:
        raise BundleError(f"the bundle has no {conf_path('machines.py')}: the config dir {cfg.config_dir()} has no machines.py"
                          + (" tracked by git" if config_in_repo() else ""))
    if PROJECT_FILE not in out:
        out[PROJECT_FILE] = (project_text(commit), False)
    hits = secret_hits(out)
    if hits:
        raise BundleError("the bundle contains something that looks like a secret: " + "; ".join(f"{f}:{n} {w}…" for f, n, w in hits[:10]))
    out[VERSION] = (core_version(core) + "\n", False)
    return out


def bundle_id(files):
    h = hashlib.sha256()
    for path in sorted(set(files) - {VERSION}):
        data = files[path][0]
        if isinstance(data, str):
            data = data.encode()
        h.update(f"{path}\0{len(data)}\0{int(bool(files[path][1]))}\0".encode() + data)
    return h.hexdigest()[:16]


def build(commit="origin/main", out=None, core=CORE_REF, config=None):
    """Build a bundle → (bundle name, path). commit=None: read the worktree (tests only). Reuse a bundle with the same name
    (touch it; prune uses the mtime to decide age)."""
    files = contents(commit, core, config)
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
            with open(p, "w", encoding="utf-8") as f:
                f.write(text)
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

"""Fixed config for core tests: project settings (.taskq.toml), machine table (config/), recipes and plugins (plugins/),
experiment table (exps/demo/), fake venvs, step scripts (bin/).

    sys.path.insert(0, os.path.join(HERE, "testdata")); import fixture; fixture.use()

Call use() before importing modules that read config (cfg, machines, recipes, spec, experiments...): it sets
TASKQ_PROJECT, TASKQ_CONFIG and TASKQ_PLUGINS here (overriding existing values), TASKQ_REPO to the repo holding this core (unless
set) and puts noremote/ before the real ssh on PATH (ssh and scp fail
at once, so a test that forgets its fake ssh still cannot reach a real machine; a test's own fake ssh earlier on PATH works as
usual); child processes inherit it. It also turns off the on-disk format stamp check (TASKQ_FORMAT_ANY=1, unless already set:
a test of the check sets 0). Bash tests source fixture.sh.
"""
import atexit
import os
import shutil
import subprocess
import sys
import tempfile

FIX = os.path.dirname(os.path.abspath(__file__))
# Direct scripts may import fixture; queue tests import testdata.fixture. Share one mock environment.
if __name__ == "testdata.fixture":
    sys.modules.setdefault("fixture", sys.modules[__name__])
    sys.path.insert(0, FIX)
CORE = os.path.dirname(os.path.dirname(FIX))
REPO = CORE[:-len("/scripts/taskq")] if CORE.endswith("/scripts/taskq") else CORE
CONFIG = os.path.join(FIX, "config")
PLUGINS = os.path.join(FIX, "plugins")
BIN = os.path.join(FIX, "bin")
EXPS = os.path.join(FIX, "exps")
NOREMOTE = os.path.join(FIX, "noremote")


def _real_ssh(d):
    """Dir d has a real ssh (an executable binary; a test's fake ssh is a script)."""
    p = os.path.join(d or ".", "ssh")
    try:
        with open(p, "rb") as f:
            return os.access(p, os.X_OK) and f.read(4) == b"\x7fELF"
    except OSError:
        return False


def guard_path(path):
    """PATH -> insert NOREMOTE before the first dir with a real ssh (unchanged when already present or no real ssh)."""
    parts = path.split(os.pathsep) if path else []
    if NOREMOTE in parts:
        return path
    for i, d in enumerate(parts):
        if _real_ssh(d):
            return os.pathsep.join(parts[:i] + [NOREMOTE] + parts[i:])
    return path


def use():
    os.environ["TASKQ_PROJECT"] = FIX
    os.environ.setdefault("TASKQ_REPO", REPO)
    os.environ["TASKQ_CONFIG"] = CONFIG
    os.environ["TASKQ_PLUGINS"] = PLUGINS
    os.environ["PATH"] = guard_path(os.environ.get("PATH", ""))
    if not os.environ.get("DEMO_DATA_DIR"):  # the store's data dir in the test machine table
        os.environ["DEMO_DATA_DIR"] = os.path.join(tmpdir(prefix="taskq-data-"), "DEMO_DATA")
        os.makedirs(os.environ["DEMO_DATA_DIR"])
    os.environ.setdefault("TASKQ_FORMAT_ANY", "1")  # state built by hand has no format stamp (a test that checks the stamp sets 0)
    if not os.environ.get("TASKQ_DB"):  # tests never use the real hub database
        os.environ["TASKQ_DB"] = os.path.join(tmpdir(prefix="taskq-db-"), "taskq.db")
    return CONFIG, PLUGINS


def use_hub():
    """Load a fresh Hub fixture and return its database module; no on-disk state from the user's HOME."""
    use()
    os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=tmpdir())
    for subdir in ("queue", "monitor"):
        sys.path.insert(0, os.path.join(CORE, subdir))
    import db
    db.connect(create=True).close()
    return db


fails = 0


def ok(what, cond, detail=None):
    """One check: print "PASS:what", or "FAIL:what" with detail (when given) and count the failure (run_tests.py counts the PASS: lines)."""
    global fails
    print(("PASS:" if cond else "FAIL:") + what + ("" if cond or detail is None else f" (got {detail!r:.2000})"), flush=True)
    fails += 0 if cond else 1


def passed(what):
    """A check whose failure raises instead: print "PASS:what" once it holds."""
    print("PASS:" + what, flush=True)


def finish():
    """End of a test file using ok(): exit 1 when a check failed."""
    print("all passed" if not fails else f"{fails} failed", flush=True)
    sys.exit(1 if fails else 0)


def free_port(lo, hi):
    """A port in [lo, hi) free right now, for a server a test starts later. Pick the range below the kernel's ephemeral range
    (net.ipv4.ip_local_port_range, usually from 32768): bind(0) and outgoing connections never take such a port meanwhile, and
    giving each test file its own range keeps two files running at once from picking the same one."""
    import random
    import socket
    for p in random.sample(range(lo, hi), min(200, hi - lo)):
        s = socket.socket()
        try:
            s.bind(("127.0.0.1", p))
            return p
        except OSError:
            continue
        finally:
            s.close()
    raise RuntimeError(f"no free port in {lo}-{hi}")


def tmpdir(**kw):
    """tempfile.mkdtemp(**kw), removed when the process that made it exits (pass, fail or error); tests that made it unreadable chmod first."""
    d, pid = tempfile.mkdtemp(**kw), os.getpid()

    def rm():
        if os.getpid() == pid:
            subprocess.run(["chmod", "-R", "u+rwx", d], capture_output=True)
            shutil.rmtree(d, ignore_errors=True)
    atexit.register(rm)
    return d


def write(path, data=""):
    """Create a fixture file and its parents; text and binary contents use the same setup."""
    path = os.fspath(path)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "wb" if isinstance(data, bytes) else "w") as f:
        f.write(data)
    return path


def run(script, *args, **kw):
    """Python script with args in a child process, text output captured -> CompletedProcess; kw goes to subprocess.run."""
    return subprocess.run([sys.executable, script, *args], capture_output=True, text=True, **kw)


def capture(fn, *args, encoding="utf-8", combined=False, exit_code=False):
    """fn(*args) with stdout (a byte buffer, text written as encoding) and stderr captured -> (its result, stdout, stderr)."""
    import contextlib
    import io
    raw, err = io.BytesIO(), io.StringIO()
    out = io.TextIOWrapper(raw, encoding=encoding)
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out if combined else err):
        try:
            rc = fn(*args)
        except SystemExit as e:
            if not exit_code:
                raise
            rc = e.code
    out.flush()
    return rc, raw.getvalue().decode(), err.getvalue()


def tar_bytes(members, mode):
    """Fake archive from ordered (path, contents) pairs; ('link', target) makes a symlink."""
    import io
    import tarfile
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode=mode) as t:
        for name, data in members:
            info = tarfile.TarInfo(name)
            if isinstance(data, tuple):
                info.type, info.linkname = tarfile.SYMTYPE, data[1]
                t.addfile(info)
            else:
                data = data.encode() if isinstance(data, str) else data
                info.size, info.mode = len(data), 0o755
                t.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def site_op(what, root, data=None, env=None, **kw):
    """One site_ops.py operation run locally on root, as relay_remote.op runs it -> (exit code, @@JSON result, stderr)."""
    import json
    if os.path.dirname(FIX) not in sys.path:
        sys.path.insert(0, os.path.dirname(FIX))
    import spec
    r = run(os.path.join(os.path.dirname(FIX), "site_ops.py"), what, input=json.dumps(data),
            env=dict(os.environ, TASKQ_ROOT=root, **(env or {})), **kw)
    return r.returncode, spec.json_in(r.stdout), r.stderr


def store_bundle(root, plugins=(), config=None):
    """Hand-built bundle for running store operations (site_ops.py) for real: scripts/taskq in root (the store's expanded root)
    /code/current links to this core, and .taskq.toml points at config (default TASKQ_CONFIG) and PLUGINS plus plugins (hub-only
    variables are stripped when running locally, config is read from the bundle only); the bundle runs with python3 from PATH.
    Later calls only rewrite .taskq.toml."""
    import json
    if os.path.dirname(FIX) not in sys.path:
        sys.path.insert(0, os.path.dirname(FIX))
    import proto
    cur = os.path.join(root, proto.ROOT["current"])
    core = os.path.join(cur, proto.BUNDLE_CORE)
    if not os.path.lexists(core):
        os.makedirs(os.path.dirname(core), exist_ok=True)
        os.symlink(os.path.dirname(os.path.dirname(FIX)), core)
    with open(os.path.join(cur, ".taskq.toml"), "w", encoding="utf-8") as f:
        f.write(f"config = {json.dumps(config or os.environ.get('TASKQ_CONFIG') or CONFIG)}\nplugins = {json.dumps([PLUGINS, *plugins])}\n")


# Experiment tables with errors (exp_tables(BAD_TABLES)): one that cannot be imported, and one whose entries each have a different
# problem next to a fine one: xa's first step names {frg} in cmd (xa2 comes after it), xb is fine, xc's output names {modl} (xd reads
# that output), xe has an unknown field, two experiments have the id xg, xh and xi make the same task name, FINAL step xfin has no cmd.
BAD_TABLES = dict(broken="EXPERIMENTS = [\n", extra='''
def st(name, out, inputs, cmd="true", **kw):
    return dict(name=name, env="base", device="cpu", cmd=cmd, out=out, done="ok.txt", inputs=inputs, **kw)


CK = "results/{model}/frag_{frag}/final.ckpt"
EXPERIMENTS = [
    dict(id="xa", recipe="toy", params=dict(ds="X1"), each=dict(frag=["0"]),
         after=[st("xa1", "x/{model}/a1", [CK], cmd="run {frg}"), st("xa2", "x/{model}/a2", ["x/{model}/a1"])]),
    dict(id="xb", recipe="toy", params=dict(ds="X2"), each=dict(frag=["0"]), after=[st("xb1", "x/{model}/b1", [CK])]),
    dict(id="xc", recipe="toy", params=dict(ds="X3"), each=dict(frag=["0"]), after=[st("xc1", "x/{modl}/c1", [CK])]),
    dict(id="xd", recipe="toy", params=dict(ds="X4"), each=dict(frag=["0"]), after=[st("xd1", "x/{model}/d1", ["x/X3/V_save__PlanM__full/c1"])]),
    dict(id="xe", recipe="toy", params=dict(ds="X5", frag="0"), nicee=1),
    dict(id="xg", recipe="toy", params=dict(ds="X6", frag="0")),
    dict(id="xg", recipe="toy", params=dict(ds="X7", frag="0")),
    dict(id="xh", recipe="toy", params=dict(ds="X8", frag="0")),
    dict(id="xi", recipe="toy", params=dict(ds="X8", frag="0")),
]
FINAL = [dict(name="xfin", env="base", out="x/fin", done="ok.txt")]
''')


def exp_tables(more):
    """The test experiment table (exps/demo, linked) plus more tables {dir name: module source} in a temp dir -> the glob that
    reads them all (absolute, so the experiments setting can be it)."""
    d = tmpdir(prefix="exps-")
    for name, src in dict(more, demo=None).items():
        os.makedirs(os.path.join(d, name))
        p = os.path.join(d, name, "experiments.py")
        if src is None:
            os.symlink(os.path.join(EXPS, "demo", "experiments.py"), p)
        else:
            with open(p, "w", encoding="utf-8") as f:
                f.write(src)
    return os.path.join(d, "*", "experiments.py")


_TABLES = {}


def read_tables(pat):
    """In this process, experiments.py reads the experiment tables matching pat from now on (its cache cleared); pat None -> the
    test table again."""
    import cfg
    import experiments
    s = cfg.settings()
    _TABLES.setdefault("experiments", s["experiments"])
    s["experiments"] = _TABLES["experiments"] if pat is None else pat
    experiments._cache.clear()


def project_reading(pat):
    """A copy of this project dir whose .taskq.toml reads the experiment tables matching pat (for commands run as child processes:
    set TASKQ_PROJECT to it)."""
    import json
    d = os.path.join(tmpdir(prefix="project-"), "testdata")
    os.makedirs(d)
    with open(os.path.join(FIX, ".taskq.toml"), encoding="utf-8") as f:
        text = f.read()
    old = 'experiments = "exps/*/experiments.py"\n'
    assert old in text, ".taskq.toml no longer names the test experiment table this way"
    text = text.replace(old, f"experiments = {json.dumps(pat)}\n")
    with open(os.path.join(d, ".taskq.toml"), "w", encoding="utf-8") as f:
        f.write(text)
    for n in os.listdir(FIX):
        if n != ".taskq.toml":
            os.symlink(os.path.join(FIX, n), os.path.join(d, n))
    return d


def dead_pid():
    """pid of a finished, reaped child (os.kill(pid, 0) raises ProcessLookupError). Do not use a "probably unused" number such as
    999999: some sandboxes raise PermissionError for pids they cannot see, which POSIX treats as "process exists"."""
    p = subprocess.Popen(["true"])
    p.wait()
    return p.pid


if __name__ == "__main__" and sys.argv[1:2] == ["path"]:  # used by fixture.sh
    print(guard_path(sys.argv[2] if len(sys.argv) > 2 else os.environ.get("PATH", "")))

#!/usr/bin/env python3
"""Tests for relay_bundle.py: taking files, secrets, bundle contents and worker zipapp, bundle name,
a full run of taskq.py and site_ops.py from the bundle, and the bundled worker running a few test_worker*.sh cases.
Bundles are built from the worktree (commit=None) into a temp root; site settings come from testdata/. Commands in the bundle do not get the local TASKQ_CONFIG or TASKQ_PLUGINS: config and plugins
come from the bundle's .taskq.toml, TASKQ_MACHINE says which machine it is and TASKQ_ROOT gives the root.
    python3 queue/test_relay_bundle.py
"""
import ast
import json
import os
import re
import shutil
import subprocess
import sys
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
from testdata import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import cfg  # noqa: E402
REPO = cfg.REPO  # project repo root
QR = cfg.rel("queue")  # queue/ under the repo root (scripts/taskq/queue when nested, queue in a standalone checkout)
BQ = cfg.bundle_rel("queue")  # queue/ of the scheduler code in a bundle (always scripts/taskq/queue)

cfg.use_config()
import proto  # noqa: E402
import relay_bundle as B  # noqa: E402
import spec as S  # noqa: E402

NAME = "site-slurm2"
STEP = f"{BQ}/testdata/bin/step.sh"  # must stay outside the bundle
DROP = ("TASKQ_DATA", "TASKQ_DIR", "TASKQ_MACHINE", "TASKQ_CONFIG", "TASKQ_PLUGINS", "TASKQ_ROOT", "TASKQ_STATE", "TASKQ_DB")


ok = fixture.passed


def bare_env(**kw):
    """Environment for commands in the bundle: drop local config, queue and data dir (the bundle finds config and plugins via
    its own .taskq.toml)."""
    e = {k: v for k, v in os.environ.items() if k not in DROP}
    e.update(kw)
    return e


def run(cmd, env=None, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, env=bare_env(**(env or {})), **kw)


def test_source_files_from_commit():
    files = B.source_files("HEAD")
    assert set(files) == B.RUNTIME_B and STEP not in files
    (_, mode, oid, _, repo, _), = B._entries("HEAD", ["queue/worker_start.sh"], CORE)
    head = subprocess.run(["git", "-C", repo, "cat-file", "blob", oid], capture_output=True).stdout
    assert head and files[f"{BQ}/worker_start.sh"] == (head, mode == "100755")
    ok("the core commit contributes exactly the worker runtime with its executable bits")


def test_source_files_submodule(T):
    """Nested and external core checkouts ship identical runtime files, regardless of project submodules."""
    env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
    BC = B.BC

    def g(*a, cwd):
        return subprocess.run(["git", "-c", "protocol.file.allow=always", *a], cwd=cwd, env=env, check=True,
                              capture_output=True, text=True).stdout.strip()

    def put(d, files):
        for f, body, exe in files:
            os.makedirs(os.path.dirname(os.path.join(d, f)), exist_ok=True)
            with open(os.path.join(d, f), "w") as fh:
                fh.write(body)
            os.chmod(os.path.join(d, f), 0o755 if exe else 0o644)

    core, lib, sup, flat = (os.path.join(T, "sub", x) for x in ("core", "lib", "sup", "flat"))
    for d, files in ((core, (("q/a.sh", "echo a\n", True), ("q/b.py", "B = 1\n", False), ("big.json", "x" * 10, False),
                             ("q/hub_only.py", "", False))),
                     (lib, (("l.py", "L = 1\n", False),))):
        os.makedirs(d)
        g("init", "-q", "-b", "main", cwd=d)
        put(d, files)
        g("add", "-A", cwd=d)
        g("commit", "-qm", "c", cwd=d)
    proj = (("cfg/m.py", "M = 2\n", False), ("x/y.py", "Y = 3\n", False), ("other/c.py", "", False),
            ("scripts/queue/worker_start.sh", "echo old\n", True))
    for d in (sup, flat):
        os.makedirs(d)
        g("init", "-q", "-b", "main", cwd=d)
        put(d, proj)
        g("submodule", "add", "-q", lib, "x/lib", cwd=d)
    g("submodule", "add", "-q", core, BC, cwd=sup)
    for d in (sup, flat):
        g("add", "-A", cwd=d)
        g("commit", "-qm", "p", cwd=d)
    emb = os.path.join(sup, BC)
    put(emb, (("q/b.py", "B = 2\n", False),))  # new commit in the core checkout, project repo not repinned: take the core HEAD
    g("commit", "-qam", "c2", cwd=emb)
    put(emb, (("q/a.sh", "echo wd\n", True),))  # uncommitted in the core worktree: read only with commit=None
    put(core, (("q/b.py", "B = 2\n", False),))
    g("commit", "-qam", "c2", cwd=core)
    put(core, (("q/a.sh", "echo wd\n", True),))
    saved = B.REPO, B.CORE, B.RUNTIME, B.RUNTIME_B
    try:
        B.RUNTIME = ("q/a.sh", "q/b.py", "big.json")
        B.RUNTIME_B = frozenset(f"{BC}/{f}" for f in B.RUNTIME)
        got = {}
        for way, repo, c in (("nested", sup, emb), ("outside", flat, core)):
            B.REPO, B.CORE = repo, c
            got[way] = (B.source_files("HEAD"), B.source_files(None), B.read("HEAD", "x/y.py"), B.core_version("HEAD"))
    finally:
        B.REPO, B.CORE, B.RUNTIME, B.RUNTIME_B = saved
    files, wd, y, ver = got["nested"]
    assert sorted(files) == [f"{BC}/big.json", f"{BC}/q/a.sh", f"{BC}/q/b.py"], sorted(files)
    assert files[f"{BC}/q/b.py"] == (b"B = 2\n", False) and files[f"{BC}/q/a.sh"] == (b"echo a\n", True), files
    assert wd[f"{BC}/q/a.sh"] == (b"echo wd\n", True) and sorted(wd) == sorted(files), wd
    assert y == "Y = 3\n" and re.fullmatch(r"[0-9a-f]{7,}", ver)
    files2, wd2, _, _ = got["outside"]
    assert files == files2 and wd == wd2
    ok("only the runtime is taken from the core HEAD, even for a nested core and unrelated project submodules")


def test_settings_from_commit(T):
    assert not B.own_project()
    d = os.path.join(T, "rules")
    os.makedirs(d)
    env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
    pf = os.path.join(d, B.PROJECT_FILE)
    with open(pf, "w") as f:
        f.write('name = "committed"\n\n[auto]\nadvance = false\n')
    for a in (("init", "-q", "-b", "main"), ("add", "-A"), ("commit", "-qm", "c")):
        subprocess.run(["git", *a], cwd=d, env=env, check=True, capture_output=True)
    with open(pf, "w") as f:
        f.write('name = "changed"\n')
    saved, proj = B.REPO, os.environ["TASKQ_PROJECT"]
    B.REPO, os.environ["TASKQ_PROJECT"] = d, d
    try:
        assert B.own_project()
        text = B.project_file("HEAD")
    finally:
        B.REPO, os.environ["TASKQ_PROJECT"] = saved, proj
    pj = cfg._project()
    assert pj.loads(text) == {"name": "committed", "auto": {"advance": False}}, text
    ok("project settings come from the selected commit")


def test_secrets():
    sk = "-----BEGIN OPENSSH " + "PRIVATE KEY-----"
    tok = "ghp_" + "a1" * 18
    assert B.secret_hits({"a.sh": ("x\n" + sk + "\n", False), "b.py": (f"T = '{tok}'", False), "c.py": ("ok = 'ghp_short'", False)}) \
        == [("a.sh", 2, sk[:12]), ("b.py", 1, tok[:12])]
    saved = B.source_files
    B.source_files = lambda *a: dict(saved(*a), **{"scripts/x.sh": (f"echo {tok}".encode(), False)})
    try:
        B.contents(None)
        raise AssertionError("a secret should fail")
    except B.BundleError as e:
        assert "scripts/x.sh:1" in str(e) and tok not in str(e), e
    finally:
        B.source_files = saved
    ok("secrets: private keys and GitHub tokens fail (the error omits the whole secret); short look-alikes do not")
    # each kind of key the scan knows, written out the way it shows up in code (built from parts: no file holds a whole look-alike)
    hx, mixed = "0123456789abcdef" * 2 + "01234567", "AbCdEfGhIjKlMnOpQrStUvWxYz" * 3
    found = {
        "Hugging Face token": "HF_TOKEN = '" + "hf_" + mixed[:34] + "'",
        "Hugging Face org token": "tok = " + "api_" + "org_" + mixed[:34],
        "W&B key in the env": "export " + "WANDB" + "_API_KEY=" + hx,
        "W&B key in os.environ": "os.environ[\"" + "WANDB" + "_API_KEY\"] = \"" + hx + "\"",
        "W&B key in YAML": "wandb" + "_api_key: " + hx,
        "W&B local key": "WANDB" + "_API_KEY=local-" + hx,
        "W&B login": "wandb." + "login(key='" + hx + "')",
        "W&B netrc": "machine api." + "wandb.ai login user password " + hx,
        "GitHub fine-grained token": "t = " + "github_" + "pat_" + "A1" * 41,
        "GitLab token": "t = " + "glpat-" + "x1Y2" * 5,
        "AWS secret key": "aws_secret" + "_access_key = " + ("aB3/" * 10),
        "Slack webhook": "https://hooks." + "slack.com/services/T0123ABCD/B0123ABCD/" + mixed[:24],
        "Discord webhook": "https://discord" + ".com/api/webhooks/123456789012345678/" + mixed[:68],
        "Telegram bot token": "BOT = '" + "123456789:AA" + mixed[:33] + "'",
        "Google OAuth client secret": "GOCSPX-" + mixed[:28],
        "npm token": "//registry.npmjs.org/:_authToken=" + "npm_" + mixed[:36],
        "PyPI token": "password = " + "pypi-AgEI" + "cHlwaS5vcmc" + mixed[:60],
        "Stripe live key": "STRIPE = '" + "sk_" + "live_" + mixed[:30] + "'",
    }
    missed = [k for k, v in found.items() if not B.secret_hits({"x.py": (v, False)})]
    assert not missed, missed
    fine = ["from huggingface_hub import hf_hub_download", "hf_" + "token = os.environ['HF_TOKEN']", "commit = '" + hx + "'",
            "wandb.init(project='demo', id='" + hx + "')", "WANDB" + "_API_KEY=${WANDB_API_KEY}", "key = os.environ.get('WANDB" + "_API_KEY')",
            "wandb." + "login(key=os.environ['WANDB_API_KEY'])", "def npm_install_dependencies_for_frontend_build(): pass",
            "sk_live = False", "glpat = None", "t = '12:30'"]
    loud = [x for x in fine if B.secret_hits({"x.py": (x, False)})]
    assert not loud, loud
    ok("secrets: Hugging Face, W&B (keys next to their name, login, netrc), GitLab, AWS secret, Slack/Discord webhooks, Telegram, "
       "Google OAuth, npm, PyPI, Stripe keys fail; ordinary code with the same names or a bare 40-hex commit does not")


def test_bundle(T):
    R = os.path.join(T, "R")
    bid, path = B.build(None, out=os.path.join(R, "code"))
    assert path == os.path.join(R, "code", bid) and re.fullmatch(r"[0-9a-f]{16}", bid), bid
    bid2, path2 = B.build(None, out=os.path.join(R, "code"))
    assert (bid2, path2) == (bid, path)
    assert not [n for n in os.listdir(os.path.join(R, "code")) if n.startswith(".")]
    ok("build: the name is a 16-char content hash; the same content reuses the bundle and leaves no temp dir")

    files, links = set(), []
    for d, ds, fs in os.walk(path):
        links += [os.path.join(d, x) for x in ds + fs if os.path.islink(os.path.join(d, x))]
        files |= {os.path.relpath(os.path.join(d, f), path) for f in fs}
    want = B.contents(None)
    app, entry = f"{BQ}/worker.pyz", f"{BQ}/consume.py"
    shipped = {k: (open(os.path.join(path, k), "rb").read(), os.access(os.path.join(path, k), os.X_OK)) for k in files}
    assert bid == B.bundle_id(shipped) == B.bundle_id(want)
    ok("the deployed zip and launcher bytes contribute to the bundle ID")
    src = B.source_files(None)
    packed = {k for k in src if k.startswith(f"{BQ}/consumers/") or k == entry}
    assert files == set(want) and not links
    with zipfile.ZipFile(os.path.join(path, app)) as z:
        assert {n: z.read(n) for n in z.namelist()} == {
            "__main__.py" if k == entry else k[len(BQ)+1:]: src[k][0] for k in packed}
    for f in (app, entry):
        argv = [*(["python3"] if f == entry else []), os.path.join(path, f)]
        assert run([*argv, "--selftest"]).returncode == 2
        got = run([*argv, "--dry-read", str(os.getpid())], input="{}")
        assert got.returncode == 0 and "error" in json.loads(got.stdout), got
    for f in B.RUNTIME:
        if os.path.isfile(os.path.join(CORE, f)):
            assert f"{B.BC}/{f}" in files | packed, f"{f} is not in the bundle (not tracked by git?)"
    for f in (f"{BQ}/site_ops.py", f"{BQ}/schema.py", f"{BQ}/worker_start.sh",
              B.VERSION, B.PROJECT_FILE):
        assert f in files, f
    for f, (raw, exe) in src.items():
        if f in packed:
            continue
        assert open(os.path.join(path, f), "rb").read() == raw, f"{f} differs from the worktree"
        assert os.access(os.path.join(path, f), os.X_OK) == (exe or f.endswith(".sh")), f
    for f in ("machines.py",):
        assert open(os.path.join(path, B.conf_path(f)), "rb").read() == open(os.path.join(cfg.config_dir(), f), "rb").read(), f
    sha = subprocess.run(["git", "-C", CORE, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    assert open(os.path.join(path, B.VERSION)).read() == sha + "\n"
    plug = os.path.relpath(os.path.realpath(fixture.PLUGINS), os.path.realpath(REPO))
    toml = open(os.path.join(path, B.PROJECT_FILE)).read()
    conf = cfg._project().loads(toml)
    assert conf["config"] == B.conf_rel() and conf["plugins"] == [plug] and conf["name"] == "Demo" \
        and "state" not in conf, toml
    ok("bundle contents: worker zipapp with original sources and config, "
       "no symlinks or old entry points; all of RUNTIME is there (including site_ops.py); VERSION is the core commit; .taskq.toml records "
       "the config dir, plugin locations and non-default settings relative to the bundle root")
    return bid, path


def test_in_bundle(T, bid, path):
    """taskq.py, mtab.py and site_ops.py in the bundle: only TASKQ_MACHINE, TASKQ_ROOT and the bundle's .taskq.toml."""
    R = os.path.dirname(os.path.dirname(path))
    os.symlink(bid, os.path.join(R, "code", "current"))
    cur = os.path.join(R, "code", "current")
    os.makedirs(os.path.join(R, proto.ROOT["data"]))
    os.makedirs(os.path.join(R, "queue"))
    open(os.path.join(R, "queue", "tasks.jsonl"), "w").close()
    env = dict(TASKQ_ROOT=R, TASKQ_MACHINE=NAME)
    cli = ["python3", os.path.join(cur, cfg.bundle_rel("bin", "taskq"))]
    assert run(cli + ["pad", "room", "--help"], env).returncode == 0
    got = run(cli + ["path", "executor"], env)
    assert got.returncode == 0 and got.stdout.strip() == R, got
    got = run(cli + ["self", "layout"], env)
    assert got.returncode == 0 and got.stdout.strip(), got
    ok("account paths and migration preview work inside the executor bundle")

    mp = os.path.join(cur, cfg.bundle_rel("sites"), "mtab.py")
    assert run(["python3", mp, "whoami"], env).stdout.strip() == NAME
    assert NAME in run(["python3", mp, "names", "slurm"], env).stdout.split()
    got = run(["python3", mp, "get", ".", "no_such_field"], env)
    assert got.returncode == 1 and "Traceback" not in got.stderr and "no_such_field" in got.stderr, got
    ok("mtab.py in the bundle: reads the machine table as packaged, recognizes this machine by TASKQ_MACHINE; a missing field is explained with exit 1")

    from testdata.sample import step
    sp = json.dumps(S.sendable(step(dict(key="D999_abcdef/V_save/0", env="base", cmd="true", out="demo/test",
                                         done=["DONE"], vars={"SAMPLE": "task value"}))))
    own = {k: v for k, v in bare_env(TASKQ_ROOT=R).items() if k not in ("TASKQ_PROJECT", "TASKQ_REPO")}
    sh = {m: subprocess.run(["python3", os.path.join(cur, BQ, "spec.py"), "shell", "--stdin"], input=sp, capture_output=True, text=True,
                            env=dict(own, TASKQ_MACHINE=m)) for m in ("site-res", NAME)}
    assert all(r.returncode == 0 for r in sh.values()), sh
    assert all([s for s in r.stdout.splitlines() if s.startswith("export ")] == ["export SAMPLE='task value'"] for r in sh.values())
    ok("each executor exports the workspace step's declared variables")

    tq = ["python3", os.path.join(cur, BQ, "taskq.py")]

    def status():
        r = run(tq + ["status", "--json"], env)
        assert r.returncode == 0, r
        return json.loads(next(ln for ln in r.stdout.splitlines() if ln.startswith(proto.JSON_MARK))[len(proto.JSON_MARK):])
    key = "D999_abcdef/V_save/0@1"
    ops = os.path.join(cur, BQ, "site_ops.py")
    from testdata.sample import mounted_step
    sent = mounted_step(key)
    os.makedirs(os.path.join(R, "data", sent["out"]), exist_ok=True)
    fixture.delivered(R, sent["out"])
    def receive(action, spec=sent):
        args = dict(action=action, requests={key: dict(spec=spec, nice=0, proof="a"*64)})
        r = run(["python3", ops, *proto.site_args("queue")], env, input=json.dumps(args))
        assert not r.returncode, r
        return json.loads(r.stdout.split(proto.JSON_MARK)[-1])["rows"][key]["status"]
    assert receive("add") == "ok"
    st = status()
    assert st["version"] == proto.VERSION and [t["key"] for t in st["tasks"]] == [key] and st["tasks"][0]["state"] == "free", st
    assert st["tasks"][0]["spec"]["recipe"] == "ws" and st["tasks"][0]["exp"] is None
    r = run(tq + ["next", "--worker", "123", "--envs", "base", "--device", "gpu"], env)
    assert r.returncode == 0, r
    reply = json.loads(r.stdout)
    assert reply["key"] == key and "D999_abcdef" in json.dumps(reply["spec"]), reply
    assert os.listdir(os.path.join(R, "queue", "claims"))
    original = open(os.path.join(R, "queue", "tasks.jsonl"), "rb").read()
    assert receive("verify") == "ok"
    assert receive("verify", dict(sent, cmd="false")) == "refused"
    assert open(os.path.join(R, "queue", "tasks.jsonl"), "rb").read() == original
    assert run(tq + ["next", "--worker", "124", "--envs", "base", "--device", "gpu"], env).returncode == 10
    assert run(tq + ["beat", "--worker", "123", key], env).returncode == proto.EXIT["refused"]
    assert run(tq + ["beat", "--worker", "123", "--token", "-", key], env, input=reply["token"] + "\n").returncode == 0
    assert run(tq + ["stop", key], env).returncode == 0
    assert os.path.exists(os.path.join(R, "queue", "stopped", key.replace("/", "__")))
    assert status()["tasks"][0]["state"] == "stopped"
    assert run(tq + ["release", "--worker", "123", "--token", "-", key], env, input=reply["token"] + "\n").returncode == 0
    assert run(tq + ["resume", key], env).returncode == 0
    assert run(tq + ["remove", key], env).returncode == 0
    assert receive("verify") == "absent"
    assert not open(os.path.join(R, "queue", "tasks.jsonl")).read().strip()
    assert status()["enabled"] is True
    ok("taskq.py in the bundle: receive frozen step → status --json → next (0; claiming again gives 10) → beat → stop → release → "
       "resume → remove; the queue is under TASKQ_ROOT/queue/")

    ops = os.path.join(cur, BQ, "site_ops.py")

    def op(what, data, **kw):
        r = run(["python3", ops, *proto.site_args(what)], dict(env, **kw), input=json.dumps(data))
        out = [ln for ln in r.stdout.splitlines() if ln.startswith(proto.JSON_MARK)]
        return r.returncode, json.loads(out[-1][len(proto.JSON_MARK):]) if out else None, r.stderr
    rc, st, err = op("status", {})
    assert rc == 0 and st["bundle"] == bid and st["taskq"]["tasks"] == [], (rc, err[-2000:])
    switch = """import os, site_ops, sys
os.unlink('current')
os.symlink('other', 'current')
assert site_ops.executing_bundle() == sys.argv[1]
"""
    try:
        r = run(["python3", "-c", f"import sys; sys.path.insert(0, 'current/{BQ}')\n" + switch, bid], env, cwd=os.path.dirname(cur))
        assert r.returncode == 0, r
    finally:
        os.unlink(cur)
        os.symlink(bid, cur)
    ok("a concurrent switch of current cannot relabel the executing bundle")
    assert op("states", {})[:2] == (0, {})
    D = os.path.join(T, "store_data")
    os.makedirs(D)
    sp = step(dict(key="D999_abcdef/V_save/0",env="base",cmd="true",out="demo/test",done=["DONE"]))
    sto = dict(TASKQ_MACHINE="hub")
    rc, got, err = op("collect", dict(data=D, specs=[sp]), **sto)
    assert rc == 0 and "tasks" in got, (rc, got, err[-2000:])
    import ws
    sp.update(ws=D, out=ws.mounted_copy(key), key=key)
    sp["params"]["mounted"]["mounts"] = [dict(mode="ro", source=D + "-missing/dataset.json", target="data")]
    rc, got, err = op("inventory", dict(data=D, spec=sp), **sto)
    assert rc != 0 and "dataset.json" in err and not re.search(r"ModuleNotFoundError|ImportError", err), err[-2000:]
    ok("bundled executor status and states, store collect and mounted export")


HUB_ONLY = ("check", "machine_name", "db", "envs", "events", "hubstate", "intents", "problems", "reasons", "refill", "relay", "relay_bundle", "relay_remote", "relay_store", "relay_transfer",
            "summary", "switches", "taskstate", "web")


def test_runtime_imports():
    mods = {}
    for d in ("queue", "queue/consumers", "sites", "sync", "monitor"):
        for f in os.listdir(os.path.join(CORE, d)):
            if f.endswith(".py") and not f.startswith("test_"):
                mods.setdefault(f[:-3], set()).add(f"{d}/{f}")
    bad = []
    for f in B.RUNTIME:
        p = os.path.join(CORE, f)
        if not (f.endswith(".py") or f.startswith("bin/")) or not os.path.isfile(p):
            continue
        for n in ast.walk(ast.parse(open(p).read())):
            if isinstance(n, ast.Import):
                names = [a.name for a in n.names]
            elif isinstance(n, ast.ImportFrom) and n.module and not n.level:
                names = [n.module]
            else:
                continue
            for m in (x.split(".")[0] for x in names):
                if m in mods and not mods[m] & set(B.RUNTIME) and m not in HUB_ONLY:
                    bad.append(f"{f}:{n.lineno} imports {m}")
    assert not bad, bad
    ok("bundle contents: every core module a bundled file imports (at any depth) is in RUNTIME, except the hub-only ones it imports "
       "only on hub paths (HUB_ONLY)")


def test_scope_and_id(T):
    src = B.source_files(None)
    files = B.contents(None)
    bid = B.bundle_id(files)
    assert set(src) == B.RUNTIME_B
    for f in (f"{BQ}/relay.py", f"{BQ}/test_relay_bundle.py", STEP, f"{QR}/testdata/fixture.py"):
        assert f not in files, f
    ok("hub-only files, project scripts and test fixtures stay out of the runtime")

    def id_with(change):
        f = dict(files)
        change(f)
        return B.bundle_id(f)

    def edit(path):
        return lambda f: f.__setitem__(path, (f[path][0] + "\n# x\n", f[path][1]))
    assert id_with(lambda f: None) == bid
    assert id_with(edit(f"{BQ}/run_task.sh")) != bid
    assert id_with(edit(B.conf_path("machines.py"))) != bid, "config is included as is: a change changes the bundle"
    assert id_with(lambda f: f.__setitem__(f"{BQ}/run_task.sh", (f[f"{BQ}/run_task.sh"][0], False))) != bid
    assert id_with(lambda f: f.__setitem__(B.VERSION, ("0000000\n", False))) == bid, "the core commit is not part of the bundle name"
    ok("bundle name: content only (16 chars); changing run_task.sh used by executors, config or the executable bit changes it; changing the core commit (VERSION) does not")


WORKER_CASES = {"test_worker.sh": "1", "test_worker_stop.sh": "3 4b", "test_worker_code.sh": "6e"}
KEEP_FIXTURE = ("test_worker_code.sh",)  # 6e builds two more bundles from the core (without .taskq.toml) and finds config and plugins through TASKQ_CONFIG and TASKQ_PLUGINS set by fixture.sh


def checks_in(text, ids):
    """Number of checks in the want <case> blocks of a test file."""
    blocks = dict(re.findall(r"^if want (\S+); then\n(.*?)^fi$", text, re.M | re.S))
    assert set(ids.split()) <= set(blocks), ids
    return sum(len(re.findall(r"^check ", blocks[i], re.M)) for i in ids.split())


def test_worker_in_bundle(T):
    """The bundled worker_start.sh, consume.py, run_task.sh and taskq.py run a few test_worker*.sh cases:
    Slurm job invocation, claim, run, release (1), release on a stop signal (3), CPU worker (4b), bundle switch (6e), enough to
    show that config as packaged, .taskq.toml, taskq.py invocation and bundles all work; other cases test worker logic unrelated
    to bundling and run those files separately. Three files run at once."""
    R = os.path.join(T, "R2")
    _, path = B.build(None, out=os.path.join(R, "code"))
    # Test case 1 needs two slots. Bundled workers read the packaged table even with a stray TASKQ_CONFIG.
    with open(os.path.join(path, B.conf_path("machines.py")), "a") as f:
        f.write('\nfor _job in MACHINES["site-slurm"]["jobs"].values():\n    _job["slots"] = 2\n')
    # The worker catches import errors and silently falls back to one slot. Test the packaged table directly.
    probe = "import sys; sys.path.insert(0, sys.argv[1]); import mtab; print(mtab.workers(mtab.whoami(), 'gpu')[0]['slots'])"
    r = run(["python3", "-I", "-c", probe, os.path.join(path, cfg.bundle_rel("sites"))],
            dict(TASKQ_ROOT=R, TASKQ_MACHINE="site-slurm"))
    assert r.returncode == 0 and r.stdout.strip() == "2", r
    fake = os.path.join(path, os.path.dirname(B.conf_rel()))  # FAKE from the bundle machine table (testdata/)
    # Install the test harness only after checking the actual deployed bundle.
    shutil.copytree(fixture.FIX, os.path.join(path, BQ, "testdata"), dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(os.path.join(fixture.FIX, "venv"), os.path.join(fake, "venv"), dirs_exist_ok=True)
    fx ='source "$HERE/testdata/fixture.sh"'
    bare = 'PATH=$(python3 "$HERE/testdata/fixture.py" path "$PATH") || exit 1; export PATH'  # no TASKQ_CONFIG or TASKQ_PLUGINS
    procs = {}
    for name, ids in WORKER_CASES.items():
        test = open(os.path.join(HERE, name)).read()
        assert fx in test, name
        dst = os.path.join(path, BQ, "in_bundle_" + name)
        with open(dst, "w") as f:
            f.write(test if name in KEEP_FIXTURE else test.replace(fx, bare))
        p = subprocess.Popen(["bash", dst], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                             env=bare_env(WORKER_TEST_ONLY=ids))
        procs[name] = (checks_in(test, ids), p)
    total = 0
    for name, (want, p) in procs.items():
        out, err = p.communicate(timeout=900)
        got = out.count("PASS:")
        assert p.returncode == 0 and "all passed" in out and not [ln for ln in out.splitlines() if ln.startswith("FAIL:")] and got == want, \
            f"{name}: {got}/{want}\n" + out[-3000:] + err[-2000:]
        total += got
    ok(f"the bundled worker ran a few test_worker*.sh cases ({', '.join(f'{n} {i}' for n, i in WORKER_CASES.items())}): all {total} passed")


def test_prune(T):
    """Bundles on the hub: keep keep (used by executors or held by the gate) and the newest proto.CODE_KEEP; remove half-built
    temp dirs after a day."""
    import time
    out = os.path.join(T, "prune")
    now = time.time()
    names = [f"b{i}" for i in range(proto.CODE_KEEP + 3)]  # b0 is newest
    for i, d in enumerate(names + [".tmp_old", ".tmp_new"]):
        os.makedirs(os.path.join(out, d))
        t = now - 3 * 86400 if d == ".tmp_old" else now - 60 if d == ".tmp_new" else now - 3600 * i
        os.utime(os.path.join(out, d), (t, t))
    gone = B.prune({names[-1]}, out)
    left = set(os.listdir(out))
    assert sorted(gone) == sorted(names[proto.CODE_KEEP:-1]) and left == set(names[:proto.CODE_KEEP]) | {names[-1], ".tmp_new"}, (gone, left)
    ok(f"bundles on the hub: keep ones in use and the newest {proto.CODE_KEEP}, remove the rest; remove half-built temp dirs after a day")


def test_deploy(path):
    import relay
    active = dict(since=123, state="claimed")
    assert relay.claim_times({"taskq": {"tasks": [active, dict(state="free")]}}) == [123]
    for row in (dict(state="done", worker_held=True), dict(state="claimed"), dict(worker=1),
                dict(control_error=True), dict(active, claim_confirmed=False),
                *(dict(active, since=t) for t in (None, -1, True, float("nan"), "123"))):
        assert relay.claim_times({"taskq": {"tasks": [active, row]}}) is None, row
    ok("one uncertain lease protects every previous runtime, including a finished task still held by its worker")
    archive = relay.bundle_archive(path)
    assert archive[0] and relay.bundle_archive(path) is archive
    ok("all sites reuse the archive and digest of the same runtime")


def main():
    T = fixture.tmpdir(prefix="test_relay_bundle.")
    try:
        test_source_files_from_commit()
        test_settings_from_commit(T)
        test_secrets()
        test_runtime_imports()
        test_source_files_submodule(T)
        bid, path = test_bundle(T)
        test_deploy(path)
        test_in_bundle(T, bid, path)
        test_scope_and_id(T)
        test_worker_in_bundle(T)
        test_prune(T)
    except BaseException:
        print(f"failed (files in {T})")
        raise
    shutil.rmtree(T)
    print("all passed")


if __name__ == "__main__":
    main()

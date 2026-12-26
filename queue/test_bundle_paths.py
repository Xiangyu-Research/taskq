#!/usr/bin/env python3
"""Where the core sits and paths in commands: commands sent to executors and the store (site_ops.py ops, the
sbatch and worker_start.sh for Slurm jobs, the resident worker's job) use only the bundle's fixed location proto.BUNDLE_CORE and
no ..; the hub's jobs (relay.py stage / fetch) use the core's absolute path with the same filenames.
Run once per install layout:
  embedded (<repo>/scripts/taskq, this layout built from a symlink), a standalone checkout (the repo is the core), and the core
  outside the repo (TASKQ_REPO points elsewhere).
"""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))


def child():
    from testdata import fixture
    fixture.use()
    sys.path.insert(0, HERE)
    import cfg
    cfg.use_config()
    import proto
    import relay
    import relay_remote as RM
    sys.path.insert(0, os.path.join(cfg.CORE, "sites"))
    import mtab as M
    import resident as RS
    assert os.path.dirname(cfg.__file__) == HERE, (cfg.__file__, HERE)
    BC = proto.BUNDLE_CORE
    remote = {}

    got = []
    keep = RM.C.argv_on, RM.C.run
    RM.C.argv_on = lambda name, cmd, timeout=300: got.append(cmd) or ["true"]
    RM.C.run = lambda *a, **kw: (0, proto.JSON_MARK + "1", "")
    try:
        assert RM.op("site-slurm", "states") == 1
        RM.store_op("done", dict(items={}))
        assert RM.edit("site-res", "stop", "k", added=1).status == "unknown"
    finally:
        RM.C.argv_on, RM.C.run = keep
    remote["site_ops"], remote["store site_ops"], remote["queue edit"] = got
    assert got[-1].endswith("site_ops.py queue workspace-10")
    assert all(f"{BC}/queue/site_ops.py" in c and f"/{proto.ROOT['current']} &&" in c for c in got), got

    got = []
    keep = RM.C.run_on
    RM.C.run_on = lambda name, cmd, **kw: got.append(cmd) or (0, "123\n", "")
    try:
        relay.submit("site-slurm", [("normal", "1:00:00", 1, "gpu")])
    finally:
        RM.C.run_on = keep
    remote["submit GPU job"], = got
    cur = f'"$R"/{proto.ROOT["current"]}'
    assert f"{cur}/{BC}/queue/worker.sbatch {cur}/{BC}/queue/worker_start.sh" in got[0], got
    remote["resident worker"] = RS.worker_cmd("site-res", M.workers("site-res")[0])
    assert f"{BC}/queue/worker_start.sh" in remote["resident worker"] and f"{BC}/queue/jobs.py start" in remote["resident worker"]
    for what, text in remote.items():
        assert ".." not in text, (what, text)

    hubq = []
    acts = [dict(op="stage", key="k/1", nice=0), dict(op="fetch", key="k/2")]
    relay.execute("site-res", acts, {}, run_add=lambda *a, **kw: hubq.append(a[2]) or 1)
    rp = cfg.local("queue", "relay.py")
    assert len(hubq) == 2 and f"python3 -u {rp} stage site-res" in hubq[0] and f"python3 -u {rp} fetch site-res" in hubq[1], hubq
    assert os.path.isabs(rp) and os.path.isfile(rp) and ".." not in rp, rp
    print(f"PASS:{cfg.CORE_REL}: commands sent to executors and the store (site_ops.py, job submission, resident worker) use only {BC}/... and no ..; "
          "hub jobs use the core's absolute path")


def child_conf(site):
    """The config dir outside the repo (a site settings dir): machines.py and env files go into the bundle under conf_rel(), its state
    files and other dirs do not, and the bundle's .taskq.toml names that place even when the repo's own names none."""
    import shutil
    from testdata import fixture
    fixture.use()
    shutil.copytree(fixture.CONFIG, site, ignore=shutil.ignore_patterns("__pycache__"))
    put = {"specs/base.yml": "python: \"3.11\"\n", "specs/base.check.py": "print(1)\n", "specs/base.cu12.lock.json": "{}\n",
           "specs/extra/req.txt": "numpy\n", "live.json": "{}\n", "ntfy_topic": "t\n", "agent-hub.clock.json": "{}\n",
           "notes/check.md": "rules\n", "old/x.py": "X = 1\n", "secrets.py": "SECRET = 1\n", "specs/notes.json": "{}\n"}
    for f, text in put.items():
        os.makedirs(os.path.dirname(os.path.join(site, f)), exist_ok=True)
        with open(os.path.join(site, f), "w") as fh:
            fh.write(text)
    os.environ["TASKQ_CONFIG"] = site
    sys.path.insert(0, HERE)
    import cfg
    cfg.use_config()
    import relay_bundle as B
    assert not B.config_in_repo() and B.conf_rel() == "config", B.conf_rel()
    files = B.contents(None)
    spec = {f for f in put if f.startswith("specs/base.")}
    got = {f[len("config/"):] for f in files if f.startswith("config/")}
    want = {"machines.py"} | {f"specs/{f}" for f in os.listdir(os.path.join(site, "specs"))
                              if f.endswith((".yml", ".check.py", ".lock.json"))}
    assert spec <= want and "live.json" not in want, want
    assert got == want, sorted(got ^ want)
    assert all(files["config/" + f][0] == put[f] for f in spec)
    conf = cfg._project().loads(files[B.PROJECT_FILE][0])
    assert conf["config"] == "config", conf
    keep = B.own_project, B.project_file
    B.own_project, B.project_file = (lambda: True), (lambda c: 'plugins = ["p"]\nname = "N"\n\n[auto]\nadvance = false\n')
    try:
        own = cfg._project().loads(B.project_text(None, list(B.plugin_paths())))
    finally:
        B.own_project, B.project_file = keep
    assert own == {"config": "config", "plugins": [os.path.relpath(fixture.PLUGINS, cfg.REPO)], "name": "N", "auto": {"advance": False}}, own
    print(f"PASS:{cfg.CORE_REL}: a config dir outside the repo puts machines.py and env specs, checks and locks under config/ in the bundle, "
          "not its state files, notes/ or other dirs; the bundle's .taskq.toml (generated, or the repo's own without config) names config")


def child_account():
    """Exercise a real worktree bundle under a throwaway account, with and without a project."""
    sys.path.insert(0, HERE)
    import cfg
    import relay_bundle as B
    assert B.project_ref("origin/main") == ""
    if not cfg.standalone():
        files = B.contents(None)
        assert "src/run.py" not in files and "src/skip.py" not in files and "outside.py" not in files
        assert "config/credentials.json" not in files
        assert not any("/plugins/" in name for name in files)
        assert cfg._project().loads(files[B.PROJECT_FILE][0])["plugins"] == []
        print("PASS:a project without Git supplies only site configuration and readers")
        return
    if not cfg.settings_file():
        runtime = {f for f in B.RUNTIME_B if not f.startswith(f"{B.BC}/queue/consumers/")}
        assert set(B.contents(None)) == runtime | {f"{B.BC}/queue/worker.pyz", B.VERSION, B.PROJECT_FILE, "config/machines.py"}
        print("PASS:without a project or workflow, just the runtime, machine table and bundle metadata")
        return
    files = B.contents(None)
    from unittest.mock import patch
    real_walk, real_lstat = os.walk, os.lstat
    out = Path(cfg.REPO) / "bad-bundle-output"

    def expect_refusal(expected):
        try:
            B.build(None, out=out)
        except B.BundleError as e:
            assert expected in str(e) and not out.exists(), str(e)
        else:
            raise AssertionError("partial bundle published")

    def interrupted(path, *a, **k):
        if os.path.basename(path) == "src":
            k["onerror"](PermissionError(13, "fixture permission denied", os.path.join(path, "unreadable")))
        return real_walk(path, *a, **k)

    with patch.object(B.os, "walk", interrupted):
        expect_refusal("cannot enumerate bundle path src/unreadable")

    def disappeared(path, *a, **k):
        if os.fspath(path) == os.path.join(cfg.REPO, "src", "run.py"):
            raise FileNotFoundError(2, "fixture file disappeared", path)
        return real_lstat(path, *a, **k)

    with patch.object(B.os, "lstat", disappeared):
        expect_refusal("cannot inspect bundle path src/run.py")
    assert B.contents(None)[B.PROJECT_FILE] == files[B.PROJECT_FILE]
    print("PASS:unreadable and disappearing entries never publish a partial non-Git bundle; recovery reproduces the account snapshot")
    import spec
    assert "account" in spec.PROGRESS
    external = B.config_files()
    bid, bundle = B.build(None, out=Path.home() / "out", config=external)
    bundle = Path(bundle)
    files = {str(f.relative_to(bundle)) for f in bundle.rglob("*") if f.is_file()}
    assert files - B.RUNTIME_B == {f"{B.BC}/queue/worker.pyz", B.VERSION, B.PROJECT_FILE, "config/machines.py", "src/run.py",
                                    "config/specs/base.yml", "config/specs/base.check.py", "config/specs/base.default.lock.json",
                                    f"{B.BC}/plugins/0/readers/progress.py"}, files - B.RUNTIME_B
    assert not (bundle / "settings.json").exists()
    wrong = str(Path.home() / "unrelated")
    env = dict(os.environ, TASKQ_REPO=wrong, TASKQ_PROJECT=wrong, TASKQ_CONFIG=wrong, TASKQ_PLUGINS=wrong,
               TASKQ_STANDALONE="1")
    verify = """import cfg
import spec
assert "account" in spec.PROGRESS
assert cfg.settings_file() is None
assert cfg.mtab().MACHINES == {}
assert open(cfg.mtab().spec_path("base")).read() == "base"
"""
    for rel in ("runtime/src/run.py", "plugins/p/readers/progress.py", "config/specs/base.default.lock.json"):
        before = B.bundle_id(B.config_files())
        (Path.home() / ".taskq" / rel).write_text("# changed")
        assert before != B.bundle_id(B.config_files()), rel
    assert B.build(None, out=Path.home() / "out", config=external)[0] == bid
    subprocess.run([sys.executable, "-c", verify], cwd=bundle / B.BC / "queue", env=env, check=True)
    for invalid in ("../config", "/tmp", "src/link.py"):
        try:
            B._local_entries([invalid])
        except B.BundleError:
            continue
        raise AssertionError(invalid)
    print("PASS:account bundle pins plugins, env locks and workflow code, rejects escaping paths and tracks changes")


def test_account(home):
    def put(name, body=""):
        f = home / name
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(body)
        return f

    def run(cwd):
        env = {"HOME": str(home), "PATH": os.environ["PATH"], "PYTHONDONTWRITEBYTECODE": "1"}
        if cwd != home:
            env["TASKQ_PROJECT"] = str(cwd)
        subprocess.run([sys.executable, __file__, "--account"], cwd=cwd, env=env, check=True)

    put(".taskq/config/machines.py", "MACHINES = {}")
    put(".taskq/config/local.py", "private")
    put(".taskq/config/agent-m.json", "private")
    run(home)
    put(".taskq/config/specs/base.yml", "base")
    put(".taskq/config/specs/base.check.py")
    put(".taskq/config/specs/base.default.lock.json", "{}")
    put(".taskq/config/specs/notes.json")
    put(".taskq/plugins/recipes.py", 'RECIPES = {"old": {}}')
    put(".taskq/plugins/backup.py")
    put(".taskq/plugins/p/readers/progress.py", 'PROGRESS = {"account": None}')
    put(".taskq/plugins/p/readers/test_x.py")
    put(".taskq/plugins/p/readers/.discard.py", "not a reader")
    put(".taskq/plugins/p/readers/subdir.py/file.py")
    put(".taskq/runtime/settings.json", '{"bundle":["src","settings.json"],"bundle_skip":["src/skip.py"]}')
    src = put(".taskq/runtime/src/run.py")
    put(".taskq/runtime/src/skip.py")
    (src.parent / "link.py").symlink_to(home / ".taskq/config/local.py")
    put(".taskq/runtime/src/.git/config.py")
    put(".taskq/runtime/private.py")
    run(home)
    project = put("project/.taskq.toml", 'config = "config"\nplugins = []\n').parent
    put("project/config/machines.py", "MACHINES = {}")
    put("project/config/credentials.json", "{}")
    put("project/src/run.py")
    put("project/src/skip.py")
    put("project/outside.py")
    run(project)


def test_git_plugin_cache(home):
    """A fixed git commit, plugin dirs with private files, and changing selector order."""
    from unittest.mock import patch
    from testdata import fixture
    fixture.use()
    import cfg
    import relay as R
    B = R.RB
    repo = home / "git"
    repo.mkdir(parents=True)
    cfgdir = repo / "conf"
    cfgdir.mkdir()
    (cfgdir / "machines.py").write_text("MACHINES = {}\n")
    (cfgdir / "private.py").write_text("raise RuntimeError")
    (cfgdir / "specs").mkdir()
    (cfgdir / "specs/base.yml").write_text("base")
    (cfgdir / "specs/notes.json").write_text("{}")
    (repo / "private.py").write_text("raise RuntimeError")
    (repo / ".taskq.toml").write_text('config = "conf"\nplugins = ["mods/a", "mods/b"]\n')
    dirs = [repo / "mods" / x for x in ("a", "b")]
    for i, d in enumerate(dirs):
        d.mkdir(parents=True)
        (d / "readers").mkdir()
        (d / "readers/progress.py").write_text("PROGRESS = {}")
        (d / "readers/test_private.py").write_text("raise RuntimeError")
        (d / "recipes.py").write_text(f"RECIPES = {{'fixture{i}': {{}}}}\n")

    def call(*argv):
        return subprocess.run(["git", "-C", os.fspath(repo), *argv], check=True, capture_output=True, text=True).stdout.strip()

    call("init", "-q")
    call("add", ".")
    call("-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "fixture")
    commit = call("rev-parse", "HEAD")
    (cfgdir / "specs/base.yml").unlink()
    (dirs[0] / "readers/progress.py").write_text("raise RuntimeError")
    (dirs[1] / "readers/progress.py").unlink()
    (dirs[1] / "readers/local.py").write_text("raise RuntimeError")
    order = list(dirs)
    state = {}

    def save(fn, *a):
        fn(state)

    with patch.object(B, "REPO", str(repo)), patch.object(B, "OUT", str(home / "out")), patch.object(B, "own_project", return_value=True), \
            patch.object(R, "BUNDLE_REF", commit), patch.object(cfg, "config_dir", return_value=str(cfgdir)), \
            patch.object(cfg, "plugin_dirs", side_effect=lambda: [os.fspath(d) for d in order]), \
            patch.object(R.ST, "load_state", return_value=state), patch.object(R.ST, "update_state", side_effect=save):
        before, path = R.wanted_bundle()
        file = Path(path) / B.PROJECT_FILE
        assert cfg._project().loads(file.read_text())["plugins"] == ["mods/a", "mods/b"]
        frozen = B.config_files(commit)
        assert set(frozen) == {".taskq.toml", "conf/machines.py", "conf/specs/base.yml",
                               "mods/a/readers/progress.py", "mods/b/readers/progress.py"}, sorted(frozen)
        assert frozen["mods/a/readers/progress.py"][0] == b"PROGRESS = {}"
        order.reverse()
        after, path = R.wanted_bundle()
        assert after != before
        assert cfg._project().loads((Path(path) / B.PROJECT_FILE).read_text())["plugins"] == ["mods/b", "mods/a"]
        assert B.build(commit, out=home / "cold")[0] == after
        assert B.build(commit, out=home / "frozen", config=frozen)[0] == before
        with patch.object(B, "build", side_effect=AssertionError("cache should already be warm")):
            assert R.wanted_bundle()[0] == after

    print("PASS:reordering covered Git plugins invalidates the warm key and builds the same as cold; a frozen snapshot does not reread it")


def main():
    if sys.argv[1:] == ["--account"]:
        return child_account()
    if sys.argv[1:] == ["--child"]:
        return child()
    if sys.argv[1:2] == ["--child-conf"]:
        return child_conf(sys.argv[2])
    core = os.path.dirname(HERE)
    with tempfile.TemporaryDirectory(prefix="test_bundle_paths.") as T:
        test_account(Path(T) / "home")
        test_git_plugin_cache(Path(T) / "tracked")
        os.makedirs(os.path.join(T, "proj", "scripts"))
        os.symlink(core, os.path.join(T, "proj", "scripts", "taskq"))
        os.makedirs(os.path.join(T, "other"))
        e = {k: v for k, v in os.environ.items() if k != "TASKQ_REPO"}
        ways = (("embedded", os.path.join(T, "proj", "scripts", "taskq", "queue"), e),
                ("standalone checkout", HERE, e) if not core.endswith("/scripts/taskq") else ("embedded (native)", HERE, e),
                ("core outside the repo", HERE, dict(e, TASKQ_REPO=os.path.join(T, "other"))))
        for what, here, env in ways:
            r = subprocess.run([sys.executable, os.path.join(here, "test_bundle_paths.py"), "--child"], env=env, capture_output=True,
                               text=True, cwd=T)
            assert r.returncode == 0, f"{what}:\n{r.stdout}\n{r.stderr[-3000:]}"
            print(r.stdout.strip().replace("PASS:", f"PASS: ({what})"))  # run_tests counts lines starting with "PASS:"
        r = subprocess.run([sys.executable, os.path.join(HERE, "test_bundle_paths.py"), "--child-conf", os.path.join(T, "site")], env=e,
                           capture_output=True, text=True, cwd=T)
        assert r.returncode == 0, f"config dir outside the repo:\n{r.stdout}\n{r.stderr[-3000:]}"
        print(r.stdout.strip())
    print("all pass")


if __name__ == "__main__":
    main()

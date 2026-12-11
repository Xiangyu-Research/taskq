#!/usr/bin/env python3
"""Where the core sits and paths in commands: commands sent to executors and the store (taskq.py there, site_ops.py ops, the
sbatch and worker_start.sh for Slurm jobs, the resident worker's job) use only the bundle's fixed location proto.BUNDLE_CORE and
no ..; the hub's jobs (relay.py stage / fetch / archive) use the core's absolute path with the same filenames.
Run once per install layout:
  embedded (<repo>/scripts/taskq, this layout built from a symlink), a standalone checkout (the repo is the core), and the core
  outside the repo (TASKQ_REPO points elsewhere).
"""
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))


def child():
    sys.path.insert(0, os.path.join(HERE, "testdata"))
    import fixture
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
    keep = RM.rsh
    RM.rsh = lambda name, cmd, **kw: got.append(cmd) or (0, "", "")
    try:
        RM.rtq("site-res", "status --json")
    finally:
        RM.rsh = keep
    remote["rtq"] = got[0]
    assert f"{BC}/queue/taskq.py" in got[0], got

    got = []
    keep = RM.site_argv, RM.C.run
    RM.site_argv = lambda name, cmd, timeout=300: got.append(cmd) or ["true"]
    RM.C.run = lambda *a, **kw: (0, proto.JSON_MARK + "1", "")
    try:
        assert RM.op("site-slurm", "states") == 1
        RM.store_op("done", dict(items={}))
    finally:
        RM.site_argv, RM.C.run = keep
    remote["site_ops"], remote["store site_ops"] = got
    assert all(f"{BC}/queue/site_ops.py" in c and f"/{proto.ROOT['current']} &&" in c for c in got), got

    got = []
    keep = RM.rsh
    RM.rsh = lambda name, cmd, **kw: got.append(cmd) or (0, "123\n", "")
    try:
        relay.submit("site-slurm", [("normal", "1:00:00", 1, "gpu")])
    finally:
        RM.rsh = keep
    remote["submit GPU job"], = got
    cur = f'"$R"/{proto.ROOT["current"]}'
    assert f"{cur}/{BC}/queue/worker.sbatch {cur}/{BC}/queue/worker_start.sh" in got[0], got
    remote["resident worker"] = RS.worker_cmd("site-res", M.workers("site-res")[0])
    assert f"{BC}/queue/worker_start.sh" in remote["resident worker"] and f"{BC}/queue/jobs.py start" in remote["resident worker"]
    for what, text in remote.items():
        assert ".." not in text, (what, text)

    hubq = []
    acts = [dict(op="stage", key="k/1", nice=0), dict(op="fetch", key="k/2"), dict(op="archive", key="k/3")]
    relay.execute("site-res", acts, {}, run_add=lambda *a, **kw: hubq.append(a[2]) or 1)
    rp = cfg.local("queue", "relay.py")
    assert len(hubq) == 3 and f"python3 {rp} stage site-res" in hubq[0] and f"python3 {rp} fetch site-res" in hubq[1] \
        and f"python3 {rp} archive " in hubq[2], hubq
    assert os.path.isabs(rp) and os.path.isfile(rp) and ".." not in rp, rp
    print(f"PASS:{cfg.CORE_REL}: commands sent to executors and the store (taskq.py, site_ops.py, job submission, resident worker) use only {BC}/... and no ..; "
          "hub jobs use the core's absolute path")


def child_conf(site):
    """The config dir outside the repo (a site settings dir): its *.py and specs/ go into the bundle under conf_rel(), its state
    files and other dirs do not, and the bundle's .taskq.toml names that place even when the repo's own names none."""
    import shutil
    sys.path.insert(0, os.path.join(HERE, "testdata"))
    import fixture
    fixture.use()
    shutil.copytree(fixture.CONFIG, site, ignore=shutil.ignore_patterns("__pycache__"))
    put = {"specs/base.yml": "python: \"3.11\"\n", "specs/base.check.py": "print(1)\n", "specs/base.cu12.lock.json": "{}\n",
           "specs/extra/req.txt": "numpy\n", "live.json": "{}\n", "ntfy_topic": "t\n", "agent-hub.clock.json": "{}\n",
           "notes/check.md": "rules\n", "old/x.py": "X = 1\n"}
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
    spec = {f for f in put if f.startswith("specs/")}
    got = {f[len("config/"):] for f in files if f.startswith("config/")}
    want = {f for f in os.listdir(site) if f.endswith(".py")} | {os.path.relpath(os.path.join(d, f), site) for d, _, fs in
                                                                 os.walk(os.path.join(site, "specs")) for f in fs}
    assert spec <= want and "live.json" not in want, want
    assert got == want, sorted(got ^ want)
    assert all(files["config/" + f][0] == put[f] for f in spec)
    conf = cfg._project().loads(files[B.PROJECT_FILE][0])
    assert conf["config"] == "config", conf
    keep = B.own_project, B.project_file
    B.own_project, B.project_file = (lambda: True), (lambda c: 'plugins = ["p"]\nname = "N"\n\n[auto]\nadvance = false\n')
    try:
        own = cfg._project().loads(B.project_text(None))
    finally:
        B.own_project, B.project_file = keep
    assert own == {"config": "config", "plugins": ["p"], "name": "N", "auto": {"advance": False}}, own
    print(f"PASS:{cfg.CORE_REL}: a config dir outside the repo puts its *.py and specs/ (subdirs too) under config/ in the bundle, "
          "not its state files, notes/ or other dirs; the bundle's .taskq.toml (generated, or the repo's own without config) names config")


def main():
    if sys.argv[1:] == ["--child"]:
        return child()
    if sys.argv[1:2] == ["--child-conf"]:
        return child_conf(sys.argv[2])
    core = os.path.dirname(HERE)
    with tempfile.TemporaryDirectory(prefix="test_bundle_paths.") as T:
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

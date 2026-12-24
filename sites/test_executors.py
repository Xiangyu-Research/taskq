#!/usr/bin/env python3
"""Tests for sites/executors.py: the registry of executor types and what the built-in resident and slurm types give (status read
and parse, plan descriptions, worker commands, env build launch, table checks)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
import executors as EX  # noqa: E402
import resident as RS  # noqa: E402
import slurm as SL  # noqa: E402
import mtab as M  # noqa: E402
import envs as EV  # noqa: E402
import cfg  # noqa: E402
import proto  # noqa: E402
import refill  # noqa: E402


ok = fixture.passed


def registry():
    assert EX.TYPES == {"resident": RS, "slurm": SL}
    assert EX.get("resident") is RS and EX.get("slurm") is SL and EX.get(None) is None and EX.get("nope") is None
    assert EX.of("site-res") is RS and EX.of("site-slurm") is SL and EX.of("site-slurm2") is SL and EX.of("hub") is None
    names = ("RESIDENT", "check", "workers", "read_status", "parse_status", "plan", "describe", "start", "job_ends", "env_launch", "worker_cmd")
    assert [k for k in names for m in (RS, SL) if not hasattr(m, k)] == [] and RS.RESIDENT and not SL.RESIDENT
    assert all(hasattr(RS, k) and not hasattr(SL, k) for k in ("stop_worker", "jobs_cmd"))
    assert all(hasattr(m, "owns_jobtag") for m in (RS, SL))
    old = M.MACHINES["site-res"]["scheduler"]
    M.MACHINES["site-res"]["scheduler"] = "nope"
    try:
        EX.of("site-res")
        raise AssertionError("an unregistered type must not pass")
    except LookupError as e:
        assert "'nope'" in str(e) and "resident, slurm" in str(e), e
    finally:
        M.MACHINES["site-res"]["scheduler"] = old
    ok("registry: built-in resident and slurm, of(name) by the table's scheduler (None without one, LookupError for an unregistered one), "
       "both provide the whole interface and owns_jobtag, the resident one also stop_worker and jobs_cmd")


def types():
    assert f"{{ timeout -k 60 {EV.BUILD_MIN}m nice -n 10 env CUDA_VISIBLE_DEVICES= bash " in EV.runner("site-res")
    assert "{ srun -p cpu-part --qos=normal -c 8 --mem=16G -t 120 bash " in EV.runner("site-slurm")
    assert f"{{ srun -p cpu-part --qos=normal -c 4 --mem=4G -t {EV.BUILD_MIN} bash " in EV.runner("site-slurm2")
    ok("env build launch: resident uses the local form (nice, no GPUs, BUILD_MIN); Slurm runs env_job in srun, "
       "adding a time limit only when the options have none")
    assert [w["slots"] for w in RS.workers("host", dict(workers=[dict(cpus=8, slots=4), dict(gpu="0", slots=4)]))] == [1, 4]
    js = [dict(id=3, name="site-res-gpu1", state="running")]
    assert RS.parse_status("site-res", js) == dict(jobs=js) and RS.parse_status("site-res", "garbage") == dict(jobs=None)
    assert SL.parse_status("site-slurm", "101|w|RUNNING|1:00|long|n1\n") == dict(squeue=[["101", "w", "RUNNING", "1:00", "long", "n1"]])
    ok("status: resident gives its jobs list (anything else: jobs None, not read as no workers); Slurm parses squeue rows")
    assert RS.describe(M.workers("site-res")[0]) == "start site-res-gpu1"
    assert SL.describe(("long", "1:00:00", 3, "gpu")) == "submit 3 worker to long" and SL.describe(("normal", "1", 1, "cpu")) == "submit 1 CPU worker to normal"
    root = M.machine("site-res")["root"]
    assert RS.worker_cmd("site-res", M.workers("site-res")[0]).startswith(
        f"python3 {root}/{proto.ROOT['current']}/{cfg.bundle_rel('queue', 'jobs.py')} start {root}/{proto.ROOT['jobs']} --name site-res-gpu1 -- ")
    assert SL.worker_cmd("site-slurm", M.workers("site-slurm")[0]) is None
    ok("plan descriptions; a resident worker starts as a job named by its worker id through the bundle's jobs.py, with python3 from PATH")
    with_gpu = dict(M.MACHINES["site-slurm"], env_job="-p gpu-part --gres=gpu:1")
    for m, want in ((dict(M.MACHINES["site-slurm"], env_job=None), "site-slurm's entry has no env_job (the CPU partition's srun options)"),
                    (with_gpu, "site-slurm's env_job asks for a GPU: -p gpu-part --gres=gpu:1")):
        old = M.MACHINES["site-slurm"]
        M.MACHINES["site-slurm"] = m
        try:
            EV.runner("site-slurm")
            raise AssertionError("must fail")
        except EV.EnvError as e:
            assert str(e) == want, e
        finally:
            M.MACHINES["site-slurm"] = old
    assert RS.env_launch("site-res", M.machine("site-res"), 5) is None
    ok("env build: a Slurm entry without env_job or asking for a GPU is an EnvError")
    assert RS.check("x", dict(scheduler="resident")) == ["a resident executor needs workers"] and RS.check("x", dict(workers=[{}])) == []
    assert SL.check("x", dict(workers=[{}], job_names="zz")) == [
        "a slurm executor needs jobs", "a slurm executor does not write workers (it submits jobs from jobs)",
        f"job_names 'zz' is not in slurm.STYLES ({sorted(SL.STYLES)})"]
    assert SL.check("x", dict(jobs=dict(gpu={}), job_names="star")) == []
    ok("table checks: resident needs workers; Slurm needs jobs, writes no workers, job_names in STYLES")


def worker_demand():
    from unittest.mock import patch
    import switches

    env, digest = "ws-" + "a" * proto.WS_ENV_HASH, "b" * 64
    sp = dict(device="gpu", env=env, env_pins={env: digest})
    task = dict(state="free", key="test", spec=sp)
    ready = dict(ok=digest, built=digest, active=True)
    rs = dict(now=1000, taskq=dict(tasks=[task]), jobs=[], envs_st={env: ready})

    def plan(name, *, drains=None):
        calls = []

        def run(cmd):
            calls.append(cmd)
            return 0, "QOS|long|10|0"

        subs, _, alerts = EX.of(name).plan(name, rs, run, demand=refill.demand(name, rs, drains=drains or {}))
        assert not alerts
        if name == "site-slurm2":
            assert len(calls) == int(bool(subs))
        return subs

    with patch.object(switches, "rows", side_effect=AssertionError("use the supplied controls")):
        for name in ("site-res", "site-slurm2"):
            assert plan(name)
            drain = dict(name="drain", why="maintenance", until=None)
            assert not plan(name, drains={name: drain})
            for row in (None, {}, dict(ready, building="new 999"), dict(ready, ok="c" * 64),
                        dict(ready, built="c" * 64), dict(ready, active=False)):
                with patch.dict(rs, envs_st={env: row}):
                    assert not plan(name), (name, row)
            for spec in (dict(sp, env=[env, "ws-" + "c" * proto.WS_ENV_HASH]), dict(device="gpu", env="undeclared")):
                with patch.dict(task, spec=spec):
                    assert not plan(name)
            with patch.dict(rs["taskq"], paused=True):
                assert not plan(name)
        assert [w["name"] for w in plan("site-res", drains={"site-res/gpu1": drain})] == ["gpu0"]
        assert not plan("site-slurm2", drains={"site-slurm2/gpu": drain})
        with patch.dict(rs, envs_st={}), patch.dict(task, state="claimed", worker="1234"):
            assert plan("site-slurm2") and not plan("site-res")
        with patch.dict(sp, res=dict(mem="100T")):
            assert not plan("site-slurm2")
    ok("worker demand uses the staged versions and drain snapshot, retaining Slurm successors for running work")


def resources():
    from unittest.mock import patch
    with patch("subprocess.check_output", return_value="0, Card A, 75, 1024, 4096, 51\n1, Card B, N/A, 0, 8192, 33\n"):
        host = RS.resources()
        assert host["gpus"][0]["util"] == 75 and host["gpus"][1]["util"] is None
        assert host["memory"] >= host["available"] and host["cpus"] > 0
    with patch("subprocess.check_output", return_value=(
            "NodeName=node1 CPUAlloc=3 CPUTot=8 CPULoad=3.0 RealMemory=4096 AllocMem=1024 State=MIXED "
            "CfgTRES=cpu=8,gres/gpu=2 AllocTRES=cpu=3,gres/gpu=1 Partitions=gpu\nNodeName=node2 State=DOWN\n")):
        first, second = SL.resources()["nodes"]
        assert first["cpu_alloc"] == 3 and first["gpus"] == 2 and first["gpu_alloc"] == 1
        assert second["state"] == "DOWN" and second["cpus"] is None
    idle = SL.nodes("NodeName=node3 State=IDLE Gres=gpu:card:4(S:0-1) CfgTRES=cpu=48")[0]
    assert idle["gpus"] == 4 and idle["gpu_alloc"] == 0
    import subprocess
    denied = subprocess.CalledProcessError(1, "scontrol", stderr="Access/permission denied")
    with patch.dict(os.environ, USER="alice"), patch("subprocess.check_output", side_effect=[
            denied, "gpu07|12|30|128G|gres/gpu:a100:1\ngpu06|11|32|128G|gres/gpu:a100:1\n"]) as probe:
        report = SL.resources()
        assert report["nodes_restricted"] and report["nodes"] is None
        assert report["allocations"][0] == ["gpu06", "11", "32", "128G", "gres/gpu:a100:1"]
        assert probe.call_args.args[0][2:6] == ["-u", "alice", "-t", "RUNNING"]
    with patch("subprocess.check_output", side_effect=OSError()):
        assert SL.resources()["nodes"] is None and RS.resources()["gpus"] is None
    import common
    with patch.object(common, "gpu_query", return_value=[["0", "24576"], ["1", "[N/A]"]]) as query:
        assert RS.cards() == [dict(index="0", total=24576)] and query.call_args.args[0] == "--query-gpu=index,memory.total"
    with patch.object(common, "gpu_query", return_value=None):
        assert RS.cards() is None
    ok("resource reports include all cards and nodes and tolerate missing utilities; the card probe reads only fixed totals")


def jobtags():
    w = M.workers("site-res")[0]
    assert RS.owns_jobtag("site-res", w["id"]) and RS.owns_jobtag("site-res", w["id"] + "-20261107120001")
    assert not RS.owns_jobtag("site-res", w["id"] + "x") and not RS.owns_jobtag("site-res", "4711")
    assert SL.owns_jobtag("site-slurm", "4711") and not SL.owns_jobtag("site-slurm", "") and not SL.owns_jobtag("site-slurm", w["id"])
    ok("owns_jobtag: resident owns its worker ids (alone or with -<start time>), Slurm owns job ids (all digits)")
    s1, s2 = M.MACHINES["site-slurm"], M.MACHINES["site-slurm2"]
    assert (s1["label"], s2["label"]) == ("Slurm", "Slurm2")
    assert M.machine_of_jobtag(w["id"] + "-1") == M.MACHINES["site-res"]["label"] and M.machine_of_jobtag("4711") == "Slurm"
    assert M.machine_of_jobtag("nobody-1") == "nobody-1"
    try:
        M.MACHINES["site-slurm"] = dict(s1, label="Big")
        assert M.machine_of_jobtag("4711") == "Slurm"
        M.MACHINES["site-slurm2"] = dict(s2, scheduler=None)
        assert M.machine_of_jobtag("4711") == "Big"
    finally:
        M.MACHINES["site-slurm"], M.MACHINES["site-slurm2"] = s1, s2
    ok("mtab.machine_of_jobtag asks each type: one owner -> its label; several -> their labels' common prefix, else the type's name; none -> the tag")


def read_status():
    """read_status runs on the executor: Slurm runs squeue -u $USER with the fixed format."""
    d = fixture.tmpdir()
    from unittest.mock import patch
    with patch.object(cfg, "state", return_value=d):
        assert RS.read_status({}) == []
        with open(os.path.join(d, "1.json"), "w") as broken:
            broken.write("{")
        assert RS.read_status({}) is None
        rs = RS.parse_status("site-res", None)
        assert not RS.plan("site-res", rs, None, demand=refill.demand("site-res", rs, drains={}))[0]
    ok("unreadable resident jobs cannot be treated as empty or trigger worker starts")
    fb = os.path.join(d, "bin")
    os.makedirs(fb)
    with open(os.path.join(fb, "squeue"), "w") as f:
        f.write('#!/bin/bash\nprintf "%s\\n" "$@" > "$HOME/squeue.argv"\necho \'101|w|RUNNING|1:00|long|n1\'\n')
    os.chmod(os.path.join(fb, "squeue"), 0o755)
    old = {k: os.environ.get(k) for k in ("HOME", "PATH", "USER")}
    os.environ.update(HOME=d, PATH=fb + os.pathsep + os.environ["PATH"], USER="someone")
    try:
        assert SL.read_status({}) == "101|w|RUNNING|1:00|long|n1\n"
        assert open(os.path.join(d, "squeue.argv")).read().split("\n")[:4] == ["-u", "someone", "-h", "-o"]
        assert open(os.path.join(d, "squeue.argv")).read().split("\n")[4] == "%i|%j|%T|%M|%q|%R"
        assert SL.read_status(dict(account_only=True)) == dict(user="someone", jobs="101|w|RUNNING|1:00|long|n1\n")
        assert open(os.path.join(d, "squeue.argv")).read().splitlines() == ["-u", "someone", "-h", "-o", "%i|%j|%T|%M|%q|%R|%N|%C|%m|%b"]
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    ok("read_status: Slurm runs squeue -u $USER -h -o '%i|%j|%T|%M|%q|%R'")


def via():
    saved, env = dict(M.MACHINES), os.environ.get("TASKQ_MACHINE")
    hub = M.hub()
    M.MACHINES.update(cohost=dict(M.MACHINES[hub], ssh=None, agent=True, roles=()), far=dict(M.MACHINES[hub], ssh="far-host", agent=False, roles=()))
    try:
        os.environ["TASKQ_MACHINE"] = "cohost"
        assert M.via(hub) == ("here", None) and M.via("cohost") == ("here", None) and M.via("far") == ("ssh", "far-host"), M.via(hub)
        os.environ["TASKQ_MACHINE"] = "far"
        try:
            M.via(hub)
            raise AssertionError("far reached the hub")
        except M.Unreachable as e:
            assert "neither ssh nor an agent" in str(e), e
        os.environ["TASKQ_MACHINE"] = hub
        assert M.via("cohost") == ("agent", "cohost"), M.via("cohost")
    finally:
        M.MACHINES.clear()
        M.MACHINES.update(saved)
        os.environ.pop("TASKQ_MACHINE", None) if env is None else os.environ.update(TASKQ_MACHINE=env)
    ok("via: a machine without ssh on the hub's host runs the hub's commands here; one with ssh cannot reach the hub; the hub reaches the other through its agent")


def main():
    registry()
    types()
    worker_demand()
    resources()
    jobtags()
    read_status()
    via()
    print("all passed")


if __name__ == "__main__":
    main()

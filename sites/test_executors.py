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
import jobs  # noqa: E402
import cfg  # noqa: E402
import proto  # noqa: E402


def ok(msg):
    print(f"PASS:{msg}")


def registry():
    assert EX.TYPES == {"resident": RS, "slurm": SL}
    assert EX.get("resident") is RS and EX.get("slurm") is SL and EX.get(None) is None and EX.get("nope") is None
    assert EX.of("site-res") is RS and EX.of("site-slurm") is SL and EX.of("site-slurm2") is SL and EX.of("hub") is None
    names = ("RESIDENT", "check", "workers", "status_args", "read_status", "parse_status", "plan", "describe", "start", "env_launch", "worker_cmd")
    assert [k for k in names for m in (RS, SL) if not hasattr(m, k)] == [] and EX.resident() == ["resident"]
    assert hasattr(RS, "stop_worker") and not hasattr(SL, "stop_worker")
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
       "both provide the whole interface, the resident one also stop_worker")


def types():
    assert f"{{ timeout -k 60 {EV.BUILD_MIN}m nice -n 10 env CUDA_VISIBLE_DEVICES= bash " in EV.runner("site-res")[0]
    assert "{ srun -p cpu-part --qos=normal -c 8 --mem=16G -t 120 bash " in EV.runner("site-slurm")[0]
    assert f"{{ srun -p cpu-part --qos=normal -c 4 --mem=4G -t {EV.BUILD_MIN} bash " in EV.runner("site-slurm2")[0]
    assert all(EV.runner(n)[1] == n for n in M.executors())
    ok("env build launch: resident uses the local form (nice, no GPUs, BUILD_MIN); Slurm runs env_job in srun, "
       "adding a time limit only when the options have none")
    assert RS.status_args("site-res") == {} and SL.status_args("site-slurm") == {}
    js = [dict(id=3, name="site-res-gpu1", state="running")]
    assert RS.parse_status("site-res", js) == dict(jobs=js) and RS.parse_status("site-res", "garbage") == dict(jobs=None)
    assert SL.parse_status("site-slurm", "101|w|RUNNING|1:00|long|n1\n") == dict(squeue=[["101", "w", "RUNNING", "1:00", "long", "n1"]])
    ok("status: resident gives its jobs list (anything else: jobs None, not read as no workers); Slurm parses squeue rows")
    assert RS.describe(M.workers("site-res")[0]) == "start site-res-gpu1"
    assert SL.describe(("long", "1:00:00", 3, "gpu")) == "submit 3 worker to long" and SL.describe(("normal", "1", 1, "cpu")) == "submit 1 CPU worker to normal"
    root, py = M.machine("site-res")["root"], M.machine("site-res")["conda"][0] + "/bin/python3"
    assert RS.worker_cmd("site-res", M.workers("site-res")[0]).startswith(
        f"{py} {root}/{proto.ROOT['current']}/{cfg.bundle_rel('queue', 'jobs.py')} start {root}/{proto.ROOT['jobs']} --name site-res-gpu1 -- ")
    assert SL.worker_cmd("site-slurm", M.workers("site-slurm")[0]) is None
    ok("plan descriptions; a resident worker starts as a job named by its worker id through the bundle's jobs.py, with the table's python")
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


def read_status():
    """read_status runs on the executor: resident reads its root's jobs dir (TASKQ_ROOT), Slurm runs squeue -u $USER with the fixed format."""
    d = fixture.tmpdir()
    fb = os.path.join(d, "bin")
    os.makedirs(fb)
    with open(os.path.join(fb, "squeue"), "w") as f:
        f.write('#!/bin/bash\nprintf "%s\\n" "$@" > "$HOME/squeue.argv"\necho \'101|w|RUNNING|1:00|long|n1\'\n')
    os.chmod(os.path.join(fb, "squeue"), 0o755)
    root = os.path.join(d, "root")
    jid = jobs.start(os.path.join(root, proto.ROOT["jobs"]), "site-res-cpu", "exit 0")
    old = {k: os.environ.get(k) for k in ("HOME", "PATH", "USER", "TASKQ_ROOT", "TASKQ_STATE")}
    os.environ.update(HOME=d, PATH=fb + os.pathsep + os.environ["PATH"], USER="someone", TASKQ_ROOT=root)
    os.environ.pop("TASKQ_STATE", None)
    try:
        got = RS.read_status({})
        assert [(j["id"], j["name"]) for j in got] == [(jid, "site-res-cpu")] and RS.parse_status("site-res", got)["jobs"] == got, got
        assert SL.read_status({}) == "101|w|RUNNING|1:00|long|n1\n"
        assert open(os.path.join(d, "squeue.argv")).read().split("\n")[:4] == ["-u", "someone", "-h", "-o"]
        assert open(os.path.join(d, "squeue.argv")).read().split("\n")[4] == "%i|%j|%T|%M|%q|%R"
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    ok("read_status: resident lists the jobs of $TASKQ_ROOT's jobs dir; Slurm runs squeue -u $USER -h -o '%i|%j|%T|%M|%q|%R'")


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
    read_status()
    via()
    print("all passed")


if __name__ == "__main__":
    main()

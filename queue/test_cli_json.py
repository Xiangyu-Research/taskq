#!/usr/bin/env python3
"""CLI machine field and retired command tests."""
import json
import os
import shutil
import sys
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
BIN = os.path.join(CORE, "bin", "taskq")
from testdata import fixture  # noqa: E402

T = fixture.tmpdir(prefix="test_cli_json_")
HOME, PROJ, DATA = (os.path.join(T, x) for x in ("home", "proj", "data"))
for d in (HOME, PROJ, DATA):
    os.makedirs(d)
with open(os.path.join(PROJ, ".taskq.toml"), "w") as f:
    tables = open(os.path.join(fixture.FIX, ".taskq.toml"), encoding="utf-8").read().split("\n[", 1)[1]
    f.write(f'config = "{fixture.CONFIG}"\nplugins = ["{fixture.PLUGINS}"]\n\n[{tables}')
os.environ.update(HOME=HOME, TASKQ_DATA=DATA, TASKQ_REPO=PROJ)  # paths in commands are relative to the project, as bin/taskq finds it
fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(CORE, "sites"))
import cfg  # noqa: E402
import spec as S  # noqa: E402
import proto  # noqa: E402
import remote as R  # noqa: E402
import resident as RS  # noqa: E402

M = cfg.mtab()
ENV = dict({k: v for k, v in os.environ.items() if not k.startswith("TASKQ_")}, HOME=HOME, TASKQ_DATA=DATA,
           PYTHONDONTWRITEBYTECODE="1")


ok = fixture.ok


def taskq(*args, stdin=None, env=None):
    return fixture.run(BIN, *args, cwd=PROJ, env=env or ENV, input=stdin, timeout=300)


def js(*args, **kw):
    r = taskq(*args, **kw)
    assert r.returncode == 0, (args, r.returncode, r.stderr[-500:])
    assert r.stdout.count("\n") == 1, r.stdout[:300]
    return json.loads(r.stdout)


try:
    # ---------------- taskq machines show ----------------
    d = js("machines", "show", "--json")
    every = set(M.MACHINES)
    ok("machines show: one line, top-level fields = proto.MSHOW_TOP, each machine = MSHOW_MACHINE, each description = MSHOW_SPEC",
       tuple(d) == proto.MSHOW_TOP and d["version"] == proto.VERSION and set(d["machines"]) == every
       and all(tuple(m) == proto.MSHOW_MACHINE for m in d["machines"].values())
       and all(tuple(s) == proto.MSHOW_SPEC for s in d["specs"].values()))
    ok("machines show: hub, roles, executor, paused, kinds, workers, ready envs and activate match the machine table",
       d["hub"] == M.hub() and all(
           m["roles"] == list(M.roles(n)) and m["executor"] == M.is_exec(n) and m["paused"] == M.paused(n)
           and m["kinds"] == list(M.kinds(n)) and m["workers"] == json.loads(json.dumps(M.workers(n)))
           and m["ready_envs"] == sorted(M.ready_envs(n))
           and m["activate"] == {e: M.activate(n, e) for e in M.machine(n)["envs"] or {}} for n, m in d["machines"].items()))
    ms = d["machines"]
    ok("machines show: executors are site-res, site-slurm, site-slurm2; hub is not",
       [n for n, m in ms.items() if m["executor"]] == ["site-res", "site-slurm", "site-slurm2"] and ms["hub"]["roles"] == ["hub", "store"])
    ok("machines show: resident executors get one start-worker command per worker (by worker id); Slurm and the hub get none",
       ms["site-res"]["worker_cmds"] == {w["id"]: RS.worker_cmd("site-res", w) for w in M.workers("site-res")}
       and list(ms["site-res"]["worker_cmds"]) == ["site-res-gpu1", "site-res-gpu0", "site-res-cpu"]
       and ms["site-slurm"]["worker_cmds"] == {} and ms["hub"]["worker_cmds"] == {})
    ok("machines show: root in shell form (~ left for the other side to expand)", ms["site-slurm"]["root_q"] == R.q("~/q") and ms["hub"]["root_q"] == R.q("~/demo_root"))
    ok("machines show: statements added to tasks (.taskq.toml task_vars, task_unset)", ms["site-res"]["task_sh"] == S.machine_vars("site-res")
       and any("DEMO_FAST=1" in x for x in ms["site-res"]["task_sh"]) and ms["hub"]["task_sh"] == [])
    specs = sorted(f[:-4] for f in os.listdir(os.path.join(fixture.CONFIG, "specs")) if f.endswith(".yml"))
    ok("machines show: env description hashes and base", sorted(d["specs"]) == specs
       and all(s["hash"] == M.spec_hash(n) for n, s in d["specs"].items()) and d["specs"]["alt"]["base"] == "base")
    d2 = js("machines", "show", "site-res", "hub")
    ok("machines show NAME...: only those machines", set(d2["machines"]) == {"site-res", "hub"} and d2["machines"]["site-res"] == ms["site-res"])
    r = taskq("machines", "show", "nope")
    ok("machines show with an unknown machine -> 4 (proto.EXIT gone), reason on stderr", r.returncode == proto.EXIT["gone"] and "nope" in r.stderr and not r.stdout)

    import cli_json as CJ
    other_specs = os.path.join(T, "local-specs")
    shutil.copytree(M.SPECS, other_specs)
    for name, config in (("bad-shape", 'torch: 7\n'), ("bad-row", 'torch: {fake: wrong}\n'),
                         ("hash-unavailable", 'torch: {}\n')):
        with open(os.path.join(other_specs, f"{name}.yml"), "w") as f:
            f.write('python: "3.12"\n' + config)
    actual_hash = M.spec_hash
    def hash_or_busy(name, *args, **kwargs):
        if name == "hash-unavailable":
            raise OSError("fixture hash read unavailable")
        return actual_hash(name, *args, **kwargs)
    with patch.object(M, "SPECS", other_specs), patch.object(M, "spec_hash", side_effect=hash_or_busy) as hashes:
        rc, out, err = fixture.capture(CJ.main, ["machines-show", "hub"])
        obj = json.loads(out)
        ok("environment definition/hash failures are isolated to their own diagnostic records",
           rc == 0 and out.count("\n") == 1 and list(obj["machines"]) == ["hub"] and obj["version"] == proto.VERSION
           and not obj["specs"]["base"]["error"] and not obj["specs"]["alt"]["error"] and obj["specs"]["bad-shape"]["error"] and obj["specs"]["bad-row"]["error"]
           and obj["specs"]["hash-unavailable"]["hash"] is None and "calculate hash" in obj["specs"]["hash-unavailable"]["error"]
           and sum(c.args == ("hash-unavailable",) for c in hashes.call_args_list) == 1, (err, out[:300]))

    for retired in ("import", "export"):
        ok("spec " + retired + " is retired", taskq("spec", retired).returncode != 0)
    ok("machines show --help exits 0", taskq("machines", "show", "--help").returncode == 0)
finally:
    shutil.rmtree(T, ignore_errors=True)

fixture.finish()

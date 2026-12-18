#!/usr/bin/env python3
"""Tests for cli_json.py's read-only JSON commands: taskq machines show, taskq exp steps, taskq spec export / import through bin/taskq
with a fixed config (testdata/). Fields = proto MSHOW_*, EXP_STEP*, RELAY_*; values match those computed in-process.

    python3 queue/test_cli_json.py
"""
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
import names as N  # noqa: E402
import proto  # noqa: E402
import remote as R  # noqa: E402
import resident as RS  # noqa: E402
import spec as S  # noqa: E402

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

    # ---------------- taskq spec export / import ----------------
    DS, DI = "D777_fake", "PlanM_full"
    CASES = ["s101", "s101_b", "s102", "x-00582-000-syn"]
    ROOT = os.path.join(T, "root")
    PRE = os.path.join(ROOT, "prepared", DS)

    def wj(p, obj):
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            json.dump(obj, f)

    def wb(p, data):
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(data)

    wj(os.path.join(PRE, "dataset.json"), dict(file_ending=".dat", name=DS))
    wj(os.path.join(PRE, "PlanM.json"), dict(configurations={"full": dict(data_identifier=DI)}))
    wj(os.path.join(PRE, "splits_final.json"), [dict(train=CASES[2:], val=CASES[:2]), dict(train=CASES[:2], val=CASES[2:])])
    wj(os.path.join(PRE, "fingerprint.json"), {})
    for c in CASES:
        wb(os.path.join(PRE, "gt", c + ".dat"), b"gt")
        for suf in (".bin", "_lab.bin", ".meta"):
            wb(os.path.join(PRE, DI, c + suf), b"x")
    from testdata.sample import transfer
    sp = transfer(dict(key="test/0", cmd="true", out="model/out", env="base", inputs=["prepared/"+DS],
                       done=["final.ckpt", "check/"+CASES[1]+".dat"]))
    spj = json.dumps(sp)
    ex = js("spec", "export", "--spec", "-", "--root", ROOT, "--json", stdin=spj)
    want = N.export(sp, ROOT)
    ok("spec export: one line, top-level fields = proto.RELAY_EXPORT_TOP, matches names.export, logs = part log prefix",
       tuple(ex) == proto.RELAY_EXPORT_TOP and ex["version"] == proto.VERSION
       and ex["files"] == [list(f) for f in want["files"]] and ex["views"] == want["views"] and ex["outs"] == want["outs"]
       and ex["cleanup"] == want["cleanup"] and ex["params"] == want["params"] and ex["logs"] == S.outputs(sp)["logs"])
    ok("spec export --spec takes JSON directly", js("spec", "export", "--spec", spj, "--root", ROOT) == ex)
    standard = N.export(sp, ROOT)
    def noisy_export(sp, path):
        print("fixture export diagnostic")
        return standard
    def noisy_failure(sp, path):
        print("fixture export diagnostic")
        raise N.RelayError("fixture verification failed")
    for callback, rc_wanted in ((noisy_export, 0), (noisy_failure, 1)):
        with patch.object(N, "export", callback):
            rc, out, err = fixture.capture(CJ.main, ["spec-export", "--spec", spj, "--root", ROOT])
        ok("export callback diagnostics never contaminate success or error stdout",
           rc == rc_wanted and "fixture export diagnostic" in err and "fixture export diagnostic" not in out
           and (out.count("\n") == 1 and json.loads(out) == ex if not rc else out == ""))
    corrupt = spj[:-1] + ', "fixture": {"nested": VALUE}}'
    for bad in ("NaN", "Infinity", "-Infinity", "1e999999"):
        r = taskq("spec", "import", "--spec", corrupt.replace("VALUE", bad), "--root", ROOT,
                  "--src", ROOT, "--dst", os.path.join(T, "invalid-json-destination"))
        ok("a nested non-finite input is rejected before import writes anything",
           r.returncode == 2 and not r.stdout and "non-finite" in r.stderr and "Traceback" not in r.stderr
           and not os.path.exists(os.path.join(T, "invalid-json-destination")), (r.returncode, r.stderr))
    with patch.dict(CJ.CMDS, {"fixture-nonfinite": lambda _: dict(version=proto.VERSION, nested={"bad": float("nan")})}):
        rc, out, err = fixture.capture(CJ.main, ["fixture-nonfinite"])
        ok("non-finite output returns a concise error before stdout is written",
           rc == 1 and out == "" and "standard JSON" in err and "Traceback" not in err)


    src = os.path.join(T, "src")
    out = os.path.join(src, sp["out"])
    for c in CASES[:2]:
        wb(os.path.join(out, "check", c + ".dat"), b"p")
    wj(os.path.join(out, "check", "summary.json"), dict(metric_per_case=[{}, {}]))
    wb(os.path.join(out, "final.ckpt"), b"ck")
    wb(os.path.join(src, ex["logs"] + "1_part1.log"), b"log")
    im = js("spec", "import", "--spec", "-", "--src", src, "--dst", os.path.join(T, "dst"), "--root", ROOT, stdin=spj)
    w2 = N.import_(sp, src, os.path.join(T, "dst2"), ROOT)
    ok("spec import: top-level fields = proto.RELAY_IMPORT_TOP, writes match the plugin import and all land in --dst",
       tuple(im) == proto.RELAY_IMPORT_TOP and im["written"] == w2 and ex["logs"] + "1_part1.log" in im["written"]
       and all(os.path.isfile(os.path.join(T, "dst", w)) for w in im["written"]))
    os.remove(os.path.join(out, "check", CASES[1] + ".dat"))
    r = taskq("spec", "import", "--spec", "-", "--src", src, "--dst", os.path.join(T, "dst3"), "--root", ROOT, stdin=spj)
    ok("spec import check fails -> 1, reason on stderr, --dst untouched", r.returncode == 1 and "RelayError" in r.stderr and not r.stdout
       and not os.path.exists(os.path.join(T, "dst3")))
    shutil.rmtree(PRE)
    r = taskq("spec", "export", "--spec", "-", "--root", ROOT, stdin=spj)
    ok("spec export plugin error -> 1", r.returncode == 1 and "RelayError" in r.stderr and not r.stdout)
    r = taskq("spec", "export", "--spec", '{"x": 1}', "--root", ROOT)
    ok("spec export with a spec that is not resolved -> 2", r.returncode == 2 and "resolve" in r.stderr)
    r = taskq("spec", "export", "--spec", "/no/such.json", "--root", ROOT)
    ok("spec export --spec that is not JSON -> 2, one-line reason, no traceback", r.returncode == 2 and "--spec" in r.stderr and "Traceback" not in r.stderr)
    dest = os.path.join(T, "untouched")
    mistakes = [{k: v for k, v in sp.items() if k != "done"}, dict(sp, done=[]),
                dict(sp, params=[]), dict(sp, cmd=[])]
    for i, bad in enumerate(mistakes):
        for arg in ("-", json.dumps(bad)):
            r = taskq("spec", "import", "--spec", arg, "--src", src, "--dst", dest, "--root", ROOT,
                      stdin=json.dumps(bad) if arg == "-" else None)
            ok("spec import rejects an incomplete or invalid spec before touching the destination",
               r.returncode == 2 and not r.stdout and "--spec" in r.stderr and "Traceback" not in r.stderr and not os.path.exists(dest),
               (i, r.stdout, r.stderr))
    r = taskq("spec", "import", "--spec", "-", "--root", ROOT, stdin=spj)
    ok("spec import without --src and --dst -> 2", r.returncode == 2)
    ok("machines show --help exits 0", taskq("machines", "show", "--help").returncode == 0)
finally:
    shutil.rmtree(T, ignore_errors=True)

fixture.finish()

"""Tests for sites/names.py with the test recipes' pick and verify functions (testdata/plugins/recipes.py) and plain inputs, with a
fake dataset, training and inference results, sent and fetched by real names and verified.
Run: python3 queue/test_names.py"""
import json
import os
import shutil
import sys

from testdata import fixture  # noqa: E402
TMP = fixture.tmpdir(prefix="test_names_")
os.environ.setdefault("TASKQ_STATE", os.path.join(TMP, "state"))  # relay bookkeeping (cfg.state("relay")) in a temp dir
HERE = os.path.dirname(os.path.abspath(__file__))

fixture.use()
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "sites"))
import names as N  # noqa: E402
from testdata.sample import transfer  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import spec as S  # noqa: E402
import cfg  # noqa: E402
QR = cfg.rel("queue")  # queue/ under the repo root (scripts/taskq/queue when nested, queue in a standalone checkout)

DS = "D777_fake"
CASES = ["s101", "s101_b", "s102", "x-00582-000-syn"]
ROOT = os.path.join(TMP, "root")
PRE = os.path.join(ROOT, "prepared", DS)
DI = "PlanM_full"


def wj(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        json.dump(obj, f)


def wb(p, data):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb") as f:
        f.write(data)


ok = fixture.passed


def fails(fn, *a, has=""):
    try:
        fn(*a)
    except RelayError as e:
        assert has in str(e), (has, str(e))
        return
    raise AssertionError(f"expected a failure ({has})")


# ---------------- training ----------------
def setup():
    wj(os.path.join(PRE, "dataset.json"), dict(channel_names={"0000": "c0"}, labels={"background": 0, "a": 1},
                                               numTraining=4, file_ending=".dat", name=DS))
    wj(os.path.join(PRE, "PlanM.json"),
       dict(dataset_name=DS, plans_name="PlanM",
            configurations={"full": dict(data_identifier=DI, patch_size=[1, 2, 3]),
                            "custom": dict(inherits_from="full", batch_size=1)}))
    wj(os.path.join(PRE, "splits_final.json"), [dict(train=CASES[2:], val=CASES[:2]), dict(train=CASES[:2], val=CASES[2:])])
    wj(os.path.join(PRE, "fingerprint.json"), dict(spacings=[[1, 1, 1]] * 4))
    wj(os.path.join(PRE, "splits_final_v1.json"), [])
    for c in CASES:
        wb(os.path.join(PRE, "gt", c + ".dat"), b"gt" + c.encode())
        for suf in (".bin", "_lab.bin", ".meta"):
            wb(os.path.join(PRE, DI, c + suf), b"x" * 10 + suf.encode())
    other = os.path.join(ROOT, "prepared", "D716_base", DI)
    os.makedirs(other)
    p = os.path.join(PRE, DI, "s102.bin")
    os.replace(p, os.path.join(other, "s102.bin"))
    os.symlink(os.path.relpath(os.path.join(other, "s102.bin"), os.path.dirname(p)), p)


# ---------------- generic path ----------------
def path_setup():
    """On the store: an input dir (with a symlink pointing elsewhere), an input file, a glob, and an absolute path outside the
    store data dir. → task spec."""
    base = os.path.join(ROOT, "proj", "inputs", "cohortA")
    wb(os.path.join(base, "a", "x_0000.dat"), b"xa")
    wb(os.path.join(ROOT, "elsewhere", "y.dat"), b"yy")
    os.symlink(os.path.join(ROOT, "elsewhere", "y.dat"), os.path.join(base, "y_0000.dat"))
    wb(os.path.join(ROOT, "proj", "lists", "cases.txt"), b"x\ny\n")
    for c in ("c1", "c2"):
        wb(os.path.join(ROOT, "raw", "Set", c, f"{c}-seg.dat"), b"s" + c.encode())
        wb(os.path.join(ROOT, "raw", "Set", c, f"{c}-t1.dat"), b"t")
    ext = os.path.join(TMP, "boxonly", "ref.json")
    wb(ext, b"{}")
    out = "proj/analysis/thing/run1"
    cmd = (f"python3 tools/x.py --in {{data}}/proj/inputs/cohortA --list {{data}}/proj/lists/cases.txt --ref {ext} "
           f"--ref2 {ext}x --in2 {ROOT}/proj/inputs/cohortA --out {{data}}/{out}")
    return transfer(dict(key="probe/thing_run1", cmd=cmd, env="base", out=out, done=[".done", "a.csv|b.csv"],
                                     inputs=["proj/inputs/cohortA", "proj/lists/cases.txt", "raw/Set/*/*-seg.dat", ext],
                                     place=["site-res"], vars=dict(REF=ext),
                                     fetch=dict(exclude=[], extra=["*.json"], also=["proj/analysis/thing/shared"])))


def test_path():
    sp = path_setup()
    ex = N.export(sp, ROOT)
    pa = ex["params"]
    a_ext = "abs/" + os.path.join(TMP, "boxonly", "ref.json").lstrip("/")
    assert pa["place"] == ["site-res"] and pa["key"] == sp["key"] and pa["out"] == sp["out"], pa
    assert pa["inputs"] == ["proj/inputs/cohortA", "proj/lists/cases.txt", "raw/Set/*/*-seg.dat", a_ext], pa["inputs"]
    assert f"--ref {{data}}/{a_ext} " in pa["cmd"] and f"--ref2 {os.path.join(TMP, 'boxonly', 'ref.json')}x" in pa["cmd"], pa["cmd"]
    assert f"--in2 {ROOT}/proj/inputs/cohortA" in pa["cmd"], "paths inside the data dir but not inputs are left alone"
    assert pa["vars"] == dict(REF="{data}/" + a_ext), pa["vars"]
    remote = ex["spec"]
    assert remote["key"] == sp["key"] and remote["inputs"] == pa["inputs"] and remote["vars"] == pa["vars"], remote
    assert "place" not in remote and f"--ref {{data}}/{a_ext} " in str(remote["cmd"]), remote
    assert sp["inputs"][-1].startswith("/") and sp["vars"] != remote["vars"], sp
    assert ex["views"] == ["proj/inputs/cohortA"], ex["views"]
    fm = dict(ex["files"])
    assert fm["proj/inputs/cohortA/y_0000.dat"] == os.path.join(ROOT, "elsewhere", "y.dat")
    assert "proj/lists/cases.txt" in fm and fm[a_ext] == os.path.join(TMP, "boxonly", "ref.json")
    assert {f for f in fm if f.startswith("raw/")} == {"raw/Set/c1/c1-seg.dat", "raw/Set/c2/c2-seg.dat"}, fm
    assert ex["outs"] == [sp["out"], "proj/analysis/thing/shared"] and ex["cleanup"] == ex["outs"]
    ok("generic export: dirs become views, files and expanded globs keep the same relative paths, absolute paths outside the data dir go to abs/ and change in params; similar names are left alone")

    sp2 = dict(sp, inputs=[f"{ROOT}/proj/lists/cases.txt"], params=dict(sp["params"], inputs=[f"{ROOT}/proj/lists/cases.txt"],
                                                                                    cmd=f"cat {ROOT}/proj/lists/cases.txt"))
    ex2 = N.export(sp2, ROOT)
    assert ex2["params"]["inputs"] == ["proj/lists/cases.txt"] and ex2["params"]["cmd"] == "cat {data}/proj/lists/cases.txt", ex2["params"]
    assert ex2["views"] == [] and dict(ex2["files"]) == {"proj/lists/cases.txt": os.path.join(ROOT, "proj/lists/cases.txt")}
    ok("generic export: absolute paths inside the data dir become relative, params use {data}/..., and there are no views when only files are involved")

    fails(N.export, dict(sp, inputs=["raw/Set/*/*-none.dat"]), ROOT, has="no file on the store matches")
    fails(N.export, dict(sp, inputs=["proj/inputs/nothing"]), ROOT, has="no input")
    wb(os.path.join(ROOT, "proj", "analysis", "thing", "old.txt"), b"o")
    fails(N.export, dict(sp, inputs=["proj/analysis/thing"]), ROOT, has="overlaps output")
    ok("generic export: an unmatched glob, a missing input, or an overlapping view and output all fail")

    src = os.path.join(TMP, "path_src")
    wb(os.path.join(src, sp["out"], "a.csv"), b"1")
    wb(os.path.join(src, sp["out"], "sub", "p.dat"), b"2")
    wb(os.path.join(src, "proj/analysis/thing/shared", "s.txt"), b"3")
    wb(os.path.join(src, "proj/analysis/thing", "plans.json"), b"{}")
    wb(os.path.join(src, "logs", "tasks", S.safe(sp["key"]) + "__1_part1.log"), b"log")
    fails(N.import_, sp, src, os.path.join(TMP, "path_dst"), ROOT, has=".done")
    assert not os.path.exists(os.path.join(TMP, "path_dst"))
    wb(os.path.join(src, sp["out"], ".done"), b"")
    written = N.import_(sp, src, os.path.join(TMP, "path_dst"), ROOT)
    assert sorted(written) == sorted([f"{sp['out']}/a.csv", f"{sp['out']}/sub/p.dat", f"{sp['out']}/.done",
                                      "proj/analysis/thing/shared/s.txt", "proj/analysis/thing/plans.json",
                                      f"logs/tasks/{S.safe(sp['key'])}__1_part1.log"]), written
    ok("generic fetch: out, fetch.also, fetch.extra files in the parent and part logs land at the same relative paths; incomplete done markers fail")
    wb(os.path.join(src, "proj/analysis/thing", "notes.txt"), b"?")
    fails(N.import_, sp, src, os.path.join(TMP, "path_dst3"), ROOT, has="do not belong here")
    os.remove(os.path.join(src, "proj/analysis/thing", "notes.txt"))
    wb(os.path.join(src, "proj/inputs/cohortA", "stray.txt"), b"?")
    fails(N.import_, sp, src, os.path.join(TMP, "path_dst3"), ROOT, has="do not belong here")
    ok("generic fetch: files in the parent not in extra, and files in views, fail")


def test_rel():
    sp = dict(key="t/1")
    for bad, depth in (("a/..", 1), ("a/b/../c", 1), ("a/b/../c/d", 2), ("/etc/x", 1), ("", 1), (".", 1), ("a", 2)):
        fails(N._rel, sp, "file", bad, depth, has="must be inside the data dir")
    assert N._rel(sp, "file", "a/./b/") == "a/b" and N._rel(sp, "view", "a/b", 2) == "a/b"
    ok("paths in a spec: a .. anywhere (also one that normalises away), absolute, empty or the data dir itself are refused")


if __name__ == "__main__":
    setup()
    test_rel()
    test_path()
    shutil.rmtree(TMP)
    print("all passed")

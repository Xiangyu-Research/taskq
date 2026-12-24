#!/usr/bin/env python3
"""Resource limits shared by Slurm and resident workers, independent of the host's limits, through the real claim on a file queue."""
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from testdata import fixture
fixture.use()

from consumers import resident, slurm  # noqa: E402
import common as C  # noqa: E402
import spec  # noqa: E402
import taskq  # noqa: E402

ok = fixture.ok
root = Path(fixture.tmpdir())
proc = root / "cgroup"
group = root / "user" / "job"
group.mkdir(parents=True)
proc.write_text("0::/user/job\n")
(group / "memory.max").write_text("max")
(group.parent / "memory.max").write_text(str(60 * 2**30))
groups = C.memory_groups


def worker():
    return SimpleNamespace(ncpu=64, table_worker=lambda pick: dict(id="gpu", slots=2))


with patch.object(C, "memory_groups", lambda: groups(proc, root)), \
        patch.object(os, "sysconf", side_effect={"SC_PHYS_PAGES": 32 * 2**20, "SC_PAGE_SIZE": 4096}.get):
    w = worker()
    resident.setup(w)
    cap = C.slot_memory_mb(C.memory_limit_mb(), w.slots)
    ok("resident memory is bounded by the parent cgroup and divided between slots",
       cap == 30 * 1024 and spec.compare({"mem": "30G"}, mem_mb=cap) == ([], []) and spec.compare({"mem": "32G"}, mem_mb=cap)[0])
    (group / "memory.max").write_text("broken")
    ok("an unreadable memory limit is unknown, not zero", C.memory_limit_mb() is None)
    proc.write_text("4:cpu:/task\n7:memory:/task\n")
    task = root / "memory" / "task"
    task.mkdir(parents=True)
    (task / "memory.limit_in_bytes").write_text(str(2**30))
    ok("v1 cgroups also constrain an allocation", C.memory_limit_mb(4096) == 1024)
    proc.unlink()
    ok("missing cgroup metadata leaves the memory limit unknown", C.memory_limit_mb() is None)

with patch.dict(os.environ, dict(SLURM_JOB_ID="1", SLURM_CPUS_PER_TASK="8", SLURM_MEM_PER_CPU="2048"), clear=True), \
        patch.object(C, "memory_groups", return_value=()):
    w = worker()
    slurm.setup(w)
    ok("Slurm per-CPU memory follows the actual allocation and slot count",
       C.slot_cpus(w.ncpu, w.slots) == 4 and C.slot_memory_mb(w.mem_alloc, w.slots) == 8192)
    w.ncpu = 4
    slurm.setup(w)
    ok("a narrower CPU affinity still applies", w.ncpu == 4 and w.mem_alloc == 8192)
    os.environ["SLURM_MEM_PER_NODE"] = "invalid"
    w = worker()
    try:
        slurm.setup(w)
    except ValueError:
        ok("malformed limits reject setup while retaining drain and deadline checks",
           w.control_worker_id == "gpu" and w.get_end == slurm.end_time and w.term_rc == 143)
    else:
        ok("malformed limits reject setup", False)

with patch.object(taskq.time, "time", return_value=100):
    fits = taskq.allocation_fits
    ok("resident has no deadline and an unknown Slurm time does not block", fits(None) and fits(0))
    ok("claim needs strictly more than MIN_LEFT, and no extra startup allowance", not fits(200, 100) and fits(201, 100))
    ok("an expired allocation cannot start", not fits(99) and not fits(100))

import consume  # noqa: E402

HERE = os.path.dirname(os.path.abspath(taskq.__file__))
BIG = {"mem": "64G", "gpu_mem": 48}
GB = 2**30
cg = root / "claim"
(cg / "job").mkdir(parents=True)
(cg / "proc").write_text("0::/job\n")
os.environ.update(TASKQ_ROOT=str(root / "r"), TASKQ_DATA=str(root / "data"), TASKQ_MACHINE="site-slurm2", WORKER_DEVICE="gpu",
                  CUDA_VISIBLE_DEVICES="0,1", SLURM_JOB_ID="77", TASKQ_HANDOFF="")
for k in ("SLURM_MEM_PER_CPU", "SLURM_CPUS_PER_TASK", "SLURM_CPUS_ON_NODE", "SLURM_ARRAY_JOB_ID"):
    os.environ.pop(k, None)


def card(i, total, uuid=None):
    return [str(i), uuid or f"GPU-{i}{total}", "0", str(total)]


def queue(name, **tasks):
    """A fresh executor queue holding tasks {key: res}, in the order given."""
    q = root / "queues" / name
    fixture.write(str(q / "tasks.jsonl"))
    os.environ["TASKQ_DIR"] = str(q)
    for k, res in tasks.items():
        s = fixture.run(os.path.join(HERE, "testdata", "sample.py"), "spec", f"key={k}", "cmd=true", "env=base", f"out=out/{k}",
                        "done=ok.txt", "res=" + json.dumps(res))
        a = fixture.run(os.path.join(HERE, "taskq.py"), "add", "--nice", "0", "--frozen-stdin", input=s.stdout)
        assert s.returncode == 0 and a.returncode == 0, (s.stderr[-400:], a.stderr[-400:])
    return q


def records(q):
    """Every file the queue holds besides its task list and lock: claims, skips, failures, missing inputs, releases."""
    return sorted(str(p.relative_to(q)) for p in q.rglob("*") if p.is_file() and p.parts[len(q.parts)] != "tasks.jsonl" and not p.parts[len(q.parts)].startswith("lock"))


def job(mb, slots=1):
    os.environ["SLURM_MEM_PER_NODE"] = str(mb)
    w = consume.Worker()
    w.table_worker = lambda pick: dict(id="gpu", slots=slots)
    w.configure()
    return w


def claim(w, rows, *, cgroup=True, phys=512 * GB):
    """One admission and claim through the worker's own path: live card query, cgroup tree and RAM as given."""
    pages = {"SC_PHYS_PAGES": phys // 4096, "SC_PAGE_SIZE": 4096}
    with patch.object(C, "memory_groups", (lambda *_: groups(cg / "proc", cg)) if cgroup else (lambda *_: None)), \
            patch.object(os, "sysconf", side_effect=pages.get), patch.object(C, "gpu_query", lambda *a, **k: rows):
        can, why = w.can_add()
        assert can, why
        rc, run, err = w.claim("jt")
        w.runs.clear()
    refused = json.loads(err.split(taskq.proto.NEXT_REFUSED, 1)[1].splitlines()[0]) if taskq.proto.NEXT_REFUSED in err else {}
    return rc, run.key if rc == 0 else None, refused


NOTHING = taskq.proto.EXIT["nothing"]
small = [card(0, 24576), card(1, 24576)]
large = [card(0, 49152), card(1, 49152)]
(cg / "job" / "memory.max").write_text("max")
q = queue("small", **{"t/big": BIG})
rc, got, refused = claim(job(32 * 1024), small)
ok("a 32 GB allocation with 24 GB cards gets no lease for a task needing 64 GB and 48 GB, and the queue records nothing",
   rc == NOTHING and refused == {"limits": 1} and records(q) == [], (rc, refused, records(q)))
for what, mb, rows, cgroup in (("both unknown", 64 * 1024, None, False), ("RAM unknown", 64 * 1024, large, False),
                               ("card memory unknown", 64 * 1024, None, True)):
    q = queue(what.replace(" ", "_"), **{"t/big": BIG, "t/plain": {}})
    rc, got, refused = claim(job(mb), rows, cgroup=cgroup)
    ok(f"{what}: the task needing 64 GB and 48 GB is skipped unproven and the next task with no requirement is claimed",
       rc == 0 and got == "t/plain" and refused == {} and records(q) == [f"claims/{taskq.proto.safe('t/plain')}/info"],
       (rc, got, refused, records(q)))
    q = queue(what.replace(" ", "_") + "_alone", **{"t/big": BIG})
    rc, got, refused = claim(job(mb), rows, cgroup=cgroup)
    ok(f"{what}: alone, it is refused as unproven with nothing written",
       rc == NOTHING and refused == {"unproven": 1} and records(q) == [], (rc, refused, records(q)))
q = queue("fits", **{"t/big": BIG})
rc, got, _ = claim(job(64 * 1024), large)
info = (q / "claims" / taskq.proto.safe("t/big") / "info").read_text() if rc == 0 else ""
ok("64 GB allocated with 48 GB cards: the lease is granted to this job", rc == 0 and got == "t/big" and "77" in info, (rc, info))

q = queue("recover", **{"t/big": BIG})
w = job(64 * 1024)
first = claim(w, None, cgroup=False)
second = claim(w, large)
ok("after the RAM and card probes fail, the next scan reads them again and claims without a restart",
   first[0] == NOTHING and first[2] == {"unproven": 1} and second[:2] == (0, "t/big"), (first, second))

q = queue("dual", **{"t/big": BIG})
rc, _, refused = claim(job(64 * 1024), [card(0, 49152), card(1, 24576)])
ok("two cards of different size: the smaller card decides", rc == NOTHING and refused == {"limits": 1}, refused)

q = queue("swap", **{"t/big": BIG})
w = job(64 * 1024)
before = claim(w, small)
after = claim(w, [card(0, 81920, "GPU-new0"), card(1, 81920, "GPU-new1")])
ok("cards replaced with larger ones: the new totals are used at the next claim", before[0] == NOTHING and after[:2] == (0, "t/big"),
   (before, after))
q = queue("swap_fail", **{"t/big": BIG, "t/next": BIG})
w = job(64 * 1024)
seen = claim(w, large)
lost = claim(w, None)
ok("a card total once read is not reused after a failed probe: the next task needing 48 GB waits for proof",
   seen[:2] == (0, "t/big") and lost[0] == NOTHING and lost[2] == {"unproven": 1}, (seen, lost))

q = queue("node", **{"t/big": BIG})
rc, _, refused = claim(job(32 * 1024), large, phys=1024 * GB)
ok("a Slurm allocation smaller than its node limits the task, not the node's RAM", rc == NOTHING and refused == {"limits": 1}, refused)
q = queue("slots", **{"t/big": BIG})
rc, _, refused = claim(job(64 * 1024, slots=2), large)
q2 = queue("slots_room", **{"t/big": BIG})
rc2, got2, _ = claim(job(128 * 1024, slots=2), large)
ok("two tasks at once share the allocation: 64 GB holds two 32 GB slots, 128 GB two 64 GB slots",
   rc == NOTHING and refused == {"limits": 1} and (rc2, got2) == (0, "t/big"), (rc, refused, rc2))
(cg / "job" / "memory.max").write_text(str(48 * GB))
q = queue("cgroup", **{"t/big": BIG})
rc, _, refused = claim(job(64 * 1024), large)
ok("a cgroup below the allocation caps it", rc == NOTHING and refused == {"limits": 1}, refused)
(cg / "job" / "memory.max").write_text("broken")
q = queue("cgroup_bad", **{"t/big": BIG})
rc, _, refused = claim(job(64 * 1024), large)
ok("an unreadable cgroup leaves RAM unproven: no lease", rc == NOTHING and refused == {"unproven": 1} and records(q) == [], refused)
fixture.finish()

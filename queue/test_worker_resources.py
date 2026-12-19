#!/usr/bin/env python3
"""Resource limits shared by Slurm and resident workers, independent of the host's limits."""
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
    cap = w.mem_mb // w.slots
    ok("resident memory is bounded by the parent cgroup and divided between slots",
       cap == 30 * 1024 and spec.fits({"mem": "30G"}, mem_mb_=cap)[0] and not spec.fits({"mem": "32G"}, mem_mb_=cap)[0])
    (group / "memory.max").write_text("broken")
    ok("an unreadable memory limit cannot authorize a hard requirement", C.memory_limit_mb() == 0)
    proc.write_text("4:cpu:/task\n7:memory:/task\n")
    task = root / "memory" / "task"
    task.mkdir(parents=True)
    (task / "memory.limit_in_bytes").write_text(str(2**30))
    ok("v1 cgroups also constrain an allocation", C.memory_limit_mb(4096) == 1024)
    proc.unlink()
    ok("missing cgroup metadata cannot authorize hard memory requirements", C.memory_limit_mb() == 0)

with patch.dict(os.environ, dict(SLURM_JOB_ID="1", SLURM_CPUS_PER_TASK="8", SLURM_MEM_PER_CPU="2048"), clear=True), \
        patch.object(C, "memory_groups", return_value=()):
    w = worker()
    slurm.setup(w)
    ok("Slurm per-CPU memory follows the actual allocation and slot count",
       C.slot_cpus(w.ncpu, w.slots) == 4 and w.mem_mb // w.slots == 8192)
    w.ncpu = 4
    slurm.setup(w)
    ok("a narrower CPU affinity still applies", w.ncpu == 4 and w.mem_mb == 8192)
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
    fits = taskq._allocation_fits
    ok("resident has no deadline, unknown Slurm time accepts only resumable or untimed work",
       fits(None, 5000) and fits(0, 0) and not fits(0, 1))
    ok("claim needs strictly more than MIN_LEFT, and no extra startup allowance",
       not fits(200, 0, 100) and fits(201, 101, 100) and not fits(201, 102, 100))
    ok("an expired allocation cannot start even resumable work", not fits(99, 0))
fixture.finish()

#!/usr/bin/env python3
"""Worker admission and sampling with simulated GPU telemetry. No GPU or live queue needed."""
import os
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from testdata import fixture

fixture.use()
import common as C  # noqa: E402
import proto  # noqa: E402
from consume import Worker  # noqa: E402
from consumers import gpu_idle, gpu_share  # noqa: E402

ok = fixture.ok
os.environ.pop("WORKER_TEST_GPU", None)
a = ["0", "GPU-aaa", "10", "81920"]
b = ["1", "GPU-bbb", "2500", "16384"]
cards = [a, b]
sel = ["-i", "0,1"]
pid = str(os.getpid())
worker = SimpleNamespace(nvsel=sel, gpu_wait=None, gpu_gb=None, say=Mock(), runs={}, gpu_samples=(),
                         changed=0, ADD_AFTER=900, UTIL_MAX=90, pad_base=None,
                         gpu_quiet=None, idle_since=1, GPU_QUIET=0, GPU_OTHERS_MB=1024, GPU_OTHERS_UTIL=10)


def admit(rows, apps=()):
    with patch.object(C, "gpu_query", side_effect=[rows, apps]) as query:
        why = gpu_share.admit(worker, resident=True)
        assert query.call_count <= 2 and all(call.args[:2] == tuple(worker.nvsel) and call.kwargs["timeout"] <= 2
                                             for call in query.call_args_list)
        return why


for row in (None, [], [a], [a, a], [a, ["1", "GPU-aaa", "5", "64"]], [a, ["2", "GPU-ccc", "5", "64"]],
            [a, ["1", "GPU-bbb", "[N/A]", "64"]], [a, ["1", "GPU-bbb", "100", "64"]]):
    assert admit(row) and worker.gpu_gb is None and worker.gpu_wait
ok("failed, missing, duplicate, mismatched or malformed cards block resident claims and throttle repeated logs", worker.say.call_count == 1)
ok("another user's memory on the second card blocks the allocation", admit(cards) == "GPU busy")
mine = ["GPU-bbb", pid, "2000"]
ok("capacity recovers on the next probe and 1024 MiB of others is allowed", admit(cards, [["GPU-bbb", pid, "1476"]]) is None
   and worker.gpu_wait is None and worker.gpu_gb == 16)
ok("1025 MiB of others on one GPU blocks", admit(cards, [["GPU-bbb", pid, "1475"]]) == "GPU busy")
ok("memory of a process we cannot identify counts as someone else's",
   admit(cards, [mine, ["GPU-aaa", "99999999", "5"]]) is None and admit(cards, [["GPU-bbb", "99999999", "2000"]]) == "GPU busy")
one, desktop = ["-i", "0"], ["0", "GPU-aaa", "734", "81920"]
worker.nvsel, worker.GPU_QUIET = one, 900
worker.runs, worker.changed, worker.next_beat = {1: None, 2: None}, time.time(), time.monotonic() + 60
with patch.object(C, "gpu_memory", return_value={"GPU-aaa": (60000, 81920)}), patch.object(
        C, "gpu_query", return_value=[["GPU-aaa", pid, "30000"]]):
    assert gpu_share.admit(worker, resident=False, releasing=os.getsid(0)) is None
    assert gpu_share.admit(worker, resident=False, releasing=-1)
    assert gpu_share.admit(worker, resident=False, replacing=True)
worker.runs.pop(1)
with patch.object(C, "gpu_memory", return_value={"GPU-aaa": (30000, 81920)}):
    assert gpu_share.admit(worker, resident=False)
    assert gpu_share.admit(worker, resident=False, replacing=True) is None
worker.runs, worker.changed = {}, 0
ok("a replacement checks live memory before stopping and after exit without a second utilization cooldown", True)


def at(t, util, card=desktop, apps=()):
    worker.gpu_samples = (*worker.gpu_samples[-9:], (t - 1, {"GPU-aaa": util}))
    with patch.object(gpu_idle.time, "time", return_value=t):
        return admit([card + ["0"] if worker.idle_since else card], apps)


apps = [["GPU-aaa", "1", "513"]]
t0 = 1000000
ok("another account's small idle process does not block, but the card must stay idle for GPU_QUIET",
   all(at(t0 + n, 1, apps=apps) for n in range(0, 900, 60)) and at(t0 + 900, 1, apps=apps) is None)
t0 += 10000
worker.gpu_quiet = None
assert all(at(t0 + n, 0) for n in range(0, 600, 60)) and at(t0 + 600, 80) == "GPU busy"
ok("high utilization with little memory starts the wait again", all(at(t0 + n, 0) for n in range(660, 1560, 60)) and at(t0 + 1560, 0) is None)
t0 += 10000
worker.gpu_quiet = None
assert all(at(t0 + n, 0) for n in range(0, 600, 60)) and at(t0 + 600, 0, ["0", "GPU-aaa", "3000", "81920"]) == "GPU busy"
ok("someone's memory starts the wait again", all(at(t0 + n, 0) for n in range(660, 1560, 60)) and at(t0 + 1560, 0) is None)
worker.gpu_quiet = None
at(t0 + 5000, 0)
with patch.object(gpu_idle.time, "time", return_value=t0 + 6000):
    ok("a long gap in live probes breaks the idle period", admit([desktop + ["0"]]) is not None)
t0 += 10000
worker.gpu_quiet, worker.idle_since = None, 0
ok("no wait right after our own training, whose samples do not count", at(t0, 99) is None)
worker.idle_since = t0
ok("nor when nothing was claimable then", at(t0 + 60, 0) is None)

# Both cards are logged once per minute even while their workers are off.
logs = Path(fixture.tmpdir())
now = time.mktime(time.strptime("2026-02-01 00:05:00", "%Y-%m-%d %H:%M:%S"))


def history(change=None):
    for path in logs.glob("*.csv"):
        path.unlink()
    for age in range(960, 0, -60):
        tm = time.localtime(now - age)
        path = logs / time.strftime(proto.GPU_LOG_FILE, tm)
        with path.open("a") as f:
            stamp = time.strftime("%Y-%m-%d %H:%M:%S", tm)
            for row in (change or {}).get(age, ["0,10,1024,81920", "1,0,20,16384"]):
                print(f"{stamp},{row},,,,", file=f)
    worker.gpu_quiet, worker.gpu_wait, worker.gpu_samples = None, None, ()


def claim(sec=0, rows=None, uptime=3600):
    with (patch.dict(os.environ, GPU_LOG_DIR=str(logs)), patch.object(time, "time", return_value=now + sec),
          patch.object(time, "clock_gettime", return_value=uptime)):
        return admit(rows or [a + ["0"]])


history({60: ["0,0,20,81920", "0,0,20,81920", "1,99,2048,16384"]})
worker.nvsel = ["-i", "GPU-a"]
ok("first claim uses the selected UUID's index across months, ignoring other cards and repeated process rows", claim() is None)
worker.nvsel = sel
worker.gpu_quiet = None
ok("all selected cards need a full idle history", claim(rows=[a + ["0"], ["1", "GPU-bbb", "20", "16384", "0"]]) is not None)
worker.nvsel = one
for bad in ([], ["1,0,20,16384"], ["0,11,20,81920"], ["0,0,1025,81920"], ["0,N/A,20,81920"], ["0,0,20,4096"]):
    history({420: bad})
    assert claim() and worker.gpu_quiet[0] == now - 360, bad
ok("a gap, absent card, busy, malformed or mismatched sample leaves only the continuous idle suffix",
   all(claim(sec) for sec in range(60, 540, 60)) and claim(540) is None)
history()
ok("history before boot cannot count", claim(uptime=310) and worker.gpu_quiet[0] == now - 300)
for row in (a + ["11"], a + ["N/A"], ["0", "GPU-aaa", "1025", "81920", "0"]):
    history()
    assert claim(rows=[row]) and claim(60) and worker.gpu_quiet[0] == now + 60
fixture.passed("a live busy or unknown reading overrides clean history and cannot be undone by rereading it")
history({60: []})
ok("stale log cannot advance the start", claim() and worker.gpu_quiet[0] == now)
worker.nvsel, worker.GPU_QUIET, worker.gpu_quiet, worker.gpu_samples, worker.idle_since = sel, 0, None, (), 1
for bad in (None, [["GPU-aaa", "", "20"]], [mine, mine], [["GPU-ccc", pid, "0"]], [["", "5"]]):
    assert "cannot be checked" in admit(cards, bad)
worker.nvsel = ["-i", "GPU-a"]
ok("match by UUID prefix, including a valid empty process list", admit([a]) is None and admit([b]) is not None)
with patch.object(C, "gpu_query", return_value=cards):
    ok("multiple visible cards without a selection are ambiguous", not C.gpu_memory([]))
for error in (FileNotFoundError(), subprocess.TimeoutExpired("nvidia-smi", 2)):
    with patch("subprocess.run", side_effect=error):
        assert not C.gpu_memory(sel)
        assert gpu_idle.probe(sel, {"GPU-aaa": (0, 200)})[0] == "unknown"
fixture.passed("missing or timed out nvidia-smi blocks admission")

worker.runs = {7: SimpleNamespace(detached=True)}
worker.next_beat = 0
with patch.object(C, "gpu_query") as query:
    ok("renewal takes priority over GPU probes", gpu_share.admit(worker, resident=True) == "heartbeat due" and not query.called)
worker.next_beat = time.monotonic() + 60
worker.gpucsv = Path(fixture.tmpdir()) / "gpu.csv"
worker.gpucsv.write_text("t, 0, 10 MiB, 81920 MiB, 10 %\n" * 10)
ok("orphaned training still gates a second slot, old CSV samples never count", admit([a]) == "not enough GPU records")
worker.changed = time.time()
ok("a recent start blocks a second slot", admit([a]) == "just started, waiting a bit")
worker.changed = 0
worker.mon_stop = Mock()
worker.mon_stop.is_set.side_effect = [False] * 12 + [True]
monitor = [[["t", "0", "10 MiB", "81920 MiB", f"{value} %", "GPU-aaa"]] for value in [0, 0] + [95] * 10]
with patch.object(C, "gpu_query", side_effect=monitor):
    Worker.monitor(worker)
ok("only last ten rounds count and CSV format is preserved", len(worker.gpu_samples) == 10
   and worker.gpucsv.read_text().endswith("t, 0, 10 MiB, 81920 MiB, 95 %\n") and admit([a]) == "GPU utilization 95%")
now = time.time()
samples = tuple((now - n * 60, {"GPU-aaa": 10, "GPU-bbb": 20}) for n in reversed(range(10)))
worker.gpu_samples = samples[:-3]
ok("stale data cannot authorize another slot", "not enough" in admit([a]))
worker.gpu_samples = samples[-4:]
ok("each GPU needs five valid samples", "not enough" in admit([a]))
worker.gpu_samples = samples[-5:]
high = ["0", "GPU-aaa", "60000", "81920"]
ok("residual training with high memory blocks a second slot", "not enough GPU memory" in admit([high], [["GPU-aaa", pid, "60000"]]))
with patch.object(gpu_share.gpu_pad, "pad_now", return_value=30000):
    ok("a single card can recover pad memory", admit([high], [["GPU-aaa", pid, "60000"]]) is None)
    worker.nvsel = sel
    ok("aggregate pad memory cannot release a saturated card", "not enough GPU memory" in admit([high, b], [["GPU-aaa", pid, "60000"], mine]))
worker.gpu_samples = samples + ((now, {"GPU-aaa": 10}),)
ok("every selected GPU must still be reporting", "not enough" in admit(cards, [mine]))
worker.gpu_samples = samples
ok("all selected GPUs have fresh samples", admit(cards, [mine]) is None)
ok("prior training cannot contribute samples", gpu_share.utilization(samples, {"GPU-aaa": (10, 81920)}, now - 180, now) == (10, 3))
worker.runs.clear()
worker.nvsel = ["-i", "1"]
with patch.object(C, "gpu_query", side_effect=[None, [b]]):
    ok("a failed probe forgets the card memory measured before (the cards may have changed); the next probe reads it again",
       worker.gpu_gb == 16 and gpu_share.admit(worker, resident=False) is None and worker.gpu_gb is None
       and gpu_share.admit(worker, resident=False) is None and worker.gpu_gb == 16)
worker.gpu_gb = None
with patch.object(C, "gpu_query", side_effect=[None, [b]]):
    ok("never measured: a failed probe leaves it unknown, then the next one reads it", gpu_share.admit(worker, resident=False) is None
       and worker.gpu_gb is None and gpu_share.admit(worker, resident=False) is None and worker.gpu_gb == 16)
fixture.finish()

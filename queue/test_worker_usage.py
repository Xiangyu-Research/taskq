#!/usr/bin/env python3
"""A worker's usage report (proto.QUEUE["usage"]): what it and its tasks use, read back by the status operation."""
import json
import os
import subprocess
import sys
import time
from unittest.mock import patch

from testdata import fixture

fixture.use()
import consume as C  # noqa: E402
import site_ops as SO  # noqa: E402
import taskq  # noqa: E402

w = C.Worker.__new__(C.Worker)
w.qdir = fixture.tmpdir()
w.W, w.host, w.ncpu, w.mem_mb, w.end = "4242", "n1", 2, 4096, int(time.time()) + 3600
w.gpu_samples, w.gpu_mem = ((int(time.time()), {"u0": 80, "u1": 60}),), [3000, 16000]
w.usage_due, w.usage_ticks, w.usage_at = 0, {}, None
busy = subprocess.Popen([sys.executable, "-c", "while True: pass"], start_new_session=True)
try:
    r = C.Run(busy.pid, "runs/a/train", token="t")
    r.sid = busy.pid
    w.runs = {busy.pid: r}
    clock = [1000.0]
    with patch.object(C.time, "monotonic", lambda: clock[0]):
        w.report_usage()
        first = w.usage_at
        time.sleep(1.5)
        w.report_usage()
        fixture.ok("a report is rewritten only once its interval has passed", first is not None and w.usage_at == first)
        clock[0] += C.proto.WORKER_USAGE_EVERY
        w.report_usage()
    path = w.usage_file()
    with open(path) as f:
        report = json.load(f)
    fixture.ok("the report has the fields of WORKER_USAGE, its tasks, its job's end and the mean GPU use",
               tuple(report) == C.proto.WORKER_USAGE and report["tasks"] == ["runs/a/train"] and report["ends"] == w.end
               and report["gpu_util"] == 70 and (report["gpu_used"], report["gpu_total"]) == (3000, 16000)
               and report["mem_limit"] == 4096 and report["cpus"] == 2, report)
    fixture.ok("CPU use counts the task's session, as a share of the worker's cpus",
               report["cpu"] is not None and 20 <= report["cpu"] <= 100 and report["mem_used"] > 0, report)
finally:
    busy.kill()
    busy.wait()

with patch.object(taskq, "TQ", w.qdir):
    fixture.ok("the status operation returns fresh reports", [x["worker"] for x in SO.worker_usage()] == ["4242"])
    old = dict(report, worker="old", sampled=int(time.time()) - C.proto.WORKER_USAGE_FRESH - 5)
    with open(os.path.join(os.path.dirname(path), "old.json"), "w") as f:
        json.dump(old, f)
    with open(os.path.join(os.path.dirname(path), "bad.json"), "w") as f:
        f.write("{")
    fixture.ok("an old or unreadable report is left out", [x["worker"] for x in SO.worker_usage()] == ["4242"])
    w.mon_stop = C.threading.Event()
    w.finish()
    fixture.ok("a worker that ends removes its report", not os.path.exists(path)
               and [x["worker"] for x in SO.worker_usage()] == [])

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
w.W, w.host, w.ncpu, w.mem_alloc, w.end = "4242", "n1", 2, 4096, int(time.time()) + 3600
w.gpu_samples, w.gpu_mem = ((int(time.time()), {"u0": 80, "u1": 60}),), [3000, 16000]
w.usage_due, w.usage_ticks, w.usage_at = 0, {}, None
w.refused, w.idle_since, w.scanned, w.gate, w.pending_exits, w.held_since = None, 0, None, None, {}, None
busy = subprocess.Popen([sys.executable, "-c", "while True: pass"], start_new_session=True)
try:
    r = C.Run(busy.pid, "runs/a/train", token="t")
    r.sid = busy.pid
    w.runs = {busy.pid: r}
    clock = [1000.0]
    with patch.object(C.time, "monotonic", lambda: clock[0]), patch.object(C.C, "memory_limit_mb", lambda allocated=None: allocated):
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
    fixture.ok("a worker that has not tried to claim yet (its slots filled by adopted runs) reports its refusals as unknown, its"
               " memory limit read at report time; a busy one has no idle time",
               report["refused"] is None and report["idle_since"] is None and report["mem_limit"] == 4096 and not hasattr(w, "mem_mb"), report)
    fixture.ok("the report has the fields of WORKER_USAGE, its tasks, its job's end and the mean GPU use",
               tuple(report) == C.proto.WORKER_USAGE and report["tasks"] == ["runs/a/train"] and report["ends"] == w.end
               and report["gpu_util"] == 70 and (report["gpu_used"], report["gpu_total"]) == (3000, 16000)
               and report["mem_limit"] == 4096 and report["cpus"] == 2, report)
    fixture.ok("a worker that has not run a claim round yet reports its claiming as unknown",
               (report["claiming"], report["claiming_why"]) == (None, None), report)
    fixture.ok("CPU use counts the task's session, as a share of the worker's cpus",
               report["cpu"] is not None and 20 <= report["cpu"] <= 100 and report["mem_used"] > 0, report)
finally:
    busy.kill()
    busy.wait()

left = C.Run(123456, "runs/b/linger", token="fixture")
left.detached = True
saved_runs, saved_slots, w.runs, w.slots, w.usage_due = w.runs, getattr(w, "slots", 1), {left.pid: left}, 1, 0
with patch.object(w, "cpu_ticks", lambda: ({}, 0)):
    w.report_usage()
with open(w.usage_file()) as f:
    lingering = json.load(f)


w.handoff_error, w.setup_error, w.device = None, None, "cpu"
with patch.object(C.drain, "admit", lambda _w: None):
    full = w.can_add()
fixture.ok("case G: a session left after its wrapper exited holds its one slot: the report lists it as held and cleaning, never"
           " idle, and no further claim is admitted",
           w.occupancy() == (["runs/b/linger"], ["runs/b/linger"], []) and lingering["tasks"] == ["runs/b/linger"]
           and lingering["cleaning"] == ["runs/b/linger"] and lingering["idle_since"] is None and not full[0]
           and "1 still cleaning up" in full[1], (w.occupancy(), lingering, full))
stuck = C.Run(123457, "runs/c/train", token="fixture")
w.runs, w.slots, w.usage_due = {left.pid: left, stuck.pid: stuck, 123458: C.Run(123458, "runs/d/train", token="fixture")}, 3, 0
w.pending_exits = {"runs/e/done": ("tok", 1e18, "release", ())}
with patch.object(w, "cpu_ticks", lambda: ({}, 0)), patch.object(C.drain, "admit", lambda _w: None):
    w.report_usage()
    full = w.can_add()
with open(w.usage_file()) as f:
    several = json.load(f)
fixture.ok("several runs, one of them stuck after its wrapper: all three hold slots, only the stuck one is cleaning, and a result"
           " still being delivered holds no slot but stays excluded",
           several["tasks"] == ["runs/b/linger", "runs/c/train", "runs/d/train"] and several["cleaning"] == ["runs/b/linger"]
           and w.occupancy().settling == ["runs/e/done"] and not full[0] and "all 3 slots held" in full[1], (several, full))
w.held_since, w.usage_due = 1_700_000_000, 0
with patch.object(w, "cpu_ticks", lambda: ({}, 0)):
    w.report_usage()
with open(w.usage_file()) as f:
    held = json.load(f)
fixture.ok("a held worker's report carries when the hold began, and none otherwise",
           held["held_since"] == 1_700_000_000 and several["held_since"] is None, (held, several))
w.held_since = None
w.slots = 4
with patch.object(C.drain, "admit", lambda _w: None):
    fixture.ok("a settling result does not take a device slot", w.can_add() == (True, None))
with patch.object(C.drain, "admit", lambda _w: "drained (fixture)"):
    gate, why = w.admission()
    shown = C.claiming(gate, why == "full", True)
w.slots = 3
with patch.object(C.drain, "admit", lambda _w: "drained (fixture)"):
    gate3, why3 = w.admission()
fixture.ok("claiming: a busy worker with a free slot refused by its drain does not claim and says why; only all slots held counts"
           " as still claiming", shown == (False, "drained (fixture)") and why3 == "full"
           and C.claiming(gate3, why3 == "full", True) == (True, None), (shown, gate3, why3))
w.slots = 4
w.runs, w.slots, w.usage_due, w.pending_exits = saved_runs, saved_slots, 0, {}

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

data = fixture.tmpdir()
logs = os.path.join(data, C.proto.WORKER_LOGS)
os.makedirs(logs)
with open(os.path.join(logs, C.proto.WORKER_GPU_LOG.format("777")), "w") as f:
    f.write("2026/12/20 10:00:00.000, 0, 100 MiB, 80000 MiB, 10 %\n"
            "2026/12/20 10:01:00.000, 0, 60000 MiB, 81920 MiB, 90 %\n2026/12/20 10:01:00.001, 1, 2000 MiB, 81920 MiB, 70 %\n")
with open(os.path.join(logs, C.proto.WORKER_GPU_LOG.format("778")), "w") as f:
    f.write("2026/12/20 10:00:00.000, 0, 100 MiB, 80000 MiB, 0 %\n")
with patch.object(taskq, "TQ", w.qdir):
    older = {r["worker"]: r for r in SO.worker_usage(data)}
fixture.ok("a GPU log's very first row is a sample", older["778"]["gpu_used"] == 100 and older["778"]["gpu_util"] == 0)
fixture.ok("a worker without a report (older bundle) gets the GPU part from its GPU log's last sample",
           tuple(older["777"]) == C.proto.WORKER_USAGE and (older["777"]["gpu_util"], older["777"]["gpu_used"], older["777"]["gpu_total"])
           == (80, 62000, 163840) and older["777"]["tasks"] is None, older)

import relay  # noqa: E402
with patch.object(relay.HS, "site", return_value=dict(time=1000, job_usage={"9": dict(cpu_time=100, cpus=4)})):
    cpu = relay.job_cpu("x", {"9": dict(cpu_time=340, cpus=4), "10": dict(cpu_time=5, cpus=2)}, 1100)
fixture.ok("the hub turns two readings of a job's CPU time into the share of its cpus used between them",
           cpu["9"]["cpu"] == 60.0 and cpu["10"]["cpu"] is None)

X = C.proto.EXIT
said = []
with patch.object(C, "say", said.append):
    w.refused = None
    w.note_refused(X["nothing"], C.proto.NEXT_REFUSED + json.dumps({"limits": 3, "env": 1}))
    w.note_refused(X["nothing"], C.proto.NEXT_REFUSED + json.dumps({"limits": 2}))
    fixture.ok("nothing to claim: the most common refusal and its count are kept, and said once while it stays the same",
               w.refused == dict(code="limits", n=2) and len(said) == 1 and "3 tasks need more memory" in said[0], (w.refused, said))
    w.note_refused(X["nothing"], "")
    fixture.ok("nothing to claim without a refusal line: none refused", w.refused == {})
    for err in (C.proto.NEXT_REFUSED + "{", C.proto.NEXT_REFUSED + json.dumps({"bogus": 1})):
        w.refused = dict(code="env", n=1)
        w.note_refused(X["nothing"], err)
        fixture.ok("an unreadable refusal line changes nothing", w.refused == dict(code="env", n=1))
    w.note_refused(X["next_ok"], "")
    fixture.ok("a claim clears the refusal", w.refused == {})
    w.refused, w.scanned = dict(code="env", n=1), 1000
    w.note_refused(X["paused"], "boom")
    fixture.ok("a queue error makes the refusal unknown and keeps the last scan time", w.refused is None and w.scanned == 1000)
    w.note_refused(X["nothing"], C.proto.NEXT_REFUSED + json.dumps({"env": 2}))
    fixture.ok("recovery after a queue error: the next scan's refusal and time are reported again",
               w.refused == dict(code="env", n=2) and w.scanned > 1000)
    w.refused = dict(code="env", n=2)
    w.note_refused(X["paused"], "")
    fixture.ok("a claim not attempted (a queue command still running) leaves the scan result as it was", w.refused == dict(code="env", n=2))

fixture.ok("claiming: the worker's own verdict; no gate claims, a busy worker whose slots are taken still claims, a gate that is not "
           "about adding to running work, or an admit gate with nothing running, does not",
           [C.claiming(None, False, False), C.claiming("all 1 slot held", True, True), C.claiming("all 1 slot held", True, False),
            C.claiming("less than 30 minutes left", False, True), C.claiming("the queue refuses claims", False, False)]
           == [(True, None), (True, None), (False, "all 1 slot held"), (False, "less than 30 minutes left"),
               (False, "the queue refuses claims")])
w.claim_state, w.usage_due = (False, "fixture gate"), 0
with patch.object(w, "cpu_ticks", lambda: ({}, 0)):
    w.report_usage()
with open(w.usage_file()) as f:
    gated = json.load(f)
fixture.ok("the usage report carries the worker's claiming flag and reason", (gated["claiming"], gated["claiming_why"]) == (False, "fixture gate"), gated)

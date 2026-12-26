#!/usr/bin/env python3
"""Bounded read-only wait probes against a synthetic slow child and late result."""
import os
import subprocess
import sys
import time
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "queue", "testdata")]
import fixture  # noqa: E402
fixture.use()
os.environ.update(TASKQ_QSTORE="db", TASKQ_MACHINE="hub", HOME=fixture.tmpdir())
import wait as W  # noqa: E402
import taskq  # noqa: E402
import jobs as JB  # noqa: E402
import relay_store as ST  # noqa: E402
import summary as SU  # noqa: E402
import show  # noqa: E402
from datetime import datetime  # noqa: E402

spawn = subprocess.Popen


def delayed(*args, **kw):
    return spawn([sys.executable, "-c", "import time; time.sleep(30)"], **kw)


with patch.object(taskq, "off_hub", return_value=False):
    start = time.monotonic()
    with patch.object(subprocess, "Popen", delayed):
        rc = W.main(["slow", "--timeout", "0.2"])
    fixture.ok("a blocked queue read has a hard deadline", rc == W.P.WAIT_EXIT["timeout"] and time.monotonic() - start < 2)
    with patch.object(W, "poll", return_value=({"slow": ["done", 1.0]}, [])), \
            patch.object(time, "monotonic", side_effect=[0, 0, 2]):
        fixture.ok("a late success cannot override timeout", W.main(["slow", "--timeout", "1"]) == W.P.WAIT_EXIT["timeout"])
    with patch.object(W, "poll", side_effect=OSError("late fixture")), \
            patch.object(time, "monotonic", side_effect=[0, 0, 2]):
        fixture.ok("a late failure cannot override timeout", W.main(["slow", "--timeout", "1"]) == W.P.WAIT_EXIT["timeout"])
    with patch.object(W, "poll", side_effect=W.WaitUsage("fixture non-Hub")):
        fixture.ok("a bounded probe identifies off-Hub use without labelling it unreadable",
                   W.main(["slow"]) == W.P.WAIT_EXIT["usage"])
    with patch.object(W, "poll", return_value=({"slow": ["pending", 1.0]}, [])) as probe, \
            patch.object(time, "sleep") as asleep:
        fixture.ok("zero timeout only probes once, and never sleeps", W.main(["slow", "--timeout", "0"]) == W.P.WAIT_EXIT["timeout"]
                   and probe.call_count == 1 and not asleep.called)
    with patch.object(W, "poll") as probe:
        fixture.ok("overflowing decimal or unit-converted durations are usage errors before probing",
                   W.main(["slow", "--timeout", "9" * 310 + "d"]) == W.P.WAIT_EXIT["usage"]
                   and W.main(["slow", "--every", "9" * 308 + "d"]) == W.P.WAIT_EXIT["usage"] and not probe.called)
    with patch.object(W, "poll", side_effect=OSError("store busy")):
        fixture.ok("an unavailable store is not 'gone' or 'timed out'", W.main(["slow"]) == W.P.WAIT_EXIT["unreadable"])

def timing_every(every, timeout):
    clock, slept = [0], []
    def sleep(delta):
        slept.append(delta)
        clock[0] += delta
    with patch.object(W, "poll", return_value=({"slow": ["pending", 1.0]}, [])), \
            patch.object(time, "monotonic", side_effect=lambda: clock[0]), patch.object(time, "sleep", side_effect=sleep):
        assert W.main(["slow", "--every", str(every), "--timeout", str(timeout)]) == W.P.WAIT_EXIT["timeout"]
    return slept


fixture.ok("only remaining time is slept; default intervals double and cap at ten minutes",
           timing_every(60, 2000) == [60, 120, 240, 480, 600, 500])
fixture.ok("an explicit slow interval remains unchanged and the deadline is honored",
           timing_every(900, 1000) == [900, 100])
fixture.ok("long individual waits use finite bounded platform timer chunks",
           timing_every(2 * W.TIMER_CHUNK, 2 * W.TIMER_CHUNK) == [W.TIMER_CHUNK, W.TIMER_CHUNK])


key = "completion-fixture"
site = "site-res"
row = dict(key=key, state=W.P.S_DONE, assigned=site, since=10, claim_token="current-fixture")
job = dict(id=1, step="relay_fetch", key=key, to=site, claim_token="current-fixture", started=11, ended=12, state="failed")
with patch.object(taskq, "display_status", return_value={"tasks": [row]}), patch.object(ST, "load_state", return_value={}):
    with patch.object(JB, "jobs", return_value=[job]):
        observation = {k: v[0] for k, v in W.snapshot()[0].items()}
        fixture.ok("wait uses generation-bound unknown rather than returning success after a failed fetch",
                   observation[key] == "unobserved" and W.verdict("done", observation[key]) is None)
        why = show.gather(key, [row])
        fixture.ok("detail suppresses the unconfirmed result in both word and Hub state",
                   why["word"] == observation[key] and why["state"] == W.P.S_CLAIMED)
    with patch.object(JB, "jobs", side_effect=AssertionError("second job scan")):
        projected = SU.task_rows(dict(queue={"tasks": [row]}, relay={}, hub_jobs=[job]), datetime.now())
        fixture.ok("the task list uses the Hub job snapshot and agrees with wait",
                   projected[key]["word"] == observation[key] and projected[key]["rank"] == 1)
        fixture.ok("waiting for another key avoids unrelated job scans", W.snapshot({"other"})[0] == {})
    with patch.object(JB, "jobs", return_value=[job, dict(job, id=2, started=13, state="done")]):
        fixture.ok("wait can succeed once the same generation really completed its fetch",
                   W.verdict("done", W.snapshot()[0][key][0]) == "reached")
    with patch.object(JB, "jobs", return_value=[dict(job, claim_token="previous-fixture")]):
        fixture.ok("stale failures from another claim do not mask a present result",
                   W.verdict("done", W.snapshot()[0][key][0]) == "reached")
    with patch.object(JB, "jobs", return_value=[]), patch.object(ST, "load_state", return_value={
            "keys": {site: {key: {"claim_token": "current-fixture", "fetch_status": "pending"}}}}):
        fixture.ok("a durable pending receipt is respected even when job history is absent",
                   W.verdict("done", W.snapshot()[0][key][0]) is None)

fixture.ok("an active stop cannot settle wait", W.verdict("settled", "stopping") is None)
def read_scope():
    import hubstate as HS
    import db
    store = taskq.ST()
    store.conn()
    key = "fixture/coherent"
    q = [dict(key=key, added=100., state="free", spec=dict(device="gpu"), nice=3)]
    def decide(code):
        HS.put_placement(dict(t=time.time(), tasks={key:dict(added=100., op="wait", why=dict(code=code))}))

    def reason():
        return SU.TS.observe(q, datetime.now())[key]["placement"]["why"]["code"]

    decide("dependencies")
    with store.read_snapshot():
        assert reason() == "dependencies"
        decide("space")
        with patch.object(db, "connect", side_effect=AssertionError("reopened reader")):
            assert reason() == "dependencies"
            with store.read_snapshot():
                assert reason() == "dependencies"
    fixture.ok("an interleaved decision becomes visible only after the outer read", reason() == "space")


read_scope()
fixture.finish()

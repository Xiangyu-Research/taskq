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
import wait as W  # noqa: E402
import taskq  # noqa: E402

spawn = subprocess.Popen


def delayed(*args, **kw):
    return spawn([sys.executable, "-c", "import time; time.sleep(30)"], **kw)


with patch.object(taskq, "off_hub", return_value=False):
    start = time.monotonic()
    with patch.object(subprocess, "Popen", delayed):
        rc = W.main(["slow", "--timeout", "0.2"])
    fixture.ok("a blocked queue read has a hard deadline", rc == W.P.WAIT_EXIT["timeout"] and time.monotonic() - start < 2)
    with patch.object(W, "poll", return_value=({"slow": "done"}, ["slow"], [])), \
            patch.object(time, "monotonic", side_effect=[0, 0, 2]):
        fixture.ok("a late success cannot override timeout", W.main(["slow", "--timeout", "1"]) == W.P.WAIT_EXIT["timeout"])
    with patch.object(W, "poll", side_effect=OSError("store busy")):
        fixture.ok("an unavailable store is not 'gone' or 'timed out'", W.main(["slow"]) == W.P.WAIT_EXIT["unreadable"])

import jobs as JB
import relay_store as ST
import taskstate as TS

key = "completion-fixture"
site = "site-res"
row = dict(key=key, state=W.P.S_DONE, assigned=site, worker=site, since=10, claim_token="current-fixture")
job = dict(id=1, step="relay_fetch", key=key, to=site, claim_token="current-fixture", started=11, ended=12, state="failed")
with patch.object(taskq, "display_status", return_value={"tasks": [row]}), patch.object(
        TS, "compute", return_value={key: {"word": TS.W["done"]}}), patch.object(ST, "load_state", return_value={}):
    with patch.object(JB, "jobs", return_value=[job]):
        observation, seen = W.words()
        fixture.ok("wait uses generation-bound unknown rather than returning success after a failed fetch",
                   observation[key] == "unobserved" and key in seen and W.verdict("done", observation[key], True) is None)
    with patch.object(JB, "jobs", return_value=[job, dict(job, id=2, started=13, state="done")]):
        fixture.ok("wait can succeed once the same generation really completed its fetch",
                   W.verdict("done", W.words()[0][key], True) == "reached")
    with patch.object(JB, "jobs", return_value=[dict(job, claim_token="previous-fixture")]):
        fixture.ok("stale failures from another claim do not mask a present result",
                   W.verdict("done", W.words()[0][key], True) == "reached")
    with patch.object(JB, "jobs", return_value=[]), patch.object(ST, "load_state", return_value={
            "keys": {site: {key: {"claim_token": "current-fixture", "fetch_status": "pending"}}}}):
        fixture.ok("a durable pending receipt is respected even when job history is absent",
                   W.verdict("done", W.words()[0][key], True) is None)

fixture.finish()

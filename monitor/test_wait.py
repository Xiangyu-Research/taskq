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

fixture.finish()

#!/usr/bin/env python3
"""Registry invariants without starting a file server or connecting to a peer."""
import json
import os
import secrets
import sys
import tempfile
import weakref
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "queue", "testdata")]
import fixture  # noqa: E402
import tunnel  # noqa: E402


with tempfile.TemporaryDirectory() as d:
    reg = tunnel.Registry(d)

    def opened():
        client = tunnel.Session.__new__(tunnel.Session)
        client.token = secrets.token_urlsafe(24)
        client.base = os.path.join(d, client.token)
        with open(client.base + ".json", "w") as f:
            json.dump({"pid": os.getpid(), "files": {"fixture": [1, 2]}}, f)
        entry = reg.get(client.token)
        entry.sent["fixture"] = "computed-locally"
        return client, entry

    early, keep = opened()
    for _ in range(100):
        client, old = opened()
        ref = weakref.ref(old)
        del old
        client.close()  # no later request to this token
        assert reg.prune() == 1 and ref() is None
    fixture.ok("normal closes release registry references without dropping a live transfer's accumulated digest",
               reg.cache == {early.token: keep} and keep.sent == {"fixture": "computed-locally"})

    previous = os.listdir(d)
    late, alive = opened()
    with patch.object(tunnel.os, "listdir", return_value=previous):
        reg.prune()
    fixture.ok("a newly opened session absent from an older directory listing is not evicted", reg.get(late.token) is alive)
    late.close()
    early.close()
    fixture.ok("once all the clients close, prune empties the cache", reg.prune() == 0 and not reg.cache)

fixture.finish()

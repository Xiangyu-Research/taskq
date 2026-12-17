#!/usr/bin/env python3
"""Registry invariants without starting a file server or connecting to a peer."""
import json
import os
import secrets
import sys
import tempfile
import threading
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

with tempfile.TemporaryDirectory() as d:
    client = tunnel.Session.__new__(tunnel.Session)
    client.base = os.path.join(d, "receipt-fixture")
    client.off, client.moved, client.last = 0, 0, 0
    client.sent, client.done = {}, {}
    with open(client.base + ".out", "wb") as f:
        f.write(b'["M",12,1]\n["S","fixture",')
    client.poll()
    fixture.ok("poll consumes only complete transfer receipts", client.moved == 12 and client.sent == {})
    with open(client.base + ".out", "ab") as f:
        f.write(b'"digest"]\n["M",9,2]\n')
    client.poll()
    client.poll()
    fixture.ok("the split receipt is consumed on the next pass without double counting bytes",
               client.moved == 21 and client.sent == {"fixture": "digest"})

# Normal transfers must make progress even when their first item is slow.
def window_check(size):
    outstanding = [0, 0]
    done = set()
    guard = threading.Lock()
    later_finished = threading.Event()

    def items():
        for number in range(size):
            with guard:
                outstanding[0] += 1
                outstanding[1] = max(outstanding)
            yield number

    def visitor(i):
        if i == 0:
            assert later_finished.wait(3)
        if i == 6:
            later_finished.set()
        with guard:
            done.add(i)
            outstanding[0] -= 1

    tunnel.visit_bounded(items(), visitor, 3)
    return len(done) == size and outstanding[0] == 0 and outstanding[1] <= 6

fixture.ok("pending file work is bounded and later small files pass a slow first file", window_check(10000) and window_check(100000))
fixture.finish()

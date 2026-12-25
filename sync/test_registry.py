#!/usr/bin/env python3
"""Registry invariants without starting a file server or connecting to a peer."""
import fcntl
import io
import json
import os
import secrets
import sys
import tempfile
import threading
import weakref
from types import SimpleNamespace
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
        client.owner = open(client.base + ".json", "w")
        fcntl.flock(client.owner, fcntl.LOCK_EX)
        json.dump({"files": {"fixture": [1, 2]}}, client.owner)
        client.owner.flush()
        open(client.base + ".out", "w").close()
        entry = reg.get(client.token)
        entry.committed["fixture"] = "computed-locally"
        return client, entry

    early, keep = opened()
    for _ in range(100):
        client, old = opened()
        ref = weakref.ref(old)
        del old
        client.close()  # no later request to this token
        assert reg.prune() == 1 and ref() is None
    fixture.ok("normal closes release registry references without dropping a live transfer's accumulated digest",
               reg.cache == {early.token: keep} and keep.committed == {"fixture": "computed-locally"})

    previous = os.listdir(d)
    late, alive = opened()
    with patch.object(tunnel.os, "listdir", return_value=previous):
        reg.prune()
    fixture.ok("a newly opened session absent from an older directory listing is not evicted", reg.get(late.token) is alive)
    late.close()
    alive.emit("M", 1, 1)
    fixture.ok("late writes cannot resurrect closed sessions", not os.path.exists(alive.out))
    orphan, stale = opened()
    orphan.owner.close()
    fixture.ok("released owner lock identifies an orphan even while the PID lives", reg.prune() == 1 and not os.path.exists(stale.path))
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
    client.active_seconds, client.timed_until = 0, 0
    with open(client.base + ".out", "ab") as f:
        f.write(b'["T",600,602]\n["T",600,603]\n["W",1,3]\n["W",0,603]\n["T",1203,1205]\n')
    client.poll()
    fixture.ok("overlapping body receipts count once, excluding startup and a long pause", client.active_seconds == 5)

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


def receipt_check():
    started, release = threading.Event(), threading.Event()
    received = []

    def request(path, data):
        assert path == "?ack" and data.endswith(b"\n") and len(data) <= tunnel.HEADER
        rows = json.loads(data)
        assert 0 < len(rows) <= tunnel.MEMBERS
        received.append(rows)
        if rows[0][0] == 0:
            started.set()
            assert release.wait(3)

    wire = SimpleNamespace(request=request, failed=threading.Event())
    with patch.object(tunnel, "MEMBERS", 4), patch.object(tunnel, "HEADER", 100):
        with tunnel.acknowledgements(wire) as submit:
            submit([[0, "missing", "-"]])
            assert started.wait(3)
            for i in range(1, 10):
                submit([[i, str(i), "a" * 32]])
            release.set()
    fixture.ok("receipts overlap the next files, coalesce within both limits and drain at close",
               [row[0] for batch in received for row in batch] == list(range(10)) and len(received) < 10)
    with patch.object(wire, "request", side_effect=OSError("lost receipt")):
        try:
            with tunnel.acknowledgements(wire) as submit:
                submit([[1, "file", "-"]])
                assert wire.failed.wait(3)
        except OSError as e:
            fixture.ok("a failed receipt stops discovery and fails the copy", str(e) == "lost receipt")
        else:
            raise AssertionError("receipt failure ignored")


receipt_check()


def connection_check():
    wire = tunnel.Wire(dict(base="http://fixture.invalid", background=True))
    with patch.object(tunnel.http.client, "HTTPConnection") as connect, patch.object(tunnel.time, "monotonic", return_value=0) as clock:
        response = connect.return_value.getresponse.return_value
        response.status, response.length = 200, 0
        wire.request("?read", consume=lambda r: None)
        response.length = 10
        wire.request("?read", consume=lambda r: None)
        assert connect.call_count == 1 and connect.return_value.close.call_count == 1
        response.length = 0
        wire.request("?read", consume=lambda r: None)
        clock.return_value = 120
        wire.request("?write")
        fixture.ok("reuse healthy connections but replace truncated and long-idle ones before the next frame",
                   connect.call_count == 3 and connect.return_value.close.call_count == 2)


connection_check()

# Pass requests to an in-memory recorder; this never opens a connection or listener.
calls = {}
class FakeConnection:
    def __init__(self, *_args, **_kw):
        pass

    def request(self, method, path, body, headers):
        self.path = path.partition("?")[0]
        self.payload = b""
        if method == "GET":
            import json
            self.payload = json.dumps([[i,r,[n,m]] for i,(r,n,m) in enumerate(files,1)]+[[5,None,None]]).encode()
        if method == "PUT":
            size = sum(len(part) for part in body)
            assert int(headers["Content-Length"]) == size
            calls.setdefault(self.path, []).append(size)

    def getresponse(self):
        return self

    def read(self):
        return self.payload

    status = 200

with tempfile.TemporaryDirectory() as d:
    base = os.getcwd()
    os.chdir(d)
    try:
        files = []
        for size in (0, 1, 4, 5):
            filename = f"size-{size}"
            with open(filename, "wb") as f:
                f.write(b"x" * size)
            files.append([filename, size, os.stat(filename).st_mtime_ns])
        plan = dict(root=d, base="http://fixture.invalid", files=files, chunk=4, npar=1)
        with patch.object(tunnel.http.client, "HTTPConnection", FakeConnection):
            for bad in (0, -1, True, "4"):
                try:
                    tunnel.remote_copy(dict(plan, chunk=bad), False)
                except RuntimeError as e:
                    fixture.ok("invalid chunk size is rejected before any transfer calls", "positive integer" in str(e) and not calls)
                else:
                    fixture.ok("invalid chunk size is rejected before any transfer calls", False)
            tunnel.remote_copy(plan, False)
        fixture.ok("empty, one-byte, one-chunk and split files have exactly the expected write sizes",
                   calls == {"/size-0": [0], "/size-1": [1], "/size-4": [4], "/size-5": [4, 1]})
    finally:
        os.chdir(base)

summary = tunnel.transfer_summary(1, 2_000_000_000, 1, 4_000_000_000, 20)
fixture.ok("transfer statistics distinguish successfully matched size from the real bytes sent including retries",
           "1 files match (2.00 GB)" in summary and "4.00 GB sent" in summary and "average 200.0 MB/s" in summary)
skipped = tunnel.transfer_summary(2, 5_000_000_000, 0, 0, 1)
fixture.ok("a fully skipped transfer has zero measured body traffic",
           "2 files match (5.00 GB)" in skipped and "0.00 GB sent" in skipped and "average 0.0 MB/s" in skipped)
with patch.object(tunnel, "transfer_event") as emit:
    with patch.object(tunnel.time, "monotonic", side_effect=[0, 0, 10, 20, 30]):
        progress = tunnel.Progress("fixture", True, 4_000_000_000)
        progress.sample(4_000_000_000)
        progress.number, progress.confirmed = 1, 1_000_000_000
        progress.sample(5_000_000_000)
        first = emit.call_args.kwargs
        progress.sample(6_000_000_000)
    event = emit.call_args.kwargs
    fixture.ok("only confirmed files advance progress on retry; the speed window continues through the round",
               first["round"] == 1 and first["traffic"] == 5_000_000_000 and first["moved"] == 1_000_000_000
               and first["total"] == 4_000_000_000 and first["average"] == 250_000_000 and first["speed"] == 100_000_000
               and event["speed"] == 100_000_000)

import proto  # noqa: E402
with patch.object(tunnel, "transfer_event") as emit, patch.object(
        tunnel.time, "monotonic", side_effect=[0, 0, 600, 602, 1200]):
    progress = tunnel.Progress("fixture", True, 1000)
    progress.sample(0)
    progress.sample(1000, active_seconds=2)
    assert emit.call_args.kwargs["speed"] == 500
    progress.sample(1000, "finished")
    event = emit.call_args.kwargs
    fixture.ok("first body to last byte excludes worker startup and final verification",
               event["active_seconds"] == 2 and event["average"] == 500)

with patch.object(tunnel, "transfer_event") as emit, patch.object(tunnel.time, "monotonic", side_effect=[0, *range(0, 60)]):
    progress = tunnel.Progress("fixture", True, 10_000)
    for traffic in [0] * 20 + [1000, 1000, 1000, 3000, 3000, 3000, 6000] + [6000] * 14:
        progress.sample(traffic)
    speeds = [c.kwargs["speed"] for c in emit.call_args_list][1:]
    fixture.ok("bytes that arrive in bursts give a steady speed; it is 0 only after ten seconds without any",
               speeds[:20] == [None] * 20 and speeds[20] == 1000 and all(speeds[20:36]) and speeds[36:] == [0] * 5, speeds)

ready = threading.Event()
serve = SimpleNamespace(moved=0)


def poll():
    serve.moved += 123


def notify(**event):
    if event["phase"] == "copying" and event["moved"] >= 246:
        ready.set()


serve.poll = poll
with patch.object(proto, "XFER_SAMPLE", 0.02), patch.object(tunnel, "transfer_event", side_effect=notify) as emit:
    progress = tunnel.Progress("fixture", True, 1024)
    with progress.watch(serve), patch.object(tunnel, "peer") as ssh:
        assert ready.wait(2)
    fixture.ok("receipt samples advance during a blocked control call without new SSH requests",
               not ssh.called and emit.call_args.kwargs["phase"] == "verifying" and emit.call_args.kwargs["traffic"] == serve.moved)

with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
    progress = tunnel.Progress("fixture", False, 50)
    tunnel.copy_body(io.BytesIO(b"small file"), io.BytesIO(), progress)
    progress.sample(progress.traffic, "failed")
    event = json.loads(stream.getvalue().splitlines()[-1][len(proto.XFER_MARK):])
    fixture.ok("failed local copies count actual disk traffic and never report completion",
               event["traffic"] == 10 and event["phase"] == "failed")
fixture.finish()

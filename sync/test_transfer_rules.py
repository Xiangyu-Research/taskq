#!/usr/bin/env python3
"""Transfer rules end to end: copy -u keeps a newer target (one waiting behind the lock, one written while the copy is
installing, sources dated before 1970), a bad filename refused before any write, per-request
counts, backups whose source changes settled once, receipts taken only from the installing side, the progress each case reports,
and a stream that fails or is cancelled ends failed, without hanging."""
import io
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402

fixture.use()
T = fixture.tmpdir(prefix="test_transfer_rules_")
SRV = os.path.join(T, "tunnel_srv")
HOME = os.path.join(T, "home")
RWD = os.path.join(HOME, ".taskq/tmp/tunnel")
os.makedirs(HOME)
FAKE = os.path.join(T, "fake_ssh")
Path(FAKE).write_text('#!/bin/bash\nwhile [[ $1 == -o ]]; do shift 2; done\nshift\ncd "$HOME" && exec bash -c "$*"\n')
os.chmod(FAKE, 0o755)
HOST = "plainhost"
TRIGGER = os.path.join(T, "newer_at_install")
NEWER = 200 * 10 ** 9
OLDER = 100 * 10 ** 9
Path(T, "sitecustomize.py").write_text(f"""import os, sys
sys.path.insert(0, {fixture.CONFIG!r})
import machines
machines.MACHINES[{HOST!r}] = dict(label='plain', hostname={HOST!r}, ssh={HOST!r})
_fsync = os.fsync
def fsync(fd):
    _fsync(fd)
    try:
        if '.tq-' not in os.readlink('/proc/self/fd/%d' % fd):
            return
        target = open({TRIGGER!r}).read()
        os.unlink({TRIGGER!r})
    except OSError:
        return
    with open(target, 'w') as f:
        f.write('theirs')
    os.utime(target, ns=({NEWER}, {NEWER}))
os.fsync = fsync
""")
PORT = fixture.free_port(26000, 29000)
ENV = dict(os.environ, HOME=HOME, TASKQ_SSH=FAKE, TUNNEL_URL=f"http://127.0.0.1:{PORT}", TUNNEL_BIND=f"127.0.0.1:{PORT}",
           TUNNEL_POLL="0.1", TUNNEL_CHUNK=str(1 << 20), TUNNEL_LOCK=os.path.join(T, "lock"), TUNNEL_IDLE="1.5",
           TUNNEL_RETRY="0.2", TUNNEL_ABORT="30", PYTHONPATH=T)
ok = fixture.ok


def server_pid():
    try:
        return int(open(os.path.join(SRV, "serve.pid")).read())
    except (OSError, ValueError):
        return None


def stop_server():
    pid = server_pid()
    if pid:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass


import atexit  # noqa: E402
atexit.register(stop_server)
os.environ.update({k: ENV[k] for k in ("TUNNEL_URL", "TUNNEL_BIND", "TUNNEL_LOCK", "TUNNEL_IDLE", "TUNNEL_POLL",
                                       "TUNNEL_CHUNK", "TUNNEL_RETRY", "TUNNEL_ABORT", "PYTHONPATH")})
sys.path.insert(0, HERE)
import tunnel  # noqa: E402
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto  # noqa: E402

SMALL, LARGE = b"fresh", os.urandom(3 << 19)


def write(path, data, mtime):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fresh = path.with_name(path.name + ".new")
    fresh.write_bytes(data)
    os.utime(fresh, ns=(mtime, mtime))
    fresh.replace(path)
    return path


def identity(path):
    st = os.stat(path)
    return Path(path).read_bytes(), st.st_mtime_ns, st.st_ino


def copy(*args):
    return subprocess.run([sys.executable, os.path.join(HERE, "tunnel.py"), "copy", *args], capture_output=True, text=True,
                          env=ENV, timeout=120)


def case(direction, name, data=SMALL):
    """A source file (mtime 100 s), its target path, and the copy arguments for one direction."""
    src_dir = Path(T, direction, name, "src")
    there = f"st/{direction}/{name}"
    source = write(src_dir / "f", data, OLDER)
    if direction == "push":
        return source, Path(HOME, there, "f"), (str(source), f"{HOST}:{there}")
    if direction == "local":
        return source, Path(HOME, there, "f"), (str(source), f"hub:{Path(HOME, there)}")
    remote = write(Path(HOME, there, "src", "f"), data, OLDER)
    target = Path(T, direction, name, "dst", "f")
    return remote, target, (f"{HOST}:{there}/src/f", str(target.parent))


def summary(r):
    return r.stdout.strip().splitlines()[-1] if r.stdout.strip() else r.stderr


for direction, sending in (("push", True), ("pull", False)):
    source, target, args = case(direction, "race")
    write(target, b"old", OLDER - 10 ** 9)
    with tunnel.core().flock(tunnel.lock_path(HOST, sending=sending)):
        proc = subprocess.Popen([sys.executable, os.path.join(HERE, "tunnel.py"), "copy", "-u", *args],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=ENV)
        lines = []
        for line in proc.stdout:
            lines.append(line)
            if "waiting for it" in line:
                break
        write(target, b"newer", NEWER)
        before = identity(target)
    out, _ = proc.communicate(timeout=120)
    lines.append(out)
    ok(f"copy -u {direction}: a target made newer while the copy waits for the lock stays, the copy reports it skipped",
       proc.returncode == 0 and identity(target) == before and "copied 0 files" in lines[-1] and "skipped 1" in lines[-1],
       "".join(lines))

for direction in ("push", "pull", "local"):
    for label, data in (("small", SMALL), ("chunked", LARGE)):
        source, target, args = case(direction, f"install-{label}", data)
        write(target, b"old", OLDER - 10 ** 9)
        Path(TRIGGER).write_text(str(target))
        r = copy("-u", *args)
        st = os.stat(target)
        ok(f"copy -u {direction} ({label}): a target that turns newer while the copy is being installed stays, counted skipped",
           r.returncode == 0 and target.read_bytes() == b"theirs" and st.st_mtime_ns == NEWER and not os.path.exists(TRIGGER)
           and "copied 0 files" in summary(r) and "skipped 1" in summary(r), r.stdout + r.stderr)
        write(target, b"old", OLDER - 10 ** 9)
        Path(TRIGGER).write_text(str(target))
        r = copy(*args)
        ok(f"copy {direction} ({label}) without -u: the same late writer is replaced by the source",
           r.returncode == 0 and target.read_bytes() == data and os.stat(target).st_mtime_ns == OLDER
           and "copied 1 files" in summary(r), r.stdout + r.stderr)
if os.path.exists(TRIGGER):
    os.unlink(TRIGGER)

for direction in ("push", "pull", "local"):
    source, target, args = case(direction, "rules")
    outcomes = {}
    for label, data, mtime in (("older target", b"stale", OLDER - 10 ** 9), ("same mtime, other size", b"longer one", OLDER),
                               ("identical", SMALL, OLDER), ("newer target", b"newer", NEWER)):
        write(target, data, mtime)
        r = copy("-u", *args)
        outcomes[label] = (r.returncode, "copied 1" in summary(r), "skipped 1" in summary(r), target.read_bytes())
    ok(f"copy -u {direction}: an older target or one of another size is replaced; an identical or newer one is skipped",
       outcomes == {"older target": (0, True, False, SMALL), "same mtime, other size": (0, True, False, SMALL),
                    "identical": (0, False, True, SMALL), "newer target": (0, False, True, b"newer")}, outcomes)
    r = copy(*args)
    ok(f"copy {direction} without -u: a newer target is replaced", r.returncode == 0 and target.read_bytes() == SMALL)
    write(target, b"stale", OLDER - 10 ** 9)
    preview = copy("-n", "-u", *args)
    write(target, b"newer", NEWER)
    r = copy("-u", *args)
    ok(f"copy -n -u {direction} then the target turns newer: the preview lists it, the copy that follows keeps the newer one",
       preview.stdout.splitlines()[-1].startswith("would copy 1 files") and r.returncode == 0 and target.read_bytes() == b"newer"
       and "skipped 1" in summary(r), preview.stdout + r.stdout)

remote = dict(ssh=HOST, hostname=HOST)


def events_of(stream):
    return [json.loads(line[len(proto.XFER_MARK):]) for line in stream.getvalue().splitlines()]


with patch.dict(os.environ, HOME=HOME, TASKQ_SSH=FAKE), patch.dict(tunnel.machines().MACHINES, {HOST: remote}):
    counted = Path(T, "counted")
    write(counted / "five", b"12345", OLDER)
    write(counted / "seven", b"1234567", OLDER)
    first = tunnel.push(HOST, str(counted), "st/counted", ["five"])
    with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        second = tunnel.push(HOST, str(counted), "st/counted", ["seven"])
    checks = [e for e in events_of(stream) if e.get("phase") == "checking"]
    ok("a second push to the same machine reports only its own request: 1 file, 7 bytes",
       not first and not second and checks and {k: checks[-1][k] for k in ("scanned", "checked", "found")}
       == dict(scanned=1, checked=1, found=7), checks[-1:])

    result = tunnel.transfer(HOST, str(counted), "st/counted", dict.fromkeys(["five", "seven"]), sending=True)
    ok("two named files already there: 0 written, 2 skipped, nothing failed",
       (result.written, result.bytes, result.skipped, result.failed) == (0, 0, 2, []), result)

    negative = Path(T, "negative")
    write(negative / "a", b"12345", OLDER)
    write(negative / "b", b"1234567", OLDER)
    index = Path(T, "negative.sqlite")
    with patch.dict(os.environ, TUNNEL_TEST_BADMD5="b"):
        out = tunnel.mirror(HOST, str(negative), "st/negative", index=index)
    ok("a backup counts only the files confirmed there: a file whose every acknowledgement is negative is bad, not copied",
       (out["files"], out["bytes"], out["bad"]) == (1, 5, ["b"]), out)
    shared = Path(T, "shared-target")
    with patch.object(tunnel, "local_copy", side_effect=lambda src, dst, files, *a, **k: dict.fromkeys(files, tunnel.FAILED)):
        out = tunnel.mirror("hub", str(negative), str(shared), index=Path(T, "shared.sqlite"))
    ok("a shared-filesystem backup whose copies all fail: 0 files, 0 bytes, both bad, nothing indexed",
       (out["files"], out["bytes"], sorted(out["bad"])) == (0, 0, ["a", "b"]) and not Path(T, "shared.sqlite").exists(), out)

    real_db = tunnel.work_db

    class ReadOnlyAtEnd:
        def __init__(self, db):
            self.db = db

        def execute(self, sql, *args):
            if "NULL,'null'" in sql:
                self.db.execute("PRAGMA query_only=ON")
            return self.db.execute(sql, *args)

        def __getattr__(self, attr):
            return getattr(self.db, attr)

        def __enter__(self):
            return self.db.__enter__()

        def __exit__(self, *exc):
            return self.db.__exit__(*exc)

    ending = Path(T, "ending")
    write(ending / "x", b"bytes", OLDER)
    started = time.monotonic()
    with patch.object(tunnel, "work_db", lambda path: ReadOnlyAtEnd(real_db(path))), \
            patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        try:
            tunnel.push(HOST, str(ending), "st/ending", ["x"])
            error = None
        except sqlite3.Error as e:
            error = e
    phases = [e.get("phase") for e in events_of(stream) if e.get("phase")]
    ok("the end of the manifest cannot be written: the push fails within the abort bound, reports failed, never finished",
       error is not None and time.monotonic() - started < 60 and phases[-1] == "failed" and "finished" not in phases, phases)

    deadline = time.monotonic() + 30
    while (os.listdir(RWD) or [f for f in os.listdir(SRV) if f.endswith((".json", ".db", ".out"))]) and time.monotonic() < deadline:
        time.sleep(.2)
    ok("after the abort: the session is revoked and the remote work dir is reclaimed",
       not [f for f in os.listdir(SRV) if f.endswith((".json", ".db", ".out"))] and not os.listdir(RWD), (os.listdir(SRV), os.listdir(RWD)))

    cancelled = Path(T, "cancelled")
    for n in range(3):
        write(cancelled / f"f{n}", b"x" * (n + 1), OLDER)
    put = tunnel.Stream.put

    def interrupt(self, rel, row, *args):
        if rel == "f1":
            raise KeyboardInterrupt
        return put(self, rel, row, *args)

    with patch.object(tunnel.Stream, "put", interrupt), patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        try:
            tunnel.push(HOST, str(cancelled), "st/cancelled", ["f0", "f1", "f2"], link=False)
            interrupted = False
        except KeyboardInterrupt:
            interrupted = True
    phases = [e.get("phase") for e in events_of(stream) if e.get("phase")]
    deadline = time.monotonic() + 30
    while os.listdir(RWD) and time.monotonic() < deadline:
        time.sleep(.2)
    ok("a cancelled push: the interrupt reaches the caller, the stream ends failed, the remote side is reclaimed",
       interrupted and phases[-1] == "failed" and "finished" not in phases and not os.listdir(RWD)
       and not Path(HOME, "st/cancelled/f2").exists(), phases)

    sys.path[:0] = [os.path.join(os.path.dirname(HERE), d) for d in ("queue", "monitor")]
    import hubapi
    import jobs

    def replay(events):
        sample, views = dict(started=1, model=proto.XFER_MODEL), []
        for e in events:
            sample = jobs.merge(sample, e, time.time(), time.monotonic()) or sample
            views.append(hubapi.progress(sample))
        return sample, views

    hit = Path(T, "hit")
    write(hit / "same", b"12345", OLDER)
    write(hit / "late", os.urandom(1 << 20), OLDER)
    shutil.copytree(hit, Path(HOME, "st/hit-src"), dirs_exist_ok=True)
    with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        tunnel.transfer(HOST, str(hit), "st/hit", {"same": (5, OLDER)}, sending=False, compare=lambda r, row: True)
        tunnel.pull(HOST, "st/hit-src", str(Path(T, "hit-in")), [("late", 1 << 20, OLDER)])
    sample, views = replay(events_of(stream))
    shown = [(v["body"], v["bytes"] and (v["bytes"]["closed"], v["bytes"]["speed"])) for v in views]
    ok("a full hit, then a 1 MiB late pull: 'nothing to send' never shows with a speed and goes once bytes arrive; "
       "the history keeps the 1 MiB", "none" in [b for b, _ in shown] and not [x for x in shown if x[0] and x[1] and x[1][1]]
       and sample["sent"] >= 1 << 20 and shown[-1] == (None, (True, None)), shown)

    trees, counts = Path(T, "trees"), {}
    write(trees / "one" / "data", b"x" * 600, OLDER)
    write(trees / "two" / "empty", b"", OLDER)
    with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        first = tunnel.mirror(HOST, str(trees / "one"), "st/trees/one", counts=counts, final=False)
        last = tunnel.mirror(HOST, str(trees / "two"), "st/trees/two", counts=counts)
    sample, views = replay(events_of(stream))
    ok("a backup whose first tree has 600 B and whose last tree holds one empty file: the history keeps the 600 B",
       (first["bytes"], last["files"], last["bytes"]) == (600, 1, 0) and sample["sent"] >= 600 and views[-1]["body"] is None,
       (first, last, sample.get("sent"), views[-1]["body"]))

    with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        tunnel.backup(HOST, "st/empty-into", {"hub": {str(trees / "two"): "two"}}, "hub", str(Path(T, "cache")))
    bodies = [e["body"] for e in events_of(stream) if "body" in e]
    with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        tunnel.backup(HOST, "st/empty-into", {"hub": {str(trees / "two"): "two"}}, "hub", str(Path(T, "cache")))
    again = [e["body"] for e in events_of(stream) if "body" in e]
    ok("a backup that only creates an empty file reports 'empty'; once there, a rerun reports 'none'",
       bodies == ["empty"] and again == ["none"], (bodies, again))

    from contextlib import suppress
    from types import SimpleNamespace

    early, earlier, later = -2 * 10 ** 9, -5 * 10 ** 9, -1 * 10 ** 9
    for direction in ("push", "pull", "local"):
        for label, data in (("small", SMALL), ("chunked", LARGE)):
            source, target, args = case(direction, f"negative-{label}", data)
            os.utime(source, ns=(early, early))
            outcomes = []
            for had in (None, earlier, later):
                if had is None:
                    shutil.rmtree(target.parent, ignore_errors=True)
                else:
                    write(target, b"theirs", had)
                r = copy("-u", *args)
                outcomes.append((r.returncode, target.read_bytes() == data, os.stat(target).st_mtime_ns))
            ok(f"copy -u {direction} ({label}) of a source dated before 1970: a missing or older target is written, "
               "a newer one stays", outcomes == [(0, True, early), (0, True, early), (0, False, later)], outcomes)

    names = Path(T, "names")
    write(names / "good", b"good", OLDER)
    write(names / "sub" / os.fsdecode(b"\xff"), b"bad", OLDER)
    there = Path(HOME, "st/names")
    write(there / "good", b"kept", OLDER - 10 ** 9)
    before = identity(there / "good")
    r = copy(f"{names}/", f"{HOST}:st/names")
    ok("a listing with a filename that is not UTF-8: refused before any write, the target keeps its content and inode",
       r.returncode == 1 and "UTF-8" in r.stderr and identity(there / "good") == before and os.listdir(there) == ["good"],
       r.stdout + r.stderr)
    r = copy("--exclude", "sub/", f"{names}/", f"{HOST}:st/names")
    ok("the same listing with that file filtered out: copied", r.returncode == 0 and (there / "good").read_bytes() == b"good",
       r.stdout + r.stderr)

    live = Path(T, "live")
    put = tunnel.Stream.put
    for label, host in (("over the tunnel", HOST), ("on a shared disk", "hub")):
        for change, expect in (("once", "written"), ("every time", "fails"), ("removed", "kept")):
            shutil.rmtree(live, ignore_errors=True)
            write(live / "f", b"old", OLDER)
            target = Path(HOME, "st/live") if host == HOST else Path(T, "live-target")
            shutil.rmtree(target, ignore_errors=True)
            write(target / "f", b"before", OLDER - 10 ** 9)
            puts = []

            def changing(self, rel, row, *args, change=change, puts=puts):
                puts.append(rel)
                if change == "removed":
                    os.unlink(live / rel)
                elif change == "every time" or len(puts) == 1:
                    write(live / rel, b"changed" + b"!" * len(puts), OLDER + len(puts) * 10 ** 9)
                return put(self, rel, row, *args)

            with patch.object(tunnel.Stream, "put", changing), patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
                try:
                    out, error = tunnel.mirror(host, str(live), str(target) if host == "hub" else "st/live"), None
                except RuntimeError as e:
                    out, error = None, e
            sample, views = replay(events_of(stream))
            last = views[-1]["bytes"] or {}
            if expect == "written":
                passed = (out and (out["files"], out["bytes"], out["bad"]) == (1, 8, []) and len(puts) == 2
                          and (target / "f").read_bytes() == b"changed!" and last.get("closed") and not last.get("bad")
                          and last.get("total") == last.get("confirmed") == 8)
            elif expect == "fails":
                passed = error is not None and "changed during transfer" in str(error) and len(puts) == tunnel.ROUNDS + 1
            else:
                passed = (out and (out["files"], out["bad"]) == (0, []) and (target / "f").read_bytes() == b"before"
                          and not last.get("bad"))
            ok(f"a backup {label} whose source changes {change}: {expect}, settled once with the final row",
               passed, (out, error, puts, last))

    stream = tunnel.Stream(HOST, str(live), str(live), False, rule=tunnel.Rule(update=True))
    stream.serve = SimpleNamespace(done={"kept": tunnel.KEPT, "here": ["d", 0o644]}, sent={})
    pulled = {r: stream.outcome(r, digest) for r, digest in (("kept", "x"), ("here", "x"), ("missing", tunnel.KEPT))}
    stream = tunnel.Stream(HOST, str(live), str(live), True, rule=tunnel.Rule(update=True))
    stream.serve = SimpleNamespace(done={"wrong": tunnel.KEPT}, sent={"f": "d", "stale": "d"})
    pushed = {r: stream.outcome(r, digest) for r, digest in (("f", "d"), ("kept", tunnel.KEPT), ("wrong", "x"),
                                                             ("stale", "other"))}
    plain = tunnel.Stream(HOST, str(live), str(live), True)
    plain.serve = SimpleNamespace(done={}, sent={})
    ok("each direction proves a file only by its installer's record: a pull by this side's receipt, a push by the peer's "
       "acknowledgement; a skip counts only under -u",
       pulled == dict(kept=tunnel.SKIPPED, here=tunnel.WRITTEN, missing=tunnel.FAILED)
       and pushed == dict(f=tunnel.WRITTEN, kept=tunnel.SKIPPED, wrong=tunnel.FAILED, stale=tunnel.FAILED)
       and plain.outcome("f", tunnel.KEPT) == tunnel.FAILED, (pulled, pushed))

    shared = Path(T, "shared-bodies")
    for label, files, setup, body in (
            ("every file already newer there", {"f": b"12345"}, lambda d: write(d / "f", b"newer", NEWER), "none"),
            ("only hard links", {"f": b"12345"}, None, "shared"),
            ("only an empty file", {"e": b""}, None, "empty"),
            ("a real copy", {"f": b"12345"}, None, None)):
        src_dir, dst_dir = shared / label / "src", Path(HOME, "st/shared-bodies", label)
        for rel, data in files.items():
            write(src_dir / rel, data, OLDER)
        if setup:
            setup(dst_dir)
        link = body != None  # noqa: E711
        with patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
            r = tunnel.transfer("hub", str(src_dir), f"st/shared-bodies/{label}", dict.fromkeys(files), sending=True,
                                rule=tunnel.Rule(same=1, update=True, link=link))
        sample, views = replay(events_of(stream))
        v = views[-1]
        total = (v["bytes"] or {}).get("total")
        ok(f"a shared-disk copy, {label}: body {body}, a byte total only for bytes really copied",
           v["body"] == body and (bool(total) == (body is None)) and not r.failed, (v["body"], v["bytes"], r))

    copied = tunnel.local_copy

    def swapped(change, path, done):
        def copy_then_change(*args, **kw):
            res = copied(*args, **kw)
            done.append(res)
            if len(done) == 1:
                change(path)
            return res
        return copy_then_change

    def to_link(path):
        path.unlink()
        path.symlink_to("elsewhere")

    def to_dir(path):
        path.unlink()
        write(path / "inner", b"new data", NEWER)

    def parent_to_link(path):
        path.parent.rename(path.parent.with_name("moved"))
        path.parent.symlink_to("moved")

    for label, change in (("becomes a symlink", to_link), ("becomes a directory with new files", to_dir),
                          ("is reached through a parent replaced by a symlink", parent_to_link)):
        tree = Path(T, "kinds", label)
        write(tree / "sub" / "f", b"old", OLDER)
        target, index = Path(T, "kinds-target", label), Path(T, "kinds-index", label + ".sqlite")
        index.parent.mkdir(exist_ok=True)
        tunnel.mirror("hub", str(tree), str(target), index=index)
        complete = index.read_bytes()
        write(tree / "sub" / "f", b"newer", NEWER)
        with patch.object(tunnel, "local_copy", swapped(change, tree / "sub" / "f", [])):
            try:
                out, error = tunnel.mirror("hub", str(tree), str(target), index=index), None
            except RuntimeError as e:
                out, error = None, e
        ok(f"a backup whose source file {label} after it was copied: the tree fails, the last complete index stays as it was",
           error is not None and "changed during transfer" in str(error) and index.read_bytes() == complete, (out, error))

    for label, sizes in (("grows", (3, 7)), ("shrinks", (7, 3))):
        tree, target = Path(T, "regrow", label), Path(T, "regrow-target", label)
        write(tree / "f", b"x" * sizes[0], OLDER)
        with patch.object(tunnel, "local_copy", swapped(lambda p: write(p, b"y" * sizes[1], NEWER), tree / "f", [])), \
                patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
            out = tunnel.mirror("hub", str(tree), str(target))
        sample, views = replay(events_of(stream))
        last = views[-1]["bytes"] or {}
        ok(f"a shared-disk backup whose file {label} after its first copy is installed: traffic counts both copies, "
           "confirmed and total only the final one",
           (out["files"], out["bytes"], out["bad"]) == (1, sizes[1], []) and (target / "f").read_bytes() == b"y" * sizes[1]
           and last.get("traffic") == sum(sizes) and last.get("confirmed") == last.get("total") == sizes[1]
           and sample.get("confirmed") == sizes[1], (out, last))
    tree, target = Path(T, "regrow", "always"), Path(T, "regrow-target", "always")
    write(tree / "f", b"x" * 3, OLDER)
    copies = []

    def every_time(*args, **kw):
        res = copied(*args, **kw)
        copies.append(res)
        write(tree / "f", b"z" * (3 + len(copies)), OLDER + len(copies) * 10 ** 9)
        return res

    with patch.object(tunnel, "local_copy", every_time), patch.object(tunnel, "XFER_STREAM", io.StringIO()) as stream:
        try:
            tunnel.mirror("hub", str(tree), str(target))
            error = None
        except RuntimeError as e:
            error = e
    sample, views = replay(events_of(stream))
    ok("a shared-disk backup whose file changes after every installed copy: fails after the last round, nothing confirmed",
       error is not None and len(copies) == tunnel.ROUNDS + 1 and not (views[-1]["bytes"] or {}).get("confirmed")
       and (views[-1]["bytes"] or {}).get("bad"), (error, copies, views[-1]["bytes"]))

    listed = Path(T, "listed")
    write(listed / "f", b"test", OLDER)
    Path(HOME, "st/listed-kept").mkdir(parents=True)
    kept = write(Path(HOME, "st/listed-kept/f"), b"kept", OLDER - 10 ** 9)
    before = identity(kept)
    refused = {}
    for label, call in (
            ("push, the same name twice", lambda: tunnel.push(HOST, str(listed), "st/listed-push", ["f", "f"])),
            ("push into a target with the file", lambda: tunnel.push(HOST, str(listed), "st/listed-kept", ["f", "f"])),
            ("pull, two rows that disagree", lambda: tunnel.pull(HOST, "st/listed-kept", str(Path(T, "listed-pull")),
                                                                  [("f", 700, 0), ("f", 4, OLDER)]))):
        try:
            refused[label] = repr(call())
        except ValueError as e:
            refused[label] = "repeats" in str(e)
    ok("a fixed listing that names a file twice is refused before anything is created or written",
       all(v is True for v in refused.values()) and not Path(HOME, "st/listed-push").exists()
       and not Path(T, "listed-pull").exists() and identity(kept) == before, refused)

    import errno as errno_

    for interrupted in (False, True):
        events = io.StringIO()
        stream = tunnel.Stream(HOST, str(listed), "st/cleanup", True)
        unlink = os.unlink
        removed = []

        def broken(path, *args, stream=stream, **kw):
            if stream.serve and path == stream.serve.base + ".out":
                raise OSError(errno_.EIO, "cannot remove the session's receipts")
            removed.append(path)
            return unlink(path, *args, **kw)

        def run():
            with stream:
                stream.start()
                if interrupted:
                    raise RuntimeError("the transfer failed")

        with patch.object(tunnel, "run_remote", return_value=None), patch.object(tunnel.os, "unlink", broken), \
                patch.object(tunnel, "XFER_STREAM", events):
            started = time.monotonic()
            try:
                run()
                error = None
            except Exception as e:
                error = e
        phases = [e.get("phase") for e in events_of(events) if e.get("phase")]
        base = stream.serve.base
        ok(f"a session file that cannot be removed when the stream {'fails' if interrupted else 'closes'}: the other files "
           "and the owner are still released, the stream ends failed once, "
           + ("the transfer's own failure reaches the caller" if interrupted else "the cleanup failure reaches the caller"),
           stream.serve.owner.closed and base + ".json" in removed and base + ".db" in removed
           and phases.count("failed") == 1 and "finished" not in phases and time.monotonic() - started < 60
           and str(error) == ("the transfer failed" if interrupted else "[Errno 5] cannot remove the session's receipts"),
           (error, phases))
        with suppress(FileNotFoundError):
            os.unlink(base + ".out")

shutil.rmtree(Path(T, "push"), ignore_errors=True)
fixture.finish()

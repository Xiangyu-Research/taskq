"""Isolated Store publication tests with real completion markers and mount contents."""
import errno
import hashlib
import io
import json
import os
import shutil
import signal
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from testdata import fixture

fixture.use()
import mounted as M  # noqa: E402
import proto as P  # noqa: E402
import site_ops as O  # noqa: E402

raises = TestCase().assertRaisesRegex
base = Path(fixture.tmpdir())
root, local, data, remote = [base / name for name in ("ws", "outputs", "store", "executor")]
os.environ["TASKQ_ROOT"] = str(remote)
import ws  # noqa: E402
key, out, marker = "job", ws.mounted_copy("job"), P.WS_DONE + "/1"
files = remote / "data" / out / "out"
log = P.task_log(key, "100")
spec = dict(ws=str(root), out=out, done=[marker], key=key,
            params=dict(step=1, mounted=dict(virtual=False, mounts=[dict(mode="rw", source=str(local), target="out")])))


def request(partial=None):
    listing = O.op_list(dict(out=out, added=1, key=key, rw_targets=["out"]))
    return dict(listing, frm="source", token="t", partial=partial)


def pull(frm, src, inbox, items, *, verified):
    chosen = []
    items(chosen.append)
    for rel, _ in chosen:
        p = Path(inbox) / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(Path(src) / rel, p)
    return []


def publish(req, transfer=pull):
    with patch.object(O, "reach", return_value=str(remote)):
        return M.publish(req, str(data), spec, SimpleNamespace(pull=transfer), O)


def checked_pull(frm, src, inbox, items, *, verified):
    chosen = []
    items(chosen.append)
    pull(frm, src, inbox, lambda emit: [emit(row) for row in chosen], verified=verified)
    for r, _ in chosen:
        p = Path(inbox) / r
        if p.is_file():
            verified[r] = M.version(p.stat()) + [hashlib.sha256(p.read_bytes()).hexdigest()]
    return []


def replay(req, proof):
    with patch.object(O, "fetch", side_effect=AssertionError), patch.object(M.C, "atomic_write", side_effect=AssertionError):
        assert publish(req) == dict(files=0, links=0, deleted=[], receipt=proof)


fixture.write(local / "old", "delete")
fixture.write(files / "first", "one")
fixture.write(remote / "data" / log, "log")
(files / "link").symlink_to("first")
(files / "dir").mkdir()
fixture.delivered(remote, out, 1)
sent = dict(ws=str(root), token="t", to="source", step=1, writable={"out": M.tree(local, hashes=False)})
with raises(ValueError, "digest"):
    M.remember(sent)
sent["writable"] = {"out": M.tree(local)}
M.remember(sent)
check = dict(sent, verify=True, writable={"out": M.tree(local)})
assert M.remember(check)
assert not M.remember(dict(check, writable={}))
check["writable"]["out"][0]["old"][0] += 1
assert not M.remember(check)
fixture.passed("baseline verification uses all evidence recorded at admission without inventing a digest")
req = request("failed-1")
with patch.object(O, "__name__", "__main__"), patch.object(O.sys, "stderr", io.StringIO()) as trace, patch.object(P, "XFER_SAMPLE", 0):
    old_signal = signal.signal(signal.SIGIO, signal.SIG_IGN)
    try:
        with patch.object(M.C, "sha256", wraps=M.C.sha256) as digest:
            first = publish(req, checked_pull)
        assert not any(Path(c.args[0]).name == "first" for c in digest.call_args_list)
    finally:
        signal.signal(signal.SIGIO, old_signal)
fixture.passed("a protected same-volume rename reuses the receiver digest through final confirmation")
events = [json.loads(line.removeprefix(P.XFER_MARK)) for line in trace.getvalue().splitlines() if line.startswith(P.XFER_MARK)]
assert {(e["verified"], e["verify_total"]) for e in events if e["phase"] == "finalizing"} == {(0, 2), (1, 2), (2, 2)}
assert first["deleted"] == [str(local / "old")] and (local / "link").read_text() == "one"
replay(req, first["receipt"])
import ws  # noqa: E402
copy = M.Inventory(M.export(dict(spec, out=ws.mounted_copy(key)), str(data)))
assert [ws.mounted_copy(key) + "/out/first", 3] == [r[:2] for r in copy.files if r[0].endswith("/first")][0] and "first" in copy.writable["out"][0], copy
fixture.passed("a partial return is what the next staging sends: the returned outputs are in the copy's writable baseline, so a "
               "run on any executor resumes from them")
with patch.object(M.C, "sha256", wraps=M.C.sha256) as digest:
    second = publish(dict(req, partial="failed-2"))
    assert not any(Path(c.args[0]) == local / "first" for c in digest.call_args_list)
assert first["receipt"] != second["receipt"] and not (root / marker).exists()
fixture.passed("a retried partial publish neither transfers nor rewrites, each failure has its own proof")

index = Path(M.Verified(remote, root).path)
index.write_text("truncated")
with patch.object(M.C, "sha256", wraps=M.C.sha256) as digest:
    publish(dict(req, partial="failed-3"))
    assert sum(Path(c.args[0]) == local / "first" for c in digest.call_args_list) == 1
fixture.passed("a damaged index triggers a full read once, then the locked scans reuse its evidence")

# The early comparison can be newer than the persistent index.
index.unlink()
existing = local / "first"
evidence = dict(existing={str(existing): M.version(existing.stat()) + [M.C.sha256(existing)]})
with patch.object(M.C, "sha256", wraps=M.C.sha256) as digest:
    with M.receiver(str(root / P.WS_DIR), P.digest(["prefetch", out])) as inbox:
        simple = dict(req, partial="unchanged", prefetch=os.path.basename(inbox), evidence=evidence,
                      items=[row for row in req["items"] if row[0] != log])
        assert publish(simple)["files"] == 0 and not digest.called
fixture.passed("the Store reuses a co-located prefetch comparison when the persistent index is missing")

def edit_while_fetching(*args, **kw):
    pull(*args, **kw)
    path = local / "first"
    st = path.stat()
    path.write_text("two")
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))


with raises(ValueError, "changed during sync"):
    publish(dict(req, partial="failed-4"), edit_while_fetching)
assert index.exists() and (local / "first").read_text() == "two"
with raises(ValueError, "changed outside"):
    publish(dict(req, partial="failed-4"))
shutil.copy2(files / "first", local / "first")
fixture.passed("same-size edits with restored mtime during or before transfer block publication despite a saved index")

fixture.write(files / "second", "two")
req = request("stopped-3")


def wrong_digest(*args, **kw):
    checked_pull(*args, **kw)
    kw["verified"][out + "/out/second"][-1] = "0" * 64
    return []


with raises(O.Bad, "changed after transfer"):
    publish(req, wrong_digest)
assert not (local / "second").exists()
fixture.passed("the receiver digest must match the final inventory before installation")
replace = os.replace


def cross_device(src, dst):
    if str(dst) == str(local / "second") and str(src).startswith(str(root)):
        raise OSError(errno.EXDEV, "another volume")
    return replace(src, dst)


copy = shutil.copy2


def crash(src, dst):
    if Path(dst).name.startswith("member-"):
        fixture.write(dst, "half")
        raise RuntimeError("killed")
    return copy(src, dst)


with patch.object(M.os, "replace", cross_device), patch.object(M.shutil, "copy2", crash), raises(RuntimeError, "killed"):
    publish(req)
assert not list(local.glob(".taskq-*.tmp"))


def substitute(src, dst):
    if Path(dst).name.startswith("member-"):
        Path(dst).rename(Path(dst).with_name("held"))
        fixture.write(dst, "user")
    else:
        return copy(src, dst)


with patch.object(M.os, "replace", cross_device), patch.object(M.shutil, "copy2", substitute), raises(ValueError, "temporary file replaced"):
    publish(req)
part, = (remote / "tmp").glob(".fetch-*/member-*")
assert part.read_text() == "user"
with raises(ValueError, "unidentified publication"):
    publish(req)
# Operator preserves both unknown files outside the managed namespace after inspection.
saved = part.parent.rename(base / "quarantined")
part = saved / part.name
extra = local / "second.1234.tmp"
fixture.write(extra, "user")
with raises(ValueError, "changed outside"):
    publish(req)
assert extra.read_text() == "user" and part.read_text() == "user"
extra.unlink()
with patch.object(M.os, "replace", cross_device), patch.object(M.C, "sha256", wraps=M.C.sha256) as digest:
    publish(req)
    paths = [Path(c.args[0]) for c in digest.call_args_list]
    assert local / "first" in paths and local / "second" in paths
    assert any(root in path.parents and path.name == "second" for path in paths)
assert (local / "second").read_text() == "two"
fixture.passed("interrupted cross-volume publication recovers only its exact temporary inode")

fixture.succeeded(remote, out)
req = request()
write = M.C.atomic_write
original = (root / P.WS_SENT).read_text()


def reassign(*args, **kw):
    pull(*args, **kw)
    assert M.remember(dict(ws=str(root), token="new", to="source", step=1, previous=P.digest(json.loads(original)), writable={"out": M.tree(local)}))


with raises(ValueError, "generation changed"):
    publish(req, reassign)
assert not (root / marker).exists()
(root / P.WS_SENT).write_text(original)
fixture.passed("an assignment change while pulling prevents publication")


def interrupt(path, payload, **kw):
    if path == str(root / P.WS_SENT) and "publishing" not in json.loads(payload):
        raise RuntimeError("lost reply")
    return write(path, payload, **kw)


with patch.object(M.C, "atomic_write", interrupt), raises(RuntimeError, "lost reply"):
    publish(req)
assert (root / marker).is_file()
with patch.object(O, "fetch", side_effect=AssertionError):
    final = publish(req)
replay(req, final["receipt"])
fixture.passed("marker before receipt recovers through verification and completed results are replayed read-only")
req = dict(req, placement="orphan")
with patch.object(O, "fetch", side_effect=AssertionError):
    orphan = publish(req)
assert orphan["receipt"] != final["receipt"]
replay(req, orphan["receipt"])
with raises(ValueError, "already published"):
    publish(dict(req, placement="changed-generation"))
(local / "dir").rmdir()
with raises(ValueError, "published files"):
    publish(req)
(local / "dir").mkdir()
fixture.write(data / log, "bad")
with raises(ValueError, "published log"):
    publish(req)
(root / marker).unlink()
with raises(ValueError, "published completion marker"):
    publish(req)
fixture.passed("a stale receipt, missing directory, modified log or deleted marker never authorizes cleanup")


# A read lease must never turn an old checksum into evidence about a new file.
src, dst = base / "private", base / "visible"
src.write_bytes(b"first")
before = src.stat()
row = M.version(before) + [M.C.sha256(src)]
old_signal = signal.signal(signal.SIGIO, signal.SIG_IGN)
try:
    with src.open("r+b") as writer:
        assert M.rename_verified(src, dst, row) is None
        writer.write(b"other")
    dst.rename(src)
    os.utime(src, ns=(before.st_atime_ns, before.st_mtime_ns))
    with raises(OSError, "changed before installation"):
        M.rename_verified(src, dst, row)
    assert not dst.exists()
finally:
    signal.signal(signal.SIGIO, old_signal)
fixture.passed("an open writer forces a full destination check, a stale version cannot cross the rename")

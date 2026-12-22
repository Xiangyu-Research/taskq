"""One placement operation for initial copies, idle input repair and stopped-copy verification."""
import os
import shutil
import threading
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()

import mounted  # noqa: E402
import site_ops as SO  # noqa: E402
import taskq  # noqa: E402
import ws  # noqa: E402
import ws_files  # noqa: E402

root = Path(fixture.tmpdir())
raises = TestCase().assertRaisesRegex
os.environ["TASKQ_ROOT"] = str(root)
data = root / "data"
workspace = data / "ws"
source = workspace / "save"
(source / "sub/dir").mkdir(parents=True)
(source / "x").write_text("outer")
(source / "sub/x").write_text("inner")
(source / "alias").symlink_to("sub/dir")
(source / "ref").symlink_to("alias/../x")
(workspace / "plain").write_text("original")
cache = data / "cache"
cache.write_text("input")
mounts = [dict(source=str(source), target="rw", mode="rw"), dict(source=str(cache), target="ro", mode="ro")]
key = "test"
out = ws.mounted_copy(key)
spec = dict(ws=str(workspace), key=key, out=out, params=dict(mounted=dict(mounts=mounts, virtual=False)))
with patch.object(SO.FileCount, "report", autospec=True, side_effect=lambda c: setattr(c, "next", 0)) as emit:
    ex = SO.op_inventory(dict(spec=spec, data=str(data)))
    assert emit.call_args.args[0].count == len(ex["files"])
mounted.check_copy(ex, mounts)
with patch.object(SO.C, "sha256", wraps=SO.C.sha256) as digest:
    reverse = dict(spec, params=dict(mounted=dict(mounts=mounts[::-1], virtual=False)))
    assert SO.op_inventory(dict(spec=reverse, data=str(data)))["writable"] == ex["writable"]
    assert [Path(c.args[0]) for c in digest.call_args_list] == [workspace / "plain"]
fixture.passed("a read-only mount before a writable mount preserves the Store digest index")
request = dict(key=key, out=out, dirs=ex["dirs"], shared=ex["shared"], links=ex["links"], rw_links=ex["rw_links"],
               rw_targets=["rw"], files=[[r, n, m, h] for r, n, m, _, h, _ in ex["files"]])
dest = data / out
shared, = ex["shared"]
expected = {f[0] for f in ex["files"]}
with patch.object(taskq, "find_task", return_value=dict(key=key)), raises(SO.Bad, "queued"):
    SO.op_prepare_copy(request)
with raises(SO.Bad, "workspace root"):
    SO.op_prepare_copy(dict(request, key="other"))
assert not dest.exists()
fixture.passed("a fresh send rejects existing queue entries and mismatched copy identities")
assert set(SO.op_prepare_copy(request)["missing"]) == expected and not dest.exists()
for r, _, _, src, *_ in ex["files"]:
    (data / r).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, data / r)
missing = dest / "rw/x"
missing.unlink()
assert SO.op_prepare_copy(request)["missing"] == [out + "/rw/x"]
shutil.copy2(source / "x", missing)
with patch.object(SO.C, "sha256", wraps=SO.C.sha256) as digest:
    assert not SO.op_prepare_copy(request)["missing"]
    assert [Path(c.args[0]) for c in digest.call_args_list] == [missing]
    listing = SO.op_list(dict(out=out, key=key, marker=".taskq/done/1", rw_targets=["rw"]))
    assert len(listing["items"]) == 2 and digest.call_count == 1
fixture.passed("only the new file is hashed after transfer and the result scan reuses verified writable inputs")
assert os.readlink(dest / "rw/ref") == "alias/../x" and (dest / "rw/ref").read_text() == "inner"
fixture.passed("writable links retain the original text and resolve symlink components before parent components")
for dest_text in ("../../outside", "/etc", "ref", "alias/../../../outside", "alias/../.."):
    with raises(ValueError, "writable"):
        mounted.check_links({"alias": "sub/dir", "ref": dest_text})
fixture.passed("unsafe or cyclic links are rejected before changing a copy")

(dest / "rw/x").write_text("checkpoint")
(dest / "rw/sub/x").unlink()
(dest / "scratch").write_text("keep")
(data / shared).unlink()
peer = dict(key="other", state="claimed")
task = dict(key=key, state="input", added=2, input_since=3)
repair = dict(request, repair=dict(added=2, input_since=3, users={shared: ["other"]}))
with (patch.object(SO, "local_status", return_value=dict(tasks=[task, peer])),
      patch.object(taskq.ST(), "no_claim", return_value=True) as idle):
    assert SO.op_prepare_copy(repair) == dict(busy=["other"])
    task["input_since"] = 8
    assert SO.op_prepare_copy(repair) == dict(busy=[key])
    task["input_since"], peer["state"] = 3, "input"
    idle.return_value = False
    assert SO.op_prepare_copy(repair) == dict(busy=[key])
    idle.return_value = True
    assert SO.op_prepare_copy(repair)["missing"] == [shared]
    shutil.copy2(cache, data / shared)
    assert not SO.op_prepare_copy(repair)["missing"]
    assert (dest / "rw/x").read_text() == "checkpoint" and not (dest / "rw/sub/x").exists()
    fixture.passed("a repair checks the exact input event and peers, preserving modified and deleted checkpoints")
    original = (dest / "plain").stat()
    (dest / "plain").write_text("modified")
    with raises(SO.Bad, "changed private"):
        SO.op_prepare_copy(repair)
    (dest / "plain").write_text("original")
    os.utime(dest / "plain", ns=(original.st_atime_ns, original.st_mtime_ns))
    fixture.passed("input repair refuses to replace a changed private file")
    task["state"] = "stopped"
    verify = dict(request, stopped=2)
    assert not SO.op_prepare_copy(verify)["missing"]
    (dest / "ro").unlink()
    with raises(SO.Bad, "link changed"):
        SO.op_prepare_copy(verify)
    assert not (dest / "ro").exists()
    fixture.passed("checking a stopped copy never changes its links")

sent = dict(ws=str(workspace), to="site", step=1, token="a", writable=ex["writable"])
assert SO.op_baseline(sent)
assert SO.op_baseline(dict(sent, verify=True))
with raises(SO.Bad, "invalid baseline"):
    SO.op_baseline(dict(sent, verify=True, new_token="b"))
assert not SO.op_baseline(dict(sent, writable={}, new_token="b"))
assert ws_files.read_sent(str(workspace))["token"] == "a"
assert SO.op_baseline(dict(sent, new_token="b"))
assert SO.op_baseline(dict(sent, new_token="b"))
assert not SO.op_baseline(dict(sent, verify=True))
assert ws_files.read_sent(str(workspace))["token"] == "b"
fixture.passed("sent verification and reassignment are conditional on the original writable inventory and owner")


def parallel_checks():
    from types import SimpleNamespace
    directory = root / "parallel"
    directory.mkdir()
    records = []
    evidence = mounted.Verified()
    real_stat, real_hash = os.lstat, SO.C.sha256

    def coarse(path):
        st = real_stat(path)
        return SimpleNamespace(st_mode=st.st_mode, st_nlink=st.st_nlink, st_dev=st.st_dev, st_ino=st.st_ino,
                               st_size=st.st_size, st_mtime_ns=st.st_mtime_ns, st_ctime_ns=1700000000000000000)

    for i in range(100):
        p = directory / str(i)
        p.write_bytes(b"data")
        st = coarse(p)
        digest = real_hash(p)
        records.append([p.name, 4, st.st_mtime_ns, digest])
        evidence.previous[str(p)] = mounted.version(st) + [digest]
        if i in (0, 3, 87):
            p.write_bytes(b"edit")
            os.utime(p, ns=(st.st_mtime_ns, st.st_mtime_ns))

    later = threading.Event()
    def read(path):
        if path.endswith("/0"):
            assert later.wait(5), "a slow first file stopped the other readers"
        if path.endswith("/87"):
            later.set()
        return real_hash(path)

    with patch.object(os, "lstat", coarse), patch.object(SO.C, "sha256", side_effect=read) as digest:
        assert SO.absent(str(directory), records, cache=evidence) == ["0", "3", "87"]
        assert digest.call_count == len(records) and not evidence.reused
        assert len(evidence.current) == 97 and str(directory / "0") not in evidence.current
    with patch.object(SO.C, "sha256", side_effect=OSError("disk error")), raises(OSError, "disk error"):
        SO.absent(str(directory), records)
    fixture.passed("parallel checks catch same-second rewrites, preserve missing order and propagate read errors")


parallel_checks()

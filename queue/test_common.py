#!/usr/bin/env python3
"""Tests for common.py: remote command time limits, private dirs, atomic writes with a mode, locks, relative paths,
/proc fields, nvidia-smi rows. Temp files, no machines.
    python3 queue/test_common.py
"""
import os
import sys
from pathlib import Path
from unittest.mock import patch

from testdata import fixture  # noqa: E402
T = fixture.tmpdir()
os.environ["TASKQ_DB"] = os.path.join(T, "taskq.db")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common as C  # noqa: E402

ok = fixture.ok


# commands on another machine are time-limited there too: after this side times out, no stuck process is left there
with patch.object(C, "_cfg") as config:
    machines = config.return_value.mtab.return_value
    machines.via.return_value = ("ssh", "fake-slurm-login")
    machines.machine.return_value = {"ssh_master": True}
    cmd = C.argv_on("fake", "cat ~/x | wc -l", 120)
    ok("run_on: limit remote shell lifetime and forbid reconnect when a master is required",
       cmd[-2:] == ["fake-slurm-login", "timeout -k 10 105 bash -c 'cat ~/x | wc -l'"] and "ProxyCommand=false" in cmd)
    machines.machine.return_value = {}
    ok("run_on: direct ssh remains available on ordinary machines", "ProxyCommand=false" not in C.argv_on("fake", "true"))
ok("run: local commands are not wrapped", C.run("echo hi")[1] == "hi\n")

# private_dir: node-local dirs with predictable names (shared temp dirs) are used only when they are this account's real dirs
import stat  # noqa: E402
pd = os.path.join(T, "shared", "mine")
ok("private_dir: missing -> created 0700 (with its parents)", C.private_dir(pd) and stat.S_IMODE(os.lstat(pd).st_mode) == 0o700)
os.chmod(pd, 0o775)
ok("private_dir: ours but open to others -> closed (0700)", C.private_dir(pd) and stat.S_IMODE(os.lstat(pd).st_mode) == 0o700)
os.makedirs(os.path.join(T, "target"))
os.chmod(os.path.join(T, "target"), 0o755)
os.symlink(os.path.join(T, "target"), os.path.join(T, "shared", "planted"))
open(os.path.join(T, "shared", "file"), "w").close()
ok("private_dir: a planted link or a file -> not ours (False), the link's target left as it was",
   not C.private_dir(os.path.join(T, "shared", "planted")) and not C.private_dir(os.path.join(T, "shared", "file"))
   and stat.S_IMODE(os.stat(os.path.join(T, "target")).st_mode) == 0o755)
_getuid = os.getuid
os.getuid = lambda: _getuid() + 1
try:
    other = not C.private_dir(pd)
finally:
    os.getuid = _getuid
ok("private_dir: another account's dir -> False, left as it is", other and stat.S_IMODE(os.lstat(pd).st_mode) == 0o700)

# atomic_write with a mode; flock: held -> None at once (wait=False), or waiting() said before waiting
kp = os.path.join(T, "keys", "k")
C.atomic_write(kp, "secret", mode=0o600)
control = os.path.join(T, "fixture-controls.json")
ok("missing worker controls have a readable empty digest, but corrupt controls are unknown",
   C.observed_controls(control) == C.controls_digest({}) and C.observed_controls(kp) is None)
C.atomic_write(control, '{"z": {}, "a": 1}')
ok("control matching does not depend on how JSON was written", C.observed_controls(control) == C.controls_digest({"a": 1, "z": {}}))
from contextlib import contextmanager  # noqa: E402
@contextmanager
def refuse_write():
    with next(Path(kp).parent.glob("*.tmp")).open() as f:
        assert f.read() == "new candidate"
    if os.path.lexists(kp):
        raise RuntimeError("fixture guard refused publication")
    yield
try:
    C.atomic_write(kp, "new candidate", guard=refuse_write)
except RuntimeError as e:
    ok("the publication guard is checked after staging, and refusal keeps the previous file",
       str(e) == "fixture guard refused publication" and open(kp).read() == "secret" and not list(Path(kp).parent.glob("*.tmp")))
else:
    ok("the publication guard must refuse", False)
ok("atomic_write: mode given -> the file has it, no temp file left", stat.S_IMODE(os.stat(kp).st_mode) == 0o600
   and open(kp).read() == "secret" and os.listdir(os.path.dirname(kp)) == ["k"])
d = Path(T, "collision")
d.mkdir()
(d / ".a.tmp").write_text("save")
(d / ".b.tmp").symlink_to(".a.tmp")
(d / ".c.tmp").mkdir()
with patch("secrets.token_hex", side_effect=list("abcdabcdabcd")):
    C.atomic_write(d / ("x" * 255), "full")
    C.atomic_copy(kp, d / "hard", link=True)
    C.atomic_link("hard", d / "link")
ok("file, link and directory collisions retry without overwriting a candidate",
   (d / ".a.tmp").read_text() == "save" and (d / ".b.tmp").is_symlink() and (d / ".c.tmp").is_dir()
   and (d / ("x" * 255)).read_text() == "full" and (d / "link").read_text() == "secret")
@contextmanager
def replace_candidate():
    (d / ".z.tmp").unlink()
    (d / ".z.tmp").write_text("unrelated")
    yield
with patch("secrets.token_hex", return_value="z"):
    try:
        C.atomic_write(d / "missing", "data", guard=replace_candidate)
    except OSError:
        pass
    assert (d / ".z.tmp").read_text() == "unrelated" and not (d / "missing").exists()
with patch.object(os, "fsync", side_effect=OSError("disk full")):
    try:
        C.atomic_write(kp, "data")
    except OSError:
        pass
    assert Path(kp).read_text() == "secret" and sorted(os.listdir(os.path.dirname(kp))) == ["k"]
from concurrent.futures import ThreadPoolExecutor  # noqa: E402
from threading import Barrier  # noqa: E402
barrier = Barrier(2)
@contextmanager
def writers():
    barrier.wait(5)
    yield
with patch("secrets.token_hex", side_effect=["same", "same", "other"]), ThreadPoolExecutor(2) as pool:
    jobs = [pool.submit(C.atomic_write, d / "shared", x, guard=writers) for x in ("first", "second")]
    for job in jobs:
        job.result()
assert (d / "shared").read_text() in ("first", "second")
lp = os.path.join(T, "locks", "x.lock")
held = C.flock(lp)
said = []
ok("flock: held elsewhere -> None at once with wait=False, nothing said", C.flock(lp, wait=False, waiting=lambda: said.append(1)) is None and not said)
_t = __import__("threading").Timer(0.3, held.close)
_t.start()
got = C.flock(lp, waiting=lambda: said.append(1))
ok("flock: held elsewhere -> waiting() once, then held when the other lets go", got is not None and said == [1])
got.close()

from unittest.mock import patch  # noqa: E402
import errno  # noqa: E402
import fcntl  # noqa: E402
seen = []
def unavailable(f, _flags):
    seen.append(f)
    raise OSError(errno.ENOTSUP, "fixture filesystem does not implement locks")
with patch.object(fcntl, "flock", side_effect=unavailable):
    for wait in (False, True):
        try:
            C.flock(lp, wait=wait, waiting=lambda: seen.append("busy"))
        except OSError as e:
            ok("filesystem lock errors retain their reason and close the failed handle",
               e.errno == errno.ENOTSUP and seen[-1].closed)
        else:
            raise AssertionError("filesystem error appeared to be contention")

# du uses allocated blocks. Hard links are charged to the first file encountered, before descending.
tree = Path(T) / "du"
hidden = tree / "code" / "nested"
outside = Path(T) / "outside"
hidden.mkdir(parents=True)
for p in (tree / "first", hidden / "private", outside):
    p.write_bytes(b"x" * 4096)
size = (tree / "first").stat().st_blocks * 512
os.link(tree / "first", hidden / "copy")
os.mkfifo(tree / "fifo")
(tree / "link").symlink_to(outside)
(tree / "broken").symlink_to(tree / "absent")
(hidden / "cycle").symlink_to(tree)
charged = set()
ok("du: skip_top affects only the second sum, ignore symlinks and special files",
   C.du([tree], skip_top={"code"}, seen=charged) == (2 * size, size) and len(charged) == 2)
ok("du: follow links once, including a cycle; deduplicate across calls and overlapping roots",
   C.du([tree, hidden, outside], follow=True, seen=charged) == (size, size) and len(charged) == 3)
ok("du: a direct file link needs follow, a missing path is ignored",
   C.du([tree / "link", tree / "absent"]) == (0, 0) and C.du([tree / "link"], follow=True) == (size, size))

# rel_under: strict relative paths (.. checked before normalising)
for bad, depth in (("a/..", 1), ("a/b/../c", 1), ("a/b/../c/d", 2), ("..", 1), ("/a", 1), ("/a/b", 2), ("", 1), (".", 1), ("./", 1),
                   ("a", 2), (None, 1), (3, 1)):
    ok(f"rel_under: {bad!r} (depth {depth}) -> None", C.rel_under(bad, depth) is None)
ok("rel_under: clean paths come back normalised", C.rel_under("a/./b//c/", 3) == "a/b/c" and C.rel_under("a") == "a"
   and C.rel_under("a..b/c", 2) == "a..b/c")

# proc_stat / proc_scan: this process's fields from /proc
st = C.proc_stat(os.getpid())
ok("proc_stat: own process -> state, parent, group, session, start ticks", st and int(st[1]) == os.getppid() and int(st[2]) == os.getpgrp()
   and int(st[3]) == os.getsid(0) and int(st[19]) > 0)
ok("proc_stat: no such process -> None", C.proc_stat(2 ** 22 + 1) is None)
ok("proc_scan: lists this process with the same fields", dict(C.proc_scan()).get(os.getpid(), [None])[:4] == st[:4])

# gpu_query: rows of a fake nvidia-smi; failing or missing -> None
fb = os.path.join(T, "fakebin")
os.makedirs(fb)
with open(os.path.join(fb, "nvidia-smi"), "w") as f:
    f.write('#!/bin/bash\n[[ $1 == -i && $2 == 9 ]] && { echo "no such GPU"; exit 6; }\nprintf "0, 100 MiB\\n\\n1 , 2048 MiB\\n"\n')
os.chmod(os.path.join(fb, "nvidia-smi"), 0o755)
path0 = os.environ["PATH"]
os.environ["PATH"] = fb + os.pathsep + path0
try:
    ok("gpu_query: one row per line, fields stripped, blank lines left out", C.gpu_query("--query-gpu=index,memory.used") == [["0", "100 MiB"], ["1", "2048 MiB"]])
    ok("gpu_query: nvidia-smi fails -> None (unknown), not its output", C.gpu_query("-i", "9", "--query-gpu=index") is None)
    os.environ["PATH"] = os.path.join(T, "nothing")
    ok("gpu_query: no nvidia-smi -> None", C.gpu_query("--query-gpu=index") is None)
finally:
    os.environ["PATH"] = path0

# Two aliases of a directory are both legitimate views; an ancestor loop or a failed subtree is not.
src = Path(T) / "inventory"
(src / "sub").mkdir(parents=True)
(src / "sub" / "item.txt").write_text("input")
(src / "alias").symlink_to(src / "sub")
ok("strict inventories preserve independent aliases",
   sorted(os.path.relpath(p, src) for p, _ in C.source_files(src)) == ["alias/item.txt", "sub/item.txt"])
scan = os.scandir


def failed_scan(path):
    if os.path.basename(path) == "sub":
        raise PermissionError("sub not readable")
    return scan(path)


with patch.object(os, "scandir", failed_scan):
    for read in (lambda: list(C.source_files(src)), lambda: list(C.source_files(src, dirs=[]))):
        try:
            read()
        except PermissionError:
            ok("a readable sibling cannot mask a partial inventory", True)
        else:
            raise AssertionError("partial inventory accepted")
(src / "sub" / "loop").symlink_to(src)
try:
    list(C.source_files(src))
except OSError as e:
    ok("loops are detected by directory identity", "loop" in str(e))
else:
    raise AssertionError("directory cycle ignored")
fixture.finish()

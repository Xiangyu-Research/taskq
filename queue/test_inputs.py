#!/usr/bin/env python3
"""Tests for inputs.py and run_task.sh input checks and the local private view: fake data dir of plain files and fake squeue in a
temp dir.
  python3 scripts/taskq/queue/test_inputs.py"""
import fcntl
import json
import os
import shutil
import stat
import subprocess
import sys
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import inputs as I  # noqa: E402

PY = [sys.executable, os.path.join(HERE, "inputs.py")]
T = fixture.tmpdir()
ok = fixture.ok


def run(*args, env=None):
    with patch.dict(os.environ, env or {}), patch.object(I, "KEEP_GB", float((env or {}).get("STAGE_KEEP_GB", I.KEEP_GB))):
        rc, out, err = fixture.capture(I.main, list(args))
    return rc, out.strip(), err.strip()


def squeue(*ids):
    with open(os.path.join(BIN, "squeue"), "w") as f:
        f.write("#!/bin/sh\n" + "".join(f"echo {i}\n" for i in ids) if ids else "#!/bin/sh\nexit 1\n")
    os.chmod(os.path.join(BIN, "squeue"), 0o755)


mode = lambda p: stat.S_IMODE(os.lstat(p).st_mode)  # noqa: E731
ino = lambda p: os.stat(p).st_ino  # noqa: E731
mt = lambda p: os.stat(p).st_mtime_ns  # noqa: E731

# data dir: plain files
DATA = os.path.join(T, "data")
V = os.path.join(DATA, "in", "ds1")
os.makedirs(os.path.join(V, "sub"))
files = {f"sub/c{i}.b2nd": os.urandom(3000 + i) for i in range(6)}
files["dataset.json"] = b'{"a": 1}'
for rel, c in files.items():
    open(os.path.join(V, rel), "wb").write(c)
RELS = sorted("in/ds1/" + r for r in files)
NOENV = dict(STAGE_KEEP_GB="0", PATH=os.environ["PATH"])


def at(root, k, r):
    return os.path.join(root, "views", k, "in", "ds1", r)


def real_of(root, k, r):
    return os.path.realpath(at(root, k, r))


def loc(root, r):
    return I.local(root, "in/ds1/" + r, I.look(os.path.join(V, r))[2])


for paths, code, detail in (
        ([V], 0, DATA),
        ([V, os.path.join(DATA, "in", "nothere")], 4, "missing inputs"),
        ([os.path.join(DATA, "in", "*", "sub", "c*.b2nd")], 0, DATA),
        ([os.path.join(DATA, "in", "*", "nope*")], 4, "no matches")):
    rc, out, err = run("prepare", DATA, "k1", "", *paths)
    ok(f"input check {paths}: {detail}", rc == code and (out == DATA if not code else detail in err and os.path.basename(paths[-1]) in err))
if os.getuid() != 0:
    os.chmod(os.path.join(V, "sub"), 0)
    rc, out, err = run("prepare", DATA, "k1", "", os.path.join(DATA, "in"))
    os.chmod(os.path.join(V, "sub"), 0o755)
    ok("input check: unreadable subdir → exit 4, not treated as empty", rc == 4 and "unreadable" in err)
    os.chmod(os.path.join(V, "sub", "c0.b2nd"), 0)
    rc, out, err = run("prepare", DATA, "k1", "", V)
    os.chmod(os.path.join(V, "sub", "c0.b2nd"), 0o644)
    ok("input check: unreadable file → exit 4 and names it", rc == 4 and "c0.b2nd" in err)
os.symlink(os.path.join(T, "gone"), os.path.join(V, "sub", "dangling"))
rc, out, err = run("prepare", DATA, "k1", "", V)
os.remove(os.path.join(V, "sub", "dangling"))
ok("input check: a link in the data dir whose target is gone → exit 4 and names it", rc == 4 and "dangling" in err)

loop = os.path.join(V, "sub", "loop")
os.symlink(V, loop)
rc, out, err = run("prepare", DATA, "k1", "", V)
os.unlink(loop)
ok("input check: a directory cycle refuses the whole input", rc == 4 and "loop" in err)

# local private view (fake squeue: job 5 has ended)
BIN = os.path.join(T, "bin")
os.makedirs(BIN)
squeue(7)
TMP = os.path.join(T, "tmp")
L7 = os.path.join(TMP, "taskq_stage_7")
old = os.path.join(TMP, "taskq_stage_5")
os.makedirs(os.path.join(old, "data"))
env = dict(NOENV, PATH=BIN + ":" + os.environ["PATH"])

# copied halfway before this job's first copy: a temp file of a stopped copy, one of a copy still running (this process), a partial
# local copy (other size, the original's mtime) and a stale one (right size, other mtime)
os.makedirs(os.path.dirname(loc(L7, "sub/c0.b2nd")))
os.chmod(L7, 0o700)
stale = loc(L7, "sub/c0.b2nd") + f".{fixture.dead_pid()}.tmp"
running = loc(L7, "sub/c0.b2nd") + f".{os.getpid()}.tmp"
for p in (stale, running):
    open(p, "w").write("half")
part, wrong = loc(L7, "sub/c1.b2nd"), loc(L7, "sub/c2.b2nd")
for p in (part, wrong):
    os.makedirs(os.path.dirname(p), exist_ok=True)
open(part, "wb").write(files["sub/c1.b2nd"][:100])
open(wrong, "wb").write(bytes(len(files["sub/c2.b2nd"])))
for p, r in ((part, "sub/c1.b2nd"), (wrong, "sub/c2.b2nd")):
    os.chmod(p, 0o400)
os.utime(part, ns=(mt(os.path.join(V, "sub/c1.b2nd")),) * 2)
os.utime(wrong, ns=(mt(os.path.join(V, "sub/c2.b2nd")) + 10 ** 9,) * 2)

rc, out, err = run("prepare", DATA, "k1", L7, V, env=env)
view = os.path.join(L7, "views", "k1")
ok("local view: prints the view root, same relative paths as the data dir, all pointing at the originals at first", rc == 0 and out == view
   and all(real_of(L7, "k1", r) == os.path.join(V, r) for r in files))
ok("local view: removes ended jobs' dirs on this node, keeps running ones", not os.path.exists(old) and os.path.isdir(L7))
todo = json.load(open(view + ".todo.json"))
ok("local view: the copy list has every file with its original path, size and mtime", sorted(x[0] for x in todo) == RELS
   and all(x[1] == os.path.join(DATA, x[0]) and x[2] == os.path.getsize(x[1]) and x[3] == mt(x[1]) for x in todo))
ok("copied halfway: a partial local copy (other size) and a stale one (other mtime) are not used by the view",
   real_of(L7, "k1", "sub/c1.b2nd") == os.path.join(V, "sub/c1.b2nd") and real_of(L7, "k1", "sub/c2.b2nd") == os.path.join(V, "sub/c2.b2nd"))

first = fixture.run(PY[1], "copy", L7, "k1", env=dict(os.environ, **env))
rc, out = first.returncode, first.stdout
ok("copy: removes temp files left by a stopped copy, keeps one of a copy still running", not os.path.exists(stale) and os.path.exists(running))
os.remove(running)
ok("copy: every file copied to <root>/data/<rel> (the partial and stale copies replaced), the summary line counts them",
   rc == 0 and "7/7 files (new 7" in out and "hard-linked 0, already present 0" in out
   and all(open(loc(L7, r), "rb").read() == c for r, c in files.items()))
ok("copy: local copies carry the original's mtime, are regular files closed to group and others",
   all(mt(loc(L7, r)) == mt(os.path.join(V, r)) and stat.S_ISREG(os.lstat(loc(L7, r)).st_mode) and mode(loc(L7, r)) & 0o022 == 0 for r in files))
ok("copy: the view points at the local copies", all(os.readlink(at(L7, "k1", r)) == loc(L7, r) for r in files))
ok("copy: no temp files left in the view or the local data", not any(f.endswith(".tmp") for d, _, fs in os.walk(L7) for f in fs))

# next task of the same job: usable local copies are linked at once; a changed original (new mtime) is not, and is copied again
rc, out, err = run("prepare", DATA, "k2", L7, V, env=env)
ok("second task: the view links straight to the usable local copies, nothing to copy", rc == 0
   and json.load(open(os.path.join(L7, "views", "k2.todo.json"))) == [] and all(os.readlink(at(L7, "k2", r)) == loc(L7, r) for r in files))
dj = os.path.join(V, "dataset.json")
open(dj, "wb").write(b'{"a": 2}')
os.utime(dj, ns=(mt(dj) + 10 ** 9,) * 2)
rc, out, err = run("prepare", DATA, "k3", L7, V, env=env)
ok("original changed (other size and mtime): its local copy is not used, the view reads the new original, only it is listed", rc == 0
   and [x[0] for x in json.load(open(os.path.join(L7, "views", "k3.todo.json")))] == ["in/ds1/dataset.json"]
   and open(at(L7, "k3", "dataset.json"), "rb").read() == b'{"a": 2}')
os.utime(dj, ns=(mt(dj) + 10 ** 9,) * 2)
rc, out, err = run("copy", L7, "k3", env=env)
ok("original changed between the check and the copy: not copied, the view keeps reading the original", rc == 0
   and "1 were not copied" in out and "changed since the check" in out and real_of(L7, "k3", "dataset.json") == dj)
rc, out, err = run("prepare", DATA, "k3", L7, V, env=env)
rc, out, err = run("copy", L7, "k3", env=env)
ok("changed original: copied again, the local copy gets the new content and mtime", rc == 0 and "1/1 files (new 1" in out
   and open(at(L7, "k3", "dataset.json"), "rb").read() == b'{"a": 2}' and mt(loc(L7, "dataset.json")) == mt(dj)
   and os.readlink(at(L7, "k3", "dataset.json")) == loc(L7, "dataset.json"))
files["dataset.json"] = b'{"a": 2}'

# another job on this node: matching copies are hard-linked; one with another mtime, and one others may write, are copied instead
squeue(7, 8)
L8 = os.path.join(TMP, "taskq_stage_8")
os.utime(loc(L7, "sub/c5.b2nd"), ns=(mt(loc(L7, "sub/c5.b2nd")) + 10 ** 9,) * 2)
os.chmod(loc(L7, "sub/c4.b2nd"), 0o664)
rc, out, err = run("prepare", DATA, "k8", L8, V, env=env)
ok("other job: no local copy of its own yet, the view reads the originals", rc == 0 and len(json.load(open(os.path.join(L8, "views", "k8.todo.json")))) == 7)
rc, out, err = run("copy", L8, "k8", env=env)
linked = [r for r in files if r not in ("sub/c4.b2nd", "sub/c5.b2nd")]
ok("other job: hard-links the matching copies (same inode) instead of copying again", rc == 0 and "hard-linked 5" in out and "new 2" in out
   and all(ino(loc(L8, r)) == ino(loc(L7, r)) for r in linked))
ok("other job: a copy with another mtime or writable by others is not hard-linked; copied from the original with its mtime",
   all(ino(loc(L8, r)) != ino(loc(L7, r)) and open(loc(L8, r), "rb").read() == files[r] and mt(loc(L8, r)) == mt(os.path.join(V, r))
       and mode(loc(L8, r)) & 0o022 == 0 for r in ("sub/c4.b2nd", "sub/c5.b2nd"))
   and all(os.readlink(at(L8, "k8", r)) == loc(L8, r) for r in files))

# Same path, size and exact mtime are not content identity. A new version must not change existing views.
alt_data = os.path.join(T, "alternate")
alt = os.path.join(alt_data, "in", "ds1", "dataset.json")
os.makedirs(os.path.dirname(alt))
open(alt, "wb").write(b'{"a": 9}')
os.utime(alt, ns=(mt(dj),) * 2)
for root, key in ((L7, "alt7"), (L8, "alt8")):
    run("prepare", alt_data, key, root, alt, env=env)
    ok("different sources with identical metadata: the previous cache entry is not used",
       open(at(root, key, "dataset.json"), "rb").read() == b'{"a": 9}')
    run("copy", root, key, env=env)
    ok("copying the second source keeps existing views isolated",
       open(at(root, key, "dataset.json"), "rb").read() == b'{"a": 9}'
       and open(at(L7, "k3", "dataset.json"), "rb").read() == b'{"a": 2}')
# A matching, read-only candidate with wrong bytes must not be shared with another job.
damaged = real_of(L7, "alt7", "dataset.json")
os.chmod(damaged, 0o600)
open(damaged, "wb").write(b'{"a": 0}')
os.utime(damaged, ns=(mt(alt),) * 2)
os.chmod(damaged, 0o400)
L99 = os.path.join(TMP, "taskq_stage_99")
squeue(7, 8, 99)
run("prepare", alt_data, "alt99", L99, alt, env=env)
rc, out, err = run("copy", L99, "alt99", env=env)
ok("another job: verify bytes, not just source identity, size and mtime",
   "new 1" in out and open(at(L99, "alt99", "dataset.json"), "rb").read() == b'{"a": 9}')

# the written copy does not match the bytes read (MD5): not used, the view keeps reading the original
TMP2 = os.path.join(T, "tmp2")
L9 = os.path.join(TMP2, "taskq_stage_9")
run("prepare", DATA, "k9", L9, V, env=env)
BAD = "sub/c3.b2nd"
_md5 = I.md5_of


def corrupt(f):
    if os.fstat(f.fileno()).st_size == len(files[BAD]):
        f.seek(0)
        b = f.read(1)
        f.seek(0)
        f.write(bytes([b[0] ^ 0xff]))
        f.flush()
    return _md5(f)


with patch.object(I, "md5_of", corrupt):
    rc, out, err = run("copy", L9, "k9", env=env)
ok("MD5 mismatch: the file is not used, the view still points at the original, reported, no temp file left", rc == 0
   and "6/7 files" in out and "1 were not copied" in out and "MD5" in out and real_of(L9, "k9", BAD) == os.path.join(V, BAD)
   and not os.path.exists(loc(L9, BAD)) and not any(f.endswith(".tmp") for d, _, fs in os.walk(L9) for f in fs), out)
ok("MD5 mismatch: the other files switch to local copies", all(os.readlink(at(L9, "k9", r)) == loc(L9, r) for r in files if r != BAD))

with patch.object(os, "kill", side_effect=[PermissionError, ProcessLookupError]):
    perm, gone = I.alive(12345), I.alive(12345)
ok("process alive: PermissionError means alive (another user's process), ProcessLookupError means gone", perm is True and gone is False
   and I.alive(os.getpid()) and not I.alive(fixture.dead_pid()))

# free space: what other jobs on this node have (hard-linkable) does not count as bytes to copy; copies on this node are serialized
# (lock), so two concurrent checks do not each count alone
squeue(7, 8, 10, 11)
L10 = os.path.join(TMP, "taskq_stage_10")
run("prepare", DATA, "k10", L10, V, env=env)
with patch.object(shutil, "disk_usage", return_value=shutil._ntuple_diskusage(0, 0, 1024 ** 3 + 10)):
    rc, out, err = run("copy", L10, "k10", env=dict(env, STAGE_KEEP_GB="1"))
ok("free space: what other jobs on this node already have (hard links) does not count as bytes to copy", "hard-linked 7" in out and "not copying" not in out)
L11 = os.path.join(TMP, "taskq_stage_11")
run("prepare", DATA, "k11", L11, V, env=env)
lk = open(os.path.join(TMP, f".taskq_stage_{os.getuid()}.lock"), "a")
fcntl.flock(lk, fcntl.LOCK_EX)
p11 = subprocess.Popen(PY + ["copy", L11, "k11"], stdout=subprocess.PIPE, text=True, env=dict(os.environ, **env))
try:
    p11.wait(timeout=2)
except subprocess.TimeoutExpired:
    pass
waited = p11.poll() is None
fcntl.flock(lk, fcntl.LOCK_UN)
lk.close()
out11 = p11.communicate(timeout=60)[0]
ok("copies on this node queue: wait while another copy holds the lock, then copy as usual", waited and p11.returncode == 0 and "hard-linked 7" in out11)

# job arrays: squeue %i is <array id>_<index>, while the local dir uses each subjob's own id (%A); another job must not remove it
with open(os.path.join(BIN, "squeue"), "w") as f:
    f.write('#!/bin/sh\ncase "$*" in *%A*) echo "7 7"; echo "8 3_0";; *) echo 7; echo 3_0;; esac\n')
rc, out, err = run("prepare", DATA, "k1", L7, V, env=env)
ok("an array subjob (job 8, shown as 3_0) is alive: keep its local dir", rc == 0 and os.path.isdir(L8))

# not enough disk: copy nothing, keep reading in place
squeue(7, 8, 12)
TMP3 = os.path.join(T, "tmp3")
L12 = os.path.join(TMP3, "taskq_stage_12")
run("prepare", DATA, "k12", L12, V, env=dict(env, STAGE_KEEP_GB="1e9"))
rc, out, err = run("copy", L12, "k12", env=dict(env, STAGE_KEEP_GB="1e9"))
ok("not enough disk: copy nothing, the view still points at the originals", rc == 0 and "not copying" in out
   and all(real_of(L12, "k12", r) == os.path.join(V, r) for r in files) and not os.path.exists(os.path.join(L12, "data")))

# when squeue fails, do not remove other jobs' dirs
squeue()
L6 = os.path.join(TMP, "taskq_stage_6")
os.makedirs(L6)
rc, out, err = run("prepare", DATA, "k5", L7, V, env=env)
ok("squeue fails: keep other jobs' dirs", rc == 0 and os.path.isdir(L8) and os.path.isdir(L6))

# the local root and other jobs' dirs sit in a shared temp dir with predictable names: only private dirs of this account are used
ok("local root: created private (0700)", mode(L7) == 0o700 and mode(L8) == 0o700)
L13 = os.path.join(TMP, "taskq_stage_13")
os.makedirs(L13)
os.chmod(L13, 0o755)
rc, out, err = run("prepare", DATA, "k13", L13, V, env=env)
ok("local root of ours made open: closed to others (0700), used", rc == 0 and out == os.path.join(L13, "views", "k13") and mode(L13) == 0o700)
ELSE = os.path.join(T, "elsewhere")
os.makedirs(ELSE)
L14 = os.path.join(TMP, "taskq_stage_14")
os.symlink(ELSE, L14)
rc, out, err = run("prepare", DATA, "k14", L14, V, env=env)
rc2, out2, err2 = run("copy", L14, "k14", env=env)
ok("a link planted at the local root: inputs read in place (prints the data dir, says why), nothing written where it points",
   rc == 0 and out == DATA and "not a private dir" in err and rc2 == 0 and os.listdir(ELSE) == [])
L15 = os.path.join(TMP, "taskq_stage_15")
os.makedirs(L15)
with patch.object(os, "getuid", return_value=os.getuid() + 1):
    rc, out, err = run("prepare", DATA, "k15", L15, V, env=env)
ok("local root made by another account: inputs read in place, nothing written there", rc == 0 and out == DATA and os.listdir(L15) == [])

# the copy lock (shared by this account's jobs on the node, in the shared temp dir) replaced by a link: no copy, nothing written there
TMP4 = os.path.join(T, "tmp4")
L33 = os.path.join(TMP4, "taskq_stage_33")
VICTIM = os.path.join(T, "victim")
open(VICTIM, "w").write("keep")
os.makedirs(TMP4)
os.symlink(VICTIM, os.path.join(TMP4, f".taskq_stage_{os.getuid()}.lock"))
run("prepare", DATA, "k33", L33, V, env=env)
rc, out, err = run("copy", L33, "k33", env=env)
ok("a link planted as the copy lock: not copying (reading in place), the file it points at untouched", rc == 0 and "not copying" in out
   and open(VICTIM).read() == "keep" and all(real_of(L33, "k33", r) == os.path.join(V, r) for r in files))

# another account's dirs on the node (needs root to make them): never hard-linked from, never removed
if os.getuid() == 0:
    TMP5 = os.path.join(T, "tmp5")
    L40, L41 = os.path.join(TMP5, "taskq_stage_40"), os.path.join(TMP5, "taskq_stage_41")
    run("prepare", DATA, "k40", L40, V, env=env)
    run("copy", L40, "k40", env=env)
    for d, _, fs in os.walk(L40):
        for x in [d] + [os.path.join(d, f) for f in fs]:
            os.lchown(x, 4242, 4242)
    squeue(41)
    run("prepare", DATA, "k41", L41, V, env=env)
    rc, out, err = run("copy", L41, "k41", env=env)
    ok("another account's job dir: not hard-linked from (copied from the original), not removed although its job is not running",
       rc == 0 and "hard-linked 0" in out and "new 7" in out and os.path.isdir(L40))
    squeue()
else:
    print("SKIP: another account's job dir (needs root to make files of another account)")

copy_source = os.path.join(T, "mode-original")
copy_target = os.path.join(T, "mode-local")
with open(copy_source, "wb") as f:
    f.write(b"fixture")
st = os.stat(copy_source)
I.put_copy(copy_source, copy_target, st.st_size, st.st_mtime_ns)
ok("a new local copy is readable by its owner and only read-only modes can be used",
   mode(copy_target) & 0o400 and not mode(copy_target) & 0o222 and I.usable(copy_target, st.st_size, st.st_mtime_ns) is not None)
os.chmod(copy_target, 0o040)
ok("a stale cached copy without an owner-read bit is not published", I.usable(copy_target, st.st_size, st.st_mtime_ns) is None)

# run_task.sh: missing inputs → exit 4 without running the command; all present → the command reads from TASK_INPUTS_ROOT; with a staging dir (TASKQ_STAGE_ROOT) and local_inputs → read the local view
RT = os.path.join(HERE, "run_task.sh")
OUT = os.path.join(DATA, "jobs", "t")


def rtask(inputs, local, *, manifest=None, read_dynamic=False, **e):
    args = ["command", "key=t/one", "env=stats", "out=jobs/t", "done=DONE", f"inputs={json.dumps(inputs)}",
            f"res={json.dumps(dict(local_inputs=local))}",
            'cmd=cat "$TASK_INPUTS_ROOT/in/ds1/dataset.json" > "$TASKQ_DATA/jobs/t/seen"; echo "$TASK_INPUTS_ROOT" > "$TASKQ_DATA/jobs/t/root"; touch "$TASKQ_DATA/jobs/t/DONE"']
    from testdata.sample import parse_kv, step
    import spec as S
    values = parse_kv(args[1:])
    if manifest:
        if read_dynamic:
            values["cmd"] = 'cat "$TASK_INPUTS_ROOT/in/dynamic.txt" > "$TASKQ_DATA/jobs/t/seen"; touch "$TASKQ_DATA/jobs/t/DONE"'
        resolved = S.sendable(step(values))
        resolved["input_manifest"] = manifest
        # The worker must not re-evaluate this producer-side command.
        resolved["inputs_cmd"] = "exit 2"
        args = ["--spec", json.dumps(resolved)]
    else:
        args = ["--spec", json.dumps(S.sendable(step(values)))]
    envx = dict(os.environ, TASKQ_DATA=DATA, TASK_JOBTAG="t-1", TMPDIR=TMP, PATH=BIN + ":" + os.environ["PATH"], STAGE_KEEP_GB="0", **e)
    envx.pop("SLURM_JOB_ID", None)
    envx.update(e)
    shutil.rmtree(OUT, ignore_errors=True)
    return subprocess.run(["bash", RT] + args, capture_output=True, text=True, env=envx)


envs_ok = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), "sites", "mtab.py"), "activate", "stats"], capture_output=True).returncode == 0
if envs_ok:
    squeue(7)
    r = rtask(["in/ds1", "in/nothere"], 0)
    ok("run_task.sh: missing inputs → exit 4, command did not run", r.returncode == 4 and not os.path.exists(os.path.join(OUT, "DONE")))
    r = rtask(["in/ds1"], 0)
    ok("run_task.sh: inputs present, no local copy → TASK_INPUTS_ROOT is the data dir", r.returncode == 0
       and open(os.path.join(OUT, "root")).read().strip() == DATA and open(os.path.join(OUT, "seen")).read() == '{"a": 2}')
    r = rtask(["in/ds1"], 1, SLURM_JOB_ID="7", TASKQ_STAGE_ROOT=L7)
    ok("run_task.sh: staging dir and local_inputs → read the private view on the node's local disk", r.returncode == 0
       and open(os.path.join(OUT, "root")).read().strip() == os.path.join(L7, "views", "t__one")
       and open(os.path.join(OUT, "seen")).read() == '{"a": 2}')
    r = rtask(["in/ds1"], 0, SLURM_JOB_ID="7", TASKQ_STAGE_ROOT=L7)
    ok("run_task.sh: task did not ask for local_inputs → read the data dir", r.returncode == 0 and open(os.path.join(OUT, "root")).read().strip() == DATA)

    from hashlib import sha256
    import proto
    dynamic = os.path.join(DATA, "in", "dynamic.txt")
    with open(dynamic, "w") as f:
        f.write("pinned dynamic input")
    body = json.dumps(["in/ds1/dataset.json", "in/dynamic.txt"]).encode()
    manifest = f"{proto.INPUT_MANIFEST_DIR}/{sha256(body).hexdigest()}.json"
    os.makedirs(os.path.dirname(os.path.join(DATA, manifest)), exist_ok=True)
    with open(os.path.join(DATA, manifest), "wb") as f:
        f.write(body)
    for static in ([], ["in/ds1"]):
        for local in (0, 1):
            r = rtask(static, local, manifest=manifest, read_dynamic=True, SLURM_JOB_ID="7", TASKQ_STAGE_ROOT=L7)
            ok("pinned dynamic inputs are available with or without static imports and local staging", r.returncode == 0
               and open(os.path.join(OUT, "seen")).read() == "pinned dynamic input", (r.returncode, r.stderr))
    os.unlink(dynamic)
    r = rtask(["in/ds1"], 1, manifest=manifest, read_dynamic=True, SLURM_JOB_ID="7", TASKQ_STAGE_ROOT=L7)
    ok("a missing pinned dynamic member prevents task launch even when the static input exists",
       r.returncode == 4 and not os.path.exists(os.path.join(OUT, "DONE")), (r.returncode, r.stderr))

    blocked = os.path.join(T, "stage-blocked")
    os.mkdir(blocked, 0o700)
    open(os.path.join(blocked, "views"), "w").close()
    r = rtask(["in/ds1"], 1, SLURM_JOB_ID="7", TASKQ_STAGE_ROOT=blocked)
    ok("run_task.sh: confirmed inputs survive a local staging error", r.returncode == 0
       and open(os.path.join(OUT, "root")).read().strip() == DATA and os.path.exists(os.path.join(OUT, "DONE")))

    fake = os.path.join(BIN, "python3")
    with open(fake, "w") as f:
        f.write("#!/bin/sh\n"
                'if [ "${1##*/}" = inputs.py ] && [ "$2" = prepare ]; then exit "$FAKE_INPUT_CHECK"; fi\n'
                f'exec "{sys.executable}" "$@"\n')
    os.chmod(fake, 0o755)
    try:
        for fake_rc in ("0", "37"):
            r = rtask(["in/ds1"], 0, FAKE_INPUT_CHECK=fake_rc)
            ok("run_task.sh: an input checker without a confirmed data root never starts the command",
               r.returncode == I.proto.EXIT["run_unreadable"] and not os.path.exists(os.path.join(OUT, "seen"))
               and not os.path.exists(os.path.join(OUT, "DONE")))
    finally:
        os.unlink(fake)
else:
    print("SKIP: run_task.sh checks: the test machine table does not recognize this machine (no stats env)")

shutil.rmtree(T, ignore_errors=True)
fixture.finish()

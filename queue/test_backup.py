#!/usr/bin/env python3
"""Tests for backup.py (scheduled backups of backup_paths to backup machines), contacting no machine:
  1. plan: which backups are due from the hub's job records (none yet, running, done recently / long ago, failed → a problem,
     stopped → wait for the next interval, lost ones left out), paused or unreachable machines and machines without backup_paths skipped, no job
     list → nothing;
  2. run_due: dry run, jobs started through jobs.add (step, key, command), one already running, a start that fails;
  3. taskq internal backup (backup.py run): --help, usage and a machine that is not a backup target exit 2.
The copy itself (tunnel.mirror, site_ops.py backup) is tested in sync/test_tunnel.py.
    python3 queue/test_backup.py"""
import io
import os
import sys
from pathlib import Path
from unittest.mock import patch
from contextlib import redirect_stderr, redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
from testdata import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir(prefix="tqbackup")
os.environ.update(HOME=T, TASKQ_MACHINE="hub", TASKQ_DB=os.path.join(T, "taskq.db"), TASKQ_LAST=os.path.join(T, "last"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402
import cfg  # noqa: E402
import backup as B  # noqa: E402
import jobs  # noqa: E402
M = cfg.mtab()

ok = fixture.ok
NOW = 1_000_000_000.0
DAY = P.BACKUP_EVERY
BK = "site-slurm"
M.MACHINES[BK]["backup_paths"] = ("hub:/srv/demo/data", "hub:/srv/demo/extra")


def job(state, started, rc=None, jid="7", name=f"{P.BACKUP}:{BK}"):
    return dict(id=jid, name=name, state=state, started=started, ended=None if state == "running" else started + 60, rc=rc)


def snap(js=(), ok_=True):
    return dict(jobs={"hub": list(js)}, ok={"hub": True, BK: ok_})


def plan(*a, **k):
    return B.plan(snap(*a, **k), now=NOW)


ok("targets: backup machines with backup_paths, not the store", B.targets(M) == [BK], B.targets(M))
ok("no job yet → due", plan() == ([BK], {}), plan())
ok("no job list on the hub → nothing", B.plan(dict(jobs={}, ok={}), now=NOW) == ([], {}))
ok("running → not due", plan([job("running", NOW - 2 * DAY)]) == ([], {}))
ok("done an hour ago → not due", plan([job("done", NOW - 3600, rc=0)]) == ([], {}))
ok("done a day ago → due", plan([job("done", NOW - DAY - 1, rc=0)]) == ([BK], {}))
ok("only the newest counts", plan([job("done", NOW - 2 * DAY, rc=0), job("done", NOW - 60, rc=0, jid="8")]) == ([], {}))
ok("another machine's job does not count", plan([job("done", NOW - 60, rc=0, name=f"{P.BACKUP}:x")]) == ([BK], {}))
ok("lost jobs are left out", plan([job("done", NOW - 2 * DAY, rc=0), job("lost", NOW - 60, jid="8")]) == ([BK], {}))
due, stuck = plan([job("failed", NOW - 3600, rc=1)])
aid = P.alert_id("backup", "failed", BK)
ok("failed recently → not due, one problem", due == [] and list(stuck) == [aid], (due, stuck))
txt = str(stuck.get(aid))
ok("the problem names paths, target, job and its log", all(w in txt for w in
   ("/srv/demo/extra", "Slurm:~/st", "hub job 7", "exit 1", "taskq jobs log 7")), txt)
ok("an intentional stop retains the schedule without a failure alert", plan([job("stopped", NOW - 1, rc=143)]) == ([], {}))
ok("a stopped job becomes due on the next day", plan([job("stopped", NOW - DAY - 1)]) == ([BK], {}))
ok("an unexpected termination still alerts", aid in plan([job("failed", NOW - 1, rc=143)])[1])
ok("a later success clears the problem", plan([job("failed", NOW - 2 * DAY, rc=1), job("done", NOW - 60, rc=0, jid="8")]) == ([], {}))
ok("unreachable this pass → not due", plan(ok_=False) == ([], {}))
real_paused = M.pause_set
M.pause_set = lambda n, t=None: "by hand" if n == BK else None
ok("pausing or paused → not due", plan() == ([], {}))
M.pause_set = real_paused
paths = M.MACHINES[BK].pop("backup_paths")
ok("no backup_paths → not a target", B.targets(M) == [] and plan() == ([], {}))
M.MACHINES[BK]["backup_paths"] = paths
with patch.dict(M.MACHINES[BK], backup_paths="site-res:/runs"):
    with patch.object(M, "pause_set", lambda n: n == "site-res"):
        ok("a pausing or paused source defers its backup", plan() == ([], {}))
    s = snap()
    s["ok"]["site-res"] = False
    ok("an unreachable source defers its backup", B.plan(s) == ([], {}))
with patch.dict(M.MACHINES[BK], backup_paths="typo:/runs"):
    ok("an unknown backup source raises a problem", not plan()[0] and P.alert_id("backup", "start", BK) in plan()[1])

real_plan, real_add = B.plan, jobs.add
B.plan = lambda s, now=None: ([BK], {})
started = []


def fake_add(step, key, cmd, to, label, **meta):
    started.append((step, key, cmd, to, label))
    return "42"


jobs.add = fake_add
msgs, stuck = B.run_due(snap(), dry=True)
ok("dry run: one line, nothing started", msgs == [f"would start the {B.what(M, BK)}"] and not started and not stuck, (msgs, started))
msgs, stuck = B.run_due(snap())
ok("start: one hub job backup:<machine>", len(started) == 1 and started[0][:2] == (P.BACKUP, BK) and started[0][3] == BK, started)
ok("start: the job runs backup.py run <machine>", started[0][2].endswith(f"backup.py run {BK}") and "python3 " in started[0][2], started)
ok("start: one line with the job id", msgs == [f"started the {B.what(M, BK)} (hub job 42)"] and not stuck, (msgs, stuck))


def busy(*a, **k):
    raise jobs.Busy("running")


jobs.add = busy
ok("already running → nothing, no problem", B.run_due(snap()) == ([], {}))


def broken(*a, **k):
    raise OSError("disk full")


jobs.add = broken
msgs, stuck = B.run_due(snap())
sid = P.alert_id("backup", "start", BK)
ok("a start that fails → a problem", msgs == [] and list(stuck) == [sid] and "disk full" in str(stuck[sid]), (msgs, stuck))
ok("native backup job starts unbuffered like a relay job", bool(started) and all("python3 -u" in row[2] for row in started))
B.plan, jobs.add = real_plan, real_add

for argv, what in (([], "no args"), (["run"], "no machine"), (["go", BK], "unknown word"), (["run", "hub"], "the store"),
                   (["run", "site-res"], "not a backup machine")):
    with redirect_stderr(io.StringIO()):
        rc = B.main(argv)
    ok(f"backup.py run: {what} → exit 2", rc == 2, rc)
out = io.StringIO()
with redirect_stdout(out):
    rc = B.main(["run", "--help"])
ok("taskq internal backup --help: the usage, exit 0", rc == 0 and "taskq internal backup <machine>" in out.getvalue(), (rc, out.getvalue()))

import relay_remote as RM  # noqa: E402
import site_ops  # noqa: E402
import schema  # noqa: E402

M.MACHINES[BK]["backup_paths"] = "hub:/srv/demo/data"
with patch.object(RM, "store_op", return_value=[]) as call, redirect_stdout(io.StringIO()):
    rc = B.main(["run", BK])
ok("one backup path stays one path in the store operation", rc == 0 and call.call_args.args[1]["paths"] == ["hub:/srv/demo/data"])
with patch.object(RM, "store_op", return_value=[]) as call, redirect_stdout(io.StringIO()):
    rc = B.main(["run", BK, "--full"])
ok("--full checks the backup target even for cached source entries", rc == 0 and call.call_args.args[1]["full"])


def paths(items):
    return schema.backup_paths(items, M.MACHINES, BK)


ok("a bare string is checked like its list form", paths("relative") == paths(["relative"]) and paths("relative")[1])
link = os.path.join(T, "root-link")
os.symlink("/", link)
for invalid in ("/", "//", "relative", "hub:" + link, "/other/" + os.path.basename(T), 42, "misspelled:/a", "site-res:/",
                "site-res:relative", BK + ":/a", "site-res:/foo/../x", "hub:" + T):
    with patch.object(site_ops, "mods") as mods:
        try:
            site_ops.op_backup(dict(paths=["hub:" + T, invalid], to=BK, into="/archive"))
        except site_ops.Bad:
            pass
        else:
            raise AssertionError(invalid)
        ok(f"invalid backup path {invalid}: refuse the whole backup before transfer", not mods.called)

for items in (["site-res:/a", "site-res:/a/b"], ["hub:/x", "/srv/hub"], ["site-res:/x", "site-res:/x/"]):
    ok(f"overlap or collision: {items}", paths(items)[1])

# Simulate source and destination nodes under the fixture directory without network or a home-directory fallback.
tunnel = site_ops.mods()[2]
source, target = Path(T, "source"), Path(T, "target")
source.mkdir()
target.mkdir()
(source / "result").write_text("ok")
import threading  # noqa: E402

first, release, queued = (threading.Event() for _ in range(3))
order, errors = [], []
copy_baseline = tunnel.local_copy
task_target = Path(T, "task-target")
task_target.mkdir()


def synchronized_copy(*args, **kwargs):
    tag = threading.current_thread().name
    order.append(tag)
    if tag == "first-backup":
        first.set()
        assert release.wait(8)
    return copy_baseline(*args, **kwargs)


def transfer_log(message):
    if threading.current_thread().name == "next-backup" and "waiting for it" in message:
        queued.set()


def copy_under_lock():
    try:
        if threading.current_thread().name == "task":
            errors.extend(tunnel.push(BK, str(source), str(task_target), ["result"], link=False))
        else:
            errors.extend(tunnel.mirror(BK, source, target, full=True)["bad"])
    except Exception as e:
        errors.append(e)


threads = [threading.Thread(target=copy_under_lock, name=tag) for tag in ("first-backup", "next-backup", "task")]
foreign_part = target / ("result" + tunnel.PART_SUFFIX)
foreign_part.write_text("different copy's partial")
with patch.object(tunnel, "local", return_value=True), patch.object(tunnel, "local_copy", side_effect=synchronized_copy), \
        patch.object(tunnel, "log", side_effect=transfer_log), patch.object(tunnel, "LOCK", str(Path(T, "xfer-lock"))):
    threads[0].start()
    try:
        assert first.wait(8), errors
        threads[1].start()
        assert queued.wait(8), (order, errors)
        threads[2].start()
        threads[2].join(8)
        ok("a task finishes while one shared-filesystem backup is active and another waits",
           not threads[2].is_alive() and order == ["first-backup", "task"] and
           (task_target / "result").read_text() == "ok", (order, errors))
    finally:
        release.set()
        for thread in threads:
            if thread.ident:
                thread.join(8)
ok("the queued backup checks the completed copy and skips it",
   not any(thread.is_alive() for thread in threads) and order == ["first-backup", "task"] and not errors, (order, errors))
ok("matched local copies never remove a different copy's temporary file",
   foreign_part.read_text() == "different copy's partial" and (target / "result").read_text() == "ok" and
   list(target.glob("*" + tunnel.PART_SUFFIX)) == [foreign_part])
foreign_part.unlink()

from types import SimpleNamespace  # noqa: E402

class LocalStream:
    """Replace just the HTTP peer. Exercise the real producer, staging and disk checks."""
    def __init__(self, name, src, dst, sending, done, rule=tunnel.COPY, **kw):
        self.src, self.dst, self.sending, self.done, self.rule = src, dst, sending, done, rule
        self.used, self.pending = 0, {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def listed(self):
        pass

    def put(self, rel, row):
        self.used += row[0]
        self.pending[rel] = row

    def copy(self, files):
        return tunnel.local_copy(self.src, self.dst, {r: row[:3] for r, row in files.items()}, self.rule)

    def drain(self, wait=False):
        files = dict(self.pending)
        self.pending.clear()
        self.used = 0
        if files:
            outcomes = self.copy(files)
            for r, row in files.items():
                self.done(r, row, outcomes[r])

    def close(self, failed=False):
        while self.pending:
            self.drain(True)


def simulate_relay_space(caps, files, writer_fails=False):
    source_site = "site-res"
    pulled = []
    caps = iter(caps)
    cap = 0
    def usage(_):
        nonlocal cap
        cap = next(caps, cap)
        return SimpleNamespace(free=cap)
    def inventory(name, top, stop, rows=None):
        if name == source_site:
            yield from files.items()
        else:
            for row in rows:
                yield (*row, None)
    class SpaceStream(LocalStream):
        def drain(self, wait=False):
            if not self.sending and self.pending:
                pulled.append(tuple(self.pending))
                assert self.used <= cap
            super().drain(wait)

        def copy(self, files):
            if not self.sending:
                for r in files:
                    (Path(self.dst) / r).touch()
            return dict.fromkeys(files, tunnel.FAILED if self.sending and writer_fails else tunnel.WRITTEN)

    with patch.object(tunnel, "peer_files", side_effect=inventory), patch.object(tunnel, "Stream", SpaceStream), \
            patch.object(tunnel.shutil, "disk_usage", side_effect=usage):
        result = tunnel._mirror(BK, "/fixture/source", "/fixture/backup", {}, source_site, None)
    return result, pulled

mb = 10**6
dataset = {k: [200 * mb, 1, 2, 0o600] for k in ("a", "b", "c")}
for caps in ([300 * mb], [500 * mb, 250 * mb]):
    result, copied = simulate_relay_space(caps, dataset)
    ok("relay respects staging space even when free space drops",
       result["files"] == 3 and not result["bad"] and copied == [("a",), ("b",), ("c",)], copied)
try:
    simulate_relay_space([100 * mb], dataset)
except RuntimeError as e:
    ok("a single file larger than the staging disk is identified without a transfer", "a (200000000 bytes)" in str(e))
else:
    raise AssertionError("an oversize file was silently accepted")
result, copied = simulate_relay_space([300 * mb], dataset, writer_fails=True)
ok("a relay whose staging succeeds but whose final write fails counts nothing copied and reports every file bad",
   (result["files"], result["bytes"], sorted(result["bad"])) == (0, 0, ["a", "b", "c"]) and copied == [("a",), ("b",), ("c",)], result)
result, copied = simulate_relay_space([0], {"zero": [0, 1, 2, 0o600]})
ok("a zero-length file needs no staging bytes", result["files"] == 1 and copied == [("zero",)])

dest = Path(T, "archive")
left, right = (Path(T, n, "runs") for n in ("a", "b"))
for d in (left, right):
    d.mkdir(parents=True)
    (d / "one").write_text(d.parent.name)
(left / "other").symlink_to(right / "one")
account = Path(T, "account")
items = [f"site-res:{left}", f"site-res:{right}", f"hub:{left}", f"hub:{right}"]


def remote(name, fn, top, *args, force_remote=False, **kw):
    if fn == tunnel.backup_destinations:
        import hashlib
        lock = account / "backup-index" / (hashlib.sha256(name.encode()).hexdigest() + ".lock")
        assert site_ops.C.flock(str(lock), wait=False) is None, "destination preflight must hold the destination lock"
    if name == "site-res":
        assert force_remote, "non-store sources may not share the store's file system"
    return fn(top, *args)


def inventory_peer(name, top, stop, rows=None):
    if rows is None:
        assert name == "site-res"
        yield from tunnel.walk_files(top)
    else:
        assert name == BK
        yield from tunnel.compare_files(name, top, rows, stop, True)


def copy(items, full=False):
    with patch.object(tunnel, "remote", remote), patch.object(tunnel, "Stream", LocalStream), patch.object(tunnel, "peer_files", inventory_peer), \
            patch.dict(os.environ, TASKQ_STATE=str(account)), redirect_stderr(io.StringIO()):
        return site_ops.op_backup(dict(paths=items, to=BK, into=str(dest), full=full))


incoming = dest / "site-res" / left.relative_to("/")
stored = dest / "hub" / right.relative_to("/")
previous = dest / "runs"
previous.mkdir(parents=True)
(previous / "history").write_text("keep")
inode = previous.stat().st_ino
stored.parent.mkdir(parents=True)
previous.rename(stored)
report = copy(items)
ok("qualified sources map to per-machine absolute paths, even with repeated basenames",
   [r["path"] for r in report] == items and (incoming / "one").read_text() == "a"
   and (dest / "hub" / left.relative_to("/") / "one").read_text() == "a")
ok("adopt the moved directory in place", stored.stat().st_ino == inode and not previous.exists() and (stored / "one").read_text() == "b")
ok("links are rewritten among copies from the same machine only",
   (incoming / "other").resolve() == dest / "site-res" / right.relative_to("/") / "one"
   and os.readlink(dest / "hub" / left.relative_to("/") / "other") == os.path.relpath(stored / "one", dest / "hub" / left.relative_to("/")))
ok("indexes are independent", len(list(account.rglob("*.sqlite"))) == 4 and all(r["cached"] for r in copy(items)))
(incoming / "one").unlink()
ok("forced check repairs missing files", copy(items, full=True)[0]["files"] == 1 and (incoming / "one").read_text() == "a")

incoming.rename(incoming.with_name("previous"))
ok("a missing destination tree is rechecked even with a fresh cache", copy(items)[0]["files"] == 1)
(right / "one").unlink()
copy(items[3:])
copy(items[3:], full=True)
ok("incremental and full rechecks preserve files removed before and after migration",
   (stored / "history").read_text() == "keep" and (stored / "one").read_text() == "b")
with patch.dict(M.MACHINES["hub"], backup_host="site-res"), patch.dict(M.MACHINES["site-res"], ssh=None):
    with patch.object(tunnel, "mirror", wraps=tunnel.mirror) as mirror:
        copy([items[0]])
        ok("a mounted store source is read locally", mirror.call_args.kwargs["source"] is None)
with patch.dict(M.MACHINES["hub"], backup_host="site-res"):
    try:
        M.backup_host()
    except ValueError:
        ok("a remote machine cannot own the local store mount", True)
    else:
        raise AssertionError("remote backup_host")
old = dest / "site-slurm2"
old.write_text("keep")
escape = dest / "site-res" / account.relative_to("/")
escape.symlink_to(stored)
for invalid in (f"site-slurm2:{left}", f"site-res:{link}", f"site-res:{T}/missing", f"site-res:{account}", str(right)):
    with patch.object(tunnel, "mirror") as mirror:
        try:
            copy([items[3], invalid])
        except site_ops.Bad:
            pass
        else:
            raise AssertionError(invalid)
        ok(f"check all source and destination roots before copying: {invalid}", not mirror.called and old.read_text() == "keep")
with patch.object(RM, "store_op") as call, patch.dict(M.MACHINES[BK], backup_paths=str(right)), redirect_stderr(io.StringIO()):
    ok("manual runs reject bare paths before contacting the store", B.main(["run", BK]) == 2 and not call.called)

fixture.finish()

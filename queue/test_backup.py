#!/usr/bin/env python3
"""Tests for backup.py (scheduled backups of backup_paths to backup machines), contacting no machine:
  1. plan: which backups are due from the hub's job records (none yet, running, done recently / long ago, failed or stopped
     → a problem, lost ones left out), paused or unreachable machines and machines without backup_paths skipped, no job
     list → nothing;
  2. run_due: dry run, jobs started through refill.add (step, key, command), one already running, a start that fails;
  3. taskq internal backup (backup.py run): --help, usage and a machine that is not a backup target exit 2.
The copy itself (tunnel.mirror, site_ops.py backup) is tested in sync/test_tunnel.py.
    python3 queue/test_backup.py"""
import io
import os
import sys
from unittest.mock import patch
from contextlib import redirect_stderr, redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir(prefix="tqbackup")
os.environ.update(TASKQ_MACHINE="hub", TASKQ_DB=os.path.join(T, "taskq.db"), TASKQ_LAST=os.path.join(T, "last"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402
import cfg  # noqa: E402
import backup as B  # noqa: E402
import jobs  # noqa: E402
import refill  # noqa: E402
M = cfg.mtab()

ok = fixture.ok
NOW = 1_000_000_000.0
DAY = P.BACKUP_EVERY
BK = "site-slurm"
M.MACHINES[BK]["backup_paths"] = ("/srv/demo/data", "/srv/demo/extra")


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
due, stuck = plan([job("stopped", NOW - DAY - 1)])
ok("stopped a day ago → due again, still a problem", due == [BK] and "stopped by hand" in str(stuck.get(aid)), (due, stuck))
ok("a later success clears the problem", plan([job("failed", NOW - 2 * DAY, rc=1), job("done", NOW - 60, rc=0, jid="8")]) == ([], {}))
ok("unreachable this pass → not due", plan(ok_=False) == ([], {}))
real_paused = M.paused
M.paused = lambda n, t=None: "by hand" if n == BK else None
ok("paused → not due", plan() == ([], {}))
M.paused = real_paused
paths = M.MACHINES[BK].pop("backup_paths")
ok("no backup_paths → not a target", B.targets(M) == [] and plan() == ([], {}))
M.MACHINES[BK]["backup_paths"] = paths

real_plan, real_add = B.plan, refill.add
B.plan = lambda s, now=None: ([BK], {})
started = []


def fake_add(step, key, cmd, to, label, **meta):
    started.append((step, key, cmd, to, label))
    return "42"


refill.add = fake_add
msgs, stuck = B.run_due(snap(), dry=True)
ok("dry run: one line, nothing started", msgs == [f"would start the {B.what(M, BK)}"] and not started and not stuck, (msgs, started))
msgs, stuck = B.run_due(snap())
ok("start: one hub job backup:<machine>", len(started) == 1 and started[0][:2] == (P.BACKUP, BK) and started[0][3] == BK, started)
ok("start: the job runs backup.py run <machine>", started[0][2].endswith(f"backup.py run {BK}") and "python3 " in started[0][2], started)
ok("start: one line with the job id", msgs == [f"started the {B.what(M, BK)} (hub job 42)"] and not stuck, (msgs, stuck))


def busy(*a, **k):
    raise jobs.Busy("running")


refill.add = busy
ok("already running → nothing, no problem", B.run_due(snap()) == ([], {}))


def broken(*a, **k):
    raise OSError("disk full")


refill.add = broken
msgs, stuck = B.run_due(snap())
sid = P.alert_id("backup", "start", BK)
ok("a start that fails → a problem", msgs == [] and list(stuck) == [sid] and "disk full" in str(stuck[sid]), (msgs, stuck))
B.plan, refill.add = real_plan, real_add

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

M.MACHINES[BK]["backup_paths"] = "/srv/demo/data"
with patch.object(RM, "store_op", return_value=[]) as call, redirect_stdout(io.StringIO()):
    rc = B.main(["run", BK])
ok("one backup path stays one path in the store operation", rc == 0 and call.call_args.args[1]["paths"] == ["/srv/demo/data"])
ok("a bare string is checked like its list form", list(schema.backup_errors("relative")) == list(schema.backup_errors(["relative"])) != [])
link = os.path.join(T, "root-link")
os.symlink("/", link)
for invalid in ("/", "//", "relative", link, "/other/" + os.path.basename(T), 42):
    with patch.object(site_ops, "mods") as mods:
        try:
            site_ops.op_backup(dict(paths=[T, invalid], to=BK, into="/archive"))
        except site_ops.Bad:
            pass
        else:
            raise AssertionError(invalid)
        ok(f"invalid backup path {invalid}: refuse the whole batch before transfer", not mods.called)

fixture.finish()

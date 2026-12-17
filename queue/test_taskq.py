#!/usr/bin/env python3
"""Tests for taskq.py: fake queues and fake training results in temp dirs; connects to no machine.  python3 queue/test_taskq.py"""
import argparse
import io
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
from testdata import fixture  # noqa: E402
T = fixture.tmpdir()
TQ, DATA = os.path.join(T, "taskq"), os.path.join(T, "data")
RES = os.path.join(DATA, "results")
ENV = dict(os.environ, TASKQ_DIR=TQ, TASKQ_DATA=DATA, TASKQ_MACHINE="slurm-login")  # in tests this machine holds the queue
ENV.pop("DEMO_RESULTS", None)
sys.path.insert(0, HERE)
fixture.use()
ENV.update({k: os.environ[k] for k in ("TASKQ_PROJECT", "TASKQ_REPO", "TASKQ_CONFIG", "TASKQ_PLUGINS")})
os.environ.update(TASKQ_DIR=TQ, TASKQ_LOCK_WAIT="0.05")  # lock retry interval in this process (try_lock cases that must not get it)
import taskq  # noqa: E402
from common import write_json  # noqa: E402
import spec as S  # noqa: E402
import experiments as E  # noqa: E402

check = fixture.ok


def runner(base, out="joined"):
    """Exercise normal commands in process. Keep real CLI startup for installation and environment boundaries."""
    def run(*args, stdin=None, env=None):
        e = dict(base, **(env or {}))
        if "TASKQ_DIR" in e:
            with patch.dict(os.environ, e, clear=True), patch.object(taskq, "TQ", e["TASKQ_DIR"]), patch.object(sys, "stdin", io.StringIO(stdin or "")):
                rc, stdout, stderr = taskq.run(args)
        else:
            r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), *args], env=e, capture_output=True, text=True, input=stdin)
            rc, stdout, stderr = r.returncode, r.stdout, r.stderr
        if out == "split":
            return rc, stdout.strip(), stderr.strip()
        return rc, stdout.strip() if out == "stdout" else (stdout + stderr).strip()
    return run


def status(env, rows=False):
    result = S.json_in(runner(env, "stdout")("status", "--json")[1])
    return {t["key"]: t if rows else (t["state"], t["note"]) for t in result["tasks"]}


tq = runner(ENV)


class LeaseFixture:
    """A task's legacy lease as seen by a worker; lets a scenario inject wall-clock age."""
    def __init__(self, directory, key):
        self.info = os.path.join(directory, "claims", taskq.safe(key), "info")

    def read(self):
        with open(self.info) as f:
            return json.load(f)

    def age(self, seconds, **fields):
        row = self.read()
        row.update(beat=time.time() - seconds, **fields)
        write_json(self.info, row)
        return row

    def exists(self):
        return os.path.isfile(self.info)


def part(ds, tr, f):
    d = os.path.join(RES, ds, f"{tr}__PlanM__full", f"frag_{f}")
    os.makedirs(d, exist_ok=True)
    return d


ALL = "base,alt2,alt"


def records(directory):
    return taskq.qstore.FileStore(directory).read_tasks()[0]


def write_jsonl(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        for order, nice, key, *env in rows:
            ds, tr, fo = key.split("/")
            p = dict(ds=ds, variant=tr, frag=fo, **(dict(env=env[0]) if env else {}))
            f.write(json.dumps(dict(order=order, nice=nice, key=key, exp=None, recipe="toy", params=p)) + "\n")


tasks = [(10, 0, "D121_x/V_save/0"), (11, 0, "D121_x/V_save/1"),
         (12, 0, "D121_x/V_save/2"), (5, 50, "D103_y/V_save/0"),
         (1, 2000, "D101_z/V_s/0", "alt")]
write_jsonl(os.path.join(TQ, "tasks.jsonl"), tasks)
for t in tasks:
    part(*t[2].split("/"))

# part 0 is done
d0 = part("D121_x", "V_save", "0")
open(os.path.join(d0, "final.ckpt"), "w").close()
os.makedirs(os.path.join(d0, "check"))
open(os.path.join(d0, "check", "summary.json"), "w").write("{}")
# part 1's training log was just updated (someone else is training, e.g. extra training)
open(os.path.join(part("D121_x", "V_save", "1"), "train_log_x.txt"), "w").write("x")


def claim(worker, expected, reason, *args):
    """Check both the exit reason and the exact claimed key, retaining the token for later calls."""
    rc, out = tq("next", "--worker", worker, "--envs", ALL, *args)
    if isinstance(expected, int):
        check(reason, rc == expected and not out, (rc, out))
    else:
        check(reason, not rc and out.startswith(expected + "\n"), (rc, out))
    return out


K103, key2 = "D103_y/V_save/0", "D121_x/V_save/2"
claim("100", key2, "claim by nice first, skip done and freshly logged")
claim("101", K103, "an already claimed task is skipped")
check("claim V_s with env alt", "env=alt" in claim("103", "D101_z/V_s/0", "claim V_s in order"))
claim("102", 10, "nothing to claim")

# claim expired (heartbeat 30 minutes ago, log not updated either) -> can be claimed again
late, log_busy = LeaseFixture(TQ, K103), LeaseFixture(TQ, key2)
late.age(1800)
out = claim("104", K103, "expired heartbeat and no log update: claimed again")
check("the new claim records the new worker", late.read()["worker"] == "104")
lines = out.splitlines()
check("next's third line is the token, same as in the claim record", len(lines) == 3 and lines[2] == late.read()["token"])
late.age(600)
for op, explanation, unchanged in [
    ("beat", "beat does not change the record", lambda _: time.time() - late.read()["beat"] > 500),
    ("release", "cannot release", lambda _: late.exists()),
    ("missing", "cannot record missing inputs", lambda rc: rc == 1 and late.exists() and taskq.input_info(K103) is None),
]:
    rc, _ = tq(op, "--worker", "104", "--token", "0ld0ld", K103)
    check("old round's token: " + explanation, unchanged(rc))
tq("beat", "--worker", "104", "--token", lines[2], K103)
check("this round's token: beat updates", time.time() - late.read()["beat"] < 10)
log_busy.age(1800)
open(os.path.join(part("D121_x", "V_save", "2"), "train_log_y.txt"), "w").write("y")
claim("105", 10, "expired heartbeat but a fresh log: not claimed")
for worker, description, good in [
    ("100", "beat updates", lambda rc: rc == 0 and time.time() - log_busy.read()["beat"] < 10),
    ("999", "another worker's beat does not change the record", lambda _: log_busy.read()["worker"] == "100"),
]:
    check(description, good(tq("beat", "--worker", worker, key2)[0]))
tq("release", "--worker", "999", key2)
check("another worker cannot release", log_busy.exists())
tq("release", "--worker", "100", key2, "--failed", "exit code 1")
check("release --failed deletes the claim and writes the failure record", not log_busy.exists() and taskq.failed(key2)
      and json.load(open(os.path.join(TQ, "failtail", taskq.safe(key2))))["why"] == "exit code 1")
tq("release", "--worker", "104", "D103_y/V_save/0", "--failed", "exit code 1")
for f in os.listdir(part("D121_x", "V_save", "2")):
    os.utime(os.path.join(part("D121_x", "V_save", "2"), f), (time.time() - 3600,) * 2)
claim("110", 10, "failed tasks are not claimed and failures do not stop the queue")
rc, out = tq("forget", key2)
check("forget: removes the failure record", rc == 0 and "removed the failure record" in out and not taskq.failed(key2))
claim("106", key2, "without its failure record it is claimed again")
tq("release", "--worker", "106", key2)
claim("106", 10, "a task this job failed on (--exclude) is not claimed again", "--exclude", key2)

# the log did not move after the release: claim again at once; the log moved after the release: someone outside the queue is training
open(os.path.join(part("D121_x", "V_save", "2"), "train_log_y.txt"), "w").write("y")
claim("120", key2, "freshly claimed (fresh log) is claimed as usual")
tq("release", "--worker", "120", key2)
claim("121", key2, "just released with a log update in the last 15 minutes: also claimable at once")
tq("release", "--worker", "121", key2)
rel = os.path.join(TQ, "released", taskq.safe(key2))
check("release records the time (released/<key>)", taskq.released_at(key2) is not None)
open(rel, "w").write(f"{time.time() - 10} 121\n")  # release recorded 10 seconds ago; the log updated after that
open(os.path.join(part("D121_x", "V_save", "2"), "train_log_y.txt"), "w").write("y2")
claim("122", 10, "log moved after the release (someone outside the queue is training): not claimed")

# an earlier part just stopped (fresh log, unclaimed) and there is a claimable one behind it: wait for it within the patience window
open(os.path.join(part("D121_x", "V_save", "1"), "train_log_x.txt"), "w").write("x")  # part 1 just stopped
tq("forget", "D103_y/V_save/0")  # leave one claimable behind it
for worker, slots, patience, expected in (("130", 1, 600, 11), ("130", 3, 600, K103), ("131", 1, -1, K103)):
    claim(worker, expected, f"patience {patience}s with {slots} free slot(s) and one busy task ahead",
          "--free-slots", str(slots), "--patience-until", str(time.time() + patience))
    if expected == K103:
        tq("release", "--worker", worker, K103)
os.remove(os.path.join(part("D121_x", "V_save", "1"), "train_log_x.txt"))

for f in os.listdir(part("D121_x", "V_save", "2")):
    os.utime(os.path.join(part("D121_x", "V_save", "2"), f), (time.time() - 3600,) * 2)
claim("107", "D121_x/V_save/1", "claim part 1 in order")
claim("108", key2, "next is part 2 (log updated 1 hour ago, unclaimed)")
# concurrent claims: start 6 at once, only 1 gets it
procs = [subprocess.Popen([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", f"2{i}", "--envs", ALL],
                          env=ENV, stdout=subprocess.PIPE, text=True) for i in range(6)]
outs = [p.communicate()[0].strip() for p in procs]
check("claiming at the same time, only one gets it", sum(1 for o in outs if o) == 1)

# ---------------- take, add, set-nice, kind any ----------------
TQ2 = os.path.join(T, "taskq2")
ENV2 = dict(ENV, TASKQ_DIR=TQ2)


tq2 = runner(ENV2)


os.makedirs(TQ2)
write_jsonl(os.path.join(TQ2, "tasks.jsonl"), [(486191, 0, "D116_gamma/V_save/4"),
                                               (486300, 2000, "D101_alpha/V_s/0", "alt")])
os.environ["TASKQ_DIR"] = TQ2
rc, out = tq2("add", "--nice", "50", "--exp", "arch_m", "--only", "frag=0")
rc2, out2 = tq2("add", "--nice", "50", "--exp", "arch_m", "--only", "frag=0")
ts = records(TQ2)
um = ts[1]
check("add --exp: follows the experiment table (arch_m: env alt2, experiment arch_m), ordered by nice, existing ones skipped",
      rc == 0 and [t["key"].split("/")[1] for t in ts] == ["V_save", "V_m", "V_s"]
      and um["exp"] == "arch_m" and um["params"]["env"] == "alt2" and um["order"] == 486301 and "exists, skipped" in out2)
rc, out = tq2("add", "--nice", "0", "--exp", "nosuch")
check("add: an experiment not in the table is an error", rc != 0)
rc, out = tq2("add", "--nice", "0", "D101_alpha/V_m/0")
check("add: no --exp / --recipe is an error", rc != 0)
rc, out = tq2("set-nice", "--nice", "100", "D101_alpha/V_s/0")
ts = records(TQ2)
check("set-nice: reorders after the nice change", rc == 0 and "V_s" in ts[2]["key"] and ts[2]["nice"] == 100)
rc, out = tq2("set-nice", "--nice", "1", "D101_alpha/V_save/9")
check(f"set-nice: absent key exits {taskq.GONE}", rc == taskq.GONE)

UM = "D101_alpha/V_m/0"
SWK = "D101_alpha/V_s/0"
rc, out = tq2("take", "--worker", "res-host", UM)
assigned_lease = LeaseFixture(TQ2, UM)
check("take: assign one given task, record worker and assigned", rc == 0 and out.startswith(UM)
      and assigned_lease.read()["worker"] == assigned_lease.read()["assigned"] == "res-host")
for age, heading in [(None, "assigned to res-host: Slurm jobs do not claim it"),
                     (3 * 86400, "assigned tasks do not expire: heartbeat 3 days ago still counts as claimed")]:
    if age:
        assigned_lease.age(age)
    check(heading, tq2("next", "--worker", "500", "--envs", ALL, "--exclude", SWK, "D116_gamma/V_save/4")[0] == 10)
since = assigned_lease.read()["since"]
rc, _ = tq2("take", "--worker", "res-host", UM)
ci2 = assigned_lease.read()
check("take on one already assigned to it: continues, claim time unchanged", rc == 0 and ci2["since"] == since and time.time() - ci2["beat"] < 10)
rc, out = tq2("take", "--worker", "other", UM)
check("take on one assigned to someone else: cannot assign (exit code 10)", rc == 10)
rc, _ = tq2("take", "--worker", "other", "--from", "res-host", UM)
check("take has no --from (an assigned task cannot be reassigned in the queue): argument error", rc == 2)
rc, out = tq2("set", UM, "env=alt")
check("set cannot replace an assigned command", rc == taskq.REFUSED and "wait for release" in out
      and next(t["params"] for t in records(TQ2) if t["key"] == UM) == um["params"])
with patch.object(taskq, "TQ", TQ2):
    check("unwanted: assigned to this executor and not stopped -> None; asked for another executor -> says who holds it",
          taskq.unwanted(UM, "res-host") is None and taskq.unwanted(UM, "other") == "claimed by res-host")
    tq2("stop", "--why", "test", UM)
    check("unwanted: stopped in the queue -> says so, even while the claim is kept", (taskq.unwanted(UM, "res-host") or "").startswith("stopped ("))
    tq2("resume", UM)
    check("unwanted: stop undone -> None again; a task nobody claims -> no longer claimed",
          taskq.unwanted(UM, "res-host") is None and taskq.unwanted(SWK, "res-host") == "no longer claimed")
tq2("release", "--worker", "res-host", UM)
check("set works after release", tq2("set", UM, "env=")[0] == 0)
rc, out = tq2("next", "--worker", "501", "--envs", ALL, "--exclude", "D101_alpha/V_s/0", "D116_gamma/V_save/4")
check("after release a Slurm job can claim it again", rc == 0 and out.startswith(UM))
rc, out = tq2("take", "--worker", "res-host", "D116_gamma/V_save/9")
check("take on a key not in the queue: exit code 10", rc == 10)
d = part("D116_gamma", "V_save", "4")
open(os.path.join(d, "final.ckpt"), "w").close()
os.makedirs(os.path.join(d, "check"), exist_ok=True)
open(os.path.join(d, "check", "summary.json"), "w").write("{}")
rc, out = tq2("take", "--worker", "res-host", "D116_gamma/V_save/4")
check("take on a done task: cannot claim", rc == 10 and "done" in out)
rc, out = tq2("next", "--worker", "502", "--envs", ALL)
check("kind any: claims any kind (gets V_s)", rc == 0 and out.startswith("D101_alpha/V_s/0"))
s2 = taskq.S.json_in(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV2, capture_output=True, text=True).stdout)
row = next(t for t in s2["tasks"] if t["key"] == UM)
rc, _ = tq2("release", "--worker", "res-host", SWK, "--skip", "training job 5 Failed (1)")
s3 = taskq.S.json_in(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV2, capture_output=True, text=True).stdout)
row3 = next(t for t in s3["tasks"] if t["key"] == SWK)
check("release --skip: recorded in skips/, not a failure; status --json has skipped_by and the 24-hour count",
      rc == 0 and row3["skipped_by"] == ["res-host"] and row3["failures"] == 0
      and s3["recent_skips"] == {"res-host": 1} and not os.path.exists(os.path.join(TQ2, "failtail", taskq.safe(SWK))))
check("status --json has worker, host, beat", row["worker"] == "501" and "host" in row and row["beat"])

# the way workers call it (the arguments consume.py passes) does not change: a running worker calls the repo's taskq.py every time
rc, out = tq2("next", "--worker", "503", "--envs", ALL, "--free-slots", "2", "--patience-until", str(time.time() + 1200))
check("worker: next with --free-slots / --patience-until, exit code 10 when nothing can be claimed", rc == 10)
rc, _ = tq2("beat", "--worker", "502", "D101_alpha/V_s/0")
check("worker: beat exits 0", rc == 0)
rc, _ = tq2("release", "--worker", "502", "D101_alpha/V_s/0")
check("worker: release exits 0 and deletes the record", rc == 0 and not os.path.exists(os.path.join(TQ2, "claims", taskq.safe("D101_alpha/V_s/0"))))
rc, _ = tq2("release", "--worker", "501", UM, "--failed", "exit code 1")
check("worker: release --failed records a failure", rc == 0 and os.path.exists(os.path.join(TQ2, "failtail", taskq.safe(UM))))
rc, out = tq2("next", "--worker", "504", "--envs", ALL, "--exclude", UM)
check("a task skipped by res-host (skips/) is still claimed by Slurm jobs", rc == 0 and out.startswith(SWK))
tq2("release", "--worker", "other-host", SWK, "--skip", "does not fit")


def skipped_by(k):
    s = taskq.S.json_in(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV2,
                                       capture_output=True, text=True).stdout)
    return next(t for t in s["tasks"] if t["key"] == k)["skipped_by"]


sk0 = skipped_by(SWK)
rc1, out1 = tq2("retry", SWK)
check("retry: removes every skip record of the key and deletes the record file",
      sorted(sk0) == ["other-host", "res-host"] and rc1 == 0 and "2 skip(s)" in out1 and skipped_by(SWK) == []
      and not os.path.exists(os.path.join(TQ2, "skips", taskq.safe(SWK))))
TQ1, taskq.TQ = taskq.TQ, TQ2
tq2("release", "--worker", "site-a", SWK, "--skip", "A: does not fit")
tq2("release", "--worker", "site-b", SWK, "--skip", "does not fit")
row = status(ENV2, rows=True)[SWK]
check("status --json: skipped_by (skips stay until taskq retry); retry_at empty for a task that did not fail on an executor",
      row["skipped_by"] == ["site-a", "site-b"] and row["retry_at"] == {} and taskq.skipped(SWK) == {"site-a", "site-b"})
had = os.path.exists(os.path.join(TQ2, "failtail", taskq.safe(UM)))
rc, out = tq2("forget", UM)
check("forget: clears the failure record of a task in this queue so it is claimed again",
      had and rc == 0 and "the failure record" in out and not os.path.exists(os.path.join(TQ2, "failtail", taskq.safe(UM))))
rc, out = tq2("retry")
check("retry with nothing to select: exit code gone", rc == taskq.GONE)
tq2("retry", SWK)
taskq.TQ = TQ1
rc, out = tq2("beat", "--worker", "504", "--strict", SWK)
check("beat --strict: the claim is its own, exit code 0", rc == 0 and out == "")
rc, out = tq2("beat", "--worker", "999", "--strict", SWK, "gone/x/0")
check("beat --strict: claims are someone else's or gone -> exit code 13, prints those keys", rc == 13 and out.split("\n") == [SWK, "gone/x/0"])
os.makedirs(os.path.join(TQ2, "claims", taskq.safe("gone/x/0")))
rc, out = tq2("beat", "--worker", "999", "--strict", "gone/x/0")
check("beat --strict: claim dir exists but the record is unreadable, so renewal is unconfirmed (not lost)", rc == taskq.REFUSED)
os.rmdir(os.path.join(TQ2, "claims", taskq.safe("gone/x/0")))
os.makedirs(os.path.join(TQ2, "lock"))
open(os.path.join(TQ2, "lock", "owner"), "w").write(f"{socket.gethostname()}\t{os.getpid()}\tx\n")
t0 = time.time()
rc, _ = tq2("release", "--worker", "504", "--lock-wait", "1", SWK)
check("release --lock-wait 1: the lock is held, gives up after about 1 second (non-zero exit code) and does not release",
      rc != 0 and time.time() - t0 < 5 and os.path.exists(os.path.join(TQ2, "claims", taskq.safe(SWK), "info")))
shutil.rmtree(os.path.join(TQ2, "lock"))
legacy = LeaseFixture(TQ2, SWK)
ci3 = legacy.read()
ci3.pop("ttl", None)
write_json(legacy.info, ci3)
for age, expected, detail in [(600, 10, "10 minutes ago still counts as training"),
                              (1300, 0, "over 20 minutes ago expires and someone else can claim it")]:
    legacy.age(age)
    rc, out = tq2("next", "--worker", "505", "--envs", ALL, "--exclude", UM)
    check(f"worker: a claim record without ttl, heartbeat {detail}", rc == expected and (rc == 10 or out.startswith(SWK)))
NOQ = os.path.join(T, "no_tasks")
os.makedirs(NOQ)
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", "506", "--envs", ALL],
                   env=dict(ENV, TASKQ_DIR=NOQ), capture_output=True, text=True)
check("no task table: next exits 2 (an error, not 10 'no tasks', so jobs do not end early because of it)", r.returncode == 2)

EMPTY = os.path.join(T, "hub_tq")  # on the hub: an empty queue dir without a task table
os.makedirs(EMPTY)
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "add", "--nice", "100", "--recipe", "toy",
                    "ds=D113_delta", "variant=V_save", "frag=0"],
                   env=dict(os.environ, TASKQ_DIR=EMPTY, TASKQ_MACHINE="hub"), capture_output=True, text=True)
check("add on the hub (the machine with the hub queue): creates the hub queue locally (no forwarding)", r.returncode == 0 and "added:" in r.stdout
      and "D113_delta" in open(os.path.join(EMPTY, "tasks.jsonl")).read())
NOWHERE = os.path.join(T, "no_queue_here")
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "add", "--nice", "100", "--recipe", "toy",
                    "ds=D113_delta", "variant=V_save", "frag=0"],
                   env=dict(os.environ, TASKQ_DIR=NOWHERE, TASKQ_MACHINE="res-host"), capture_output=True, text=True)
check("not on the hub and no local queue: add exits 2, says (on stderr) that it runs on the hub, creates no dir", r.returncode == 2 and "taskq add: runs on the hub (hub)" in r.stderr
      and "hub's container" in r.stderr and r.stdout == "" and not os.path.exists(NOWHERE), (r.returncode, r.stdout, r.stderr))
J = '{"tasks": [], "enabled": true}'
check("other output around the @@JSON line: only that line is read", taskq.S.json_in(f"warning: x {{1}}\n@@JSON {J}\n{{other}}\n") == json.loads(J))
check("no @@JSON line: not read (does not look for the first {)", taskq.S.json_in(f"x\n{J}\n") is None)


# ---------------- task specs (next, set, show, add --exp / --recipe) ----------------
TQ3 = os.path.join(T, "taskq3")
ENV3 = dict(ENV, TASKQ_DIR=TQ3)


tq3 = runner(ENV3, "split")


os.makedirs(TQ3)
open(os.path.join(TQ3, "tasks.jsonl"), "w").close()
rc, out, _ = tq3("add", "--nice", "0", "--exp", "t15b", "--only", "frag=1,2")
ts = records(TQ3)
check("add --exp --only: expands from the experiment table, records the experiment id", rc == 0 and [t["key"] for t in ts] ==
      ["D111_beta/V_save_n470/1", "D111_beta/V_save_n470/2"] and ts[0]["exp"] == "t15b")
rc, out, _ = tq3("add", "--nice", "5", "--recipe", "command", "key=toy/a", "cmd=python3 -c 1", "env=stats", "out=toy/a", 'done=["DONE"]')
check("add --recipe: a task outside the experiment table", rc == 0 and "toy/a" in out and "env stats" in out)
rc, out, err = tq3("add", "--nice", "5", "--recipe", "toy", "ds=D101_alpha", "frag=0", "variantt=x")
check("add --recipe: a wrong param name is an error and adds nothing", rc == 2 and "variantt" in err and len(records(TQ3)) == 3)
rc, out, err = tq3("add", "--nice", "5", "--recipe", "command", "key=toy__a", "cmd=python3 -c 1", "env=stats", "out=toy/a2", 'done=["DONE"]')
check("add: the file name clashes with an existing task (toy/a and toy__a) -> error, not added", rc == 2 and "file name" in err
      and len(records(TQ3)) == 3)
rc, out, _ = tq3("add", "--nice", "5", "--recipe", "command", "key=toy/a", "cmd=python3 -c 1", "env=stats", "out=toy/a", 'done=["DONE"]')
rc2, _, out2 = tq3("add", "--nice", "5", "--recipe", "command", "key=toy/a", "cmd=python3 -c 2", "env=stats", "out=toy/a", 'done=["DONE"]')
check("add --recipe with the same name: same spec -> skipped; different spec -> reported, exit code 2, original unchanged",
      rc == 0 and "exists, skipped" in out and rc2 == 2 and "different spec" in out2
      and next(x for x in records(TQ3) if x["key"] == "toy/a")["params"]["cmd"] == "python3 -c 1")
assert tq3("stop", "toy/a")[0] == 0
for command in ("resume", "retry", "forget", "input-ok"):
    rc, _, err = tq3(command, "toy__a")
    check(f"{command}: a different key with the same encoded name cannot clear markers",
          rc == taskq.REFUSED and "file name" in err and os.path.isfile(os.path.join(TQ3, "stopped", "toy__a")))
assert tq3("resume", "toy/a")[0] == 0
check("same_file: two keys in one batch mapping to the same file name are caught", taskq.same_file(["x/y", "x__y"], set()) and not taskq.same_file(["x/y"], {"x/y"}))
rc, out, _ = tq3("next", "--worker", "700", "--envs", "base,alt")
lines = out.splitlines()
check("next: prints the key and run_task.sh arguments", rc == 0 and lines[0] == "D111_beta/V_save_n470/1"
      and lines[1] == "toy ds=D111_beta variant=V_save_n470 frag=1")
rc, out, _ = tq3("next", "--worker", "701", "--envs", "base,alt")
rc2, out2, _ = tq3("next", "--worker", "702", "--envs", "base")
check("next: an env this machine does not have (stats) is not claimed", rc == 0 and rc2 == 10)
rc, out, _ = tq3("next", "--worker", "703", "--envs", "stats")
check("next: a machine with this env can claim it; JSON values are passed as is", rc == 0 and out.splitlines()[1] == "command key=toy/a 'cmd=python3 -c 1' env=stats out=toy/a 'done=[\"DONE\"]'")
tq3("release", "--worker", "700", "D111_beta/V_save_n470/1")
rc, out, _ = tq3("set", "D111_beta/V_save_n470/1", "env=alt2")
ts = {t["key"]: t for t in records(TQ3)}
check("set: changes one task's params", rc == 0 and ts["D111_beta/V_save_n470/1"]["params"]["env"] == "alt2")
saved_queue, taskq.TQ = taskq.TQ, TQ3
check("spec lookup: the queue (with taskq set changes) before the experiment table",
      taskq.S.lookup("D111_beta/V_save_n470/1")["env"] == "alt2" != E.tasks()["D111_beta/V_save_n470/1"]["spec"]["env"])
taskq.TQ = saved_queue
rc, out, _ = tq3("next", "--worker", "705", "--envs", "alt2")
check("next: after the env change it is claimed with the new env", rc == 0 and out.startswith("D111_beta/V_save_n470/1"))
tq3("release", "--worker", "705", "D111_beta/V_save_n470/1")
rc, out, _ = tq3("set", "D111_beta/V_save_n470/1", "env=")
rc, out, _ = tq3("next", "--worker", "706", "--envs", "base")
check("set k= (empty value) deletes the param and returns to the default env", rc == 0 and out.startswith("D111_beta/V_save_n470/1\n"))
rc, out, _ = tq3("set", "D111_beta/V_save_n470/1", "frag=3")
check("set: a change that would rename the task is refused", rc == 2)
rc, out, _ = tq3("show", "--json", "toy/a")
sj = taskq.S.json_in(out)
check("show --json: full spec on the line starting with @@JSON", rc == 0 and out.startswith("@@JSON ") and sj["out"] == "toy/a" and sj["env"] == "stats")
rc, out, _ = tq3("show", "D111_beta/V_save_n470/2")
check("show: spec, state, run_task.sh form", rc == 0 and "claimed" in out and "run_task.sh toy" in out and "train.sh" in out)
d = os.path.join(DATA, "toy", "a")
os.makedirs(d)
open(os.path.join(d, "DONE"), "w").close()
s3 = taskq.S.json_in(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV3, capture_output=True, text=True).stdout)
st3 = {t["key"]: t for t in s3["tasks"]}
check("status --json: includes the spec; a command task is done by its done files", st3["toy/a"]["state"] == "done" and st3["toy/a"]["spec"]["recipe"] == "command"
      and st3["D111_beta/V_save_n470/2"]["spec"]["out"].startswith("results/D111_beta/"))
with open(os.path.join(TQ3, "tasks.jsonl"), "a") as f:
    f.write(json.dumps(dict(order=99, nice=1, key="bad/x", exp=None, recipe="toy", params=dict(frag="0"))) + "\n")
rc, out, _ = tq3("status")
check("a task that cannot be resolved shows bad and does not affect others", rc == 0 and "bad" in out)

# place restricts which machines may claim it (inference only on Slurm)
tq3("add", "--nice", "-100", "--recipe", "command", "key=toy/m", "cmd=true", "env=base", "out=toy/m", 'done=["DONE"]', 'place=["slurm-login"]')
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", "710", "--envs", "base"],
                   env=dict(ENV3, TASKQ_MACHINE="res-host"), capture_output=True, text=True)
check("next: not claimed when place does not list this machine", r.returncode == 10)
r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", "711", "--envs", "base"],
                   env=dict(ENV3, TASKQ_MACHINE="slurm-login"), capture_output=True, text=True)
check("next: claimed by nice order when place lists this machine", r.returncode == 0 and r.stdout.startswith("toy/m"))
# device=cpu tasks go only to CPU workers (--device cpu); without --device (GPU workers, older running workers) they are not claimed
tq3("add", "--nice", "-200", "--recipe", "command", "key=toy/c", "cmd=true", "env=base", "out=toy/c", 'done=["DONE"]', "device=cpu")
rc, out, _ = tq3("next", "--worker", "712", "--envs", "base")
check("next: without --device (GPU worker), device=cpu tasks are not claimed even when first", rc != 0 or not out.startswith("toy/c"))
if rc == 0:
    tq3("release", "--worker", "712", out.splitlines()[0])
rc, out, _ = tq3("next", "--worker", "713", "--envs", "base", "--device", "cpu")
check("next --device cpu: claims only device=cpu", rc == 0 and out.startswith("toy/c\n") and "device=cpu" in out)
rc, out, _ = tq3("next", "--worker", "714", "--envs", "base", "--device", "cpu")
check("next --device cpu: no other CPU-only task -> 10", rc == 10)
rc, out, _ = tq3("add", "--nice", "-200", "--recipe", "command", "key=toy/e", "cmd=true", 'env=["base","stats"]', "out=toy/e",
                 'done=["DONE"]', "device=cpu")
check("add: env can be a list of several envs", rc == 0 and "env base,stats" in out)
rc, out, _ = tq3("next", "--worker", "715", "--envs", "base", "--device", "cpu")
check("next: an env in the list that is not ready -> not claimed", rc == 10)
rc, out, _ = tq3("next", "--worker", "715", "--envs", "base,stats", "--device", "cpu")
check("next: all envs in the list are ready -> claimed", rc == 0 and out.startswith("toy/e\n"))
rc, out, _ = tq3("status")
check("status: an env list shows as a,b", rc == 0 and "base,stats" in out)
rc, out, _ = tq3("add", "--nice", "-200", "--recipe", "command", "key=toy/ne", "cmd=true", "env=[]", "out=toy/ne", 'done=["DONE"]', "device=cpu")
rc, out, _ = tq3("next", "--worker", "716", "--envs", "", "--device", "cpu")
check("next: a task without env is claimed by a worker with no env ready", rc == 0 and out.startswith("toy/ne\n"))

for done in ("[]", '["DONE"]'):
    rc, out, _ = tq3("add", "--nice", "-200", "--recipe", "command", "key=toy/csv", "cmd=true",
                     "env=base,stats", "out=toy/csv", "done=" + done, "archive=false", "device=cpu")
    check("add: a runnable command must declare at least one done marker", (rc == 0) == (done != "[]"))
rc, out, _ = tq3("show", "--json", "toy/csv")
check("show: archive=false is false, comma-separated envs are separate requirements",
      rc == 0 and json.loads(out.split("@@JSON ")[1])["archive"] is False)
rc, out, _ = tq3("next", "--worker", "717", "--envs", "base,stats", "--device", "cpu")
check("next: a worker with both envs claims the command", rc == 0 and out.startswith("toy/csv\n"))

# do not claim when the main data dir cannot be read
# add without --nice: --exp uses the table's nice, anything else is an error (a separate queue, does not affect the above)
TQ3B = os.path.join(T, "taskq3b")
os.makedirs(TQ3B)
open(os.path.join(TQ3B, "tasks.jsonl"), "w").close()


tq3b = runner(dict(ENV, TASKQ_DIR=TQ3B), "split")


rc, out, _ = tq3b("add", "--exp", "t15g", "--only", "frag=0", "-n")
check("preview expands the requested subset without writing or locking the queue",
      rc == 0 and out.count("would add:") == 1 and "D116_gamma/V_save_n470/0" in out
      and os.listdir(TQ3B) == ["tasks.jsonl"] and not records(TQ3B))
rc, out, _ = tq3b("add", "--exp", "t15g", "--only", "frag=0")
ts = records(TQ3B)
check("add --exp without --nice: uses the nice from the experiment table", rc == 0 and [t["key"] for t in ts] == ["D116_gamma/V_save_n470/0"]
      and ts[0]["nice"] == E.experiment("t15g")["nice"])
rc, out, err = tq3b("add", "--recipe", "command", "key=toy/n", "cmd=true", "env=base", "out=toy/n", 'done=["DONE"]')
check("add --recipe without --nice: error, not added", rc != 0 and "--nice" in err and len(records(TQ3B)) == 1)
rc, out, _ = tq3b("add", "--dry-run", "--exp", "t15g", "--only", "frag=0,1", "--nice", "8")
check("preview lists existing and new keys separately and preserves the existing queue",
      rc == 0 and "exists, skipped: D116_gamma/V_save_n470/0" in out and "would add:     8 D116_gamma/V_save_n470/1" in out
      and len(records(TQ3B)) == 1)
want = [t["key"] for t in E.expand(E.experiment("t16"))]
rc, out, _ = tq3b("add", "--exp", "t16")
rc2, out2, _ = tq3b("add", "--exp", "t16")
ts = [t for t in records(TQ3B) if t["exp"] == "t16"]
check("add --exp (whole experiment): all expanded tasks added with the table's nice; a second add skips them all",
      rc == 0 and rc2 == 0 and len(want) == 5 and sorted(t["key"] for t in ts) == sorted(want)
      and {t["nice"] for t in ts} == {E.experiment("t16")["nice"]} and out2.count("exists, skipped") == len(want)
      and len(records(TQ3B)) == 1 + len(want))

TQ4, D4 = os.path.join(T, "taskq4"), os.path.join(T, "data4")
os.makedirs(D4)
ks4 = ["D121_x/V_save/0", "D121_x/V_save/1", "D121_x/V_save/2"]
write_jsonl(os.path.join(TQ4, "tasks.jsonl"), [(i, 0, k) for i, k in enumerate(ks4)])
os.makedirs(os.path.join(TQ4, "failtail"))
for k in ks4[:2]:
    write_json(os.path.join(TQ4, "failtail", taskq.safe(k)), dict(time=time.strftime('%F %T'), job="1", log="", lines=[], why="x"))


tq4 = runner(dict(ENV, TASKQ_DIR=TQ4, TASKQ_DATA=D4), "split")


rc, out, err = tq4("next", "--worker", "800", "--envs", ALL, env=dict(TASKQ_DATA=os.path.join(T, "nosuch")))
check("next: does not claim when the data dir cannot be read (exit code 12, says why)", rc == 12 and "cannot read" in err)
rc, out, err = tq4("take", "--worker", "res-host", ks4[2], env=dict(TASKQ_DATA=os.path.join(T, "nosuch")))
check("take: does not claim when the data dir cannot be read", rc == 10 and "cannot read" in out and not os.path.exists(os.path.join(TQ4, "claims", taskq.safe(ks4[2]))))
rc, out, err = tq4("next", "--worker", "801", "--envs", ALL)
check("failed tasks do not pause the queue: the one without a failure record is claimed", rc == 0 and out.startswith(ks4[2]))

# ---------------- claim made only the dir, info was never written (the claiming process was killed) ----------------
TQ5, D5 = os.path.join(T, "taskq5"), os.path.join(T, "data5")
k5 = "D121_x/V_save/3"
write_jsonl(os.path.join(TQ5, "tasks.jsonl"), [(1, 0, k5)])
half = os.path.join(TQ5, "claims", taskq.safe(k5))
os.makedirs(half)
os.makedirs(D5, exist_ok=True)


tq5 = runner(dict(ENV, TASKQ_DIR=TQ5, TASKQ_DATA=D5))


rc, out = tq5("next", "--worker", "900", "--envs", ALL)
check("half claim: one just made (within 5 minutes) counts as being claimed, not taken", rc == 10)
rc, out = tq5("take", "--worker", "res-host", k5)
check("half claim: take does not take a fresh one either", rc == 10)
os.utime(half, (time.time() - 600,) * 2)
with patch.object(taskq, "TQ", TQ5):
    check("a recent log protects even a half claim", taskq.claim_state(k5, 1)[0] == "claimed")
rc, out = tq5("status")
check("half claim: one made 10 minutes ago counts as expired", "stale" in out or "expired" in out or "incomplete" in out)
rc, out = tq5("next", "--worker", "901", "--envs", ALL)
ci5 = json.load(open(os.path.join(half, "info")))
check("half claim: claimed as usual after expiry, info written in full", rc == 0 and out.startswith(k5 + "\n") and ci5["worker"] == "901")
shutil.rmtree(half)
os.makedirs(half)
os.utime(half, (time.time() - 600,) * 2)
rc, out = tq5("take", "--worker", "res-host", k5)
ci5 = json.load(open(os.path.join(half, "info")))
check("half claim: take can also take an expired one", rc == 0 and ci5["worker"] == "res-host" and ci5["assigned"] == "res-host")
check("writing info leaves no temp file", os.listdir(half) == ["info"])

# ---------------- remove (delete steps queued on a stopped Slurm machine and do them elsewhere) ----------------
TQ6, D6 = os.path.join(T, "taskq6"), os.path.join(T, "data6")
kt = "D121_x/V_save/4"
os.makedirs(os.path.join(TQ6), exist_ok=True)
part(*kt.split("/"))


def cmdtask(order, key, device="gpu"):
    return dict(order=order, nice=-100, key=key, exp=None, recipe="command",
                params=dict(key=key, cmd="true", env="base", out=f"out/{key}", done=[".done"], device=device))


rows = [dict(order=1, nice=0, key=kt, exp=None, recipe="toy", params=dict(ds="D121_x", variant="V_save", frag="4")),
        cmdtask(2, "infer/x/frag_4"), cmdtask(3, "eval/x/frag_4", "cpu")]
with open(os.path.join(TQ6, "tasks.jsonl"), "w") as f:
    f.writelines(json.dumps(r) + "\n" for r in rows)


ENV6 = dict(ENV, TASKQ_DIR=TQ6, TASKQ_DATA=DATA)
tq6 = runner(ENV6)


rc, out = tq6("remove", "nosuch/key")
check("remove: an absent key exits 4", rc == taskq.GONE and "not in queue" in out)
rows2 = rows + [dict(order=5, nice=-100, key="free/z", exp=None, recipe="command",
                     params=dict(key="free/z", cmd="true", env="base", out="out/free/z", done=[".done"], device="cpu"))]
with open(os.path.join(TQ6, "tasks.jsonl"), "a") as f:
    f.write(json.dumps(rows2[-1]) + "\n")
rc, out = tq6("next", "--worker", "970", "--envs", ALL, "--device", "cpu", "--exclude", "eval/x/frag_4")
rc2, out2 = tq6("remove", "free/z")
check("remove: a claimed task is not removed (exit code 3)", rc == 0 and out.startswith("free/z\n") and rc2 == taskq.REFUSED and "claimed" in out2
      and "free/z" in status(ENV6))
rc, out = tq6("remove", "infer/x/frag_4", "eval/x/frag_4", "nosuch/key")
s6 = status(ENV6)
check("remove: several in one batch -> all removed, others untouched; ones already absent are skipped, exit code 0", rc == 0 and "infer/x/frag_4" not in s6
      and "eval/x/frag_4" not in s6 and kt in s6 and "free/z" in s6 and "not in queue: nosuch/key" in out)

# ---------------- hub queue on the hub, assigning to an executor (take) ----------------
TQ7 = os.path.join(T, "taskq7")
os.makedirs(TQ7)
kt7 = "D121_x/V_save/3"
r7 = [dict(order=1, nice=0, key=kt7, exp=None, recipe="toy", params=dict(ds="D121_x", variant="V_save", frag="3")),
      cmdtask(2, "infer/x/frag_3")]
with open(os.path.join(TQ7, "tasks.jsonl"), "w") as f:
    f.writelines(json.dumps(r) + "\n" for r in r7)


ENV7 = dict(ENV, TASKQ_DIR=TQ7, TASKQ_DATA=DATA)
tq7 = runner(ENV7)


rc, out = tq7("take", "--worker", "slurm-login", "infer/x/frag_3")
s7 = status(ENV7, rows=True)
check("take: assigned -> claimed, records assigned", rc == 0 and s7["infer/x/frag_3"]["assigned"] == "slurm-login"
      and s7["infer/x/frag_3"]["state"] == "claimed")
rc, out = tq7("take", "--worker", "slurm-login", kt7)
ci7 = json.load(open(os.path.join(TQ7, "claims", taskq.safe(kt7), "info")))
ci7["beat"] = time.time() - 30 * 86400
json.dump(ci7, open(os.path.join(TQ7, "claims", taskq.safe(kt7), "info"), "w"))
s7 = status(ENV7, rows=True)
check("take: assigned tasks do not expire (heartbeat 30 days ago still claimed)", rc == 0 and s7[kt7]["state"] == "claimed" and "ttl" not in ci7
      and s7[kt7]["assigned"] == "slurm-login")
rc, out = tq7("take", "--worker", "slurm-login", kt7)
check("take: assigning one already its own succeeds again", rc == 0)
rc, out = tq7("take", "--worker", "res-host", kt7)
check("take: cannot assign one assigned to someone else", rc == 10)
rc, out = tq7("next", "--worker", "960", "--envs", ALL)
check("workers do not claim tasks assigned in the hub queue", rc == 10)
rc, out = tq7("remove", kt7, "infer/x/frag_3")
check("remove: an assigned task is not removed, says stop first", rc == taskq.REFUSED and "stop it first" in out)
rc, out = tq7("stop", kt7)
check("stop: an assigned task says the hub stops it at its next pass", rc == 0 and "assigned to slurm-login" in out)
rc, out = tq7("take", "--worker", "slurm-login", kt7)  # stopped: even its current holder cannot claim it
check("take: a stopped task (even one it holds) is not assigned", rc == 10 and "stopped" in out)
tq7("resume", kt7)

# missing inputs: a worker records missing -> input, not claimed, not a failure; input-ok clears it (executor queue, after relay.py re-sends)
EQ = os.path.join(T, "exec7")
os.makedirs(EQ)
with open(os.path.join(EQ, "tasks.jsonl"), "w") as f:
    f.write(json.dumps(r7[0]) + "\n")


ENVE = dict(ENV, TASKQ_DIR=EQ, TASKQ_DATA=DATA)
tqe = runner(ENVE)


rc, out = tqe("next", "--worker", "963", "--envs", ALL)
rc1, _ = tqe("missing", "--worker", "999", "--why", "x", kt7)
rc2, _ = tqe("missing", "--worker", "963", "--why", "job 963 checked before starting", kt7)
sb = status(ENVE, rows=True)
check("missing inputs: cannot record for a task it does not hold; its own -> input, released, not a failure", rc == 0 and out.startswith(kt7 + "\n") and rc1 == 1 and rc2 == 0
      and sb[kt7]["state"] == "input" and "missing inputs" in sb[kt7]["note"] and not sb[kt7]["worker"] and sb[kt7]["failures"] == 0
      and sb[kt7]["input_since"])
rc, out = tqe("next", "--worker", "964", "--envs", ALL)
check("missing inputs: not claimed again", rc == 10 or not out.startswith(kt7 + "\n"))
rc, out = tqe("input-ok", kt7)
check("missing inputs: input-ok clears the marker -> claimable as usual", rc == 0 and status(ENVE, rows=True)[kt7]["state"] == "free")

# ---------------- add --recipe command ----------------
TQF = os.path.join(T, "taskqf")
os.makedirs(TQF)
open(os.path.join(TQF, "tasks.jsonl"), "w").close()


tqf = runner(dict(ENV, TASKQ_DIR=TQF), "split")


def addc(t, nice="40"):
    return tqf("add", "--nice", nice, "--recipe", *S.kv_args("command", t))


sheet = dict(key="guest/alice/toy", env="base", cmd="python3 train.py --data {data}/guest/alice/in --out {data}/guest/alice/toy",
             inputs=["guest/alice/in"], out="guest/alice/toy", done=["DONE"], progress="progress_json", resume=["ckpt_*.pt"],
             res=dict(gpus=1, cpus=8, mem="32G"))
rc, out, _ = addc(sheet)
tf = records(TQF)
check("add --recipe command: a command task with its params", rc == 0 and len(tf) == 1 and tf[0]["key"] == "guest/alice/toy"
      and tf[0]["recipe"] == "command" and tf[0]["nice"] == 40)
sf = S.resolve(tf[0]["recipe"], tf[0]["params"])
check("add --recipe command: inputs, res, resume go into the spec", sf["inputs"] == ["guest/alice/in"]
      and sf["res"] == dict(cpus=8, mem="32G") and sf["device"] == "gpu" and sf["params"]["res"] == sheet["res"] and sf["resume"] == ["ckpt_*.pt"])
check("add --recipe command: without verify or pick given, inputs go whole and only done markers are checked (not added to params)",
      sf["verify"] is None and sf["pick"] is None and "verify" not in tf[0]["params"])
for k in ("b", "c"):
    addc(dict(sheet, key=f"guest/alice/{k}", out=f"guest/alice/{k}"), nice="7")
rc, _, err = addc(dict(sheet, key="guest/alice/d", res=dict(gpu=1)))
check("add --recipe command: a wrong res field is an error and adds nothing", rc == 2 and "res" in err and len(records(TQF)) == 3)

# ---------------- a line of tasks.jsonl that cannot be read is never dropped by a rewrite ----------------
tjf = os.path.join(TQF, "tasks.jsonl")
good = open(tjf).read()
for what, line in (("broken JSON", '{"order": 9, "nice": 0, "key": "guest/alice/cut", "recipe": "comm\n'),
                   ("a field missing", '{"nice": 0, "key": "guest/alice/noorder", "recipe": "command", "params": {}}\n'),
                   ("not a task", "[1, 2]\n")):
    open(tjf, "w").write(good + line)
    rc, _, err = addc(dict(sheet, key="guest/alice/f", out="guest/alice/f"), nice="1")
    check(f"unreadable line ({what}): add stops and names the line, the file is left as it was (the line is not lost)",
          rc != 0 and "line 4 cannot be read" in err and open(tjf).read() == good + line)
    rc, _, err = tqf("remove", "guest/alice/b")
    check(f"unreadable line ({what}): remove stops too", rc != 0 and "line 4 cannot be read" in err and open(tjf).read() == good + line)
    rc, out, err = tqf("status")
    check(f"unreadable line ({what}): status still lists the readable tasks and says so on stderr",
          rc == 0 and "guest/alice/toy" in out and "line 4 cannot be read" in err)
    rc, out, err = tqf("status", "--json")
    check(f"unreadable line ({what}): JSON explicitly marks the observation incomplete",
          rc == 0 and S.json_in(out)["unreadable_rows"] == 1)
    rc, _, err = tqf("next", "--worker", "safe-worker", "--envs", ALL)
    check(f"unreadable line ({what}): a new consumer does not claim tasks from an incomplete queue",
          rc == taskq.PAUSED and "incomplete queue" in err)
open(tjf, "w").write(good)
rc, _, err = addc(dict(sheet, key="guest/alice/f", out="guest/alice/f"), nice="1")
check("the line fixed by hand: the queue can be changed again, and the write leaves no temp file behind",
      rc == 0 and len(records(TQF)) == 4 and sorted(os.listdir(TQF)) == sorted(set(os.listdir(TQF)) - {f for f in os.listdir(TQF) if "tmp" in f}))

# ---------------- locks, take, old-token release ----------------
TQR = os.path.join(T, "taskqr")
os.makedirs(TQR)


ENVR = dict(ENV, TASKQ_DIR=TQR, TASKQ_DATA=DATA)
tqr = runner(ENVR)


@contextmanager
def attempted_lock(tries=4):
    try:
        lk = taskq.Lock(tries=tries).__enter__()
    except SystemExit:
        lk = None
    try:
        yield lk
    finally:
        if lk:
            lk.__exit__()


def lock_owner(record="", age=0, *, replace=False):
    if replace:
        shutil.rmtree(LK)
    os.mkdir(LK)
    if record:
        fixture.write(os.path.join(LK, "owner"), record)
    age_lock(age)


def age_lock(seconds):
    os.utime(LK, (time.time() - seconds,) * 2)


def lock_process(*, keep="30"):
    """A real writer: stays alive until stdin ends and attempts the same queue write."""
    code = ("import sys, taskq\nwith taskq.Lock():\n    print('held', flush=True)\n"
            "    if sys.stdin.readline():\n        taskq.write_tasks([dict(order=1, nice=0, key='late/write', recipe='command')])\n"
            "        print('wrote', flush=True)")
    p = subprocess.Popen([sys.executable, "-c", code], env=dict(ENVR, PYTHONPATH=HERE, TASKQ_LOCK_KEEP=keep),
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "held"
    return p


LK = os.path.join(TQR, "lock")
with patch.object(taskq, "TQ", TQR):
    holder = lock_process()
    age_lock(121)
    with attempted_lock() as lk:
        check("lock: another process holds it; alive here, untouched 2 min, not taken", lk is None and os.path.isdir(LK))
    holder.communicate(timeout=30)
    check("lock: the holder removes its own lock on exit", not os.path.exists(LK))

    holder = lock_process(keep="0.2")
    age_lock(taskq.LOCK_MAX + 1)
    time.sleep(1.5)
    with attempted_lock() as lk:
        check("lock: a working holder refreshes it past LOCK_MAX", lk is None and time.time() - os.stat(LK).st_mtime < 60)
    os.kill(holder.pid, signal.SIGSTOP)
    time.sleep(0.5)
    age_lock(taskq.LOCK_MAX + 1)
    with attempted_lock() as lk:
        check("lock: a frozen holder past LOCK_MAX is replaced", lk is not None)
        taskq.write_tasks([dict(order=1, nice=0, key="new/holder", recipe="command")])
        os.kill(holder.pid, signal.SIGCONT)
        out, err = holder.communicate("\n", timeout=30)
        check("lock: the resumed writer cannot write or remove the successor's lock",
              holder.returncode == 1 and "wrote" not in out and "lost the queue lock" in err
              and [t["key"] for t in taskq.read_tasks()] == ["new/holder"] and lk.mine())
    os.remove(taskq.tasks_path())

    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    for record, times in (
        (f"{socket.gethostname()}\t{dead.pid}\tx\n", [(121, True, "local owner gone")]),
        (f"elsewhere\t{os.getpid()}\tx\n", [(0, False, "fresh foreign"), (121, False, "foreign after 2 min"),
                                                 (taskq.LOCK_REMOTE + 1, True, "foreign past LOCK_REMOTE")]),
        ("", [(121, True, "old empty lock")]),
    ):
        lock_owner(record)
        for age, allowed, case in times:
            age_lock(age)
            with attempted_lock() as lk:
                check(f"lock: {case} (take={allowed})", bool(lk) == allowed)
    for record in ("", "other\t1\tzz\n"):
        with attempted_lock() as lk:
            assert lk
            lock_owner(record, replace=True)
        owner = os.path.join(LK, "owner")
        check(f"lock: original holder does not remove the {'new holder' if record else 'older empty replacement'}",
              os.path.isdir(LK) and (open(owner).read() == record if record else not os.path.exists(owner)))
        shutil.rmtree(LK)

kp, kc, kr = "r/prereq", "r/child", "r/rel"
rows_r = [cmdtask(1, kp), cmdtask(2, kc), cmdtask(3, kr)]
with open(os.path.join(TQR, "tasks.jsonl"), "w") as f:
    f.writelines(json.dumps(r) + "\n" for r in rows_r)
rc, _ = tqr("take", "--worker", "A", kc)
rc2, out2 = tqr("take", "--worker", "B", kc)
ci = json.load(open(os.path.join(TQR, "claims", taskq.safe(kc), "info")))
check("take: already assigned to A, B cannot take it (exit code 10), still A", rc == 0 and rc2 == 10 and ci["assigned"] == "A")
rc, _ = tqr("take", "--worker", "A", kc)
check("take: A assigning its own again succeeds", rc == 0 and json.load(open(os.path.join(TQR, "claims", taskq.safe(kc), "info")))["assigned"] == "A")

rc, out = tqr("next", "--worker", "W", "--envs", ALL, "--exclude", kp)
tok1 = out.splitlines()[-1] if rc == 0 else None
pr = os.path.join(TQR, "claims", taskq.safe(kr), "info")
ci = json.load(open(pr))
ci["beat"] = time.time() - 1800
json.dump(ci, open(pr, "w"))
rc2, out2 = tqr("next", "--worker", "W", "--envs", ALL, "--exclude", kp)
tok2 = out2.splitlines()[-1] if rc2 == 0 else None
check("old token: a same-name worker re-claims an expired task and the token changes", rc == 0 and rc2 == 0 and out.startswith(kr) and tok1 != tok2)
for _ in range(3):
    tqr("release", "--worker", "W", "--token", tok1, kr, "--failed", "old round failed")
    tqr("release", "--worker", "W", "--token", tok1, kr, "--skip", "old round did not fit")
check("old token: release --failed / --skip record no failure or skip, the claim stays", os.path.exists(pr) and json.load(open(pr))["token"] == tok2
      and not os.path.exists(os.path.join(TQR, "failtail", taskq.safe(kr))) and not os.path.exists(os.path.join(TQR, "skips", taskq.safe(kr)))
      and not os.path.exists(os.path.join(TQR, "released", taskq.safe(kr))) and status(ENVR)[kr][0] == "claimed")
rc, _ = tqr("release", "--worker", "W", "--token", tok2, kr, "--failed", "this round failed")
check("this round's token: release --failed records once and releases", rc == 0 and not os.path.exists(pr)
      and os.path.exists(os.path.join(TQR, "failtail", taskq.safe(kr))))

# a missing-input marker but someone holds it (re-claimed after the marker) -> claimed, not input (input tasks can be removed and restaged)
tq_orig, taskq.TQ = taskq.TQ, TQR
try:
    taskq.write_tasks([dict(cmdtask(1, "r/inp"))])
    t_i = taskq.read_tasks()[0]
    os.makedirs(os.path.join(TQR, "inputs"), exist_ok=True)
    open(os.path.join(TQR, "inputs", taskq.safe("r/inp")), "w").write(f"{time.time()}\tW\tx\n")
    os.makedirs(os.path.join(TQR, "claims", taskq.safe("r/inp")), exist_ok=True)
    write_json(os.path.join(TQR, "claims", taskq.safe("r/inp"), "info"), dict(worker="W2", host="h", since=time.time(), beat=time.time()), indent=None)
    st_i = taskq.state(t_i, taskq.S.facts([dict(spec=taskq.spec_of(t_i), since=t_i.get("added"), tags=["W2"])], DATA)["r/inp"])
    check("missing-input marker + someone holds it -> claimed", st_i[0] == "claimed")
    # just released: facts were read a while before state() looks at them (a long queue); the log is from before the release
    taskq.write_tasks([dict(cmdtask(1, "r/rel"))])
    taskq.ST().drop("failtail", "r/rel")
    t_r = taskq.read_tasks()[0]
    taskq._mark_released("r/rel", "W", "back")
    rel = taskq.released_at("r/rel")
    at = time.time() - 30
    f_r = dict(done=False, log_age=at - (rel - 1), out_age=None, resumable=False, ran=True, tag_age={}, at=at)
    st_old = taskq.state(t_r, f_r)
    f_r2 = dict(f_r, log_age=at - (rel + 20))  # the log moved on 20 s after the release: someone outside the queue is training
    check("just released, facts read 30 s earlier: free (compared with the time the facts were measured, not now); "
          "a log written after the release: busy", st_old[0] == "free" and taskq.state(t_r, f_r2)[0] == "busy")
    # facts list the part log dir once for all tasks (listing it per task cost tasks x logs: seconds per claim with a long queue)
    many = [dict(cmdtask(i, f"r/m{i}")) for i in range(40)]
    logs_d = os.path.join(DATA, taskq.proto.TASK_LOGS)
    os.makedirs(logs_d, exist_ok=True)
    for i in range(0, 40, 2):
        open(os.path.join(logs_d, f"r__m{i}__W_part1.log"), "w").close()
    open(os.path.join(logs_d, "r__m1__x__W_part1.log"), "w").close()  # r/m1/x's log, not r/m1's
    with patch.object(os, "listdir", wraps=os.listdir) as listings:
        F_m = taskq.S.facts([dict(spec=taskq.spec_of(t), since=None, tags=["W"]) for t in many], DATA)
    check("facts: the part log dir is listed once for 40 tasks; ran and tag ages match a per-task look (r/m1/x's log is not r/m1's)",
          sum(os.path.normpath(c.args[0]) == logs_d for c in listings.call_args_list) == 1
          and [k for k, f in F_m.items() if f["ran"]] == [f"r/m{i}" for i in range(0, 40, 2)]
          and all((f["tag_age"]["W"] is not None) == f["ran"] for f in F_m.values())
          and all(taskq.S.ran(DATA, k) == f["ran"] for k, f in F_m.items()))
    specs = [dict(taskq.spec_of(t), log="train.log") for t in many[:6]]
    for s in specs[:2]:
        os.makedirs(os.path.join(DATA, s["out"]), exist_ok=True)
        open(os.path.join(DATA, s["out"], "train.log"), "w").close()
    open(os.path.join(DATA, specs[0]["out"], ".done"), "w").close()
    k0, k1 = specs[0]["key"], specs[1]["key"]
    with patch.object(os, "listdir", wraps=os.listdir) as listings, patch.object(S, "dir_age", wraps=S.dir_age) as ages:
        F_l = taskq.S.facts([dict(spec=s, since=None, tags=["W"], lean=True) for s in specs], DATA)
        assert not ages.called and not any(os.path.normpath(c.args[0]) == logs_d for c in listings.call_args_list)
        F_f = taskq.S.facts([dict(spec=s, since=None, tags=["W"]) for s in specs], DATA)
    check("facts lean: only done, at and (when not done) log_age, as the full facts have them; no output dir or part log dir is listed",
          all(set(f) == {"done", "log_age", "at"} for f in F_l.values())
          and [f["done"] for f in F_l.values()] == [f["done"] for f in F_f.values()] == [True] + [False] * 5
          and F_l[k0]["log_age"] is None and F_f[k0]["log_age"] is not None
          and abs(F_l[k1]["log_age"] - F_f[k1]["log_age"]) < 60 and all(F_l[s["key"]]["log_age"] is None for s in specs[2:])
          and ages.call_count == len(specs))
    taskq.write_tasks(many[:6])
    with patch.dict(os.environ, TASKQ_DATA=DATA), patch.object(S, "dir_age", wraps=S.dir_age) as ages:
        st_full = taskq.local_status()
        n_full = ages.call_count
        st_lean = taskq.local_status(full={many[1]["key"]})
    lean_fields = {"spec", "state", "note", "worker", "host", "since", "assigned", "beat"}
    rows_f, rows_l = st_full["tasks"], st_lean["tasks"]
    check("local_status(full): every task with the state and note of local_status(), the keys in full with every field, the others "
          "with the task line, spec, state, note and claim; output dirs are listed only for the keys in full",
          [r["key"] for r in rows_f] == [r["key"] for r in rows_l] == [t["key"] for t in many[:6]]
          and [(r["state"], r["note"]) for r in rows_f] == [(r["state"], r["note"]) for r in rows_l] and rows_f[0]["state"] == "done"
          and all(set(r) == set(taskq.read_tasks()[0]) | lean_fields for r in rows_l[:1] + rows_l[2:])
          and set(rows_l[1]) == set(rows_f[1]) and all(rows_l[1][k] == v for k, v in rows_f[1].items() if k != "log_age") and {k: v for k, v in st_full.items() if k != "tasks"} == {k: v for k, v in st_lean.items() if k != "tasks"}
          and n_full == 6 and ages.call_count - n_full == 1)
    held_at_facts = []
    real_facts = taskq.facts
    taskq.facts = lambda ts: (held_at_facts.append(taskq.Lock.held), real_facts(ts))[1]
    try:
        taskq.write_tasks(many)
        rc_c, _ = taskq._claim(argparse.Namespace(exclude=[], free_slots=1, patience_until=0, worker="W9", log_tag=None), lambda t: None)
    finally:
        taskq.facts = real_facts
    check("worker next reads the facts before taking the queue lock (claims are still checked under it)",
          held_at_facts == [None] and rc_c in (taskq.NOTHING, taskq.PAUSED))
finally:
    taskq.TQ = tq_orig

# ---------------- executor queues store specs resolved by the hub (add --spec-stdin, next gives --spec) ----------------
TQS = os.path.join(T, "taskq_spec")
ENVS_ = dict(ENV, TASKQ_DIR=TQS)
os.makedirs(TQS)
open(os.path.join(TQS, "tasks.jsonl"), "w").close()


tqs = runner(ENVS_, "split")


sp_a = S.sendable(S.resolve("command", S.parse_kv(["key=sp/a", "cmd=python3 -c 1", "env=stats", "out=sp/a", 'done=["DONE|ALT"]'])))
sp_a["hours"] = 8
sp_b = S.sendable(S.resolve("toy", dict(ds="D101_alpha", frag="2")))
rc, out, _ = tqs("add", "--nice", "3", "--spec-stdin", stdin=json.dumps([sp_a, sp_b]))
ts = {t["key"]: t for t in records(TQS)}
check("add --spec-stdin: records the spec, keeps recipe and params too (workers still on an old bundle can claim it)",
      rc == 0 and set(ts) == {"sp/a", sp_b["key"]} and ts["sp/a"]["spec"]["cmd"] == "python3 -c 1"
      and ts["sp/a"]["recipe"] == "command" and ts["sp/a"]["params"]["key"] == "sp/a")
check("sendable: drops fields that only mean something on the hub", not set(S.SENT_DROP) & set(sp_a))
nop = dict(ENVS_, TASKQ_PLUGINS=os.path.join(T, "no_plugins"))  # no recipe or experiment table plugins there
os.makedirs(nop["TASKQ_PLUGINS"], exist_ok=True)
rc, out, err = tqs("next", "--worker", "short", "--envs", "stats", env=dict(nop, TASKQ_ALLOC_END=str(int(time.time() + 7200))))
check("next: a short allocation skips an eight-hour task that cannot resume", rc == taskq.NOTHING and not out)
rc, out, err = tqs("next", "--worker", "s1", "--envs", "stats", env=dict(nop, TASKQ_ALLOC_END=str(int(time.time() + 30000))))
lines = out.splitlines()
check("next: a task with a spec gives run_task.sh --spec <JSON>, without looking up the recipe", rc == 0 and lines[0] == "sp/a" and lines[1].startswith("--spec ")
      and json.loads(__import__("shlex").split(lines[1])[1])["key"] == "sp/a")
rc, sh, err = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", json.dumps(sp_a)], env=nop,
                             capture_output=True, text=True).returncode, None, None
r1 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", json.dumps(sp_b)], env=nop, capture_output=True, text=True)
r2 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", *S.kv_args("toy", dict(ds="D101_alpha", frag="2"))], env=ENVS_,
                    capture_output=True, text=True)
check("spec.py shell --spec and <recipe> k=v give the same shell line (works without plugins)", rc == 0 and r1.returncode == 0 and r1.stdout == r2.stdout)
os.makedirs(os.path.join(DATA, "sp/a"), exist_ok=True)
r3 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "done", "--spec", json.dumps(sp_a)], env=nop)
open(os.path.join(DATA, "sp/a", "ALT"), "w").close()
r4 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "done", "--spec", json.dumps(sp_a)], env=nop)
check("spec.py done --spec: done follows the spec (a|b, one is enough)", r3.returncode == 1 and r4.returncode == 0)
r5 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", '{"key": "x"}'], env=nop, capture_output=True, text=True)
check("spec.py shell --spec: missing fields exit 2", r5.returncode == 2 and "missing fields" in r5.stderr)
tqs("set-nice", "--nice", "9", "sp/a")
ts = {t["key"]: t for t in records(TQS)}
check("the spec is still there after set-nice", ts["sp/a"]["nice"] == 9 and ts["sp/a"]["spec"] == sp_a)
sp_a2 = dict(sp_a, cmd="python3 -c 2")
rc, out, _ = tqs("add", "--nice", "3", "--spec-stdin", stdin=json.dumps(sp_a2))
ts = {t["key"]: t for t in records(TQS)}
check("add --spec-stdin for an existing task: replaces the spec, nice and order unchanged", rc == 0 and "spec replaced" in out and ts["sp/a"]["spec"]["cmd"] == "python3 -c 2"
      and ts["sp/a"]["nice"] == 9)
open(os.path.join(TQS, "tasks.jsonl"), "a").write(json.dumps(dict(order=99, nice=1, key="old/c", exp=None, recipe="command",
                                                                    params=dict(key="old/c", cmd="true", env="stats", out="old/c", done="D"))) + "\n")
rc, out, _ = tqs("add", "--nice", "3", "--spec-stdin", stdin=json.dumps(S.sendable(S.resolve("command", dict(key="old/c", cmd="true", env="stats", out="old/c", done="D")))))
ts = {t["key"]: t for t in records(TQS)}
check("add --spec-stdin: an existing old record (no spec) gets a spec", rc == 0 and ts["old/c"].get("spec", {}).get("key") == "old/c" and ts["old/c"]["nice"] == 1)
rc, out, _ = tqs("add", "--nice", "3", "--spec-stdin", "--update-only",
                stdin=json.dumps([dict(sp_a, cmd="python3 -c 3"), S.sendable(S.resolve("command", dict(key="gone/x", cmd="true", env="stats", out="gone/x", done="D")))]))
ts = {t["key"]: t for t in records(TQS)}
check("add --update-only: replaces existing specs, reports partial refusal, and does not add absent keys",
      rc == taskq.REFUSED and "gone/x" not in ts and ts["sp/a"]["spec"]["cmd"] == "python3 -c 3")
rc, _, err = tqs("set", sp_b["key"], "env=alt2")
ts = {t["key"]: t for t in records(TQS)}
check("set: does not change a spec sent by the hub (change the hub queue, then resend)", rc == 2 and "resend" in err and ts[sp_b["key"]]["spec"] == sp_b
      and "env" not in ts[sp_b["key"]]["params"])
rc, out, _ = tqs("show", "sp/a")
check("show: a task with a spec shows run_task.sh --spec", rc == 0 and "run_task.sh --spec" in out)

# ---------------- remove checks claims and deletes records too; bad spec; --update-only; late release ----------------
TQX = os.path.join(T, "taskq_x")
os.makedirs(TQX)
open(os.path.join(TQX, "tasks.jsonl"), "w").close()


ENVX = dict(ENV, TASKQ_DIR=TQX, TASKQ_DATA=DATA)
tqx = runner(ENVX)


def cspec(key, **kw):
    return S.sendable(S.resolve("command", dict(key=key, cmd="true", env="stats", out=f"x/{key}", done="DONE", **kw)))


def xp(sub, key):
    return os.path.join(TQX, sub, taskq.safe(key))


xa, xb = cspec("x/a"), cspec("x/b")
tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([xa, xb]))
rc, out = tqx("next", "--worker", "w1", "--envs", "stats")
tok = out.splitlines()[-1]
tqx("stop", "x/a")
rc2, out2 = tqx("remove", "x/a")
check("remove: stopped but a worker still holds it -> not removed (exit code 3), claim stays", rc == 0 and out.startswith("x/a\n") and rc2 == taskq.REFUSED
      and os.path.isdir(xp("claims", "x/a")) and status(ENVX, rows=True)["x/a"]["state"] == "stopped")
os.makedirs(os.path.join(DATA, "x/x/a"), exist_ok=True)
open(os.path.join(DATA, "x/x/a", "DONE"), "w").close()
rc, out = tqx("remove", "x/a")
check("remove: done files complete but a worker still holds it (still writing results) -> not removed", rc == taskq.REFUSED and status(ENVX, rows=True)["x/a"]["state"] == "done")
shutil.rmtree(xp("claims", "x/a"))  # claim expired, claimed elsewhere and released
rc, out = tqx("release", "--worker", "w1", "--token", tok, "x/a", "--failed", "late failure")
check("late release --failed (the claim is gone): records no failure, says so", rc == 0 and not os.path.exists(xp("failtail", "x/a")) and "not recording failure" in out)

now_s = time.strftime("%F %T")
for sub, line in (("failtail", json.dumps(dict(time=now_s, job="1", lines=[], why="x"))), ("inputs", f"{time.time()}\tW\tx\n"), ("released", f"{time.time()} W\n"),
                  ("skips", f"{now_s}\tw\tdoes not fit\n")):
    os.makedirs(os.path.join(TQX, sub), exist_ok=True)
    open(xp(sub, "x/b"), "w").write(line)
tqx("stop", "x/b")
os.makedirs(xp("claims", "x/b"))
write_json(os.path.join(xp("claims", "x/b"), "info"), dict(worker="old", host="h", since=time.time() - 7200, beat=time.time() - 7200), indent=None)
rc, out = tqx("remove", "x/b")
left = [sub for sub in ("failtail", "stopped", "inputs", "released", "skips", "claims") if os.path.exists(xp(sub, "x/b"))]
tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps(xb))
check("remove: deletes the failure, stop, missing-input, release, skip records and the stale claim; adding it back is a new task (free)", rc == 0 and not left
      and status(ENVX, rows=True)["x/b"]["state"] == "free" and status(ENVX, rows=True)["x/b"]["failures"] == 0)
tqx("add", "--nice", "0", "--recipe", "command", "key=x/c", "cmd=true", "env=stats", "out=x/x/c", "done=DONE")
os.makedirs(os.path.dirname(xp("failtail", "x/c")), exist_ok=True)
open(xp("failtail", "x/c"), "w").write(json.dumps(dict(time=now_s, job="1", lines=[], why="x")))
open(xp("skips", "x/c"), "w").write(f"{now_s}\tw\tx\n")
rc, out = tqx("remove", "x/c")
check("remove: a hub queue record (no spec) deletes the failure record, skips stay", rc == 0 and not os.path.exists(xp("failtail", "x/c"))
      and os.path.exists(xp("skips", "x/c")))

for field, raw in (("done", dict(cspec("x/d"), done=5)), ("res", dict(cspec("x/e"), res="abc")), ("vars", dict(cspec("x/e"), vars=["A=1"])),
                   ("JSON", None), ("cannot add: bad", dict(cspec("x/g"), key="x/g\nx/h"))):
    rc, out = tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps(raw) if raw else "{oops")
    check(f"invalid spec on stdin: {field}", rc == 2 and field in out)
for name, target in (("..", "x/x/g"), ("--help", "x/x/g"), ("x/g", "/etc/x")):
    rc, out = tqx("add", "--nice", "0", "--recipe", "command", "key=" + name, "cmd=true", "env=stats", "out=" + target, "done=DONE")
    check(f"bad task name or output: {name}, {target}", rc == 2 and "cannot add: bad" in out)
check("bad specs leave the queue readable and unchanged", tqx("status")[0] == 0
      and not any(k.startswith(("x/d", "x/e", "x/g", "-", "..")) for k in status(ENVX)))
with open(os.path.join(TQX, "tasks.jsonl"), "a") as f:
    f.write(json.dumps(dict(order=99, nice=-5, key="x/f", exp=None, recipe="command", params={}, spec=dict(cspec("x/f"), done=5))) + "\n")
rc, out = tqx("status")
rc2, out2 = tqx("next", "--worker", "w2", "--envs", "stats")
check("one bad spec in the queue: status works and shows bad; next skips it and claims another", rc == 0 and "x/f" in out and "bad" in out
      and rc2 == 0 and out2.startswith("x/b\n"))

rc, out = tqx("add", "--nice", "0", "--spec-stdin", "--update-only",
              stdin=json.dumps([dict(xb, out="x/new"), dict(cspec("x/h"), done=5), cspec("x/zz"), dict(xa, cmd="python3 -c 9")]))
tx = {t["key"]: t for t in records(TQX)}
check("--update-only: reports bad ones one by one, replaces the rest; prints ones not in the queue; a running task with changed out is not replaced", rc == 2 and "cannot replace: x/h" in out
      and "not in queue, not replaced: x/zz" in out and "spec replaced: x/a" in out and "running" in out and tx["x/a"]["spec"]["cmd"] == "python3 -c 9"
      and tx["x/b"]["spec"]["out"] == xb["out"] and "x/h" not in tx and "x/zz" not in tx)
rc, out = tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([dict(xb, out="x/new")]))
check("a temporarily busy spec is not acknowledged or classified as an incompatible spec",
      rc == taskq.REFUSED and "not replaced yet" in out and "spec replaced" not in out)
rc, out = tqx("add", "--nice", "0", "--spec-stdin", "--update-only", stdin=json.dumps([cspec("x/zz")]))
check("an update of only absent specs is not reported successful", rc == taskq.REFUSED and "not in queue" in out)
rc, out = tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([cspec("x/conflicting"), dict(cspec("x/conflicting"), cmd="echo alternate")]))
check("same-name conflicting input specs cannot silently replace each other",
      rc == 2 and "conflicting definitions" in out and "x/conflicting" not in status(ENVX))
rc, out = tqx("add", "--nice", "0", "--spec-stdin", "--update-only", stdin=json.dumps([dict(xb, key=[]), dict(xa, cmd="echo accepted")]))
check("malformed key values are reported per entry without preventing an independent update",
      rc == 2 and "invalid entry" in out and "spec replaced: x/a" in out)
rc, out = tqx("add", "--nice", "0", "--spec-stdin", "--update-only", stdin=json.dumps([dict(xb, cmd="python3 -c 8")]))
tx = {t["key"]: t for t in records(TQX)}
check("--update-only: a running task with only a command change (out, done unchanged) is replaced", rc == 0 and tx["x/b"]["spec"]["cmd"] == "python3 -c 8")

# ---------------- next --log-tag (res-host's part log name is not the worker name), status --json, proto.claim_alive ----------------
import proto  # noqa: E402
import qstore  # noqa: E402
TQL = os.path.join(T, "taskq_l")
os.makedirs(TQL)
open(os.path.join(TQL, "tasks.jsonl"), "w").close()


tql = runner(dict(ENV, TASKQ_DIR=TQL, TASKQ_DATA=DATA))


tql("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([cspec("l/a"), cspec("l/b")]))
rc, out = tql("next", "--worker", "site-res", "--envs", "stats", "--log-tag", "gpuhost-202611041200")
rc2, out2 = tql("next", "--worker", "site-res", "--envs", "stats")
ia = json.load(open(os.path.join(TQL, "claims", taskq.safe("l/a"), "info")))
ib = json.load(open(os.path.join(TQL, "claims", taskq.safe("l/b"), "info")))
check("next --log-tag: the claim record has an extra log field; without it the field is absent",
      rc == 0 and rc2 == 0 and ia.get("log") == "gpuhost-202611041200" and ia["worker"] == "site-res" and "log" not in ib
      and set(ia) <= set(proto.CLAIM_FIELDS) and set(ib) <= set(proto.CLAIM_FIELDS))
lg = os.path.join(DATA, proto.TASK_LOGS)
os.makedirs(lg, exist_ok=True)
open(os.path.join(lg, f"{taskq.safe('l/a')}__gpuhost-202611041200_part1.log"), "w").write("x\n")
open(os.path.join(lg, f"{taskq.safe('l/b')}__site-res_part1.log"), "w").write("x\n")
old_t = time.time() - 4000
os.utime(os.path.join(lg, f"{taskq.safe('l/b')}__site-res_part1.log"), (old_t, old_t))
check("seg_age: finds the part log by the job name in the claim record (log or worker); no such name -> None",
      taskq.S.seg_age(DATA, "l/a", "gpuhost-202611041200") < 60
      and taskq.S.seg_age(DATA, "l/a", "site-res") is None
      and 3900 < taskq.S.seg_age(DATA, "l/b", "site-res") < 4100
      and taskq.S.seg_age(DATA, "l/b", None) is None)
# The current part log alone keeps the lease live; activity from the
# previous run (even with the same worker label) does not keep the next one.
for key, info in (("l/a", ia), ("l/b", ib)):
    ipath = os.path.join(TQL, "claims", taskq.safe(key), "info")
    with open(ipath, "w") as file:
        json.dump(dict(info, beat=old_t), file)
check("removal respects an active part log even after the heartbeat expires", tql("remove", "l/a")[0] != 0)
blocked, _ = tql("next", "--worker", "fixture", "--envs", "stats", "--exclude", "l/b")
check("a fresh current part log prevents a new claim", blocked == 10)
conf = qstore.FileStore(TQL)
with patch.object(taskq, "TQ", TQL), patch.object(taskq, "_DB", None), patch.object(taskq, "write_fail_tail", return_value=False):
    rc, out, err = fixture.capture(taskq.main, ["release", "--worker", "site-res", "--token", ia["token"],
                                             "--failed", "fixture failure", "l/a"])
check("a failed settlement write does not silently release a task",
      rc != 0 and "could not save failed run" in err and conf.claim("l/a")["token"] == ia["token"])
tql("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([cspec("l/blocked")]))
for kind in ("stopped", "inputs", "failtail"):
    directory = os.path.join(TQL, proto.QUEUE[kind])
    os.makedirs(directory, exist_ok=True)
    mark = os.path.join(directory, taskq.safe("l/blocked"))
    with open(mark, "wb") as m:
        m.write(b"\xff")
    rc, _ = tql("next", "--worker", "fixture", "--envs", "stats", "--exclude", "l/a", "l/b")
    check(f"cannot claim a task when the {kind} control record cannot be decoded",
          rc == proto.EXIT["paused"] and conf.claim("l/blocked") is None)
    os.remove(mark)
rc, _ = tql("next", "--worker", "fixture", "--envs", "stats", "--exclude", "l/a", "l/b")
check("an absent control record does not block an otherwise eligible task", rc == 0)
tql("release", "--worker", "fixture", "l/blocked")
tql("remove", "l/blocked")
rc, out = tql("status", "--json")
lines = out.splitlines()
js = taskq.S.json_in(out)
rows = {t["key"]: t for t in js["tasks"]}
rc_old, _ = tql("--json-status")
check("status --json: one @@JSON line with version and local_status's top-level fields; task_log_age found by the log field; no --json-status",
      rc == 0 and len(lines) == 1 and lines[0].startswith(proto.JSON_MARK) and js["version"] == proto.VERSION
      and set(proto.STATUS_TOP) <= set(js) and rows["l/a"]["task_log_age"] < 60 and rows["l/b"]["task_log_age"] > 3900
      and rc_old == 2)


def ref_alive(ci, made, now, age, stale, fresh, half):  # reference: whether a claim is alive, spelled out case by case
    if ci is None:
        return not now - made > half
    if ci.get("assigned"):
        return True
    return now - ci.get("beat", 0) < stale or (age is not None and age < fresh)


now = time.time()
grid = [(ci, made, age) for ci in (None, dict(assigned="site-res"), dict(beat=now - 10), dict(beat=now - 1199), dict(beat=now - 1201),
                                   dict(beat=now - 9000), dict(worker="w"))
        for made in (now - 10, now - 299, now - 301) for age in (None, 10, 899, 901)]
check("proto.claim_alive matches the reference (default and changed thresholds)",
      all(proto.claim_alive(ci, made, now, age) == ref_alive(ci, made, now, age, 1200, 900, 300) for ci, made, age in grid)
      and all(proto.claim_alive(ci, made, now, age, stale=100, fresh=50, half=20) == ref_alive(ci, made, now, age, 100, 50, 20)
              for ci, made, age in grid))

# next claimed but was stopped before printing: drop the claim instead of leaving it to expire; still exits from the signal
TQK = os.path.join(T, "taskq_kill")
write_jsonl(os.path.join(TQK, "tasks.jsonl"), [(1, 0, "D103_y/V_save/0")])
KILL_NEXT = ("import os,signal,sys\nsys.path.insert(0, sys.argv.pop(1))\nimport taskq\n_w = taskq.qstore.write_json\n"
             "def w(p, *a, **k):\n    _w(p, *a, **k)\n    os.kill(os.getpid(), signal.SIGTERM)\n"
             "taskq.qstore.write_json = w\nsys.exit(taskq.main(sys.argv[1:]))")
r = subprocess.run([sys.executable, "-c", KILL_NEXT, HERE, "next", "--worker", "600", "--envs", ALL], env=dict(ENV, TASKQ_DIR=TQK),
                   capture_output=True, text=True)
left = os.listdir(os.path.join(TQK, "claims")) if os.path.isdir(os.path.join(TQK, "claims")) else []
r2 = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", "601", "--envs", ALL], env=dict(ENV, TASKQ_DIR=TQK),
                    capture_output=True, text=True)
check("next claimed and got SIGTERM before printing: drops the claim (another worker can claim at once), exit code still from the signal",
      r.returncode == -15 and not r.stdout and not left and r2.returncode == 0 and r2.stdout.startswith("D103_y/V_save/0"))

# ---------------- within the same nice, a task with a checkpoint (half-done) is claimed first; nice still wins ----------------
TQP = os.path.join(T, "taskq_progress")
os.makedirs(TQP)
open(os.path.join(TQP, "tasks.jsonl"), "w").close()
EP = dict(ENV, TASKQ_DIR=TQP, TASKQ_DATA=DATA)


tqp = runner(EP, "stdout")


def pspec(key):
    return dict(S.sendable(S.resolve("command", dict(key=key, cmd="true", env="stats", out=f"p/{key}", done="DONE"))), resume=["ckpt_*.pt"])


tqp("add", "--nice", "70", "--spec-stdin", stdin=json.dumps([pspec("p/new1"), pspec("p/half"), pspec("p/new2")]))
os.makedirs(os.path.join(DATA, "p/p/half"), exist_ok=True)
open(os.path.join(DATA, "p/p/half", "ckpt_latest.pt"), "w").close()
rc, out = tqp("next", "--worker", "p1", "--envs", "stats")
rc2, out2 = tqp("next", "--worker", "p2", "--envs", "stats")
check("next: within the same nice, a checkpointed task is claimed first (ahead of earlier unstarted ones), the rest by add order",
      rc == 0 and out.startswith("p/half\n") and rc2 == 0 and out2.startswith("p/new1\n"))
tqp("add", "--nice", "-100", "--spec-stdin", stdin=json.dumps(pspec("p/urgent")))
os.makedirs(os.path.join(DATA, "p/p/new2"), exist_ok=True)
open(os.path.join(DATA, "p/p/new2", "ckpt_latest.pt"), "w").close()
rc, out = tqp("next", "--worker", "p3", "--envs", "stats")
rc2, out2 = tqp("next", "--worker", "p4", "--envs", "stats")
check("next: an earlier nice (a new task without a checkpoint) is still claimed first; a checkpoint only moves a task up within its nice",
      rc == 0 and out.startswith("p/urgent\n") and rc2 == 0 and out2.startswith("p/new2\n"))

# steps without resume (inference and the like): one that ran here (has a part log) and was released is claimed first within its nice; ones that failed are not moved up; a/b's log does not count for a/b/c
def sspec(key):
    return S.sendable(S.resolve("command", dict(key=key, cmd="true", env="stats", out=f"s/{key}", done="DONE")))


tqp("add", "--nice", "80", "--spec-stdin", stdin=json.dumps([sspec("s/new"), sspec("s/half"), sspec("s/bad"), sspec("s/half/sub")]))
LOGS = os.path.join(DATA, "logs/tasks")
os.makedirs(LOGS, exist_ok=True)
for k in ("s/half", "s/bad"):
    open(os.path.join(LOGS, k.replace("/", "__") + "__host-1107_part1.log"), "w").close()
os.makedirs(os.path.join(TQP, "failtail"), exist_ok=True)
write_json(os.path.join(TQP, "failtail", "s__bad"), dict(time="2026-11-07 10:00:00", job="p0", lines=[], why="exit code 1"))
got = [tqp("next", "--worker", f"s{i}", "--envs", "stats")[1].split("\n")[0] for i in range(4)]
check("next: steps without resume that ran and were released are claimed first within their nice; ones with only a sub-key log follow add order; failed ones are not claimed",
      got[:3] == ["s/half", "s/new", "s/half/sub"] and "s/bad" not in got)

# a redone task: logs from before it was added do not count as half-done; ones written after it was added do. Release records the reason; a missing-input release is not moved up
def slog(k, age=0):
    f = os.path.join(LOGS, k.replace("/", "__") + "__host-1107_part1.log")
    open(f, "a").close()
    os.utime(f, (time.time() - age, time.time() - age))


tqp("add", "--nice", "70", "--spec-stdin", stdin=json.dumps([sspec("r/old"), sspec("r/new")]))
rec = {t["key"]: t for t in records(TQP)}
slog("r/old", age=3600)
slog("r/new")
check("add: a new task records when it was added (added)", all(abs(rec[k].get("added", 0) - time.time()) < 60 for k in ("r/old", "r/new")))
got = [tqp("next", "--worker", f"r{i}", "--envs", "stats")[1].split("\n")[0] for i in range(2)]
check("next: a redone task (log older than added) is not moved up; one run after it was added is", got == ["r/new", "r/old"])
who = {k: f"r{i}" for i, k in enumerate(got)}
tqp("release", "--worker", who.get("r/new", "r0"), "r/new")
tqp("release", "--worker", who.get("r/old", "r1"), "--failed", "exit code 1", "r/old")


def rel(k):
    try:
        return open(os.path.join(TQP, "released", taskq.safe(k))).read().split()
    except OSError:
        return []


check("release: released/<key> records the reason (normal release back, failure failed)",
      rel("r/new")[2:] == ["back"] and rel("r/old")[2:] == ["failed"])
tqp("add", "--nice", "60", "--spec-stdin", stdin=json.dumps([sspec("m/plain"), sspec("m/miss")]))
rc, out = tqp("next", "--worker", "m0", "--envs", "stats")
rc2, out2 = tqp("next", "--worker", "m1", "--envs", "stats")
slog("m/miss")
tqp("missing", "--worker", "m1", "--why", "missing x", "m/miss")
tqp("release", "--worker", "m0", "m/plain")
tqp("input-ok", "m/miss")
got = [tqp("next", "--worker", f"m{i}", "--envs", "stats")[1].split("\n")[0] for i in (2, 3)]
check("missing: records reason missing; a missing-input release (with a log) is not half-done, so add order holds",
      out.startswith("m/plain\n") and out2.startswith("m/miss\n") and rel("m/miss")[2:] == ["missing"] and got == ["m/plain", "m/miss"])
tq_orig, taskq.TQ = taskq.TQ, TQP
ri = taskq.released_info("r/new")
check("released_info: (time, worker, reason); released_at is the time in it",
      ri is not None and ri[1] == who.get("r/new", "r0") and ri[2] == "back" and taskq.released_at("r/new") == ri[0]
      and taskq.released_info("nosuch/key") is None)
taskq.TQ = tq_orig

# ---------------- nice and retry on the hub: only the hub queue changes, the next pass carries it to the executor ----------------
TQN = os.path.join(T, "taskq_nice")
ENVN = dict(ENV, TASKQ_DIR=TQN)
write_jsonl(os.path.join(TQN, "tasks.jsonl"), [(1, 5, "D1_a/V_s/0"), (2, 5, "D1_a/V_s/1"), (3, 5, "D1_a/V_s/2")])
hub_main = runner(ENVN, "stdout")
for site, frag in (("site-slurm2", 0), ("nosuch-machine", 2)):
    assert not hub_main("take", "--worker", site, f"D1_a/V_s/{frag}")[0]


def nices():
    return {t["key"]: t["nice"] for t in records(TQN)}


with (patch.multiple(taskq, TQ=TQN, here=lambda: "hub", queue_host=lambda: "hub"),
      patch.dict(sys.modules, relay_remote=None)):
    rc, out = hub_main("nice", "-n", "--nice", "-3", "D1_a/V_s/0", "D1_a/V_s/1", "D1_a/V_s/2")
    check("set-nice -n on the hub: prints the hub change and that the next pass would set it on the assigned executor; changes nothing",
          rc == 0 and nices() == {"D1_a/V_s/0": 5, "D1_a/V_s/1": 5, "D1_a/V_s/2": 5}
          and "would set D1_a/V_s/1: 5 -> -3" in out and "D1_a/V_s/0: assigned to site-slurm2; the hub would set it there at its next pass" in out)
    rc, out = hub_main("nice", "--nice", "-3", "D1_a/V_s/0", "D1_a/V_s/1")
    check("set-nice on the hub: hub nice changed, no executor contacted; the line about the next pass only for the key assigned to an executor",
          rc == 0 and nices() == {"D1_a/V_s/0": -3, "D1_a/V_s/1": -3, "D1_a/V_s/2": 5}
          and "D1_a/V_s/0: assigned to site-slurm2; the hub sets it there at its next pass" in out and out.count("assigned to") == 1)
    taskq.write_fail_tail("D1_a/V_s/0", dict(time=time.strftime("%F %T"), job="w1", lines=["x"], machine="site-slurm2"))
    rc, out = hub_main("retry", "D1_a/V_s/0", "D1_a/V_s/1")
    check("retry on the hub: the hub's failure record removed, no executor contacted; the next pass clears it on the assigned executor",
          rc == 0 and taskq.fail_tail("D1_a/V_s/0") is None and "D1_a/V_s/0: removed the failure record" in out
          and "D1_a/V_s/0: assigned to site-slurm2; if it failed there, the hub clears that failure at its next pass" in out
          and out.count("assigned to") == 1)
    taskq.here = lambda: "site-slurm2"
    rc, out = hub_main("nice", "--nice", "4", "D1_a/V_s/0")
    check("set-nice in an executor queue (not the hub): only the local queue", rc == 0 and nices()["D1_a/V_s/0"] == 4 and "assigned to" not in out)

now = time.time()
check("failure epoch wins over the receiving machine's local timestamp interpretation",
      taskq.fail_time(dict(time="1980-01-01 00:00:00", occurred=now)) == now)
# a failure keeps the end of its part log (failtail/<key>): release --failed reads the claim's part log (its log tag), the hub copies it
proto, X_NOQ = taskq.proto, taskq.X["no_queue"]
tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([cspec("x/t1"), cspec("x/t2")]))
held = {}
for _ in range(2):
    rc, out = tqx("next", "--worker", "w9", "--envs", "stats", "--log-tag", "w9-5", "--exclude", *held)
    held[out.splitlines()[0]] = out.splitlines()[-1]
os.makedirs(os.path.join(DATA, proto.TASK_LOGS), exist_ok=True)
tlog = os.path.join(DATA, proto.TASK_LOGS, f"{taskq.safe('x/t1')}{proto.SAFE}w9-5_{proto.LOG_PART}1.log")
with open(tlog, "w") as f:
    f.write("job w9-5_1 @ n1, task=x/t1, part 1, env stats, code c1, 2026-01-01 00:00:00\n")
    f.writelines(f"step {i}\n" for i in range(80))
    f.write("epoch 3:  10%|#  |\repoch 3:  55%|#####  |\n" + "y" * 900 + "\n")
    f.write("API_KEY=abc123\nAuthorization: Bearer private\npassword=pass word\n")
    f.write("Traceback (most recent call last):\nRuntimeError: CUDA out of memory\n")
    f.write(time.strftime("%F %T") + " " + proto.LOG_ENDED_FMT % (1, "after 3 s") + "\n")
rc, _ = tqx("release", "--worker", "w9", "--token", held["x/t1"], "--failed", "exit 1 after 3 s", "x/t1")
rc2, _ = tqx("release", "--worker", "w9", "--token", held["x/t2"], "--failed", "exit 2 before the log", "x/t2")
ft = json.load(open(xp("failtail", "x/t1")))
check("release --failed: failtail holds the end of the claim's part log (log tag), at most 50 lines of 300 characters, a progress bar's last state",
      rc == 0 and ft["log"] == os.path.basename(tlog) and ft["job"] == "w9" and len(ft["lines"]) <= proto.FAIL_TAIL_LINES
      and max(map(len, ft["lines"])) <= proto.FAIL_TAIL_WIDTH and "epoch 3:  55%|#####  |" in ft["lines"] and "step 79" in ft["lines"]
      and "step 0" not in ft["lines"] and sum(len(x) + 1 for x in ft["lines"]) <= proto.FAIL_TAIL_BYTES)
check("redact sensitive lines before writing failure records", ft["lines"].count("[redacted]") == 3 and "abc123" not in str(ft))
check("the reason is the last line that is not the runner's own", taskq.tail_reason(ft) == "RuntimeError: CUDA out of memory")
_st = dict(ft, lines=["epoch 3", "the command exited but left processes in its session, stopping them"],
           why="stalled: no output for 95 min (limit 30 min); stalled 2 times within 7 d")
check("a stall: the reason is the worker's own (no output for how long), not the last log line",
      taskq.tail_reason(_st) == _st["why"] and proto.fail_class(_st) == "stall")
check("release --failed with no part log: failtail holds the failure reason, no lines", rc2 == 0
      and json.load(open(xp("failtail", "x/t2")))["why"] == "exit 2 before the log" and json.load(open(xp("failtail", "x/t2")))["lines"] == [])
st = status(ENVX, rows=True)
rc, txt = tqx("status")
rc2, shown = tqx("show", "x/t1")
check("status --json carries fail_tail; status and show name the failure and print the tail",
      st["x/t1"]["fail_tail"]["lines"] == ft["lines"] and st["x/b"].get("fail_tail") is None
      and "x/t1" in txt and "last failure: RuntimeError: CUDA out of memory" in txt
      and rc2 == 0 and "failed " in shown and "exit 1 after 3 s" in shown and "    | RuntimeError: CUDA out of memory" in shown
      and os.path.basename(tlog) in shown)
with patch.object(taskq, "TQ", TQX):
    wrote = taskq.write_fail_tail("x/t2", dict(ft, machine="site-slurm2"))
check("write_fail_tail (the hub's copy) records the machine; show prints it", wrote is True
      and json.load(open(xp("failtail", "x/t2")))["machine"] == "site-slurm2" and "on site-slurm2" in tqx("show", "x/t2")[1])
rc, _ = tqx("remove", "x/t1", "x/t2")
check("remove deletes failtail too", rc == 0 and not os.path.exists(xp("failtail", "x/t1")) and not os.path.exists(xp("failtail", "x/t2")))

# a stall the worker released to run again (consume.py release_stalled): status --json gives it as the task's stall
SK = ["x/s1", "x/s2", "x/s3", "x/s4", "x/s5", "x/s6"]
tqx("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([cspec(k) for k in SK]))
held = {}
for _ in SK:
    rc, out = tqx("next", "--worker", "w8", "--envs", "stats", "--log-tag", "w8-1", "--exclude", *held)
    held[out.splitlines()[0]] = out.splitlines()[-1]
t_st = time.time() - 3600


def stall_log(k, tag, *lines, age=0):
    p = os.path.join(DATA, proto.TASK_LOGS, f"{taskq.safe(k)}{proto.SAFE}{tag}_{proto.LOG_PART}1.log")
    with open(p, "w") as f:
        f.write(f"job {tag} @ n1, task={k}, part 1, env stats, code c1, 2026-01-01 00:00:00\nstep 1\n" + "".join(ln + "\n" for ln in lines))
    if age:
        os.utime(p, (time.time() - age, time.time() - age))


def stalled_at(t, rest):
    return f"{proto.STALL_LINE} {time.strftime('%F %T', time.localtime(t))}: {rest}"


why1 = proto.STALL_WHY.format(quiet=95, limit=30)
for k in ("x/s1", "x/s3", "x/s4", "x/s5"):
    stall_log(k, "w8-1", stalled_at(t_st, f"{why1}, job w8-1 stopped it"), time.strftime("%F %T") + " " + proto.LOG_ENDED_FMT % (-15, "after 2 h"))
stall_log("x/s2", "w8-1", "step 2")
stall_log("x/s5", "w8-0", stalled_at(t_st - 86400, f"{why1}, job w8-0 stopped it"))
stall_log("x/s6", "w8-1", stalled_at(t_st, "no output for a long time"))
stall_log("x/s6", "w8-0", stalled_at(t_st - 86400 * 8, f"{why1}, job w8-0 stopped it"), age=proto.STALL_WINDOW + 3600)
for k in SK:
    tqx("release", "--worker", "w8", "--token", held[k], *(["--failed", why1] if k == "x/s3" else []), k)
with open(xp("released", "x/s4"), "w") as f:
    f.write(f"{time.time() - proto.STALL_WINDOW - 60} w8 {proto.RELEASE_WHY['back']}\n")
st = status(ENVX, rows=True)
check("status --json stall: a task released after one stall gives its time and reason; one released after a run with no stall, "
      "after a failure, or longer ago than STALL_WINDOW gives null, and so does one with a second stall (it would have failed)",
      st["x/s1"]["stall"] == dict(t=int(t_st), why=why1) and all("stall" in st[k] and st[k]["stall"] is None for k in ("x/s2", "x/s3", "x/s4", "x/s5"))
      and st["x/a"]["stall"] is None)
check("status --json stall: a line without the stall reason gives the rest of the line; a part log older than STALL_WINDOW is not read",
      st["x/s6"]["stall"] == dict(t=int(t_st), why="no output for a long time"))
tqx("remove", *SK)

# hub queue edits inside a task's command (TASKQ_TASK) on an executor (TASKQ_ROOT): refused instead of going to the executor's own queue
XR = os.path.join(T, "xroot")
os.makedirs(os.path.join(XR, proto.ROOT["queue"]))
open(os.path.join(XR, proto.ROOT["queue"], "tasks.jsonl"), "w").close()
HS = os.path.join(T, "hubstate")
os.makedirs(HS)
HDB = qstore.DbStore(os.path.join(HS, proto.DB))
HDB.write_tasks([])
base = {k: v for k, v in ENV.items() if k not in ("TASKQ_DIR", "TASKQ_STATE", "TASKQ_ROOT", "TASKQ_TASK")}
base.update(TASKQ_FORMAT_ANY="1", TASKQ_DATA=DATA)


tqh = runner(base)


def keys_in(q):
    return {t["key"] for t in records(q)}


XQ = os.path.join(XR, proto.ROOT["queue"])
in_task = dict(TASKQ_ROOT=XR, TASKQ_TASK="j2/job", TASKQ_MACHINE="site-slurm2")
rc, out = tqh("add", "--nice", "0", "--recipe", "command", "key=x/h1", "cmd=true", "env=stats", "out=x/x/h1", "done=DONE", env=in_task)
rcs = [tqh(*c, env=in_task)[0] for c in (("rm", "x/h1"), ("stop", "x/h1"), ("resume", "x/h1"), ("nice", "--nice", "1", "x/h1"),
                                     ("set", "x/h1", "cmd=false"), ("retry", "x/h1"), ("take", "--worker", "w", "x/h1"))]
check("inside a task's command on an executor: add and the other hub queue edits are refused (exit 2), the executor queue is unchanged",
      rc == X_NOQ and set(rcs) == {X_NOQ} and "edits the hub" in out and "j2/job" in out and "without TASKQ_ROOT" in out
      and not keys_in(XQ))
rc2, out2 = tqh("status", env=in_task)
rc3, _ = tqh("add", "--nice", "0", "--spec-stdin", stdin=json.dumps(cspec("x/h2")), env=dict(TASKQ_ROOT=XR, TASKQ_MACHINE="site-slurm2"))
check("reads stay allowed there; the hub's own calls into an executor queue (TASKQ_ROOT, no TASKQ_TASK) still add", rc2 == 0 and rc3 == 0
      and keys_in(XQ) == {"x/h2"})
rc4, out4 = tqh("add", "--nice", "0", "--recipe", "command", "key=x/h3", "cmd=true", "env=stats", "out=x/x/h3", "done=DONE",
                env=dict(TASKQ_TASK="j2/job", TASKQ_STATE=HS, TASKQ_DB=""))
check("a task's command calling taskq without TASKQ_ROOT (the project's hub() helper): adds to the hub queue", rc4 == 0
      and {t["key"] for t in HDB.read_tasks()[0]} == {"x/h3"}
      and keys_in(XQ) == {"x/h2"})
check("a local executor's calls drop TASKQ_TASK with the other hub-only variables", "TASKQ_TASK" in proto.HUB_ONLY_ENV)


def tqm(env, script, *args):
    r = subprocess.run([sys.executable, os.path.join(os.path.dirname(HERE), script), *args], env=dict(base, **env), capture_output=True,
                       text=True, stdin=subprocess.DEVNULL)
    return r.returncode, (r.stdout + r.stderr).strip()


XDB = os.path.join(XR, proto.ROOT["state"], proto.DB)
dbe = dict(TASKQ_DB="")
got = [tqm(dict(in_task, **dbe), *c) for c in (("queue/events.py", "note", "x"), ("monitor/push.py", "x"), ("monitor/problems.py", "post", "n", "x"),
                                            ("monitor/problems.py", "clear", "n"))]
check("inside a task's command on an executor: note, notify and problems post/clear are refused (exit 2) before writing or pushing",
      all(rc == 2 and "edits the hub" in o and "j2/job" in o for rc, o in got) and not os.path.exists(XDB))
rc5, out5 = tqm(dict(in_task, **dbe), "monitor/problems.py", "--all", "--json")
rc6, out6 = tqm(dict(TASKQ_TASK="j2/job", TASKQ_STATE=HS, **dbe), "queue/events.py", "note", "x")
check("problems --all stays allowed there; note without TASKQ_ROOT (the project's hub() helper) goes to the hub's database",
      rc5 == 0 and rc6 == 0 and out6 == "recorded")


# a task's part log scans (recent_stalls) skip the logs of a task whose key extends it (y/a and y/a/b: y__a__ prefixes y__a__b__...)
TQP, DP = os.path.join(T, "taskq_prefix"), os.path.join(T, "data_prefix")
os.makedirs(TQP)
os.makedirs(os.path.join(DP, proto.TASK_LOGS))
open(os.path.join(TQP, "tasks.jsonl"), "w").close()


tqp = runner(dict(ENV, TASKQ_DIR=TQP, TASKQ_DATA=DP))
tqp("add", "--nice", "0", "--spec-stdin", stdin=json.dumps([cspec("y/a"), cspec("y/a/b")]))
held = {}
for _ in range(2):
    rc, out = tqp("next", "--worker", "w9", "--envs", "stats", "--log-tag", "w9-1", "--exclude", *held)
    held[out.splitlines()[0]] = out.splitlines()[-1]
t_p = time.time() - 600
with open(os.path.join(DP, proto.TASK_LOGS, f"{taskq.safe('y/a/b')}{proto.SAFE}w9-1_{proto.LOG_PART}1.log"), "w") as f:
    f.write(f"job w9-1 @ n1, task=y/a/b, part 1, env stats, code c1, 2026-01-01 00:00:00\n"
            f"{proto.STALL_LINE} {time.strftime('%F %T', time.localtime(t_p))}: {why1}\n")
for k in held:
    tqp("release", "--worker", "w9", "--token", held[k], k)
st = status(dict(ENV, TASKQ_DIR=TQP, TASKQ_DATA=DP), rows=True)
check("status --json stall: y/a/b's stall is its own, not also y/a's (the part log scan allows no SAFE after the key's prefix)",
      sorted(held) == ["y/a", "y/a/b"] and st["y/a/b"]["stall"] == dict(t=int(t_p), why=why1) and st["y/a"]["stall"] is None, st)

fixture.finish()

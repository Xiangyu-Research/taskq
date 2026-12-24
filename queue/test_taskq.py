#!/usr/bin/env python3
"""Tests for taskq.py: fake queues and fake training results in temp dirs; connects to no machine.  python3 queue/test_taskq.py"""
import argparse
import io
import json
from collections import Counter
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
os.environ.update(TASKQ_DIR=TQ, TASKQ_DATA=DATA, TASKQ_LOCK_WAIT="0.05")  # lock retry interval in this process (try_lock cases that must not get it)
import taskq  # noqa: E402
from common import write_json  # noqa: E402
import common as C  # noqa: E402
import spec as S  # noqa: E402
from testdata.sample import parse_kv, step, row as sample_row  # noqa: E402

check = fixture.ok

with patch.dict(os.environ, TASKQ_MACHINE="unknown-machine", TASKQ_ROOT=T), patch.object(taskq, "_claim") as claim:
    assert taskq.here() is None and not taskq.at_hub()
    assert taskq.cmd_next(argparse.Namespace(envs="base")) == taskq.PAUSED
    claim.assert_not_called()
with patch.object(taskq, "queue_host", return_value=None), patch.object(taskq, "here", return_value=None):
    assert not taskq.at_hub()


def runner(base, out="joined"):
    """Exercise normal commands in process. Keep real CLI startup for installation and environment boundaries."""
    def run(*args, stdin=None, env=None, own=False):
        e = dict(base, **(env or {}))
        if own:
            store = taskq.qstore.FileStore(e["TASKQ_DIR"])
            token = next((c["token"] for k in args if not k.startswith("-") and (c := store.claim(k)) and c.get("token")), None)
            args = (args[0], "--token", token, *args[1:])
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
    result = C.json_frame(runner(env, "stdout")("status", "--json")[1])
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
            data = dict(key=key, env=env[0] if env else "base", cmd="true",
                        out=f"results/{ds}/{tr}__PlanM__full/frag_{fo}", log="train_log_*.txt",
                        done=["final.ckpt", "check/summary.json"])
            f.write(json.dumps(sample_row(data, order, nice)) + "\n")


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


OVR = os.path.join(T, taskq.proto.ROOT["overrides"])
os.makedirs(os.path.dirname(OVR), exist_ok=True)
with open(OVR, "w") as f:
    json.dump({"drain": {"98": dict(value="soft", until=None, why="one card"),
                         "*": dict(value="on", until=None, why="paused (move out)", by=taskq.proto.PAUSE_BY)}}, f)
rc, out, err = runner(ENV, "split")("next", "--worker", "98", "--envs", ALL)
check("next under the machine's pause drain: refused inside the lock, the stricter machine drain named, nothing claimed",
      rc == taskq.PAUSED and not out and "move out" in err and not any(taskq.claim_info(t[2]) for t in tasks), (rc, out, err))
with open(OVR, "w") as f:
    f.write("{")
rc, out, err = runner(ENV, "split")("next", "--worker", "98", "--envs", ALL)
check("next with unreadable controls: refused, nothing claimed", rc == taskq.PAUSED and not out and "controls" in err, (rc, out, err))
os.remove(OVR)
rc, out, err = runner(ENV, "split")("next", "--worker", "99", "--envs", "none")
check("nothing to claim: one stderr line counts the tasks it refused by reason", rc == 10 and not out
      and err.startswith(taskq.proto.NEXT_REFUSED) and set(json.loads(err[len(taskq.proto.NEXT_REFUSED):])) == {"env"}, (rc, out, err))
K103, key2 = "D103_y/V_save/0", "D121_x/V_save/2"
claim("100", key2, "claim by nice first, skip done and freshly logged")
claim("101", K103, "an already claimed task is skipped")
check("claim V_s with env alt", "alt" in claim("103", "D101_z/V_s/0", "claim V_s in order"))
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
    check(description, good(tq("beat", "--worker", worker, key2, own=True)[0]))
tq("release", "--worker", "999", key2, own=True)
check("another worker cannot release", log_busy.exists())
tq("release", "--worker", "100", key2, "--failed", "exit code 1", own=True)
check("release --failed deletes the claim and writes the failure record", not log_busy.exists() and taskq.fail_tail(key2) is not None
      and json.load(open(os.path.join(TQ, "failtail", taskq.safe(key2))))["why"] == "exit code 1")
tq("release", "--worker", "104", "D103_y/V_save/0", "--failed", "exit code 1", own=True)
for f in os.listdir(part("D121_x", "V_save", "2")):
    os.utime(os.path.join(part("D121_x", "V_save", "2"), f), (time.time() - 3600,) * 2)
claim("110", 10, "failed tasks are not claimed and failures do not stop the queue")
rc, out = tq("forget", key2)
check("forget: removes the failure record", rc == 0 and "removed the failure record" in out and taskq.fail_tail(key2) is None)
claim("106", key2, "without its failure record it is claimed again")
tq("release", "--worker", "106", key2, own=True)
claim("106", 10, "a task this job failed on (--exclude) is not claimed again", "--exclude", key2)

# the log did not move after the release: claim again at once; the log moved after the release: someone outside the queue is training
open(os.path.join(part("D121_x", "V_save", "2"), "train_log_y.txt"), "w").write("y")
claim("120", key2, "freshly claimed (fresh log) is claimed as usual")
tq("release", "--worker", "120", key2, own=True)
claim("121", key2, "just released with a log update in the last 15 minutes: also claimable at once")
tq("release", "--worker", "121", key2, own=True)
rel = os.path.join(TQ, "released", taskq.safe(key2))
check("release records the time (released/<key>)", taskq.released_info(key2) is not None)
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
        tq("release", "--worker", worker, K103, own=True)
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
um = step(dict(key="D101_alpha/V_m/0", env="alt2", cmd="true", out="results/D101_alpha/V_m/0", done=["DONE"]))
rc, out = tq2("add", "--nice", "50", "--frozen-stdin", stdin=json.dumps(S.sendable(um)))
check("receive inserts a frozen step in priority order", rc == 0 and records(TQ2)[1]["order"] == 486301, out)
rc, out = tq2("set-nice", "--nice", "100", "D101_alpha/V_s/0")
ts = records(TQ2)
check("set-nice: reorders after the nice change", rc == 0 and "V_s" in ts[2]["key"] and ts[2]["nice"] == 100)
rc, out = tq2("set-nice", "--nice", "1", "D101_alpha/V_save/9")
check(f"set-nice: absent key exits {taskq.GONE}", rc == taskq.GONE)

UM = "D101_alpha/V_m/0"
SWK = "D101_alpha/V_s/0"


def skip_as(worker, key, why):
    """A worker that claimed key gives it up with --skip; the claim held before is put back."""
    store = taskq.qstore.FileStore(TQ2)
    prev = store.claim(key)
    if not store.claim_new(key, dict(worker=worker, host="h", since=time.time(), beat=time.time(), token="skip")):
        store.claim_put(key, dict(worker=worker, host="h", since=time.time(), beat=time.time(), token="skip"))
    rc = tq2("release", "--worker", worker, "--token", "skip", key, "--skip", why)[0]
    if prev:
        store.claim_new(key, prev)
    return rc


rc, out = tq2("take", "--worker", "res-host", UM)
assigned_lease = LeaseFixture(TQ2, UM)
assignment = assigned_lease.read()
check("take: a non-expiring assignment has only its site, token and start time", rc == 0 and out.startswith(UM)
      and set(assignment) == {"assigned", "token", "since"} and assignment["assigned"] == "res-host")
check("assigned tasks cannot be claimed by a worker", tq2("next", "--worker", "500", "--envs", ALL, "--exclude", SWK, "D116_gamma/V_save/4")[0] == 10)
check("take cannot renew by site name alone", tq2("take", "--worker", "res-host", UM)[0] == 10)
rc, _ = tq2("take", "--worker", "res-host", "--token", assignment["token"], UM)
rc2, _ = tq2("beat", "--worker", "res-host", "--token", assignment["token"], "--strict", UM)
check("take and beat with the original token leave the assignment unchanged", rc == rc2 == 0 and assigned_lease.read() == assignment)
rc, out = tq2("take", "--worker", "other", UM)
check("take on one assigned to someone else: cannot assign (exit code 10)", rc == 10)
rc, _ = tq2("take", "--worker", "other", "--from", "res-host", UM)
check("take has no --from (an assigned task cannot be reassigned in the queue): argument error", rc == 2)
with patch.object(taskq, "TQ", TQ2):
    check("unwanted: assigned to this executor and not stopped -> None; asked for another executor -> says who holds it",
          taskq.unwanted(UM, "res-host") is None and taskq.unwanted(UM, "other") == "claimed by res-host")
    tq2("stop", "--why", "test", UM)
    check("unwanted: stopped in the queue -> says so, even while the claim is kept", (taskq.unwanted(UM, "res-host") or "").startswith("stopped ("))
    tq2("resume", UM)
    check("unwanted: stop undone -> None again; a task nobody claims -> no longer claimed",
          taskq.unwanted(UM, "res-host") is None and taskq.unwanted(SWK, "res-host") == "no longer claimed")
tq2("release", "--worker", "res-host", UM)
check("a tokenless release cannot clear an assignment", assigned_lease.read() == assignment)
tq2("release", "--worker", "res-host", "--token", assignment["token"], UM)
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
s2 = C.json_frame(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV2, capture_output=True, text=True).stdout)
row = next(t for t in s2["tasks"] if t["key"] == UM)
rc = skip_as("res-host", SWK, "training job 5 Failed (1)")
s3 = C.json_frame(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV2, capture_output=True, text=True).stdout)
row3 = next(t for t in s3["tasks"] if t["key"] == SWK)
check("release --skip: recorded in skips/, not a failure; status --json has skipped_by and the 24-hour count",
      rc == 0 and row3["skipped_by"] == ["res-host"] and row3["failures"] == 0
      and s3["recent_skips"] == {"res-host": 1} and not os.path.exists(os.path.join(TQ2, "failtail", taskq.safe(SWK))))
check("status --json has worker, host, beat", row["worker"] == "501" and "host" in row and row["beat"])

# the way workers call it (the arguments consume.py passes) does not change: a running worker calls the repo's taskq.py every time
rc, out = tq2("next", "--worker", "503", "--envs", ALL, "--free-slots", "2", "--patience-until", str(time.time() + 1200))
check("worker: next with --free-slots / --patience-until, exit code 10 when nothing can be claimed", rc == 10)
rc, _ = tq2("beat", "--worker", "502", "D101_alpha/V_s/0", own=True)
check("worker: beat exits 0", rc == 0)
rc, _ = tq2("release", "--worker", "502", "D101_alpha/V_s/0", own=True)
check("worker: release exits 0 and deletes the record", rc == 0 and not os.path.exists(os.path.join(TQ2, "claims", taskq.safe("D101_alpha/V_s/0"))))
rc, _ = tq2("release", "--worker", "501", UM, "--failed", "exit code 1", own=True)
check("worker: release --failed records a failure", rc == 0 and os.path.exists(os.path.join(TQ2, "failtail", taskq.safe(UM))))
rc, out = tq2("next", "--worker", "504", "--envs", ALL, "--exclude", UM)
check("a task skipped by res-host (skips/) is still claimed by Slurm jobs", rc == 0 and out.startswith(SWK))
skip_as("other-host", SWK, "does not fit")


def skipped_by(k):
    s = C.json_frame(subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "status", "--json"], env=ENV2,
                                       capture_output=True, text=True).stdout)
    return next(t for t in s["tasks"] if t["key"] == k)["skipped_by"]


sk0 = skipped_by(SWK)
rc1, out1 = tq2("retry", SWK)
check("retry: removes every skip record of the key and deletes the record file",
      sorted(sk0) == ["other-host", "res-host"] and rc1 == 0 and "2 skip(s)" in out1 and skipped_by(SWK) == []
      and not os.path.exists(os.path.join(TQ2, "skips", taskq.safe(SWK))))
TQ1, taskq.TQ = taskq.TQ, TQ2
skip_as("site-a", SWK, "A: does not fit")
skip_as("site-b", SWK, "does not fit")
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
rc, out = tq2("beat", "--worker", "504", "--strict", SWK, own=True)
check("beat --strict: the claim is its own, exit code 0", rc == 0 and out == "")
rc, out = tq2("beat", "--worker", "999", "--strict", SWK, "gone/x/0", own=True)
check("beat --strict: claims are someone else's or gone -> exit code 13, prints those keys", rc == 13 and out.split("\n") == [SWK, "gone/x/0"])
os.makedirs(os.path.join(TQ2, "claims", taskq.safe("gone/x/0")))
rc, out = tq2("beat", "--worker", "999", "--strict", "gone/x/0", own=True)
check("beat --strict: claim dir exists but the record is unreadable, so renewal is unconfirmed (not lost)", rc == taskq.REFUSED)
os.rmdir(os.path.join(TQ2, "claims", taskq.safe("gone/x/0")))
os.makedirs(os.path.join(TQ2, "lock"))
open(os.path.join(TQ2, "lock", "owner"), "w").write(f"{socket.gethostname()}\t{os.getpid()}\tx\n")
t0 = time.time()
rc, _ = tq2("release", "--worker", "504", "--lock-wait", "1", SWK, own=True)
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

TQ3 = os.path.join(T, "taskq3")
ENV3 = dict(ENV, TASKQ_DIR=TQ3)


tq3 = runner(ENV3, "split")


os.makedirs(TQ3)
open(os.path.join(TQ3, "tasks.jsonl"), "w").close()
def receive_cpu(nice, *kv):
    try:
        spec = S.sendable(step(parse_kv(kv)))
    except S.SpecError as exc:
        return 2, "", str(exc)
    return tq3("add", "--nice", nice, "--frozen-stdin", stdin=json.dumps(spec))


# device=cpu tasks go only to CPU workers (--device cpu); without --device (GPU workers, older running workers) they are not claimed
receive_cpu("-200", "key=toy/c", "cmd=true", "env=base", "out=toy/c", 'done=["DONE"]', "device=cpu")
rc, out, _ = tq3("next", "--worker", "712", "--envs", "base")
check("next: without --device (GPU worker), device=cpu tasks are not claimed even when first", rc != 0 or not out.startswith("toy/c"))
if rc == 0:
    tq3("release", "--worker", "712", out.splitlines()[0], own=True)
rc, out, _ = tq3("next", "--worker", "713", "--envs", "base", "--device", "cpu")
check("next --device cpu: claims only device=cpu", rc == 0 and out.startswith("toy/c\n") and '"device":"cpu"' in out)
rc, out, _ = tq3("next", "--worker", "714", "--envs", "base", "--device", "cpu")
check("next --device cpu: no other CPU-only task -> 10", rc == 10)
rc, out, _ = receive_cpu("-200", "key=toy/e", "cmd=true", 'env=["base","stats"]', "out=toy/e",
                 'done=["DONE"]', "device=cpu")
check("add: env can be a list of several envs", rc == 0 and "env base,stats" in out)
rc, out, _ = tq3("next", "--worker", "715", "--envs", "base", "--device", "cpu")
check("next: an env in the list that is not ready -> not claimed", rc == 10)
rc, out, _ = tq3("next", "--worker", "715", "--envs", "base,stats", "--device", "cpu")
check("next: all envs in the list are ready -> claimed", rc == 0 and out.startswith("toy/e\n"))
rc, out, _ = tq3("status")
check("status: an env list shows as a,b", rc == 0 and "base,stats" in out)
rc, out, _ = receive_cpu("-200", "key=toy/ne", "cmd=true", "env=[]", "out=toy/ne", 'done=["DONE"]', "device=cpu")
rc, out, _ = tq3("next", "--worker", "716", "--envs", "", "--device", "cpu")
check("next: a task without env is claimed by a worker with no env ready", rc == 0 and out.startswith("toy/ne\n"))

for done in ("[]", '["DONE"]'):
    rc, out, _ = receive_cpu("-200", "key=toy/csv", "cmd=true",
                     "env=base,stats", "out=toy/csv", "done=" + done, "device=cpu")
    check("add: a runnable command must declare at least one done marker", (rc == 0) == (done != "[]"))
rc, out, _ = tq3("show", "--json", "toy/csv")
check("show: a new command has no task backup policy",
      rc == 0 and "archive" not in json.loads(out))
rc, out, _ = tq3("next", "--worker", "717", "--envs", "base,stats", "--device", "cpu")
check("next: a worker with both envs claims the command", rc == 0 and out.startswith("toy/csv\n"))

# do not claim when the main data dir cannot be read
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
check("half claim: take can also take an expired one", rc == 0 and ci5["token"] and ci5["assigned"] == "res-host")
check("writing info leaves no temp file", os.listdir(half) == ["info"])

# ---------------- remove (delete steps queued on a stopped Slurm machine and do them elsewhere) ----------------
TQ6, D6 = os.path.join(T, "taskq6"), os.path.join(T, "data6")
kt = "D121_x/V_save/4"
os.makedirs(os.path.join(TQ6), exist_ok=True)
part(*kt.split("/"))


def cmdtask(order, key, device="gpu"):
    return sample_row(dict(key=key, cmd="true", env="base", out=f"out/{key}", done=[".done"], device=device), order, -100)


rows = [dict(cmdtask(1, kt), nice=0),
        cmdtask(2, "infer/x/frag_4"), cmdtask(3, "eval/x/frag_4", "cpu")]
with open(os.path.join(TQ6, "tasks.jsonl"), "w") as f:
    f.writelines(json.dumps(r) + "\n" for r in rows)


ENV6 = dict(ENV, TASKQ_DIR=TQ6, TASKQ_DATA=DATA)
tq6 = runner(ENV6)


rc, out = tq6("remove", "nosuch/key")
check("remove: an absent key exits 4", rc == taskq.GONE and "not in queue" in out)
rows2 = rows + [cmdtask(5, "free/z", "cpu")]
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
r7 = [dict(cmdtask(1, kt7), nice=0),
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
ci7["since"] = time.time() - 30 * 86400
json.dump(ci7, open(os.path.join(TQ7, "claims", taskq.safe(kt7), "info"), "w"))
s7 = status(ENV7, rows=True)
check("take: assigned tasks do not expire (assigned 30 days ago still claimed)", rc == 0 and s7[kt7]["state"] == "claimed" and "ttl" not in ci7
      and s7[kt7]["assigned"] == "slurm-login" and not any(s7[kt7][field] for field in ("worker", "host", "beat")))
assignment_file = os.path.join(TQ7, "claims", taskq.safe(kt7), "info")
write_json(assignment_file, dict(ci7, token=None))
check("an assignment with no token blocks relay actions", status(ENV7, rows=True)[kt7]["control_error"])
write_json(assignment_file, ci7)
rc, out = tq7("take", "--worker", "slurm-login", "--token", ci7["token"], kt7)
check("take: assigning one already its own succeeds again", rc == 0)
rc, out = tq7("take", "--worker", "res-host", kt7)
check("take: cannot assign one assigned to someone else", rc == 10)
rc, out = tq7("next", "--worker", "960", "--envs", ALL)
check("workers do not claim tasks assigned in the hub queue", rc == 10)
rc, out = tq7("remove", kt7, "infer/x/frag_3")
check("remove: an assigned task is not removed, says stop first", rc == taskq.REFUSED and "stop it first" in out)
rc, out = tq7("stop", kt7)
check("stop: an assigned task says the hub stops it at its next pass", rc == 0 and "assigned to slurm-login" in out)
rc, out = tq7("take", "--worker", "slurm-login", "--token", ci7["token"], kt7)  # stopped: even its current holder cannot claim it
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
rc1, _ = tqe("missing", "--worker", "999", "--why", "x", kt7, own=True)
rc2, _ = tqe("missing", "--worker", "963", "--why", "job 963 checked before starting", kt7, own=True)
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
    return tqf("add", "--nice", nice, "--frozen-stdin", stdin=json.dumps(S.sendable(step(t))))


sheet = dict(key="guest/alice/toy", env="base", cmd="python3 train.py --data {data}/guest/alice/in --out {data}/guest/alice/toy",
             out="guest/alice/toy", done=["DONE"], progress="progress_json",
             res=dict(mem="32G"))
rc, out, _ = addc(sheet)
tf = records(TQF)
check("add --recipe command: a command task with its params", rc == 0 and len(tf) == 1 and tf[0]["key"] == "guest/alice/toy"
      and tf[0]["recipe"] == "ws" and tf[0]["nice"] == 40)
sf = S.from_sent(tf[0]["spec"])
check("add --recipe command: res goes into the spec", sf["inputs"] == []
      and sf["res"] == dict(mem="32G") and sf["device"] == "gpu" and sf["params"]["res"] == sheet["res"])
for k in ("b", "c"):
    addc(dict(sheet, key=f"guest/alice/{k}", out=f"guest/alice/{k}"), nice="7")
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
          rc == 0 and C.json_frame(out)["unreadable_rows"] == 1)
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
rc, _ = tqr("take", "--worker", "A", "--token", ci["token"], kc)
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


def tree(d):
    out = {}
    for dp, dirs, files in os.walk(d):
        dirs[:] = [x for x in dirs if x != taskq.proto.QUEUE["lock"]]
        for f in files:
            with open(os.path.join(dp, f), "rb") as fh:
                out[os.path.relpath(os.path.join(dp, f), d)] = fh.read()
    return out


TQL = os.path.join(T, "taskql")
os.makedirs(TQL)
kl = "r/lease"
with open(os.path.join(TQL, "tasks.jsonl"), "w") as f:
    f.write(json.dumps(cmdtask(1, kl)) + "\n")
tql = runner(dict(ENV, TASKQ_DIR=TQL))
lease_l = LeaseFixture(TQL, kl)
rc, out = tql("next", "--worker", "W", "--envs", ALL)
t1 = out.splitlines()[-1] if rc == 0 else None
lease_l.age(1800)
rc2, out2 = tql("next", "--worker", "W", "--envs", ALL)
t2 = out2.splitlines()[-1] if rc2 == 0 else None
check("same worker name, same task: two leases T1 then T2", rc == rc2 == 0 and t1 and t2 and t1 != t2 and lease_l.read()["token"] == t2)
lease_l.age(600)
before = tree(TQL)
attempts = [("T1", ["--worker", "W", "--token", t1]), ("no token", ["--worker", "W"]), ("empty token", ["--worker", "W", "--token", ""]),
            ("wrong token", ["--worker", "W", "--token", "not-" + t2]), ("other worker", ["--worker", "V", "--token", t2])]
ops = [("beat", ["--strict"]), ("beat", []), ("release", []), ("release", ["--failed", "late"]), ("release", ["--skip", "no fit"]),
       ("missing", ["--why", "gone"])]
for name, who in attempts:
    for op, extra in ops:
        rc, out = tql(op, *who, *extra, kl)
        refused = rc == taskq.REFUSED if name in ("no token", "empty token") else True
        check(f"{name} {op} {' '.join(extra)}: no side effect on T2" + (", refused" if name in ("no token", "empty token") else ""),
              refused and tree(TQL) == before, (rc, out))
rc0, _ = tql("beat", "--worker", "W", "--token", "-", "--strict", kl, stdin=t1 + "\n")
rc, _ = tql("beat", "--worker", "W", "--token", "-", "--strict", kl, stdin=t2 + "\n")
check("--token - reads the token from stdin, off the process list: T1 there is lost, T2 renews",
      rc0 == taskq.LOST and rc == 0 and time.time() - lease_l.read()["beat"] < 10, (rc0, rc))
rc, _ = tql("release", "--worker", "W", "--token", t2, "--failed", "this round failed", kl)
after = tree(TQL)
rc2, _ = tql("release", "--worker", "W", "--token", t2, "--failed", "this round failed", kl)
check("T2 releases once; a replay after a lost reply records nothing more",
      rc == rc2 == 0 and not lease_l.exists() and os.path.exists(os.path.join(TQL, "failtail", taskq.safe(kl))) and tree(TQL) == after)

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
    rel = taskq.released_info("r/rel")[0]
    at = time.time() - 30
    f_r = dict(done=False, log_age=at - (rel - 1), out_age=None, ran=True, tag_age={}, at=at)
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
          and rows_l[0]["worker_held"] is rows_f[0]["worker_held"] is False
          and all(set(r) == set(taskq.read_tasks()[0]) | lean_fields | ({"worker_held"} if r["state"] == "done" else set())
                  for r in rows_l[:1] + rows_l[2:])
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

    def requeue_during_check(tasks):
        observed = real_facts(tasks)
        taskq.write_tasks([dict(t, added=time.time()) for t in tasks])
        return observed

    with patch.object(taskq, "facts", requeue_during_check):
        args = argparse.Namespace(key=many[3]["key"], exclude=[], worker="W9", free_slots=1, patience_until=0)
        taskq.write_tasks([many[3]])
        rc_c, _ = taskq._claim(args, lambda t: t["key"])
        rc_take = taskq.cmd_take(args)
    check("after a key is removed and requeued, old file checks cannot authorize either kind of claim",
          rc_c == rc_take == taskq.NOTHING and taskq.claim_info(args.key) is None)
finally:
    taskq.TQ = tq_orig

# ---------------- executor queues store specs resolved by the hub (add --frozen-stdin, next gives --spec) ----------------
TQS = os.path.join(T, "taskq_spec")
ENVS_ = dict(ENV, TASKQ_DIR=TQS)
os.makedirs(TQS)
open(os.path.join(TQS, "tasks.jsonl"), "w").close()


tqs = runner(ENVS_, "split")


sp_a = S.sendable(step(parse_kv(["key=sp/a", "cmd=python3 -c 1", "env=stats", "out=sp/a", 'done=["DONE|ALT"]'])))
sp_b = S.sendable(step(dict(key="D101_alpha/V_save/2", cmd="true", out="results/x", done="DONE", env="base")))
rc, out, _ = tqs("add", "--nice", "3", "--frozen-stdin", stdin=json.dumps([sp_a, sp_b]))
ts = {t["key"]: t for t in records(TQS)}
check("add --frozen-stdin: records the spec, keeps recipe and params too (workers still on an old bundle can claim it)",
      rc == 0 and set(ts) == {"sp/a", sp_b["key"]} and ts["sp/a"]["spec"]["cmd"] == "python3 -c 1"
      and ts["sp/a"]["recipe"] == "ws" and ts["sp/a"]["params"]["key"] == "sp/a")
check("sendable: drops fields that only mean something on the hub", not set(S.SENT_DROP) & set(sp_a))
nop = dict(ENVS_, TASKQ_PLUGINS=os.path.join(T, "no_plugins"))  # no recipe or experiment table plugins there
os.makedirs(nop["TASKQ_PLUGINS"], exist_ok=True)
rc, out, err = tqs("next", "--worker", "s1", "--envs", "stats", env=dict(nop, TASKQ_ALLOC_END=str(int(time.time() + 30000))))
lines = out.splitlines()
check("next: a task with a spec gives run_task.sh --spec <JSON>, without looking up the recipe", rc == 0 and lines[0] == "sp/a" and lines[1].startswith("--spec ")
      and json.loads(__import__("shlex").split(lines[1])[1])["key"] == "sp/a")
rc, sh, err = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", json.dumps(sp_a)], env=nop,
                             capture_output=True, text=True).returncode, None, None
r1 = subprocess.run([sys.executable, os.path.join(HERE, "spec.py"), "shell", "--spec", json.dumps(sp_b)], env=nop, capture_output=True, text=True)
check("executor can read a frozen spec without plugins", rc == 0 and r1.returncode == 0 and "TASK_KEY=" in r1.stdout)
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
rc, out, err = tqs("add", "--nice", "3", "--frozen-stdin", stdin=json.dumps(sp_a2))
check("a conflicting delivery cannot change even a completed definition or its priority",
      rc == taskq.REFUSED and "different frozen definition" in err and {t["key"]: t for t in records(TQS)} == ts)
rc, out, err = tqs("add", "--nice", "3", "--frozen-stdin", "--verify-only",
                   stdin=json.dumps([sp_a, S.sendable(step(dict(key="gone/x", cmd="true", env="stats", out="gone/x", done="D")))]))
check("verification confirms identical definitions without creating missing ones",
      rc == taskq.REFUSED and "exists, skipped: sp/a" in out and "not in queue" in err and {t["key"]: t for t in records(TQS)} == ts)
rc, out, _ = tqs("show", "sp/a")
check("show: a task with a spec shows run_task.sh --spec", rc == 0 and "run_task.sh --spec" in out)

# ---------------- remove checks claims and deletes records too; bad spec; --verify-only; late release ----------------
TQX = os.path.join(T, "taskq_x")
os.makedirs(TQX)
open(os.path.join(TQX, "tasks.jsonl"), "w").close()


ENVX = dict(ENV, TASKQ_DIR=TQX, TASKQ_DATA=DATA)
tqx = runner(ENVX)


def cspec(key, **kw):
    return S.sendable(step(dict(key=key, cmd="true", env="stats", out=f"x/{key}", done="DONE", **kw)))


def xp(sub, key):
    return os.path.join(TQX, sub, taskq.safe(key))


xa, xb = cspec("x/a"), cspec("x/b")
tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps([xa, xb]))
rc, out = tqx("next", "--worker", "w1", "--envs", "stats")
tok = out.splitlines()[-1]
tqx("stop", "x/a")
rc2, out2 = tqx("remove", "x/a")
check("remove: stopped but a worker still holds it -> not removed (exit code 3), claim stays", rc == 0 and out.startswith("x/a\n") and rc2 == taskq.REFUSED
      and os.path.isdir(xp("claims", "x/a")) and (held_row := status(ENVX, rows=True)["x/a"])["state"] == "stopped"
      and taskq.proto.worker_holds(held_row, time.time()))
os.makedirs(os.path.join(DATA, "x/x/a"), exist_ok=True)
open(os.path.join(DATA, "x/x/a", "DONE"), "w").close()
rc, out = tqx("remove", "x/a")
check("remove: done files complete but a worker still holds it (still writing results) -> not removed", rc == taskq.REFUSED
      and (held_row := status(ENVX, rows=True)["x/a"])["state"] == "done" and taskq.proto.worker_holds(held_row, time.time()))
os.remove(os.path.join(xp("claims", "x/a"), "info"))
held_row = status(ENVX, rows=True)["x/a"]
check("a fresh incomplete lease protects a completed copy without a known worker",
      held_row["worker"] is None and taskq.proto.worker_holds(held_row, time.time()))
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
tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps(xb))
check("remove: deletes the failure, stop, missing-input, release, skip records and the stale claim; adding it back is a new task (free)", rc == 0 and not left
      and status(ENVX, rows=True)["x/b"]["state"] == "free" and status(ENVX, rows=True)["x/b"]["failures"] == 0)
for field, raw in (("done", dict(cspec("x/d"), done=5)), ("res", dict(cspec("x/e"), res="abc")), ("vars", dict(cspec("x/e"), vars=["A=1"])),
                   ("JSON", None), ("bad task name", dict(cspec("x/g"), key="x/g\nx/h"))):
    rc, out = tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps(raw) if raw else "{oops")
    check(f"invalid spec on stdin: {field}", rc == 2 and field in out, (rc,out))
for name, target in (("..", "x/x/g"), ("--help", "x/x/g"), ("x/g", "/etc/x")):
    rc, out = tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps(dict(cspec("x/g"), key=name, out=target)))
    check(f"bad task name or output: {name}, {target}", rc == 2 and "bad" in out, (rc,out))
check("bad specs leave the queue readable and unchanged", tqx("status")[0] == 0
      and not any(k.startswith(("x/d", "x/e", "x/g", "-", "..")) for k in status(ENVX)))
with open(os.path.join(TQX, "tasks.jsonl"), "a") as f:
    f.write(json.dumps(dict(order=99, nice=-5, key="x/f", exp=None, recipe="command", params={}, spec=dict(cspec("x/f"), done=5))) + "\n")
rc, out = tqx("status")
rc2, out2 = tqx("next", "--worker", "w2", "--envs", "stats")
check("one bad spec in the queue: status works and shows bad; next skips it and claims another", rc == 0 and "x/f" in out and "bad" in out
      and rc2 == 0 and out2.startswith("x/b\n"))

before = records(TQX)
worker_lease = LeaseFixture(TQX, "x/b").read()
rc, out = tqx("add", "--nice", "0", "--frozen-stdin", "--verify-only",
              stdin=json.dumps([dict(xb, out="x/new"), dict(cspec("x/h"), done=5), cspec("x/zz"), xa]))
check("verify-only reports unreadable, missing and mismatching steps individually and confirms exact matches",
      rc == 2 and "cannot verify: x/h" in out and "cannot verify: x/zz: not in queue" in out
      and "exists, skipped: x/a" in out and "cannot verify: x/b: different frozen definition" in out and records(TQX) == before)
rc, out = tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps([cspec("x/extra"), dict(xb, out="x/new")]))
check("a conflict rejects the entire delivery", rc == taskq.REFUSED and "different frozen definition" in out
      and "added:" not in out and records(TQX) == before)
rc, out = tqx("add", "--nice", "0", "--frozen-stdin", "--verify-only", stdin=json.dumps([cspec("x/zz")]))
check("verification of only absent specs is not reported successful", rc == taskq.REFUSED and "not in queue" in out)
rc, out = tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps([cspec("x/conflicting"), dict(cspec("x/conflicting"), cmd="echo alternate")]))
check("same-name conflicting input specs cannot silently replace each other",
      rc == 2 and "conflicting definitions" in out and "x/conflicting" not in status(ENVX))
rc, out = tqx("add", "--nice", "0", "--frozen-stdin", "--verify-only", stdin=json.dumps([dict(xb, key=[]), xa]))
check("malformed key values do not prevent independent verification", rc == 2 and "invalid entry" in out and "exists, skipped: x/a" in out)
rc, out = tqx("add", "--nice", "0", "--frozen-stdin", "--verify-only", stdin=json.dumps([dict(xb, cmd="python3 -c 8")]))
check("a running command cannot change even with the same output and done markers",
      rc == taskq.REFUSED and records(TQX) == before and LeaseFixture(TQX, "x/b").read() == worker_lease)

# ---------------- next --log-tag (res-host's part log name is not the worker name), status --json, proto.claim_alive ----------------
import proto  # noqa: E402
import qstore  # noqa: E402
TQL = os.path.join(T, "taskq_l")
os.makedirs(TQL)
open(os.path.join(TQL, "tasks.jsonl"), "w").close()


ENVL = dict(ENV, TASKQ_DIR=TQL, TASKQ_DATA=DATA)
tql = runner(ENVL)


tql("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps([cspec("l/a"), cspec("l/b")]))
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
for call in ("listdir", "path.getmtime"):
    with patch("os." + call, side_effect=PermissionError("unreadable log")):
        held = taskq.claim_state("l/a", None, dict(ia, beat=old_t))
        check(f"cannot take over on a failed {call} of the current log", held[0] == "claimed")
conf = qstore.FileStore(TQL)
with patch.object(taskq, "TQ", TQL), patch.object(taskq, "_DB", None), patch.object(taskq, "write_fail_tail", return_value=False):
    rc, out, err = fixture.capture(taskq.main, ["release", "--worker", "site-res", "--token", ia["token"],
                                             "--failed", "fixture failure", "l/a"])
check("a failed settlement write does not silently release a task",
      rc != 0 and "could not save failed run" in err and conf.claim("l/a")["token"] == ia["token"])
tql("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps([cspec("l/blocked")]))
for kind, payload in [("stopped", b"\xff"), ("inputs", b"\xff"), ("failtail", b"\xff"),
                      ("inputs", b"nan\tW\tbroken"), ("failtail", b"{}"), ("failtail", b'{"lines":[false]}'),
                      ("stopped", b"@oops")]:
    directory = os.path.join(TQL, proto.QUEUE[kind])
    os.makedirs(directory, exist_ok=True)
    mark = os.path.join(directory, taskq.safe("l/blocked"))
    with open(mark, "wb") as m:
        m.write(payload)
    rc, _ = tql("next", "--worker", "fixture", "--envs", "stats", "--exclude", "l/a", "l/b")
    blocked = status(ENVL, rows=True)["l/blocked"]
    check(f"unreadable {kind} ({payload!r}) blocks claims and is visible in status",
          rc == proto.EXIT["paused"] and conf.claim("l/blocked") is None and blocked["state"] == "bad" and blocked["control_error"])
    os.remove(mark)
rc, _ = tql("next", "--worker", "fixture", "--envs", "stats", "--exclude", "l/a", "l/b")
check("an absent control record does not block an otherwise eligible task", rc == 0)
tql("release", "--worker", "fixture", "l/blocked", own=True)
tql("remove", "l/blocked")
rc, out = tql("status", "--json")
lines = out.splitlines()
js = C.json_frame(out)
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

# one that ran here (has a part log) and was released is claimed first within its nice; ones that failed are not moved up; a/b's log does not count for a/b/c
def sspec(key):
    return S.sendable(step(dict(key=key, cmd="true", env="stats", out=f"s/{key}", done="DONE")))


tqp("add", "--nice", "80", "--frozen-stdin", stdin=json.dumps([sspec("s/new"), sspec("s/half"), sspec("s/bad"), sspec("s/half/sub")]))
LOGS = os.path.join(DATA, "logs/tasks")
os.makedirs(LOGS, exist_ok=True)


# Set the log timestamp explicitly. File creation can use a clock tick just before submission.
def slog(k, age=0):
    f = os.path.join(LOGS, k.replace("/", "__") + "__host-1107_part1.log")
    open(f, "a").close()
    os.utime(f, (time.time() - age, time.time() - age))


for k in ("s/half", "s/bad"):
    slog(k)
os.makedirs(os.path.join(TQP, "failtail"), exist_ok=True)
write_json(os.path.join(TQP, "failtail", "s__bad"), dict(time="2026-11-07 10:00:00", job="p0", lines=[], why="exit code 1"))
got = [tqp("next", "--worker", f"s{i}", "--envs", "stats")[1].split("\n")[0] for i in range(4)]
check("next: steps that ran and were released are claimed first within their nice; ones with only a sub-key log follow add order; failed ones are not claimed",
      got[:3] == ["s/half", "s/new", "s/half/sub"] and "s/bad" not in got, got)

# a redone task: logs from before it was added do not count as half-done; ones written after it was added do. Release records the reason; a missing-input release is not moved up
tqp("add", "--nice", "70", "--frozen-stdin", stdin=json.dumps([sspec("r/old"), sspec("r/new")]))
rec = {t["key"]: t for t in records(TQP)}
slog("r/old", age=3600)
slog("r/new")
check("add: a new task records when it was added (added)", all(abs(rec[k].get("added", 0) - time.time()) < 60 for k in ("r/old", "r/new")))
got = [tqp("next", "--worker", f"r{i}", "--envs", "stats")[1].split("\n")[0] for i in range(2)]
check("next: a redone task (log older than added) is not moved up; one run after it was added is", got == ["r/new", "r/old"])
who = {k: f"r{i}" for i, k in enumerate(got)}
tqp("release", "--worker", who.get("r/new", "r0"), "r/new", own=True)
tqp("release", "--worker", who.get("r/old", "r1"), "--failed", "exit code 1", "r/old", own=True)


def rel(k):
    try:
        return open(os.path.join(TQP, "released", taskq.safe(k))).read().split()
    except OSError:
        return []


check("release: released/<key> records the reason (normal release back, failure failed)",
      rel("r/new")[2:] == ["back"] and rel("r/old")[2:] == ["failed"])
tqp("add", "--nice", "60", "--frozen-stdin", stdin=json.dumps([sspec("m/plain"), sspec("m/miss")]))
rc, out = tqp("next", "--worker", "m0", "--envs", "stats")
rc2, out2 = tqp("next", "--worker", "m1", "--envs", "stats")
slog("m/miss")
tqp("missing", "--worker", "m1", "--why", "missing x", "m/miss", own=True)
tqp("release", "--worker", "m0", "m/plain", own=True)
tqp("input-ok", "m/miss")
got = [tqp("next", "--worker", f"m{i}", "--envs", "stats")[1].split("\n")[0] for i in (2, 3)]
check("missing: records reason missing; a missing-input release (with a log) is not half-done, so add order holds",
      out.startswith("m/plain\n") and out2.startswith("m/miss\n") and rel("m/miss")[2:] == ["missing"] and got == ["m/plain", "m/miss"])
tq_orig, taskq.TQ = taskq.TQ, TQP
ri = taskq.released_info("r/new")
check("released_info: (time, worker, reason)",
      ri is not None and ri[1] == who.get("r/new", "r0") and ri[2] == "back"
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
    rc, out = hub_main("nice", "-n", "-3", "D1_a/V_s/0", "D1_a/V_s/1", "D1_a/V_s/2")
    check("set-nice -n on the hub: prints the hub change and that the next pass would set it on the assigned executor; changes nothing",
          rc == 0 and nices() == {"D1_a/V_s/0": 5, "D1_a/V_s/1": 5, "D1_a/V_s/2": 5}
          and "would set D1_a/V_s/1: 5 -> -3" in out and "D1_a/V_s/0: assigned to site-slurm2; the hub would set it there at its next pass" in out)
    rc, out = hub_main("nice", "-3", "D1_a/V_s/0", "D1_a/V_s/1")
    check("set-nice on the hub: hub nice changed, no executor contacted; the line about the next pass only for the key assigned to an executor",
          rc == 0 and nices() == {"D1_a/V_s/0": -3, "D1_a/V_s/1": -3, "D1_a/V_s/2": 5}
          and "D1_a/V_s/0: assigned to site-slurm2; the hub sets it there at its next pass" in out and out.count("assigned to") == 1)
    taskq.write_fail_tail("D1_a/V_s/0", dict(time=time.strftime("%F %T"), occurred=time.time(), job="w1", lines=["x"], machine="site-slurm2"))
    rc, out = hub_main("retry", "D1_a/V_s/0", "D1_a/V_s/1")
    check("retry on the hub: the hub's failure record removed, no executor contacted; the next pass clears it on the assigned executor",
          rc == 0 and taskq.fail_tail("D1_a/V_s/0") is None and "D1_a/V_s/0: removed the failure record" in out
          and "D1_a/V_s/0: the hub clears the failure recorded on site-slurm2 at its next pass" in out
          and "D1_a/V_s/0: automatic retries count from now" in out and "D1_a/V_s/1: automatic retries count from now" in out
          and out.count("site-slurm2") == 1)
    rc, out = hub_main("retry", "D1_a/V_s/0")
    check("retry without a Hub copy of the executor failure promises nothing there",
          rc == 0 and "D1_a/V_s/0: nothing recorded here" in out and "clears the failure" not in out
          and "no failure from there on the hub; nothing is cleared there" in out and "retry D1_a/V_s/0 again" not in out)
    taskq.here = lambda: "site-slurm2"
    rc, out = hub_main("nice", "4", "D1_a/V_s/0")
    check("set-nice in an executor queue (not the hub): only the local queue", rc == 0 and nices()["D1_a/V_s/0"] == 4 and "assigned to" not in out)

now = time.time()
check("a failure's time is its exact executor time, never the receiving machine's reading of its local timestamp",
      taskq.failure_epoch(dict(time="1980-01-01 00:00:00", occurred=now)) == now
      and taskq.failure_epoch(dict(time="1980-01-01 00:00:00")) is None)
# a failure keeps the end of its part log (failtail/<key>): release --failed reads the claim's part log (its log tag), the hub copies it
proto, X_NOQ = taskq.proto, taskq.X["no_queue"]
tqx("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps([cspec("x/t1"), cspec("x/t2")]))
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
oom = dict(ft, machine="site-slurm2")
with patch.object(taskq.cfg, "on_executor", return_value=False):
    check("retry_at: an automatic retry is promised only while the task is still assigned to the executor it failed on",
          list(taskq.retry_at("x/t1", oom, "site-slurm2", {})) == ["site-slurm2"]
          and taskq.retry_at("x/t1", oom, "site-res", {}) == {} and taskq.retry_at("x/t1", oom, None, {}) == {})
with patch.object(taskq, "TQ", TQX):
    store, reads = taskq.ST(), Counter()
    real_get = store.get

    def racing_get(kind, key, **kw):
        reads[kind, key] += 1
        body = real_get(kind, key, **kw)
        if kind == "failtail" and key == "x/t1":
            store.drop("failtail", key)
        return body
    t1 = [t for t in taskq.read_tasks() if t["key"] == "x/t1"]
    with patch.object(taskq, "ST", lambda: store), patch.object(store, "get", racing_get):
        row = taskq.status_rows(t1, full=None)[0]
    check("status_rows reads each control record once: a retry clearing the failure meanwhile cannot mix two observations",
          reads["failtail", "x/t1"] == 1 and reads["inputs", "x/t1"] == 1
          and row["state"] == "failed" and row["failures"] == 1 and row["fail_tail"]["lines"] == ft["lines"] and not row["progress"])
with patch.object(taskq, "TQ", TQX):
    saved = taskq.ST().get("failtail", "x/t1")
    taskq.ST().put("stopped", "x/t1", "2026-12-23 10:00:00\tuser\n")
    taskq.ST().put("failtail", "x/t1", "{")
    ran = {"done": False, "ran": True, "log_age": None, "at": time.time()}
    stopped_state = taskq.state(t1[0], ran, ci=None)[0]
    no_progress = not taskq.has_progress(t1[0], ran)
    resumed = taskq._executor_edit("resume", "x/t1", added=t1[0]["added"], stopped="2026-12-23 10:00:00 user")["status"]
    blocked = taskq.state(t1[0], ran, ci=None)
    taskq.ST().drop("stopped", "x/t1")
    if saved is None:
        taskq.ST().drop("failtail", "x/t1")
    else:
        taskq.ST().put("failtail", "x/t1", saved)
check("a stopped task with a torn failure record stays stopped and counts no progress; its stop can be undone, and the torn"
      " record then blocks it as unreadable instead of making it runnable",
      stopped_state == "stopped" and no_progress and resumed == "ok" and blocked == (proto.S_BAD, taskq.CONTROL_ERROR))
rc, _ = tqx("remove", "x/t1", "x/t2")
check("remove deletes failtail too", rc == 0 and not os.path.exists(xp("failtail", "x/t1")) and not os.path.exists(xp("failtail", "x/t2")))

# hub queue edits inside a task's command (TASKQ_TASK) on an executor (TASKQ_ROOT): refused instead of going to the executor's own queue
XR = os.path.join(T, "xroot")
os.makedirs(os.path.join(XR, proto.ROOT["queue"]))
open(os.path.join(XR, proto.ROOT["queue"], "tasks.jsonl"), "w").close()
HS = os.path.join(T, "hubstate")
os.makedirs(HS)
HDB = qstore.DbStore(os.path.join(HS, proto.DB))
HDB.conn()
base = {k: v for k, v in ENV.items() if k not in ("TASKQ_DIR", "TASKQ_STATE", "TASKQ_ROOT", "TASKQ_TASK")}
base.update(TASKQ_FORMAT_ANY="1", TASKQ_DATA=DATA)


tqh = runner(base)


def keys_in(q):
    return {t["key"] for t in records(q)}


XQ = os.path.join(XR, proto.ROOT["queue"])
in_task = dict(TASKQ_ROOT=XR, TASKQ_TASK="j2/job", TASKQ_MACHINE="site-slurm2")
rc, out = tqh("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps(cspec("x/h1")), env=in_task)
rcs = [tqh(*c, env=in_task)[0] for c in (("rm", "x/h1"), ("stop", "x/h1"), ("resume", "x/h1"), ("nice", "1", "x/h1"),
                                     ("retry", "x/h1"), ("take", "--worker", "w", "x/h1"))]
check("inside a task's command on an executor: add and the other hub queue edits are refused (exit 2), the executor queue is unchanged",
      rc == X_NOQ and set(rcs) == {X_NOQ} and "edits the hub" in out and "j2/job" in out and "without TASKQ_ROOT" in out
      and not keys_in(XQ))
rc2, out2 = tqh("status", env=in_task)
rc3, _ = tqh("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps(cspec("x/h2")), env=dict(TASKQ_ROOT=XR, TASKQ_MACHINE="site-slurm2"))
check("reads stay allowed there; the hub's own calls into an executor queue (TASKQ_ROOT, no TASKQ_TASK) still add", rc2 == 0 and rc3 == 0
      and keys_in(XQ) == {"x/h2"})
rc4, out4 = tqh("add", "--nice", "0", "--frozen-stdin", stdin=json.dumps(cspec("x/h3")),
                env=dict(TASKQ_TASK="j2/job", TASKQ_STATE=HS, TASKQ_DB=""))
check("worker transport cannot edit the hub queue", rc4 != 0 and not HDB.read_tasks()[0] and keys_in(XQ) == {"x/h2"})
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


# A historical stall line remains readable as failure evidence only.
old_log = os.path.join(DATA, proto.task_log("x/a/b", "retired"))
with open(old_log, "w") as f:
    f.write(f"{proto.STALL_LINE} {time.strftime('%F %T')}: historical log\n")
check("part log lookup requires the complete key and never revives historical stall events",
      old_log in S.parts_of(DATA, "x/a/b") and old_log not in S.parts_of(DATA, "x/a")
      and status(ENVX, rows=True)["x/a"]["stall"] is None)


class CountStore(qstore.FileStore):
    def get(self, kind, key, **kw):
        reads[kind, key] += 1
        body = super().get(kind, key, **kw)
        if kind == "failtail" and body is not None:
            super().put(kind, key, json.dumps(dict(json.loads(body), job="changed")))
        return body


reads = Counter()
cdir = os.path.join(T, "counted")
os.makedirs(cdir)
cs = CountStore(cdir)
from types import SimpleNamespace  # noqa: E402


def counted_claim(rows, F, exclude=()):
    cs.write_tasks(rows)
    reads.clear()
    with patch.object(taskq, "TQ", cdir), patch.object(taskq, "_DB", None), patch.object(taskq, "ST", lambda: cs), \
            patch.object(taskq, "facts", lambda tasks: F):
        rc, picked = taskq._claim(SimpleNamespace(worker="w", exclude=set(exclude), free_slots=1, patience_until=0), lambda t: t["key"])
    if picked:
        cs.claim_drop(picked)
    per = Counter(kind for kind, _ in reads)
    return picked, per, max(reads.values(), default=0)


fresh = dict(at=time.time(), done=False, log_age=None, tag_age={}, out_age=None, ran=False)
rows = [dict(key=f"c/{i}", spec=dict(key=f"c/{i}"), added=1000.0 + i, nice=5, order=i) for i in range(1000)]
picked, per, most = counted_claim(rows, {t["key"]: fresh for t in rows})
check("claiming the first free task of 1000 reads its three control records once, and no other task's",
      picked == "c/0" and per == Counter(stopped=1, inputs=1, failtail=1) and most == 1)
picked, per, most = counted_claim(rows, {t["key"]: fresh for t in rows}, exclude=[f"c/{i}" for i in range(10)])
check("tasks the job excludes cost no reads", picked == "c/10" and per == Counter(stopped=1, inputs=1, failtail=1) and most == 1)
F = {t["key"]: fresh for t in rows}
F["c/999"] = dict(fresh, ran=True, log_age=7200)
picked, per, most = counted_claim(rows, F)
check("a half-done task is claimed first; its release and failure records are read once for both the order and the claim",
      picked == "c/999" and per == Counter(stopped=1, inputs=1, failtail=1, released=1) and most == 1)
cs.claim_new("c/0", dict(worker="gone", host="h", beat=1.0, token="t"))
picked, per, most = counted_claim(rows, {t["key"]: fresh for t in rows})
check("an expired claim is taken over with one read of each control record", picked == "c/0" and most == 1
      and per == Counter(stopped=1, inputs=1, failtail=1))
one = [dict(rows[0], key="s/1")]
cs.write_tasks(one)
cs.put("failtail", "s/1", json.dumps(dict(occurred=time.time() - 3, lines=[], why="x", job="w")))
seen_log = dict(fresh, ran=True, log_age=60)
reads.clear()
with patch.object(taskq, "TQ", cdir), patch.object(taskq, "_DB", None), patch.object(taskq, "ST", lambda: cs), \
        patch.object(taskq, "spec_of", lambda t: t["spec"]), patch.object(taskq, "facts", lambda *a, **kw: {"s/1": seen_log}):
    import site_ops
    pub = taskq.public_status()
    cs.put("stopped", "s/1", "2026-12-23 10:00:00\tuser\n")
    reads_pub, reads = Counter(reads), Counter()
    loc = site_ops.local_status()
    reads_loc, reads = Counter(reads), Counter()
    with patch.object(site_ops, "root", lambda: cdir):
        prog = site_ops.op_progress({"s/1": one[0]["added"]})
check("one status observation reads each control record once, even when a record changes between reads; the site's stop text"
      " and targeted progress come from that same read",
      max(reads_pub.values()) == 1 and pub["tasks"][0]["fail_tail"]["job"] == "w" and pub["recent_failures"] == 1
      and max(reads_loc.values()) == 1 and max(reads.values()) == 1
      and loc["tasks"][0]["stopped"] == "2026-12-23 10:00:00 user" and not loc["tasks"][0].get("control_error")
      and prog["s/1"]["stopped"] == loc["tasks"][0]["stopped"])

LQ = os.path.join(T, "lease_queue")
LENV = dict(TASKQ_DIR=LQ, TASKQ_DATA=DATA, TASKQ_MACHINE="site-slurm", SLURM_JOB_ID="123", WORKER_DEVICE="gpu")
LKEY = "lease/run"


def lq(*args, stdin=""):
    with patch.dict(os.environ, LENV), patch.object(taskq, "TQ", LQ), patch.object(taskq, "_DB", None), \
            patch.object(sys, "stdin", io.StringIO(stdin)):
        return taskq.run([str(a) for a in args])


def lq_next(*args):
    return lq("next", "--worker", "123", "--envs", "base", "--device", "gpu", *args)


def lease_files():
    out = {}
    for base, _, files in os.walk(LQ):
        for f in files:
            p = os.path.join(base, f)
            with open(p, "rb") as fh:
                out[os.path.relpath(p, LQ)] = fh.read()
    return out


os.makedirs(os.path.join(DATA, LKEY), exist_ok=True)
big = step(dict(key=LKEY, env="base", cmd="true", out=LKEY, done=["DONE"], res=dict(gpu_mem=48, mem="64G")))
assert lq("add", "--nice", 3, "--frozen-stdin", stdin=json.dumps(S.sendable(big)))[0] == 0
refused = lq_next("--gpu-mem", 24, "--mem-mb", 32768)[0]
with patch.dict(os.environ, LENV), patch.object(taskq, "TQ", LQ), patch.object(taskq, "_DB", None):
    check("case A: a task needing 64 GB RAM and 48 GB of card memory is not claimed with 32 GB and a 24 GB card",
          refused == taskq.NOTHING and not taskq.claim_info(LKEY))
rc, out, err = lq_next("--gpu-mem", 80, "--mem-mb", 131072)
t1 = out.splitlines()[2]
assert rc == 0 and out.startswith(LKEY + "\n"), (rc, out, err)
assert lq("release", "--worker", "123", "--token", t1, LKEY)[0] == 0
rc, out, err = lq_next("--gpu-mem", 80, "--mem-mb", 131072)
t2 = out.splitlines()[2]
assert rc == 0 and t2 != t1, (rc, out, err)
with patch.dict(os.environ, LENV), patch.object(taskq, "TQ", LQ), patch.object(taskq, "_DB", None):
    before = lease_files()
    lq("release", "--worker", "123", "--token", t1, LKEY)
    check("case C: a release with the previous token leaves the current lease and its files unchanged",
          (taskq.claim_info(LKEY) or {}).get("token") == t2 and lease_files() == before)

    before = lease_files()
    rc = lq("beat", "--strict", "--worker", "123", LKEY)[0]
    check("case D: a strict beat without a token is refused and changes nothing", rc == taskq.REFUSED and lease_files() == before, rc)
    before = lease_files()
    rc = lq("release", "--worker", "123", LKEY)[0]
    check("case E: a release without a token is refused and leaves the current lease and its files unchanged",
          rc == taskq.REFUSED and (taskq.claim_info(LKEY) or {}).get("token") == t2 and lease_files() == before, rc)

fixture.finish()

"""taskq retry: the automatic budget window, the exact failure a manual retry authorizes, and what the command promises."""
import json
import os
import shutil
import tempfile
import sys
import time
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
os.environ["DEMO_DATA_DIR"] = os.path.join(os.environ["HOME"], "data")
os.makedirs(os.environ["DEMO_DATA_DIR"])
sys.path.insert(0, os.path.join(fixture.CORE, "monitor"))
import jobs  # noqa: E402
import telemetry  # noqa: E402
import cfg  # noqa: E402
import events  # noqa: E402
import proto as P  # noqa: E402
import relay as R  # noqa: E402
import show  # noqa: E402
import taskq as Q  # noqa: E402
from testdata import sample  # noqa: E402

ok = fixture.ok
site = "site-res"
now = time.time()
fixture.store_bundle(os.path.join(os.environ["HOME"], "demo_root"))
key = sample.enqueue("audit/retry")
assert fixture.take(site, key, "retry-token")[0] == 0
place = dict(keys={site: {key: dict(accepted=True, claim_token="retry-token", staged=time.time(), remote_added=900.0,
                                    frozen=sample.frozen(key))}})
legacy = dict(time=time.strftime("%F %T", time.localtime(now - 1)), job="worker", lines=["old error"], why="old error", log="old.txt")


def ops(tail, at=None, *, added=900.0):
    snapshot = dict(taskq={Q.queue_host(): Q.local_status()}, jobs={R.M.hub(): []})
    row = dict(key=key, added=added, state="failed", fail_tail=tail)
    acts, stuck = fixture.relay_plan(snapshot, site, dict(taskq=dict(tasks=[row]), tasks={}), place, now=at)
    return [(a["op"], a.get("asked")) for a in acts if a["key"] == key], any(":retry:" in k for k in stuck)


def retry(tail):
    assert Q.write_fail_tail(key, dict(tail, machine=site))
    rc, out, _ = Q.run(["retry", key])
    assert rc == 0, out
    return out


out = Q.run(["retry", key])[1]
ok("a retry with no Hub copy of the failure promises no clear there", "no failure from there on the hub" in out
   and "automatic retries count from now" in out, out)
modern = dict(legacy, time=time.strftime("%F %T"), occurred=time.time(), why="modern")
ok("so the failure there is copied, not cleared", ops(modern) == ([("failtail", None)], False), ops(modern))
out = retry(modern)
ok("a retry naming the Hub copy says the hub clears it", "clears the failure recorded on" in out, out)
ok("a failure matches by its exact executor time", ops(modern)[0] == [("forget", True)])
ok("a failure 0.01 s apart is another attempt", ops(dict(modern, occurred=modern["occurred"] + 0.01)) == ([("failtail", None)], False))
ok("another job at the same time is another attempt", ops(dict(modern, job="other")) == ([("failtail", None)], False))
ok("a manual retry delayed past the budget window still applies",
   ops(modern, time.time() + P.RETRY_KEEP + 10)[0] == [("forget", True)])
ok("a record without the executor time is neither matched nor copied", ops(legacy) == ([], False), ops(legacy))
retry(modern)
ok("two requests for the same failure clear it once per plan", ops(modern)[0] == [("forget", True)])
ok("a resubmitted task is not covered by the old request", ops(modern, added=901.0)[0] != [("forget", True)])
place["keys"]["site-other"] = place["keys"].pop(site)
snapshot = dict(taskq={Q.queue_host(): Q.local_status()}, jobs={R.M.hub(): []})
acts, _ = fixture.relay_plan(snapshot, "site-other", dict(taskq=dict(tasks=[dict(key=key, added=900.0, state="failed", fail_tail=modern)]),
                                             tasks={}), place)
ok("a request names its machine: the same failure elsewhere is not cleared", ("forget", key) not in [(a["op"], a["key"]) for a in acts])
place["keys"][site] = place["keys"].pop("site-other")
out = retry(legacy)
ok("a Hub copy without the executor time authorizes nothing and says the record needs handling",
   "no exact executor time" in out and "by hand" in out and "clears the failure" not in out and "again" not in out, out)
ok("and the executor's matching record is not cleared", ops(legacy)[0] == [], ops(legacy))
for why, broken in (("no job", {k: v for k, v in modern.items() if k != "job"}), ("a blank job", dict(modern, job="  ")),
                    ("a numeric job", dict(modern, job=7)), ("a text time", dict(modern, occurred=str(modern["occurred"])))):
    out = retry(broken)
    ok(f"a Hub copy with {why} promises no clear", "by hand" in out and "clears the failure" not in out, out)
    ok(f"and with {why} the executor record is neither cleared nor copied", ops(broken) == ([], False), ops(broken))
    log = events.retry_log({key: site}, added={key: 900.0})[key]
    ok(f"a retry naming a failure with {why} still resets the budget but authorizes no clear",
       log["done"] == [] and all(P.failure_id(a) is not None for a in log["asked"]), log)
bare = dict(occurred=90.0)
ok("two records without a job never match", not Q.same_failure(site, bare, dict(bare, machine=site)))
ok("nor two blank jobs", not Q.same_failure(site, dict(bare, job=""), dict(bare, job="", machine=site)))
full = dict(bare, job="w1")
ok("a complete record matches its Hub copy from the same machine", Q.same_failure(site, full, dict(full, machine=site)))
ok("but not a copy that names another machine or none", not Q.same_failure(site, full, dict(full, machine="site-other"))
   and not Q.same_failure(site, full, full))
ok("the record's own machine field is not trusted over where it was read",
   P.failure_id(dict(full, machine="site-other"), site) == (site, "w1", 90.0))
ok("an incomplete record has no retry time", Q.retry_due(dict(bare, lines=["CUDA out of memory"]), [], site) is None
   and Q.retry_due(dict(full, lines=["RuntimeError: CUDA out of memory"]), [], site) is not None)
ok("the retry digest is gone", not hasattr(Q, "failure_digest") and not hasattr(P, "FAILURE_DIGEST"))

events.add("taskq", f"taskq retry {key}", kind=P.EV_RETRY_CLEAR, key=key, t=time.time())
log = events.retry_log({key: site}, added={key: Q.find_task(key)["added"]})[key]
ok("an old request without a failure only resets the budget", log["done"] == [] and all(isinstance(a, dict) for a in log["asked"]), log)
events.add("relay", f"{key} retried elsewhere", kind=P.EV_RETRY, data=dict(added=Q.find_task(key)["added"]), key=key, site="site-other", t=time.time())
events.add("relay", f"{key} retried here", kind=P.EV_RETRY, data=dict(added=Q.find_task(key)["added"]), key=key, site=site, t=time.time())
ok("automatic retry budgets stay per machine", len(events.retry_log({key: site}, added={key: Q.find_task(key)["added"]})[key]["done"]) == 1)
with patch.object(events.D, "reader") as reader:
    reader.return_value.__enter__.return_value = None
    ok("no database: no budget and no authorization", events.retry_log({key: site}) == {key: dict(done=[], asked=[])})

for word, reason, claim, want in (("failed", None, None, "retry"), ("bad", None, dict(assigned=site), "wait_resend"),
                                  ("bad", None, None, "resubmit"), ("failed", "no_spec", None, "resubmit"),
                                  ("bad", "no_spec", None, "resubmit")):
    o = dict(key=key, word=word, switches=[], claim=claim, places_reason=reason and dict(code=reason))
    ok(f"a {word} task{' without a definition' if reason else ''}{' on an executor' if claim else ''} is offered {want}",
       show.action(o) == want, show.action(o))
ok("an unreadable control record is offered nothing", show.action(dict(key=key, word="bad", control_error=True, switches=[])) is None)
directory = cfg.state(P.JOBS)
os.makedirs(directory, exist_ok=True)
conn = Q.ST().conn()
meta = dict(id=7, name="relay_stage:"+key, key=key, step="relay_stage", to=site, claim_token="retry-token", started=now)
jobs.write_json(jobs.path(directory, 7, "meta"), meta)


def meter(size):
    update = dict(phase="copying", moved=size, traffic=size, total=500, round=1, confirmed=0, stream_started=now,
                  receiving=False, channel=site)
    jobs.write_json(jobs.path(directory, 7, "xfer"), jobs.merge(dict(model=P.XFER_MODEL, started=now), update, now, now))


meter(100)
telemetry.record(conn, now, {}, jobs.jobs(directory), directory)
meter(500)
jobs.write_json(jobs.path(directory, 7, "rc"), dict(rc=1, ended=now))
jobs.write_json(jobs.path(directory, 8, "meta"), dict(meta, id=8, to="other"))
jobs.write_json(jobs.path(directory, 8, "rc"), dict(rc=1, ended=now))
assert Q.run(["retry", key])[0] == 0
old = jobs.get(directory, 7)
assert old["retried"] and not jobs.get(directory, 8).get("retried")
assert not jobs.current(jobs.jobs(directory), claim=Q.claim_info)
jobs.prune(directory, now+P.JOB_KEEP+1)
assert jobs.get(directory, 7)
for _ in range(2):
    telemetry.record(conn, now, {}, jobs.jobs(directory), directory)
bucket = telemetry.bucket_key(telemetry.HOUR, now)
assert telemetry.D.get_meta(conn, bucket)["traffic"][R.M.hub()][site] == 500
with tempfile.TemporaryDirectory() as tmp:
    restored = shutil.copytree(directory, os.path.join(tmp, "restored"))
    os.chmod(jobs.path(directory, 7, "meta"), 0o600)
    for path in (directory, restored):
        records = jobs.jobs(path, strict=True)
        telemetry.record(conn, now, {}, records, path)
        ok("permission changes and restored jobs preserve consumption and accounting",
           jobs.get(path, 7).get("retried") and telemetry.D.get_meta(conn, bucket)["traffic"][R.M.hub()][site] == 500)

    meta_path = jobs.path(restored, 7, "meta")
    fixture.write(meta_path, json.dumps(meta))
    cursor = telemetry.D.get_meta(conn, P.TRAFFIC_CURSOR)
    try:
        telemetry.record(conn, now, {}, jobs.jobs(restored), restored)
        raise AssertionError("unidentified attempt was metered")
    except ValueError:
        pass
    jobs.prune(restored, now+P.JOB_KEEP+1)
    assert os.path.exists(meta_path) and telemetry.D.get_meta(conn, P.TRAFFIC_CURSOR) == cursor

jobs.prune(directory, now+P.JOB_KEEP+1)
ok("retry leaves the unmetered tail intact, pruning reclaims only after exactly 500 bytes", not jobs.get(directory, 7))
jobs.write_json(jobs.path(directory, 7, "meta"), meta)
meter(100)
jobs.write_json(jobs.path(directory, 7, "rc"), dict(rc=1, ended=now))
telemetry.record(conn, now, {}, jobs.jobs(directory), directory)
ok("reused number and timestamp start a distinct counter", telemetry.D.get_meta(conn, bucket)["traffic"][R.M.hub()][site] == 600)
scan = jobs.jobs


def replace(*args, **kwargs):
    assert not conn.in_transaction
    assert Q.release_assignment(site, key, "retry-token") is None
    assert fixture.take(site, key, "new-assignment")[0] == 0
    jobs.write_json(jobs.path(directory, 9, "meta"), dict(meta, id=9, claim_token="new-assignment"))
    jobs.write_json(jobs.path(directory, 9, "rc"), dict(rc=1, ended=now))
    return scan(*args, **kwargs)


with patch.object(jobs, "jobs", replace):
    rc, _, _ = Q.run(["retry", key])
ok("retry refuses a new assignment during job enumeration", rc != 0 and not jobs.get(directory, 9).get("retried"))


def requeue(*args, **kwargs):
    import intents
    assert not conn.in_transaction
    assert Q.release_assignment(site, key, "new-assignment") is None
    assert intents.main(["rm", key]) == 0
    sample.enqueue(key)
    assert fixture.take(site, key, "again")[0] == 0
    jobs.write_json(jobs.path(directory, 10, "meta"), dict(meta, id=10, claim_token="again"))
    jobs.write_json(jobs.path(directory, 10, "rc"), dict(rc=1, ended=now))
    return scan(*args, **kwargs)


with patch.object(jobs, "jobs", requeue):
    rc, _, _ = Q.run(["retry", key])
ok("retry cannot consume a replacement submission's failure", rc != 0 and [j["id"] for j in jobs.current(scan(directory), claim=Q.claim_info)] == [10])


def late_failure(*args, **kwargs):
    observed = scan(*args, **kwargs)
    jobs.write_json(jobs.path(directory, 11, "meta"), dict(meta, id=11, claim_token="again"))
    jobs.write_json(jobs.path(directory, 11, "rc"), dict(rc=1, ended=now))
    return observed


with patch.object(jobs, "jobs", late_failure):
    rc, _, _ = Q.run(["retry", key])
ok("a later failure on the same assignment keeps its own budget", rc == 0 and jobs.get(directory, 10)["retried"]
   and [j["id"] for j in jobs.current(scan(directory), claim=Q.claim_info)] == [11])
with patch.object(jobs, "jobs", late_failure):
    rc, _, _ = Q.run(["retry", key])
ok("a replaced job with identical number and timestamps defeats the old retry", rc != 0 and not jobs.get(directory, 11).get("retried"))
fixture.finish()

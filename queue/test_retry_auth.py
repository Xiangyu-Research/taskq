"""taskq retry: the automatic budget window, the exact failure a manual retry authorizes, and what the command promises."""
import os
import sys
import time
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
os.environ["DEMO_DATA_DIR"] = os.path.join(os.environ["HOME"], "data")
os.makedirs(os.environ["DEMO_DATA_DIR"])
sys.path.insert(0, os.path.join(fixture.CORE, "monitor"))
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
assert Q.run(["take", "--worker", site, "--token", "retry-token", key])[0] == 0
place = dict(keys={site: {key: dict(accepted=True, claim_token="retry-token", staged=time.time(), remote_added=900.0)}})
legacy = dict(time=time.strftime("%F %T", time.localtime(now - 1)), job="worker", lines=["old error"], why="old error", log="old.txt")


def ops(tail, at=None, *, added=900.0):
    snapshot = dict(taskq={Q.queue_host(): Q.local_status()}, jobs={R.M.hub(): []})
    row = dict(key=key, added=added, state="failed", fail_tail=tail)
    acts, stuck = R.plan(snapshot, site, dict(taskq=dict(tasks=[row]), tasks={}), place, now=at)
    return [(a["op"], a.get("asked")) for a in acts if a["key"] == key], any(":retry:" in k for k in stuck)


def retry(tail):
    assert Q.write_fail_tail(key, dict(tail, machine=site))
    rc, out, _ = Q.run(["retry", key])
    assert rc == 0, out
    return out


out = Q.run(["retry", key])[1]
ok("a retry with no Hub copy of the failure promises no clear there", "no failure from there on the hub" in out
   and "automatic retries count from now" in out, out)
ok("so the failure there is copied, not cleared", ops(legacy) == ([("failtail", None)], False), ops(legacy))
out = retry(legacy)
ok("a retry naming the Hub copy says the hub clears it", "clears the failure recorded on" in out, out)
ok("a legacy failure that matches exactly is cleared", ops(legacy) == ([("forget", True)], False), ops(legacy))
other = dict(legacy, lines=["new error"], why="new error", log="new.txt")
ok("another legacy record in the same second is kept and needs a new retry", ops(other) == ([("failtail", None)], True), ops(other))
ok("a later legacy failure is not authorized", ops(dict(legacy, time=time.strftime("%F %T", time.localtime(now + 1)), why="x"))[0]
   == [("failtail", None)])
ok("a manual retry outlives the automatic budget window", ops(legacy, time.time() + P.RETRY_KEEP + 10) == ([("forget", True)], False))
modern = dict(legacy, time=time.strftime("%F %T"), occurred=time.time(), why="modern")
retry(modern)
ok("a modern failure matches by its exact executor time", ops(modern)[0] == [("forget", True)])
ok("a modern failure 0.01 s apart is another attempt", ops(dict(modern, occurred=modern["occurred"] + 0.01))[0] == [("failtail", None)])
ok("a modern manual retry delayed past the budget window still applies",
   ops(modern, time.time() + P.RETRY_KEEP + 10)[0] == [("forget", True)])
mixed = {k: v for k, v in modern.items() if k != "occurred"}
ok("a record without the executor time does not match a request that had one", ops(mixed)[0] == [("failtail", None)])
retry(modern)
ok("two requests for the same failure clear it once per plan", ops(modern)[0] == [("forget", True)])
ok("a resubmitted task is not covered by the old request", ops(modern, added=901.0)[0] != [("forget", True)])
place["keys"]["site-other"] = place["keys"].pop(site)
snapshot = dict(taskq={Q.queue_host(): Q.local_status()}, jobs={R.M.hub(): []})
acts, _ = R.plan(snapshot, "site-other", dict(taskq=dict(tasks=[dict(key=key, added=900.0, state="failed", fail_tail=modern)]),
                                             tasks={}), place)
ok("a request names its machine: the same failure elsewhere is not cleared", ("forget", key) not in [(a["op"], a["key"]) for a in acts])
place["keys"][site] = place["keys"].pop("site-other")

events.add("taskq", f"taskq retry {key}", kind=P.EV_RETRY_CLEAR, key=key, t=time.time())
log = events.retry_log({key: site}, added={key: Q.find_task(key)["added"]})[key]
ok("an old request without a failure only resets the budget", log["done"] == [] and all(isinstance(a, dict) for a in log["asked"]), log)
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
fixture.finish()

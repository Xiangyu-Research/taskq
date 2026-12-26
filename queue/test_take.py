#!/usr/bin/env python3
"""The Hub never applies an obsolete assignment or remote edit. All executor calls are mocked."""
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
import intents  # noqa: E402
import relay  # noqa: E402
import taskq  # noqa: E402
from testdata import sample  # noqa: E402

site, other = "site-res", "site-slurm"
ok = fixture.ok


def select(key):
    return taskq._selected(taskq.find_task(key))


def rejected(key, expected, target=site):
    rc = taskq.take(target, key, "old", expected=expected)[0]
    return bool(rc and taskq.ST().no_claim(key))


def accepted(target, key, expected):
    """A real assignment, handed back at once so later checks start unclaimed again."""
    rc = taskq.take(target, key, "probe", expected=expected)[0]
    claimed = taskq.claim_info(key) or {}
    released = not rc and not taskq.release_assignment(target, key, "probe")
    return not rc and claimed.get("assigned") == target and released and taskq.ST().no_claim(key)


def drop(key):
    assert not intents.main(["intents", "--drop", str(intents.rows(key=key)[0]["id"])])


key = sample.enqueue("guard/selection")
original = select(key)
ok("the planned selection assigns while it is current", accepted(site, key, original))
assert not intents.main(["move", key, "--to", other, "--restart"])
ok("a new move invalidates the planned selection", rejected(key, original))
old = sample.enqueue("guard/ready", nice=20)
assert not fixture.take(site, old, "ready")[0]
snapshot = dict(taskq={"hub": dict(tasks=[dict(taskq.find_task(old), assigned=site, claim_token="ready"), taskq.find_task(key)])})
planned = dict(op="take", key=key, nice=2, expected=original)
with patch.object(relay.RT, "drop_remote") as withdraw:
    relay.execute(site, [planned], snapshot)
    ok("a stale move plan cannot evict the Ready task", not withdraw.called and taskq.claim_info(old)["token"] == "ready")
moved = select(key)
ok("an active move cannot be ignored by either take entry point",
   rejected(key, moved) and fixture.take(site, key, "fixture")[0] and taskq.ST().no_claim(key))
drop(key)
ok("cancelling a restart invalidates the old destination even when that site is eligible", rejected(key, moved, other))
assert not intents.main(["move", key, "--to", other])
ok("changing only restart authorization also invalidates that plan", rejected(key, moved, other))
drop(key)
assert not taskq.run(["nice", "8", key])[0]
ok("a replacement that lost priority cannot displace a Ready task", rejected(key, original))
before = select(key)
assert not taskq.run(["rm", key])[0]
sample.enqueue(key, nice=8)
ok("reusing a key with identical settings never transfers the old plan", rejected(key, before))
current = select(key)
ok("an unexpected frozen plan identifier is refused", rejected(key, dict(current, plan_id="other")))
taskq.ST().add_line("skips", key, f"2026-01-01 00:00:00\t{site}\tinsufficient resources")
ok("a newly skipped site cannot take the task", rejected(key, current))
ok("an unrelated skip does not invalidate a healthy destination", accepted(other, key, current))
other_key = sample.enqueue("guard/location", env="x1")
ok("static restrictions apply to scheduled and direct assignment",
   rejected(other_key, select(other_key)) and fixture.take(site, other_key, "fixture")[0] and taskq.ST().no_claim(other_key))

key = sample.enqueue("guard/edit")
expected = select(key)

real_facts = taskq.facts


def move_during_read(*args, **kwargs):
    assert not intents.main(["move", key, "--to", other])
    return real_facts(*args, **kwargs)


with patch.object(taskq, "facts", side_effect=move_during_read):
    ok("the move is rechecked after reading Store facts", taskq.take(site, key, "fixture", expected=expected)[0] and taskq.ST().no_claim(key))
drop(key)
assert not taskq.take(site, key, "fixture", expected=expected)[0]
planned = dict(taskq.find_task(key), assigned=site, claim_token="fixture")
snapshot = dict(taskq={"hub": dict(tasks=[planned])})
placed = dict(claim_token="fixture", staged=planned["added"] + 1, accepted=True, remote_added=7.0, frozen=sample.frozen(key))


def place(**kw):
    relay.ST.update_state(lambda st: st.setdefault("keys", {}).setdefault(site, {}).update({key: dict(placed, **kw)}), "keys")


place()


def sent(op, **kw):
    def edit(*args, **kwargs):
        assert not taskq.ST().conn().in_transaction
        return relay.RM.Edit("ok")
    with patch.object(relay.RM, "edit", side_effect=edit) as remote:
        messages = relay.execute(site, [dict(op=op, key=key, added=7, stopped="stamp", **kw)], snapshot)
        if remote.called:
            assert "failed" not in " ".join(messages), messages
        return remote.called


assert not intents.main(["rm", key])
ok("an active delayed removal still issues the stop", sent("rstop"))
drop(key)
ok("cancelling removal before delivery cancels the stop", not sent("rstop"))
ok("an authorized resume is sent outside the Hub transaction", sent("rresume"))
for change in (dict(remote_added=8.0), dict(accepted=False, remote_added=None), dict(claim_token="other")):
    place(**change)
    ok("another or unconfirmed placement cannot receive a planned edit",
       not sent("rresume") and not sent("rnice", nice=planned["nice"])
       and not sent("forget", failure=dict(job="job1", occurred=3), why="automatic retry"), change)
place(drop_pending="fixture", drop_if_idle=[7.0, "stopped"])
ok("a copy whose removal is recorded is never resumed, edited or retried",
   not sent("rresume") and not sent("rnice", nice=planned["nice"]))
place()
assert not taskq.run(["stop", key])[0]
ok("a later manual stop defeats the planned resume", not sent("rresume"))
assert not taskq.run(["resume", key])[0]
ok("a stale remote priority is discarded", not sent("rnice", nice=99) and sent("rnice", nice=planned["nice"]))
with patch.object(taskq, "stopped_info", side_effect=OSError("fixture read failure")):
    ok("unknown control state cannot stop or restart a task", not sent("rresume") and not sent("rstop"))

failure = dict(job="job1", occurred=3, lines=["failed"])
forget = dict(op="forget", key=key, added=7, failure=failure, why="automatic retry")
copy = dict(op="failtail", key=key, tail=dict(failure, machine=site))
ok("a failure on another executor has its own identity", relay.newer_tail(site, failure, dict(failure, machine=other)))
ok("an old report cannot replace a newer Hub failure", not relay.newer_tail(site, failure, dict(copy["tail"], occurred=4)))
ok("rereading the same failure keeps Hub diagnostics and avoids duplicate alerts",
   not relay.newer_tail(site, failure, dict(copy["tail"], lines=["more details"])))
for cmd in (["stop", key], ["rm", key], ["move", key, "--to", other]):
    if cmd[0] == "stop":
        assert not taskq.run(cmd)[0]
    else:
        assert not intents.main(cmd)
    with patch.object(relay.RM, "edit") as remote:
        relay.execute(site, [forget, dict(forget, asked=True)], snapshot)
        ok(f"{cmd[0]} after planning blocks automatic and manual retries", not remote.called)
    if cmd[0] == "stop":
        assert not taskq.run(["resume", key])[0]
    else:
        drop(key)


def fail_again(*args, **kwargs):
    assert not taskq.ST().conn().in_transaction
    assert taskq.write_fail_tail(key, dict(copy["tail"], occurred=4))
    return relay.RM.Edit("ok")


with patch.object(relay.RM, "edit", side_effect=fail_again) as remote:
    relay.execute(site, [copy, forget], snapshot)
    remote.assert_called_once_with(site, "forget", key, added=7, failure=failure)
    ok("a failure reported during retry survives its receipt", taskq.fail_tail(key)["occurred"] == 4 and not relay.events.retries(key, site))
    relay.execute(site, [copy, forget], snapshot)
    ok("a stale pass cannot overwrite a newer failure before retrying", taskq.fail_tail(key)["occurred"] == 4 and remote.call_count == 1)


def update_during_retry(*args, **kwargs):
    assert taskq.write_fail_tail(key, dict(copy["tail"], lines=["new diagnostics"]))
    return relay.RM.Edit("ok")


assert taskq.write_fail_tail(key, copy["tail"])
with patch.object(relay.RM, "edit", side_effect=update_during_retry):
    relay.execute(site, [forget], snapshot)
    ok("a retry receipt cannot erase concurrent changes even with the same timestamp",
       taskq.fail_tail(key)["lines"] == ["new diagnostics"] and not relay.events.retries(key, site))

assert taskq.write_fail_tail(key, copy["tail"])
with patch.object(relay.RM, "edit", return_value=relay.RM.Edit("ok")):
    relay.execute(site, [forget], snapshot)
    ok("a confirmed retry clears only the observed failure and records one attempt", taskq.fail_tail(key) is None and len(relay.events.retries(key, site)) == 1)


def replace_claim(*args, **kwargs):
    with taskq.Lock():
        taskq.ST().claim_put(key, dict(taskq.claim_info(key), token="other"))
    return relay.RM.Edit("ok")


with patch.object(relay.RM, "edit", side_effect=replace_claim):
    relay.execute(site, [copy, forget], snapshot)
    ok("a late receipt cannot clear a successor's record or charge it a retry", taskq.fail_tail(key) is not None and len(relay.events.retries(key, site)) == 1)
with taskq.Lock():
    taskq.ST().claim_put(key, dict(taskq.claim_info(key), token="fixture"))
    taskq.clear_mark("failtail", key)
assert not fixture.lease(["release", "--worker", site, key], "fixture")[0]
ok("a spare copy is still protected until it can be removed", relay.remote_edit_current(
    site, dict(op="rstop", key=key), dict(planned, assigned=None, claim_token=None)))
assert not fixture.take(site, key, "replacement")[0]
ok("a stale token cannot edit the successor", not sent("rresume"))
# Hold a real transfer open until an authoritative withdrawal. A stale action cannot even write its stop file.
d = relay.cfg.state(relay.proto.JOBS)
job = relay.jobs.start(d, "relay_stage:"+key, "sleep 30", step=relay.STAGE.step, to=site, key=key, claim_token="replacement")
try:
    current = dict(taskq.find_task(key), assigned=site, state="claimed", claim_token="replacement")
    snapshot = dict(taskq={"hub": dict(tasks=[current])})
    switch = relay.switches
    now = relay.time.time()
    original = switch.put("pause", site, "on", now=now)
    action = dict(op="withdraw", key=key, why="pausing", pause_request=original["request"], token="replacement",
                  transfer=(job, relay.jobs.record(d, job)[1]), unstaged=True)

    def attempt(**kw):
        relay.execute(site, [dict(action, **kw)], snapshot)
        return relay.jobs.get(d, job).get("stop")

    switch.drop("pause", site)
    with patch.object(relay.jobs, "stop_all", side_effect=AssertionError("stale stop")), patch.object(taskq, "release_assignment") as release:
        assert not attempt()
        relay.jobs.stop_all.assert_not_called()
        release.assert_not_called()
    switch.put("drain", site, "on")
    assert not attempt()
    switch.drop("drain", site)
    db = taskq.ST().conn()
    with switch.D.tx(db):
        db.execute("DELETE FROM log WHERE source='switch'")
    fresh = switch.put("pause", site, "on", now=now)
    with switch.D.tx(db):
        assert not switch.settle_pause(db, site, original["request"], "stale")
    assert fresh["t"] == original["t"] and fresh["request"] != original["request"] and not attempt()
    assert not attempt(pause_request=fresh["request"], transfer=(job, "previous"))
    with patch.object(taskq, "find_task", return_value=dict(current, nice=current["nice"]+1)):
        assert not attempt(pause_request=fresh["request"])
    ok("cancel, drain, same-time re-pause, reused job and changed priority cannot cancel a live send",
       relay.jobs.get(d, job)["state"] == "running")
    ok("the original live pause can withdraw the exact transfer", bool(attempt(pause_request=fresh["request"])))
    with switch.D.tx(db):
        assert switch.settle_pause(db, site, fresh["request"], "current")
finally:
    relay.jobs.stop_all(d, job)
fixture.finish()

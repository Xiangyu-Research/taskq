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
    return taskq.take_plan(taskq.find_task(key), intents.only().get(key))


def rejected(key, expected, target=site):
    why = taskq.take(target, key, None, expected=expected, commit=False)[0]
    rc = taskq.take(target, key, "old", expected=expected)[0]
    return bool(why and rc and taskq.ST().no_claim(key))


def drop(key):
    assert not intents.main(["intents", "--drop", str(intents.rows(key=key)[0]["id"])])


key = sample.enqueue("guard/selection")
original = select(key)
ok("swap preflight does not publish a claim", not taskq.take(site, key, None, expected=original, commit=False)[0] and taskq.ST().no_claim(key))
assert not intents.main(["move", key, "--to", other, "--restart"])
ok("a new move invalidates the planned selection", rejected(key, original))
old = sample.enqueue("guard/ready", nice=20)
assert not taskq.run(["take", "--worker", site, "--token", "ready", old])[0]
snapshot = dict(taskq={"hub": dict(tasks=[dict(taskq.find_task(old), assigned=site, claim_token="ready"), taskq.find_task(key)])})
swap = dict(op="take", key=key, nice=2, swap=old, placement=("ready", 9), idle=(8, "free"), expected=original)
with patch.object(relay.RT, "drop_remote") as withdraw:
    relay.execute(site, [swap], snapshot)
    ok("a stale move plan cannot evict the Ready task", not withdraw.called and taskq.claim_info(old)["token"] == "ready")
moved = select(key)
ok("an active move cannot be ignored by either take entry point",
   rejected(key, moved) and taskq.run(["take", "--worker", site, key])[0] and taskq.ST().no_claim(key))
drop(key)
ok("cancelling a restart invalidates the old destination even when that site is eligible", rejected(key, moved, other))
assert not intents.main(["move", key, "--to", other])
ok("changing only restart authorization also invalidates that plan", rejected(key, moved, other))
drop(key)
assert not taskq.run(["nice", "--nice", "8", key])[0]
ok("a replacement that lost priority cannot displace a Ready task", rejected(key, original))
before = select(key)
assert not taskq.run(["rm", key])[0]
sample.enqueue(key, nice=8)
ok("reusing a key with identical settings never transfers the old plan", rejected(key, before))
current = select(key)
ok("an unexpected frozen plan identifier is refused", rejected(key, dict(current, plan_id="other")))
taskq.ST().add_line("skips", key, f"2026-01-01 00:00:00\t{site}\tinsufficient resources")
ok("a newly skipped site cannot take the task", rejected(key, current))
ok("an unrelated skip does not invalidate a healthy destination", not taskq.take(other, key, None, expected=current, commit=False)[0])
other_key = sample.enqueue("guard/location", place=[other])
ok("static restrictions apply to scheduled and direct assignment",
   rejected(other_key, select(other_key)) and taskq.run(["take", "--worker", site, other_key])[0] and taskq.ST().no_claim(other_key))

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


def sent(op, **kw):
    def edit(*args):
        assert not taskq.ST().conn().in_transaction
        return 0, ""
    with patch.object(relay.RM, "rtq", side_effect=edit) as remote:
        messages = relay.execute(site, [dict(op=op, key=key, **kw)], snapshot)
        if remote.called:
            assert "failed" not in " ".join(messages), messages
        return remote.called


assert not intents.main(["rm", key])
ok("an active delayed removal still issues the stop", sent("rstop"))
drop(key)
ok("cancelling removal before delivery cancels the stop", not sent("rstop"))
ok("an authorized resume is sent outside the Hub transaction", sent("rresume"))
assert not taskq.run(["stop", key])[0]
ok("a later manual stop defeats the planned resume", not sent("rresume"))
assert not taskq.run(["resume", key])[0]
ok("a stale remote priority is discarded", not sent("rnice", nice=99) and sent("rnice", nice=planned["nice"]))
with patch.object(taskq, "stopped_info", side_effect=OSError("fixture read failure")):
    ok("unknown control state cannot stop or restart a task", not sent("rresume") and not sent("rstop"))
assert not taskq.run(["release", "--worker", site, "--token", "fixture", key])[0]
ok("a spare copy is still protected until it can be removed", relay.remote_edit_current(
    site, dict(op="rstop", key=key), dict(planned, assigned=None, claim_token=None)))
assert not taskq.run(["take", "--worker", site, "--token", "replacement", key])[0]
ok("a stale token cannot edit the successor", not sent("rresume"))
fixture.finish()

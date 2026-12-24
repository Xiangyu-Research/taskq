#!/usr/bin/env python3
"""A lost remote reply, a new Hub lease or an active fetch must not authorize a withdrawal."""
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
import jobs  # noqa: E402
import relay as R  # noqa: E402
import taskq  # noqa: E402
from testdata import sample  # noqa: E402

site = "site-res"
old = sample.enqueue("guard/original", nice=10)
new = sample.enqueue("guard/replacement", nice=1)
other = sample.enqueue("guard/other")
for key in (old, other):
    assert taskq.take(site, key, "first")[0] == 0
assert taskq.release_assignment(site, old, None)
assert taskq.release_assignment("site-slurm", old, "first")
assert taskq.release_assignment(site, old, "expired")
with patch.object(jobs, "require_idle", side_effect=RuntimeError("indeterminate")):
    assert taskq.release_assignment(site, old, "first")
assert taskq.claim_info(old)["token"] == "first"
fixture.passed("only an exact assignment with no pending fetch can be released")

tasks = [dict(taskq.find_task(k), assigned=site, claim_token="first") for k in (old, other)]
snapshot = dict(taskq={"hub": dict(tasks=[*tasks, taskq.find_task(new)])})
withdraw = dict(op="withdraw", key=old, token="first", placement=R.Placement("first", 2), idle=(1, "free"), why="ready limit")
later = dict(op="release", key=other, why="finished")
unavailable = set()
with patch.object(jobs, "require_idle", side_effect=jobs.Busy("fetching")), patch.object(R.RT, "drop_remote") as drop:
    R.execute(site, [withdraw], snapshot)
    drop.assert_not_called()
assert taskq.claim_info(old) and taskq.ST().no_claim(new)
fixture.passed("a fetch missed in the scheduling snapshot still protects its remote source")
with patch.object(R.RT, "drop_remote", side_effect=R.RT.Unconfirmed("unknown")):
    R.execute(site, [withdraw, later], snapshot, unavailable=unavailable)
assert unavailable == {site}
assert taskq.claim_info(old) and taskq.claim_info(other) and taskq.ST().no_claim(new)
with patch.object(R.RT, "drop_remote", return_value="refused"):
    R.execute(site, [withdraw, later], snapshot)
assert taskq.claim_info(old) and taskq.ST().no_claim(other) and taskq.ST().no_claim(new)
fixture.passed("unknown withdrawal freezes this site's edits, refusal leaves independent edits eligible")


hold = dict(withdraw, op="rhold")
placed = dict(keys={site: {old: dict(claim_token="first", staged=2)}})
for change, rec in (("copy placed again", dict(claim_token="first", staged=3)), ("copy of another claim", dict(claim_token="new", staged=2))):
    with patch.object(R.RM, "edit") as edit, patch.object(R.ST, "load_state", return_value=dict(keys={site: {old: rec}})):
        messages = R.execute(site, [hold], snapshot)
        edit.assert_not_called()
    assert any("outdated hold" in m for m in messages), (change, messages)
with patch.object(R.RM, "edit") as edit, patch.object(R.ST, "load_state", return_value=placed):
    R.execute(site, [dict(hold, token="other")], snapshot)
    edit.assert_not_called()
fixture.passed("a hold goes to the executor only for the exact copy the pass planned it for")
for status in ("refused", "unknown", "ok"):
    unavailable = set()
    with (patch.object(R.RM, "edit", return_value=R.RM.Edit(status)) as edit, patch.object(R.ST, "load_state", return_value=placed),
          patch.object(R.RT, "drop_remote") as drop, patch.object(jobs, "add", return_value=1) as add):
        messages = R.execute(site, [hold], snapshot, unavailable=unavailable)
        edit.assert_called_once_with(site, "hold", old, idle=(1, "free"))
        drop.assert_not_called()
        add.assert_not_called()
    assert unavailable == ({site} if status == "unknown" else set())
    assert taskq.claim_info(old)["token"] == "first"
    assert taskq.ST().no_claim(new)
fixture.passed("holding excess work retains the assignment for partial return")


def replace(*args, **kwargs):
    assert taskq.release_assignment(site, old, "first") is None
    assert taskq.take(site, old, "new")[0] == 0


with patch.object(R.RT, "drop_remote", side_effect=replace), patch.object(jobs, "add") as add:
    messages = R.execute(site, [withdraw], snapshot)
    add.assert_not_called()
assert taskq.claim_info(old)["token"] == "new" and taskq.ST().no_claim(new), messages
assert any("failed to release" in m for m in messages), messages
fixture.passed("a claim replaced during removal cannot silently authorize the replacement")


def cancel(*args, **kwargs):
    assert taskq.release_assignment(site, old, "new") is None
    assert taskq.remove_keys([old], cancel=True) == 0


snapshot = dict(taskq={"hub": dict(tasks=[dict(taskq.find_task(old), assigned=site, claim_token="new")])})
with patch.object(R.RT, "drop_remote", side_effect=cancel), patch.object(jobs, "add") as add:
    messages = R.execute(site, [dict(withdraw, token="new", placement=R.Placement("new", 2))], snapshot)
    add.assert_not_called()
assert taskq.find_task(old) is None and taskq.ST().no_claim(old), messages
assert any("failed to release" in m for m in messages), messages
fixture.passed("a cancel landing while a withdrawal runs wins: the task stays cancelled and no claim comes back")
fixture.finish()

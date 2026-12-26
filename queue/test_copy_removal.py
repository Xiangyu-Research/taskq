"""A copy whose removal is recorded: no worker authorization, resume, fetch, priority edit or retry; only the removal goes on,
under its original conditions, with or without a Hub claim; an accepted copy gone with no removal record is kept and reported.
Also the frozen definition cache and the executor acceptance time."""
import copy
import os
import time
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
for sub in ("monitor", "sites", "sync"):
    import sys
    sys.path.insert(0, os.path.join(fixture.CORE, sub))
import intents  # noqa: E402
import relay as R  # noqa: E402
import relay_store as G  # noqa: E402
import taskq as Q  # noqa: E402
import ws  # noqa: E402
from relay_flow import ExecutorSubmission, Placement  # noqa: E402
from testdata import sample  # noqa: E402

ok = fixture.ok
site = "site-res"
fixture.store_bundle(os.path.join(os.environ["HOME"], "demo_root"))
k = sample.enqueue("removal/copy")
assert not fixture.take(site, k, "tok")[0]
Q.ST().claim_put(k, dict(Q.claim_info(k), kept_failure=None))
t = next(x for x in Q.local_status()["tasks"] if x["key"] == k)
snap = dict(taskq={Q.queue_host(): dict(tasks=[t], enabled=True)}, jobs={R.M.hub(): []})
worker = R.S.sendable(t["spec"])
good = dict(accepted=True, claim_token="tok", staged=time.time(), remote_added=123.0, frozen=R.RT.frozen_placement(t["spec"], worker))
deleting = dict(good, drop_pending="tok", drop_if_idle=[123.0, "free"])


def put(rec):
    G.update_state(lambda st: st.setdefault("keys", {}).setdefault(site, {}).update({k: rec}), "keys")


def report(state=None):
    rows = [] if state is None else [dict(key=k, added=123.0, state=state, nice=t["nice"], spec=worker)]
    if state == "stopped":
        rows[0].update(stopped="2026-12-23 01:02:03 user", worker_held=False)
    return dict(taskq=dict(tasks=rows), tasks={})


def plan(state, queue=snap):
    st = G.load_state("keys")
    return fixture.relay_plan(queue, site, report(state), st), st


for suspect in (deleting, dict(good, claim_token="different"), dict(good, accepted="invalid")):
    put(suspect)
    from unittest import TestCase
    with TestCase().assertRaises(R.RT.RelayError):
        R.RT.check_claim(site, k, "tok", transfer=True)
put(good)
R.RT.check_claim(site, k, "tok", transfer=True)
ok("a historical null alone does not freeze an intact assignment; removal and unknown records still block", True)

for bad in (dict(deleting, drop_pending="other"), dict(deleting, drop_if_idle=[456., "free"]),
            dict(deleting, drop_if_held="other"), dict(good, drop_if_idle=[123., "free"]),
            dict(deleting, dropped=time.time())):
    put(bad)
    (acts, stuck), _ = plan("stopped")
    ok("an inconsistent removal is only reported", G.record(k, bad) is None and not acts and bool(stuck))

for idle in ("input", "stopped"):
    put(dict(deleting, drop_if_idle=[123.0, idle]))
    (acts, stuck), _ = plan("stopped")
    ok(f"an idle removal confirmed for a resting {idle} copy (a pause's withdraw) is carried on",
       [a["op"] for a in acts] == ["drop"] and not stuck, (acts, stuck))
put(deleting)
for state in ("free", "stopped", "done"):
    (acts, stuck), st = plan(state)
    ok(f"a {state} copy being removed: only the removal, retried, and the claim released after it",
       [(a["op"], a.get("gone"), bool(a.get("release"))) for a in acts] == [("drop", False, True)] and not stuck, (acts, stuck))
    if state == "free":
        ok("... the Hub cannot start workers for it", k in R.unsafe_worker_targets(snap, site, report(state), st, live=True))
    ok(f"... it is no live copy in the full view or the targeted refresh ({state})",
       k not in R.site_view(site, report(state), st) and k not in R.HS.progress_ids().get(site, {}))
(acts, _), _ = plan(None)
ok("gone from a complete report: its removal is confirmed", [(a["op"], a.get("gone")) for a in acts] == [("drop", True)], acts)

with patch.object(R.RM, "edit", return_value=R.RM.Edit("ok", "accepted", added=123.0)) as edit:
    R.execute(site, [dict(op="rresume", key=k, added=123.0, stopped="2026-12-23 01:02:03 user")], snap)
    R.execute(site, [dict(op="rnice", key=k, added=123.0, nice=t["nice"] + 1)], snap)
    ok("a resume or priority edit planned before the removal is not sent", not edit.called, edit.call_args_list)

calls = []


def answer(*a, **kw):
    calls.append((a[1], kw))
    return replies.pop(0)


with patch.object(R.RM, "edit", side_effect=answer), patch.object(R.RM, "op", return_value=True):
    (retry, _), _ = plan("free")
    retry = [dict(a, placement=R.Placement.of(good), added=123.) for a in retry]
    replies = [R.RM.Edit("refused", "not idle")]
    msg = R.RT.drop_remote(site, k, note="test")
    rec = G.load_state("keys")["keys"][site].get(k)
    ok("the retry keeps the original idle condition; refused once the copy is no longer idle, the removal record is cleared",
       calls[-1] == ("remove", dict(idle=[123.0, "free"])) and msg and rec and "drop_pending" not in rec, (calls, msg, rec))
    replies = [R.RM.Edit("refused", "stale plan")]
    R.execute(site, retry, snap)
    ok("a refused retry cannot be replayed as an unconditional removal", len(calls) == 1 and Q.claim_info(k), calls)
    put(deleting)
    Q.ST().claim_put(k, dict(Q.claim_info(k), kept_failure=None))
    replies = [R.RM.Edit("absent")]
    ok("a copy already gone confirms the removal and retires the placement",
       R.RT.drop_remote(site, k, gone=True, note="test") is None and k not in G.load_state("keys")["keys"].get(site, {}))

put(good)
with patch.object(R.RM, "edit") as edit:
    refused = R.RT.drop_remote(site, k, synced="failed-1")
    try:
        R.RT.abandon(site, k, Placement.of(good))
        abandoned = True
    except R.RT.RelayError:
        abandoned = False
    ok("an accepted copy is never abandoned, and a removal that must first return its progress waits for that receipt",
       refused and not abandoned and not edit.called and G.load_state("keys")["keys"][site][k] == good, (refused, edit.call_args_list))

assert not fixture.lease(["release", "--worker", site, k], "tok")[0]
assert not intents.main(["rm", k]) and Q.find_task(k) is None
empty = dict(snap, taskq={Q.queue_host(): dict(tasks=[], enabled=True)})
for name, rec, want in (("drop_pending", dict(good, drop_pending="tok"), [("drop", True)]),
                        ("dropped", dict(good, dropped=time.time()), [("drop", True)])):
    put(rec)
    (acts, stuck), st = plan(None, empty)
    ok(f"no Hub claim, a recorded removal ({name}): driven to its confirmation and cleanup",
       [(a["op"], a.get("gone")) for a in acts] == want and not stuck, (acts, stuck))
put(good)
(acts, stuck), st = plan(None, empty)
ok("no Hub claim, accepted, not listed, nothing records its removal: kept, protected and reported",
   not acts and any("nothing records its removal" in v["msg"] for v in stuck.values()) and k in ws.blocking_keys([], [], st),
   (acts, stuck))

mutable = copy.deepcopy(good)
ident = G.record(k, mutable)
mutable["frozen"]["store"]["key"] = "different"
ok("a definition changed in place is judged again", G.record(k, mutable) is None and not ident.same(k, mutable))
fresh = dict(good, accepted=False, remote_added=None)
ok("an acceptance time of 0 names no executor submission", not ExecutorSubmission(Placement.of(fresh), 0).matches(k, fresh)
   and ExecutorSubmission(Placement.of(fresh), 5.0).matches(k, fresh))
fixture.finish()

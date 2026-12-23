"""Executor copy identity, report trust and Hub-done publication across wait, the workspace guard, advance and dispatch."""
import os
import time
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
os.environ["DEMO_DATA_DIR"] = os.path.join(os.environ["HOME"], "data")
for sub in ("monitor", "sites", "sync"):
    import sys
    sys.path.insert(0, os.path.join(fixture.CORE, sub))
import advance as A  # noqa: E402
import pipeline  # noqa: E402
import proto as P  # noqa: E402
import relay as R  # noqa: E402
import relay_flow as RF  # noqa: E402
import relay_store as G  # noqa: E402
import relay_transfer as RT  # noqa: E402
import taskq as Q  # noqa: E402
import taskstate as TS  # noqa: E402
import tasklog  # noqa: E402
import wait  # noqa: E402
import ws  # noqa: E402
from testdata import sample  # noqa: E402

ok = fixture.ok
site = "site-res"
root = Path(os.environ["DEMO_DATA_DIR"]) / "work" / "chain"
root.mkdir(parents=True)
fixture.store_bundle(os.path.join(os.environ["HOME"], "demo_root"))
(root / P.WS_FILE).write_text('[[step]]\ncommand = "a"\n[[step]]\ncommand = "b"\n')
assert pipeline.execute(pipeline.parse([str(root)])) == 0
first, = Q.read_tasks()
key = first["key"]
assert Q.run(["take", "--worker", site, "--token", "abc", key])[0] == 0
(root / ws.done_rel(1)).parent.mkdir(parents=True, exist_ok=True)
(root / ws.done_rel(1)).touch()
now = time.time()
hub = Q.local_status()
t, = hub["tasks"]
assert t["state"] == P.S_DONE and t["assigned"] == site
s = dict(taskq={Q.queue_host(): hub}, jobs={R.M.hub(): []})
live = dict(key=key, state="claimed", worker="worker", since=now, added=now)


def place(**rec):
    G.update_state(lambda st: st.setdefault("keys", {}).setdefault(site, {}).update(
        {key: dict(claim_token="abc", accepted=True, staged=now, remote_added=now, **rec)}), "keys")


def unplace():
    G.update_state(lambda st: st.setdefault("keys", {}).setdefault(site, {}).pop(key, None), "keys")


def state():
    return (wait.snapshot([key])[0][key][0], key in ws.blocking_keys([t], [], G.load_state("keys")),
            len(A.plan(s)[0]))


place()
cases = [("a report without a task list", dict(time=now)),
         ("an expired empty report", dict(time=now - 2 * P.SITE_FRESH, tasks={})),
         ("an empty report from before the placement", dict(time=now - 10, tasks={})),
         ("a report that could not be decoded", dict(time=now, tasks="{")),
         ("an unavailable site", dict(time=now, tasks={}, unavailable=True))]
for what, report in cases:
    R.HS.put_site(site, report)
    ok(f"{what} proves nothing: wait, the workspace guard and advance all hold", state() == ("unobserved", True, 0), state())
G.update_state(lambda st: st["keys"][site][key].update(staged=time.time() + 5), "keys")
R.write_status(site, dict(taskq=dict(tasks=[]), tasks={}), G.load_state("keys"))
ok("a same-token placement rebuilt after the report keeps waiting", state()[0] == "unobserved", state())
G.update_state(lambda st: st["keys"][site][key].update(staged=now), "keys")
R.write_status(site, dict(taskq=dict(tasks=[]), tasks={}), G.load_state("keys"))
ok("a fresh complete empty report after the placement lets wait finish", state()[0] == "done", state())
place(fetch_status="confirmed")
R.HS.put_site(site, dict(time=now - 2 * P.SITE_FRESH, tasks={}))
ok("a confirmed delivery needs no fresh report", state()[0] == "done", state())

unplace()
R.HS.put_site(site, dict(time=now - 2 * P.SITE_FRESH))
ok("a retired assignment without a fresh report is published", state() == ("done", False, 1), state())
R.write_status(site, dict(taskq=dict(tasks=[live]), tasks={}), G.load_state("keys"))
ok("a fresh report of a live copy without a placement blocks wait, the workspace and advance",
   state() == ("unobserved", True, 0), state())
did, why = A.run(s)
ok("advance does not queue the successor and says why after a delay", did == [] and list(why) == [P.alert_id("ws", "held", ws.key_of(str(root), 2))]
   and why[P.alert_id("ws", "held", ws.key_of(str(root), 2))]["after"] > 0 and [x["key"] for x in Q.read_tasks()] == [key], why)
s2 = R.index_queue(dict(s, taskq={Q.queue_host(): Q.local_status()}, st=G.load_state("keys"), src={R.M.hub(): dict(tasks={})}))
ok("dispatch lists no candidate", R.candidates(s2, {site: dict(rt=R.remote_rows(dict(taskq=dict(tasks=[live]))))}, {},
                                              time.time(), {}, {}, {}, {}, {}, None) == [])
successor = dict(key=ws.key_of(str(root.relative_to(Path(os.environ["DEMO_DATA_DIR"]))), 2), recipe=P.WS_RECIPE)
blocked = ws.blocking_keys([t], [], G.load_state("keys"))
ok("an already queued successor stays held by the same guard",
   ws.wait_reasons([successor["key"]], [t, successor], blocked).get(successor["key"]) is not None)
other = root.parent / "other"
other.mkdir()
(Path(os.environ["DEMO_DATA_DIR"]) / "cache").mkdir()
(other / P.WS_FILE).write_text('[[mounts]]\nsource="../../cache"\ntarget="c"\nmode="rw"\n[[step]]\ncommand = "a"\n')
assert pipeline.execute(pipeline.parse([str(other)])) == 0
peer = next(x for x in Q.local_status()["tasks"] if x["key"] != key)
rw = dict(params=dict(t["spec"]["params"], mounted=peer["spec"]["params"]["mounted"]))
why = ws.wait_reasons([peer["key"]], [dict(t, spec=dict(t["spec"], **rw)), peer], blocked)
ok("another workspace writing the same mount waits for the held copy", why.get(peer["key"], {}).get("code") == "mount", why)
R.write_status(site, dict(taskq=dict(tasks=[]), tasks={}), G.load_state("keys"))
queued, _ = A.run(s)
ok("once the protection lifts advance queues the successor exactly once",
   len(queued) == 1 and A.run(dict(s, taskq={Q.queue_host(): Q.local_status()}))[0] == [], queued)

legacy = sample.enqueue("audit/legacy")
token = "claim-legacy"
assert not Q.run(["take", "--worker", site, "--token", token, legacy])[0]
lt = next(x for x in Q.local_status()["tasks"] if x["key"] == legacy)
snap = dict(taskq={Q.queue_host(): dict(tasks=[lt], enabled=True)}, jobs={R.M.hub(): []})
worker = R.S.sendable(lt["spec"])
frozen = RT.frozen_placement(lt["spec"], worker)
logname = Path(P.task_log(legacy, "other-worker")).name


def record(**rec):
    G.update_state(lambda st: st.setdefault("keys", {}).setdefault(site, {}).update(
        {legacy: dict(dict(claim_token=token, staged=time.time()), **rec)}), "keys")


def legacy_report(state, dry=False):
    st = G.load_state("keys")
    row = dict(key=legacy, added=123.0, state=state, nice=lt["nice"], spec=worker)
    if state == "claimed":
        row.update(worker="other-worker", beat=time.time())
    if state == "stopped":
        row.update(stopped="2026-01-01 12:00:00 user", worker_held=False)
    rs = dict(taskq=dict(tasks=[row]), tasks={}, tails={legacy: {logname: ["line"]}} if state == "claimed" else {})
    with patch.object(R, "observe_envs", return_value=({}, {}, {})):
        R.project_report(snap, site, dict(rs=rs, wse=(), observed=time.time()), st, dry)
    views, _ = R.HS.view_sites()
    obs = TS.observe([lt], datetime.now(), views, [])[legacy]
    unsafe = R.unsafe_worker_targets(snap, site, rs, st, live=True)
    acts, stuck = fixture.relay_plan(snap, site, rs, G.load_state("keys"), view=R.site_view(site, rs, st))
    return dict(rec=G.load_state("keys")["keys"][site][legacy], word=obs["word"],
                logs=len(list(tasklog.active_tails(legacy, views))), unsafe=unsafe,
                ops=[a for a in acts if a["key"] == legacy], stuck=[v for k, v in stuck.items() if legacy in k])


other_store = sample.frozen("audit/other")["store"]
BAD = (("accepted without an executor entry time", dict(accepted=True, frozen=frozen)),
       ("accepted without a frozen definition", dict(accepted=True, remote_added=123.0)),
       ("with no acceptance field", dict(frozen=frozen)),
       ("with an empty frozen store", dict(accepted=True, remote_added=123.0, frozen=dict(version=1, store={}))),
       ("with a boolean format version", dict(accepted=True, remote_added=123.0, frozen=dict(frozen, version=True))),
       ("with a valid definition of another task", dict(accepted=True, remote_added=123.0, frozen=dict(version=1, store=other_store))),
       ("whose worker definition names another task", dict(accepted=True, remote_added=123.0,
                                                           frozen=dict(frozen, worker=R.S.sendable(other_store)))),
       ("with a zero executor time", dict(accepted=True, remote_added=0, frozen=frozen)),
       ("with a boolean executor time", dict(accepted=True, remote_added=True, frozen=frozen)),
       ("with a text acceptance", dict(accepted="yes", remote_added=123.0, frozen=frozen)),
       ("with an executor time but no acceptance", dict(accepted=False, remote_added=123.0, frozen=frozen)),
       ("with a zero staging time", dict(accepted=True, remote_added=123.0, frozen=frozen, staged=0)),
       ("with an empty token", dict(accepted=True, remote_added=123.0, frozen=frozen, claim_token="")))
for what, rec in BAD:
    record(**rec)
    before = G.load_state("keys")["keys"][site][legacy]
    for state_ in ("claimed", "free", "stopped", "done"):
        got = legacy_report(state_)
        ok(f"a copy {what} ({state_}) is isolated: no progress, logs or action, reported, its record untouched",
           got["rec"] == before and got["word"] != "running" and got["logs"] == 0 and got["ops"] == [] and len(got["stuck"]) == 1
           and (got["unsafe"] == [legacy]) == (state_ == "free"), got)
    got = legacy_report("free", dry=True)
    ok(f"a dry run of a copy {what} changes nothing either", got["rec"] == before and got["ops"] == [], got)
def refused_everywhere(what):
    """Fetch (full, partial, orphan), resend and drop of the current record: refused before any executor or Store call."""
    before = G.load_state("keys")["keys"][site][legacy]
    calls = []

    def called(name):
        return lambda *a, **kw: calls.append(name) or {}
    with patch.object(RT.RM, "op", called("list")), patch.object(RT.RM, "store_op", called("publish")), \
            patch.object(RT.RM, "edit", called("edit")), patch.object(RT.RM, "verify", called("verify")):
        refusals = 0
        for kw in (dict(token=token), dict(token=token, partial="failed"), dict(placement=G.placement_id(site, legacy, before) or "none")):
            try:
                RT.fetch(site, legacy, say=lambda _: None, **kw)
            except RT.RelayError:
                refusals += 1
        try:
            RT.resend(site, say=lambda _: None, only=legacy, token=token)
        except RT.RelayError:
            refusals += 1
        dropped = RT.drop_remote(site, legacy)
    after = G.load_state("keys")["keys"][site][legacy]
    ok(f"a copy {what}: fetch, resend and drop are refused before listing, publishing or editing; no receipt",
       refusals == 4 and calls == [] and after == before and "fetch_status" not in after and "orphan_receipt" not in after
       and (dropped is not None or before.get("drop_pending") or before.get("dropped")), (refusals, calls, dropped, after))


for what, rec in BAD:
    record(**rec)
    refused_everywhere(what)
G.update_state(lambda st: st["keys"][site].update({legacy: {}}), "keys")
refused_everywhere("whose record is empty")
for what, rec in (("being dropped", dict(drop_pending=token)), ("already dropped", dict(dropped=time.time()))):
    record(accepted=True, remote_added=123.0, frozen=frozen, **rec)
    ok(f"a copy {what} is a current record, never fetched", G.record(legacy, G.load_state("keys")["keys"][site][legacy]).dropping)
    before = G.load_state("keys")["keys"][site][legacy]
    calls = []
    with patch.object(RT.RM, "op", lambda *a, **kw: calls.append("list")), patch.object(RT.RM, "store_op", lambda *a, **kw: calls.append("publish")):
        for kw in (dict(token=token), dict(placement=G.placement_id(site, legacy, before))):
            try:
                RT.fetch(site, legacy, say=lambda _: None, **kw)
                calls.append("fetched")
            except RT.RelayError:
                pass
    ok(f"a copy {what}: no listing, publication or receipt", calls == [] and G.load_state("keys")["keys"][site][legacy] == before, calls)

record(accepted=True, remote_added=123.0, frozen=frozen)
listing = dict(done=True, items=[], links=[], mounted_dirs=[])
for change, edit in (("its staging", dict(staged=time.time() + 5)), ("its executor entry", dict(remote_added=124.0)),
                     ("its frozen definition", dict(frozen=RT.frozen_placement(dict(lt["spec"], cmd="other"), worker))),
                     ("its acceptance", dict(accepted=False, remote_added=None)), ("a removal", dict(drop_pending=token))):
    record(accepted=True, remote_added=123.0, frozen=frozen)
    published, listed = [], []

    def concurrent(*a, **kw):
        listed.append(a)
        G.update_state(lambda st: st["keys"][site][legacy].update(
            {k: v for k, v in edit.items() if v is not None}) or [st["keys"][site][legacy].pop(k) for k, v in edit.items() if v is None], "keys")
        return listing
    with patch.object(RT.RM, "op", concurrent), patch.object(RT.RM, "store_op", lambda *a, **kw: published.append(a)):
        try:
            RT.fetch(site, legacy, token=token, say=lambda _: None)
            published.append("fetched")
        except RT.RelayError:
            pass
    rec_ = G.load_state("keys")["keys"][site][legacy]
    ok(f"a change of {change} while listing results stops the fetch before the Store: no publish, no receipt",
       listed and published == [] and "fetch_status" not in rec_, (listed, published, rec_))
record(accepted=True, remote_added=123.0, frozen=frozen)
published = []
with patch.object(RT.RM, "op", lambda *a, **kw: listing), patch.object(RT.RM, "store_op", lambda *a, **kw: published.append(a)):
    try:
        RT.fetch(site, legacy, token=token, say=lambda _: None)
    except RT.RelayError:
        pass
ok("control: the unchanged current copy reaches the Store", len(published) == 1, published)
G.update_state(lambda st: st["keys"][site][legacy].pop("fetch_status", None), "keys")
record(accepted=True, remote_added=123.0, frozen=frozen)
lease = Q.claim_info(legacy)
with patch.object(RT.taskq, "claim_info", return_value=dict(lease, token="someone-else")), \
        patch.object(RT.RM, "op", side_effect=AssertionError("listed")), patch.object(RT.RM, "store_op", side_effect=AssertionError("published")):
    try:
        RT.fetch(site, legacy, token=token, say=lambda _: None)
        lost = False
    except RT.RelayError:
        lost = True
ok("without Hub ownership of the claim a fetch lists and publishes nothing", lost)
record(accepted=True, remote_added=123.0)
G.update_state(lambda st: st.setdefault("keys", {}).setdefault(site, {})[legacy].update(remote_added=123.0), "keys")
ok("a record without a frozen definition gets no targeted refresh", legacy not in R.HS.progress_ids().get(site, {}))
record(accepted=True, remote_added=123.0, frozen=frozen)
ok("a current accepted record does", legacy in R.HS.progress_ids().get(site, {}))
record(accepted=False, frozen=frozen)
got = legacy_report("free")
ok("a lost add reply in the current protocol is verified again against the frozen definition, without an alert",
   [(a["op"], a.get("verify")) for a in got["ops"]] == [("stage", True)] and got["stuck"] == [] and got["unsafe"] == [legacy], got)
ok("until then nothing is filled in", got["rec"].get("remote_added") is None and got["rec"]["accepted"] is False, got)
record(accepted=False)
got = legacy_report("free")
ok("a pending acceptance without a frozen definition is reported and not verified", got["ops"] == [] and len(got["stuck"]) == 1, got)
F = RF.Placement(token, 5.0)
ok("a first acceptance may record the executor time",
   RF.ExecutorSubmission(F, 7.0).matches(legacy, dict(claim_token=token, staged=5.0, accepted=False, frozen=frozen)))
ok("an exact recheck of an accepted copy does not borrow the reply's time",
   not RF.ExecutorSubmission(F, 7.0).matches(legacy, dict(claim_token=token, staged=5.0, accepted=True, frozen=frozen)))
ok("and compares the recorded one", RF.ExecutorSubmission(F, 7.0).matches(legacy, dict(claim_token=token, staged=5.0, accepted=True, remote_added=7.0, frozen=frozen))
   and not RF.ExecutorSubmission(F, 7.0).matches(legacy, dict(claim_token=token, staged=5.0, accepted=True, remote_added=8.0, frozen=frozen)))
ok("a submission never matches a record of another definition or one being removed",
   not RF.ExecutorSubmission(F, 7.0).matches(legacy, dict(claim_token=token, staged=5.0, accepted=False, frozen=dict(version=1, store=other_store)))
   and not RF.ExecutorSubmission(F, 7.0).matches(legacy, dict(claim_token=token, staged=5.0, accepted=True, remote_added=7.0, frozen=frozen,
                                                                drop_pending=token)))
record(accepted=True, remote_added=123.0, frozen=frozen)

st = G.load_state("keys")
R.write_status(site, dict(taskq=dict(tasks=[dict(key=legacy, added=999.0, state="claimed", worker="other")]), tasks={}), st)
ident = R.HS.progress_ids()[site][legacy]
before = R.HS.view_sites()[0][site]
reply = R.lease_view(dict(state="done", worker_held=False), token, time.time())
count, _ = R.HS.merge_progress({site: ({legacy: ident}, time.time(), {legacy: reply})})
views, _ = R.HS.view_sites()
ok("a verified targeted update replaces the old conflict in the persisted view",
   count == {site: 1} and views[site]["tasks"][legacy]["state"] == "done" and legacy not in views[site]["unmatched"], views[site])
ok("the targeted update keeps the site time", views[site]["time"] == before["time"])
fresh = time.time()
claimed = [dict(key="trust/late", state=P.S_CLAIMED, assigned=site, claim_token="z", since=fresh)]
words = {when: TS.compute(claimed, {site: dict(time=when, tasks={})}, datetime.fromtimestamp(fresh + 1))["trust/late"]["word"]
         for when in (fresh - 5, fresh + 0.5)}
ok("an empty report older than the assignment proves nothing; a later one means not yet there",
   words == {fresh - 5: TS.UNOBSERVED, fresh + 0.5: TS.SENDING}, words)
fixture.finish()

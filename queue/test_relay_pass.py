#!/usr/bin/env python3
"""Offline checks of relay's observation, scheduling and publication boundaries."""
import os
from unittest.mock import patch

from testdata import fixture, sample as SA

fixture.use_hub()
os.environ["TASKQ_STATE"] = fixture.tmpdir()
import relay as R  # noqa: E402

sites = ["site-res", "site-slurm"]
tasks = [dict(key=n, state="claimed", assigned=n, claim_token=n, added=1, nice=0) for n in sites]
snapshot = dict(ok={"hub": True}, taskq={"hub": dict(enabled=True, tasks=tasks)})
reports = {n: dict(bundle="new", taskq=dict(tasks=[dict(key=n, state="free", added=5.0)])) for n in sites}
R.ST.update_state(lambda st: st.update(keys={n: {n: dict(claim_token=n, staged=1, accepted=True, remote_added=5.0,
                                                                 frozen=SA.frozen(n))} for n in sites},
                                       refused={n: {n: dict(bundle="old")} for n in sites}), "keys", "refused")
decisions = {"queued": dict(op="wait", kind="full", why=None, added=2, by_site=[(sites[0], dict(code="full"))]),
             "ready": dict(op="take", site=sites[1], added=3)}

with patch.object(R.RM, "unreachable", return_value=None), patch.object(R.RM, "op") as status:
    errors = {}
    for incomplete in ({}, {"taskq": {}}, {"taskq": {"tasks": [], "unreadable_rows": 1}}):
        status.return_value = incomplete
        assert R.remote_status(sites[0], errors=errors) is None and sites[0] in errors
    status.return_value = {"taskq": {"tasks": []}}
    assert R.remote_status(sites[0], errors=errors) is not None and not errors
    fixture.passed("incomplete executor reports never stand in for a confirmed empty queue")


def assign(s, ctxs, stuck, placed, *, dry):
    assert list(ctxs) == sites and not stuck
    for name, c in ctxs.items():
        assert c["st"] is s["st"] and set(c["st"]["last_ok"]) == set(sites)
        assert not R.RT.refused(c["st"], name)
        assert s["by_key"][name] is s["assigned"][name][name]
        assert c["rt"][name] is reports[name]["taskq"]["tasks"][0]
        assert c["view"][name]["claim_token"] == name and c["wse"] is s["wse"]
    placed["tasks"] = decisions
    return {}, {}


with (patch.object(R.M, "executors", return_value=sites),
      patch.object(R.switches, "window_drains", return_value=[]),
      patch.object(R, "bundle", return_value=None),
      patch.object(R, "cleanup", return_value=([], False)),
      patch.object(R, "observe_envs", return_value=({}, {}, {})),
      patch.object(R, "remote_status", side_effect=lambda n, *a, **kw: reports[n]),
      patch.object(R, "finish", return_value=([], {})) as finish,
      patch.object(R, "push_switches", return_value=([], {})) as push,
      patch.object(R, "assign", side_effect=assign) as choose,
      patch.object(R, "site_view", wraps=R.site_view) as view,
      patch.object(R.ST, "load_state", wraps=R.ST.load_state) as load,
      patch.object(R.EV, "ws_of", wraps=R.EV.ws_of) as ws):
    lines, problems = R.run_all(snapshot)
    assert not problems and not lines and not snapshot["unread"], (lines, problems)
    assert load.call_count == ws.call_count == 1 and view.call_count == finish.call_count == len(sites)
    assert "by_key" not in snapshot and "st" not in snapshot
    stored = R.HS.placement()
    assert set(stored) == {"tasks", "t"} and stored["tasks"]["queued"]["added"] == 2
    assert all(R.HS.sites()[n]["tasks"][n]["claim_token"] == n for n in sites)
    fixture.passed("one workspace scan and one post-deployment Hub snapshot, one view per site")

    with patch.object(R.HS, "put_site") as put:
        lines, problems = R.run_all(snapshot, dry=True)
        assert not problems and lines == ["queued: site-res: full; not sent"], (lines, problems)
        assert not put.called and R.HS.placement() == stored
    fixture.passed("dry scheduling explains unsent tasks from the same decisions without publishing")

    with patch.object(R.HS, "progress_ids", wraps=R.HS.progress_ids) as ids, patch.object(R.RM, "op") as op:
        assert R.observe(snapshot) == [] and ids.call_count == 1 and not op.called
    fixture.passed("a single Hub read excludes placements without verified executor submission timestamps")

    n = sites[0]
    c = dict(rs=reports[n], observed=1, wse=[])
    changed = dict(keys={n: {n: dict(staged=2, claim_token="replacement")}})
    with patch.object(R.HS, "put_site") as put:
        R.project_report(snapshot, n, c, changed, False)
        R.reconcile(dict(snapshot, blocking=dict(keys=set(), failed=set())), n, c, changed)
        assert c["rs"] is None and not c["acts"] and not c["view"] and not put.called
    fixture.passed("a replacement staged during observation cannot inherit the old report")

    choose.reset_mock()
    finish.reset_mock()
    load.side_effect = OSError("cannot read placement")
    _, problems = R.run_all(snapshot)
    assert problems and snapshot["unread"] == sites and not choose.called and not finish.called
    assert [call.args[:2] for call in push.call_args_list] == [(name, None) for name in sites]
    fixture.passed("failed Hub snapshot preserves hard-stop fallback and suppresses scheduling")

with (patch.object(R.M, "executors", return_value=sites),
      patch.object(R.switches, "window_drains", return_value=[]),
      patch.object(R, "bundle", return_value=None),
      patch.object(R, "cleanup", return_value=([], False)),
      patch.object(R, "observe_envs", return_value=({}, {}, {})),
      patch.object(R, "remote_status", side_effect=lambda n, *a, **kw: reports[n]),
      patch.object(R, "finish", return_value=([], {})),
      patch.object(R, "push_switches", return_value=([], {})),
      patch.object(R, "assign", return_value=({}, {})),
      patch.object(R, "wind_down", wraps=R.wind_down) as wd):
    store = R.M.store()
    R.switches.put("pause", store, "on", why_="disk")
    R.run_all(dict(snapshot, taskq={"hub": dict(enabled=True, tasks=[])}))
    assert [c.args[1:3] for c in wd.call_args_list if c.args[1] == store] == [(store, None)], wd.call_args_list
    assert R.switches.pause(store)["state"] == R.proto.PAUSE_STATE[R.proto.PAUSE_DONE], R.switches.pause(store)
    R.switches.drop("pause", store)
    fixture.passed("a pass winds down a pausing machine it does not read (a pure Store) and completes its pause")

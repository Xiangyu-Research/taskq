#!/usr/bin/env python3
"""Replay the Hub event stream without touching a real queue, remote or notification service."""
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

CORE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(CORE / d) for d in ("monitor", "queue/testdata", "queue", "sites", "sync")]
import fixture  # noqa: E402

fixture.use_hub()
import hubloop as L  # noqa: E402
import health as H  # noqa: E402
import agent_box  # noqa: E402
import relay  # noqa: E402
P = L.P
ok = fixture.ok
T = 1_700_000_000


def loop(*timers):
    return L.Loop({}, lambda: None, lambda msg: None, T, timers=timers)


def finish(lp, when, rc=0, *, complete=True, running=1, reason=None, wrong=False, **extra):
    pr = lp.proc
    pr["p"].poll = lambda: rc
    pr["output"].write(json.dumps(dict(id="wrong" if wrong else pr["id"], complete=complete, running=running,
                                      reason=reason, observed=when, seconds=when-pr["start"], **extra)).encode())
    lp.check_pass(when)


with patch.object(L.subprocess, "Popen", side_effect=lambda *a, **kw: SimpleNamespace(pid=123, poll=lambda: None)), \
        patch.object(agent_box, "change_hints", return_value={}) as hints, patch.object(L.PU, "once", return_value=None) as send:
    lp = loop("progress", "housekeep")
    lp.running = 1
    counts, accepted = Counter(), Counter()
    for i in range(65):
        at = T + 11*i
        lp.wakes[f"cmd.submit.{i}"] = at
        lp.poll(at)
        counts[lp.proc["mode"]] += 1
        accepted.update(lp.proc["names"].keys())
        finish(lp, at + 10)
    ok("same 715s trace as the old 65/0/0 selection gives both overdue modes a turn",
       counts == {"schedule": 62, "progress": 2, "housekeep": 1}, counts)
    ok("all 65 commands are served once, including arrivals during upkeep",
       accepted == Counter(f"cmd.submit.{i}" for i in range(65)) and not lp.wakes, accepted)

    lp = loop()
    lp.poll(T)
    finish(lp, T + 1)
    for delta in (-3600, 3600):
        lp.offset = delta
        ok("wall jumps cannot advance or delay the fallback schedule",
           lp.select(T + P.PASS_EVERY - 1) is None and lp.select(T + P.PASS_EVERY) == "schedule")
    lp = loop()
    lp.offset = 1000
    lp.poll(T)
    finish(lp, T + 1, next_window=T + 1000 + 75)
    ok("worker hours wake the Hub on the wall clock before the fallback pass",
       lp.select(T + 74) is None and lp.select(T + 75) == "schedule")
    lp.poll(T + 75)
    finish(lp, T + 76)
    ok("a consumed hours deadline does not loop", lp.select(T + 100) is None)

    lp = loop("git")
    lp.sync_pending = True
    lp.git_result = dict(core=False, project=False)
    lp.git_done(T + 1)
    ok("an older remote check cannot authorize exec after the live checkout changes",
       lp.sync_pending and not lp.restart and lp.select(T + 1) == "recover")

    lp = loop()
    lp.poll(T, local_busy=True)
    ok("slow setup and local service probes allow startup scheduling", lp.proc["mode"] == "schedule")
    lp.ready.set()
    lp.poll(T + 2)
    ok("a candidate cannot overlap an unreaped pass", not lp.commit.is_set())
    finish(lp, T+10, running=6)
    lp.poll(T + 11, local_busy=True)
    ok("a file-changing setup fences publication", not lp.commit.is_set())
    lp.poll(T + 12)
    ok("publication has the next turn once local services drain", lp.commit.is_set())

    for auxiliary in ("eta", "ping", "setup"):
        lp = loop()
        lp.ready.set()
        if auxiliary != "setup":
            setattr(lp, auxiliary, SimpleNamespace(is_alive=lambda: True))
        lp.wakes["cmd.submit.one"] = T
        lp.poll(T, local_busy=auxiliary == "setup")
        ok(f"waiting for {auxiliary} leaves the current checkout available", lp.proc and lp.proc["mode"] == "schedule")
        lp.eta = lp.ping = None
        lp.wakes["cmd.submit.two"] = T+1
        lp.poll(T+1)
        ok("publication waits for the old writer", not lp.commit.is_set())
        finish(lp, T+2)
        lp.poll(T+3)
        ok("publication has priority over new submissions when safe",
           lp.commit.is_set() and not lp.proc and "cmd.submit.two" in lp.wakes)

    lp = loop("progress")
    lp.running, lp.last_start, lp.last_end, lp.timers["progress"] = 1, T, T + 12, T
    hints.reset_mock()
    for i in range(13, 26):
        lp.poll(T+i)
    ok("13 ticks sample Agent hints four times and still refresh at 25s",
       hints.call_count == 4 and lp.proc["mode"] == "progress", hints.call_count)
    finish(lp, T+26, complete=False)

    lp = loop()
    name = L.HS.poke("poke", "wait")
    lp.poll(T)
    finish(lp, T+1, P.EXIT["pass_busy"])
    lp.poll(T+2)
    ok("lock contention has no final receipt or second writer", name in lp.wakes and not lp.proc and not os.path.exists(L.receipt(name)))
    lp.poll(T+1+P.PASS_GAP)
    finish(lp, T+22, running=6)
    lp.start("progress", T+30)
    finish(lp, T+34, complete=False, running=None)
    with patch.object(L.C, "hub_run", return_value=42), patch.object(L.HS, "poke", return_value=name), \
            patch.object(L.cfg, "hub_run_state", return_value=lp.beat):
        ok("late waiter sees its own terminal result after progress and consumes it",
           L.main(["--wait"]) == 0 and not os.path.exists(L.receipt(name)))
    lp.start("schedule", T+40)
    finish(lp, T+42, wrong=True, running=0)
    ok("a mismatched round never overwrites last valid evidence", lp.running == 6 and lp.last_success == T+22)
    lp.start("schedule", T+50)
    finish(lp, T+51, complete=False, running=None, reason="Hub jobs unavailable")
    ok("exit zero without a global decision cannot renew scheduling or reset active count",
       lp.running == 6 and lp.last_success == T+22 and lp.beat["loop"]["blocked"] == "Hub jobs unavailable")
    lp.start("schedule", T+60)
    finish(lp, T+61, running=0)
    ok("an authoritative empty queue is healthy", lp.running == 0 and lp.last_success == T+61 and not lp.failure)

    for pending in (False, True):
        lp = loop()
        lp.restart = pending
        if not pending:
            lp.poll(T)
            finish(lp, T+1, 1, complete=False)
        limit = P.PASS_EVERY + P.PASS_SLOW
        lp.poll(T + limit - 1)
        ok("startup grace is a full schedule period plus slow threshold", not lp.alerts)
        lp.poll(T + limit)
        lp.delivery.join(5)
        ok("early exit or pending restart is reported independently", "health:stalled" in lp.alerts and send.called)
        lp.restart = False
        if lp.proc:
            finish(lp, T + limit + 1, 1, complete=False)
        lp.start("housekeep", T+limit+2)
        finish(lp, T+limit+3, complete=False)
        ok("upkeep does not clear scheduling failure", "health:stalled" in lp.alerts)
        lp.start("schedule", T+limit+4)
        finish(lp, T+limit+5)
        ok("a real decision clears the stall", not lp.alerts)

    lp = loop()
    ordinary = L.HS.poke("poke")
    lp.poll(T)
    finish(lp, T+1)
    ok("ordinary wakes have no receipt files", not L.receipt(ordinary) and not list(Path(L.cfg.state(P.RECEIPTS)).iterdir()))

    lp = loop()
    a, b = [L.HS.poke("poke", "wait") for _ in range(2)]
    lp.poll(T)
    real_write = L.C.write_json

    def fail_one(path, *args, **kwargs):
        if path == L.receipt(a):
            raise OSError("full")
        real_write(path, *args, **kwargs)

    with patch.object(L.C, "write_json", fail_one):
        finish(lp, T+1)
    with (patch.object(L.C, "hub_run", return_value=42), patch.object(L.cfg, "hub_run_state", return_value=lp.beat),
          patch.object(L.HS, "poke", side_effect=[a, b, a, a])):
        ok("coalesced waiters get independent receipt outcomes on a partial write failure",
           L.main(["--wait"]) == 1 and L.main(["--wait"]) == 0)
        real_write(L.receipt(a), dict(lp.beat["last_pass"], names=[b]))
        ok("another nonce is never consumed as success", L.main(["--wait"]) == 1)
        os.unlink(L.receipt(a))
        lp.beat["last_pass"].pop("receipt_errors")
        with patch.object(L.time, "monotonic", side_effect=[0, 1, 1e9]), patch.object(L.time, "sleep"):
            ok("even the matching last_pass cannot substitute for a missing receipt", L.main(["--wait"]) == 1)

    for reason in ("Hub jobs unavailable", "assignment failed", "wrong round", "missing result"):
        lp = loop()
        name = L.HS.poke("poke", "wait")
        lp.poll(T)
        if reason == "missing result":
            lp.proc["p"].poll = lambda: 0
            lp.check_pass(T+1)
        else:
            finish(lp, T+1, complete=False, reason=reason, wrong=reason == "wrong round")
        with patch.object(L.C, "hub_run", return_value=42), patch.object(L.HS, "poke", return_value=name), \
                patch.object(L.cfg, "hub_run_state", return_value=lp.beat):
            rc, out, _ = fixture.capture(L.main, ["--wait"])
            ok(f"wait and supervisor agree on {reason}", rc == 1 and lp.failure in out and not lp.last_success)

with patch.object(L.PU, "push") as send, patch.object(L.PU, "logged"), patch.object(L.PU, "quiet", return_value=False), \
        patch.object(H.C, "format_problem", side_effect=["wrong", None, "wrong"]), patch.object(H.PR.D, "behind", return_value=None):
    ok("a real format recovery rearms the same fault",
       [H.format_refused(False) for i in range(3)] == [True, False, True] and send.call_count == 2)

ok("unreadable pause controls cannot retire the previous site observations",
   ("disk", None) in H.coverage(dict(controls=SimpleNamespace(error="read failed"))))
hub = H.M.hub()
site = "site-res"
old = P.alert_id("site", site, "down")
other = P.alert_id("site", "site-slurm", "down")
db = H.PR.open_db()
with patch.object(H, "push"), patch.object(H, "logged"):
    H.update({key: H.problem("contact lost") for key in (old, other)}, datetime.now(), db)
    for _ in range(2):
        s = dict(taskq={hub: dict(enabled=True, tasks=[dict(key="task", assigned=site, state="claimed")])},
                 ok={hub: True}, jobs={hub: []})
        with patch.object(relay.M, "executors", return_value=[site]), patch.object(relay.EV, "ws_of", return_value={}), \
                patch.object(relay, "prepare", side_effect=RuntimeError("fixture read error")), \
                patch.object(relay, "enforce_drains", return_value=([], {})), patch.object(relay, "pass_blocking", return_value={}), \
                patch.object(relay, "wind_down", return_value=(None, {})), patch.object(relay, "assign", return_value=({}, {})):
            _, issues = relay.run_all(s, dry=True)
        ok("single site failure is isolated", not s["decision"]["reason"] and ("contact", site) in H.coverage(s))
        H.update({k: H.from_step(v) for k, v in issues.items()}, datetime.now(), db, unseen=H.coverage(s))
    remaining = H.PR.problems(db)[0]
    ok("unknown contact freezes only that site's prior alarm", old in remaining and other not in remaining)
    for _ in range(2):
        H.update({}, datetime.now(), db)
    ok("confirmed recovery still clears the alarm", old not in H.PR.problems(db)[0])
db.close()
for enabled in (True, False):
    s = dict(now=datetime.now(), taskq={hub: dict(enabled=enabled, tasks=[])}, ok={hub: True}, jobs={hub: []})
    with patch.object(relay, "prepare_pass", return_value=(s, {})), patch.object(relay, "enforce_drains", return_value=([], {})), \
            patch.object(relay, "wind_down", return_value=(None, {})), patch.object(relay, "assign", return_value=({}, {})):
        relay.run_all(s, dry=True)
        ok("idle and deliberately disabled queues still yield a decision", not s["decision"]["reason"])
        with patch.object(relay, "assign", side_effect=RuntimeError("fixture")):
            relay.run_all(s, dry=True)
            ok("an internally caught planning failure withholds success and preserves evidence",
               s["decision"]["reason"] and ("relay", None) in H.coverage(s))
fixture.finish()

#!/usr/bin/env python3
"""Test overview.py: fixed config + a fake gather result, no machines."""
import json
import os
import sys
from datetime import datetime, timedelta
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue", "testdata"))
import fixture  # noqa: E402
fixture.use()
os.environ["HOME"] = fixture.tmpdir()  # health state (cfg.state) live under the temp HOME
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import overview as O  # noqa: E402
import events  # noqa: E402
import proto  # noqa: E402
import plain as PL  # noqa: E402

NOW = datetime(2026, 10, 16, 12, 0)


ok = fixture.ok


def ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def prog(final=False, epochs=100, end=NOW, total=1000):
    runs = [dict(start=ts(end - timedelta(hours=5)), end=ts(end), epochs_done=epochs, total=total,
                 tl=[[ts(end - timedelta(hours=3 - i / 10)), epochs - 30 + i] for i in range(30)])]
    return dict(final=final, runs=runs, metrics={"a": 0.8} if final else {}, debug={})


keys = [f"demo/run-{i}@1" for i in range(25)]
A, B, C = keys[0], keys[1], keys[2]

seg_first = "job 77_1 @ hub, task=x, part 1, env base, code abc1234, 2026-11-01 10:00:00"
s = dict(now=NOW, ok={"hub": True, "site-res": False}, why={"site-res": "unreachable"},
         gpus={"hub": [dict(gpu=0, uuid="u", util=90, mem=1000, apps=[])]},
         src={"hub": {"tasks": {A: prog(epochs=200), B: prog(final=True, epochs=1000)},
                      "seglogs": [dict(name=proto.safe(A) + "__77_part1.log", first=seg_first, trained=True),
                                  dict(name=proto.safe(A) + "__77_part1.log", first=seg_first, trained=True),
                                  dict(name=proto.safe(A) + "__78_part2.log", first="", trained=False),
                                  dict(name="other.log", first=seg_first)]}},
         taskq={"hub": dict(enabled=True, tasks=[dict(key=B, spec=dict(key=B, out="b",recipe="ws"), state="done", nice=0, assigned=None, note="", worker=None, host=None),
                                                 dict(key=A, spec=dict(key=A, out="a",recipe="ws"), state="claimed", nice=0, assigned="site-res", note="", added=123, claim_token="first"),
                                                 dict(key="extra/key", state="free", nice=5, assigned=None, note="", worker=None, host=None,
                                                      spec=dict(key="extra/key", out="extra/out", recipe="r"))] + [dict(key=k, nice=8, state="free", spec=dict(key=k, out=k,recipe="ws")) for k in (C, keys[4])])},
         jobs={"hub": [dict(id=1, name=f"relay_fetch:{A}", cmd="f", cwd="/", started=NOW.timestamp() - 600, step="relay_fetch", key=A,
                            to="site-res", label=f"relay_fetch:{A}",
                            state="running", rc=None, ended=None, pid=10, stop=None),
                       dict(id=2, name="hub-cpu", cmd="w", cwd="/", started=NOW.timestamp() - 900, state="failed", rc=1,
                            ended=NOW.timestamp() - 60, pid=11, stop=None)],
               "site-res": None},
         code={"main": "abc"})
relay = {"relay-site-res": dict(name="site-res", time=NOW.timestamp(), tasks={A: dict(prog(epochs=300), metrics={}, state="claimed", claim_token="first")}, seglogs=[])}
o = O.build(s, relay=relay)
line = json.dumps(o, ensure_ascii=False, default=str)
ok("overview v2 has no placeholder owner or checkpoint fields", tuple(o) == proto.OVERVIEW_TOP
   and o["version"] == proto.OVERVIEW_VERSION == 2 and not {"owner", "checkpoint"}.intersection(proto.OVERVIEW_TASK))
T = {t["key"]: t for t in o["tasks"]}
ok("each task has the fields in proto.OVERVIEW_TASK", all(tuple(t) == proto.OVERVIEW_TASK for t in o["tasks"]))
ok("each task has a word from taskstate (as taskq status shows it)", all(t["word"] in proto.TASK_WORDS.values() for t in o["tasks"]))
ok("all submitted tasks are there", set(keys[:3]) <= set(T) and "extra/key" in T)
ok("the copy with the most rounds wins (executor 300 > store 200)", T[A]["copy"]["where"] == O.M.label("site-res") and T[A]["copy"]["epochs"] == 300
   and T[A]["copy"]["source"] == "site-res" and tuple(T[A]["copy"]) == proto.OVERVIEW_COPY)
ok("progress = rounds / total; a running task has eta", abs(T[A]["progress"] - 0.3) < 1e-9 and T[A]["total"] == 1000 and T[A]["eta"])
ok("a finished task has progress 1 and no eta", T[B]["progress"] == 1.0 and T[B]["eta"] is None and T[B]["copy"]["final"])
ok("a task found nowhere has copy and progress null", T[C]["copy"] is None and T[C]["progress"] is None)
ok("rank counts only unfinished tasks", T[A]["queue"]["rank"] == 1 and T[B]["queue"]["rank"] is None and T["extra/key"]["queue"]["rank"] == 2)
ok("queue fields = proto.OVERVIEW_TASK_QUEUE", tuple(T[A]["queue"]) == proto.OVERVIEW_TASK_QUEUE and T[A]["queue"]["assigned"] == "site-res")
ok("part logs: the same part counted once, with commit and machine", [(p["job"], p["part"], p["commit"]) for p in T[A]["parts"]] == [("77", 1, "abc1234"), ("78", 2, None)]
   and all(tuple(p) == proto.OVERVIEW_PART for p in T[A]["parts"]))
ok("commits only from parts that trained", T[A]["commits"] == ["abc1234"])
ok("data: the store and its data dir", o["data"] == dict(machine="hub", path=os.environ["DEMO_DATA_DIR"]))
_J = {j["id"]: j for j in o["machines"][0]["jobs"]}
ok("machines: unreachable ones carry why and no jobs; hub is not an executor and scheduler is null",
   [(m["name"], m["scheduler"]) for m in o["machines"]] == [("hub", None), ("site-res", "resident")]
   and all(tuple(m) == proto.OVERVIEW_MACHINE for m in o["machines"])
   and o["machines"][1]["why"] == "unreachable" and o["machines"][1]["jobs"] is None)
ok("jobs keep their fields (times in seconds) and carry about: plain.label of the label, a job without one is about its name",
   _J[1]["started"] == NOW.timestamp() - 600 and _J[1]["state"] == "running"
   and _J[1]["about"] == [A, PL.step_name("relay_fetch"), None]
   and _J[2]["about"] == ["Other", "hub-cpu", None])
ok("sources: machines first, executors after", [(x["label"], x["kind"]) for x in o["sources"]][-1] == (O.M.label("site-res"), "relay"))
ok("problems are empty when there is no health record", o["health"] == dict(checked=None, problems=[]))
ok("JSON is one line and reads back", "\n" not in line and json.loads(line)["version"] == proto.OVERVIEW_VERSION)
ok("the text table has every task", all(k in O.text(o) for k in T))
relay["relay-site-res"]["tasks"][A].update(state="claimed", since=123.0)
T = {t["key"]: t for t in O.build(s, relay=relay)["tasks"]}
ok("the same executor snapshot supplies status and progress even if the database is older",
   T[A]["word"] == O.TS.RUNNING and T[A]["since"] == 123.0 and T[B]["since"] is None)

same_label = {
    "site-res": dict(time=NOW.timestamp(), label="Shared", tasks={"extra/key": prog(epochs=3), C: prog(epochs=5)}),
    "site-slurm": dict(time=NOW.timestamp(), label="Shared", tasks={C: prog(epochs=9)}),
}
for ordering in (same_label, dict(reversed(tuple(same_label.items())))):
    sources = O.relay_sources(NOW, ordering)
    with patch.dict(O.M.MACHINES["site-res"], label="Shared"), patch.dict(O.M.MACHINES["site-slurm"], label="Shared"):
        rows = {t["key"]: t for t in O.build(s, relay=sources)["tasks"]}
    ok("same display label retains independent relay sources and their best historical copies",
       len(sources) == 2 and rows["extra/key"]["copy"]["source"] == "site-res"
       and rows[C]["copy"]["source"] == "site-slurm"
       and rows[C]["copy"]["where"] == "Shared")

_off = O.build(dict(s, taskq={"hub": dict(s["taskq"]["hub"], enabled=False)}), relay=relay)
T = {t["key"]: t for t in _off["tasks"]}
ok("queue switch off: queued tasks keep their queue state and rank, the switch shows in queue.enabled",
   _off["queue"]["enabled"] is False and T[A]["queue"]["state"] == "claimed" and T["extra/key"]["queue"]["rank"] == 2)
_bad = O.build(dict(s, taskq={"hub": dict(s["taskq"]["hub"], unreadable_rows=1)}), relay=relay)
ok("an incomplete queue never gives misleading ranks", not _bad["tasks"] and "hub queue unreadable" in O.text(_bad))
import health as H  # noqa: E402
ok("progress snapshot: the hub queue not read -> nothing written", H.progress_snapshot(dict(s, taskq={"hub": None}), None) == 0)

# Record the display observations exactly as the monitor pass does, in an
# isolated database with explicit successive sample times.
_exp_db = H.PR.open_db()
R = O.M.store()
secondary = keys[4]


def _save_progress(src, at, collect=None, task=None):
    state = dict(s, src=src, collect=collect or {})
    if task:
        state["taskq"] = {"hub": dict(enabled=True, tasks=[task])}
    return events.snapshot(_exp_db, O.build(state, relay={}, progress_only=True), t=at)


def _xp(task):
    return _exp_db.execute("SELECT t,state,progress,site FROM progress WHERE key=? ORDER BY t", (task,)).fetchall()


w0 = prog(epochs=200)
w1 = prog(epochs=300)
_save_progress({R: dict(tasks={C: w0, secondary: w0})}, 100)
_save_progress({R: dict(tasks={secondary: w1}, stuck=[C])}, 101)
ok("unknown per-task file read retains last progress while an unrelated task still advances",
   [r[2] for r in _xp(C)] == [.2] and [r[2] for r in _xp(secondary)] == [.2, .3])
_save_progress({}, 102, collect={R: "fixture collect unavailable"})
_save_progress({R: dict(tasks={C: w0, secondary: w1}, errors={"@seglogs": "partial index"})}, 103)
ok("a complete collect outage and then recovery produce no extra progress gap",
   [r[0] for r in _xp(C)] == [100] and [r[0] for r in _xp(secondary)] == [100, 101])
_save_progress({R: dict(tasks={secondary: w1}, errors={"@seglogs": "index only"})}, 104)
ok("log-index issues do not stop a successful task scan from observing a removed file",
   [r[2] for r in _xp(C)] == [.2, None])
_save_progress({R: dict(tasks={C: w0, secondary: w1})}, 105)
_save_progress({}, 106, collect={R: "fixture collect unavailable"},
               task=dict(key=C, state=proto.S_CLAIMED, assigned="site-res", nice=0))
ok("an actual claim transition during an unreadable pass records the new state without historical progress",
   _xp(C)[-1][1:3] == (proto.S_CLAIMED, None))


# the store's machine is also an executor: relay's record of its root has the same label as the store read directly
_lab = (O.M.MACHINES["hub"] or {}).get("label", "hub")
o = O.build(s, relay=dict(relay, **{_lab: dict(name="hub", time=NOW.timestamp(), tasks={}, seglogs=[])}))
T = {t["key"]: t for t in o["tasks"]}
ok("a relay record sharing the store's label does not hide the store's copies (finished task still found there)",
   T[B]["copy"] and T[B]["copy"]["final"] and T[B]["copy"]["where"] == _lab and T[B]["copy"]["source"] == "hub"
   and T[A]["copy"]["where"] == O.M.label("site-res"))

# problems recorded by the passes, what relay last read on each executor (hubstate.sites)
import health as H  # noqa: E402
H.PR.save_problems(H.PR.open_db(), {"p:1": dict(msg="m", level="normal", kind="k", first=1, active=True, notified=None, data={})}, "x")
O.HS.put_site("site-res", dict(time=NOW.timestamp() - 60, label="L1", tasks={C: prog(epochs=5)}))
O.HS.put_site("site-slurm", dict(time=NOW.timestamp() - 3 * 3600, label="L0", tasks={C: prog(epochs=9)}))
o = O.build(s)
T = {t["key"]: t for t in o["tasks"]}
ok("problems carry id and the fields in proto.OVERVIEW_PROBLEM", [tuple(p) for p in o["health"]["problems"]] == [proto.OVERVIEW_PROBLEM])
ok("problems carry plain wording (unknown kind falls back to msg)", o["health"]["problems"][0]["plain"] == "m")
ok("recent observations use the current machine label", T[C]["copy"]["where"] == O.M.label("site-res") and T[C]["copy"]["epochs"] == 5)
ok("the problem appears in the text table", "p:1" in O.text(o))

_src = {"old": dict(tasks={A: prog(epochs=50, end=NOW)}), "new": dict(tasks={A: prog(epochs=50, end=NOW + timedelta(hours=1))})}
ok("best copy: the same rounds done -> the later update wins", O.best_copy(_src.values(), A)[0] is _src["new"])

from unittest.mock import patch  # noqa: E402
with patch.object(O, "part_index", side_effect=AssertionError("progress does not scan logs")):
    rows = O.build(s, progress_only=True)
codes = {label: code for code, label in proto.TASK_WORDS.items()}
ok("progress rows match the full overview", rows == [
    dict(key=k, added=123 if k == A else None, state=t["queue"]["state"], progress=t["progress"], site=t["where"] or (t["copy"] or {}).get("source"),
         data=dict(epochs=None if k == A else (t["copy"] or {}).get("epochs"), total=t["total"], word=codes[t["word"]])) for k, t in T.items()])
ok("a sending task retains its historical copy, not its progress", T[A]["copy"]["epochs"] == 200 and T[A]["progress"] is None)
claim = s["taskq"]["hub"]["tasks"][1]
claim["claim_token"] = "new"
record = relay["relay-site-res"]["tasks"][A]
for token, expected in [("old", None), (None, None), ("new", 0.1)]:
    record.update(prog(epochs=100), claim_token=token, state="claimed")
    full = next(t for t in O.build(s, relay=relay)["tasks"] if t["key"] == A)
    row = next(t for t in O.build(s, relay=relay, progress_only=True) if t["key"] == A)
    ok(f"claim generation {token}: use current progress only, retain best copy separately",
       full["copy"]["epochs"] == 200 and full["progress"] == expected and row["progress"] == expected
       and row["site"] == "site-res" and row["data"]["epochs"] == (100 if expected else None)
       and full["word"] == proto.TASK_WORDS["running" if expected else "unobserved"], (full, row))
for age in (O.proto.SITE_FRESH - 1, O.proto.SITE_FRESH, O.proto.SITE_FRESH + 1, 0):
    boundary = {"site-res": dict(name="site-res", label="site-res", time=NOW.timestamp() - age, tasks={A: record})}
    full = next(t for t in O.build(s, relay=boundary)["tasks"] if t["key"] == A)
    row = next(t for t in O.build(s, relay=boundary, progress_only=True) if t["key"] == A)
    fresh = age < O.proto.SITE_FRESH
    ok(f"the exact freshness boundary is consistent in both overview and progress output ({age})",
       full["where"] == row["site"] == "site-res" and (full["progress"] is not None) == fresh
       and full["word"] == proto.TASK_WORDS[row["data"]["word"]] and row["data"]["word"] == ("running" if fresh else "unobserved"))
for site in (None, {}, {"time": NOW.timestamp()}, {"tasks": {A: record}}, {"time": NOW.timestamp(), "tasks": {}}):
    row = O.TS.compute([claim], {"site-res": site}, NOW)[A]
    expected = O.TS.SENDING if site and site.get("tasks") == {} else O.TS.UNOBSERVED
    ok("only a readable empty task list confirms the current key is absent", row["word"] == expected and row["frac"] is None)

unconfirmed = dict(claim, key=B, state=proto.S_DONE, claim_token="delivery")
job = dict(s["jobs"]["hub"][0], key=B, claim_token="delivery")
sample = dict(s, taskq={"hub": dict(enabled=True, tasks=[unconfirmed, claim])}, jobs={"hub": [job]})
with patch("relay_store.load_state", return_value={}), patch("jobs.jobs", side_effect=AssertionError("reuse Hub jobs")):
    finished, other = O.build(sample, relay={})["tasks"]
    receipt = O.build(sample, relay={}, progress_only=True)[0]
ok("a pending publication is still ranked, with no current progress despite a final historical copy",
   finished["copy"]["final"] and finished["queue"]["rank"] == 1 and other["queue"]["rank"] == 2
   and finished["word"] == proto.TASK_WORDS["unobserved"] and receipt["data"]["word"] == "unobserved"
   and finished["queue"]["state"] == receipt["state"] == proto.S_CLAIMED
   and receipt["added"] == 123 and finished["progress"] is None and receipt["progress"] is None
   and unconfirmed["state"] == proto.S_DONE)

for raw, held, word, state in [
        (proto.S_STOPPED, True, O.TS.STOPPING, proto.S_STOPPING), (proto.S_STOPPED, False, O.TS.STOPPED, proto.S_STOPPED),
        (proto.S_DONE, True, O.TS.RUNNING, proto.S_CLAIMED), (proto.S_DONE, False, O.TS.DONE, proto.S_DONE),
        (proto.S_BAD, True, O.TS.UNOBSERVED, proto.S_UNOBSERVED), (proto.S_BAD, False, O.TS.BAD, proto.S_BAD)]:
    local = dict(key=A, state=raw, worker_held=held, worker="local")
    row = O.TS.compute([local], {}, NOW)[A]
    ok(f"a local worker's hold resolves {raw} consistently (held={held})", row["word"] == word and row["state"] == state)
row = O.TS.compute([dict(claim, state=proto.S_STOPPED)], {}, NOW)[A]
ok("a stopped assignment is still stopping until release", row["word"] == O.TS.STOPPING and row["where"] == "site-res")
row = O.TS.compute([dict(claim, state=proto.S_BAD, control_error=True)], {}, NOW)[A]
ok("unreadable controls are not a settled specification error", row["word"] == O.TS.UNOBSERVED)
for fields in (dict(state="unknown"), dict(state="bad", control_error=True), dict(state="claimed", claim_confirmed=False)):
    observation = dict(record, **fields)
    row = O.TS.compute([claim], {"site-res": dict(time=NOW.timestamp(), tasks={A: observation})}, NOW)[A]
    ok("uncertain remote observations are neither ready nor running", row["word"] == O.TS.UNOBSERVED and row["frac"] is None)
logs = [dict(name=n) for n in ("t__1_part1.log", "t__v__2_part1.log", "t__old__job_part3.log", "other__2_part1.log")]
duplicate = dict(name=logs[0]["name"], trained=False)
parts = O.part_index([dict(seglogs=logs), dict(seglogs=[duplicate])], {"t", "t__v"})
ok("nested tasks keep their logs and legacy jobs keep their full tag",
   list(parts) == ["t", "t__v"] and [p["job"] for p in parts["t"]] == ["1", "old__job"] and parts["t__v"][0]["job"] == "2")
ok("a duplicate log is counted once, using the last copy", not parts["t"][0]["trained"])

with patch.object(O.H, "gather", return_value=s) as gather:
    rc, stdout, stderr = fixture.capture(O.main, ["--json", "--no-remote"])
    ok("overview CLI requests GPU details without overriding the no-remote flag",
       rc == 0 and not stderr and gather.call_args.kwargs == dict(remote=False, gpu="summary")
       and json.loads(stdout)["machines"][0]["gpus"] == s["gpus"]["hub"])


fixture.finish()

"""One relay pass judges every site from one merged snapshot: a failed read keeps valid evidence, old reports block nothing,
and the plan does not depend on site order or on dry-run."""
import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

from testdata import fixture

fixture.use_hub()
os.environ["DEMO_DATA_DIR"] = os.path.join(os.environ["HOME"], "data")
for sub in ("monitor", "sites", "sync"):
    sys.path.insert(0, os.path.join(fixture.CORE, sub))
import advance as A  # noqa: E402
import pipeline  # noqa: E402
import proto as P  # noqa: E402
import relay as R  # noqa: E402
import relay_store as G  # noqa: E402
import taskq as Q  # noqa: E402
import wait  # noqa: E402
import ws  # noqa: E402

ok = fixture.ok
res, slurm = "site-res", "site-slurm"
data = Path(os.environ["DEMO_DATA_DIR"])
work = data / "work"
(data / "cache").mkdir(parents=True)
mount = '[[mounts]]\nsource="../../cache"\ntarget="c"\nmode="rw"\n'
fixture.write(work / "chain" / P.WS_FILE, mount + '[[step]]\ncommand = "a"\n[[step]]\ncommand = "b"\n[step.resources]\ngpu = true\n')
fixture.write(work / "solo" / P.WS_FILE, '[[step]]\ncommand = "a"\n')
fixture.write(work / "dep" / P.WS_FILE, 'after=["../solo"]\n[[step]]\ncommand = "a"\n')
fixture.store_bundle(os.path.join(os.environ["HOME"], "demo_root"))
assert pipeline.execute(pipeline.parse(["--nice", "42", str(work)])) == 0
fixture.write(data / "other" / "peer" / P.WS_FILE, '[[step]]\ncommand = "a"\n')
assert pipeline.execute(pipeline.parse(["--nice", "90", str(data / "other" / "peer")])) == 0
by_dir = {Path(t["params"]["ws"]).name: t["key"] for t in Q.read_tasks()}
first = by_dir["chain"]
solo = by_dir["solo"]
assert Q.run(["take", "--worker", res, "--token", "abc", first])[0] == 0
assert Q.run(["take", "--worker", res, "--token", "def", solo])[0] == 0
fixture.write(work / "chain" / ws.done_rel(1))
fixture.write(work / "solo" / ws.done_rel(1))
empty = dict(taskq=dict(tasks=[]), tasks={})


def hub():
    """The peer writes the chain's mount (submit refuses that pairing, the queue can still hold it)."""
    q = Q.local_status()
    chain = next(t for t in q["tasks"] if t["key"] == first)
    for t in q["tasks"]:
        if t["key"] == by_dir["peer"]:
            t["spec"] = dict(t["spec"], params=dict(t["spec"]["params"], mounted=chain["spec"]["params"]["mounted"]))
    return dict(taskq={Q.queue_host(): q}, jobs={R.M.hub(): []}, ok={R.M.hub(): True}, controls=R.switches.Controls.read(),
                src={R.M.hub(): dict(tasks={})})


def task(key):
    return next(t for t in Q.local_status()["tasks"] if t["key"] == key)


R.write_status(res, empty, G.load_state("keys"))
queued, _ = A.run(hub())
second = ws.key_of(str(work / "chain"), 2)
assert queued == [second], queued
done = task(first)
live = dict(key=first, state="claimed", worker="w", since=time.time(), added=time.time(), nice=42)
conflict = dict(taskq=dict(tasks=[live, dict(live, key=solo)]), tasks={})


def run_pass(reports, dry=True):
    """reports: {site: report or None (read failed)}, in the order the pass reads them."""
    s = hub()
    s["unread"] = list(reports)
    stuck = {}

    def read(s_, name, dry_, wanted=None):
        return dict(rs=reports[name], notes=[], wse=(), observed=time.time())
    with patch.object(R, "prepare", side_effect=read), patch.object(R, "observe_envs", return_value=({}, {}, {})), \
            patch.object(R.RT, "lock_problem", return_value={}):
        s, ctxs = R.prepare_pass(s, dry, stuck, lambda part: None)
    decisions = {}
    with patch.object(R, "failed_keys", side_effect=AssertionError("dispatch judged failures again")):
        now = time.time()
        for c in ctxs.values():
            c["editing"] = set()
        sites = {n: R.site_for(n, c, s, now) for n, c in ctxs.items() if c.get("rs") is not None}
        tasks = R.candidates(s, ctxs, {}, now, decisions, {})
    chosen = R.refill.choose(tasks, sites, exclusive=R.ws_facts(s, s["blocking"]).exclusive())
    decisions["taken"] = {k for k, d in chosen.items() if d["op"] == "take"}
    return s, ctxs, [t["key"] for t in tasks], decisions


def held(decisions, picked):
    """Held: not offered to dispatch, or offered where it can get no ready slot."""
    return {name: key not in picked or key not in decisions["taken"] for name, key in (("successor", second), ("after", by_dir["dep"]), ("mount", by_dir["peer"]))}


R.write_status(res, conflict, G.load_state("keys"))
for what, report in (("read now", conflict), ("whose read failed this pass", None)):
    s, ctxs, picked, decisions = run_pass({res: report, slurm: empty}, dry=report is None)
    ok(f"a fresh conflict {what} holds the queued successor, the after-dependent and the mount sharer",
       held(decisions, picked) == dict(successor=True, after=True, mount=True), (picked, decisions))
stored = R.HS.view_sites()[0][res]["time"]
s, ctxs, picked, decisions = run_pass({res: None, slurm: empty}, dry=False)
ok("a failed read does not re-date the stored report", R.HS.view_sites()[0][res]["time"] == stored)
ok("another executor cannot take the successor while the conflict stands", second not in picked)

for what, at in (("an expired conflict", time.time() - 2 * P.SITE_FRESH), ("a conflict reported before the assignment", done["since"] - 1)):
    R.write_status(res, conflict, G.load_state("keys"), observed=at)
    state = (wait.snapshot([first])[0][first][0], first in ws.blocking_keys([done], [], G.load_state("keys")))
    ok(f"{what} does not hold wait or the workspace", state == ("done", False), state)
    s, ctxs, picked, decisions = run_pass({res: None, slurm: empty})
    ok(f"{what} with a failed read lets dispatch pick the successor and the after-dependent",
       second in picked and by_dir["dep"] in picked, (picked, decisions))

R.write_status(res, empty, G.load_state("keys"))
assert not Q.take(slurm, second, "test", expected=Q.take_plan(task(second)))[0]
plans = {}
for dry in (True, False):
    for order in ((res, slurm), (slurm, res)):
        R.write_status(res, empty, G.load_state("keys"))
        s, ctxs, _, _ = run_pass({n: conflict if n == res else empty for n in order}, dry=dry)
        plans[dry, order] = [a["op"] for a in ctxs[slurm]["acts"] if a["key"] == second]
ok("both site orders and dry-run plan the same for the successor", len({tuple(v) for v in plans.values()}) == 1, plans)
ok("and the plan holds it back behind this pass's conflict", plans[True, (res, slurm)] == ["release"], plans)
R.write_status(res, empty, G.load_state("keys"))
s, ctxs, _, _ = run_pass({res: empty, slurm: empty})
ok("without the conflict the claimed successor is staged", [a["op"] for a in ctxs[slurm]["acts"] if a["key"] == second] == ["stage"])
fixture.finish()

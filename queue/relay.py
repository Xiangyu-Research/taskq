#!/usr/bin/env python3
"""Relay for executors (machines with a root and scheduler in machines.py, resident or Slurm): the hub claims tasks for an
executor from the hub queue, stages inputs at the same relative paths as the store data dir, adds them to the executor's own
queue, fetches results back to the store and archives them. The hub only coordinates: data moves directly between the store
and the executor (relay_transfer.py), and executors never talk to each other. Remote commands and the root layout are in
relay_remote.py, hub-side bookkeeping and remote cleanup in relay_store.py.

Every scheduling pass (monitor/health.py) calls run_all through queue/feed.py's run_all (the only entry point
for sending tasks): read remote state with one ssh; plan stage/fetch/archive/release per task; then assign unclaimed tasks to
executors; finally execute the plan and top up worker jobs. See queue/README.md for the full flow.

    taskq plan                                     what a pass would do now (its dry run), sending included
    taskq internal stage <name> <key> --nice N [--no-add]   stage inputs and add to the remote queue (--no-add: only stage, clear the missing-input marker)
    taskq internal fetch <name> <key>              fetch a finished task, verify it and put it in the store data dir
    taskq internal archive <key>                   back up this task's store results to the backup machine and verify
    taskq site bundle <name> [--commit C]          build a bundle, push it and switch current
    taskq site status <name>                       remote queue (the format of taskq status --queue), disk, code and jobs
    taskq jobs [<machine>] [--all]                 the hub's jobs (stage, fetch, archive, sweep, env build) or an executor's workers
    taskq jobs log <id> [<machine>]                the end of one job's output
    taskq site resend <name>                       replace staged tasks' specs in the remote queue with the hub's current ones
"""
import argparse
import hashlib
import json
import os
import shlex
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
REPO = cfg.REPO  # project repo root
cfg.use_config()
import proto  # noqa: E402
from proto import ROOT, alert, alert_id  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "sync"))
sys.path.insert(0, os.path.join(CORE, "monitor"))
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import machine_name  # noqa: E402
import spec as S  # noqa: E402
import common as C  # noqa: E402
import taskq  # noqa: E402
import refill  # noqa: E402
import remote as R  # noqa: E402
import executors as EX  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import relay_bundle as RB  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import hubstate as HS  # noqa: E402
import relay_transfer as RT  # noqa: E402
import switches  # noqa: E402
import events  # noqa: E402
import envs as EV  # noqa: E402
import jobs  # noqa: E402

NOSLOT_RC = proto.EXIT["stage_later"]  # relay.py stage could not get a CPU job this time (or the checkpoint source is still claimed): retry next pass without alerting


# ---------------- remote state ----------------
def remote_status(name):
    """→ remote status dict; unreachable (relay_remote.unreachable) or failed → None."""
    c = RM.conf(name)
    if RM.unreachable(name):
        return None
    try:
        rs = RM.op(name, "status", dict(sched=c["scheduler"], **EX.of(name).status_args(name), env_root=M.env_root(name),
                                             envs=sorted(EV.wanted(name))), timeout=proto.SITE_STATUS_TIMEOUT)
    except RuntimeError:
        return None
    return parse_sched(name, rs)


def parse_sched(name, rs):
    """Raw scheduler output read back by the status script → fields its executor type parses it into (sites/executors.py:
    resident rs["jobs"], the jobs of its workers; Slurm rs["squeue"]); cannot read → None. One ssh reads everything, and
    the hub parses it: each machine is contacted once per check, so the state is from one moment."""
    raw = rs.pop("sched_raw", None)
    rs["jobs"] = rs["squeue"] = None
    if raw is not None:
        rs.update(EX.of(name).parse_status(name, raw))
    return rs


# ---------------- bundles ----------------
def claim_times(rs):
    """Remote status → claim time of each task still claimed ([] = none); no queue in the status (cannot read) → None."""
    tasks = ((rs or {}).get("taskq") or {}).get("tasks")
    return None if tasks is None else [t["since"] for t in tasks if t.get("since")]


def deploy(name, bid, path, claims=None, switch=True):
    """Push the bundle and switch current (atomic mv -T; switch=False: only unpack it under code/, self migrate switches it);
    the first time, create dirs and the queue and stamp the root with this code's on-disk format (proto.ROOT format: a new
    root is in it; an existing one is stamped by taskq self migrate); record the machine name in the root (proto.ROOT machine).
    Only unpack after receiving everything and matching sha256 (tar does not complain when ssh drops between two files); push
    one at a time per machine (flock), each with its own temp dir. Prune old bundles (claims: claim times of tasks still claimed
    over there, claim_times): keep current, the newest proto.CODE_KEEP, anything touched within CODE_KEEP_S (a running worker
    touches its bundle every loop), and anything touched since CODE_CLAIM_SLACK before the earliest claim (after a worker
    switches bundles, tasks it handed to the new bundle still run from the bundle at claim time: that bundle was last touched
    after the claim). claims None (unknown what is running over there) keeps all old bundles. Queued Slurm jobs do not hold an
    old bundle: they submit paths under code/current, resolved when the job starts (sites/slurm.py). Temp files left by an
    interrupted deploy are removed after a day."""
    r = R.q(RM.root(name))
    b = shlex.quote(bid)
    tar = subprocess.run(["tar", "-C", path, "-cf", "-", "."], capture_output=True, check=True).stdout
    sha = hashlib.sha256(tar).hexdigest()
    cur = os.path.relpath(ROOT["current"], ROOT["code"])  # name under code/
    tq = f"$R/{ROOT['queue']}/{proto.QUEUE['tasks']}"
    mf, fm = f"$R/{ROOT['machine']}", f"$R/{ROOT['format']}"
    cmd = (f"set -e; R={r}; mkdir -p {' '.join('$R/' + d for d in proto.MKDIRS)}; "
           f"[ -e {tq} ] || {{ : > {tq}; echo {proto.FORMAT} > {fm}.tmp.$$; mv -f {fm}.tmp.$$ {fm}; }}; echo {shlex.quote(name)} > {mf}.tmp.$$; mv -f {mf}.tmp.$$ {mf}; cd $R/{ROOT['code']}; "
           f"exec 9> $R/{ROOT['deploy_lock']}; flock -w 300 9; "
           "find . -maxdepth 1 -name '*.tmp.*' -mtime +0 -exec rm -rf {} + || true; "  # left by earlier interrupted deploys (nobody else pushes under the lock)
           f"t={b}.tmp.$$; rm -rf $t $t.tar; cat > $t.tar; "
           f"if [ \"$(sha256sum < $t.tar | cut -d' ' -f1)\" != {sha} ]; then rm -f $t.tar; echo 'bundle transfer incomplete' >&2; exit 3; fi; "
           f"if [ ! -d {b} ]; then mkdir $t; tar -xf $t.tar -C $t; mv -T $t {b}; fi; rm -f $t.tar; "
           f"touch {b}" + (f"; ln -sfn {b} {cur}.tmp.$$; mv -T {cur}.tmp.$$ {cur}" if switch else ""))
    if claims is not None:
        floor = int(min([time.time() - proto.CODE_KEEP_S] + [c - proto.CODE_CLAIM_SLACK for c in claims]))
        cmd += (f"; ls -1t | grep -vx {cur} | grep -v '\\.tmp' | tail -n +{proto.CODE_KEEP + 1} | "
                f"while read -r d; do if [ \"$d\" != {b} ] && [ \"$(stat -c %Y \"$d\")\" -lt {floor} ]; then rm -rf \"$d\"; fi; done")
    r2 = subprocess.run(RM.site_argv(name, cmd, 600), input=tar, capture_output=True, timeout=600)
    if r2.returncode:
        raise RuntimeError(f"could not push bundle {bid} to {RM.conf(name)['label']}: {RM.err_tail(r2.stderr.decode(errors='replace'))}")


BUNDLE_REF = "origin/main"  # commit to build bundles from (pinned in tests; pushing main elsewhere does not change it)


def bundle_key(commit, core):
    """Cache key of the bundle built from commit and core: also the bundle rules (dirs / skips), so a bundle built under other
    rules is never reused."""
    rules = hashlib.sha256(repr(RB.rules(commit or BUNDLE_REF)).encode()).hexdigest()[:12]
    return f"{commit}:{core}:{rules}"


def wanted_bundle():
    """The bundle every executor should use (the same everywhere) → (name, path on the hub): built from BUNDLE_REF in the
    project repo and RB.CORE_REF in the core repo. When the key (bundle_key) is unchanged and the bundle still exists, reuse
    the recorded one (bundle_for in relay's bookkeeping) instead of rebuilding."""
    commit = subprocess.run(["git", "-C", REPO, "rev-parse", BUNDLE_REF], capture_output=True, text=True).stdout.strip()
    core = subprocess.run(["git", "-C", cfg.CORE, "rev-parse", RB.CORE_REF], capture_output=True, text=True).stdout.strip()
    key = bundle_key(commit, core)
    had = ST.load_state().get("bundle_for") or {}
    bid = had.get(key)
    path = os.path.join(os.path.expanduser(RB.OUT), bid) if bid else None
    if not path or not os.path.isdir(path):
        bid, path = RB.build(commit or BUNDLE_REF, core=core or RB.CORE_REF)
        new = {} if bid in had.values() else dict(bundle_since=time.time())  # the code changed: failed transfers get fresh tries (again)
        ST.update_state(lambda x: x.update(bundle_for={key: bid}, **new))
    return bid, path


def bundle(name, have=None, claims=None):
    """Push the wanted bundle when it differs from remote current (claims as in deploy) → message (None when unchanged)."""
    bid, path = wanted_bundle()
    if bid == have:
        return None
    deploy(name, bid, path, claims)
    return f"{RM.conf(name)['label']} switched to code {bid}"


def bundle_cmd(prog, name, push):
    """taskq site bundle <name> (taskq site setup <name> runs it first): push() → its message or "unchanged"; a failed build or
    push → one line on stderr, exit 1."""
    try:
        print(push() or "unchanged")
    except (RuntimeError, OSError, subprocess.SubprocessError) as e:
        print(f"{prog} bundle {name}: {e}", file=sys.stderr)
        return 1
    return 0


def code_only():
    """Machines with a root that are not executors (the store; the hub when envs are locked): they also run site_ops
    operations, with the same bundle as executors."""
    return [n for n in M.MACHINES if M.MACHINES[n].get("root") and not M.is_exec(n)]


def update_code(stuck):
    """Push the wanted bundle to code_only machines whose current differs, and to the store when it is an executor without a
    bundle yet (a new root; its later switches happen in prepare, which knows its claims) → messages (also in the event log).
    Called by feed.update_code at the start of each pass, before anything runs in those bundles (reading the hub queue,
    collecting job status), so a new root works from its first pass and a changed site_ops is used the pass it ships."""
    out = []
    co = code_only()
    for name in co + [n for n in (M.store(),) if n not in co]:
        if M.paused(name):
            continue
        try:
            cur = RM.current_bundle(name)
            if cur is None:
                stuck[alert_id("code", name)] = f"cannot reach {RM.conf(name)['label']} to read its bundle"
                continue
            if cur and name not in co:
                continue
            msg = bundle(name, cur, claims=[])  # not an executor, or one with no bundle yet: no workers and no claimed tasks
            if msg:
                log([msg], name)
                out.append(msg)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("code", name)] = f"building or pushing the bundle to {RM.conf(name)['label']} failed: {e}"[:300]
    return out


def prune_bundles(bid):
    """Keep on the hub only the wanted bundle, the ones executors use (bundle of each executor's hubstate.sites row) and the
    newest few (relay_bundle.prune)."""
    keep = {bid} | {d.get("bundle") for d in HS.sites().values()}
    return RB.prune(keep - {None})


# ---------------- each pass ----------------
def io_jobs(s, step, key, since=0):
    """The hub's jobs (s["jobs"][hub]) of step and key started since `since`, oldest first. Lost ones (the hub restarted under
    them) are left out, so their step is queued again at once."""
    name = f"{step}:{key}"
    return [j for j in (s.get("jobs") or {}).get(M.hub()) or [] if j["name"] == name and j["state"] != "lost" and j["started"] >= since - 60]


def io_job(s, step, key, since=0):
    """The newest of io_jobs, or None."""
    return (io_jobs(s, step, key, since) or [None])[-1]


def running(j):
    return j is not None and j["state"] == "running"


def noslot(j):
    """Ended without a slot (exit stage_later): tried again after STAGE_RETRY without counting as a failure."""
    return j is not None and j["state"] == "failed" and j["rc"] == NOSLOT_RC


def failed(j):
    """Ended without success: failed (not for lack of a slot) or stopped by hand (reported, not run again automatically)."""
    return j is not None and (j["state"] == "stopped" or j["state"] == "failed" and j["rc"] != NOSLOT_RC)


def again(s, step, key, since=0, code=0, now=None):
    """The newest run of this step failed and the failures since the code last changed (code: state bundle_since; a new bundle
    may fix what failed) have not used up proto.XFER_WAITS -> True: the wait after the newest has passed, queue it again; None:
    wait (neither queue nor report; the due time goes to hubstate.later); False: no automatic retry."""
    js = io_jobs(s, step, key, since)
    n = sum(map(failed, io_jobs(s, step, key, max(since, code))))
    if not js or not failed(js[-1]) or js[-1]["state"] == "stopped" or n > len(proto.XFER_WAITS):
        return False
    due = js[-1]["ended"] + proto.XFER_WAITS[max(n, 1) - 1]
    if (now or time.time()) >= due:
        return True
    HS.later(due, f"{step} {key}")
    return None


def stage_retry(sg, key, now):
    """A stage that found no slot is tried again STAGE_RETRY after it ended: whether that time has come (else it is recorded as
    a due time)."""
    t = sg["ended"] + proto.STAGE_RETRY
    if now >= t:
        return True
    HS.later(t, f"stage {key}")
    return False


def job_failed(j, doing, key, kept, machine, step):
    """Alert for a failed hub job: what it did, where its output is and how to run it again."""
    how = "stopped by hand" if j["state"] == "stopped" else f"exit {j['rc']}"
    return alert(f"{doing} failed ({M.hub()} job {j['id']}, {how}); {kept}. Its output: taskq jobs log {j['id']};"
                 f" taskq retry {key} runs it again next pass", machine=machine, step=step, job=j["id"], rc=j["rc"])


def plan(s, name, rs, st, now=None):
    """→ (actions, stuck {problem id: text}). rs: remote state (None = unreachable); st: load_state().
    An action is dict(op=beat|release|stage|restage|fetch|drop|rstop|rresume|rnice|forget|archive|hold|unhold|failtail|drain, key, ...); rkey:
    the key in the remote queue; failtail copies a failure record over there into the hub queue (taskq show) and logs it; drain (key:
    the machine) drains it automatically (auto_drain)."""
    now = now or time.time()
    mtq = s.get("taskq", {}).get(taskq.queue_host())
    L, keys = RM.conf(name)["label"], ST.keys_of(st, name)
    code = st.get("bundle_since") or 0
    mine = [t for t in (mtq or {}).get("tasks", []) if t.get("worker") == name]
    acts, stuck = [], {}
    if not mtq or not mtq.get("enabled"):
        return [], {}
    if rs is None:
        acts = [dict(op="beat", key=t["key"]) for t in mine if t["state"] != "done"]
        last = (st.get("last_ok") or {}).get(name, 0)
        if acts:  # read it again with a backoff; the alert comes once SITE_FRESH has passed
            due = now + (min(max(300, now - last), 2400) if last else 300)
            HS.later(min(due, last + proto.SITE_FRESH + 1) if now - last <= proto.SITE_FRESH else due, f"read {name}")
        if acts and now - last > proto.SITE_FRESH:
            stuck[alert_id("site", name, "down")] = alert(
                f"cannot read {L}'s status{f' for {(now - last) / 3600:.0f} h' if last else ''} (ssh down, or its storage hangs);"
                f" it has {len(acts)} claimed tasks and their progress is invisible", hours=round((now - last) / 3600, 1) if last else None, tasks=len(acts))
        return acts, stuck
    rt = {t["key"]: t for t in rs["taskq"]["tasks"]}
    view = site_view(name, rs, st)  # half-done is judged on these entries (they carry ran), never on raw rs["tasks"]
    owned, refused = set(), RT.refused(st, name)

    def fetched(key, since, kept):
        """A task finished over there whose results the store does not have: queue its fetch, wait while it runs, report a failed
        one (kept: what stays as it is meanwhile) → the fetch job once it has succeeded, else None."""
        ft = io_job(s, "relay_fetch", key, since)
        retry = again(s, "relay_fetch", key, since, code, now)
        if ft is None or retry:
            acts.append(dict(op="fetch", key=key))
        elif ft["state"] == "done":
            return ft
        elif failed(ft) and retry is False:
            stuck[alert_id("relayfetch", key)] = job_failed(ft, f"fetching {key} from {L}", key, kept, name, "fetch")
        return None

    def late(key, ft):
        """Fetched, but the hub queue still does not show it as done after a while: report it."""
        if now - ft["ended"] <= proto.FETCH_LATE:
            HS.later(ft["ended"] + proto.FETCH_LATE + 1, f"fetched {key}")
        else:
            stuck[alert_id("relayfetch", key)] = alert(f"{key} on {L} was fetched and archived successfully ({M.hub()} job {ft['id']}), but {M.hub()} still does not see it as done;"
                                                       f" check the result dir on {M.hub()}", machine=name, step="late", job=ft["id"])
    for t in mine:
        n0 = len(acts)
        try:
            key = t["key"]
            k = keys.get(key)
            a = rt.get(key) if k else None
            if a:
                owned.add(a["key"])
                if newer_tail(a.get("fail_tail"), t.get("fail_tail")):
                    acts.append(dict(op="failtail", key=key, tail=dict(a["fail_tail"], machine=name)))
            if t["state"] == "done":
                ft = io_job(s, "relay_fetch", key, t.get("since") or 0)
                at = io_job(s, "relay_archive", key, t.get("since") or 0)
                if running(ft) or running(at):  # it is on the store, but fetch/archive is still running: wait
                    acts.append(dict(op="beat", key=key))
                    continue
                # the hub queue says done: the store has it (the result itself, not the fetch record). Report fetch failures
                if failed(ft):
                    acts.append(dict(op="beat", key=key))
                    stuck[alert_id("relayfetch", key)] = job_failed(ft, f"fetching {key} from {L}", key, "claim kept", name, "fetch")
                    continue
                if k:  # once the store has it, drop the remote task and results without waiting for archive (executor disks are only staging)
                    acts.append(dict(op="drop", key=key, rkey=key))
                try:
                    want = ft is not None and bool(RT.lookup(key).get("archive"))
                except (RelayError, S.SpecError):
                    want = False
                archived = at is not None and at["state"] == "done"
                if want and not archived:
                    if failed(at):
                        acts.append(dict(op="beat", key=key))
                        stuck[alert_id("relayfetch", key)] = job_failed(at, f"archiving {key} to the backup machine", key,
                                                                        f"it is on {M.hub()} and the claim is kept", name, "archive")
                        continue
                    if not C.backup_down():  # backup machine usable: the hub queues archive separately and releases only after success; if it is just unreachable this time, retry next pass
                        acts.append(dict(op="beat", key=key))
                        if not C.backup_down(s.get("ok")):
                            acts.append(dict(op="archive", key=key))
                        continue
                acts.append(dict(op="release", key=key, why=f"done, it is on {M.hub()}" + (", archived" if archived else " (not archived)")))
                continue
            acts.append(dict(op="beat", key=key))
            if t["state"] == "stopped" and not (a and a["state"] == "done"):
                sg = None if a else io_job(s, "relay_stage", key, t.get("since") or 0)
                if a and a["state"] != "stopped":
                    acts.append(dict(op="rstop", key=key, rkey=a["key"]))
                elif running(sg):
                    pass  # its staging has not ended: keep the claim, so a task it still adds over there is stopped from here next pass
                elif not (a and a.get("worker")):  # no longer claimed over there (or not staged yet)
                    acts[-1] = dict(op="release", key=key, why="stopped (taskq.py stop)" + ("; remote results kept" if a else ""))
                continue
            if a and a["state"] not in ("done", "failed", "bad") and a.get("nice") is not None and a["nice"] != t["nice"]:
                acts.append(dict(op="rnice", key=key, rkey=a["key"], nice=t["nice"]))  # nice changed in the hub queue (set-nice): follow over there
            since = t.get("since") or 0
            if a is None:
                sg = io_job(s, "relay_stage", key, since)
                rf = refused.get(key)
                retry = again(s, "relay_stage", key, since, code, now)
                if rf and rf.get("bundle") == rs.get("bundle"):
                    acts[-1:] = ([dict(op="drop", key=key, rkey=key, gone=True)] if key in keys else []) + [dict(
                        op="release", key=key, why=f"the {L} queue refused its spec ({rf.get('err')}); handed back until {L} switches bundles")]
                elif sg is None or sg["state"] == "done" or noslot(sg) or retry:
                    if not noslot(sg) or stage_retry(sg, key, now):
                        acts.append(dict(op="stage", key=key, nice=t["nice"]))
                    if noslot(sg) and now - since > proto.NOSLOT_ALERT:
                        stuck[alert_id("site", name, "stage")] = alert(
                            f"{key} for {L} has not been staged for {(now - since) / 3600:.0f} h (no CPU job slot, or the checkpoint source is still claimed)"
                            f" ({M.hub()} job {sg['id']}, tried again every so often)", key=key, hours=round((now - since) / 3600, 1), job=sg["id"])
                elif failed(sg) and retry is False:
                    stuck[alert_id("relaystage", key)] = job_failed(sg, f"staging {key} to {L}", key, "claim kept", name, "stage")
                continue
            ast = a["state"]
            if ast == "done" and proto.worker_holds(a, now):
                pass  # done marker exists but the worker still claims it: the command is still writing results, so only beat and fetch after release; an expired claim (worker died without releasing) fetches as usual
            elif ast == "done":
                ft = fetched(key, since, "claim kept")
                if ft:
                    late(key, ft)
            elif ast == "stopped":
                acts.append(dict(op="rresume", key=key, rkey=a["key"]))
            elif ast == "input":  # remote side found missing inputs before starting (taskq.py missing): restage only the missing ones, rebuild views, then clear the marker
                sg = io_job(s, "relay_stage", key, a.get("input_since") or since)
                retry = again(s, "relay_stage", key, a.get("input_since") or since, code, now)
                if sg is None or sg["state"] == "done" or noslot(sg) or retry:
                    if not noslot(sg) or stage_retry(sg, key, now):
                        acts.append(dict(op="restage", key=key))
                elif failed(sg) and retry is False:
                    stuck[alert_id("relaystage", key)] = job_failed(sg, f"restaging missing inputs for {key} to {L}", key, "claim kept", name, "restage")
            elif ast == "failed":
                ft = a.get("fail_tail") or {}
                why, cls, done = taskq.tail_reason(ft), proto.fail_class(ft), events.retries(key, name, now)
                due = taskq.retry_due(ft, done)
                if due is not None and now >= due:
                    acts.append(dict(op="forget", key=key, rkey=a["key"], why=f"failed on {L} ({cls}); retry {len(done) + 1} of {len(proto.RETRY_WAITS)}"))
                elif due is not None:
                    HS.later(due, f"retry {key}")
                else:
                    stuck[alert_id("site", name, "fail", key)] = alert(
                        f"{key} ({a['key']}) failed on {L} ({cls})" + (f" after {len(done)} automatic retries" if done else "") + "; claim kept."
                        + (f" Last log line: {why}." if why else "")
                        + f" taskq show {key} has the end of its log; once fixed: taskq retry {key}; to run it elsewhere: taskq move {key} --to <executor>",
                        state="failed", progress=bool(refill.site_progress(view.get(key))), failures=a.get("failures"), why=why or None, cls=cls,
                        retries=len(done))
            elif ast == proto.S_BAD:
                acts[-1] = dict(op="release", key=key, why=f"the {L} queue cannot read its spec ({a.get('note')}); handed back to be sent again")
                acts.append(dict(op="drop", key=key, rkey=a["key"]))
        except Exception as e:  # noqa: BLE001  one task's error stays with it: its claim is kept (beat), the other tasks go on
            del acts[n0:]
            acts.append(dict(op="beat", key=t["key"]))
            stuck[alert_id("site", name, "error", t["key"])] = alert(f"{t['key']} on {L}: planning it failed ({type(e).__name__}: {e}"[:300] + "); its claim is kept, the other tasks go on",
                                                                   key=t["key"], error=f"{type(e).__name__}: {e}"[:300])
    mt = {t["key"]: t for t in (mtq or {}).get("tasks", [])}
    mk = {t["key"] for t in mine}
    for a in rs["taskq"]["tasks"]:
        n0 = len(acts)
        try:
            if a["key"] in owned:
                continue
            real = a["key"] if a["key"] in keys else None
            m = mt.get(real) if real else None
            if real is None:
                stuck[alert_id("site", name, "orphan", a["key"])] = alert(f"cannot map {a['key']} in the {L} queue to a task (no placement record on the hub)",
                                                                          unknown=True, state=a["state"])
            elif a["state"] in ("claimed", "busy"):
                stuck[alert_id("site", name, "orphan", real)] = alert(f"{L} is running {real}, but the hub queue does not have it claimed there; compare the hub queue and the {L} queue",
                                                                      unknown=False, state=a["state"], assigned=(m or {}).get("worker"))
            elif a["state"] == "done" and not (m and m["state"] == "done"):
                # finished here, but the hub queue no longer has it on this machine (released, assigned elsewhere or removed) and does
                # not show it as done: its results exist only here, so fetch them first; they are dropped once the store has them
                if not proto.worker_holds(a, now):  # a worker still holding it is still writing results
                    ft = fetched(real, keys[real].get("staged") or 0, f"its results stay on {L}")
                    if ft and m is None:  # not in the hub queue (nothing will show it as done): the fetch verified what it placed
                        acts.append(dict(op="drop", key=real, rkey=a["key"]))
                    elif ft:
                        late(real, ft)
            elif m is None or m["state"] == "done" or m.get("worker") and m["worker"] != name:  # done, or assigned to another executor: drop
                acts.append(dict(op="drop", key=real, rkey=a["key"]))
            elif a["state"] != "stopped":
                acts.append(dict(op="rstop", key=real, rkey=a["key"]))
            elif m["state"] != proto.S_STOPPED and not m.get("worker") and not refill.site_progress(view.get(real)):
                acts.append(dict(op="drop", key=real, rkey=a["key"]))  # resumed in the hub queue unassigned, stopped over there with no progress → drop
        except Exception as e:  # noqa: BLE001  one remote task's error stays with it
            del acts[n0:]
            stuck[alert_id("site", name, "error", a.get("key"))] = alert(f"{a.get('key')} in the {L} queue: planning it failed ({type(e).__name__}: {e}"[:300] + "); the other tasks go on",
                                                                       key=a.get("key"), error=f"{type(e).__name__}: {e}"[:300])
    for real, k in keys.items():  # remote task dropped but paths left (drop_remote recorded dropped): remove them again
        if real not in mk and real not in rt and k.get("dropped"):
            acts.append(dict(op="drop", key=real, rkey=real, gone=True))
    bad = auto_drain(name, now, {x["key"] for x in acts if x["op"] == "failtail"})
    if bad:
        acts.append(dict(op="drain", key=name, why=f"{len(bad)} different tasks failed here within {proto.hours(proto.DRAIN_WINDOW)}: "
                                                   + ", ".join(bad[:5]) + (", ..." if len(bad) > 5 else "")))
    d = dict(why=acts[-1]["why"], by=proto.DRAIN_BY) if bad else switches.get("drain", name, now) or {}
    if d.get("by") == proto.DRAIN_BY:
        stuck[alert_id("site", name, "drained")] = alert(f"{L} was drained automatically ({d['why']}): running tasks finish, nothing new goes"
                                                         f" there. Check the machine (disk, GPU, env); once fixed: taskq drain {name} --clear",
                                                         machine=name, why=d["why"])
    return acts, stuck


def auto_drain(name, now, new=()):
    """Different tasks that failed on name within proto.DRAIN_WINDOW since its drain last changed, with new (failing this pass)
    -> sorted keys once they reach proto.DRAIN_FAILS and name is not drained already, else []."""
    if switches.get("drain", name, now):
        return []
    keys = set(new) | events.failed_keys(name, now - proto.DRAIN_WINDOW)
    return sorted(keys) if len(keys) >= proto.DRAIN_FAILS else []


def site_for(name, rs, st, mtq):
    """This machine's room this pass → (refill.Site, None) or (None, reason not to assign).
    Reserved tasks (claimed but not started: staging, queued over there, or stopped and about to resume) count against the machine's ready per worker
    kind; reserve out_gb for the outputs of every remote task (queued, running, done but not fetched, plus claimed but not yet
    staged) and add back what they have already written (out_used)."""
    c, kinds, keys = RM.conf(name), M.kinds(name), ST.keys_of(st, name)
    rt = {t["key"]: t for t in rs["taskq"]["tasks"]}
    spec = {t["key"]: t.get("spec") or {} for t in rs["taskq"]["tasks"]}
    spec.update({t["key"]: t.get("spec") or {} for t in mtq.get("tasks", [])})

    def remote(t):
        return rt.get(t["key"]) if t["key"] in keys else None

    def waiting(t):
        a = remote(t)
        return a is None or a["state"] in (proto.S_FREE, proto.S_STALE, proto.S_STOPPED, proto.S_INPUT)

    view = site_view(name, rs, st)

    def idle(t):  # staged over there, unclaimed and no progress: may yield to a higher-priority task (never one with progress)
        a = remote(t)
        return a is not None and a["state"] == proto.S_FREE and not a.get("worker") and not refill.site_progress(view.get(t["key"]))
    have, mine = {k: 0 for k in kinds}, []
    for t in mtq.get("tasks", []):
        if t.get("worker") == name and t["state"] not in ("done", "stopped") and waiting(t):
            k = refill.kind_of(spec[t["key"]])
            have[k] = have.get(k, 0) + 1
            mine.append(t)
    on = set(rt) | {t["key"] for t in mine if remote(t) is None}
    root_gb = (rs.get("free", 0) + (rs.get("out_used") or 0)) / 1e9 - sum(refill.out_gb(spec.get(k) or {}) for k in on)
    dev, bdev = rs.get("dev"), rs.get("blob_dev", rs.get("dev"))
    rootk = (c["ssh"], dev)  # machines on the same disk share one deduction
    blobk = rootk if bdev == dev else (c["ssh"], bdev)
    idle_by = {k: [dict(key=t["key"], nice=t["nice"], out=refill.out_gb(spec[t["key"]]))
                   for t in sorted((t for t in mine if refill.kind_of(spec[t["key"]]) == k and idle(t)), key=lambda t: (-t["nice"], -t["order"]))]
               for k in kinds}
    refused = RT.refused(st, name)

    def block(key, sp):
        rf = refused.get(key)
        if rf and rf.get("bundle") == rs.get("bundle"):
            return f"its queue refused this spec with the bundle {rf['bundle']} ({rf.get('err')}); waits for its next bundle"
        return None
    site = refill.Site(name, {k: R.ready(name) - have[k] for k in kinds}, {p for k in keys.values() for p in k.get("inputs") or []},
                       M.ready_envs(name, rs.get("envs_ok")), (rootk, root_gb), (blobk, rs.get("blob_free", rs.get("free", 0)) / 1e9),
                       c["budget"][1], block=block, idle=idle_by, busy=bool(on))
    return site, None


def held_all(ctxs):
    """Half-done tasks on each executor → {key: [executors]} (refill.holders): use what was read this pass, and what was
    read at the last pass for the rest (hubstate.sites); paused (taskq pause) or non-executor machines do not count
    (their tasks are opened up to others to start over)."""
    views = {n: (d or {}).get("tasks") or {} for n, d in HS.sites().items()}
    views.update({n: site_view(n, c["rs"], c["st"]) for n, c in ctxs.items() if c.get("rs") is not None})
    return refill.holders(views, lambda n: M.is_exec(n) and not M.paused(n))


def assign(s, ctxs, stuck=None, placed=None):
    """Assign every unclaimed task in the hub queue to executors in one pass (refill.choose). ctxs {executor: dict(rs=remote
    state or None, st=load_state())}. → ({executor: [actions]} (take, drop + release when yielding to make room),
    {executor: why it got nothing}). Tasks skipped by every possible executor alert tqblocked; placed (a dict) gets
    refill.choose's why and by_site."""
    stuck = {} if stuck is None else stuck
    mtq = s.get("taskq", {}).get(taskq.queue_host())
    if not mtq or not mtq.get("enabled") or mtq.get("paused"):
        off = switches.queue_off()
        return {}, {n: f"hub queue is off ({switches.why(off)})" if off else "hub queue is off or refusing claims (on-disk format)" for n in ctxs}
    tasks, bad = [], {}  # bad {key: error}: one task's bad spec or plugin error stays with that task, the others are assigned
    for t in mtq.get("tasks", []):
        if t["state"] != proto.S_FREE or t.get("bad") or not t.get("spec"):
            continue
        try:
            if not refill.progress(s, t["key"]):
                tasks.append(t)
        except Exception as e:  # noqa: BLE001
            bad[t["key"]] = f"{type(e).__name__}: {e}"[:300]
    specs = {t["key"]: (t.get("recipe"), t["spec"]) for t in tasks}
    sites, why = {}, {}
    for n, c in ctxs.items():
        if c.get("rs") is None:
            why[n] = "unreachable"
            continue
        site, no = site_for(n, c["rs"], c["st"], mtq)
        if site is None:
            why[n] = no
            continue
        sites[n] = site
    need = {p for t in tasks for p in specs[t["key"]][1].get("inputs") or [] if any(p not in x.ready for x in sites.values())}
    try:
        sizes = refill.data_sizes(need, lambda pats: RM.store_op("probe", dict(pats=pats, size=True)))
    except RuntimeError as e:
        stuck[alert_id("relay", "store")] = f"cannot measure inputs to transfer on the store ({e}); assigning nothing this pass"
        return {}, {n: "cannot measure inputs on the store" for n in ctxs}
    import intents
    res = refill.choose(tasks, sites, specs, held_all(ctxs), sizes, only=intents.only())
    if placed is not None:
        placed.update(keys=res["why"], by_site=res["by_site"])
    bad.update(res["errors"])
    for k, e in bad.items():
        stuck[alert_id("relaytask", k)] = alert(f"{k} cannot be sent to an executor ({e}); the other tasks are assigned as usual", key=k, error=e)
    for k in res["nowhere"]:
        stuck[alert_id("tqblocked", k)] = alert(f"{k}: every executor it can go to ({', '.join(refill.places(*specs[k]))}) released and skipped it, so it will not start;"
                                                f" check why each released it (taskq show {k}), then taskq retry {k}", key=k, places=refill.places(*specs[k]))
    for k in res["noroom"]:
        stuck[alert_id("tqroom", k)] = alert(f"{k}: no executor it can go to has room ({res['why'][k]}); free space or lower this step's out_gb", after=60, key=k,
                                             places=refill.places(*specs[k]))
    out = {}
    for n, site in sites.items():
        ops = []
        for w, t in site.swaps:
            ops += [dict(op="drop", key=w["key"], rkey=w["key"]),
                    dict(op="release", key=w["key"], why=f"yielded to higher-priority {t['key']} (nice {t['nice']} < {w['nice']})")]
        ops += [dict(op="take", key=t["key"], nice=t["nice"]) for t in site.take]
        out[n] = ops
        if not out[n]:
            mine = sorted({r for pairs in res["by_site"].values() for site, r in pairs if site == n})
            why[n] = ", ".join(mine[:3]) or "no task in the queue can go to it"
    return out, why


def topup(name, rs, run=None):
    """→ (workers to start, why none, {problem id: alert} for previous workers that failed), decided by the machine's executor
    type (sites/executors.py plan; resident: each worker in the table, Slurm: refill.slurm_plan); adapters just read state and
    start them; none on a drained machine (taskq drain). run: fn(name, command) → (exit code, output, error), replaced in tests."""
    d = switches.machine_drained(name, [w["name"] for w in M.workers(name)])
    if d:
        return [], f"drained ({switches.why(d)})", {}
    return EX.of(name).plan(name, rs, lambda c: (lambda r: (r[0], r[1] + r[2]))((run or RM.rsh)(name, c)))


def newer_tail(remote, hub):
    """Is the executor's failure tail one the hub queue does not have yet (another time or job)?"""
    if not isinstance(remote, dict) or not isinstance(remote.get("lines"), list):
        return False
    return not isinstance(hub, dict) or (remote.get("time"), remote.get("job")) != (hub.get("time"), hub.get("job"))


def hub_nice(key):
    """key's nice in the hub queue as it is now (a check's snapshot can be minutes old: taskq nice may have changed it and set it
    over there since); not there or unreadable -> None."""
    try:
        return next((t["nice"] for t in taskq.read_tasks() if t["key"] == key), None)
    except (OSError, SystemExit, ValueError):
        return None


def execute(name, acts, s, run_add=None, stuck=None):
    """Run actions → [messages]. A failing step is reported in the messages and later ones still run. Failing to start a hub job
    (stage, fetch, archive) goes to stuck; the next pass retries and the alert disappears once it succeeds."""
    L, msgs = RM.conf(name)["label"], []
    stuck = {} if stuck is None else stuck
    raw_add = run_add or refill.add
    what = dict(relay_stage="staging", relay_fetch="fetch", relay_archive="archive")

    def add(step, k, args, lab):
        cmd = f"python3 {shlex.quote(cfg.local('queue', 'relay.py'))} {args}"
        try:
            return f"{M.hub()} job {raw_add(step, k, cmd, name, lab)}"
        except jobs.Busy:
            return "it was running already"
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relayadd", name, step, k)] = alert(f"{k} for {L}: could not start the {what[step]} job on {M.hub()} ({RM.err_tail(str(e), 200)}); will retry next pass",
                                                                machine=name, step=step, key=k)
            raise

    def master(args):
        r = taskq.run(args)
        return r[0], r[1] + r[2]
    busy = {a["key"] for a in acts if a["op"] != "beat"}
    beats = [a["key"] for a in acts if a["op"] == "beat" and a["key"] in busy]  # guards those actions against a release that raced this pass
    lost = set()  # no longer assigned to it in the hub queue (released or reassigned elsewhere): do not touch these this pass
    if beats:
        rc, out, err = taskq.run(["beat", "--strict", "--worker", name, "--"] + beats)
        if rc == proto.EXIT["lost"]:
            lost = set(out.split()) & set(beats)
            msgs.append(f"{L} no longer holds the claim on: {', '.join(sorted(lost))}; leaving them alone this pass")
        elif rc:
            msgs.append(f"could not renew the claim for {L} ({RM.err_tail(out + err, 150)})")
    kept = set()  # not removed over there: do not release in the hub queue (another executor would claim it and run it in two places)
    for a in acts:
        k = a["key"]
        if k in lost:
            continue
        try:
            if a["op"] == "release" and k in kept:
                msgs.append(f"{k} was not removed from {L}; not releasing yet")
            elif a["op"] == "release":
                r = master(f"release --worker {name}" + (f" --skip {shlex.quote(a['skip'])}" if a.get("skip") else "") + f" -- {shlex.quote(k)}")
                msgs.append(f"{L} released {k}: {a['why']}" if r and r[0] == 0 else f"{L} failed to release {k}: {RM.err_tail((r or [0, 'ssh unreachable'])[1], 150)}")
            elif a["op"] == "failtail":
                if not taskq.write_fail_tail(k, a["tail"]):
                    msgs.append(f"could not record {k}'s failure on {L} in the hub queue")
                    continue
                why, cls = taskq.tail_reason(a["tail"]), proto.fail_class(a["tail"])
                events.add("relay", f"{k} failed on {L} ({cls})" + (f": {why}" if why else ""), kind=proto.EV_FAILED, key=k, site=name,
                           data=dict(why=why or None, cls=cls))
            elif a["op"] == "drain":
                try:
                    switches.put("drain", name, "soft", why_=a["why"], who=proto.DRAIN_BY)
                except (OSError, ValueError) as e:
                    msgs.append(f"could not drain {L}: {e}")
                    continue
                msgs.append(f"drained {L} (soft): {a['why']}")
                sw, sst = push_switches(name, None, False, now=True)
                msgs += sw
                stuck.update(sst)
            elif a["op"] == "take":
                r = master(f"take --worker {name} --assign -- {shlex.quote(k)}")
                if r is None or r[0]:
                    msgs.append(f"{L} did not claim {k}: {RM.err_tail((r or [0, 'ssh unreachable'])[1], 150)}")
                    continue
                msgs.append(f"{L} claimed {k} (nice {a['nice']})")
                for t in (s.get("taskq", {}).get(taskq.queue_host()) or {}).get("tasks", []):  # stop later executors in this pass from picking it
                    if t["key"] == k:
                        t.update(worker=name, assigned=name, state="claimed")
                a = dict(a, op="stage")
            if a["op"] in ("stage", "restage"):
                doing = f"{'restage of missing inputs' if a['op'] == 'restage' else 'staging'} for {k} to {L}"
                job = add("relay_stage", k, f"stage {name} {shlex.quote(k)} " + ("--no-add" if a["op"] == "restage" else f"--nice {int(a['nice'])}"), doing)
                msgs.append(f"started {doing} ({job})")
            elif a["op"] == "fetch":
                job = add("relay_fetch", k, f"fetch {name} {shlex.quote(k)}", f"fetch of {k} from {L}")
                msgs.append(f"{k} is done on {L}; started its fetch ({job})")
            elif a["op"] == "archive":
                job = add("relay_archive", k, f"archive {shlex.quote(k)}", f"archive of {k} from {L}")
                msgs.append(f"started the archive of {k} from {L} ({job})")
            elif a["op"] == "drop":
                if a.get("cleanup"):
                    ST.update_state(lambda st: ((st.get("keys") or {}).get(name, {}).get(k) or {}).update(
                        cleanup=sorted(set(((st.get("keys") or {}).get(name, {}).get(k) or {}).get("cleanup") or []) | set(a["cleanup"]))))
                try:
                    err = RT.drop_remote(name, k, a["rkey"], gone=a.get("gone"))
                except RT.PathsLeft as e:  # task already dropped and cannot run again: release as usual, remove paths next pass
                    msgs.append(f"dropped the task for {k} on {L} but not its results ({e}); will retry next pass")
                    continue
                if err:
                    msgs.append(f"failed to drop {k} on {L} ({err})")
                    kept.add(k)
                else:
                    msgs.append(f"dropped the task and results for {k} on {L}")
            elif a["op"] == "rnice":
                now_nice = hub_nice(k)
                if now_nice not in (None, a["nice"]):
                    msgs.append(f"{k}: nice changed to {now_nice} in the hub queue after this pass read it; left as is on {L}, the next pass follows")
                    continue
                r = RM.set_nice(name, [a["rkey"]], a["nice"])
                msgs.append(f"{k} on {L} set to nice {a['nice']}" if r and r[0] == 0 else f"could not change nice for {k} on {L}: {RM.err_tail((r or [0, 'ssh unreachable'])[1], 150)}")
            elif a["op"] == "forget":
                r = RM.rtq(name, f"forget -- {shlex.quote(a['rkey'])}")
                if r and r[0] == 0:
                    taskq.ST().drop("failtail", k)
                    msgs.append(f"cleared the failure record of {k} on {L} so it runs again there ({a['why']})")
                    events.add("relay", f"{k} retried on {L}: {a['why']}", kind=proto.EV_RETRY, key=k, site=name)
                else:
                    msgs.append(f"could not clear the failure record of {k} on {L}: {RM.err_tail((r or [0, 'ssh unreachable'])[1], 150)}")
            elif a["op"] in ("rstop", "rresume"):
                r = RM.rtq(name, ("stop --why stopped-from-hub-queue -- " if a["op"] == "rstop" else "resume -- ") + shlex.quote(a["rkey"]))
                what = "stopped" if a["op"] == "rstop" else "resumed"
                msgs.append(f"{what} {k} on {L}" if r and r[0] == 0 else f"failed to set {k} {what} on {L}: {RM.err_tail((r or [0, 'ssh unreachable'])[1], 150)}")
        except Exception as e:  # noqa: BLE001
            msgs.append(f"{a['op']} {k} on {L} failed: {e}")
            if a["op"] == "drop":
                kept.add(k)
    return msgs


def submit(name, subs):
    """Start workers as topup decided (the executor type's start) → (messages, failures {problem id: text})."""
    def run(c):
        r = RM.rsh(name, c)
        return r[0], r[1] + r[2]
    return EX.of(name).start(name, subs, run)


def site_view(name, rs, st):
    """Remote status → {real key: dict(state, worker, runs, final, resumable, debug, since)} (tasks of hubstate.sites; since: when a worker there claimed it)."""
    rt = {t["key"]: t for t in (rs.get("taskq") or {}).get("tasks") or []}
    out = {}
    for real in ST.keys_of(st, name):
        a = rt.get(real)
        if a:
            f = (rs.get("tasks") or {}).get(real) or {}
            out[real] = dict(state=a["state"], worker=a.get("worker"), runs=f.get("runs") or [], final=f.get("final"),
                             resumable=f.get("resumable"), ran=a.get("progress"), debug=f.get("debug") or {}, since=a.get("since"))
    return out


def write_status(name, rs, st):
    out = site_view(name, rs, st)
    mine = tuple(proto.safe(k) + proto.SAFE for k in out)  # part logs of the tasks recorded here (taskq log, taskq status --all --json parts)
    segs = [x for x in rs.get("seglogs") or [] if mine and x.get("name", "").startswith(mine)]
    HS.put_site(name, dict(time=time.time(), label=RM.conf(name)["label"], tasks=out, seglogs=segs, squeue=rs.get("squeue"),
                           free=rs.get("free"), bundle=rs.get("bundle"),
                           held={k: r for k, r in RT.refused(st, name).items() if r.get("bundle") == rs.get("bundle")},
                           envs_ok=rs.get("envs_ok")))


def log(lines, name):
    """Lines about one machine in the event log, with its key in the site field (taskq events --site)."""
    events.lines("relay", lines, site=name)


def env_builds(s, name, rows, now, dry, stuck):
    """Envs built from their spec (sites/envs.py): not built, spec changed, build stopped, or out of space past RETRY_S → start
    one taskq site env as a hub job (one at a time per machine: skip while one runs);
    broken builds, no space or missing wheelhouse packages alert site:<machine>:env:<env>. With envs off in [auto], only log to
    the event log. rows, now: remote marker files and time (envs.read_rows or envs_st from the status script). → messages"""
    on = cfg.auto("envs")
    want = EV.wanted(name)
    if not want:
        return []
    st = EV.classify(rows, want, now)
    probs = EV.problems(name, want, st, rows)
    if on:
        for env, msg in probs:
            stuck[alert_id("site", name, "env", env)] = alert(msg[:1500], machine=name, sub="env", key=env, state=st.get(env))
    nb = EV.next_build(want, st, rows, now, skip={k for k, _ in probs if st.get(k) not in (proto.ENV_STATE["failed"], proto.ENV_STATE["nospace"])})
    if nb is None:
        return []
    env, v = nb
    hub, L = M.hub(), M.machine(name)["label"]
    if any(j["name"].startswith(f"{proto.ENV_BUILD}:{name}:") and j["state"] == "running" for j in (s.get("jobs") or {}).get(hub) or []):
        return []
    what = f"env {env} on {L} ({v}, {st[env]})"
    if dry:
        return [f"would build {what}"]
    if not on:
        if C.changed(f"envs_{name}", f"{env} {v}"):
            log([f"(switch off) would build {what}"], name)
        return []
    cmd = f"python3 {shlex.quote(cfg.local('sites', 'envs_cli.py'))} env {name} {shlex.quote(env)} --variant {shlex.quote(v)}"
    try:
        jid = refill.add(proto.ENV_BUILD, f"{name}:{env}", cmd, name, f"build of {what}")
    except jobs.Busy:
        return []
    except Exception as e:  # noqa: BLE001
        stuck[alert_id("relayadd", name, proto.ENV_BUILD, env)] = alert(f"env {env} on {L}: could not start the env build on {hub} ({RM.err_tail(str(e), 200)}); will retry next pass",
                                                                         machine=name, step=proto.ENV_BUILD, key=env)
        return []
    return [f"started the build of {what} ({hub} job {jid})"]


def run_all(s, dry=False, times=None):
    """Called by health.py → (messages, stuck {problem id: text}). Read and prepare each executor (prepare), assign unclaimed
    hub tasks to them in one go (assign), then act per machine (finish). times: a dict that gets each part's seconds
    (prepare:<machine>, assign, finish:<machine>). Executors get their bundle in prepare; the store and other code_only machines
    got theirs at the start of the pass (update_code)."""
    events, stuck, ctxs = [], {}, {}
    times = {} if times is None else times
    t0 = [time.time()]

    def lap(part):
        t = time.time()
        times[part] = round(t - t0[0], 1)
        t0[0] = t
    if not dry:
        try:
            put_watches()
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", "watch")] = f"recording the executors' watch failed: {type(e).__name__}: {e}"[:300]
    if not s["ok"].get(M.hub()) or not s.get("taskq", {}).get(taskq.queue_host()):
        return events, stuck
    for name in M.executors():
        if M.paused(name):
            continue
        try:
            ctxs[name] = prepare(s, name, dry)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", name)] = f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]
        lap(f"prepare:{name}")
    placed = {}
    try:
        more, why = assign(s, ctxs, stuck, placed)
    except Exception as e:  # noqa: BLE001
        more, why = {}, {n: "assignment failed" for n in ctxs}
        stuck[alert_id("relay", "assign")] = f"queue/relay.py assignment failed: {type(e).__name__}: {e}"[:300]
    if not dry:
        try:
            HS.put_placement(dict(t=time.time(), keys=placed.get("keys") or {}, by_site=placed.get("by_site") or {}, sites=why))
        except Exception as e:  # noqa: BLE001
            events.append(f"placement reasons not recorded: {type(e).__name__}: {e}")
    lap("assign")
    for name, c in ctxs.items():
        try:
            ev, st_ = finish(s, name, c, more.get(name, []), why.get(name, ""), dry)
        except Exception as e:  # noqa: BLE001
            ev, st_ = [], {alert_id("relay", name): f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]}
        events += ev
        stuck.update(st_)
        lap(f"finish:{name}")
    return events, stuck


def observe(s):
    """A progress pass: read each executor that runs tasks of the hub queue and record what it shows (write_status: progress
    and ETA rows read it); when its plan holds anything but beats, a change was missed: wake the hub for a pass (hubstate.poke).
    -> messages."""
    mtq = s.get("taskq", {}).get(taskq.queue_host()) or {}
    busy = {t.get("worker") for t in mtq.get("tasks", []) if t.get("state") == proto.S_CLAIMED}
    msgs = []
    for name in M.executors():
        if name not in busy or M.paused(name):
            continue
        rs = remote_status(name)
        if rs is None:
            continue
        st = ST.load_state()
        write_status(name, rs, st)
        acts = [a for a in plan(s, name, rs, st)[0] if a["op"] != "beat"]
        if acts:
            HS.poke("missed", name)
            msgs.append(f"{RM.conf(name)['label']}: a change was not acted on ({', '.join(sorted({a['op'] for a in acts}))}); asked for a pass")
    return msgs


def sweep():
    """The store's orphan sweep (taskq internal sweep, a hub IO job the daily upkeep queues): it walks the store's whole data and
    blob dirs (minutes on cold metadata) → exit code."""
    name = M.store()
    rs = remote_status(name)
    if rs is None:
        print(f"relay.py sweep: cannot read {name}'s status", file=sys.stderr)
        return 1
    msgs, _ = cleanup(name, rs, orphans=True)
    log(msgs, name)
    print("\n".join(msgs) or "nothing to remove")
    return 0


def watch_spec(name):
    """What machine name's agent watches → [[id, every, command], ...]: its queue digest (taskq.py digest; D lines for the
    root against the cleaning threshold and for the disk alert) and its scheduler's digest (executors digest_cmd)."""
    m = RM.conf(name)
    disks = [f"{RM.root(name)}:{m['budget'][0]}"] + ([f"{m['disk'][0]}:{m['disk'][1]}"] if m.get("disk") else [])
    q = f"{RM.prefix(name)} {RM.py(name)} {cfg.bundle_rel('queue', 'taskq.py')} digest" + "".join(f" --disk {shlex.quote(d)}" for d in disks)
    out, ex = [["queue", proto.WATCH_EVERY, q]], EX.of(name)
    if ex is not None:
        out.append(["sched", *ex.digest_cmd(name)])
    return out


def put_watches():
    """Record what each executor's watch runs (hubstate.put_watches) for taskq hub run: it runs the commands itself for a machine
    without an agent (not while paused) and checks that each agent's runs keep coming."""
    w = {}
    for name in M.executors():
        ag = bool(RM.conf(name).get("agent"))
        w[name] = dict(agent=ag, run=not ag and not M.paused(name), entries=watch_spec(name))
    HS.put_watches(w)


def sync_watch(name):
    """Give name's agent the current watch list when the one it reports differs → notes."""
    import agent_box
    w, spec = agent_box.watch_state(name), watch_spec(name)
    if w is None or w["watch_set"] == agent_box.watch_digest(spec):
        return []
    ok, msg = agent_box.set_watch(name, spec)
    return [] if ok else [f"{RM.conf(name)['label']}: setting its watch failed: {msg}"]


def prepare(s, name, dry):
    """Read remote state (deploy first when unreadable or the bundle differs, then read again), clean up and plan this
    machine's actions → dict(rs, st, acts, stuck, notes)."""
    st, L = ST.load_state(), RM.conf(name)["label"]
    rs = remote_status(name)
    notes = []
    # status unreadable but reachable: no bundle yet (new machine) or the old remote bundle cannot run the new status script → deploy first, then read again
    cur = RM.current_bundle(name) if rs is None and not dry else None
    ph = {"bundle": cur or None} if cur is not None else None
    if ph is not None:
        rs = ph
    if not dry and rs is not None:
        try:
            bid, path = wanted_bundle()
            if rs.get("bundle") != bid:
                try:
                    deploy(name, bid, path, claim_times(rs))
                    notes.append(f"{L} switched to code {bid}")
                    rs = remote_status(name)
                except RuntimeError as e:
                    notes.append(str(e))
                    rs = None  # still the old bundle over there, whose commands and paths may not match: treat as unreachable, only beat, push next time
        except Exception as e:  # noqa: BLE001
            notes.append(f"building or pushing the bundle to {L} failed: {e}")
            rs = None  # same: on timeout or build failure the remote side still has the old bundle
    if ph is not None and rs is ph:  # no deploy (same bundle) or still unreadable after deploying
        rs = None
    if rs is not None and not dry and RM.conf(name).get("agent"):
        notes += sync_watch(name)
    if rs is not None and not dry:
        ST.update_state(lambda x: (x.setdefault("last_ok", {}).update({name: time.time()}), RT.keep_refused(x, name, rs.get("bundle"))))
        write_status(name, rs, ST.load_state())
    if rs is not None and not dry:
        msg, freed = cleanup(name, rs)
        notes += msg
        if freed:
            rs = remote_status(name) or rs
    st = ST.load_state()
    acts, stuck = plan(s, name, rs, st)
    if rs is not None and "envs_st" in rs:
        notes += env_builds(s, name, rs["envs_st"], rs["now"], dry, stuck)
    return dict(rs=rs, st=st, acts=acts, stuck=stuck, notes=notes)


def cleanup(name, rs, orphans=False):
    """Remove data views and blobs nothing needs on name (relay_store.gc; orphans: also the store's orphan sweep) → (notes,
    whether anything was removed)."""
    L = RM.conf(name)["label"]
    try:
        st = ST.load_state()
        reg = (st.get("views") or {}).get(name) or {}
        keep = {v for k in ST.keys_of(st, name).values() for v in ST.paths_of(k)}
        keep |= {v for v, t in reg.items() if time.time() - t < proto.VIEW_KEEP}
        g = ST.gc(name, keep, RM.op, views=reg, orphans=orphans)
        if g and g["removed_views"]:
            ST.update_state(lambda x: [((x.get("views") or {}).get(name) or {}).pop(v, None) for v in g["removed_views"]])
        if g and (g["removed_views"] or g["removed_blobs"]):
            return [f"{L} cleanup: removed {len(g['removed_views'])} data views and {g['removed_blobs']} blobs,"
                    f" freed {g['freed'] / 1e9:.0f} GB, {g['free'] / 1e9:.0f} GB left"], True
    except Exception as e:  # noqa: BLE001
        return [f"{L} cleanup failed: {e}"], False
    return [], False


def push_switches(name, rs, dry, now=False, run=None):
    """Bring machine name's copy of its switches up to date: switches.site_doc → ROOT["overrides"] (read by consumers/drain.py
    and gpu_pad.py), and stop the resident workers a drain "on" covers that still run (SIGTERM: they release their tasks and
    exit 0; a Slurm worker stops on reading the file). Writes only what differs from what was last written there (meta
    switches_pushed:<machine>). rs: this pass's remote state (its worker jobs), or None
    (now=True: taskq drain right after the change; a machine not reachable now, relay_remote.unreachable, is left to the next pass).
    → (lines, {problem id: alert}); dry: the lines only."""
    m = RM.conf(name)
    L = m["label"]
    ws = M.workers(name)
    doc = switches.site_doc(name, {w["name"]: w["id"] for w in ws})
    was = (switches.pushed(name) or {}).get("doc", {})
    live = (rs or {}).get("jobs")
    live = None if live is None else {j["name"] for j in live if j["state"] == "running"}
    kill = [w for w in ws if (switches.drained(name, w["name"]) or {}).get("value") == "on" and EX.of(name).RESIDENT
            and (live is None or w["id"] in live)]
    write = doc != was
    if not write and not kill:
        return [], {}
    what = (["switches" if doc else "no switches"] if write else []) + [f"stop {w['id']}" for w in kill]
    if dry:
        return [f"{L}: would push {', '.join(what)}"], {}
    why = now and RM.unreachable(name)
    if why:
        return [f"{L}: not contacted now ({why}); the next pass pushes it"], {}
    run = run or (lambda c, i=None: RM.rsh(name, c, input=i))
    msgs, stuck, aid = [], {}, alert_id("site", name, "switches")
    if write:
        r, f = R.q(RM.root(name)), proto.ROOT["overrides"]
        res = run(f"mkdir -p {r}/{os.path.dirname(f)} && cat > {r}/{f}.tmp && mv {r}/{f}.tmp {r}/{f}", json.dumps(doc, ensure_ascii=False))
        if res[0] != 0:
            stuck[aid] = alert(f"cannot write the switches on {L} ({RM.err_tail(res[1] + res[2], 150)}); a drain or GPU pad change"
                               " there waits until it can", after=60)
            return [], stuck
        switches.mark_pushed(name, dict(doc=doc))
        msgs.append(f"{L}: pushed {', '.join(x for x in what if not x.startswith('stop '))}")
    for w in kill:
        ok, out = EX.of(name).stop_worker(name, lambda c: (lambda r: (r[0], r[1] + r[2]))(run(c)), w)
        msgs.append(f"{L}: {'stopped' if ok else 'could not stop'} {w['id']} (drained){'' if ok else ': ' + out}")
    return msgs, stuck


def finish(s, name, c, more, why, dry):
    """Carry out prepare's actions and assign's tasks, push switches, then top up workers → (messages, stuck)."""
    L, rs, acts, stuck, notes = RM.conf(name)["label"], c["rs"], c["acts"], c["stuck"], c["notes"]
    sw, sst = push_switches(name, rs, dry) if rs is not None else ([], {})
    stuck.update(sst)
    notes = notes + sw
    subs, swhy, failed = (topup(name, rs) if rs is not None else ([], "unreachable", {}))
    stuck.update(failed)
    todo = [a for a in acts if a["op"] != "beat"]
    desc = ", ".join(f"{a['op']} {a['key']}" for a in todo + more)
    sdesc = ", ".join(EX.of(name).describe(x) for x in subs)
    if dry:
        return [f"{L}: would {desc}" if desc else f"{L}: nothing to do ({why})",
                f"{L}: would {sdesc}" if sdesc else f"{L}: submitting no jobs ({swhy})"] + notes, stuck
    msgs = notes + execute(name, acts, s, stuck=stuck) + execute(name, more, s, stuck=stuck)
    m2, st2 = submit(name, subs)
    msgs += m2
    stuck.update(st2)
    log(msgs, name)
    return msgs, stuck


def main(argv):
    ap = argparse.ArgumentParser(description="Relay for executors (taskq plan shows what each executor would do now)")
    if argv[:1] == ["jobs"]:
        return jobs_main(f"{ap.prog} jobs", argv[1:])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("stage", help="stage inputs and add to the remote queue")
    p.add_argument("name")
    p.add_argument("key")
    p.add_argument("--nice", type=int)
    p.add_argument("--no-add", action="store_true")
    p = sub.add_parser("fetch", help="fetch a finished task, verify it and put it in the store data dir")
    p.add_argument("name")
    p.add_argument("key")
    p = sub.add_parser("archive", help="back up this task's store results to the backup machine and verify")
    p.add_argument("key")
    p = sub.add_parser("bundle", help="push the wanted bundle and switch current (an executor, or a store/hub with a root)")
    p.add_argument("name")
    p = sub.add_parser("status", help="remote queue, disk, code and jobs")
    p.add_argument("name")
    p = sub.add_parser("resend", help="replace staged tasks' specs in the remote queue with the hub's current ones")
    p.add_argument("name")
    sub.add_parser("sweep", help="the store's orphan sweep: remove blobs and data no task uses")
    a = ap.parse_args(argv)
    if getattr(a, "name", None):
        a.name = machine_name.key(a.name)
    why = C.format_problem() if a.cmd in ("stage", "fetch", "archive", "sweep") else None
    if why:  # hub IO jobs: not on state in another format (taskq self migrate first)
        print(f"{ap.prog} {a.cmd}: not run: {why}", file=sys.stderr)
        return 1
    if a.cmd == "archive":
        try:
            RT.archive(a.key)
        except (RelayError, S.SpecError, RuntimeError) as e:
            print(f"{ap.prog} archive {a.key}: {e}", file=sys.stderr)
            return proto.EXIT["gone"] if isinstance(e, RT.Gone) else 1
        return 0
    if a.cmd == "bundle" and a.name in code_only():
        return bundle_cmd(ap.prog, a.name, lambda: bundle(a.name, RM.current_bundle(a.name), claims=[]))
    if a.cmd == "status":
        return status_cmd(ap.prog, a.name)
    if a.cmd == "sweep":
        return sweep()
    if not M.is_exec(a.name):
        print(f"{ap.prog} {a.cmd}: no executor {a.name} (have: {', '.join(M.executors()) or 'none'})", file=sys.stderr)
        return 2 if a.cmd == "stage" else proto.EXIT["gone"]
    if a.cmd in ("stage", "fetch"):
        if a.cmd == "stage" and a.nice is None and not a.no_add:
            ap.error("--nice is required (or use --no-add)")
        try:
            if a.cmd == "fetch":
                RT.fetch(a.name, a.key)
            elif RT.stage(a.name, a.key, a.nice, add=not a.no_add) is None:
                return NOSLOT_RC
        except (RelayError, S.SpecError, RuntimeError, OSError, subprocess.SubprocessError) as e:
            if a.cmd == "stage":
                print(f"relay.py {a.cmd} {a.name} {a.key}: {type(e).__name__}: {e}", file=sys.stderr)
                return 1
            print(f"{ap.prog} {a.cmd} {a.name}: {e}", file=sys.stderr)
            return proto.EXIT["gone"] if isinstance(e, RT.Gone) else 1
    elif a.cmd == "bundle":
        rs = remote_status(a.name)
        return bundle_cmd(ap.prog, a.name, lambda: bundle(a.name, (rs or {}).get("bundle"), claim_times(rs)))
    elif a.cmd == "resend":
        RT.resend(a.name)
    return 0


def status_cmd(prog, name):
    """taskq site status: an executor's queue, then its disk, code and jobs (Slurm: running and queued; resident: its workers)."""
    if not M.is_exec(name):
        print(f"{prog} status: no executor {name} (have: {', '.join(M.executors()) or 'none'})", file=sys.stderr)
        return proto.EXIT["gone"]
    rs = remote_status(name)
    if rs is None:
        print(f"cannot read {name}", file=sys.stderr)
        return 1
    print(taskq.queue_text(rs["taskq"]))
    sq, more = rs.get("squeue"), ""
    if sq is not None:  # Slurm rows: id, name, state, time, partition, reason (node when running)
        why = {}
        for j in sq:
            if j[2] != "RUNNING":
                why[j[-1].strip("()")] = why.get(j[-1].strip("()"), 0) + 1
        n = sum(j[2] == "RUNNING" for j in sq)
        more = f"; jobs {n} running, {len(sq) - n} queued" + (f" ({', '.join(f'{k} {v}' for k, v in sorted(why.items()))})" if why else "")
    print(f"{rs['free'] / 1e9:.0f} GB free; code {rs['bundle']}{more}")
    if rs.get("jobs") is not None:
        print("\n".join(job_lines(recent(rs["jobs"], time.time()), time.time())) or "no worker jobs")
    return 0


def recent(js, now):
    """Running, failed and lost jobs, and the others that ended in the last hour."""
    return [j for j in js if j["state"] in ("running", "failed", "lost") or now - (j["ended"] or j["started"]) < 3600]


def job_lines(js, now):
    """One line per job: id, state (with its exit code when not 0), start, how long it ran, name and what it does."""
    out = []
    for j in js:
        st = j["state"] + ("" if j["rc"] in (None, 0) else f" {j['rc']}")
        took = ((j["ended"] or now) - j["started"]) / 60
        out.append(f"{j['id']:>6}  {st:<11} {time.strftime('%m-%d %H:%M', time.localtime(j['started']))} {took:>6.0f} min  {j['name']}"
                   + (f"  ({j['label']})" if j.get("label") else ""))
    return out


def jobs_main(prog, argv):
    """taskq jobs [<machine>] [--all]: the hub's jobs (stage, fetch, archive, sweep, env build) or a resident executor's worker
    jobs, oldest first: running, failed and lost ones and those ended in the last hour (--all: every job kept).
    taskq jobs log <id> [<machine>] [-n N]: the end of that job's output."""
    ap = argparse.ArgumentParser(prog=prog, description=jobs_main.__doc__)
    log_ = argv[:1] == ["log"]
    if log_:
        ap.add_argument("log")
        ap.add_argument("id", type=int)
        ap.add_argument("-n", type=int, default=50, help="lines (default 50)")
    else:
        ap.add_argument("--all", action="store_true", help="every job kept, not only recent and unfinished ones")
    ap.add_argument("machine", nargs="?", help="the hub (default) or an executor with resident workers")
    a = ap.parse_args(argv)
    name = machine_name.key(a.machine) if a.machine else M.hub()
    if name != M.hub() and not (name in M.MACHINES and M.resident(name)):
        print(f"{prog}: {name} has no jobs (the hub and executors with resident workers do: "
              f"{', '.join([M.hub()] + [n for n in M.MACHINES if M.resident(n)])})", file=sys.stderr)
        return proto.EXIT["gone"]
    d = cfg.state(proto.JOBS)
    if log_ and name == M.hub():
        if jobs.get(d, a.id) is None:
            print(f"{prog}: no job {a.id} on {name}", file=sys.stderr)
            return proto.EXIT["job_none"]
        sys.stdout.write(jobs.tail(d, a.id, a.n))
        return 0
    if name == M.hub():
        js = jobs.jobs(d)
    else:
        rc, out, err = C.run_on(name, EX.of(name).jobs_cmd(name, *(["log", str(a.id), "-n", str(a.n)] if log_ else ["list", "--json"])))
        if rc:
            print(f"{prog}: cannot read {name}'s jobs ({RM.err_tail(out + err, 200)})", file=sys.stderr)
            return 1
        if log_:
            sys.stdout.write(out)
            return 0
        js = json.loads(out)
    now = time.time()
    print("\n".join(job_lines(js if a.all else recent(js, now), now)) or f"no jobs{'' if a.all else ' running or recent'} on {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

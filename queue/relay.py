#!/usr/bin/env python3
"""Relay for executors: the hub claims tasks for an executor, stages their inputs, adds them to its queue, fetches results back
to the store (queue/README.md "Sending tasks: relay -> refill.choose", "Data: inputs, cleanup, fetching").
Every scheduling pass calls run_all, the only entry point for sending tasks. Data moves in relay_transfer.py, remote commands and
the root layout are in relay_remote.py, hub-side bookkeeping and remote cleanup in relay_store.py.

    taskq plan                                     what a pass would do now (its dry run), sending included
    taskq internal stage <name> <key> (--nice N | --verify-only | --repair ADDED INPUT_SINCE)
    taskq internal fetch <name> <key>              fetch a finished task, verify it and put it in the store data dir
    taskq site bundle <name>                       build a bundle, push it and switch current
    taskq site status <name>                       executor queue, capacity, environment and exceptions
    taskq jobs [<machine>] [--all]                 the hub's jobs (stage, fetch, backup, env build) or an executor's workers
    taskq jobs log <id> [<machine>]                the end of one job's output
    taskq jobs stop <id>                           stop one of the hub's jobs and every process it started
    taskq site resend <name>                       verify frozen steps and recover lost acknowledgements
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import cache, lru_cache
import hashlib
import json
import os
import shlex
import signal
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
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
from reasons import summary as placement_summary, text as reason_text  # noqa: E402
import remote as R  # noqa: E402
import executors as EX  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import relay_bundle as RB  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import hubstate as HS  # noqa: E402
import relay_transfer as RT  # noqa: E402
from relay_flow import FETCH, RESTAGE, STAGE, TRANSFERS, Candidate, History, Phase, Placement, failed, op as relay_op, partial_return, repair  # noqa: E402
import switches  # noqa: E402
import events  # noqa: E402
import ws  # noqa: E402
import envs as EV  # noqa: E402
import jobs  # noqa: E402



# ---------------- remote state ----------------
def remote_status(name, ws=(), *, errors=None):
    """→ remote status dict; unreachable (relay_remote.unreachable) or failed → None. ws: envs made from workspace env files
    whose marker files are read too."""
    c = M.machine(name)
    if errors is None:
        errors = {}
    errors.pop(name, None)
    if why := RM.unreachable(name):
        errors[name] = why
        return None
    display = bool(M.machine(M.hub()).get("ui_proxy"))
    restricted = display and c["scheduler"] == "slurm" and HS.nodes_restricted(name)
    try:
        rs = RM.op(name, "status", dict(sched=c["scheduler"], env_root=M.env_root(name),
                                        resources=display and not restricted, account_only=restricted,
                                        envs=sorted(set(EV.wanted(name)) | set(ws))), timeout=proto.SITE_STATUS_TIMEOUT)
    except RM.OperationError as e:
        errors[name] = e.reason
        return None
    except RM.OldBundle:
        errors[name] = "executor bundle missing or outdated"
        return None
    except RuntimeError:
        errors[name] = "status request failed"
        return None
    queue = rs.get("taskq") if isinstance(rs, dict) else None
    if not isinstance(queue, dict) or not isinstance(queue.get("tasks"), list) or queue.get("unreadable_rows"):
        errors[name] = "executor queue is incomplete"
        return None
    if restricted:
        # Keep the denial even when squeue fails or the old bundle doesn't know account_only yet.
        rs["resources"] = dict(nodes_restricted=True, nodes=None)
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
    """Keep every old bundle when even one active worker's original start is unknown."""
    queue = (rs or {}).get("taskq") or {}
    if queue.get("tasks") is None or queue.get("unreadable_rows"):
        return None
    times = []
    for task in queue["tasks"]:
        if task.get("control_error") or task.get("claim_confirmed") is False:
            return None
        since = task.get("since")
        if since is None and not (task.get("state") == proto.S_CLAIMED or task.get("worker") or task.get("worker_held")):
            continue
        if type(since) not in (float, int) or not 0 < since <= time.time() + proto.CODE_CLAIM_SLACK:
            return None
        times.append(since)
    return times


@lru_cache(maxsize=1)
def bundle_archive(path):
    """All sites receive identical bytes from the immutable content-addressed directory."""
    data = subprocess.run(["tar", "-C", path, "-cf", "-", "."], capture_output=True, check=True).stdout
    return data, hashlib.sha256(data).hexdigest()


def deploy(name, bid, path, claims=None):
    """Push the bundle and switch current (atomic mv -T).
    On first deployment create the directories, queue and format stamp. Record the machine name in the root.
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
    tar, sha = bundle_archive(path)
    cur = os.path.relpath(ROOT["current"], ROOT["code"])  # name under code/
    base = '"$R"'
    tq = f"{base}/{ROOT['queue']}/{proto.QUEUE['tasks']}"
    mf, fm = f"{base}/{ROOT['machine']}", f"{base}/{ROOT['format']}"
    cmd = (f"set -e; R={r}; mkdir -p {' '.join(base + '/' + d for d in proto.MKDIRS)}; "
           f"exec 9> {base}/{ROOT['deploy_lock']}; flock -w 300 9; "
           # The empty queue is the commit point. Never relabel a pre-existing (possibly older) queue or stamp.
           f"if [ ! -e {tq} ]; then "
           f"[ -e {fm} ] || {{ echo {proto.FORMAT} > {fm}.tmp.$$; mv -f {fm}.tmp.$$ {fm}; }}; "
           f": > {tq}.tmp.$$; mv -f {tq}.tmp.$$ {tq}; fi; "
           f"echo {shlex.quote(name)} > {mf}.tmp.$$; mv -f {mf}.tmp.$$ {mf}; cd {base}/{ROOT['code']}; "
           "find . -maxdepth 1 -name '*.tmp.*' -mtime +0 -exec rm -rf {} + || true; "  # left by earlier interrupted deploys (nobody else pushes under the lock)
           f"t={b}.tmp.$$; rm -rf $t $t.tar; cat > $t.tar; "
           f"if [ \"$(sha256sum < $t.tar | cut -d' ' -f1)\" != {sha} ]; then rm -f $t.tar; echo 'bundle transfer incomplete' >&2; exit 3; fi; "
           f"if [ ! -d {b} ]; then mkdir $t; tar -xf $t.tar -C $t; mv -T $t {b}; fi; rm -f $t.tar; "
           f"touch {b}; ln -sfn {b} {cur}.tmp.$$; mv -T {cur}.tmp.$$ {cur}")
    if claims is not None:
        floor = int(min([time.time() - proto.CODE_KEEP_S] + [c - proto.CODE_CLAIM_SLACK for c in claims]))
        cmd += (f"; ls -1t | grep -vx {cur} | grep -v '\\.tmp' | tail -n +{proto.CODE_KEEP + 1} | "
                f"while read -r d; do if [ \"$d\" != {b} ] && [ \"$(stat -c %Y \"$d\")\" -lt {floor} ]; then rm -rf \"$d\"; fi; done")
    rc, _, err = C.run_on(name, cmd, timeout=600, input=tar)
    if rc:
        raise RuntimeError(f"could not push bundle {bid} to {M.label(name)}: {RM.err_tail(err)}")


BUNDLE_REF = "origin/main"  # commit to build bundles from (pinned in tests; pushing main elsewhere does not change it)


def bundle_key(core, config):
    """Key the runtime by its source revision and the exact configuration snapshot."""
    return f"{core}:{RB.bundle_id(config)}"


def wanted_bundle():
    """The bundle every executor should use (the same everywhere) → (name, path on the hub): built from BUNDLE_REF in the
    project repo and RB.CORE_REF in the core repo. When the key (bundle_key) is unchanged and the bundle still exists, reuse
    the recorded one (bundle_for in relay's bookkeeping) instead of rebuilding."""
    commit = RB.project_ref(BUNDLE_REF)
    core = RB.git("rev-parse", "--verify", RB.CORE_REF, repo=cfg.CORE).strip()
    config = RB.config_files(commit)
    key = bundle_key(core, config)
    had = ST.load_state("bundle_for").get("bundle_for") or {}
    bid = had.get(key)
    path = os.path.join(os.path.expanduser(RB.OUT), bid) if bid else None
    if not path or not os.path.isdir(path):
        bid, path = RB.build(commit, core=core, config=config)
        ST.update_state(lambda x: x.update(bundle_for={key: bid}), "bundle_for")
    return bid, path


def bundle(name, have=None, claims=None, wanted=None):
    """Push the wanted bundle when it differs from remote current (claims as in deploy) → message (None when unchanged)."""
    bid, path = (wanted or wanted_bundle)()
    if bid == have:
        return None
    deploy(name, bid, path, claims)
    return f"{M.label(name)} switched to code {bid}"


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


def update_code(stuck, wanted=None):
    """Push the wanted bundle to code_only machines whose current differs, and to the store when it is an executor without a
    bundle yet (a new root; its later switches happen in prepare, which knows its claims) → messages (also in the event log).
    Called by health.py at the start of each pass, before anything runs in those bundles (reading the hub queue,
    collecting job status), so a new root works from its first pass and a changed site_ops is used the pass it ships."""
    out = []
    co = code_only()
    for name in co + [n for n in (M.store(),) if n not in co]:
        if M.paused(name):
            continue
        try:
            cur = RM.current_bundle(name)
            if cur is None:
                stuck[alert_id("code", name)] = f"cannot reach {M.label(name)} to read its bundle"
                continue
            if cur and name not in co:
                continue
            msg = bundle(name, cur, claims=[] if name in co else None, wanted=wanted)
            if msg:
                log([msg], name)
                out.append(msg)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("code", name)] = f"building or pushing the bundle to {M.label(name)} failed: {e}"[:300]
    return out


def prune_bundles(bid):
    """Keep on the hub only the wanted bundle, the ones executors use (bundle of each executor's hubstate.sites row) and the
    newest few (relay_bundle.prune)."""
    keep = {bid} | {d.get("bundle") for d in HS.sites().values()}
    return RB.prune(keep - {None})


# ---------------- each pass ----------------
def running(job):
    return job is not None and job["state"] == "running"


def transfer_failure(op, job, name, label, key, kept):
    doing = op.failure.format(key=key, label=label)
    how = "stopped by hand" if job["state"] == "stopped" else f"exit {job['rc']}"
    return alert(f"{doing} failed ({M.hub()} job {job['id']}, {how}); {kept}. Its output: taskq jobs log {job['id']};"
                 f" taskq retry {key} runs it again next pass", machine=name, step=op.op, job=job["id"], rc=job["rc"])


def index_queue(s):
    """Index this pass's Hub rows without retaining indexes on the caller's next snapshot."""
    if "by_key" in s:
        return s
    queue = (s.get("taskq") or {}).get(taskq.queue_host()) or {}
    by_key, assigned, jobs_by_site = {}, {}, {}
    for task in queue.get("tasks") or ():
        by_key[task["key"]] = task
        if name := task.get("assigned"):
            assigned.setdefault(name, {})[task["key"]] = task
    jobs = (s.get("jobs") or {}).get(M.hub())
    for job in jobs or ():
        if name := job.get("to"):
            jobs_by_site.setdefault(name, []).append(job)
    moving = {j["key"]: j for j in jobs or () if j.get("step") in proto.TASK_TRANSFER_STEPS and running(j)}
    return dict(s, by_key=by_key, assigned=assigned, jobs_by_site=jobs_by_site, moving=moving, jobs_known=jobs is not None)


def pass_controls(s):
    """The pass's one reading of the Hub switches, with the drains this pass plans (windows, automatic)."""
    return s["controls"]


def stored_sites(s):
    """The pass's one reading of the executor reports stored at earlier passes (hubstate.site_records)."""
    if "stored_sites" not in s:
        s["stored_sites"] = HS.site_records()
    return s["stored_sites"]


def remote_rows(rs):
    return {t["key"]: t for t in (rs.get("taskq") or {}).get("tasks") or ()}


def plan(s, name, rs, st, now=None, *, view=None, rt=None, blocking):
    """→ (actions, stuck {problem id: text}). rs: remote state (None = unreachable); st: load_state(); blocking: the pass's
    pass_blocking.
    An action is dict(op=release|stage|restage|fetch|drop|rstop|rresume|rnice|forget|failtail|drain, key, ...);
    failtail copies a failure record over there into the hub queue (taskq show) and logs it; drain (key: the machine) drains it
    automatically (auto_drain)."""
    now = now or time.time()
    mtq = s.get("taskq", {}).get(taskq.queue_host())
    if not mtq or not mtq.get("enabled") or mtq.get("unreadable_rows"):
        return [], {}
    s = index_queue(s)
    mt, mine = s["by_key"], s["assigned"].get(name, {})
    L, keys = M.label(name), ST.keys_of(st, name)
    acts, stuck = [], {}
    remote = (rs or {}).get("taskq") or {}
    if remote.get("tasks") is None or remote.get("unreadable_rows"):
        pending = sum(t["state"] != "done" for t in mine.values())
        last = (st.get("last_ok") or {}).get(name, 0)
        if pending and now - last > proto.SITE_FRESH:
            reason = s.get("status_errors", {}).get(name, "executor queue is incomplete" if rs else "status unavailable")
            stuck[alert_id("site", name, "down")] = alert(
                f"cannot read {L}'s status{f' for {(now - last) / 3600:.1f} h' if last else ''} ({reason})."
                f" Progress is unknown for {pending} claimed tasks", reason=reason,
                hours=round((now - last) / 3600, 1) if last else None, tasks=pending)
        return acts, stuck
    if rt is None:
        rt = remote_rows(rs)
    if view is None:
        view = site_view(name, rs, st, rt=rt)
    refused = RT.refused(st, name, tasks=mt, bundle=rs.get("bundle"))
    switch = st.get("site_code", {}).get(name, {})
    history = History(s["jobs_by_site"].get(name, ()), mt, name, switch.get("since", 0))
    controls = pass_controls(s)
    pause, winding = controls.pause(name), controls.pausing(name)
    failing = {k: name for k, a in rt.items() if a.get("state") == proto.S_FAILED}
    retry = events.retry_log(failing, now, added={k: (mt.get(k) or {}).get("added") for k in failing})

    def ws_wait(t):
        if t.get("recipe") != proto.WS_RECIPE:
            return None
        return ws_facts(s, blocking).waits(t["key"])

    def complaint(op, job, key, kept="claim kept"):
        stuck[alert_id(op.alert, key)] = transfer_failure(op, job, name, L, key, kept)

    def transfer(op, key, placement=None):
        phase, job = history.status(op, key, now, placement)
        if phase is Phase.STUCK:
            complaint(op, job, key, "claim kept")
        return phase, job

    def act(op, key, **data):
        if not relay_op(op).competes or data.get("verify"):
            return dict(op=op, key=key, **data)
        inputs = None if op in ("forget", "rresume") else "all" if op == STAGE.op and key not in keys else "missing"
        return Candidate(name, inputs, op=op, key=key, **data)

    def late(key, ft):
        if now - ft["ended"] > proto.FETCH_LATE:
            stuck[alert_id("relayfetch", key)] = alert(f"{key} on {L} was fetched successfully ({M.hub()} job {ft['id']}), but {M.hub()} still does not see it as done;"
                                                       f" check the result dir on {M.hub()}", machine=name, step="late", job=ft["id"])

    def placed_done(t, key, k, a):
        """Retire only the assignment whose results the store has published."""
        if k and k.get("claim_token") != t.get("claim_token"):
            stuck[alert_id("site", name, "orphan", key)] = alert(f"{key} on {L} has a different placement; keeping its results")
            return []
        ft = history.last(FETCH, key)
        seen = (ST.SEEN, view[key]) if key in view else (ST.CONFLICT if a else ST.ABSENT, None)
        verdict = ST.publication(t, k, seen, ft, now)
        if verdict != ST.PUBLISHED:
            # A visible marker without publication acknowledgement only protects
            # the remote result. Recheck exactly this placement on ordinary retry.
            if verdict == ST.FETCH_DUE and k:
                if transfer(FETCH, key)[0] in (Phase.START, Phase.DONE):
                    return [act(FETCH.op, key)]
            elif failed(ft):
                complaint(FETCH, ft, key)
            return []
        why = f"done, it is on {M.hub()}"
        return [act("drop", key, release=why) if k else act("release", key, why=why)]

    def assigned(t, key, k, a):
        steps = []
        tstate = t["state"]
        asked = False
        if a:
            ast = a["state"]
            same = t.get("claim_token") == k.get("claim_token")
            if not same or k.get("accepted") is False:
                # A lost add reply is read-only recovery, even after a stop or a fast completion.
                # Only a stopped predecessor can be adopted under a new assignment.
                if same or ast == proto.S_STOPPED and tstate not in (proto.S_STOPPED, proto.S_DONE):
                    if key not in refused and transfer(STAGE, key)[0] in (Phase.START, Phase.DONE):
                        steps.append(act(STAGE.op, key, nice=t["nice"], verify=same))
                    return steps
                stuck[alert_id("site", name, "orphan", key)] = alert(
                    f"{key} on {L} is not confirmed for this assignment; keeping its results there", state=ast)
                return steps
            fid = proto.failure_id(a.get("fail_tail"), name) if ast == proto.S_FAILED else None
            asks = retry[key]["asked"] if fid else []
            asked = any(taskq.same_failure(name, a["fail_tail"], ask) for ask in asks)
            if not asked and newer_tail(name, a.get("fail_tail"), t.get("fail_tail")):
                steps.append(act("failtail", key, tail=dict(a["fail_tail"], machine=name), group=fail_group(t)))
        else:
            ast = None
        if tstate == "done":
            return steps + placed_done(t, key, k, a)
        if not a and k is not None and (fate := unlisted(k, key in history.staging)) == RECONCILE:
            reconcile_alert(key, k)
            return steps
        # Keep partial output acknowledgements separate from successful publication.
        # A failed step retains its original claim; never let a retry race the pull.
        mounted = (k or {}).get("frozen", {}).get("store", {}).get("params", {}).get("mounted")
        held = ast == proto.S_STOPPED and (tstate == proto.S_CLAIMED and proto.ready_held(a.get("stopped"))
                                           or winding and tstate == proto.S_STOPPED)
        retire = winding and (ast == proto.S_STOPPED and tstate == proto.S_STOPPED or ast == proto.S_FAILED and (
            asked or taskq.same_failure(name, a.get("fail_tail"), t.get("fail_tail"))))
        sync = None
        if held or winding and ast == proto.S_FAILED or (
                mounted and ast in ("failed", "stopped") and any(m["mode"] == "rw" for m in mounted["mounts"])):
            sync = progress_receipt(a)
            if not sync:
                stuck[alert_id("site", name, "orphan", key)] = alert(f"{key}: missing stop or failure identity on {L}", unknown=True)
                return steps
            if k.get("synced_failure") != sync:
                phase, job = history.status(FETCH, key, now, sync)
                if phase in (Phase.START, Phase.DONE):
                    steps.append(act(FETCH.op, key, partial=sync))
                elif phase is Phase.STUCK:
                    complaint(FETCH, job, key)
                return steps
            if held and proto.ready_held(a.get("stopped")):
                return steps + [act("drop", key, held_stop=a["stopped"], synced=sync, release="progress returned to Store")]
        if retire:
            kept = "failure kept" if ast == proto.S_FAILED and not asked else "stopped" if ast == proto.S_STOPPED else "taskq retry"
            return steps + [act("drop", key, synced=sync, pause_request=winding["request"], attempt=fid if ast == proto.S_FAILED else None, release=f"{L} is pausing ({winding['why']}); {kept}, handed back to the hub queue")]
        if tstate == "stopped" and ast != "done":
            if a and ast != "stopped":
                return steps + [act("rstop", key)]
            if not a and running(history.last(STAGE, key)):
                return steps
            if not a and k is not None and fate == ABANDON and k.get("claim_token") == t.get("claim_token"):
                return steps + [act("abandon", key, placement=Placement.of(k), release="stopped before queueing")]
            return steps + [act("release", key, why="stopped (taskq.py stop)" + ("; remote results kept" if a else ""))]
        if a is None:
            why = None
            rf = refused.get(key)
            if rf:
                why = f"the {L} queue refused its spec ({rf.get('err')}); handed back until {L} switches bundles"
            elif transfer(STAGE, key)[0] in (Phase.START, Phase.DONE):
                if k is None and t.get("spec"):
                    routes, base_of = pass_routes(s)
                    workers = refill.static_options(t["spec"], routes, base_of=base_of,
                                                    capacity={name: refill.capacity(name, rs)})[0].get(name)
                    if not workers or refill.blocked(name, workers, controls.drains()):
                        return steps
                why = reason_text(ws_wait(t))
                if not why and not ST.in_use_by(st, name, key):
                    return steps + [act(STAGE.op, key, nice=t["nice"], **({"first": True} if key in arrivals(s) else {}))]
            if why:
                return [act("drop", key, gone=True, release=why) if k else act("release", key, why=why)]
            return steps

        if ast not in ("done", "failed", "bad") and a.get("nice") is not None and a["nice"] != t["nice"]:
            steps.append(act("rnice", key, nice=t["nice"]))
        if ast == "done":
            phase, job = transfer(FETCH, key)
            if phase is Phase.START:
                steps.append(act(FETCH.op, key))
            elif phase is Phase.DONE:
                late(key, job)
        elif ast == "stopped":
            steps.append(act("rresume", key))
        elif ast == proto.S_INPUT and a.get("input_since") and transfer(RESTAGE, key, repair(a["added"], a["input_since"]))[0] in (Phase.START, Phase.DONE):
            users = ST.in_use_by(st, name, key)
            if not a.get("worker") and all(b in rt and rt[b]["state"] == proto.S_INPUT and not rt[b].get("worker")
                                           and not rt[b].get("control_error") for b in users):
                steps.append(act(RESTAGE.op, key, idle=(a["added"], a["input_since"])))
        elif ast == proto.S_BAD:
            steps.append(act("drop", key, release=f"the {L} queue cannot read its spec ({a.get('note')}); handed back to be sent again"))
        elif ast == "failed":
            if asked:
                steps.append(act("forget", key, failure=a["fail_tail"], why="taskq retry", asked=True))
            else:
                failed_remote(t, a, key, steps)
        return steps

    def failed_remote(t, a, key, steps):
        ft = a.get("fail_tail") or {}
        why, cls, done = taskq.tail_reason(ft), proto.fail_class(ft), retry[key]["done"]
        due = taskq.retry_due(ft, done, name)
        if due is not None and now >= due:
            steps.append(act("forget", key, failure=ft, why=f"failed on {L} ({cls}); retry {len(done) + 1} of {len(proto.RETRY_WAITS)}"))
        elif due is None:
            known = proto.failure_id(ft, name) is not None
            stuck[alert_id("site", name, "fail", key)] = alert(
                f"{key} ({a['key']}) failed on {L} ({cls})" + (f" after {len(done)} automatic retries" if done else "") + "; claim kept."
                + (f" {'Reason' if why == taskq.tail_reason(dict(why=ft.get('why'))) else 'Last log line'}: {why}." if why else "")
                + (f" taskq show {key} has the end of its log; once fixed: taskq retry {key}" if known else
                   f" Its failure record on {L} has no job or no exact time, so neither the hub nor taskq retry clears it; handle it on"
                   f" {L} by hand") + f"; to run it elsewhere: taskq move {key} --to <executor>",
                state="failed", progress=bool(refill.site_progress(view.get(key))), failures=a.get("failures"), why=why or None, cls=cls,
                retries=len(done))

    def orphan(a, key, k, m):
        steps = []
        ast = a["state"]
        if (winding and k is not None and ast in (proto.S_STOPPED, proto.S_FAILED) and m is not None and not m.get("assigned")
                and m["state"] != proto.S_DONE):
            return recover(a, key, k, m)
        if k is None:
            stuck[alert_id("site", name, "orphan", key)] = alert(f"cannot map {key} in the {L} queue to a task (no placement record on the hub)", unknown=True, state=ast)
        elif ast == "done" and (m or {}).get("claim_token") and m["state"] == "done":
            return steps  # the current assignment must finish publishing before this copy can be retired
        elif ast in ("claimed", "busy") and m is not None and k.get("claim_token"):
            steps.append(act("rstop", key))
        elif ast in ("claimed", "busy") or ast == "done" and (m or {}).get("claim_token"):
            stuck[alert_id("site", name, "orphan", key)] = alert(f"{L} has {key}, but the hub queue does not have it claimed there; compare the hub queue and the {L} queue",
                                                                 unknown=False, state=ast, assigned=(m or {}).get("assigned"))
        elif ast == "done":
            placement = ST.placement_id(name, key, k)
            if not placement:
                stuck[alert_id("site", name, "orphan", key)] = alert(f"{key} on {L} has no verifiable placement; retaining its results")
                return steps
            receipt = k.get("orphan_receipt") or {}
            confirmed = receipt.get("placement") == placement and bool(receipt.get("proof"))
            if (m is None or m["state"] == "done") and (confirmed or k.get("fetch_status") == "confirmed"):
                return [act("drop", key)]
            phase, job = history.status(FETCH, key, now, placement)
            if phase is Phase.WAIT:
                return steps
            if confirmed and job is not None and phase is Phase.DONE:
                late(key, job)
            elif not confirmed and phase in (Phase.START, Phase.DONE):
                steps.append(act(FETCH.op, key, placement_id=placement))
            elif phase is Phase.STUCK:
                complaint(FETCH, job, key, f"its results stay on {L}")
        elif m is None or m["state"] == "done" or m.get("assigned") and m["assigned"] != name:
            steps.append(act("drop", key))
        elif ast != "stopped":
            steps.append(act("rstop", key))
        elif m["state"] != proto.S_STOPPED and not m.get("assigned") and not refill.site_progress(view.get(key)):
            steps.append(act("drop", key))
        return steps

    def reconcile_alert(key, k):
        claim = "the hub queue keeps its claim" if proto.same_claim(k, (mt.get(key) or {}).get("claim_token")) else "no hub claim holds it"
        stuck[alert_id("site", name, "orphan", key)] = alert(
            f"{key} was accepted on {L}, but {L} no longer lists it and nothing records its removal; {claim}, and its placement and"
            f" any results on {L} are kept until it is checked there by hand", unknown=True, reconcile=True)

    def recover(a, key, k, m):
        """A stopped or failed copy whose Hub claim is gone, on a pausing executor: returns its progress as this placement's own
        recovery, then is removed; the Hub task keeps its state."""
        c_ = ST.record(key, k)
        if not ST.recoverable(m, c_):
            stuck[alert_id("site", name, "orphan", key)] = alert(
                f"{key} on {L} is {a['state']} and its hub task is not the submission placed there or is claimed again; keeping its"
                f" placement and results there until it is checked by hand", state=a["state"], reconcile=True)
            return []
        sync = progress_receipt(a)
        if not sync:
            stuck[alert_id("site", name, "orphan", key)] = alert(f"{key}: missing stop or failure identity on {L}", unknown=True)
            return []
        if k.get("synced_failure") == sync:
            return [act("drop", key, synced=sync, pause_request=winding["request"])]
        placement = ST.placement_id(name, key, k)
        phase, job = history.status(FETCH, key, now, recovery_job(placement, sync))
        if phase in (Phase.START, Phase.DONE):
            return [act(FETCH.op, key, placement_id=placement, partial=sync)]
        if phase is Phase.STUCK:
            complaint(FETCH, job, key, f"its results stay on {L}")
        return []

    def removing(t, key, k, a):
        """A recorded removal only goes on: retried under its original conditions (refused once the copy no longer meets
        them, then planned again from fresh evidence) or confirmed when the copy is gone. Never resumed, fetched or edited."""
        if running(history.last(STAGE, key)):
            return []
        return [act("drop", key, gone=a is None, retry_of=ST.record(key, k),
                    **(dict(release="confirming prior remote removal") if key in mine else {}))]

    # Plan each key once, including a remote copy with missing placement evidence.
    for key in mine | rt:
        t, a, k = mt.get(key), rt.get(key), keys.get(key)
        try:
            if (t or {}).get("control_error") or (a or {}).get("control_error"):
                continue
            if k is not None and ST.record(key, k) is None:
                stuck[alert_id("site", name, "invalid", key)] = alert(
                    f"{key} on {L} has a placement record not in the current format; nothing is done with it or its executor copy"
                    " until it is handled", state=(a or {}).get("state"))
                continue
            rel = ST.copy_of(key, k, a) if a and k is not None else ST.SAME
            if key in mine:
                deleting = k and unlisted(k, False) == REMOVED and proto.same_claim(k, t.get("claim_token"))
                if (deleting and proto.KEPT_FAILURE not in t or proto.KEPT_FAILURE in t and
                        (not k or not proto.same_claim(k, t.get("claim_token")))):
                    stuck[alert_id("site", name, "removal", key)] = alert(
                        f"{key} on {L}: incomplete removal evidence; reconcile the claim, placement and executor", reconcile=True)
                    continue
                if deleting and k.get("dropped") and a:
                    reconcile_alert(key, k)
                    continue
            if ((rel == ST.DROPPING or not a and k is not None and unlisted(k, False) == REMOVED)
                    and (key not in mine or proto.same_claim(k, t.get("claim_token")))):
                acts.extend(removing(t, key, k, a))
                continue
            if rel == ST.OTHER or rel == ST.UNCONFIRMED and key not in mine:
                stuck[alert_id("site", name, "orphan", key)] = alert(
                    f"{key} on {L} is a different submission; keeping both the placement and the executor copy" if rel == ST.OTHER else
                    f"{key} on {L} was never confirmed as the submission placed there and is no longer assigned to it;"
                    " keeping both the placement and the executor copy", state=a["state"])
                continue
            if a and a["state"] in proto.TERMINAL + (proto.S_FAILED,) and proto.worker_holds(a, now):
                continue  # terminal marker while the worker still owns the copy
            if key in mine and (not a or k is not None):
                steps = assigned(t, key, k, a)
            else:
                steps = orphan(a, key, k, t)
            acts.extend(steps)
        except Exception as e:  # noqa: BLE001
            error = f"{type(e).__name__}: {e}"[:300]
            msg = f"{key} on {L}: planning it failed ({error}"[:300]
            stuck[alert_id("site", name, "error", key)] = alert(msg + "); the other tasks go on", key=key, error=error)
    for real, k in keys.items():  # remote task dropped but paths left (drop_remote recorded dropped): remove them again
        if real in mine or real in rt or mt.get(real, {}).get("control_error"):
            continue
        if (c_ := ST.record(real, k)) is None:
            stuck[alert_id("site", name, "invalid", real)] = alert(
                f"{real} on {L} has a placement record not in the current format; nothing is done with it until it is handled")
            continue
        fate = unlisted(k, real in history.staging)
        if fate == REMOVED:
            acts.append(dict(op="drop", key=real, gone=True, retry_of=c_))
        elif fate == ABANDON:
            acts.append(dict(op="abandon", key=real, placement=c_.placement))
        elif fate == RECONCILE:
            reconcile_alert(real, k)
    if pause or controls.pause(M.store()):
        acts = [a for a in acts if not isinstance(a, Candidate)]
    drain = controls.get("drain", name)
    bad = auto_drain(name, now, {x["key"]: dict(cls=proto.fail_class(x["tail"]), group=x.get("group"),
                                               occurred=taskq.failure_epoch(x["tail"]))
                                 for x in acts if x["op"] == "failtail"}, drain)
    if bad:
        acts.append(dict(op="drain", key=name, why=f"{len(bad)} different tasks failed here within {proto.hours(proto.DRAIN_WINDOW)}: "
                                                   + ", ".join(bad[:5]) + (", ..." if len(bad) > 5 else "")))
        controls.drain(name, dict(value="soft", why=acts[-1]["why"], until=None, by=proto.DRAIN_BY))
    d = dict(why=acts[-1]["why"], by=proto.DRAIN_BY) if bad else drain or {}
    if d.get("by") == proto.DRAIN_BY:
        stuck[alert_id("site", name, "drained")] = alert(f"{L} was drained automatically ({d['why']}): running tasks finish, nothing new goes"
                                                         f" there, idle workers wait for it to clear up to their idle limit. Check the machine (disk, GPU, env); once fixed: taskq drain {name} --clear",
                                                         machine=name, why=d["why"])
    return acts, stuck


def ws_facts(s, blocking):
    """The pass's one ws.Facts, kept with its pass_blocking."""
    if "ws" not in blocking:
        tasks = ((s.get("taskq") or {}).get(taskq.queue_host()) or {}).get("tasks") or []
        blocking["ws"] = ws.Facts(tasks, blocking["keys"], blocking["failed"])
    return blocking["ws"]


def failed_keys(remotes):
    """{site: remote rows} -> keys failed or unreadable on an executor."""
    return {k for rt in remotes.values() for k, a in rt.items() if a["state"] in (proto.S_FAILED, proto.S_BAD)}


def pass_blocking(s, ctxs, now):
    """One judgment for every site's plan and for dispatch: the stored reports, overlaid by each report read now with its
    observation time. A failed read keeps the stored report and its time."""
    sites, _ = HS.site_views(*stored_sites(s))
    for name, c in ctxs.items():
        if c.get("rs") is not None:
            sites[name] = dict(time=c["observed"], tasks=c["view"], unmatched=frozenset(c["rt"].keys() - c["view"].keys()))
    tasks = (s["taskq"].get(taskq.queue_host()) or {}).get("tasks") or []
    jobs_ = (s.get("jobs") or {}).get(M.hub()) or ()
    return dict(keys=ws.blocking_keys(tasks, jobs_, s["st"], sites, now), failed=failed_keys({n: c["rt"] for n, c in ctxs.items()}))


def auto_drain(name, now, new=None, drain=None):
    """Tasks that failed on name within proto.DRAIN_WINDOW since its drain last changed, with new (failing this pass: {key: dict(cls,
    group)}), leaving out classes in proto.DRAIN_SKIP, one per group -> sorted keys once they reach proto.DRAIN_FAILS and name is not
    drained already (drain: its drain in force, from the pass's controls), else []."""
    if drain:
        return []
    groups = {}
    since = now - proto.DRAIN_WINDOW
    boundary = events.drain_reset(name, since) if new else since
    current = {k: d for k, d in (new or {}).items() if d.get("occurred") is not None
               and boundary <= d["occurred"] <= now + 60}
    for k, d in sorted({**events.failures(name, since), **current}.items()):
        if d.get("cls") not in proto.DRAIN_SKIP:
            groups.setdefault(d.get("group") or k, k)
    return sorted(groups.values()) if len(groups) >= proto.DRAIN_FAILS else []


def fail_group(t):
    """Count failed steps of one pipeline once for auto_drain. Other keys count individually."""
    w = ws.parse_key(t["key"])
    return w[0] if w else t["key"]


def ran_there(v, a):
    """A copy on a pausing executor that may hold progress, so it returns through a partial fetch before it is removed: only an
    idle copy (free or waiting for input) that reports neither progress nor a run is taken as never started."""
    v = v or {}
    return bool(a["state"] not in (proto.S_FREE, proto.S_INPUT) or refill.site_progress(v) or v.get("runs"))


def progress_receipt(a):
    """A partial publication must have a verifiable stop or failure, even for orphan recovery."""
    if a["state"] == proto.S_STOPPED and a.get("stopped"):
        return partial_return(None, a["stopped"])
    if a["state"] == proto.S_FAILED and (attempt := proto.attempt(a.get("fail_tail"))):
        return partial_return(proto.S_FAILED, proto.digest(attempt))
    return None


def recovery_job(placement, sync):
    """The job identity of a recovery's partial return: its placement and receipt."""
    return f"{placement}/{sync}"


REMOVED, ABANDON, WAIT, RECONCILE = "removed", "abandon", "wait", "reconcile"


def unlisted(rec, staging):
    """What a placement whose executor lists no row allows, one rule for scheduling, pause and recovery → REMOVED (a removal is
    recorded: confirm it), WAIT (never accepted, a send still runs), ABANDON (never accepted and no send runs: retired once the
    executor confirms the row absent) or RECONCILE (accepted there, no removal recorded: the placement and any claim are kept
    until checked by hand)."""
    if rec.get("drop_pending") or rec.get("dropped"):
        return REMOVED
    if rec.get("accepted") is not True:
        return WAIT if staging else ABANDON
    return RECONCILE


def retractable(t, c, name, now):
    """Confirmed, unclaimed copy with no other edit pending. Rechecked on the executor."""
    key = t["key"]
    a = c["rt"].get(key)
    rec = ST.keys_of(c["st"], name).get(key)
    return (a and rec is not None and ST.copy_of(key, rec, a) == ST.SAME
            and rec.get("claim_token") == t.get("claim_token") and not t.get("control_error")
            and not a.get("control_error") and a["state"] in proto.RESTING
            and not (a["state"] in (proto.S_FREE, proto.S_INPUT) and a.get("worker"))
            and not proto.ready_held(a.get("stopped"))
            and not proto.worker_holds(a, now) and key not in c["editing"])


def writer(key, rec, a, verdict, jobs_known, rows_read):
    """The evidence missing to rule out that an assignment's copy is being written on its executor, or None when nothing can
    write it: no executor row a worker could run (its rows all read), no running transfer, and the Hub's job list read."""
    if a is None:
        return "rows" if not rows_read else None if jobs_known else "hub_jobs"
    if rec is None:
        return "record"
    return {ST.UNCONFIRMED: "acceptance", ST.OTHER: "entry_time", ST.DROPPING: "removal"}.get(verdict, "record")


def disk_of(name, rs):
    """Executors sharing one filesystem share one free-space budget: the configured volume, else the same ssh name and device;
    an executor that reports no device shares with none."""
    conf = M.machine(name)
    if conf.get("volume"):
        return ("volume", conf["volume"])
    return (conf["ssh"], rs["dev"]) if rs.get("dev") is not None else ("site", name)


def site_for(name, c, s, now, entered=()):
    """This pass's Ready occupancy and disk reservations for one executor. entered: keys of its copies competing as
    candidates this pass, which hold no slot until chosen."""
    conf, keys, rt = M.machine(name), ST.keys_of(c["st"], name), c["rt"]
    rs = c["rs"]
    used = rs.get("out_by_task") or {}

    def remaining(key):
        initial = keys.get(key, {}).get("private_bytes")
        growth = max(0, used.get(key, 0) - initial) if initial is not None else 0
        row = s["by_key"].get(key) or rt[key]
        return max(0, refill.out_gb(row.get("spec") or {}) - growth / 1e9)

    reserved = {k: remaining(k) for k in rt}
    classes = {kind: dict(waiting=[], inbound=[], protected=[], retractable=[]) for kind in M.kinds(name)}
    writers = []
    for key, job in s["moving"].items():
        if job.get("to") == name and job.get("prepare_from"):
            writers.append(dict(code="staging", key=key, site=name))
            kind = refill.kind_of((s["by_key"].get(key) or {}).get("spec") or {})
            if kind in classes:
                classes[kind]["protected"].append(key)
    for key, t in s["assigned"].get(name, {}).items():
        if t["state"] != proto.S_CLAIMED:
            continue
        rec, a = keys.get(key), rt.get(key)
        job = s["moving"].get(key)
        inbound = job is not None and job.get("to") == name and job.get("step") == STAGE.step
        verdict = ST.copy_of(key, rec, a) if rec is not None and a is not None else None
        confirmed = verdict == ST.SAME
        if inbound:
            writers.append(dict(code="staging", key=key, site=name))
        elif not confirmed and (evidence := writer(key, rec, a, verdict, s["jobs_known"], (refill.claim_refusal(rs) or {}).get("code") != "unreadable_rows")):
            writers.append(dict(code="unconfirmed", key=key, site=name, evidence=evidence))
        if not confirmed:
            reserved[key] = remaining(key)
        kind = refill.kind_of(t.get("spec") or {})
        if kind not in classes or key in entered:
            continue
        cl = classes[kind]
        if inbound:
            cl["inbound"].append(key)
        elif not confirmed:
            cl["protected"].append(key)
        elif a["state"] in proto.UNCLAIMED:
            cl["waiting"].append(key)
            if retractable(t, c, name, now):
                # Excess copies with progress need a fenced partial return before removal.
                hold = bool(a["state"] != proto.S_FREE or a.get("unstarted") is False
                            or refill.site_progress(c["view"].get(key)) or refill.store_progress(s, key) is not False)
                cl["retractable"].append(dict(key=key, nice=t["nice"], order=t["order"], hold=hold,
                                              inherited=bool(hold and a.get("unstarted"))))
    slots = {kind: refill.Ready(kind, conf["ready"], **cl) for kind, cl in classes.items()}
    refused = {key: dict(code="refused", bundle=r["bundle"], detail=r.get("err"))
               for key, r in RT.refused(c["st"], name, tasks=s["by_key"], bundle=rs.get("bundle")).items()}
    drained = refill.worker_drains(name, pass_controls(s).drains())
    envs = M.ready_envs(name, c["envs"]) | {k for k, d in c["ws"].items() if d == proto.ENV_STATE["ok"]}
    cached, missing = set(), set()
    for key, rec in keys.items():
        if (c_ := ST.record(key, rec)) is not None and c_.accepted:
            (missing if rt.get(key, {}).get("state") == proto.S_INPUT else cached).update(ST.inputs_of(rec))
    cached -= missing
    prepared = {}
    for k, receipt in (rs.get("prepared") or {}).items():
        token = (s["by_key"].get(k) or {}).get("claim_token")
        expected = proto.preparation(k, token) if token else s.get("moves", {}).get(k, {}).get("prepared")
        if expected and receipt.get("id") == expected and not receipt.get("expired"):
            prepared[k] = receipt
    return refill.Site(name, slots, cached, envs, (disk_of(name, rs), rs.get("free", 0) / 1e9), conf["budget"][1],
                       busy=bool(reserved), reserved=sum(reserved.values()), refused=refused, drained=drained, ws=c["ws"],
                       writers=writers, refusing=refill.claim_refusal(rs), accepts=rs.get("accepts") or (),
                       capacity=pass_capacity(s, {name: c})[name],
                       prepared=prepared)


def held_all(s, ctxs):
    return refill.holders({n: c["view"] for n, c in ctxs.items() if c.get("rs") is not None}, stored_sites(s))


def pass_routes(s):
    """The pass's one eligibility answer: refill.static_options' memo and the env base lookup it was computed with."""
    return s.setdefault("routes", {}), s.setdefault("base_of", cache(EV.base_of))


def pass_capacity(s, ctxs):
    """{executor: proven worker hardware} from this pass's reports, part of the pass's one eligibility answer."""
    memo = s.setdefault("capacity", {})
    for n, c in ctxs.items():
        if n not in memo and c.get("rs") is not None:
            memo[n] = refill.capacity(n, c["rs"])
    return {n: memo[n] if n in memo else refill.capacity(n, None) for n in set(memo) | set(ctxs)}


def arrivals(s):
    """Keys whose current claim came by a directed move (intents.arrivals), read once per pass."""
    if "arrived" not in s:
        import intents
        s["arrived"] = intents.arrivals(s["by_key"], bad=s.setdefault("intent_bad", []))
    return s["arrived"]


def local_rank(c, key):
    row = c["rt"][key]
    return proto.rank(row["nice"], row.get("progress", refill.site_progress(c["view"].get(key))), row["order"]) + (key,)


def opportunities(s, sites, ctxs, stuck):
    """One pass's physically free slots, admitted secondary slots and replaceable runs.
    Pending transfers consume planning capacity but never trigger an interruption."""
    live, refused = {}, set()
    for n, site in sites.items():
        c = ctxs[n]
        rs, rt = c["rs"], c["rt"]
        if site.refusing:
            continue
        try:
            jobs = EX.of(n).worker_jobs(n, rs)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", "idle", n)] = f"{M.label(n)}: free workers unreadable: {type(e).__name__}: {e}"[:300]
            continue
        if jobs is None:
            continue
        reports = {str(r.get("worker")): r for r in rs.get("worker_usage") or () if isinstance(r, dict)
                   and type(r.get("sampled")) in (int, float) and 0 <= (rs.get("now") or 0) - r["sampled"] <= proto.WORKER_USAGE_FRESH}
        held = refill.held_slots(rt.values())
        for w in M.workers(n):
            kind = w["kind"]
            if w["name"] in site.drained:
                continue
            slots = live.setdefault((n, kind), [])
            for job, end in jobs.get(w["name"], ()):
                if not taskq.allocation_fits(end, proto.MIN_LEFT):
                    continue
                job = str(job)
                report = reports.get(job, {})
                used = held[job]
                if report.get("replacing"):
                    site.replacing = site.switching = True
                    continue
                if not report.get("stopping_since") and report.get("claiming") is not False:
                    free = max(0, w["slots"] - used)
                    if kind == "gpu":
                        # A second training needs the worker's live memory/utilization admission.
                        free = int(not used or free and report.get("claiming") is True and not report.get("gate"))
                    slots.extend((int(bool(used)), w, None) for _ in range(free))
                if (kind != "gpu" or not report.get("can_replace") or report.get("stopping_since")
                        or report.get("cleaning") or used > w["slots"]):
                    continue
                for key in report.get("tasks") or ():
                    a, t = rt.get(key) or {}, s["assigned"].get(n, {}).get(key) or {}
                    rec = ST.keys_of(c["st"], n).get(key)
                    if (a.get("state") == t.get("state") == proto.S_CLAIMED and a.get("run_id")
                            and a.get("worker") == job and a.get("nice") == t["nice"]
                            and not (t.get("control_error") or a.get("control_error") or key in c["editing"])
                            and ST.copy_of(key, rec, a) == ST.SAME and proto.same_claim(rec, t.get("claim_token"))):
                        if report.get("replace_refused") == a["run_id"]:
                            refused.add(key)
                        slots.append((2, w, key))

    def match(n, task, *, ready=False):
        key, kind = task["key"], refill.kind_of(task["spec"])
        r = sites[n].slots.get(kind)
        left = list(live.get((n, kind), ()))
        if not left or not r:
            return 3, None
        def rank(k):
            row = s["by_key"][k]
            if ready:
                return local_rank(ctxs[n], k)
            return proto.rank(row["nice"], refill.site_progress(ctxs[n]["view"].get(k)), row["order"]) + (k,)
        def fits(slot, t):
            _, w, old = slot
            return ((not old or s["by_key"][old]["nice"] > t["nice"])
                    and refill.worker_fit(w, t["spec"], sites[n].capacity.get(w["name"]))[0])
        before = {k for k in r.waiting if k != key and rank(k) < rank(key)}
        if not ready:
            before.update(k for k in r.inbound + r.protected if k in s["by_key"] and k != key and rank(k) < rank(key))
            before.update(k for k in [*r.chosen, *(p["by"] for p in r.promised), *r.reserved] if k != key)
        for k in [*sorted(before, key=rank), key]:
            t = s["by_key"][k]
            best = min((slot for slot in left if fits(slot, t)),
                       key=lambda slot: (slot[0], fits(slot, task), slot[2] in refused, -s["by_key"][slot[2]]["nice"] if slot[2] else 0),
                       default=None)
            if k == key:
                return (best[0], best[2]) if best else (3, None)
            if best:
                left.remove(best)
        return 3, None
    return match, live


def replacements(s, sites, ctxs, match):
    """Choose at most one confirmed pair per executor. Recount excess after the worker claims and releases."""
    out = {}
    for n, site in sites.items():
        r, c = site.slots.get("gpu"), ctxs[n]
        if site.switching and r:
            r.excess.clear()
        if site.switching or not r or not r.waiting:
            continue
        rows = c["rt"]
        demand = refill.demand(n, c["rs"], drains=pass_controls(s).drains(), capacity=site.capacity, base_of=pass_routes(s)[1])
        for k in sorted(r.waiting, key=lambda k: local_rank(c, k)):
            t, a = s["by_key"][k], rows[k]
            if (a["state"] != proto.S_FREE or a.get("nice") != t["nice"] or k in c["editing"]
                    or k in s["moving"] or not retractable(t, c, n, time.time())):
                continue
            _, old = match(n, t, ready=True)
            if not old:
                continue
            if not any(k in keys and old in demand.active.get(worker, ()) for worker, keys in demand.waiting.items()):
                continue
            def identity(key):
                return {field: rows[key][field] for field in ("key", "added", "nice")}
            pair = dict(old=identity(old), new=identity(k), worker=rows[old]["worker"], run=rows[old]["run_id"])
            out[n] = dict(op="replace", key=old, plan=pair)
            c["editing"].update((old, k))
            site.replacing = True
            r.excess.clear()
            break
    return out


def movers(s, ctxs, sites, entering, moves, live, match):
    """Move only toward a real opening. Never redirect a transfer or a task that can already run here."""
    arrived = arrivals(s)
    out = {}
    for n, site in sites.items():
        c = ctxs[n]
        for kind, r in site.slots.items():
            if (n, kind) not in live:
                continue
            for entry in r.pool:
                key = entry["key"]
                t = s["by_key"].get(key)
                if not t or not t.get("spec") or key in moves or key in s["moving"] or key in c["editing"]:
                    continue
                # A GPU opening can disappear during delivery. Reconsider confirmed copies even
                # before their first run. Both sites are checked again before withdrawal.
                if kind != "gpu" and key in arrived and not refill.site_progress(c["view"].get(key)):
                    continue
                if match(n, t)[0] == 3:
                    out[key] = dict(frm=n, entry=entry)
    for key, a in entering.items():
        n, t = a.site, s["by_key"][key]
        c = ctxs[n]
        if ((n, refill.kind_of(t.get("spec") or {})) not in live or a["op"] != STAGE.op or a.inputs != "all"
                or key in moves or key in arrived or key in ST.keys_of(c["st"], n) or key in c["rt"]
                or not t.get("claim_token") or t.get("control_error") or not t.get("spec")):
            continue
        if match(n, t)[0] == 3:
            out[key] = dict(frm=n, entry=None)
    return out


def candidates(s, ctxs, held, now, decisions, entering, moving=()):
    """New tasks, competing copies and copies that may move (moving) in one priority order, without the workspace steps that
    cannot go this pass whatever capacity there is (ws.Facts.waits); exclusive use is granted in that order by refill.choose."""
    st = s["st"]
    waiting = {k for n, recs in (st.get("keys") or {}).items() for k, rec in recs.items()
               if rec.get("dropped") or rec.get("drop_pending") or n in s.get("unread", ())}
    for name, c in ctxs.items():
        keys = ST.keys_of(st, name)
        waiting.update(a["key"] for a in c.get("acts", ()) if relay_op(a).clears)
        for a in c.get("rt", {}).values():
            if (a.get("control_error") or a["key"] in keys and ST.copy_of(a["key"], keys[a["key"]], a) != ST.SAME
                    or a["state"] == proto.S_DONE and a["key"] in keys
                    or a["state"] in (*proto.UNCLAIMED, proto.S_CLAIMED, proto.S_BUSY) or proto.worker_holds(a, now)):
                waiting.add(a["key"])
    waiting.update(j["key"] for j in s["moving"].values() if j.get("step") == FETCH.step)
    tasks, stored = [], set()
    for key, t in s["by_key"].items():
        if t["state"] != proto.S_FREE or t.get("bad") or not t.get("spec"):
            continue
        try:
            if key in waiting:
                decisions[key] = dict(op="wait", kind="copy", why=dict(code="copy"))
            elif reason := refill.progress(s, key):
                decisions[key] = dict(op="wait", kind="store", why=reason)
            else:
                tasks.append(t)
                if refill.store_progress(s, key):
                    stored.add(key)
        except Exception as e:  # noqa: BLE001  isolate a bad task
            decisions[key] = dict(op="error", why=dict(code="error", detail=f"{type(e).__name__}: {e}"[:300]))
    tasks.extend(s["by_key"][key] for key in entering.keys() | set(moving))
    tasks.sort(key=lambda t: (t["nice"], t["key"] in moving, refill.priority(t, held.keys() | stored)))
    out = []
    for t in tasks:
        if (t.get("recipe") == proto.WS_RECIPE and t["key"] not in entering and t["key"] not in moving
                and (why := ws_facts(s, s["blocking"]).waits(t["key"]))):
            decisions[t["key"]] = dict(op="wait", kind="workspace", why=why)
        else:
            out.append(t)
    return out


def route(s, ctxs, t, held, only, routes, base_of):
    """The executors a free task may go to this pass (refill.targets on the pass's eligibility answer), [] when none."""
    workers, rejected = refill.static_options(t["spec"], routes, base_of=base_of, capacity=pass_capacity(s, ctxs))
    return refill.targets(t, workers, rejected, move=only.get(t["key"]), held=held.get(t["key"], ()))[0]


def assign(s, ctxs, stuck=None, placed=None, *, dry=False):
    """One decision per participant (a new task, or a copy competing to run again), then group executable actions by site."""
    import budget
    import mounted
    stuck = {} if stuck is None else stuck
    s = index_queue(s)
    controls = pass_controls(s)
    mtq = s.get("taskq", {}).get(taskq.queue_host())
    if not mtq or not mtq.get("enabled") or mtq.get("paused"):
        try:
            off = controls.get("queue")
        except OSError:
            off = None
        return {}, {n: f"hub queue is off ({switches.why(off)})" if off else "hub queue is off or refusing claims (on-disk format)" for n in ctxs}
    now = time.time()
    moves = s["moves"] = s["moves"] if "moves" in s else taskq.qstore.moves(taskq.ST(), s["by_key"], bad=s.setdefault("intent_bad", []))
    held = {k: v for k, v in held_all(s, ctxs).items() if not moves.get(k, {}).get("restart")}
    routes, base_of = pass_routes(s)
    decisions, sites, why, competing = {}, {}, {}, {}
    for n, c in sorted(ctxs.items()):
        c["editing"] = {a["key"] for a in c.get("acts", ()) if a["op"] != "rnice"}
        for a in c.get("acts", ()):
            if isinstance(a, Candidate) and a["key"] not in s["moving"]:
                competing[a["key"]] = a
    for n, c in sorted(ctxs.items()):
        if c.get("rs") is None:
            why[n] = s.get("status_errors", {}).get(n, "status unavailable")
            continue
        sites[n] = site_for(n, c, s, now, {k for k, a in competing.items() if a.site == n})
    entering = {k: a for k, a in competing.items() if a.site in sites and k in s["by_key"]}
    match, live = opportunities(s, sites, ctxs, stuck)
    swaps = replacements(s, sites, ctxs, match)
    mobile = movers(s, ctxs, sites, entering, moves, live, match)
    tasks = candidates(s, ctxs, held, now, decisions, entering, mobile)
    disks, inputs = budget.disks(sites.values()), lru_cache(maxsize=32)(mounted.readonly)
    reserve_pinned(s, ctxs, sites, moves, tasks, dry, disks, inputs)
    decisions.update(refill.choose(tasks, sites, held, only=moves, candidates=entering, routes=routes, base_of=base_of,
                                   movers=mobile, opportunity=lambda n, task: match(n, task)[0], disks=disks, inputs=inputs,
                                   exclusive=ws_facts(s, s["blocking"]).exclusive() if any(t.get("recipe") == proto.WS_RECIPE for t in tasks) else None))
    if placed is not None:
        placed["tasks"] = decisions
    out, builds, reasons = {n: [] for n in sites}, {}, {}
    for n, swap in swaps.items():
        out[n].append(swap)
    for k, d in decisions.items():
        t = s["by_key"][k]
        d["added"] = t.get("added")
        if "targets" not in d:
            try:
                d["targets"] = route(s, ctxs, t, held, moves, routes, base_of) if t.get("spec") else []
            except Exception:  # noqa: BLE001  a bad spec has no targets
                d["targets"] = []
        if k in entering:
            d["claim"] = dict(site=entering[k].site, since=t.get("since"))
        kind = d.setdefault("kind", d["op"])
        if dry:
            for n, reason in d.get("by_site", ()):
                reasons.setdefault(n, set()).add(reason_text(reason))
        pin = moves.get(k) or {}
        if d["op"] in ("take", "admit"):
            n = d["site"]
            d["why"] = dict(code="planned", site=n)
            if d["op"] == "take":
                out[n].append(dict(op="take", key=k, nice=t["nice"], expected=taskq.take_plan(t, moves.get(k)),
                                   **({"first": True} if pin.get("direct") else {})))
            else:
                out[n].append(d.pop("action"))
        elif d["op"] == "direct":
            frm, entry = d["frm"], mobile[k]["entry"]
            ctxs[frm]["editing"].add(k)
            # A never-sent claim has no runnable source to protect.
            if entry is not None:
                target = d["site"]
                phase, _ = History(s["jobs_by_site"].get(target, ()), s["by_key"], target).status(
                    STAGE, k, now, "prepare-" + frm)
                if k not in sites[target].prepared:
                    if phase in (Phase.START, Phase.DONE):
                        out[target].append(dict(op="stage", key=k, nice=t["nice"], prepare_from=frm))
                    elif phase == Phase.STUCK:
                        stuck[alert_id("relaystage", target, k)] = alert(f"{k}: could not prepare inputs on {M.label(target)}")
                    continue
            why_ = f"{k} {reason_text(d['why'])}"
            if entry is None:
                act = dict(op="withdraw", key=k, why=why_, unstaged=True)
            else:
                act = dict(op="rhold" if entry["hold"] else "withdraw", key=k, why=why_)
            promised = d.get("victim") and dict(key=d["victim"], token=s["by_key"][d["victim"]].get("claim_token"))
            out[frm].append(dict(act, direct=d["site"], token=t.get("claim_token"), **({"victim": promised} if promised else {})))
        elif d["op"] == "envbuild" and d["envs"]:
            builds.setdefault(d["site"], set()).update(d["envs"])
        elif d["op"] == "error":
            error = reason_text(d["why"])
            stuck[alert_id("relaytask", k)] = alert(f"{k} cannot be sent to an executor ({error}); the other tasks are assigned as usual", key=k, error=error)
        elif kind in ("skipped", "noroom"):
            places = [n for n, _ in d["by_site"]]
            if kind == "skipped":
                stuck[alert_id("tqblocked", k)] = alert(f"{k}: {placement_summary(d)}; check taskq show {k}, then taskq retry {k}", key=k, places=places)
            else:
                stuck[alert_id("tqroom", k)] = alert(f"{k}: no executor it can go to has room ({placement_summary(d)}); free space", after=60, key=k, places=places)
    for n, site in sites.items():
        c = ctxs[n]
        for kind, slots in site.slots.items():
            removed = {old["key"] for old in slots.excess}
            keep = [[k, c["rt"][k]["added"]] for k in slots.waiting if k not in removed][:slots.limit]
            if keep and "prepare" not in site.accepts:
                continue  # previous bundles cannot recheck the retained copies under the queue lock
            for old in slots.excess:
                c["editing"].add(old["key"])
                out[n].append(dict(op="rhold" if old["hold"] else "withdraw", key=old["key"],
                                   keep=keep, why=f"{kind} ready limit on {M.label(n)}", token=s["by_key"][old["key"]].get("claim_token")))
    back, problems = stranded(s, ctxs, now)
    stuck.update(problems)
    for n, site in sites.items():
        out[n].extend(back.get(n, ()))
        if n in builds:
            envs = sorted(builds[n])
            out[n].append(dict(op="envbuild", key=" ".join(envs), envs=envs))
        if dry and not out[n]:
            why[n] = (", ".join(sorted(reasons.get(n, ()))[:3]) or ", ".join(f"{w} drained ({msg})" for w, msg in site.drained.items())
                      or "no task in the queue can go to it")
    return out, why


def reserve_pinned(s, ctxs, sites, moves, tasks, dry, disks, inputs):
    """Each automatic directed move keeps its place on its target, most urgent first, until it is taken there (Site.hold): a task
    back at the Hub keeps a free ready slot; one still on its way back keeps a free slot, or else the less urgent copy it was
    promised (Ready.promise) when its trial there passes, so no other source or candidate gets it; either keeps its disk quote on the target (disks, inputs:
    this pass's budget.disks and input cache, shared with refill.choose), charged once a pass. tasks: this pass's candidates in
    priority order, so a task back at the Hub that cannot go now reserves nothing. A directed move whose target can no longer take it (paused or pausing,
    drained for it, not eligible, no longer taking first) is dropped and the task competes for every executor again; a user's
    move keeps its target."""
    import intents
    controls, (routes, base_of) = pass_controls(s), pass_routes(s)
    free = {t["key"] for t in tasks if t["state"] == proto.S_FREE}
    pinned = [t for k, p in moves.items() if p.get("direct") and (t := s["by_key"].get(k)) and t.get("spec")
              and (k in free or t["state"] == proto.S_CLAIMED and t.get("assigned") not in (None, p["to"]))]
    capacity = pass_capacity(s, ctxs) if pinned else {}
    for t in sorted(pinned, key=lambda t: (t["nice"], t.get("order", 0), t["key"])):
        to = moves[t["key"]]["to"]
        workers, rejected = refill.static_options(t["spec"], routes, base_of=base_of, capacity=capacity)
        if (pause := controls.pause(to)) and pause["state"] != proto.PAUSE_UNKNOWN:
            why = f"{M.label(to)} is {pause['state']}"
        elif to not in workers:
            why = f"{M.label(to)} cannot run it ({reason_text(rejected[to].reason) if to in rejected else 'not an executor'})"
        elif refill.blocked(to, workers[to], controls.drains()):
            why = f"{M.label(to)} is drained for it"
        elif to in sites and "first" not in sites[to].accepts:
            why = f"{M.label(to)} no longer takes a task first"
        else:
            if to in sites and (site := sites[to]).slots.get(refill.kind_of(t["spec"])) is not None:
                back, disk = t["key"] in free, disks[site.root[0]]
                offer = site.trial(t, workers[to], set(), disk, refill.inventory(t["spec"], inputs), base_of, displace=not back)
                if isinstance(offer, refill.Why):
                    offer = None, None, None
                site.hold(t, offer, disk)
            continue
        del moves[t["key"]]
        if not dry:
            intents.revoke(t["key"], f"directed move dropped: {why}")


def stranded(s, ctxs, now=None):
    """Hand back assignments that cannot go on where they are, each as soon as nothing can write it, by the one return path
    (withdraw; or hold, partial fetch, drop, release): on a pausing executor every one, a copy with progress held for its
    return, an input transfer stopped, a placement its executor lists no row for retired once a fresh read confirms the row absent; elsewhere only idle, unstarted ones with a lasting eligibility problem. Only executors read
    this pass."""
    now = now or time.time()
    s = index_queue(s)
    back, stuck, (routes, base_of) = {}, {}, pass_routes(s)
    capacity = pass_capacity(s, ctxs)
    controls = pass_controls(s)
    drains = controls.drains()
    for n in M.executors():
        mine = [t for t in s["assigned"].get(n, {}).values() if t["state"] == proto.S_CLAIMED and t.get("spec")]
        if not mine:
            continue
        c = ctxs.get(n) or {}
        if c.get("rs") is None:
            continue
        L = M.label(n)
        keys, view = ST.keys_of(c["st"], n), c["view"]
        pause = controls.pausing(n)
        for t in mine:
            key = t["key"]
            if key in c["editing"] or t.get("control_error") or ST.removal_guard(key, keys.get(key), t, t.get("claim_token")):
                continue
            if key in s["moving"]:
                job = s["moving"][key]
                if (pause and job.get("to") == n and job.get("step") == STAGE.step and job.get("id") is not None
                        and t.get("claim_token")):
                    back.setdefault(n, []).append(dict(op="withdraw", key=key, pause_request=pause["request"], transfer=(job["id"], job.get("ref")), unstaged=True, token=t["claim_token"],
                                                       why=f"{L} is pausing ({pause['why']}); handed back to the hub queue"))
                continue
            unstaged = key not in keys and key not in c["rt"]
            if unstaged:
                if not t.get("claim_token") or c["rs"]["taskq"].get("unreadable_rows"):
                    continue
            elif pause and key not in c["rt"]:
                rec = keys[key]
                if (t.get("claim_token") and not c["rs"]["taskq"].get("unreadable_rows") and ST.record(key, rec) is not None
                        and rec.get("claim_token") == t["claim_token"] and unlisted(rec, key in s["moving"]) == ABANDON):
                    back.setdefault(n, []).append(dict(op="abandon", key=key, placement=Placement.of(rec), token=t["claim_token"], pause_request=pause["request"],
                                                       release=f"{L} is pausing ({pause['why']}); never queued there, handed back to the hub queue"))
                continue
            elif not retractable(t, c, n, now):
                continue
            if pause:
                half = not unstaged and ran_there(view.get(key), c["rt"][key])
                back.setdefault(n, []).append(dict(op="rhold" if half else "withdraw", key=key, pause_request=pause["request"], unstaged=unstaged, token=t.get("claim_token"),
                                                   why=f"{L} is pausing ({pause['why']}); {'being handed' if half else 'handed'} back to the hub queue"))
                continue
            k = refill.kind_of(t["spec"])
            workers, rejected = refill.static_options(t["spec"], routes, base_of=base_of, capacity=capacity)
            rows = refill.blocked(n, workers[n], drains) if n in workers else []
            opens = refill.openings(n, drains, now)
            if n in workers and (not rows or any(opens[w] is not None for w in workers[n])):
                continue
            h = (now - max([t.get("since") or 0] + [r.get("t") or 0 for r in rows])) / 3600
            if h * 3600 < proto.STRANDED_WAIT:
                continue
            why = f"{L}: {rejected[n]}" if n in rejected else ""
            if rows:
                why = f"every {k} worker on {L} drained for {h:.0f} h ({switches.why(rows[0])})"
            try:
                half = refill.site_progress(view.get(key)) or refill.store_progress(s, key) is not False
            except Exception:  # noqa: BLE001
                half = True
            if not half:
                back.setdefault(n, []).append(dict(op="withdraw", key=key, unstaged=unstaged, token=t.get("claim_token"),
                                                   why=f"{why}; handed back to the hub queue"))
                continue
            to, _ = refill.targets(t, {x: w for x, w in workers.items() if x != n}, {})
            stuck[alert_id("site", n, "stranded", key)] = alert(
                f"{key} is half-done on {L} and cannot go on there: {why}. " + (f"Clear the drain (taskq drain {rows[0].get('target', n)} --clear) or start" if rows else "Start")
                + f" it over elsewhere (taskq move {key} --to {to[0] if to else '<executor>'} --restart"
                + (f"; it can also go to {', '.join(to[1:])})" if to[1:] else ")"), machine=n, key=key, kind=k,
                hours=round(h, 1), drained=[r.get("target", n) for r in rows], to=to)
    return back, stuck


def topup(name, rs, run=None, *, drains):
    """Ask this executor's adapter which workers to start, for the one match of its queue against its worker templates."""
    def probe(cmd):
        rc, out, err = run(name, cmd) if run else C.run_on(name, cmd, timeout=300)
        return rc, out + err
    demand = refill.demand(name, rs, drains=drains, capacity=refill.capacity(name, rs))
    return EX.of(name).plan(name, rs, probe, demand=demand)


def newer_tail(name, remote, hub):
    """Copy each failed attempt once, and only one with its full identity. A stale observation must not replace a newer failure."""
    if not isinstance(remote, dict) or not isinstance(remote.get("lines"), list) or (rid := proto.failure_id(remote, name)) is None:
        return False
    hid = proto.failure_id(hub) if isinstance(hub, dict) and hub.get("machine") == name else None
    return hid is None or rid != hid and rid[2] >= hid[2]


def remote_edit_current(name, action, planned):
    """Check the assignment and desired edit inside the caller's Hub transaction. A resume, priority edit or retry needs the
    copy's placement current and not being removed."""
    if not planned:
        return False
    key, op = action["key"], action["op"]
    task = taskq.find_task(key)
    if not proto.same_submission(task, planned.get("added")):
        return False
    stopped = taskq.stopped_info(key, strict=True) is not None
    if not planned.get("assigned"):
        # A spare executor copy must not start while the Hub has no assignment for it.
        return op == "rstop" and taskq.ST().no_claim(key)
    if planned["assigned"] != name:
        # A copy left from an earlier assignment here stops while the Hub claim stays where it moved.
        return op == "rstop" and (taskq.claim_info(key) or {}).get("assigned") == planned["assigned"]
    if not proto.owns_assignment(taskq.claim_info(key), name, planned.get("claim_token")):
        return False
    if relay_op(op).copy:
        rec = ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)
        if (not proto.same_claim(rec, planned.get("claim_token")) or ST.copy_of(key, rec, action) != ST.SAME
                or "copy_id" in action and ST.placement_id(name, key, rec) != action["copy_id"]):
            return False
    if op == "rnice":
        return task["nice"] == action["nice"]
    if op == "failtail":
        return taskq.fail_tail(key, strict=True) == planned.get("fail_tail")
    if op == "forget" and (tail := taskq.fail_tail(key, strict=True)) is not None:
        # The current pass may have just copied the observed failure. Reject any other change.
        if not taskq.same_failure(name, action["failure"], tail):
            return False
        expected = dict(action["failure"], machine=name)
        if tail != planned.get("fail_tail") and tail != {f: expected.get(f) for f in proto.FAIL_TAIL_FIELDS}:
            return False
    return stopped == (op == "rstop")


def execute(name, acts, s, run_add=None, stuck=None, unavailable=None):
    """Run actions → [messages]. A failing step is reported in the messages and later ones still run. Failing to start a hub job
    (stage, fetch) goes to stuck; the next pass retries and the alert disappears once it succeeds."""
    L, msgs = M.label(name), []
    stuck = {} if stuck is None else stuck
    raw_add = run_add or jobs.add

    s = index_queue(s)
    rows = s["by_key"]
    tokens = {k: t["claim_token"] for k, t in s["assigned"].get(name, {}).items() if t.get("claim_token")}

    def add(op, k, action, lab):
        args = op.command(name, k, action)
        placement, partial = action.get("placement_id"), action.get("partial")
        step = op.step
        meta = {}
        if action.get("prepare_from"):
            meta.update(prepare_from=action["prepare_from"], placement="prepare-" + action["prepare_from"],
                        claim_token=rows[k]["claim_token"], added=rows[k].get("added"))
        elif token := tokens.get(k):
            meta.update(claim_token=token, added=rows[k].get("added"))
        if partial:
            args += " --partial " + shlex.quote(partial)
        if placement:
            args += " --placement " + shlex.quote(placement)
        if op is RESTAGE:
            meta["placement"] = repair(*action["idle"])
        elif partial or placement:
            meta["placement"] = recovery_job(placement, partial) if partial and placement else partial or placement
        cmd = transfer_command(shlex.split(args))
        try:
            return f"{M.hub()} job {raw_add(step, k, cmd, name, lab, **meta)}"
        except jobs.Busy:
            return "it was running already"
        except Exception as e:  # noqa: BLE001
            doing = "staging" if op.verb == "stage" else op.verb
            stuck[alert_id("relayadd", name, step, k)] = alert(f"{k} for {L}: could not start the {doing} job on {M.hub()} ({RM.err_tail(str(e), 200)}); will retry next pass",
                                                                machine=name, step=step, key=k)
            raise

    def remote_edit(action):
        key, op = action["key"], action["op"]
        store, planned = taskq.ST(), rows.get(key)
        with store.read_snapshot() if store.db else taskq.Lock():
            if not remote_edit_current(name, action, planned):
                return f"{L}: skipped outdated {op} for {key}"
            if relay_op(op).competes and (why := taskq.assignment_block(name, (planned or {}).get("spec"))):
                return f"{L}: did not {'resume' if op == 'rresume' else 'retry'} {key}: {why}"
            if op == "replace":
                plan = action["plan"]
                for target in (plan["old"], plan["new"]):
                    k = target["key"]
                    if (not remote_edit_current(name, dict(target, op=op), rows.get(k))
                            or taskq.find_task(k)["nice"] != target["nice"] or taskq.assignment_block(name, rows[k]["spec"])):
                        return f"{L}: skipped outdated replacement of {key}"
        cmd = relay_op(op).edit
        if op == "replace":
            args, done = dict(plan=plan), f"{L}: requested replacement of {key} by {plan['new']['key']}"
        elif op == "forget":
            args = dict(failure=action["failure"])
            done = f"cleared the failure record of {key} on {L} so it runs again there ({action['why']})"
        elif op == "rnice":
            args, done = dict(nice=action["nice"]), f"{key} on {L} set to nice {action['nice']}"
        elif op == "rresume":
            args, done = dict(stopped=action["stopped"]), f"resumed {key} on {L}"
        else:
            args, done = {}, f"stopped {key} on {L}"
        reply = RM.edit(name, cmd, key, added=action["added"], **args)
        if reply.status == "unknown":
            raise RT.Unconfirmed(f"executor did not confirm {cmd} for {key}")
        if reply.status != "ok":
            return f"failed to {cmd} {key} on {L}: {reply.message or reply.status}"
        if op == "forget":
            with taskq.Lock():
                if not remote_edit_current(name, action, planned):
                    return f"{L}: ignored outdated retry confirmation for {key}"
                taskq.clear_mark("failtail", key)
                events.add("relay", f"{key} retried on {L}: {action['why']}", db=store.conn() if store.db else None,
                           kind=None if action.get("asked") else proto.EV_RETRY, key=key, site=name, data=dict(added=planned["added"]))
        return done

    def recheck(a):
        key = a["key"]
        planned = rows.get(key)
        if planned:
            if not proto.same_submission(live := taskq.find_task(key), planned.get("added")):
                return "submission changed"
            if a["op"] in ("withdraw", "rhold") and live["nice"] != planned["nice"]:
                return "priority changed"
            if (planned.get("state") == proto.S_STOPPED) != (taskq.stopped_info(key, strict=True) is not None):
                return "stop changed"
            if planned.get("assigned") == name and (tail := taskq.fail_tail(key, strict=True)) is not None:
                if proto.failure_id(tail) != (a.get("attempt") or proto.failure_id(planned.get("fail_tail"))):
                    return "failure changed"
        if "pause_request" in a:
            pause = switches.Controls.read(db=taskq.ST().conn()).pausing(name)
            if not pause or pause["request"] != a["pause_request"]:
                return "pause changed"
        if a["op"] in ("withdraw", "rhold"):
            return superseded(a)

    def returned(key, why):
        return events.KeyedLine(f"{L} released {key}: {why}", key, proto.EV_RETURNED, recorded=True)

    def release(a, key, why):
        line = returned(key, why)
        if err := taskq.release_assignment(name, key, tokens.get(key), line, validate=lambda: recheck(a)):
            msgs.append(f"{L} failed to release {key}: {err}")
            return False
        msgs.append(line)
        return True

    def stop_transfer(action, token):
        """Stop this assignment's running input transfer and retain its counters until settlement."""
        key = action["key"]
        jid, expected = action["transfer"]
        d = cfg.state(proto.JOBS)
        j, ref = jobs.record(d, jid)
        if (not j or ref != expected or j["state"] != "running" or j["name"] != f"{STAGE.step}:{key}" or j.get("to") != name
                or j.get("claim_token") != token):
            msgs.append(f"kept {key} on {L}: its input transfer is no longer the one planned")
            return False
        def authorized():
            store = taskq.ST()
            with store.read_snapshot() if store.db else taskq.Lock():
                return not recheck(action)
        if not authorized() or jobs.stop_all(d, jid, expected=ref, withdraw=authorized) is None:
            msgs.append(f"kept {key} on {L}: could not stop its input transfer")
            return False
        deadline = time.monotonic() + jobs.STOP_WAIT
        while (j := jobs.get(d, jid)) and j["state"] == "running" and time.monotonic() < deadline:
            time.sleep(0.2)
        if not j or j["state"] != "stopped" or not j.get("withdrawn") or j["ref"] != ref:
            msgs.append(f"kept {key} on {L}: its input transfer has not ended yet")
            return False
        msgs.append(events.KeyedLine(f"stopped the input transfer of {key} to {L}", key))
        return True

    def superseded(a):
        """Why a planned withdrawal or hold no longer holds: its copy's claim changed, the task it makes room for (by) left, was
        resubmitted, reniced or claimed (other than by its own claim here: token), or is no longer more urgent than the copy, or a
        directed move's target refuses or the copy it was promised there (victim) changed claim or is no longer less urgent."""
        key, by = a["key"], a.get("by")
        copy = taskq.find_task(key)
        if copy is None or not proto.owns_assignment(taskq.claim_info(key), name, a.get("token")):
            return "its claim changed since the pass planned it"
        if by:
            t, claim = taskq.find_task(by["key"]), taskq.claim_info(by["key"]) or {}
            if t is None or taskq._selected(t) != {k: v for k, v in by.items() if k != "token"}:
                return f"{by['key']} changed since the pass planned it"
            if not proto.owns_assignment(claim, name, by["token"]) if "token" in by else claim.get("assigned"):
                return f"{by['key']} is claimed already"
            if taskq.stopped_info(t["key"], strict=True) or taskq.assignment_block(name, t.get("spec")):
                return f"{by['key']} can no longer take the slot"
            if copy["nice"] <= t["nice"]:
                return f"{by['key']} is no longer more urgent"
        if a.get("direct") and (why := taskq.assignment_block(a["direct"], (rows.get(key) or {}).get("spec"))):
            return why
        if (v := a.get("victim")) and ((vt := taskq.find_task(v["key"])) is None or vt["nice"] <= copy["nice"]
                                       or not proto.owns_assignment(taskq.claim_info(v["key"]), a["direct"], v["token"])):
            return f"{v['key']} on {M.label(a['direct'])} can no longer make room"
        return None

    def yield_slot(a, key, why):
        """Confirm that the old copy can no longer run before using its slot."""
        token = tokens.get(key)
        if why is not None and not token:
            return False
        RT.check_claim(name, key, token)
        # The planning snapshot may have missed a transfer. Protect its source
        # before touching files as well as its lease when releasing the claim.
        if err := taskq.assignment_release_block(key):
            msgs.append(f"kept {key} on {L}: {err}")
            return False
        inherited = a.get("unstarted") and RT.unchanged(name, key, token, a["idle"][0])
        if a["op"] == "rhold" and not inherited:
            store = taskq.ST()
            with store.read_snapshot() if store.db else taskq.Lock():
                rec = ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)
                if (recheck(a) or not remote_edit_current(name, a, rows.get(key)) or a["placement"].claim_token != a["token"]
                        or not a["placement"].matches(rec or {})):
                    msgs.append(f"{L}: skipped outdated hold for {key}")
                    return False
            reply = RM.edit(name, "hold", key, idle=a["idle"], **({"keep": a["keep"]} if a.get("keep") else {}))
            if reply.status == "unknown":
                raise RT.Unconfirmed(f"executor did not confirm hold for {key}")
            if reply.status != "ok":
                msgs.append(f"kept {key} on {L}: {reply.message or reply.status}")
                return False
            msgs.append(events.KeyedLine(f"held {key} on {L}: {why}", key))
            return True
        if a.get("transfer") is not None and not stop_transfer(a, token):
            return False
        note = returned(key, why) if why is not None else None
        if a.get("unstaged"):
            with RT.target_lock(name, wait=False) as held:
                if not held or key in ST.keys_of(ST.load_state("keys", site=name, key=key), name):
                    if a.get("transfer") is not None:
                        msgs.append(f"stopped the input transfer of {key} to {L}; its partial copy is checked next pass")
                    return False
                return release(a, key, why)
        if a["op"] == "abandon":
            RT.abandon(name, key, a["placement"], note=note, validate=lambda: recheck(a))
            msgs.append(events.KeyedLine(f"retired an unqueued stage of {key} on {L}", key))
        else:
            expected = a["placement"]
            if token and expected.claim_token != token:
                raise RelayError(f"{key}: planned result cleanup is for another assignment")
            try:
                err = RT.drop_remote(name, key, gone=a.get("gone"), expected=expected, idle=a.get("idle"),
                                     added=a.get("added"), held_stop=a.get("held_stop"), retry_of=a.get("retry_of"),
                                     synced=a.get("synced"), attempt=a.get("attempt"), note=note, validate=lambda: recheck(a),
                                     **({"unchanged": a["unstarted"]} if inherited else {}), **({"keep": a["keep"]} if a.get("keep") else {}))
            except RT.PathsLeft as e:
                msgs.append(f"dropped the task for {key} on {L} but not its results ({e}); will retry next pass")
                if note:
                    msgs.append(note)
                return False
            if err:
                msgs.append(f"kept {key} on {L}: {err}")
                return False
            msgs.append(events.KeyedLine(f"dropped the task and results for {key} on {L}", key))
        if note:
            msgs.append(note)
        return True

    # A new stage takes the same executor lock as a withdrawal. Complete
    # all queue edits first so our own first transfer cannot block a withdrawal.
    transfers = []
    for a in acts:
        k, op = a["key"], a["op"]
        try:
            if relay_op(op).yields:
                if op in ("withdraw", "rhold") and (gone := superseded(a)):
                    msgs.append(f"kept {k} on {L}: {gone}")
                    continue
                if yield_slot(a, k, a["why"] if op in ("withdraw", "rhold") else a.get("release")) and a.get("direct"):
                    import intents
                    if intents.direct(rows[k], name, a["direct"], a["why"]):
                        msgs.append(events.KeyedLine(f"{k} goes only to {M.label(a['direct'])} next", k))
                continue
            token = tokens.get(k)
            RT.check_claim(name, k, token)
            if op == "release":
                release(a, k, a["why"])
            elif op == "failtail":
                with taskq.Lock():
                    if not remote_edit_current(name, a, rows.get(k)):
                        continue
                    if not taskq.write_fail_tail(k, a["tail"]):
                        msgs.append(f"could not record {k}'s failure on {L} in the hub queue")
                        continue
                    why, cls = taskq.tail_reason(a["tail"]), proto.fail_class(a["tail"])
                    store = taskq.ST()
                    events.add("relay", f"{k} failed on {L} ({cls})" + (f": {why}" if why else ""), kind=proto.EV_FAILED, key=k, site=name,
                               db=store.conn() if store.db else None,
                               data=dict(why=why or None, cls=cls, group=a.get("group"), job=a["tail"].get("job"),
                                         occurred=taskq.failure_epoch(a["tail"])))
            elif op == "drain":
                try:
                    committed = switches.put("drain", name, "soft", why_=a["why"], who=proto.DRAIN_BY, automatic=True)
                except (OSError, ValueError) as e:
                    msgs.append(f"could not drain {L}: {e}")
                    continue
                if committed is None:
                    current = switches.get("drain", name)
                    if not current or current.get("by") != proto.DRAIN_BY:
                        stuck.pop(alert_id("site", name, "drained"), None)
                    continue
                msgs.append(f"drained {L} (soft): {a['why']}")
                sw, sst = push_switches(name, None, False, now=True)
                msgs += sw
                stuck.update(sst)
            elif op == "take":
                token = os.urandom(12).hex()
                r = taskq.take(name, k, token, expected=a["expected"])
                if r[0]:
                    msgs.append(f"{L} did not claim {k}: {RM.err_tail(r[1], 150)}")
                    continue
                msgs.append(events.KeyedLine(f"{L} claimed {k} (nice {a['nice']})", k))
                tokens[k] = token
                # A fast stage may already be visible in the post-edit reread.
                # Reflect only our successful take. Live worker authorization still checks the token.
                if k in rows:
                    rows[k] = dict(rows[k], assigned=name, state=proto.S_CLAIMED, claim_token=token)
                op = STAGE.op
            if transfer := TRANSFERS.get(op):
                transfers.append((transfer, a))
            elif op == "envbuild":
                import envs_cli
                try:
                    jid = envs_cli.submit(name, a["envs"], add=raw_add, previous=(s.get("jobs") or {}).get(M.hub()))
                    if jid is None:
                        msgs.append(f"waiting one pass before retrying the build of {k} on {L}")
                    else:
                        msgs.append(f"started the build of {k} on {L} for the tasks that need it ({M.hub()} job {jid})")
                except jobs.Busy:
                    msgs.append(f"an env build for {L} is running; {k} waits for it")
                except PermissionError as e:
                    msgs.append(f"{L} did not start the build of {k}: {e}")
            elif relay_op(op).edit:
                msgs.append(remote_edit(a))
        except RT.Unconfirmed as e:
            if unavailable is not None:
                unavailable.add(name)
            msgs.append(f"{L}: {e}; keeping leases and stopping further actions this pass")
            return msgs
        except Exception as e:  # noqa: BLE001
            msgs.append(f"{op} {k} on {L} failed: {e}")
    for transfer, a in transfers:
        k = a["key"]
        try:
            if a.get("prepare_from"):
                RT.check_claim(a["prepare_from"], k, rows[k]["claim_token"], transfer=True)
            else:
                RT.check_claim(name, k, tokens.get(k), transfer=True)
            doing = transfer.doing.format(key=k, label=L)
            job = add(transfer, k, a, doing)
            if a.get("partial"):
                msgs.append(events.KeyedLine(f"syncing incomplete {k} from {L} ({job})", k))
            else:
                msgs.append(events.KeyedLine(transfer.started.format(key=k, label=L, doing=doing, job=job), k))
        except Exception as e:  # noqa: BLE001
            msgs.append(f"{transfer.op} {k} on {L} failed: {e}")
    return msgs


def submit(name, subs):
    """Start workers as topup decided (the executor type's start) → (messages, failures {problem id: text})."""
    return EX.of(name).start(name, subs, lambda c: C.run_on(name, c, timeout=300))


def lease_view(a, token, now):
    """The common executor lease projection for both status and targeted progress reads."""
    state = a["state"]
    row = dict(state=state, worker=a.get("worker"), since=a.get("since"))
    if state in proto.TERMINAL and proto.worker_holds(a, now):
        row["worker_held"] = True
    if state == proto.S_STOPPED and proto.ready_held(a.get("stopped")):
        row["ready_hold"] = True
    for field in ("worker_held", "control_error", "idle_since"):
        if field in a:
            row[field] = a[field]
    if a.get("claim_confirmed") is False or state == proto.S_CLAIMED and not a.get("worker"):
        row["claim_confirmed"] = False
    if token:
        row["claim_token"] = token
    return row


def site_view(name, rs, st, *, rt=None):
    """Remote status → {real key: dict(state, worker, runs, final, debug, since)} (tasks of hubstate.sites; since: when a worker there claimed it),
    only for executor rows confirmed as the placed submission (relay_store.copy_of); every other row is unmatched."""
    if rt is None:
        rt = remote_rows(rs)
    out = {}
    now = time.time()
    for real, rec in ST.keys_of(st, name).items():
        a = rt.get(real)
        if a and ST.copy_of(real, rec, a) == ST.SAME:
            f = (rs.get("tasks") or {}).get(real) or {}
            out[real] = dict(lease_view(a, rec.get("claim_token"), now), runs=f.get("runs") or [], final=f.get("final"),
                             ran=a.get("progress"), debug=f.get("debug") or {})
    return out


def job_cpu(name, usage, at):
    """The status op's job_usage with cpu: % of each job's cpus used since the previous reading of the same job (none at first)."""
    if not isinstance(usage, dict):
        return None
    before = HS.site(name) or {}
    old, then = before.get("job_usage") or {}, before.get("time")
    out = {}
    for job, u in usage.items():
        if not isinstance(u, dict):
            continue
        u = dict(u, cpu=None)
        p = old.get(job) if isinstance(old, dict) else None
        if (isinstance(p, dict) and type(then) in (int, float) and at > then
                and type(u.get("cpus")) is int and u["cpus"] > 0 and u["cpus"] == p.get("cpus")
                and type(u.get("cpu_time")) is int and type(p.get("cpu_time")) is int and u["cpu_time"] >= p["cpu_time"]):
            u["cpu"] = round(100 * (u["cpu_time"] - p["cpu_time"]) / (at - then) / u["cpus"], 1)
        out[job] = u
    return out


def write_status(name, rs, st, *, view=None, rt=None, observed=None, controls=None):
    """The executor's snapshot for displays (hubstate.put_site); with the pass's controls, its free slots (refill.idle, from every
    row of the executor queue) as idle, which the machine row's free count reads."""
    if rt is None:
        rt = remote_rows(rs)
    out = site_view(name, rs, st, rt=rt) if view is None else view
    mine = {proto.safe(k) for k in out}
    segs = [x for x in rs.get("seglogs") or [] if S.part_key(x.get("name", ""), mine)]
    tails = {k: v for k, v in (rs.get("tails") or {}).items() if k in out}
    # Publish only the worker's display fields. Its command and launch environment are private.
    workers = None if rs.get("jobs") is None else [
        {k: j.get(k) for k in ("id", "name", "state", "started", "ended", "rc")}
        for j in rs["jobs"] if isinstance(j, dict)]
    at = observed if observed is not None else time.time()
    try:
        idle = None if controls is None else refill.idle(name, rs, controls.drains(), controls.now)
    except Exception:  # noqa: BLE001  movers reports it
        idle = None
    HS.put_site(name, dict(time=at, tasks=out, unmatched=sorted(k for k in rt if k not in out), seglogs=segs, tails=tails, job_usage=job_cpu(name, rs.get("job_usage"), at),
                           tail_clipped=sorted(k for k in (rs.get("tail_clipped") or ()) if k in out), squeue=rs.get("squeue"),
                           resources=rs.get("resources"), cards=rs.get("cards"), free=rs.get("free"), worker_jobs=workers,
                           environments=rs.get("environments"), worker_usage=rs.get("worker_usage"),
                           bundle=rs.get("bundle"), held=RT.refused(st, name, bundle=rs.get("bundle")),
                           refusing=refill.claim_refusal(rs), idle=idle))


def log(lines, name):
    """Lines about one machine in the event log, with its key in the site field (taskq events --site)."""
    events.lines("relay", lines, site=name)


def env_problem(name, states, ws=None):
    """Report configuration and observation failures separately from actionable builds."""
    es = proto.ENV_STATE
    bad = {k: v for k, v in states.items() if v != es["ok"]}
    bad.update({k: v for k, v in (ws or {}).items() if v in (es["failed"], es["nospace"], es["invalid"], es["unobserved"])})
    if not bad:
        return {}
    items = ", ".join(f"{k} ({v})" for k, v in bad.items())
    msg = f"envs not ready on {M.label(name)}: {items}. Tasks using them are not sent there."
    values = set(bad.values())
    if es["invalid"] in values:
        msg += " Check the environment declarations and locks with taskq check."
    if es["unobserved"] in values:
        msg += " Waiting for a complete observation."
    build = [k for k, v in bad.items() if v not in (es["invalid"], es["unobserved"], es["building"])]
    if build:
        args = " " + " ".join(build) if any(k not in states for k in build) else ""
        msg += f" Build them: taskq site env {name} --build{args}"
    return {alert_id("site", name, "env"): alert(msg, level="info" if values == {es["building"]} else None,
                                                 machine=name, sub="env", envs=bad)}


def stopping_problem(name, rs):
    """Workers stuck with tasks -> {site:<machine>:<sub>:<worker>: alert}: a stop waiting past GIVEUP for a session to be verified
    clear (stopping), or a failed check of the new bundle holding it past ERR_MAX while its tasks run (held)."""
    out, lim = {}, proto.WORK_LIMITS
    what = dict(stopping=("stopping_since", lim["GIVEUP"], "for a task's training to stop"),
                held=("held_since", lim["ERR_MAX"], "on its old code, holding off new claims, because the new code fails its checks"))
    for u in rs.get("worker_usage") or ():
        at = u.get("sampled")
        for sub, (field, limit, words) in what.items():
            since = u.get(field)
            if sub == "held" and not u.get("tasks"):
                continue
            if isinstance(since, (int, float)) and isinstance(at, (int, float)) and at - since >= limit:
                out[alert_id("site", name, sub, u.get("worker"))] = alert(
                    f"worker {u.get('worker')} on {M.label(name)} has waited {int(at - since) // 60} min {words}",
                    machine=name, sub=sub, worker=u.get("worker"), since=since)
    return out


def nobody(ctq):
    """Tasks in the hub queue assigned to a name that is not an executor (left after a rename or removal) -> {problem id: message}."""
    own = set(M.executors())
    by = {}
    for t in (ctq or {}).get("tasks") or []:
        if t.get("assigned") and t["assigned"] not in own and t["state"] != "done":
            by.setdefault(t["assigned"], []).append(t["key"])
    return {alert_id("feed", "nobody", w): alert(f"{len(ks)} tasks in the hub queue are assigned to {w}, but {w} is not an executor and nobody will run them ({ks[0]}...); "
                                                 f"restore {w} in the machine table or repair the assignments after checking that the executor is idle",
                                                 worker=w, n=len(ks), keys=ks) for w, ks in by.items()}


def prepare_pass(s, dry, stuck, lap):
    """Read all executor reports before joining them to one snapshot of the Hub's records."""
    s = index_queue(s)
    s["wse"] = EV.ws_of(s["by_key"].values())
    wanted = s.get("wanted") or cache(wanted_bundle)
    observed, ctxs = {}, {}
    for name in s["unread"]:
        try:
            observed[name] = prepare(s, name, dry, wanted)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", name)] = f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]
        lap(f"prepare:{name}")
    # Deployment and cleanup can change the Hub's records. Snapshot only after both.
    s["st"] = pass_state()
    projected = {}
    for name, c in observed.items():
        try:
            project_report(s, name, c, s["st"], dry)
            projected[name] = c
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", name)] = f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]
    s["blocking"] = pass_blocking(s, projected, time.time())
    for name, c in projected.items():
        try:
            ctxs[name] = reconcile(s, name, c, s["st"])
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", name)] = f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]
    lap("reconcile")
    return s, ctxs


def enforce_drains(names=None, dry=False, at=None):
    """Honor existing hard stops independently of dispatch and job inventory."""
    events, stuck = [], {}
    if names is None:
        names = [n for n in M.executors() if not M.paused(n)]
    # A failed queue read must not suppress an active stop. This path never
    # assigns work or clears controls based on an unknown executor state.
    for name in names:
        try:
            lines, problems = push_switches(name, None, dry, at=at)
            events += lines
            stuck.update(problems)
            if lines and not dry:
                log(lines, name)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("site", name, "switches")] = f"Cannot apply drains on {name} ({type(e).__name__})"
    return events, stuck


def run_all(s, dry=False, times=None):
    """Apply window drains, collect reports, reconcile, assign once, then act per machine.
    Return messages and problems. Report unread executors in s["unread"] and stage timings in times."""
    hub_queue = (s.get("taskq") or {}).get(taskq.queue_host()) or {}
    events, stuck, ctxs = [], nobody(hub_queue), {}
    times = {} if times is None else times
    t0 = time.time()

    def lap(part):
        nonlocal t0
        t = time.time()
        times[part] = round(t - t0, 1)
        t0 = t

    decision = s["decision"] = {"reason": "Hub queue or probe unavailable"}
    unknown = s.setdefault("unknown", set())
    s["sources"] = {}
    controls = s["controls"] = switches.Controls.read()
    s["unread"] = [n for n in M.executors() if not controls.contact(n)]
    s.setdefault("status_errors", {})
    try:
        events += switches.window_drains(dry, controls.now, controls)
    except Exception as e:  # noqa: BLE001
        stuck[alert_id("relay", "window")] = f"worker windows not applied: {type(e).__name__}: {e}"[:300]
    ready = s["ok"].get(M.hub()) and isinstance(hub_queue.get("tasks"), list) and not hub_queue.get("unreadable_rows")
    if controls.error:
        decision["reason"] = controls.error
        ready = False
    if ready:
        try:
            s, ctxs = prepare_pass(s, dry, stuck, lap)
            # A completed plan with rs=None checks for loss of contact. A missing
            # plan means that check itself failed and cannot retire the old alert.
            unknown.update(("contact", n) for n in s["unread"] if n not in ctxs)
        except Exception as e:  # noqa: BLE001
            ready = False
            decision["reason"] = "Hub snapshot failed"
            stuck[alert_id("relay", "snapshot")] = f"cannot read Hub scheduling state: {type(e).__name__}: {e}"[:300]
    s["unread"][:] = [n for n in s["unread"] if (ctxs.get(n) or {}).get("rs") is None]
    lines, errors = enforce_drains(s["unread"], dry, controls.now)
    events.extend(lines)
    stuck.update(errors)
    if not ready:
        return events, stuck
    placed = {"tasks": {}}
    try:
        more, why = assign(s, ctxs, stuck, placed, dry=dry)
        decision.update(reason=None, observed=time.time(), at=time.monotonic())
    except Exception as e:  # noqa: BLE001
        decision["reason"] = "assignment failed"
        more, why = {}, {n: "assignment failed" for n in ctxs}
        placed = {"tasks": {}}
        stuck[alert_id("relay", "assign")] = f"queue/relay.py assignment failed: {type(e).__name__}: {e}"[:300]
    if dry:
        events += [f"{key}: {placement_summary(d)}; not sent" for key, d in sorted(placed["tasks"].items())
                   if d["op"] not in ("take", "admit", "direct") and not d.get("frm")]
    else:
        try:
            HS.put_placement(dict(t=time.time(), **placed))
        except Exception as e:  # noqa: BLE001
            events.append(f"placement reasons not recorded: {type(e).__name__}: {e}")
    lap("assign")
    finished = []
    for name, c in ctxs.items():
        try:
            ev, st_ = finish(s, name, c, more.get(name, []), why.get(name, ""), dry)
            finished.append(name)
            if c["rs"] is None and name not in s["unread"]:
                s["unread"].append(name)
        except Exception as e:  # noqa: BLE001
            ev, st_ = c.get("messages", []), c["stuck"]
            st_[alert_id("relay", name)] = f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]
            if name not in s["unread"]:
                s["unread"].append(name)
        events += ev
        stuck.update(st_)
        s.setdefault("sources", {}).update({k: ("relay", name) for k in st_ if k != alert_id("site", name, "down")})
        lap(f"finish:{name}")
    for name in M.MACHINES:
        if name in finished:
            line, pst = wind_down(s, name, ctxs[name]["rs"], ctxs[name].get("st") or {}, dry)
            if line:
                events.append(line)
                if not dry:
                    log([line], name)
            stuck.update(pst)
        elif name not in ctxs:
            stuck.update(wind_down(s, name, None, {}, dry)[1])
    if s.get("intent_bad"):
        import intents
        stuck.update(intents.malformed(s["intent_bad"]))
    return events, stuck


def read_progress(name, requested, deadline):
    """One bounded, read-only request. No database writes on pool threads."""
    try:
        left = int(deadline - time.monotonic())
        if left < 1 or RM.unreachable(name, timeout=left):
            return {}
        left = int(deadline - time.monotonic())
        if left < 1:
            return {}
        reply = RM.op(name, "progress", {k: rid.remote_added for k, rid in requested.items()}, timeout=left)
        if not isinstance(reply, dict):
            return {}
        rows = {}
        for key, rid in requested.items():
            a = reply.get(key)
            if not proto.same_submission(a, rid.remote_added) or a.get("state") not in proto.STATES:
                continue
            row = lease_view(a, rid.placement.claim_token, time.time())
            row["final"] = a["state"] == proto.S_DONE
            if "runs" in a:
                if not isinstance(a["runs"], list) or not all(isinstance(r, dict) for r in a["runs"]):
                    continue
                row["runs"] = a["runs"]
            rows[key] = row
        return rows
    except (RuntimeError, OSError, ValueError, TypeError, LookupError, subprocess.SubprocessError):
        return {}


def observe(s, names=None):
    """Read current assignments in parallel. Incomplete replies leave prior facts and timestamps untouched."""
    s.pop("site_views", None)
    mtq = s.get("taskq", {}).get(taskq.queue_host()) or {}
    if mtq.get("unreadable_rows") or not mtq.get("tasks"):
        return []
    wanted = {n for n in M.executors() if names is None or n in names}
    ids = HS.progress_ids()
    observed = time.time()
    requests = {}
    for t in mtq.get("tasks") or ():
        n, key = t.get("assigned"), t["key"]
        rid = ids.get(n, {}).get(key)
        if n in wanted and t.get("state") == proto.S_CLAIMED and rid and rid.current(t, observed):
            requests.setdefault(n, {})[key] = rid
    if not requests:
        return []
    deadline = time.monotonic() + proto.SITE_PROGRESS_TIMEOUT
    with ThreadPoolExecutor(max_workers=min(len(requests), 8)) as pool:
        futures = {n: pool.submit(read_progress, n, rows, deadline) for n, rows in requests.items()}
        reports = {n: (requests[n], observed, rows) for n, f in futures.items() if (rows := f.result())}
    updated = {}
    if reports:
        updated, s["site_views"] = HS.merge_progress(reports)
    for n, rows in requests.items():
        if updated.get(n, 0) < len(rows):
            s.setdefault("status_errors", {})[n] = "incomplete executor progress"
    return list(updated)


def observe_envs(name, rs, wse, s):
    verified, variants = {}, {}
    states = EV.site_states(name, rs, verified=verified, variants=variants)
    workspaces = EV.ws_view(name, rs, wse, (s.get("jobs") or {}).get(M.hub()), verified=verified, variants=variants)
    if rs.get("envs_st") is not None:
        observed = states | workspaces
        rs["environments"] = {k: dict(state=v, variant=variants.get(k)) for k, v in observed.items()}
    return states, workspaces, verified


def prepare(s, name, dry, wanted=None):
    """Collect the executor report, refreshing it after any deployment or cleanup."""
    L = M.label(name)
    wse = s["wse"] if "wse" in s else EV.ws_of(index_queue(s)["by_key"].values())
    errors = s.setdefault("status_errors", {})
    def read():
        return time.time(), remote_status(name, wse, errors=errors)

    observed, rs = read()
    notes = []
    if not dry:
        # A fresh root or an incompatible old bundle may be reachable even if status failed.
        current = RM.current_bundle(name) if rs is None else rs.get("bundle")
        try:
            switched = bundle(name, current, claim_times(rs), wanted) if rs is not None or current is not None else None
            if switched:
                notes.append(switched)
                observed, rs = read()
        except Exception as e:  # noqa: BLE001
            notes.append(f"building or pushing the bundle to {L} failed: {e}")
            errors[name] = "bundle build or deployment failed"
            rs = None  # keep the claims and try again next pass
    if rs is not None and not dry:
        msg, freed = cleanup(name, rs)
        notes += msg
        if freed:
            observed, rs = read()
            if rs is None:
                notes.append(f"{L}: status unavailable after cleanup; keeping claims and skipping new assignments")
        if rs is not None and (switched or freed) and wanted and rs.get("bundle") != wanted()[0]:
            errors[name] = "executor did not confirm the requested bundle"
            rs = None
        if rs is not None:
            record_report(name, rs.get("bundle"), observed, index_queue(s)["by_key"])
    return dict(rs=rs, notes=notes, wse=wse, observed=observed)


def record_report(name, bundle, observed, tasks):
    """Only an observed change of code on this executor resets its transfer budget."""
    def update(st):
        st.setdefault("last_ok", {})[name] = observed
        RT.keep_refused(st, name, bundle, tasks=tasks)
        codes = st.setdefault("site_code", {})
        if bundle and codes.get(name, {}).get("bundle") != bundle:
            codes[name] = dict(bundle=bundle, since=observed)
        st.pop("bundle_since", None)
    ST.update_state(update, "last_ok", "refused", "site_code", "bundle_since")


def pass_state():
    return ST.load_state("keys", "site_code", "last_ok", "refused", "in_use", "jobfate")


def project_report(s, name, c, st, dry):
    """Join only a report that can still describe the observed placements."""
    rs = c["rs"]
    # A concurrent stage can replace the placement while another executor is read.
    # Never attribute an earlier report to the new placement or infer its absence.
    if rs is not None and any((k.get("staged") or 0) > c["observed"] for k in ST.keys_of(st, name).values()):
        rs = c["rs"] = None
        s.setdefault("status_errors", {})[name] = "placement changed during observation"
    rt = remote_rows(rs) if rs is not None else {}
    view = site_view(name, rs, st, rt=rt) if rs is not None else {}
    states, ws_, verified = observe_envs(name, rs, c["wse"], s) if rs is not None else ({}, {}, {})
    if rs is not None and not dry:
        write_status(name, rs, st, view=view, rt=rt, observed=c["observed"], controls=pass_controls(s))
    c.update(st=st, rt=rt, view=view, ws=ws_, envs=states, verified=verified)


def reconcile(s, name, c, st):
    acts, stuck = plan(s, name, c["rs"], st, view=c["view"], rt=c["rt"], blocking=s["blocking"])
    stuck.update(env_problem(name, c["envs"], c["ws"]))
    stuck.update(stopping_problem(name, c["rs"] or {}))
    stuck.update(RT.lock_problem(name))
    c.update(acts=acts, stuck=stuck)
    return c


def cleanup(name, rs):
    """When name has a budget and less free space than its soft limit: remove its cold input paths, oldest first, until the
    soft limit is free again (under target_lock; skipped while a staging holds it). Paths a record uses never
    go. Removed paths leave cold → (notes, whether anything was removed)."""
    machine, free = M.machine(name), rs.get("free")
    budget = machine.get("budget")
    expired = any(v.get("expired") for v in (rs.get("prepared") or {}).values())
    if not budget or not expired and free is not None and free >= budget[0] * 1e9:
        return [], False
    L = machine["label"]
    try:
        with RT.target_lock(name, wait=False) as held:
            if not held:
                return [], False
            st = ST.load_state("keys", "cold", site=name)
            cold = ST.cold_of(st, name)
            paths = ST.droppable(ST.keys_of(st, name), None, (p for p in cold if proto.copy_root(p)), order=cold.get)
            if not paths and not expired:
                return [], False
            g = RM.op(name, "gc", dict(soft_gb=budget[0], cold=paths))
            if not g or not g["removed"]:
                return [], bool(expired and g)
            if not set(g["removed"]) <= set(paths):
                raise RelayError("unexpected root in cleanup response")
            ST.update_state(lambda st: ST.warm(st, name, g["removed"]), "cold")
    except Exception as e:  # noqa: BLE001
        return [f"{L} cleanup failed: {e}"], False
    return [f"{L} cleanup: removed {len(g['removed'])} unused input paths, freed {g['freed'] / 1e9:.0f} GB, {g['free'] / 1e9:.0f} GB free"], True


def push_switches(name, rs, dry, now=False, run=None, at=None):
    """Bring machine name's copy of its switches up to date: switches.site_doc → ROOT["overrides"] (read by consumers/drain.py),
    and stop the resident workers a drain "on" covers that still run (SIGTERM: they release their tasks and
    exit 0; a Slurm worker stops on reading the file). Compare with actual controls in this pass's remote state, or None
    (now=True: right after an automatic drain; otherwise only enforce hard drains when status is missing).
    at: the pass clock. → (lines, {problem id: alert}); dry: the lines only."""
    at = time.time() if at is None else at
    m = M.machine(name)
    L = m["label"]
    ws = M.workers(name)
    aid = alert_id("site", name, "switches")
    try:
        doc = switches.site_doc(name, {w["name"]: w["id"] for w in ws}, now=at)
    except Exception:  # noqa: BLE001
        return [], {aid: alert(f"cannot read Hub switches for {L}; existing executor restrictions were not changed", after=60)}
    drains = doc.get("drain", {})
    fallback = rs is None and not now
    if fallback and not any((proto.applied_drain(drains, (w["id"],), at) or {}).get("value") == "on" for w in ws):
        return [], {}
    live = (rs or {}).get("jobs")
    live = None if live is None else {j["name"] for j in live if j["state"] == "running"}
    kill = [w for w in ws if (proto.applied_drain(drains, (w["id"],), at) or {}).get("value") == "on" and EX.of(name).RESIDENT
            and (live is None or w["id"] in live)]
    # Without a report we can apply a drain, but must not blindly clear an existing one.
    write = (rs["overrides_digest"] != C.controls_digest(doc)
             if rs and "overrides_digest" in rs else bool(doc))
    if not write and not kill:
        return [], {}
    what = (["switches" if doc else "no switches"] if write else []) + [f"stop {w['id']}" for w in kill]
    if dry:
        return [f"{L}: would push {', '.join(what)}"], {}
    why = rs is None and RM.unreachable(name)
    if why:
        if fallback:
            return [], {aid: alert(f"Cannot enforce drain on {L} ({why}). Will retry next pass", level="urgent")}
        return [f"{L}: not contacted now ({why}); the next pass pushes it"], {}
    run = run or (lambda c, i=None: C.run_on(name, c, timeout=300, input=i))
    msgs, stuck = [], {}
    if write:
        r, f = R.q(RM.root(name)), proto.ROOT["overrides"]
        res = run(f"mkdir -p {r}/{os.path.dirname(f)} && cat > {r}/{f}.tmp && mv {r}/{f}.tmp {r}/{f}", json.dumps(doc, ensure_ascii=False))
        if res[0] != 0:
            stuck[aid] = alert(f"cannot write the switches on {L} ({RM.failure_reason(res[0], res[2])})",
                               after=0 if kill else 60, level="urgent" if kill else None)
        else:
            msgs.append(f"{L}: pushed switches" if doc else f"{L}: pushed no switches")
    for w in kill:
        ok, out = EX.of(name).stop_worker(name, lambda c: (lambda r: (r[0], r[1] + r[2]))(run(c)), w)
        if not ok:
            stuck[aid] = alert(f"Cannot confirm stop of {w['id']} on {L}. Will retry next pass", level="urgent")
        msgs.append(f"{L}: {'stopped' if ok else 'could not stop'} {w['id']} (drained){'' if ok else ': ' + out}")
    return msgs, stuck


def job_fate(s, name, rs, st, dry, now=None, run=None, *, view=None):
    """Worker jobs of name that ended since the last pass (its executor type's job_ends; Slurm reads sacct): one event each
    (proto.EV_JOB_END). A task whose run was cut by its job's end (cancelled by someone else; time limit or preemption that
    finished no epoch beyond its last cut) counts it; at proto.JOB_CUTS, or at once for a time limit on a run that had the job (not
    late, proto.JOB_LIMIT_FULL),
    it is stopped in the hub queue. Kept in relay's bookkeeping (jobfate)
    → (lines, {problem id: alert}): site:<machine>:jobs while the last proto.JOB_CANCELS worker jobs there were all cancelled by
    someone else before they started, site:<machine>:cut:<key> while a task stopped that way stays stopped. dry: only the
    problems recorded, nothing read or written. run: fn(command) → (exit code, output) on name, replaced in tests."""
    now, L, lines = now or time.time(), M.label(name), []
    old = (st.get("jobfate") or {}).get(name) or {}
    rec = json.loads(json.dumps(old))
    if not dry and rs is not None:
        hub = index_queue(s)["by_key"]
        def rsh(c):
            r = C.run_on(name, c, timeout=120)
            return r[0], r[1] + r[2]
        try:
            r = EX.of(name).job_ends(name, rs, rec.get("known") or {}, run or rsh, now)
        except Exception as e:  # noqa: BLE001
            return [f"{L}: reading how its worker jobs ended failed: {type(e).__name__}: {e}"[:300]], fate_problems(name, rec)
        streak, cuts = rec.get("streak") or {}, rec.get("cuts") or {}
        if view is None:
            view = site_view(name, rs, st)
        running_jobs = {str(row[0]) for row in rs.get("squeue") or () if len(row) > 2 and row[2] == "RUNNING"}
        def generation(task):
            task = task or {}
            token, added = task.get("claim_token"), task.get("added")
            return [token, added] if token and proto.valid_stamp(added) and task.get("assigned") == name else None
        for jid, seen in r["known"].items():
            if jid not in running_jobs:
                continue
            placements = seen.setdefault("placements", {})
            for k in seen.get("keys") or ():
                remote, current = view.get(k) or {}, generation(hub.get(k))
                if (current and proto.same_claim(remote, current[0]) and str(remote.get("worker")) == jid
                        and remote.get("claim_confirmed") is not False):
                    # Once a job has been attributed, later observations cannot rebind its evidence to a replacement.
                    placements.setdefault(k, current)
        for e in r["ends"]:
            events.add("relay", f"{L} worker job {e['job']} {e['why']}" + (f" (it was running {', '.join(e['keys'])})" if e["keys"] else ""),
                       kind=proto.EV_JOB_END, site=name, data=e)
            if e["before"]:
                streak = dict(n=streak.get("n", 0) + 1, why=e["why"], job=e["job"])
            elif e["started"]:
                streak = {}
            for k in e["keys"] if e["cut"] else []:
                if k in e.get("inconclusive", ()):
                    continue  # no evidence it used a full, longest allocation
                origin = ((old.get("known") or {}).get(e["job"], {}).get("placements") or {}).get(k)
                if not origin or origin != generation(hub.get(k)):
                    continue  # historical report only; never infer a live assignment from a key alone
                if (cuts.get(k) or {}).get("origin") != origin:
                    cuts[k] = dict(n=0, origin=origin)
                c, done = cuts[k], S.epochs_done(view.get(k) or {})
                grew = done > c.get("epochs", 0)
                c["epochs"] = max(done, c.get("epochs", 0))
                if e["cut"] != "cancel" and grew:
                    continue
                c.update(n=c["n"] + 1, why=e["why"], job=e["job"], t=now, limit=e["cut"] == "limit" and k not in e.get("late", ()))
        if r["running"]:
            streak = {}
        for k, c in list(cuts.items()):
            if not c.get("origin") or c["origin"] != generation(hub.get(k)) or hub[k]["state"] == "done" or c.get("stopped") and not cut_stopped(k, c):
                cuts.pop(k)
            elif (c["n"] >= proto.JOB_CUTS or c.get("limit")) and not c.get("stopped"):
                reason = proto.JOB_LIMIT_WHY if c.get("limit") else proto.JOB_CUT_WHY
                try:
                    stopped = taskq.stop_if_assignment(k, name, *c["origin"], reason)
                except (sqlite3.Error, OSError, RuntimeError, SystemExit) as e:
                    lines.append(f"could not stop {k}: {cut_words(c, L)}: {str(e)[:150]}")
                    continue
                if not stopped:
                    cuts.pop(k)
                    continue
                c["stopped"] = stopped
                events.add("relay", f"stopped {k}: {cut_words(c, L)}; taskq resume {k} lets it run again", key=k, site=name)
        rec = {k: v for k, v in dict(known=r["known"], streak=streak, cuts=cuts).items() if v}
        if rec != old:
            ST.update_state(lambda x: x.setdefault("jobfate", {}).update({name: rec}) if rec else (x.get("jobfate") or {}).pop(name, None), "jobfate")
    return lines, fate_problems(name, rec)


def fate_problems(name, rec):
    """job_fate's problems from its record of name."""
    L, out, sk = M.label(name), {}, rec.get("streak") or {}
    if sk.get("n", 0) >= proto.JOB_CANCELS:
        out[alert_id("site", name, "jobs")] = alert(
            f"worker jobs cancelled before start on {L}: the last {sk['n']} were all cancelled before they started (last: job {sk['job']} "
            f"{sk['why']}). taskq events --site {name} --kind {proto.EV_JOB_END} has each job's end",
            machine=name, n=sk["n"], why=sk["why"])
    for k, c in (rec.get("cuts") or {}).items():
        if c.get("stopped") and cut_stopped(k, c):
            fix = ("Make it fit (a longer time limit, a shorter run, or a recipe that saves progress per epoch)" if c.get("limit")
                   else f"Find out why (taskq events --key {k})")
            out[alert_id("site", name, "cut", k)] = alert(
                f"{k} was stopped and is not claimed again: {cut_words(c, L)}. {fix}, then taskq resume {k}",
                machine=name, key=k, n=c["n"], why=c["why"], limit=bool(c.get("limit")))
    return out


def cut_stopped(k, c):
    stamp = c.get("stopped")
    return isinstance(stamp, str) and proto.stop_source(stamp) == proto.STOP_CUT and taskq.stopped_info(k) == stamp


def cut_words(c, L):
    if c.get("limit"):
        return (f"its run on {L} cannot finish within the worker job's time limit and finished no new epoch, so each new run would start "
                f"from zero (job {c['job']} {c['why']})")
    return f"its runs on {L} were cut {c['n']} times by the end of their worker job (last: job {c['job']} {c['why']})"


def unsafe_worker_targets(s, name, rs, st, *, live=False):
    """If the executor can still claim an unauthorized queue row, do not add workers there."""
    hub = index_queue(s)["by_key"]
    placements = ST.keys_of(st, name)
    out = []
    for remote in (rs.get("taskq") or {}).get("tasks") or ():
        if remote["state"] not in proto.UNCLAIMED:
            continue
        key = remote["key"]
        local, placement = hub.get(key) or {}, placements.get(key)
        claim = (taskq.claim_info(key) or {}) if live and local.get("claim_token") else None
        if (placement is None or ST.copy_of(key, placement, remote) != ST.SAME or local.get("state") in (proto.S_STOPPED, proto.S_DONE, proto.S_BAD)
                or local.get("assigned") != name or local.get("control_error") or not proto.same_claim(placement, local.get("claim_token"))
                or claim is not None and not proto.owns_assignment(claim, name, local.get("claim_token"))
                or live and taskq.stopped_info(key) is not None):
            out.append(key)
    return out


def plan_worker_start(s, name, rs, state, *, drains, live=False):
    if rs is None:
        return [], s.get("status_errors", {}).get(name, "status unavailable"), {}
    if (rs.get("taskq") or {}).get("unreadable_rows"):
        return [], "executor queue observation is incomplete", {}
    unsafe = unsafe_worker_targets(s, name, rs, state, live=live)
    if unsafe:
        why = f"could still claim {', '.join(unsafe[:5])} without matching Hub authorization"
        label = M.label(name)
        return [], why, {alert_id("site", name, "worker-authorization"): alert(f"{label}: no new workers; {why}", after=60)}
    return topup(name, rs, drains=drains)


PAUSE_WAITS = (("running", "still running"), ("fetch", "waiting to fetch"), ("send", "being sent"), ("remove", "copies being removed"),
               ("check", "to check"), ("build", "environment builds running"), ("backup", "backups running"),
               ("transfer", "Store transfers of other machines running"),
               ("publish", "results of other machines still to reach the Store"), ("job", "other hub jobs running"),
               ("pausing", "machines still pausing that return through the Store"))


def job_wait(name, j, store):
    """What a running hub job makes a pausing machine wait for (a PAUSE_WAITS key), or None when it does not involve it."""
    step = j.get("step")
    if step == proto.BACKUP:
        return "backup" if store or j.get("to") == name or name in j.get("sources", (name,)) else None
    if step in proto.TASK_TRANSFER_STEPS:
        return ("send" if step == STAGE.step else "fetch") if j.get("to") == name else "transfer" if store else None
    if j.get("to") == name:
        return "build" if step == proto.ENV_BUILD else "job"
    return None


def wind_down(s, name, rs, st, dry=False, now=None):
    """A pausing machine's progress from this pass's last read → (message, {problem id: alert}), by its roles: an executor until
    nothing there can start or write any task and it confirms the pause's drain; any machine until no hub job reads from or writes
    to it (backups by their recorded sources and target); the Store also until no other machine's transfer runs, no other pause
    still returns tasks through it and no other machine's finished results still have to reach it (a fetch running, due or failed
    awaiting its retry: relay_store.pending_publications). Then the pause request is marked complete under the hub queue lock
    (switches.settle_pause), after the hub claims and running hub jobs are read again."""
    controls = pass_controls(s)
    pause = controls.pause(name)
    L, aid = M.label(name), alert_id("site", name, "pausing")
    if controls.error:
        return None, {aid: alert(f"{L}: {controls.error}", machine=name, state=proto.PAUSE_UNKNOWN)}
    if not controls.pausing(name):
        return None, {}
    now = time.time() if now is None else now
    executor, store = M.is_exec(name), name == M.store()
    if executor and (rs is None or (rs.get("taskq") or {}).get("tasks") is None or rs["taskq"].get("unreadable_rows")):
        why = s.get("status_errors", {}).get(name, "status unavailable")
        return None, {aid: alert(f"{L} pausing: cannot verify ({why}); its tasks stay assigned there and nothing new starts there",
                                 after=proto.PAUSE_WAIT // 60, pause_requested=pause["t"], machine=name, state=proto.PAUSE_UNKNOWN, why=why)}
    import db as D
    s = index_queue(s)
    rt, keys = (remote_rows(rs), ST.keys_of(st, name)) if executor else ({}, {})
    waits = {}

    def wait(k, key):
        waits.setdefault(k, []).append(key)
    try:
        every = jobs.jobs(cfg.state(proto.JOBS), strict=True)
        hub_jobs = [j for j in every if running(j)]
        publish = ST.pending_publications([t for t in s["by_key"].values() if t.get("assigned") != name], every) if store else ()
        with D.reader() as db:
            returned = {r["key"] for r in events.query(db, since=pause["t"], site=name, source="relay", kind=proto.EV_RETURNED)}
        drain = not executor or rs.get("overrides_digest") == C.controls_digest(
            switches.site_doc(name, {w["name"]: w["id"] for w in M.workers(name)}))
    except Exception as e:  # noqa: BLE001
        return None, {aid: alert(f"{L} pausing: cannot verify ({type(e).__name__}: {e})", after=proto.PAUSE_WAIT // 60, pause_requested=pause["t"], machine=name,
                                 state=proto.PAUSE_UNKNOWN)}
    for j in hub_jobs:
        if w := job_wait(name, j, store):
            wait(w, j.get("key") or j["name"])
    if store:
        for n in M.MACHINES:
            if n != name and controls.pausing(n):
                wait("pausing", M.label(n))
        for key in sorted(publish):
            wait("publish", key)
    for key, a in rt.items():
        t = s["by_key"].get(key) or {}
        if a["state"] in ("claimed", "busy") or proto.worker_holds(a, now):
            wait("running", key)
        elif proto.ready_held(a.get("stopped")) or a["state"] == proto.S_DONE and t.get("assigned") == name:
            wait("fetch", key)
        elif t.get("assigned") != name:
            wait("remove" if key in keys and ST.copy_of(key, keys[key], a) in (ST.SAME, ST.DROPPING) else "check", key)
    for key, k in keys.items():
        if k.get("drop_pending") or ST.record(key, k) is None:
            wait("remove", key)
        elif key not in rt and (s["by_key"].get(key) or {}).get("assigned") != name:
            wait("check" if unlisted(k, False) == RECONCILE else "remove", key)
    held, back = set(s["assigned"].get(name, {})) - returned, len(returned)
    for key in held - {k for ks in waits.values() for k in ks}:
        wait("check" if key in rt or key in keys or key not in s["moving"] else "send", key)
    live = [j for j in jobs.current(rs.get("jobs") or []) if j["state"] == "running"] if executor else []
    left = len({k for w, ks in waits.items() if w != "pausing" for k in ks} | held)
    parts = [f"{len(set(waits[k]))} {what}" for k, what in PAUSE_WAITS if waits.get(k)]
    if not drain:
        parts.append("its drain not confirmed yet")
    if live:
        parts.append(f"{len(live)} worker{'s' if len(live) > 1 else ''} still running")
    blocker = None
    if not store and (waits.get("fetch") or held & rt.keys()) and (why := controls.contact(M.store())):
        blocker = M.store()
        parts.append(f"returns wait for the Store, {M.label(blocker)}, which is paused ({why}): taskq pause {blocker} --clear lets them go on")
    if left or parts:
        msg = f"{L} pausing: recovered {back}/{back + len(held)}" + (f", {', '.join(parts)}" if parts else "")
        copies = rt.keys() & ({k for ks in waits.values() for k in ks} | held)
        return msg, {aid: alert(msg + "; nothing new starts there" + (". To give up a copy's progress instead: taskq move <task> --restart"
                                                                      if copies else ""),
                                after=proto.PAUSE_WAIT // 60, pause_requested=pause["t"], machine=name, state=proto.PAUSE_STATE[proto.PAUSE_ON], recovered=back,
                                left=left, waits={k: sorted(set(v)) for k, v in waits.items()}, **({"blocked_by": blocker} if blocker else {}))}
    done = f"all {back} tasks recovered"
    if dry:
        return f"{L} would be paused: {done}", {}
    queue = taskq.ST()
    with taskq.Lock():
        if any((taskq.claim_info(t["key"]) or {}).get("assigned") == name for t in taskq.read_tasks()):
            return f"{L} pausing: a task was claimed there meanwhile; checking again next pass", {}
        try:
            started = any(running(j) and job_wait(name, j, store) for j in jobs.jobs(cfg.state(proto.JOBS), strict=True))
        except Exception:  # noqa: BLE001
            started = True
        if started:
            return f"{L} pausing: a hub job involving it started meanwhile; checking again next pass", {}
        conn = queue.conn() if queue.db else D.connect(create=True)
        try:
            with D.tx(conn):
                ok = switches.settle_pause(conn, name, pause["request"], done)
        finally:
            if not queue.db:
                conn.close()
    return (f"{L} paused: {done}; the hub no longer contacts it" if ok else f"{L}: its pause changed meanwhile; checking again next pass"), {}


def finish(s, name, c, more, why, dry):
    """Carry out prepare's actions and assign's tasks, push switches, then top up workers → (messages, stuck)."""
    L, rs, stuck, notes = M.label(name), c["rs"], c["stuck"], c["notes"]
    acts = [a for a in c["acts"] if not isinstance(a, Candidate)]
    sw, sst = push_switches(name, rs, dry, at=getattr(s.get("controls"), "now", None)) if rs is not None else ([], {})
    stuck.update(sst)
    s = index_queue(s)
    jl, jst = job_fate(s, name, rs, c.get("st") or {}, dry, view=c.get("view"))
    stuck.update(jst)
    notes = notes + sw + jl
    state = c.get("st") or {}
    keys = ST.keys_of(state, name)
    verified = c.get("verified", {})

    def guard_idle(action):
        key = action["key"]
        remote = c["rt"][key]
        mounts = ((remote.get("spec") or {}).get("params") or {}).get("mounted") or {}
        if (action["op"] == "withdraw" and any(m.get("mode") == "rw" for m in mounts.get("mounts", ()))):
            action = dict(action, op="rhold")
        return dict(action, placement=Placement.of(keys[key]), idle=(remote.get("added"), remote["state"]),
                    **({"unstarted": remote["unstarted"]} if action["op"] == "rhold" and remote.get("unstarted") else {}))

    wanted = []
    for a in acts + more:
        key = a["key"]
        if a["op"] == "drop" or relay_op(a).edit:
            remote = c.get("rt", {}).get(key, {})
            a = dict(a, added=remote.get("added"))
            if relay_op(a).copy:
                a["copy_id"] = ST.placement_id(name, key, keys.get(key))
            if a["op"] == "rresume":
                a["stopped"] = remote.get("stopped")
        if a["op"] == "drop" and (k := keys.get(key)) is not None:
            a = dict(a, placement=Placement.of(k), gone=key not in c["rt"])
        elif a["op"] in ("take", "stage") and key not in keys:
            # Includes retries of a claim whose stage job never published a placement.
            required = M.managed_envs(name, S.envs_of(s["by_key"][key].get("spec")))
            if not required <= verified.keys():
                notes.append(f"{L}: waiting for verified environments for {key}")
                continue
            a = dict(a, env_pins={env: verified[env] for env in sorted(required)})
        if a["op"] in ("withdraw", "rhold") and not a.get("unstaged"):
            a = guard_idle(a)
        wanted.append(a)
    drains = pass_controls(s).drains()
    if dry:
        desc = ", ".join(f"{a['op']} {a['key']}" for a in wanted)
        subs, swhy, failed = plan_worker_start(s, name, rs, state, drains=drains)
        stuck.update(failed)
        sdesc = ", ".join(EX.of(name).describe(x) for x in subs)
        return [f"{L}: would {desc}" if desc else f"{L}: nothing to do ({why})",
                f"{L}: would {sdesc}" if sdesc else f"{L}: submitting no jobs ({swhy})"] + notes, stuck
    unavailable = set()
    msgs = c["messages"] = notes + execute(name, wanted, s, stuck=stuck, unavailable=unavailable)
    reread = rs is not None and name not in unavailable and any(relay_op(a).changes_queue for a in wanted)
    if reread:
        wse = c.get("wse", ())
        report = dict(observed=time.time(), rs=remote_status(name, wse), wse=wse)
        state = ST.load_state("keys", "refused", site=name)
        if report["rs"] and report["rs"].get("bundle") != rs.get("bundle"):
            report["rs"] = None
        project_report(s, name, report, state, False)
        rs = report["rs"]
        if rs is None:
            stuck[alert_id("site", name, "worker-authorization")] = alert(
                f"{L}: no new workers; could not confirm the executor queue after edits", after=60)
    if name not in unavailable and rs is not None:
        subs, _, failures = plan_worker_start(s, name, rs, state, drains=drains, live=True)
        stuck.update(failures)
        m2, st2 = submit(name, subs) if not failures or subs else ([], {})
    else:
        m2, st2 = [], {}
    msgs += m2
    stuck.update(st2)
    c["rs"], c["st"] = rs, state if reread else c.get("st") or {}
    log(msgs, name)
    return msgs, stuck


def transfer_command(argv):
    return shlex.join(["exec", "python3", "-u", cfg.local("queue", "relay.py"), *argv])


def job_identity(op, a, argv):
    placement = partial = None
    if op is FETCH:
        placement, partial = a.placement, a.partial
    proof = recovery_job(placement, partial) if placement and partial else placement or partial
    if op is STAGE and a.repair:
        proof = repair(*a.repair)
    if op is STAGE and a.prepare_from:
        proof = "prepare-" + a.prepare_from
    meta = jobs.transfer_record(cfg.state(proto.JOBS), op.step, a.name, a.key, transfer_command(argv), proof)
    token = meta.get("claim_token")
    if ("claim_token" in meta and (not isinstance(token, str) or not token)) or bool(token) == bool(placement):
        raise RuntimeError("invalid transfer job identity")
    return token


def main(argv):
    if any(arg == "--token" or arg.startswith("--token=") for arg in argv):
        print("relay credentials must come from the Hub job", file=sys.stderr)
        return 2
    ap = argparse.ArgumentParser(description="Relay for executors (taskq plan shows what each executor would do now)")
    if argv[:1] == ["jobs"]:
        return jobs_main(f"{ap.prog} jobs", argv[1:])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for op in (STAGE, FETCH):
        op.arguments(sub.add_parser(op.op, help=op.help))
    for name, text in [
        ("bundle", "push the wanted bundle and switch current (an executor, or a store/hub with a root)"),
        ("status", "executor queue, capacity, environment and exceptions"),
        ("resend", "verify frozen steps and recover lost acknowledgements"),
    ]:
        sub.add_parser(name, help=text).add_argument("name")
    a = ap.parse_args(argv)
    op = TRANSFERS.get(a.cmd)
    if not op:
        try:
            a.name = machine_name.user_key(a.name)
        except ValueError as e:
            sub.choices[a.cmd].error(str(e))
    if op and (why := C.format_problem()):
        print(f"{ap.prog} {a.cmd}: not run: {why}", file=sys.stderr)
        return 1
    if a.cmd == "status":
        return status_cmd(ap.prog, a.name)
    if a.cmd == "bundle" and a.name in code_only():
        return bundle_cmd(ap.prog, a.name, lambda: bundle(a.name, RM.current_bundle(a.name), claims=[]))
    if not M.is_exec(a.name):
        print(f"{ap.prog} {a.cmd}: no executor {a.name} (have: {', '.join(M.executors()) or 'none'})", file=sys.stderr)
        return 2 if op is STAGE else proto.EXIT["gone"]
    if a.cmd == "bundle":
        rs = remote_status(a.name)
        return bundle_cmd(ap.prog, a.name, lambda: bundle(a.name, (rs or {}).get("bundle"), claim_times(rs)))
    if op is STAGE:
        if a.env_pins is not None and a.nice is None:
            ap.error("only initial admission takes --env-pins")
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(128 + signal.SIGTERM))
    try:
        if op:
            token = job_identity(op, a, argv)
        if a.cmd == "resend":
            RT.resend(a.name)
        elif op is FETCH:
            RT.fetch(a.name, a.key, token=token, placement=a.placement, partial=a.partial)
        else:
            RT.stage(a.name, a.key, a.nice, token=token, env_pins=a.env_pins, verify=a.verify_only, idle=a.repair, first=a.first, prepare_from=a.prepare_from)
    except (RuntimeError, RelayError, S.SpecError, OSError, subprocess.SubprocessError) as e:
        if op is STAGE:
            print(f"relay.py {a.cmd} {a.name} {a.key}: {type(e).__name__}: {e}", file=sys.stderr)
            return 1
        print(f"{ap.prog} {a.cmd} {a.name}: {e}", file=sys.stderr)
        return proto.EXIT["gone"] if isinstance(e, RT.Gone) else 1
    return 0


def status_cmd(prog, name):
    """Summarize one executor from the same remote reading used by the scheduler."""
    from datetime import datetime
    import taskstate as TS
    if not M.is_exec(name):
        print(f"{prog} status: no executor {name} (have: {', '.join(M.executors()) or 'none'})", file=sys.stderr)
        return proto.EXIT["gone"]
    errors = {}
    rs = remote_status(name, errors=errors)
    if rs is None:
        print(f"cannot read {name}: {errors.get(name, 'status unavailable')}", file=sys.stderr)
        return 1
    q = rs["taskq"]
    now = datetime.now()
    counts = Counter(TS.SITE_WORDS.get(TS.effective_state(t, now), TS.UNOBSERVED) for t in q["tasks"])
    pause = switches.pause(name)
    flags = [text for condition, text in [(not q.get("enabled"), "queue off"), (q.get("paused"), "claiming paused"),
                                          (pause, f"site {(pause or {}).get('state')}")] if condition]
    summary = [f"{k} {n}" for k, n in sorted(counts.items())]
    print(" · ".join([M.label(name), *flags, f"{len(q['tasks'])} tasks", *summary]))
    if M.resident(name):
        slots = sum(w["slots"] for w in M.workers(name))
        workers = rs.get("jobs")
        if workers is None:
            msg = "worker status unknown"
        else:
            live = jobs.current(workers)
            running = sum(j["state"] == "running" for j in live)
            msg = f"{running} workers running"
            if running < len(live):
                msg += f", {len(live)-running} failed or lost (taskq jobs {name})"
        print(f"{slots} configured slots · {msg}")
    else:
        sq = rs.get("squeue")
        if sq is None:
            print("Slurm jobs unknown")
        else:
            reasons = Counter(j[-1].strip("()") for j in sq if j[2] == "PENDING")
            why = ", ".join(f"{k} {v}" for k, v in sorted(reasons.items()))
            print(f"Slurm jobs {sum(j[2] == 'RUNNING' for j in sq)} running, {sum(reasons.values())} queued" + (f" ({why})" if why else ""))
    if rs.get("envs_st") is None:
        print("environments unknown")
    elif envs := EV.site_states(name, rs):
        bad = [f"{k} ({v})" for k, v in envs.items() if v != proto.ENV_STATE["ok"]]
        print(" · ".join([f"{len(envs)-len(bad)}/{len(envs)} environments ready", *bad]))
    print(f"{rs['free'] / 1e9:.0f} GB free" if rs.get("free") is not None else "free space unknown")
    print(code_line(rs.get("bundle")))
    return 0


def code_line(have):
    """Which bundle the executor runs, against the one the hub last built for every executor (and its core commit)."""
    (key, wanted), = (ST.load_state("bundle_for").get("bundle_for") or {"": None}).items()
    if not have:
        return "code unknown"
    if wanted is None:
        return f"code {have}"
    if have != wanted:
        return f"code {have} · switching to {wanted} (core {key.split(':')[0][:7]}) when its workers are idle"
    return f"code {have} (core {key.split(':')[0][:7]}, current)"


def job_lines(js, now):
    """One line per job: id, state (with its exit code when not 0), start, how long it ran, name and what it does."""
    out = []
    for j in js:
        st = j["state"] + ("" if j["rc"] in (None, 0) else f" {j['rc']}")
        if j.get("unconfirmed"):
            st = "unconfirmed"
        took = ((j["ended"] or now) - j["started"]) / 60
        out.append(f"{j['id']:>6}  {st:<11} {time.strftime('%m-%d %H:%M', time.localtime(j['started']))} {took:>6.0f} min  {j['name']}"
                   + (f"  ({j['label']})" if j.get("label") else ""))
    return out


def jobs_main(prog, argv):
    """List active and unresolved jobs. Use --all for history."""
    action = argv[0] if argv and argv[0] in ("log", "stop") else None
    help_text = {"log": "Read the end of a job log.", "stop": "Stop a Hub job and its process group. For workers use taskq drain."}
    ap = argparse.ArgumentParser(prog=f"{prog} {action}" if action else prog, allow_abbrev=False,
                                 description=help_text.get(action, jobs_main.__doc__),
                                 epilog=None if action else f"See also: {prog} log ID [MACHINE], {prog} stop ID")
    if action:
        ap.add_argument("id", type=int)
    if action == "log":
        ap.add_argument("-n", type=int, default=50, help="lines (default 50)")
    elif not action:
        ap.add_argument("--all", action="store_true", help="include all retained history")
    if action != "stop":
        ap.add_argument("machine", nargs="?", help="the hub (default) or an executor with resident workers")
    a = ap.parse_args(argv[1:] if action else argv)
    if action == "log" and a.n < 1:
        ap.error("-n must be positive")
    if action and a.id < 1:
        ap.error("job id must be positive")
    if action != "stop" and a.machine:
        try:
            a.machine = machine_name.user_key(a.machine)
        except ValueError as e:
            ap.error(str(e))
    try:
        return _jobs(prog, a, action)
    except (OSError, LookupError, ValueError, TypeError) as e:
        print(f"{prog}: {e}", file=sys.stderr)
        return 1


def _jobs(prog, a, action):
    d = cfg.state(proto.JOBS)
    if action == "stop":
        if os.environ.get("TASKQ_DRY"):
            raise ValueError("jobs stop cannot run during a dry run")
        if not taskq.at_hub() or os.environ.get("TASKQ_TASK") or cfg.bundle_root():
            raise ValueError("jobs stop must run on the hub outside a task or executor. Use taskq drain for workers")
        target = os.path.realpath(d)
        if target != os.path.join(os.path.realpath(cfg.state()), proto.JOBS) or any(
                os.path.realpath(os.path.expanduser(os.path.join(M.machine(n)["root"], ROOT["jobs"]))) == target
                for n in M.executors() if M.resident(n)):
            raise ValueError("refusing to stop a job outside the hub jobs directory")
        j, ref = jobs.record(d, a.id)
        if j and (j.get("step") not in (*proto.TASK_TRANSFER_STEPS, proto.ENV_BUILD, proto.BACKUP) or not j.get("key")
                  or j["name"] != f"{j['step']}:{j['key']}"):
            raise ValueError(f"job {a.id} is not a hub job. Use taskq drain for workers")
        got = jobs.stop_all(d, a.id, expected=ref) if j else None
        if got is None:
            print(f"{prog}: nothing of job {a.id} runs on {M.hub()}", file=sys.stderr)
            return proto.EXIT["job_none"]
        j, pids, left = got
        print(f"stopped job {j['id']} ({j['name']}): {len(pids)} processes"
              + (f", {len(left)} of them killed after {jobs.STOP_WAIT} s" if left else ""))
        return 0
    name = a.machine or M.hub()
    if name != M.hub() and not (name in M.MACHINES and M.resident(name)):
        print(f"{prog}: {name} has no jobs (the hub and executors with resident workers do: "
              f"{', '.join([M.hub()] + [n for n in M.MACHINES if M.resident(n)])})", file=sys.stderr)
        return proto.EXIT["gone"]
    if name == M.hub() and not taskq.at_hub():
        raise ValueError(f"read hub jobs on {name}, or specify a resident executor")
    if action == "log" and name == M.hub():
        content = jobs.tail(d, a.id, a.n)
        if content is None:
            print(f"{prog}: no job {a.id} on {name}", file=sys.stderr)
            return proto.EXIT["job_none"]
        sys.stdout.write(content)
        return 0
    if name == M.hub():
        js = jobs.jobs(d, strict=True)
    else:
        args = ["log", str(a.id), "-n", str(a.n)] if action == "log" else ["list", "--json"]
        rc, out, err = C.run_on(name, EX.of(name).jobs_cmd(name, *args))
        if rc:
            print(f"{prog}: cannot read {name}'s jobs ({RM.err_tail(out + err, 200)})", file=sys.stderr)
            return 1
        if action == "log":
            sys.stdout.write(out)
            return 0
        js = json.loads(out)
        if not isinstance(js, list):
            raise ValueError(f"cannot read {name}'s jobs")
    now = time.time()
    visible = js if a.all else jobs.current(js, claim=taskq.claim_info if name == M.hub() else None)
    print("\n".join(job_lines(visible, now)) or f"no {'' if a.all else 'active or unresolved '}jobs on {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

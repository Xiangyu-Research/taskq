#!/usr/bin/env python3
"""Relay for executors: the hub claims tasks for an executor, stages their inputs, adds them to its queue, fetches results back
to the store (queue/README.md "Sending tasks: relay -> refill.choose", "Data: inputs, cleanup, fetching").
Every scheduling pass calls run_all, the only entry point for sending tasks. Data moves in relay_transfer.py, remote commands and
the root layout are in relay_remote.py, hub-side bookkeeping and remote cleanup in relay_store.py.

    taskq plan                                     what a pass would do now (its dry run), sending included
    taskq internal stage <name> <key> --nice N [--no-add]   stage inputs and add to the remote queue (--no-add: only stage, clear the missing-input marker)
    taskq internal fetch <name> <key>              fetch a finished task, verify it and put it in the store data dir
    taskq site bundle <name> [--commit C]          build a bundle, push it and switch current
    taskq site status <name>                       remote queue (taskq.queue_text), disk, code and jobs
    taskq jobs [<machine>] [--all]                 the hub's jobs (stage, fetch, backup, env build) or an executor's workers
    taskq jobs log <id> [<machine>]                the end of one job's output
    taskq jobs stop <id>                           stop one of the hub's jobs and every process it started
    taskq site resend <name>                       replace staged tasks' specs in the remote queue with the hub's current ones
"""
import argparse
from functools import cache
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
from relay_flow import FETCH, RESTAGE, STAGE, TRANSFERS, History, Phase, failed  # noqa: E402
import switches  # noqa: E402
import events  # noqa: E402
import ws  # noqa: E402
import envs as EV  # noqa: E402
import jobs  # noqa: E402



# ---------------- remote state ----------------
def remote_status(name, ws=(), *, errors=None):
    """→ remote status dict; unreachable (relay_remote.unreachable) or failed → None. ws: envs made from workspace env files
    whose marker files are read too."""
    c = RM.conf(name)
    if errors is None:
        errors = {}
    errors.pop(name, None)
    if why := RM.unreachable(name):
        errors[name] = why
        return None
    display = bool(M.machine(M.hub()).get("ui_proxy"))
    restricted = display and c["scheduler"] == "slurm" and HS.nodes_restricted(name)
    try:
        rs = RM.op(name, "status", dict(sched=c["scheduler"], **EX.of(name).status_args(name), env_root=M.env_root(name),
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
    """Remote status → claim time of each task still claimed ([] = none); no queue in the status (cannot read) → None."""
    tasks = ((rs or {}).get("taskq") or {}).get("tasks")
    return None if tasks is None else [t["since"] for t in tasks if t.get("since")]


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
    tar = subprocess.run(["tar", "-C", path, "-cf", "-", "."], capture_output=True, check=True).stdout
    sha = hashlib.sha256(tar).hexdigest()
    cur = os.path.relpath(ROOT["current"], ROOT["code"])  # name under code/
    tq = f"$R/{ROOT['queue']}/{proto.QUEUE['tasks']}"
    mf, fm = f"$R/{ROOT['machine']}", f"$R/{ROOT['format']}"
    cmd = (f"set -e; R={r}; mkdir -p {' '.join('$R/' + d for d in proto.MKDIRS)}; "
           f"exec 9> $R/{ROOT['deploy_lock']}; flock -w 300 9; "
           # The empty queue is the commit point. Never relabel a pre-existing (possibly older) queue or stamp.
           f"if [ ! -e {tq} ]; then "
           f"[ -e {fm} ] || {{ echo {proto.FORMAT} > {fm}.tmp.$$; mv -f {fm}.tmp.$$ {fm}; }}; "
           f": > {tq}.tmp.$$; mv -f {tq}.tmp.$$ {tq}; fi; "
           f"echo {shlex.quote(name)} > {mf}.tmp.$$; mv -f {mf}.tmp.$$ {mf}; cd $R/{ROOT['code']}; "
           "find . -maxdepth 1 -name '*.tmp.*' -mtime +0 -exec rm -rf {} + || true; "  # left by earlier interrupted deploys (nobody else pushes under the lock)
           f"t={b}.tmp.$$; rm -rf $t $t.tar; cat > $t.tar; "
           f"if [ \"$(sha256sum < $t.tar | cut -d' ' -f1)\" != {sha} ]; then rm -f $t.tar; echo 'bundle transfer incomplete' >&2; exit 3; fi; "
           f"if [ ! -d {b} ]; then mkdir $t; tar -xf $t.tar -C $t; mv -T $t {b}; fi; rm -f $t.tar; "
           f"touch {b}; ln -sfn {b} {cur}.tmp.$$; mv -T {cur}.tmp.$$ {cur}")
    if claims is not None:
        floor = int(min([time.time() - proto.CODE_KEEP_S] + [c - proto.CODE_CLAIM_SLACK for c in claims]))
        cmd += (f"; ls -1t | grep -vx {cur} | grep -v '\\.tmp' | tail -n +{proto.CODE_KEEP + 1} | "
                f"while read -r d; do if [ \"$d\" != {b} ] && [ \"$(stat -c %Y \"$d\")\" -lt {floor} ]; then rm -rf \"$d\"; fi; done")
    r2 = subprocess.run(RM.site_argv(name, cmd, 600), input=tar, capture_output=True, timeout=600)
    if r2.returncode:
        raise RuntimeError(f"could not push bundle {bid} to {RM.conf(name)['label']}: {RM.err_tail(r2.stderr.decode(errors='replace'))}")


BUNDLE_REF = "origin/main"  # commit to build bundles from (pinned in tests; pushing main elsewhere does not change it)


def bundle_key(commit, core, config=None):
    """Include both the rules and the site files that come from outside git."""
    if config is None:
        config = RB.config_files(commit)
    resolved = getattr(config, "rules", None)
    rules = hashlib.sha256(repr(RB.rules(commit) if resolved is None else resolved).encode()).hexdigest()[:12]
    return f"{commit}:{core}:{rules}:{RB.bundle_id(config)}"


def wanted_bundle():
    """The bundle every executor should use (the same everywhere) → (name, path on the hub): built from BUNDLE_REF in the
    project repo and RB.CORE_REF in the core repo. When the key (bundle_key) is unchanged and the bundle still exists, reuse
    the recorded one (bundle_for in relay's bookkeeping) instead of rebuilding."""
    commit = RB.project_ref(BUNDLE_REF)
    core = subprocess.run(["git", "-C", cfg.CORE, "rev-parse", RB.CORE_REF], capture_output=True, text=True).stdout.strip()
    config = RB.config_files(commit)
    key = bundle_key(commit, core, config)
    had = ST.load_state("bundle_for").get("bundle_for") or {}
    bid = had.get(key)
    path = os.path.join(os.path.expanduser(RB.OUT), bid) if bid else None
    if not path or not os.path.isdir(path):
        bid, path = RB.build(commit, core=core or RB.CORE_REF, config=config)
        new = {} if bid in had.values() else dict(bundle_since=time.time())  # the code changed: failed transfers get fresh tries (again)
        ST.update_state(lambda x: x.update(bundle_for={key: bid}, **new), "bundle_for", "bundle_since")
    return bid, path


def bundle(name, have=None, claims=None, wanted=None):
    """Push the wanted bundle when it differs from remote current (claims as in deploy) → message (None when unchanged)."""
    bid, path = (wanted or wanted_bundle)()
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
def running(job):
    return job is not None and job["state"] == "running"


def transfer_failure(op, job, name, label, key, kept):
    doing = op.failure.format(key=key, label=label)
    how = "stopped by hand" if job["state"] == "stopped" else f"exit {job['rc']}"
    return alert(f"{doing} failed ({M.hub()} job {job['id']}, {how}); {kept}. Its output: taskq jobs log {job['id']};"
                 f" taskq retry {key} runs it again next pass", machine=name, step=op.op, job=job["id"], rc=job["rc"])


def plan(s, name, rs, st, now=None):
    """→ (actions, stuck {problem id: text}). rs: remote state (None = unreachable); st: load_state().
    An action is dict(op=beat|release|stage|restage|fetch|drop|rstop|rresume|rnice|forget|failtail|drain, key, ...);
    failtail copies a failure record over there into the hub queue (taskq show) and logs it; drain (key: the machine) drains it
    automatically (auto_drain)."""
    now = now or time.time()
    mtq = s.get("taskq", {}).get(taskq.queue_host())
    L, keys = RM.conf(name)["label"], ST.keys_of(st, name)
    mine = [t for t in (mtq or {}).get("tasks", []) if t.get("worker") == name]
    acts, stuck = [], {}
    if not mtq or not mtq.get("enabled") or mtq.get("unreadable_rows"):
        return [], {}
    if rs is None or (rs.get("taskq") or {}).get("unreadable_rows"):
        acts = [dict(op="beat", key=t["key"]) for t in mine if t["state"] != "done"]
        last = (st.get("last_ok") or {}).get(name, 0)
        if acts and now - last > proto.SITE_FRESH:
            reason = s.get("status_errors", {}).get(name, "executor queue is incomplete" if rs else "status unavailable")
            stuck[alert_id("site", name, "down")] = alert(
                f"cannot read {L}'s status{f' for {(now - last) / 3600:.1f} h' if last else ''} ({reason})."
                f" Progress is unknown for {len(acts)} claimed tasks", reason=reason,
                hours=round((now - last) / 3600, 1) if last else None, tasks=len(acts))
        return acts, stuck
    rt = {t["key"]: t for t in rs["taskq"]["tasks"]}
    view = site_view(name, rs, st)  # half-done is judged on these entries (they carry ran), never on raw rs["tasks"]
    owned, refused = set(), RT.refused(st, name)
    mt = {t["key"]: t for t in mtq["tasks"]}
    history = History((s.get("jobs") or {}).get(M.hub()) or (), mt, name, st.get("bundle_since") or 0)

    def complaint(op, job, key, kept="claim kept"):
        stuck[alert_id(op.alert, key)] = transfer_failure(op, job, name, L, key, kept)

    def transfer(op, key, since, kept="claim kept"):
        phase, job = history.status(op, key, since, now)
        if phase is Phase.STUCK:
            complaint(op, job, key, kept)
        return phase, job

    def act(op, key, **data):
        return dict(op=op, key=key, **data)

    def fetched(steps, key, since, kept):
        phase, job = transfer(FETCH, key, since, kept)
        if phase is Phase.START:
            steps.append(act(FETCH.op, key))
        elif phase is Phase.DONE:
            return job
        return None

    def late(key, ft):
        if now - ft["ended"] > proto.FETCH_LATE:
            stuck[alert_id("relayfetch", key)] = alert(f"{key} on {L} was fetched successfully ({M.hub()} job {ft['id']}), but {M.hub()} still does not see it as done;"
                                                       f" check the result dir on {M.hub()}", machine=name, step="late", job=ft["id"])

    def placed_done(t, k, since, steps):
        """Only the store's done marker authorizes dropping the remote results."""
        key = t["key"]
        ft = history.last(FETCH, key, since)
        beat = act("beat", key)
        if running(ft):
            return [beat]
        token = t.get("claim_token")
        receipt = k.get("fetch_status") if token and k and k.get("claim_token") == token else None
        if receipt != "confirmed" and (failed(ft) or receipt == "pending"):
            # A visible marker without publication acknowledgement only protects
            # the remote result. Recheck exactly this placement on ordinary retry.
            if token and k and k.get("claim_token") == token:
                phase, _ = history.status(FETCH, key, since, now)
                if phase in (Phase.START, Phase.DONE):
                    return [beat, act(FETCH.op, key)]
                if phase is Phase.WAIT:
                    return [beat]
            if failed(ft):
                complaint(FETCH, ft, key)
            return [beat]
        if k:
            steps.append(act("drop", key))
        return [act("release", key, why=f"done, it is on {M.hub()}")]

    def assigned(t, key, k, a, steps):
        since, tstate = t.get("since") or 0, t["state"]
        beat = act("beat", key)
        asked = False
        if a:
            ast = a["state"]
            if t.get("claim_token") != k.get("claim_token") or k.get("accepted") is False:
                if ((ast == "stopped" or t.get("claim_token") == k.get("claim_token")
                     and ast in ("free", "stale", "input")) and tstate not in ("stopped", "done")):
                    refusal = refused.get(key) or {}
                    if refusal and refusal.get("bundle") == rs.get("bundle"):
                        return [beat]
                    if transfer(STAGE, key, since)[0] in (Phase.START, Phase.DONE):
                        steps.append(act(STAGE.op, key, nice=t["nice"]))
                    return [beat]
                stuck[alert_id("site", name, "orphan", key)] = alert(
                    f"{key} on {L} is not confirmed for this assignment; keeping its results there", state=ast)
                return [beat]
            at = taskq.fail_time(a.get("fail_tail")) if ast == proto.S_FAILED else None
            asked = at is not None and events.retried(key, name, at)
            if newer_tail(a.get("fail_tail"), t.get("fail_tail")) and not asked:
                steps.append(act("failtail", key, tail=dict(a["fail_tail"], machine=name), group=fail_group(t)))
        else:
            ast = None
        if tstate == "done":
            return placed_done(t, k, since, steps)
        if not a and k and k.get("dropped") and k.get("claim_token") in (None, t.get("claim_token")):
            return [act("drop", key, gone=True), act("release", key, why="remote task already removed")]
        if not a and k and (token := t.get("claim_token")) and k.get("claim_token") == k.get("drop_pending") == token:
            if running(history.last(STAGE, key, since)):
                return [beat]
            return [beat, act("drop", key, gone=True), act("release", key, why="confirming prior remote removal")]
        # Keep partial output acknowledgements separate from successful publication.
        # A failed step retains its original claim; never let a retry race the pull.
        mounted = ((k or {}).get("params") or {}).get("mounted")
        if mounted and ast in ("failed", "stopped") and any(m["mode"] == "rw" for m in mounted["mounts"]):
            if a.get("worker"):
                return [beat]
            generation = at if at is not None else a.get("note") or a.get("added", since)
            sync = f"{ast}-{generation}"
            if k.get("synced_failure") != sync:
                phase, job = history.status(FETCH, key, since, now, sync)
                steps.append(beat)
                if phase in (Phase.START, Phase.DONE):
                    steps.append(act(FETCH.op, key, partial=sync))
                elif phase is Phase.STUCK:
                    complaint(FETCH, job, key)
                return steps
        if tstate == "stopped" and ast != "done":
            if a and ast != "stopped":
                return [beat, act("rstop", key)]
            if (not a and running(history.last(STAGE, key, since))) or (a and a.get("worker")):
                return [beat]
            if not a and k and k.get("claim_token") == t.get("claim_token"):
                return [beat, act("abandon", key, token=k.get("claim_token"), staged=k.get("staged")), act("release", key, why="stopped before queueing")]
            return [act("release", key, why="stopped (taskq.py stop)" + ("; remote results kept" if a else ""))]
        if a is None:
            why = None
            rf = refused.get(key)
            if rf and rf.get("bundle") == rs.get("bundle"):
                why = f"the {L} queue refused its spec ({rf.get('err')}); handed back until {L} switches bundles"
            elif transfer(STAGE, key, since)[0] in (Phase.START, Phase.DONE):
                why = ws_waits([t], mtq, st, [k for k, x in rt.items() if x["state"] in (proto.S_FAILED, proto.S_BAD)]).get(key)
                if not why and not in_use_by(st, name, key, keys, rt):
                    return [beat, act(STAGE.op, key, nice=t["nice"])]
            if why:
                return ([act("drop", key, gone=True)] if key in keys else []) + [act("release", key, why=why)]
            return [beat]

        steps.append(beat)
        if ast not in ("done", "failed", "bad") and a.get("nice") is not None and a["nice"] != t["nice"]:
            steps.append(act("rnice", key, nice=t["nice"]))
        if ast == "done" and not proto.worker_holds(a, now):
            ft = fetched(steps, key, since, "claim kept")
            if ft:
                late(key, ft)
        elif ast == "stopped":
            steps.append(act("rresume", key))
        elif ast == "input" and transfer(RESTAGE, key, a.get("input_since") or since)[0] in (Phase.START, Phase.DONE):
            steps.append(act(RESTAGE.op, key))
        elif ast == proto.S_BAD:
            steps[-1] = act("drop", key)
            return [act("release", key, why=f"the {L} queue cannot read its spec ({a.get('note')}); handed back to be sent again")]
        elif ast == "failed":
            if asked:
                steps.append(act("forget", key, why="taskq retry", asked=True))
            else:
                failed_remote(t, a, key, steps)
        return []

    def failed_remote(t, a, key, steps):
        ft = a.get("fail_tail") or {}
        why, cls, done = taskq.tail_reason(ft), proto.fail_class(ft), events.retries(key, name, now, added=t.get("added"))
        due = taskq.retry_due(ft, done)
        if due is not None and now >= due:
            steps.append(act("forget", key, why=f"failed on {L} ({cls}); retry {len(done) + 1} of {len(proto.RETRY_WAITS)}"))
        elif due is None:
            stuck[alert_id("site", name, "fail", key)] = alert(
                f"{key} ({a['key']}) failed on {L} ({cls})" + (f" after {len(done)} automatic retries" if done else "") + "; claim kept."
                + (f" {'Reason' if why == taskq.tail_reason(dict(why=ft.get('why'))) else 'Last log line'}: {why}." if why else "")
                + f" taskq show {key} has the end of its log; once fixed: taskq retry {key}; to run it elsewhere: taskq move {key} --to <executor>",
                state="failed", progress=bool(refill.site_progress(view.get(key))), failures=a.get("failures"), why=why or None, cls=cls,
                retries=len(done))

    def orphan(a, key, k, m, steps):
        ast = a["state"]
        if k is None:
            stuck[alert_id("site", name, "orphan", key)] = alert(f"cannot map {key} in the {L} queue to a task (no placement record on the hub)", unknown=True, state=ast)
        elif ast in ("claimed", "busy") or ast == "done" and (m or {}).get("claim_token") and m["state"] != "done":
            stuck[alert_id("site", name, "orphan", key)] = alert(f"{L} has {key}, but the hub queue does not have it claimed there; compare the hub queue and the {L} queue",
                                                                 unknown=False, state=ast, assigned=(m or {}).get("worker"))
        elif ast == "done" and not (m and m["state"] == "done"):
            if not proto.worker_holds(a, now):
                placement = ST.placement_id(name, key, k)
                if not placement:
                    stuck[alert_id("site", name, "orphan", key)] = alert(f"{key} on {L} has no verifiable placement; retaining its results")
                    return
                receipt = k.get("orphan_receipt") or {}
                confirmed = receipt.get("placement") == placement and bool(receipt.get("proof"))
                phase, job = history.status(FETCH, key, k["staged"], now, placement)
                if phase is Phase.WAIT:
                    return
                if confirmed and m is None:
                    steps.append(act("drop", key, placement=(k.get("claim_token"), k["staged"])))
                elif confirmed and job is not None and phase is Phase.DONE:
                    late(key, job)
                elif not confirmed and phase in (Phase.START, Phase.DONE):
                    steps.append(act(FETCH.op, key, placement_id=placement))
                elif phase is Phase.STUCK:
                    complaint(FETCH, job, key, f"its results stay on {L}")
        elif ast == "done" and (receipt := k.get("orphan_receipt")) and not receipt.get("proof"):
            stuck[alert_id("site", name, "orphan", key)] = alert(
                f"{key} on {L} has a pending receipt but a newer queue state; retaining its results")
        elif m is None or m["state"] == "done" or m.get("worker") and m["worker"] != name:
            steps.append(act("drop", key))
        elif ast != "stopped":
            steps.append(act("rstop", key))
        elif m["state"] != proto.S_STOPPED and not m.get("worker") and not refill.site_progress(view.get(key)):
            steps.append(act("drop", key))

    for t in mine:
        key, steps = t["key"], []
        try:
            k = keys.get(key)
            a = rt.get(key) if k else None
            if a:
                owned.add(key)
            tail = assigned(t, key, k, a, steps)
            acts.extend(steps + tail)
        except Exception as e:  # noqa: BLE001
            acts.append(act("beat", key))
            error = f"{type(e).__name__}: {e}"[:300]
            msg = f"{key} on {L}: planning it failed ({error}"[:300]
            stuck[alert_id("site", name, "error", key)] = alert(msg + "); its claim is kept, the other tasks go on", key=key, error=error)
    for a in rs["taskq"]["tasks"]:
        key, steps = a.get("key"), []
        if key not in owned:
            try:
                orphan(a, a["key"], keys.get(key), mt.get(key), steps)
                acts.extend(steps)
            except Exception as e:  # noqa: BLE001
                error = f"{type(e).__name__}: {e}"[:300]
                msg = f"{key} in the {L} queue: planning it failed ({error}"[:300]
                stuck[alert_id("site", name, "error", key)] = alert(msg + "); the other tasks go on", key=key, error=error)
    mk = {t["key"] for t in mine}
    for real, k in keys.items():  # remote task dropped but paths left (drop_remote recorded dropped): remove them again
        if real in mk or real in rt:
            continue
        if k.get("dropped"):
            acts.append(dict(op="drop", key=real, gone=True))
        elif k.get("claim_token") and k.get("staged") and real not in history.staging:
            # A claim may have gone away after placement but before remote add.
            acts.append(dict(op="abandon", key=real, token=k["claim_token"], staged=k["staged"]))
    bad = auto_drain(name, now, {x["key"]: dict(cls=proto.fail_class(x["tail"]), group=x.get("group"),
                                               occurred=taskq.failure_epoch(x["tail"]))
                                 for x in acts if x["op"] == "failtail"})
    if bad:
        acts.append(dict(op="drain", key=name, why=f"{len(bad)} different tasks failed here within {proto.hours(proto.DRAIN_WINDOW)}: "
                                                   + ", ".join(bad[:5]) + (", ..." if len(bad) > 5 else "")))
    d = dict(why=acts[-1]["why"], by=proto.DRAIN_BY) if bad else switches.get("drain", name, now) or {}
    if d.get("by") == proto.DRAIN_BY:
        stuck[alert_id("site", name, "drained")] = alert(f"{L} was drained automatically ({d['why']}): running tasks finish, nothing new goes"
                                                         f" there, idle workers wait for it to clear up to their idle limit. Check the machine (disk, GPU, env); once fixed: taskq drain {name} --clear",
                                                         machine=name, why=d["why"])
    return acts, stuck


def ws_waits(tasks, mtq, st, failed=()):
    """Workspace steps among tasks that wait for another workspace (pipeline after, links into it: ws.wait_reasons) → {key: why}."""
    keys = [t["key"] for t in tasks if t.get("recipe") == proto.WS_RECIPE]
    if not keys:
        return {}
    return ws.wait_reasons(keys, (mtq or {}).get("tasks") or [], {k for recs in (st.get("keys") or {}).values() for k in recs}, failed)


def in_use_by(st, name, key, keys, rt):
    """Unfinished tasks on name whose inputs key's staging would replace (relay_transfer.hold) → their keys; [] when nothing holds it."""
    h = RT.holds(st, name).get(key) or {}
    return [b for b in h.get("by") or [] if b in keys and (rt.get(b) or {}).get("state") not in (None, "done")]


def auto_drain(name, now, new=None):
    """Tasks that failed on name within proto.DRAIN_WINDOW since its drain last changed, with new (failing this pass: {key: dict(cls,
    group)}), leaving out classes in proto.DRAIN_SKIP, one per group -> sorted keys once they reach proto.DRAIN_FAILS and name is not
    drained already, else []."""
    if switches.get("drain", name, now):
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
    """A hub queue task -> what its failures count as for auto_drain: its workspace dir, else its experiment, else its key."""
    w = ws.parse_key(t["key"])
    return w[0] if w else f"exp:{t['exp']}" if t.get("exp") else t["key"]


def site_for(name, rs, st, mtq, ws=None, states=None, drains=None):
    """This machine's room this pass → refill.Site (ws: envs.ws_view there).
    Reserved tasks (claimed but not started: staging, queued over there, or stopped and about to resume) count against the machine's ready per worker
    kind; reserve out_gb for the outputs of every remote task (queued, running, done but not fetched, plus claimed but not yet
    staged) less what each has already written. A kind drained there (the machine, or every worker of that
    kind) takes no task."""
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
        placement = keys.get(t["key"], {})
        return (a is not None and placement.get("claim_token") == t.get("claim_token")
                and placement.get("accepted") is not False and a["state"] == proto.S_FREE
                and not a.get("worker") and not refill.site_progress(view.get(t["key"])))
    have, mine = {k: 0 for k in kinds}, []
    for t in mtq.get("tasks", []):
        if t.get("worker") == name and t["state"] not in ("done", "stopped") and waiting(t):
            k = refill.kind_of(spec[t["key"]])
            have[k] = have.get(k, 0) + 1
            mine.append(t)
    on = set(rt) | {t["key"] for t in mine if remote(t) is None}
    used = rs.get("out_by_task") or {}
    reserved = {k: max(0, refill.out_gb(spec.get(k) or {}) - used.get(k, 0) / 1e9) for k in on}
    root_gb = rs.get("free", 0) / 1e9
    rootk = (c["ssh"], rs.get("dev"))  # machines on the same disk share one deduction
    idle_by = {k: [dict(key=t["key"], nice=t["nice"], out=reserved[t["key"]])
                   for t in sorted((t for t in mine if refill.kind_of(spec[t["key"]]) == k and idle(t)), key=lambda t: (-t["nice"], -t["order"]))]
               for k in kinds}
    refused = RT.refused(st, name)

    def block(key, sp):
        rf = refused.get(key)
        if rf and rf.get("bundle") == rs.get("bundle"):
            return f"its queue refused this spec with the bundle {rf['bundle']} ({rf.get('err')}); waits for its next bundle"
        return None
    if drains is None:
        drains = {r["target"]: r for r in switches.rows() if r["name"] == "drain"}
    drained = {w["name"]: switches.why(d) for w in M.workers(name) if (d := drains.get(f"{name}/{w['name']}") or drains.get(name))}
    if states is None:
        states = EV.site_states(name, rs)
    envs = M.ready_envs(name, states) | {k for k, d in (ws or {}).items() if d["state"] == proto.ENV_STATE["ok"]}
    ready_inputs = {p for k in keys.values() if k.get("accepted") is not False for p in k.get("inputs") or []}
    pending = {p for t in mine if remote(t) is None or keys.get(t["key"], {}).get("accepted") is False
               for p in spec[t["key"]].get("inputs") or ()} - ready_inputs
    site = refill.Site(name, {k: R.ready(name) - have[k] for k in kinds}, ready_inputs,
                       envs, (rootk, root_gb), c["budget"][1], block=block, idle=idle_by, busy=bool(on), reserved=sum(reserved.values()),
                       drained=drained, ws=ws, pending_inputs=pending)
    return site


def held_all(ctxs):
    """Half-done tasks on each executor → {key: [executors]} (refill.holders), with what was read this pass."""
    return refill.holders({n: site_view(n, c["rs"], c["st"]) for n, c in ctxs.items() if c.get("rs") is not None})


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
    held = held_all(ctxs)
    st = ST.load_state("keys")
    waiting = {k for recs in (st.get("keys") or {}).values() for k, rec in recs.items() if rec.get("dropped")}
    remote = [a for c in ctxs.values() if c.get("rs") for a in c["rs"]["taskq"]["tasks"]]
    now = time.time()
    waiting.update(a["key"] for a in remote if a["state"] in (proto.S_CLAIMED, proto.S_BUSY) or a["state"] == proto.S_DONE and proto.worker_holds(a, now))
    waiting.update(a["key"] for c in ctxs.values() for a in c.get("acts", ()) if a["op"] in ("drop", "fetch"))
    waiting.update(j["key"] for j in (s.get("jobs") or {}).get(M.hub()) or () if j.get("step") == "relay_fetch" and running(j))
    waits = {t["key"]: "waiting for the previous copy to be fetched or removed" for t in tasks if t["key"] in waiting}
    ws_tasks = [t for t in tasks if t["key"] not in waiting and t.get("recipe") == proto.WS_RECIPE]
    ws_tasks.sort(key=lambda t: refill.priority(t, held))
    waits.update(ws_waits(ws_tasks, mtq, st, {a["key"] for a in remote if a["state"] in (proto.S_FAILED, proto.S_BAD)}))
    tasks = [t for t in tasks if t["key"] not in waits]
    sites, why = {}, {}
    for n, c in ctxs.items():
        if c.get("rs") is None:
            why[n] = s.get("status_errors", {}).get(n, "status unavailable")
            continue
        drain = next((a for a in c.get("acts", ()) if a["op"] == "drain"), None)
        if drain:
            why[n] = drain["why"]
            continue
        sites[n] = site_for(n, c["rs"], c["st"], mtq, c.get("ws"), c.get("envs"), c.get("drains"))
    need = {p for t in tasks for p in t["spec"].get("inputs") or [] if any(p not in x.ready for x in sites.values())}
    if tasks:
        need.update(p for site in sites.values() for p in site.pending_inputs)
    try:
        sizes = refill.data_sizes(need, lambda pats: RM.store_op("probe", dict(pats=pats, size=True)))
    except RuntimeError as e:
        stuck[alert_id("relay", "store")] = f"cannot measure inputs to transfer on the store ({e}); assigning nothing this pass"
        return {}, {n: "cannot measure inputs on the store" for n in ctxs}
    import intents
    res = refill.choose(tasks, sites, held, sizes, only=intents.only())
    if placed is not None:
        placed.update(keys=res["why"] | waits, by_site=res["by_site"], waits=waits, blocked=res["blocked"])
    bad.update(res["errors"])
    for k, e in bad.items():
        stuck[alert_id("relaytask", k)] = alert(f"{k} cannot be sent to an executor ({e}); the other tasks are assigned as usual", key=k, error=e)
    for k, reason in res["blocked"].items():
        places = [m for m, _ in res["by_site"][k]]
        if reason == "skipped":
            stuck[alert_id("tqblocked", k)] = alert(f"{k}: {res['why'][k]}, so it will not start; check why each released it (taskq show {k}), then taskq retry {k}", key=k, places=places)
        elif reason == "noroom":
            stuck[alert_id("tqroom", k)] = alert(f"{k}: no executor it can go to has room ({res['why'][k]}); free space or lower this step's out_gb", after=60, key=k, places=places)
    out = {}
    back, st_ = stranded(s, ctxs)
    stuck.update(st_)
    for n, site in sites.items():
        ops = back.get(n, [])
        for w, t in site.swaps:
            ops += [dict(op="drop", key=w["key"]),
                    dict(op="release", key=w["key"], why=f"yielded to higher-priority {t['key']} (nice {t['nice']} < {w['nice']})")]
        swaps = {t["key"]: w["key"] for w, t in site.swaps}
        ops += [dict(op="take", key=t["key"], nice=t["nice"], after_drop=swaps.get(t["key"])) for t in site.take]
        if site.builds:
            ops.append(dict(op="envbuild", key=" ".join(sorted(site.builds)), envs=sorted(site.builds)))
        out[n] = ops
        if not out[n]:
            mine = sorted({r for pairs in res["by_site"].values() for m, r in pairs if m == n})
            why[n] = (", ".join(mine[:3]) or ", ".join(f"{w} drained ({why_})" for w, why_ in site.drained.items())
                      or "no task in the queue can go to it")
    return out, why


def stranded(s, ctxs, now=None):
    """Tasks claimed for an executor where no worker can run them (every worker of their kind drained with no end time, none of
    their kind, or the executor paused with no end time) for proto.STRANDED_WAIT -> ({executor: [drop, release]} for those that
    wait there unclaimed with no progress, {problem id: alert} for half-done ones and for those on a paused executor (its state
    cannot be read and its workers may still run them)). Not yet staged, or with other actions this pass: left for a later pass."""
    now = now or time.time()
    mtq = s.get("taskq", {}).get(taskq.queue_host()) or {}
    back, stuck = {}, {}
    for n in M.executors():
        mine = [t for t in mtq.get("tasks", []) if t.get("worker") == n and t["state"] in (proto.S_CLAIMED, proto.S_BUSY) and t.get("spec")]
        if not mine:
            continue
        L, p = RM.conf(n)["label"], switches.get("pause", n, now)
        if p:
            for t in mine if not p.get("until") else []:
                h = (now - max(t.get("since") or 0, p["t"])) / 3600
                if h * 3600 >= proto.STRANDED_WAIT:
                    stuck[alert_id("site", n, "stranded", t["key"])] = alert(
                        f"{t['key']} waits on {L}, paused for {h:.0f} h ({switches.why(p)}): the hub cannot see it, move it or hand it back"
                        f" until the pause is cleared (taskq pause {n} --clear)",
                        machine=n, key=t["key"], hours=round(h, 1), paused=True)
            continue
        c = ctxs.get(n) or {}
        if c.get("rs") is None:
            continue
        rt = {a["key"]: a for a in c["rs"]["taskq"]["tasks"]}
        keys, view = ST.keys_of(c["st"], n), site_view(n, c["rs"], c["st"])
        busy = {a["key"] for a in c.get("acts") or [] if a["op"] != "beat"}
        for t in mine:
            key = t["key"]
            a = rt.get(key) if key in keys else None
            if (a is None or key in busy or a["state"] not in proto.UNCLAIMED or proto.worker_holds(a, now)
                    or keys[key].get("claim_token") != t.get("claim_token") or keys[key].get("accepted") is False):
                continue
            k = refill.kind_of(t["spec"])
            ws_, short = refill.eligible(n, t["spec"])
            _, limits = refill.destinations(t["spec"])
            limit_why = refill.long_why(t["spec"], {n: limits[n]}) if n in limits else ""
            rows = switches.drain_rows(n, ws_, now) if ws_ and not limit_why else []
            if ws_ and not limit_why and (not rows or any(r.get("until") for r in rows)):
                continue
            h = (now - max([t.get("since") or 0] + [r["t"] for r in rows])) / 3600
            if h * 3600 < proto.STRANDED_WAIT:
                continue
            why = limit_why or (f"{L}: {short}" if short else f"{L} has no {k} worker")
            if rows:
                why = f"every {k} worker on {L} drained for {h:.0f} h ({switches.why(rows[0])})"
            try:
                half = refill.site_progress(view.get(key)) or refill.progress(s, key)
            except Exception:  # noqa: BLE001
                half = True
            if not half:
                back.setdefault(n, []).extend([dict(op="drop", key=key), dict(op="release", key=key, why=f"{why}; handed back to the hub queue")])
                continue
            try:
                opts, _ = refill.destinations(t["spec"])
                to = [x for x in opts if x != n and refill.eligible(x, t["spec"])[0]]
            except Exception:  # noqa: BLE001
                to = []
            stuck[alert_id("site", n, "stranded", key)] = alert(
                f"{key} is half-done on {L} and cannot go on there: {why}. " + (f"Clear the drain (taskq drain {rows[0]['target']} --clear) or start" if rows else "Start")
                + f" it over elsewhere (taskq move {key} --to {to[0] if to else '<executor>'} --restart"
                + (f"; it can also go to {', '.join(to[1:])})" if to[1:] else ")"), machine=n, key=key, kind=k,
                hours=round(h, 1), drained=[r["target"] for r in rows], to=to)
    return back, stuck


def topup(name, rs, run=None):
    """→ (workers to start, why none, {problem id: alert} for previous workers that failed), decided by the machine's executor
    type's plan, the one place that decides how many (sites/executors.py; resident.resident_plan: each worker in the table,
    slurm.slurm_plan: the QOS quotas); none on a drained machine (taskq drain). run: fn(name, command) → (exit code, output,
    error), replaced in tests."""
    d = switches.machine_drained(name, [w["name"] for w in M.workers(name)])
    if d:
        return [], f"drained ({switches.why(d)})", {}
    return EX.of(name).plan(name, rs, lambda c: (lambda r: (r[0], r[1] + r[2]))((run or RM.rsh)(name, c)))


def newer_tail(remote, hub):
    """Is the executor's failure tail one the hub queue does not have yet (another time or job)?"""
    if not isinstance(remote, dict) or not isinstance(remote.get("lines"), list):
        return False
    if not isinstance(hub, dict):
        return True
    rt, ht = (taskq.failure_epoch(r) for r in (remote, hub))
    if rt is not None and ht is not None:
        return (rt, remote.get("job")) != (ht, hub.get("job"))
    return (remote.get("time"), remote.get("job")) != (hub.get("time"), hub.get("job"))


class _SiteUnconfirmed(RuntimeError):
    """A remote queue edit has an unknown result; do not issue further edits this pass."""


def execute(name, acts, s, run_add=None, stuck=None, unavailable=None):
    """Run actions → [messages]. A failing step is reported in the messages and later ones still run. Failing to start a hub job
    (stage, fetch) goes to stuck; the next pass retries and the alert disappears once it succeeds."""
    L, msgs = RM.conf(name)["label"], []
    stuck = {} if stuck is None else stuck
    raw_add = run_add or refill.add

    rows = {t["key"]: t for t in (s.get("taskq", {}).get(taskq.queue_host()) or {}).get("tasks", [])}
    tokens = {k: t["claim_token"] for k, t in rows.items() if t.get("worker") == name and t.get("claim_token")}

    def add(op, k, args, lab, placement=None, partial=None):
        step = op.step
        meta = {}
        if token := tokens.get(k):
            meta["claim_token"] = token
            args += " --token " + shlex.quote(token)
        if partial:
            meta["placement"] = partial
            args += " --partial " + shlex.quote(partial)
        if placement:
            meta["placement"] = placement
            args += " --placement " + shlex.quote(placement)
        cmd = f"python3 -u {shlex.quote(cfg.local('queue', 'relay.py'))} {args}"
        try:
            return f"{M.hub()} job {raw_add(step, k, cmd, name, lab, **meta)}"
        except jobs.Busy:
            return "it was running already"
        except Exception as e:  # noqa: BLE001
            doing = "staging" if op.verb == "stage" else op.verb
            stuck[alert_id("relayadd", name, step, k)] = alert(f"{k} for {L}: could not start the {doing} job on {M.hub()} ({RM.err_tail(str(e), 200)}); will retry next pass",
                                                                machine=name, step=step, key=k)
            raise

    def master(args):
        r = taskq.run(args)
        return r[0], r[1] + r[2]

    def remote_edit(args):
        r = RM.rtq(name, args)
        if r is None:
            raise _SiteUnconfirmed("executor did not confirm the queue edit")
        return r

    busy = {a["key"] for a in acts if a["op"] != "beat"}
    beats = [a["key"] for a in acts if a["op"] == "beat" and a["key"] in busy and a["key"] not in tokens]  # legacy claims
    lost = set()  # no longer assigned to it in the hub queue (released or reassigned elsewhere): do not touch these this pass
    if beats:
        rc, out, err = taskq.run(["beat", "--strict", "--worker", name, "--"] + beats)
        if rc == proto.EXIT["lost"]:
            lost = set(out.split()) & set(beats)
            msgs.append(f"{L} no longer holds the claim on: {', '.join(sorted(lost))}; leaving them alone this pass")
        elif rc:
            lost.update(beats)
            msgs.append(f"could not renew the claim for {L} ({RM.err_tail(out + err, 150)})")
    kept = set()  # failed remote removals: releasing could run the same task in two places
    for a in acts:
        k, op = a["key"], a["op"]
        if op == "beat" or k in lost or (prior := a.get("after_drop")) in kept or prior in lost:
            continue
        try:
            token = tokens.get(k)
            RT.check_claim(name, k, token)
            if op == "release" and k in kept:
                msgs.append(f"{k} was not removed from {L}; not releasing yet")
            elif op == "release":
                guard = f" --token {shlex.quote(token)}" if token else ""
                r = master(f"release --worker {name}{guard} -- {shlex.quote(k)}")
                msgs.append(f"{L} released {k}: {a['why']}" if r and r[0] == 0 else f"{L} failed to release {k}: {RM.queue_error(r)}")
            elif op == "failtail":
                if not taskq.write_fail_tail(k, a["tail"]):
                    msgs.append(f"could not record {k}'s failure on {L} in the hub queue")
                    continue
                why, cls = taskq.tail_reason(a["tail"]), proto.fail_class(a["tail"])
                events.add("relay", f"{k} failed on {L} ({cls})" + (f": {why}" if why else ""), kind=proto.EV_FAILED, key=k, site=name,
                           data=dict(why=why or None, cls=cls, group=a.get("group"), occurred=taskq.failure_epoch(a["tail"])))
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
                r = master(f"take --worker {name} --token {token} -- {shlex.quote(k)}")
                if r is None or r[0]:
                    msgs.append(f"{L} did not claim {k}: {RM.queue_error(r)}")
                    continue
                msgs.append(events.KeyedLine(f"{L} claimed {k} (nice {a['nice']})", k))
                tokens[k] = token
                if k in rows:
                    rows[k].update(worker=name, assigned=name, state="claimed", claim_token=token)
                op = STAGE.op
            if transfer := TRANSFERS.get(op):
                doing = transfer.doing.format(key=k, label=L)
                job = add(transfer, k, transfer.command(name, k, a), doing, a.get("placement_id"), a.get("partial"))
                if a.get("partial"):
                    msgs.append(events.KeyedLine(f"syncing incomplete {k} from {L} ({job})", k))
                    continue
                msgs.append(events.KeyedLine(transfer.started.format(key=k, label=L, doing=doing, job=job), k))
            elif op == "abandon":
                RT.abandon(name, k, a["token"], a["staged"])
                msgs.append(events.KeyedLine(f"retired an unqueued stage of {k} on {L}", k))
            elif op == "drop":
                try:
                    expected = a.get("placement")
                    if expected is not None and token and expected[0] != token:
                        raise RelayError(f"{k}: planned result cleanup is for another assignment")
                    guard = {"expected": expected} if expected is not None else {}
                    err = RT.drop_remote(name, k, gone=a.get("gone"), **guard)
                except RT.PathsLeft as e:  # task already dropped and cannot run again: release as usual, remove paths next pass
                    msgs.append(f"dropped the task for {k} on {L} but not its results ({e}); will retry next pass")
                    continue
                if err:
                    msgs.append(f"failed to drop {k} on {L} ({err})")
                    kept.add(k)
                else:
                    msgs.append(events.KeyedLine(f"dropped the task and results for {k} on {L}", k))
            elif op == "envbuild":
                import envs_cli
                try:
                    jid = raw_add(proto.ENV_BUILD, name, envs_cli.command(name, a["envs"]), name, f"build of {k} on {L}", envs=a["envs"])
                    msgs.append(f"started the build of {k} on {L} for the tasks that need it ({M.hub()} job {jid})")
                except jobs.Busy:
                    msgs.append(f"an env build for {L} is running; {k} waits for it")
            elif op == "forget":
                r = remote_edit(f"forget -- {shlex.quote(k)}")
                if r and r[0] == 0:
                    taskq.ST().drop("failtail", k)
                    msgs.append(f"cleared the failure record of {k} on {L} so it runs again there ({a['why']})")
                    events.add("relay", f"{k} retried on {L}: {a['why']}", kind=None if a.get("asked") else proto.EV_RETRY, key=k, site=name)
                else:
                    msgs.append(f"could not clear the failure record of {k} on {L}: {RM.queue_error(r)}")
            elif op in ("rstop", "rresume", "rnice"):
                if op == "rnice":
                    cmd, ok, bad = f"set-nice --nice {int(a['nice'])}", f"{k} on {L} set to nice {a['nice']}", f"could not change nice for {k} on {L}"
                else:
                    cmd, what = ("stop --why stopped-from-hub-queue", "stopped") if op == "rstop" else ("resume", "resumed")
                    ok, bad = f"{what} {k} on {L}", f"failed to set {k} {what} on {L}"
                r = remote_edit(f"{cmd} -- {shlex.quote(k)}")
                msgs.append(ok if r and r[0] == 0 else f"{bad}: {RM.queue_error(r)}")
        except _SiteUnconfirmed as e:
            if unavailable is not None:
                unavailable.add(name)
            msgs.append(f"{L}: {e}; keeping leases and stopping further actions this pass")
            break
        except Exception as e:  # noqa: BLE001
            msgs.append(f"{op} {k} on {L} failed: {e}")
            if op in ("drop", "abandon"):
                kept.add(k)
    return msgs


def submit(name, subs):
    """Start workers as topup decided (the executor type's start) → (messages, failures {problem id: text})."""
    return EX.of(name).start(name, subs, lambda c: RM.rsh(name, c))


def site_view(name, rs, st):
    """Remote status → {real key: dict(state, worker, runs, final, resumable, debug, since)} (tasks of hubstate.sites; since: when a worker there claimed it)."""
    rt = {t["key"]: t for t in (rs.get("taskq") or {}).get("tasks") or []}
    out = {}
    now = time.time()
    for real, rec in ST.keys_of(st, name).items():
        a = rt.get(real)
        if a:
            f = (rs.get("tasks") or {}).get(real) or {}
            state = proto.S_CLAIMED if a["state"] == proto.S_DONE and proto.worker_holds(a, now) else a["state"]
            out[real] = dict(state=state, worker=a.get("worker"), runs=f.get("runs") or [], final=f.get("final"),
                             resumable=f.get("resumable"), ran=a.get("progress"), debug=f.get("debug") or {}, since=a.get("since"))
            if a.get("claim_confirmed") is False:
                out[real]["claim_confirmed"] = False
            if a.get("idle_since"):
                out[real]["idle_since"] = a["idle_since"]
            if rec.get("claim_token"):
                out[real]["claim_token"] = rec["claim_token"]
    return out


def write_status(name, rs, st):
    out = site_view(name, rs, st)
    mine = {proto.safe(k) for k in out}
    segs = [x for x in rs.get("seglogs") or [] if S.part_key(x.get("name", ""), mine)]
    tails = {k: v for k, v in (rs.get("tails") or {}).items() if k in out}
    # Publish only the worker's display fields. Its command and launch environment are private.
    workers = None if rs.get("jobs") is None else [
        {k: j.get(k) for k in ("id", "name", "state", "started", "ended", "rc")}
        for j in rs["jobs"] if isinstance(j, dict)]
    HS.put_site(name, dict(time=time.time(), label=RM.conf(name)["label"], tasks=out, seglogs=segs, tails=tails,
                           tail_clipped=sorted(k for k in (rs.get("tail_clipped") or ()) if k in out), squeue=rs.get("squeue"),
                           resources=rs.get("resources"), free=rs.get("free"), worker_jobs=workers,
                           environments=rs.get("environments"),
                           bundle=rs.get("bundle"), held={k: r for k, r in RT.refused(st, name).items() if r.get("bundle") == rs.get("bundle")}))


def log(lines, name):
    """Lines about one machine in the event log, with its key in the site field (taskq events --site)."""
    events.lines("relay", lines, site=name)


def env_problem(name, states, ws=None):
    """The spec envs name needs that are not ready (envs.site_states), and the envs
    made from workspace env files whose build failed there (ws: envs.ws_view) → one problem site:<machine>:env naming each with
    its state and the command that builds them (only recorded while every one is building); {} when all are ready."""
    bad = {k: v for k, v in states.items() if v != proto.ENV_STATE["ok"]}
    wb = {k: d for k, d in (ws or {}).items() if d["state"] in (proto.ENV_STATE["failed"], proto.ENV_STATE["nospace"])}
    if not bad and not wb:
        return {}
    how = ([f"taskq site env {name}"] if bad else []) + ([f"taskq site env {name} {' '.join(wb)}"] if wb else [])
    items = [f"{k} ({v})" for k, v in bad.items()] + [f"{k} ({d['why'] or d['state']})" for k, d in wb.items()]
    msg = (f"envs not ready on {RM.conf(name)['label']}: {', '.join(items)}; tasks using them are not sent there. "
           f"Build them: {'; '.join(how)}")
    return {alert_id("site", name, "env"): alert(msg, level="info" if not wb and set(bad.values()) == {proto.ENV_STATE["building"]} else None,
                                                  machine=name, sub="env", envs=dict(bad, **{k: d["state"] for k, d in wb.items()}))}


def nobody(ctq):
    """Tasks in the hub queue assigned to a name that is not an executor (left after a rename or removal) -> {problem id: message}."""
    own = set(M.executors())
    by = {}
    for t in (ctq or {}).get("tasks") or []:
        if t.get("assigned") and t["assigned"] not in own and t["state"] != "done":
            by.setdefault(t["assigned"], []).append(t["key"])
    return {alert_id("feed", "nobody", w): alert(f"{len(ks)} tasks in the hub queue are assigned to {w}, but {w} is not an executor and nobody will run them ({ks[0]}...); "
                                                 f"release them: taskq worker release --worker {w} <key>...",
                                                 worker=w, n=len(ks), keys=ks) for w, ks in by.items()}


def run_all(s, dry=False, times=None):
    """Called by health.py → (messages, stuck {problem id: text}). Drain workers outside their window (switches.window_drains),
    read and prepare each executor (prepare), assign unclaimed hub tasks to them in one go (assign), then act per machine (finish).
    times: a dict that gets each part's seconds (prepare:<machine>, assign, finish:<machine>). Executors get their bundle in prepare;
    the store and other code_only machines got theirs at the start of the pass (update_code). s["unread"]: the executors whose status
    this pass could not read."""
    events, stuck, ctxs = [], nobody((s.get("taskq") or {}).get(M.hub())), {}
    times = {} if times is None else times
    t0 = [time.time()]

    def lap(part):
        t = time.time()
        times[part] = round(t - t0[0], 1)
        t0[0] = t
    s["unread"] = [n for n in M.executors() if not M.paused(n)]
    hub_queue = (s.get("taskq") or {}).get(taskq.queue_host()) or {}
    drains = {}
    try:
        events += switches.window_drains(dry, planned=drains)
    except Exception as e:  # noqa: BLE001
        stuck[alert_id("relay", "window")] = f"worker windows not applied: {type(e).__name__}: {e}"[:300]
    ready = s["ok"].get(M.hub()) and hub_queue and not hub_queue.get("unreadable_rows")
    wanted = cache(wanted_bundle)  # resolve one revision per pass, only if an executor is reachable
    for name in s["unread"] if ready else ():
        try:
            ctxs[name] = prepare(s, name, dry, wanted)
            ctxs[name]["drains"] = drains
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("relay", name)] = f"queue/relay.py ({name}) failed: {type(e).__name__}: {e}"[:300]
        lap(f"prepare:{name}")
    s["unread"] = [n for n in s["unread"] if (ctxs.get(n) or {}).get("rs") is None]
    # A failed queue read must not suppress an active stop. This path never
    # assigns work or clears controls based on an unknown executor state.
    for name in s["unread"]:
        try:
            lines, problems = push_switches(name, None, dry)
            events += lines
            stuck.update(problems)
            if lines and not dry:
                log(lines, name)
        except Exception as e:  # noqa: BLE001
            stuck[alert_id("site", name, "switches")] = f"Cannot apply drains on {name} ({type(e).__name__})"
    if not ready:
        return events, stuck
    placed = {}
    try:
        more, why = assign(s, ctxs, stuck, placed)
    except Exception as e:  # noqa: BLE001
        more, why = {}, {n: "assignment failed" for n in ctxs}
        stuck[alert_id("relay", "assign")] = f"queue/relay.py assignment failed: {type(e).__name__}: {e}"[:300]
    if not dry:
        try:
            HS.put_placement(dict(t=time.time(), sites=why, **placed))
        except Exception as e:  # noqa: BLE001
            events.append(f"placement reasons not recorded: {type(e).__name__}: {e}")
    lap("assign")
    if dry:
        events += [f"{k}: {w}; not sent" for k, w in sorted((placed.get("waits") or {}).items())]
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
    and ETA rows read it) -> the labels of the executors read."""
    mtq = s.get("taskq", {}).get(taskq.queue_host()) or {}
    busy = {t.get("worker") for t in mtq.get("tasks", []) if t.get("state") == proto.S_CLAIMED}
    read = []
    wse = EV.ws_of(mtq.get("tasks"))
    for name in M.executors():
        if name not in busy or M.paused(name):
            continue
        rs = remote_status(name, wse) if wse else remote_status(name)
        if rs is None:
            continue
        observe_envs(name, rs, wse, s)
        write_status(name, rs, ST.load_state("keys", "refused"))
        read.append(RM.conf(name)["label"])
    return read


def observe_envs(name, rs, wse, s):
    states = EV.site_states(name, rs)
    workspaces = EV.ws_view(name, rs, wse, (s.get("jobs") or {}).get(M.hub()))
    if rs.get("envs_st") is not None:
        rs["environments"] = dict(states, **{k: v["state"] for k, v in workspaces.items()})
    return states, workspaces


def prepare(s, name, dry, wanted=None):
    """Read remote state (deploy first when unreadable or the bundle differs, then read again), clean up and plan this
    machine's actions → dict(rs, st, acts, stuck, notes)."""
    L = RM.conf(name)["label"]
    wse = EV.ws_of((s.get("taskq", {}).get(taskq.queue_host()) or {}).get("tasks"))
    errors = s.setdefault("status_errors", {})
    rs = remote_status(name, wse, errors=errors)
    notes = []
    if not dry:
        # A fresh root or an incompatible old bundle may be reachable even if status failed.
        current = RM.current_bundle(name) if rs is None else rs.get("bundle")
        try:
            switched = bundle(name, current, claim_times(rs), wanted) if rs is not None or current is not None else None
            if switched:
                notes.append(switched)
                rs = remote_status(name, wse, errors=errors)
        except Exception as e:  # noqa: BLE001
            notes.append(f"building or pushing the bundle to {L} failed: {e}")
            errors[name] = "bundle build or deployment failed"
            rs = None  # keep the claims and try again next pass
    if rs is not None and not dry:
        ST.update_state(lambda x: (x.setdefault("last_ok", {}).update({name: time.time()}), RT.keep_refused(x, name, rs.get("bundle"))),
                        "last_ok", "refused")
        msg, freed = cleanup(name, rs)
        notes += msg
        if freed:
            rs = remote_status(name, wse, errors=errors)
            if rs is None:
                notes.append(f"{L}: status unavailable after cleanup; keeping claims and skipping new assignments")
    st = ST.load_state("keys", "bundle_since", "last_ok", "refused", "in_use", "jobfate", "stalls")
    states, ws_ = observe_envs(name, rs, wse, s) if rs is not None else ({}, {})
    if rs is not None and not dry:
        write_status(name, rs, st)
    acts, stuck = plan(s, name, rs, st)
    stuck.update(env_problem(name, states, ws_))
    stuck.update(RT.lock_problem(name))
    return dict(rs=rs, st=st, acts=acts, stuck=stuck, notes=notes, ws=ws_, envs=states)


def cleanup(name, rs):
    """When name has a budget and less free space than its soft limit: remove its cold input paths, oldest first, until the
    soft limit is free again (under target_lock; skipped while a staging holds it). Paths a record uses never
    go. Removed paths leave cold → (notes, whether anything was removed)."""
    machine, free = RM.conf(name), rs.get("free")
    budget = machine.get("budget")
    if not budget or free is not None and free >= budget[0] * 1e9:
        return [], False
    L = machine["label"]
    try:
        with RT.target_lock(name, wait=False) as held:
            if not held:
                return [], False
            st = ST.load_state("keys", "cold")
            cold = ST.cold_of(st, name)
            paths = ST.droppable(ST.keys_of(st, name), None, cold, order=cold.get)
            if not paths:
                return [], False
            g = RM.op(name, "gc", dict(soft_gb=budget[0], free=free, cold=paths))
            if not g or not g["removed"]:
                return [], False
            ST.update_state(lambda x: [((x.get("cold") or {}).get(name) or {}).pop(p, None) for p in g["removed"]], "cold")
    except Exception as e:  # noqa: BLE001
        return [f"{L} cleanup failed: {e}"], False
    return [f"{L} cleanup: removed {len(g['removed'])} unused input paths, freed {g['freed'] / 1e9:.0f} GB, {g['free'] / 1e9:.0f} GB free"], True


def push_switches(name, rs, dry, now=False, run=None):
    """Bring machine name's copy of its switches up to date: switches.site_doc → ROOT["overrides"] (read by consumers/drain.py),
    and stop the resident workers a drain "on" covers that still run (SIGTERM: they release their tasks and
    exit 0; a Slurm worker stops on reading the file). Compare with actual controls when the remote version reports them;
    older versions compare to the last acknowledged write. rs: this pass's remote state (worker jobs and observed controls), or None
    (now=True: right after an automatic drain; otherwise only enforce hard drains when status is missing).
    → (lines, {problem id: alert}); dry: the lines only."""
    m = RM.conf(name)
    L = m["label"]
    ws = M.workers(name)
    aid = alert_id("site", name, "switches")
    try:
        doc = switches.site_doc(name, {w["name"]: w["id"] for w in ws}, current=True)
    except Exception:  # noqa: BLE001
        return [], {aid: alert(f"cannot read Hub switches for {L}; existing executor restrictions were not changed", after=60)}
    drains = doc.get("drain", {})
    fallback = rs is None and not now
    if fallback and not any(d.get("value") == "on" for d in drains.values()):
        return [], {}
    live = (rs or {}).get("jobs")
    live = None if live is None else {j["name"] for j in live if j["state"] == "running"}
    kill = [w for w in ws if (drains.get(w["id"]) or drains.get("*") or {}).get("value") == "on" and EX.of(name).RESIDENT
            and (live is None or w["id"] in live)]
    if fallback:
        write = True  # no observed digest, and the last acknowledged file may have been lost
    elif rs is not None and "overrides_digest" in rs:
        write = rs["overrides_digest"] != C.controls_digest(doc)
    else:
        write = doc != (switches.pushed(name) or {}).get("doc", {})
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
    run = run or (lambda c, i=None: RM.rsh(name, c, input=i))
    msgs, stuck = [], {}
    if write:
        r, f = R.q(RM.root(name)), proto.ROOT["overrides"]
        res = run(f"mkdir -p {r}/{os.path.dirname(f)} && cat > {r}/{f}.tmp && mv {r}/{f}.tmp {r}/{f}", json.dumps(doc, ensure_ascii=False))
        if res[0] != 0:
            stuck[aid] = alert(f"cannot write the switches on {L} ({RM.failure_reason(res[0], res[2])})",
                               after=0 if kill else 60, level="urgent" if kill else None)
        else:
            switches.mark_pushed(name, dict(doc=doc))
            msgs.append(f"{L}: pushed switches" if doc else f"{L}: pushed no switches")
    for w in kill:
        ok, out = EX.of(name).stop_worker(name, lambda c: (lambda r: (r[0], r[1] + r[2]))(run(c)), w)
        if not ok:
            stuck[aid] = alert(f"Cannot confirm stop of {w['id']} on {L}. Will retry next pass", level="urgent")
        msgs.append(f"{L}: {'stopped' if ok else 'could not stop'} {w['id']} (drained){'' if ok else ': ' + out}")
    return msgs, stuck


def job_fate(s, name, rs, st, dry, now=None, run=None):
    """Worker jobs of name that ended since the last pass (its executor type's job_ends; Slurm reads sacct): one event each
    (proto.EV_JOB_END). A task whose run was cut by its job's end (cancelled by someone else; time limit or preemption while it
    has no checkpoint) counts it; at proto.JOB_CUTS, or at once for a time limit on a run that had the job (not late, proto.JOB_LIMIT_FULL),
    it is stopped in the hub queue. Kept in relay's bookkeeping (jobfate)
    → (lines, {problem id: alert}): site:<machine>:jobs while the last proto.JOB_CANCELS worker jobs there were all cancelled by
    someone else before they started, site:<machine>:cut:<key> while a task stopped that way stays stopped. dry: only the
    problems recorded, nothing read or written. run: fn(command) → (exit code, output) on name, replaced in tests."""
    now, L, lines = now or time.time(), RM.conf(name)["label"], []
    old = (st.get("jobfate") or {}).get(name) or {}
    rec = json.loads(json.dumps(old))
    if not dry and rs is not None:
        hub = {t["key"]: t for t in ((s.get("taskq") or {}).get(taskq.queue_host()) or {}).get("tasks", [])}
        def rsh(c):
            r = RM.rsh(name, c, timeout=120)
            return r[0], r[1] + r[2]
        try:
            r = EX.of(name).job_ends(name, rs, rec.get("known") or {}, run or rsh, now)
        except Exception as e:  # noqa: BLE001
            return [f"{L}: reading how its worker jobs ended failed: {type(e).__name__}: {e}"[:300]], fate_problems(name, rec)
        streak, cuts, view = rec.get("streak") or {}, rec.get("cuts") or {}, site_view(name, rs, st)
        running_jobs = {str(row[0]) for row in rs.get("squeue") or () if len(row) > 2 and row[2] == "RUNNING"}
        def generation(task):
            task = task or {}
            token, added = task.get("claim_token"), task.get("added")
            return [token, added] if token and isinstance(added, (int, float)) and task.get("assigned") == name else None
        for jid, seen in r["known"].items():
            if jid not in running_jobs:
                continue
            placements = seen.setdefault("placements", {})
            for k in seen.get("keys") or ():
                remote, current = view.get(k) or {}, generation(hub.get(k))
                if (current and remote.get("claim_token") == current[0] and str(remote.get("worker")) == jid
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
                if e["cut"] != "cancel" and (view.get(k) or {}).get("resumable"):
                    continue
                origin = ((old.get("known") or {}).get(e["job"], {}).get("placements") or {}).get(k)
                if not origin or origin != generation(hub.get(k)):
                    continue  # historical report only; never infer a live assignment from a key alone
                if (cuts.get(k) or {}).get("origin") != origin:
                    cuts[k] = dict(n=0, origin=origin)
                c = cuts[k]
                c.update(n=c["n"] + 1, why=e["why"], job=e["job"], t=now, limit=e["cut"] == "limit" and k not in e.get("late", ()) and not ((hub.get(k) or {}).get("spec") or {}).get("resumable"))
        if r["running"]:
            streak = {}
        for k, c in list(cuts.items()):
            if not c.get("origin") or c["origin"] != generation(hub.get(k)) or hub[k]["state"] == "done" or c.get("stopped") and not cut_stopped(k, c):
                cuts.pop(k)
            elif (c["n"] >= proto.JOB_CUTS or c.get("limit")) and not c.get("stopped"):
                c["reason"] = proto.JOB_LIMIT_WHY if c.get("limit") else proto.JOB_CUT_WHY
                try:
                    stopped = taskq.stop_if_assignment(k, name, *c["origin"], c["reason"])
                except (sqlite3.Error, OSError, RuntimeError, SystemExit) as e:
                    lines.append(f"could not stop {k}: {cut_words(c, L)}: {str(e)[:150]}")
                    continue
                if not stopped:
                    cuts.pop(k)
                    continue
                c["stopped"] = now
                events.add("relay", f"stopped {k}: {cut_words(c, L)}; taskq resume {k} lets it run again", key=k, site=name)
        rec = {k: v for k, v in dict(known=r["known"], streak=streak, cuts=cuts).items() if v}
        if rec != old:
            ST.update_state(lambda x: x.setdefault("jobfate", {}).update({name: rec}) if rec else (x.get("jobfate") or {}).pop(name, None), "jobfate")
    return lines, fate_problems(name, rec)


def stall_events(name, rs, st, dry):
    """Tasks a worker of name stopped as stalled and released to run again (the stall field of its status, taskq.recent_stalls;
    absent from an older bundle): one event each (proto.EV_STALL). The stall times logged are kept in relay's bookkeeping
    (stalls) while the task is in that queue. dry: nothing logged or written."""
    tasks = ((rs or {}).get("taskq") or {}).get("tasks")
    if dry or tasks is None:
        return
    L = RM.conf(name)["label"]
    old = (st.get("stalls") or {}).get(name) or {}
    rec = {t["key"]: old[t["key"]] for t in tasks if t["key"] in old}
    for t in tasks:
        k, sl = t["key"], t.get("stall")
        if not isinstance(sl, dict) or not isinstance(sl.get("t"), (int, float)) or sl["t"] <= rec.get(k, 0):
            continue
        events.add("relay", f"{k} stalled on {L}: {sl.get('why')}; released to run again (a second stall within "
                   f"{proto.span(proto.STALL_WINDOW)} fails it)", kind=proto.EV_STALL, key=k, site=name, data=sl)
        rec[k] = sl["t"]
    if rec != old:
        ST.update_state(lambda x: x.setdefault("stalls", {}).update({name: rec}) if rec else (x.get("stalls") or {}).pop(name, None), "stalls")


def fate_problems(name, rec):
    """job_fate's problems from its record of name."""
    L, out, sk = RM.conf(name)["label"], {}, rec.get("streak") or {}
    if sk.get("n", 0) >= proto.JOB_CANCELS:
        out[alert_id("site", name, "jobs")] = alert(
            f"worker jobs cancelled before start on {L}: the last {sk['n']} were all cancelled before they started (last: job {sk['job']} "
            f"{sk['why']}). taskq events --site {name} --kind {proto.EV_JOB_END} has each job's end",
            machine=name, n=sk["n"], why=sk["why"])
    for k, c in (rec.get("cuts") or {}).items():
        if c.get("stopped") and cut_stopped(k, c):
            fix = ("Make it fit (a longer time limit, a shorter run, or checkpoints: the recipe's resume)" if c.get("limit")
                   else f"Find out why (taskq events --key {k})")
            out[alert_id("site", name, "cut", k)] = alert(
                f"{k} was stopped and is not claimed again: {cut_words(c, L)}. {fix}, then taskq resume {k}",
                machine=name, key=k, n=c["n"], why=c["why"], limit=bool(c.get("limit")))
    return out


def cut_stopped(k, c):
    """k is still stopped by job_fate (its stop record ends with the reason job_fate gave)."""
    return (taskq.stopped_info(k) or "").endswith(c.get("reason") or proto.JOB_CUT_WHY)


def cut_words(c, L):
    if c.get("limit"):
        return (f"its run on {L} cannot finish within the worker job's time limit and has no checkpoint, so each new run would start "
                f"from zero (job {c['job']} {c['why']})")
    return f"its runs on {L} were cut {c['n']} times by the end of their worker job (last: job {c['job']} {c['why']})"


def unsafe_worker_targets(s, name, rs, st, *, live=False):
    """If the executor can still claim an unauthorized queue row, do not add workers there."""
    hub = {t["key"]: t for t in ((s.get("taskq") or {}).get(taskq.queue_host()) or {}).get("tasks") or ()}
    placements = ST.keys_of(st, name)
    out = []
    for remote in (rs.get("taskq") or {}).get("tasks") or ():
        if remote["state"] not in proto.UNCLAIMED:
            continue
        key = remote["key"]
        local, placement = hub.get(key) or {}, placements.get(key)
        claim = (taskq.claim_info(key) or {}) if live and local.get("claim_token") else None
        if (not placement or placement.get("accepted") is False or local.get("state") in (proto.S_STOPPED, proto.S_DONE, proto.S_BAD)
                or (local.get("assigned") or local.get("worker")) != name
                or placement.get("claim_token") != local.get("claim_token")
                or claim is not None and (claim.get("assigned") != name or claim.get("token") != local.get("claim_token"))
                or live and taskq.stopped_info(key) is not None):
            out.append(key)
    return out


def plan_worker_start(s, name, rs, state, *, live=False):
    if rs is None:
        return [], s.get("status_errors", {}).get(name, "status unavailable"), {}
    if (rs.get("taskq") or {}).get("unreadable_rows"):
        return [], "executor queue observation is incomplete", {}
    unsafe = unsafe_worker_targets(s, name, rs, state, live=live)
    if unsafe:
        why = f"could still claim {', '.join(unsafe[:5])} without matching Hub authorization"
        label = RM.conf(name)["label"]
        return [], why, {alert_id("site", name, "worker-authorization"): alert(f"{label}: no new workers; {why}", after=60)}
    return topup(name, rs)


def finish(s, name, c, more, why, dry):
    """Carry out prepare's actions and assign's tasks, push switches, then top up workers → (messages, stuck)."""
    L, rs, acts, stuck, notes = RM.conf(name)["label"], c["rs"], c["acts"], c["stuck"], c["notes"]
    sw, sst = push_switches(name, rs, dry) if rs is not None else ([], {})
    stuck.update(sst)
    jl, jst = job_fate(s, name, rs, c.get("st") or {}, dry)
    stuck.update(jst)
    stall_events(name, rs, c.get("st") or {}, dry)
    notes = notes + sw + jl
    state = c.get("st") or {}
    todo = [a for a in acts if a["op"] != "beat"]
    desc = ", ".join(f"{a['op']} {a['key']}" for a in todo + more)
    if dry:
        subs, swhy, failed = plan_worker_start(s, name, rs, state)
        stuck.update(failed)
        sdesc = ", ".join(EX.of(name).describe(x) for x in subs)
        return [f"{L}: would {desc}" if desc else f"{L}: nothing to do ({why})",
                f"{L}: would {sdesc}" if sdesc else f"{L}: submitting no jobs ({swhy})"] + notes, stuck
    unavailable = set()
    keys = ST.keys_of(c.get("st") or {}, name)
    wanted = [dict(a, placement=(k.get("claim_token"), k.get("staged")))
              if a["op"] == "drop" and (k := keys.get(a["key"])) is not None else a for a in acts + more]
    msgs = notes + execute(name, wanted, s, stuck=stuck, unavailable=unavailable)
    changed = {"rstop", "rresume", "forget", "drop"}
    reread = rs is not None and name not in unavailable and any(a["op"] in changed for a in wanted)
    if reread:
        rs = remote_status(name)
        state = ST.load_state("keys", "refused")
        if rs is None:
            stuck[alert_id("site", name, "worker-authorization")] = alert(
                f"{L}: no new workers; could not confirm the executor queue after edits", after=60)
    if name not in unavailable and rs is not None:
        subs, _, failures = plan_worker_start(s, name, rs, state, live=True)
        stuck.update(failures)
        m2, st2 = submit(name, subs) if not failures or subs else ([], {})
    else:
        m2, st2 = [], {}
    msgs += m2
    stuck.update(st2)
    log(msgs, name)
    return msgs, stuck


def main(argv):
    ap = argparse.ArgumentParser(description="Relay for executors (taskq plan shows what each executor would do now)")
    if argv[:1] == ["jobs"]:
        return jobs_main(f"{ap.prog} jobs", argv[1:])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for op in (STAGE, FETCH):
        op.arguments(sub.add_parser(op.op, help=op.help))
    for name, text in [
        ("bundle", "push the wanted bundle and switch current (an executor, or a store/hub with a root)"),
        ("status", "remote queue, disk, code and jobs"),
        ("resend", "replace staged tasks' specs in the remote queue with the hub's current ones"),
    ]:
        sub.add_parser(name, help=text).add_argument("name")
    a = ap.parse_args(argv)
    op = TRANSFERS.get(a.cmd)
    if getattr(a, "name", None):
        try:
            a.name = machine_name.key(a.name) if op else machine_name.user_key(a.name)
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
    if op:
        return transfer_cmd(ap, op, a)
    if a.cmd == "bundle":
        rs = remote_status(a.name)
        return bundle_cmd(ap.prog, a.name, lambda: bundle(a.name, (rs or {}).get("bundle"), claim_times(rs)))
    RT.resend(a.name)
    return 0


def transfer_cmd(ap, op, a):
    if op is STAGE:
        if a.nice is None and not a.no_add:
            ap.error("--nice is required (or use --no-add)")
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(128 + signal.SIGTERM))
    try:
        if op is FETCH:
            RT.fetch(a.name, a.key, token=a.token, placement=a.placement, partial=a.partial)
        else:
            RT.stage(a.name, a.key, a.nice, add=not a.no_add, token=a.token)
    except (RuntimeError, RelayError, S.SpecError, OSError, subprocess.SubprocessError) as e:
        if op is STAGE:
            print(f"relay.py {a.cmd} {a.name} {a.key}: {type(e).__name__}: {e}", file=sys.stderr)
            return 1
        print(f"{ap.prog} {a.cmd} {a.name}: {e}", file=sys.stderr)
        return proto.EXIT["gone"] if isinstance(e, RT.Gone) else 1
    return 0


def status_cmd(prog, name):
    """taskq site status: an executor's queue, then its disk, code and jobs (Slurm: running and queued; resident: its workers)."""
    if not M.is_exec(name):
        print(f"{prog} status: no executor {name} (have: {', '.join(M.executors()) or 'none'})", file=sys.stderr)
        return proto.EXIT["gone"]
    errors = {}
    rs = remote_status(name, errors=errors)
    if rs is None:
        print(f"cannot read {name}: {errors.get(name, 'status unavailable')}", file=sys.stderr)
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
    """taskq jobs [<machine>] [--all]: the hub's jobs (stage, fetch, backup, env build) or a resident executor's worker
    jobs, oldest first: running, failed and lost ones and those ended in the last hour (--all: every job kept).
    taskq jobs log <id> [<machine>] [-n N]: the end of that job's output.
    taskq jobs stop <id>: stop one of the hub's jobs and every process it started (TERM, then KILL to what is left after
    jobs.STOP_WAIT seconds); an executor's workers stop with taskq drain."""
    ap = argparse.ArgumentParser(prog=prog, description=jobs_main.__doc__)
    log_, stop_ = argv[:1] == ["log"], argv[:1] == ["stop"]
    if log_ or stop_:
        ap.add_argument(argv[0])
        ap.add_argument("id", type=int)
    if log_:
        ap.add_argument("-n", type=int, default=50, help="lines (default 50)")
    elif not stop_:
        ap.add_argument("--all", action="store_true", help="every job kept, not only recent and unfinished ones")
    if not stop_:
        ap.add_argument("machine", nargs="?", help="the hub (default) or an executor with resident workers")
    a = ap.parse_args(argv)
    if stop_:
        got = jobs.stop_all(cfg.state(proto.JOBS), a.id)
        if got is None:
            print(f"{prog}: nothing of job {a.id} runs on {M.hub()}", file=sys.stderr)
            return proto.EXIT["job_none"]
        j, pids, left = got
        print(f"stopped job {j['id']} ({j['name']}): {len(pids)} processes"
              + (f", {len(left)} of them killed after {jobs.STOP_WAIT} s" if left else ""))
        return 0
    try:
        name = machine_name.user_key(a.machine) if a.machine else M.hub()
    except ValueError as e:
        ap.error(str(e))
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

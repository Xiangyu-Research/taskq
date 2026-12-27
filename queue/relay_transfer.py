"""Transfer private workspace copies and versioned shared mounts. Only rw results and logs return."""
import contextlib
import fcntl
import json
import os
import re
import stat
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
from mounted import Inventory  # noqa: E402
cfg.use_config()
import proto  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "sites"))
import common as C  # noqa: E402
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
import transfer_job  # noqa: E402
from frozen import identical  # noqa: E402
from reasons import text as reason_text  # noqa: E402
from proto import alert, alert_id  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
from relay_flow import ExecutorSubmission, Placement, partial_return  # noqa: E402


class Gone(RelayError):
    """The hub queue no longer has this key."""


# ---------------- staging (runs in the hub's wait group) ----------------
def lookup(key):
    task = taskq.find_task(key) if taskq.have_queue() else None
    if task is None:
        raise Gone(f"no {key} in the hub queue")
    s = taskq.spec_of(task)
    if s is None:
        raise RelayError(f"{key}: the queued definition cannot be read")
    return s


def remote_spec(real, name, pins):
    """The planner verified these versions. A later lock must never replace them here."""
    spec = S.sendable(real)
    if pins is None:
        pins = {}
    if not isinstance(pins, dict) or pins.keys() != M.managed_envs(name, S.envs_of(spec)) or any(
            not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{64}", v) for v in pins.values()):
        raise RelayError(f"{name}: expected verified versions for every managed environment")
    return dict(spec, env_pins=pins) if pins else spec


def frozen_placement(store, worker):
    """Private placement data, not display metadata: preserve exact submitted definitions."""
    plain = S.sendable(store)
    return dict(version=1, store=store, **({"worker": worker} if not identical(worker, plain) else {}))


def check_claim(name, key, token, *, transfer=False):
    """A queued transfer belongs to one hub assignment, even when its successor uses the same machine."""
    lease = taskq.claim_info(key) if token else None
    if token and not proto.owns_assignment(lease, name, token):
        raise RelayError(f"{key}: {name} no longer holds this claim")
    if transfer and lease and proto.KEPT_FAILURE in lease:
        row = ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)
        if ST.removal_guard(key, row, lease, token):
            raise RelayError(f"{key}: removal decision pending reconciliation")


def accept(name, sent):
    """Confirm the exact assignment, placement and executor row under one Hub transaction."""
    def record(st):
        placed = ST.keys_of(st, name)
        for key, submission in sent.items():
            row = placed.get(key) or {}
            if not submission.matches(key, row):
                raise RelayError(f"{key}: placement changed before acceptance")
            check_claim(name, key, submission.placement.claim_token)
            row.update(accepted=True, remote_added=submission.remote_added)
            row.pop("proof", None)

    with taskq.Lock():
        store = taskq.ST()
        ST.update_state(record, "keys", site=name, key=next(iter(sent)) if len(sent) == 1 else None,
                        connection=store.conn() if store.db else None)


def unwanted(name, key, say=print):
    why = taskq.unwanted(key, name)
    if why:
        say(f"{key} is {why} in the hub queue; not sending it to {M.label(name)}")
    return bool(why)


def confirm_sent(name, real, token, ex, **opts):
    record = dict(ws=real["ws"], step=real["params"]["step"], to=name, token=token,
                  virtual=real["params"]["mounted"]["virtual"], writable=ex.writable, **opts)
    if RM.store_op("baseline", record) is not True:
        raise RelayError(f"{real['key']}: Store could not confirm the writable baseline")


def check_stopped(name, request, ex):
    """The last partial fetch must have published every checkpoint before we rebind a stopped copy."""
    from mounted import entries, flatten, matches
    key, out = request["key"], request["out"]
    result = meta_op(name, "list", dict(key=key, out=out, added=request["stopped"], rw_targets=list(ex.writable)), None)
    actual = entries({r: v for r, *v in result["items"] if C.under(r, out)}, result["mounted_dirs"], dict(result["links"]))
    expected = flatten(out, ex.writable)
    if result.get("success") or actual.keys() != expected.keys() or not all(matches(v, expected[r]) for r, v in actual.items()):
        raise RelayError(f"{key}: stopped executor results differ from the Store; keeping the copy")
    return result


def unchanged(name, key, token, added):
    """An inherited checkpoint is not evidence that this executor made progress."""
    try:
        row = ST.keys_of(ST.load_state("keys", site=name, key=key), name)[key]
        if not proto.same_claim(row, token) or not proto.same_stamp(row.get("remote_added"), added):
            return False
        real = ST.fetchable(key, row).spec()
        ex = Inventory(meta_op(None, "inventory", dict(spec=real), None), pipeline_mounts(real)["mounts"])
        confirm_sent(name, real, token, ex, verify=True)
        result = check_stopped(name, dict(key=key, out=real["out"], stopped=added), ex)
        return all(C.under(r, real["out"]) for r, *_ in result["items"])
    except (OSError, RuntimeError, ValueError, KeyError, RelayError):
        return False


@transfer_job.retry_timeouts
def stage(name, key, nice=None, *, say=print, token=None, env_pins=None, verify=False, idle=None, first=False, prepare_from=None):
    """Only initial admission may create a copy. Verification, repair and resumption retain existing work. first: the copy goes
    ahead of the executor's queue order (a directed move)."""
    if not token:
        raise RelayError(f"{key}: missing assignment token")
    if verify:
        return resend(name, say, only=key, token=token)
    real = lookup(key)
    if prepare_from and (idle is not None or prepare_from == name):
        raise RelayError("invalid preparation source")

    def cancelled():
        check_claim(prepare_from or name, key, token, transfer=True)
        if why := taskq.assignment_block(name, real):
            say(f"{key}: staging paused before queueing: {why}")
            return True
        return unwanted(prepare_from or name, key, say)

    if cancelled():
        return outcome("cancelled")
    if waiting(key, say):
        return outcome("deferred")
    mounted = pipeline_mounts(real)
    ex = meta_op(None, "inventory", dict(spec=real, initial=True), None)
    previous_sent = ex.pop("previous", None)
    if ex.get("out") != real["out"]:
        raise RelayError("store did not return a mounted inventory")
    try:
        ex = Inventory(ex, mounted["mounts"])
    except (KeyError, ValueError, TypeError) as e:
        raise RelayError(f"invalid Store inventory: {e}") from None
    private, shared = ex.out, ex.shared
    roots = [private, *shared]
    request = dict(key=key, **ex.wire)
    if prepare_from:
        request["prepare"] = proto.preparation(key, token)
    inventory = proto.digest(ex.wire)
    request["proof"] = proto.delivery_proof(name, key, token, inventory)

    with transfer_job.scope(name, sending=True), target_lock(name, say, who=key, give_up=cancelled) as held:
        if not held or cancelled():
            return outcome("cancelled")
        if waiting(key, say):
            return outcome("deferred")
        staged = ST.keys_of(ST.load_state("keys", site=name), name)
        old = staged.get(key)
        if prepare_from and old is not None:
            raise RelayError(f"{key}: preparation target already has a placement")
        if old is not None:
            current = ST.record(key, old)
            if current is None or current.dropping:
                raise RelayError(f"{key}: cannot reuse this placement")
            if not identical(current.spec(), real):
                raise RelayError(f"{key}: a different frozen definition is still staged on {name}")
            submitted = current.spec(worker=True)
        else:
            submitted = remote_spec(real, name, env_pins)
        if any(private in ST.paths_of(k) or k.get("private") in shared for r, k in staged.items() if r != key):
            raise RelayError(f"private copy for {key} overlaps another placement")
        previous = ST.inputs_of(old or {})
        if idle is not None:
            if (old is None or not proto.same_claim(old, token) or not current.accepted or len(idle) != 2
                    or not proto.same_stamp(current.remote_added, idle[0])):
                raise RelayError(f"{key}: repair requires the original accepted placement")
            confirm_sent(name, real, token, ex, verify=True)
            if set(shared) - previous:
                # A link switch may succeed even when its reply never arrives.
                def protect(st):
                    ST.keys_of(st, name)[key]["shared"] = sorted(previous.union(shared))
                ST.update_state(protect, "keys", site=name, key=key)
            users = {p: {r: peer.remote_added if (peer := ST.record(r, k)) and peer.accepted and not peer.dropping else None
                         for r, k in staged.items() if r != key and p in ST.inputs_of(k)} for p in shared}
            request["repair"] = dict(added=idle[0], input_since=idle[1], users=users, previous=sorted(previous))
        elif old is not None:
            # A concurrent stage may have queued this task after the planner saw an empty queue.
            reply = RM.edit(name, "verify", key, spec=submitted, **admission(name, key, old))
            if reply.status == "ok":
                if proto.same_claim(old, token):
                    verify_baseline(name, old, real, ex)
                    accept(name, {key: ExecutorSubmission(Placement.of(old), reply.added)})
                    outcome("delivered")
                    return key
                if (not current.accepted or not proto.same_stamp(current.remote_added, reply.added)
                        or not previous.issuperset(shared)):
                    raise RelayError(f"{key}: cannot identify the stopped copy")
                request["stopped"] = reply.added
                verified = meta_op(name, "prepare_copy", request, len(ex.files))
                if verified.get("busy") or verified["missing"]:
                    raise RelayError(f"{key}: cannot confirm the stopped copy")
                check_stopped(name, request, ex)
                if cancelled():
                    return outcome("cancelled")
                confirm_sent(name, real, old["claim_token"], ex, new_token=token)
                def rebind(st):
                    row = ST.keys_of(st, name)[key]
                    check_claim(name, key, token, transfer=True)
                    row.update(accepted=True, claim_token=token, remote_added=reply.added, staged=time.time(), inventory=inventory)
                    row["shared"] = shared
                    for field in ("synced_failure", "fetch_status", "orphan_receipt"):
                        row.pop(field, None)
                    ST.chill(st, name, previous - set(shared))
                ST.update_state(rebind, "keys", "cold", site=name)
                outcome("delivered")
                return key
            if reply.status != "absent" or current.accepted or not proto.same_claim(old, token):
                raise RelayError(f"{key}: cannot confirm the earlier placement: {reply.message}")

        if idle is None:
            request["users"] = {p: [r for r, k in staged.items() if r != key and p in ST.inputs_of(k)] for p in shared}
        prepared = meta_op(name, "prepare_copy", request, len(ex.files))
        if users := prepared.get("busy"):
            if not prepare_from and key not in users:
                hold(name, key, users, say)
            return outcome("deferred")
        kept = False
        try:
            reply = None
            try:
                reply = prepared if "proof" in prepared else place_inputs(name, key, real, request, ex, prepared, cancelled, say)
            finally:
                if not reply and "inbox" in prepared:
                    try:
                        meta_op(name, "prepare_copy", dict(request, cancel=prepared["inbox"]), 0)
                    except RuntimeError as exc:
                        say(f"{key}: receiver cleanup pending: {exc}")
            if not reply:
                return
            if prepare_from:
                if reply.get("prepared") is not True:
                    raise RelayError(f"{key}: preparation was not confirmed")
                kept = True
                outcome("checked")
                return key
            staged_at = time.time()
            def record(st):
                rows = st.setdefault("keys", {}).setdefault(name, {})
                if idle is None:
                    rows[key] = dict(private=private, private_bytes=reply["private_bytes"], claim_token=token,
                                     frozen=frozen_placement(real, submitted), accepted=False, proof=reply["proof"])
                rows[key].update(shared=shared, staged=staged_at, inventory=inventory)
                unhold(st, name, key)
                ST.warm(st, name, roots)
                ST.chill(st, name, previous - set(shared))
            ST.update_state(record, "keys", "in_use", "cold", site=name)
            kept = True
        finally:
            if not kept and not prepare_from:
                ST.update_state(lambda st: ST.chill(st, name, set(shared)), "keys", "cold", site=name)
        if idle is None:
            confirm_sent(name, real, token, ex, previous=previous_sent)
        if cancelled():
            return outcome("cancelled")
        if idle is None:
            reply = RM.edit(name, "add", key, spec=submitted, nice=int(nice), proof=reply["proof"], **({"first": True} if first else {}))
            if reply.status == "spec_refused":
                task = taskq.find_task(key)
                check_claim(name, key, token, transfer=True)
                refuse(name, key, RM.err_tail(reply.message), say, bundle=reply.bundle, task=task)
                return outcome("refused")
        else:
            reply = RM.edit(name, "input-ok", key, added=idle[0], input_since=idle[1])
        if reply.status != "ok":
            raise RelayError(f"{key}: executor did not confirm the queue edit: {reply.message}")
        accept(name, {key: ExecutorSubmission(Placement(token, staged_at), reply.added)})
        outcome("delivered")
        say(reply.message)
        return key


def place_inputs(name, key, real, request, ex, check, cancelled, say):
    """An intact cache costs one scan. Never skip the second check after a push."""
    import budget
    files, miss = ex.files, check["missing"]
    say(f"{key}: {len(files)} input files, {len(miss)} not over there yet")
    if issue := budget.transfer_issue(check, files, real, M.machine(name)["budget"][1]):
        raise RelayError(f"{key}: {issue} on {M.label(name)} before transfer")
    if cancelled():
        return outcome("cancelled")
    if miss:
        bad = RM.store_op("send", dict(to=name, files=miss, into="data", spec=real, inventory=ex.wire, inbox=check["inbox"]),
                          timeout=proto.MOVE_TIMEOUT, say=say)
        if bad:
            raise RelayError(f"{len(bad)} files were not transferred (will retry): {bad[:3]}")
    else:
        import jobs
        jobs.transfer_update(dict(body="none"))
    if cancelled():
        return outcome("cancelled")
    started = time.monotonic()
    reply = meta_op(name, "prepare_copy", dict(request, inbox=check["inbox"]), len(files), check="recheck")
    say(f"input verification after transfer: {time.monotonic() - started:.3f}s")
    if reply.get("busy"):
        return outcome("deferred")
    if cancelled():
        return outcome("cancelled")
    if left := reply["missing"]:
        raise RelayError(f"{len(left)} input files of {key} are missing after transfer: {left[:3]}")
    return reply


def outcome(what):
    """Record the result this call site confirmed on the Hub job's transfer snapshot."""
    import jobs
    jobs.transfer_update(dict(outcome=what))


def meta_op(name, what, data, n, check="precheck"):
    """Bound the check by file count, using META_MAX for an inventory of unknown size."""
    t = min(proto.META_MAX, proto.META_TIMEOUT + proto.META_PER_FILE * n) if n is not None else proto.META_MAX
    try:
        return RM.store_op(what, data, timeout=t) if name is None else RM.op(name, what, data, timeout=t, check=check)
    except RM.OldBundle:
        raise
    except RuntimeError as e:
        raise RelayError(f"{what} did not finish within {proto.span(t)} or failed (will retry): {e}") from None


def lock_path(name):
    return os.path.join(ST.DIR, proto.STAGE_LOCK.format(proto.safe(name)))


@contextlib.contextmanager
def target_lock(name, say=print, wait=True, who=None, give_up=None):
    """Input work for one executor (prepare_copy → send → verify → record, and cleanup's gc) runs one at a time across hub processes:
    cleanup never removes a file a staging has just found there. Yields True once held; wait=False yields False at once when
    another holds it. While waiting, give_up() is asked every proto.STAGE_POLL: true → yields False. The holder writes
    who (its task key; None: cleanup), its pid and since into the lock file (lock_holder)."""
    p = lock_path(name)
    f = C.flock(p, False)
    if f is None and wait:
        import jobs
        jobs.transfer_update(dict(channel=name, phase="waiting", waiting="staging", last=time.time()))
        say(f"another transfer to {M.label(name)} is running, waiting for it")
        asked = time.time()
        while f is None:
            time.sleep(proto.LOCK_WAIT)
            f = C.flock(p, False)
            if f is None and give_up and time.time() - asked >= proto.STAGE_POLL:
                if give_up():
                    break
                asked = time.time()
        if f is not None:
            jobs.transfer_update(dict(channel=name, waited="staging", last=time.time()))
    if f is None:
        yield False
        return
    with f:
        f.seek(0)
        f.truncate()
        f.write(json.dumps(dict(who=who, pid=os.getpid(), since=time.time())))
        f.flush()
        try:
            yield True
        finally:
            f.truncate(0)


def lock_holder(name):
    """Who holds name's staging lock → dict(who, pid, since) as target_lock wrote it ({} before it has), or None when nobody does."""
    try:
        f = open(lock_path(name))
    except OSError:
        return None
    with f:
        try:
            fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError:
            try:
                return json.loads(f.read() or "{}")
            except ValueError:
                return {}
        return None


def lock_problem(name, now=None):
    """The staging lock of name held longer than proto.STAGE_HOLD → {site:<machine>:stagelock: alert}, else {}."""
    h = lock_holder(name) or {}
    held = (now or time.time()) - h["since"] if isinstance(h.get("since"), (int, float)) else 0
    if held < proto.STAGE_HOLD:
        return {}
    L, who = M.label(name), h.get("who")
    what = f"the staging of {who}" if who else "the cleanup of unused inputs"
    return {alert_id("site", name, "stagelock"): alert(
        f"{what} has held {L}'s staging lock for {held / 3600:.1f} h (pid {h.get('pid')} on {M.hub()}); every other staging to {L} waits"
        f" behind it. A big data push can take this long: taskq jobs shows the job, taskq jobs log <id> its progress",
        machine=name, key=who, pid=h.get("pid"), hours=round(held / 3600, 1))}


def refused(st, name, *, tasks=None, bundle=None):
    """A rejection applies only to the same submission running against the same bundle."""
    rows = ((st or {}).get("refused") or {}).get(name) or {}
    return {key: row for key, row in rows.items()
            if (bundle is None or row.get("bundle") == bundle) and (tasks is None or
                (proto.same_submission(tasks.get(key), row.get("added"))
                 and row.get("plan_id") == (tasks[key].get("spec") or {}).get("plan_id")))}


def keep_refused(st, name, bundle, *, tasks=None):
    if bundle and name in (st.get("refused") or {}):
        st["refused"][name] = refused(st, name, tasks=tasks, bundle=bundle)


def refuse(name, key, err, say=print, *, bundle, task):
    if not bundle or not task or not proto.valid_stamp(task.get("added")):
        raise RelayError(f"{key}: spec refused without a verifiable bundle or submission")
    if RM.current_bundle(name) != bundle:
        say(f"{key}: an earlier bundle refused the spec; do not mark the current bundle as refusing it")
        return
    err = proto.log_line(err)
    def record(st):
        st.setdefault("refused", {}).setdefault(name, {})[key] = dict(bundle=bundle, err=err, since=time.time(),
                                                                      added=task["added"], plan_id=(task.get("spec") or {}).get("plan_id"))
    ST.update_state(record, "refused")
    say(f"the {M.label(name)} queue (bundle {bundle}) refused the spec for {key}: {err}; handed back until it switches bundles")


def waiting(key, say=print):
    """Recheck explicit dependencies just before sending."""
    import ws as WS
    store = taskq.ST()
    if store.db:
        # Read claims with the definitions. Only a copy already gone from relay
        # needs an extra publication check, never a full Store status scan.
        with store.status_reads() as tasks:
            claims = [(t, c) for t in tasks if (c := taskq.claim_info(t["key"])) and c.get("assigned")]
    else:
        tasks, claims = taskq.read_tasks(), []
    placed = ST.load_state("keys")
    for t, c in claims:
        if t["key"] in ST.keys_of(placed, c["assigned"]):
            continue
        try:
            done = WS.complete(t["params"])
        except (KeyError, OSError):
            done = False  # Keep its workspace busy without blocking unrelated work.
        t.update(assigned=c["assigned"], claim_token=c.get("token"), since=c.get("since"),
                 state=proto.S_DONE if done else proto.S_CLAIMED)
    why = WS.Facts(tasks, WS.blocking_keys(tasks, ..., placed)).waits(key)
    if why:
        say(f"{key}: {reason_text(why)}; not sending it")
    return bool(why)


def holds(st, name):
    """Tasks whose staging to name waits for others there to finish (in_use) → {key: dict(by, since)}."""
    return ((st or {}).get("in_use") or {}).get(name) or {}


def hold(name, key, users, say=print):
    ST.update_state(lambda st: st.setdefault("in_use", {}).setdefault(name, {}).update({key: dict(by=users, since=time.time())}), "in_use")
    say(f"{key}: {ST.hold_reason(users, M.label(name))}")


def unhold(st, name, key):
    """Forget key's hold on name, and holds none of whose tasks is staged there any more."""
    h = holds(st, name)
    for k in [k for k in h if k == key or not ST.in_use_by(st, name, k)]:
        h.pop(k)
    if "in_use" in st and not h:
        st["in_use"].pop(name, None)
        if not st["in_use"]:
            st.pop("in_use")


def admission(name, key, row):
    copy = ST.record(key, row)
    if copy is None:
        raise RelayError(f"{key}: invalid copy")
    if copy.accepted:
        return dict(added=copy.remote_added)
    if not row.get("inventory"):
        raise RelayError(f"{key}: missing delivery inventory")
    if not row.get("proof"):
        raise RelayError(f"{key}: missing installed copy proof")
    return dict(proof=row["proof"])


def verify_baseline(name, row, real, ex):
    if not row.get("inventory") or proto.digest(ex.wire) != row["inventory"]:
        raise RelayError(f"{real['key']}: no matching inventory; keeping the executor copy")
    confirm_sent(name, real, row["claim_token"], ex, verify=True)


def resend(name, say=print, *, only=None, token=None):
    """Read-only verification recovers a lost acceptance even after the Worker starts or finishes."""
    with target_lock(name, say, wait=only is not None, who=only) as held:
        if not held:
            raise RelayError(f"{name}: staging is active; try resending after it finishes")
        rows = ST.keys_of(ST.load_state("keys", site=name, key=only), name)
        if only is not None and not proto.same_claim(rows.get(only), token):
            raise RelayError(f"{only}: no matching placement")
        specs = []
        for key, row in rows.items():
            try:
                current = ST.record(key, row)
                if current is None or current.dropping:
                    raise RelayError("no verifiable placement")
                check_claim(name, key, row["claim_token"], transfer=True)
                real, spec = current.spec(), S.sendable(current.spec(worker=True))
                verify_baseline(name, row, real, Inventory(meta_op(None, "inventory", dict(spec=real), None), pipeline_mounts(real)["mounts"]))
            except (RelayError, RuntimeError, S.SpecError, KeyError) as e:
                if only is not None:
                    raise
                say(f"{key} not verified: {e}")
                continue
            specs.append(spec)
        if not specs:
            say("no staged tasks to verify")
            return
        replies = RM.verify(name, specs, {s["key"]: admission(name, s["key"], rows[s["key"]]) for s in specs})
        matched = {}
        for key, reply in replies.items():
            if reply.status == "ok":
                matched[key] = ExecutorSubmission(Placement.of(rows[key]), reply.added)
            elif only is not None or reply.status == "unknown":
                raise RelayError(f"{key}: cannot verify executor copy: {reply.message}")
            say(reply.message)
        if matched:
            accept(name, matched)
        if only is not None:
            outcome("checked")
        return only


# ---------------- fetch (queued in the hub's IO group; data moves between the store and the executor) ----------------
def pipeline_mounts(real):
    if not real.get("ws"):
        raise RelayError("missing mounted workspace")
    try:
        S.check_pipeline(real)
    except S.SpecError as e:
        raise RelayError(str(e)) from None
    return real["params"]["mounted"]


@transfer_job.retry_timeouts
def fetch(name, key, say=print, token=None, *, placement=None, partial=None):
    """List the frozen executor copy and confirm the Store's receipt before allowing cleanup."""
    with transfer_job.scope(name, sending=False), contextlib.ExitStack() as stack:
        return _fetch(name, key, say, token, placement, partial, stack)


def list_results(name, request, real, stack):
    """Overlap the remote inventory with private downloads. Only the final list authorizes publication."""
    import mounted
    import ws_files as W
    # Only a live allocation guarantees the Hub and Store share the same authenticated channel.
    if (not request["rw_targets"] or not transfer_job.current(name) or M.store() != M.whoami()
            or M.shares_files(name) or M.paused(M.store())):
        return RM.op(name, "list", request, timeout=proto.META_MAX), None, {}
    root, out = real["ws"], request["out"]
    mounts = mounted.config(real)["mounts"]
    mounted.validate(mounts, root, os.path.realpath(os.path.expanduser(M.data())))
    rw = {os.path.join(out, m["target"]): m["source"] for m in mounts if m["mode"] == "rw"}
    meta = os.path.join(root, proto.WS_DIR)
    if os.path.islink(meta) or not os.path.isdir(meta):
        raise RelayError("missing or linked workspace metadata")
    scope = proto.digest(["prefetch", out])
    mounted.reclaim(meta, scope)
    inbox = stack.enter_context(mounted.receiver(meta, scope))
    tunnel = transfer_job.sync().tunnel()
    cache = mounted.Verified(os.path.expanduser(RM.root(M.store())), root)
    cache.load()
    offered = {}
    result = {}

    def inventory(emit):
        def receive(rows):
            for r, n, mt, digest in rows:
                if (r in offered or type(n) is not int or n < 0 or type(mt) is not int
                        or not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest)):
                    raise ValueError("invalid streamed result")
                offered[r] = [n, mt, digest]
                emit((r, offered[r]))
        result.update(RM.op(name, "list", dict(request, stream=True), timeout=proto.META_MAX, on_items=receive))

    def compare(r, row):
        if os.path.dirname(r) == proto.TASK_LOGS and proto.is_part_log(os.path.basename(r), proto.safe(request["key"])):
            return False
        for target, source in rw.items():
            if not C.under(r, target):
                continue
            path = os.path.normpath(os.path.join(source, os.path.relpath(r, target)))
            if os.path.realpath(path) != path:
                return False
            try:
                st = os.lstat(path)
                meta = [st.st_size, st.st_mtime_ns]
                return (stat.S_ISREG(st.st_mode) and W.same(meta, row[:2])
                        and mounted.fingerprint(path, meta, st=st, cache=cache) == row[2])
            except (FileNotFoundError, NotADirectoryError):
                return False
        raise ValueError("undeclared streamed result")

    remote = RM.root(name) + "/" + proto.ROOT["data"]
    received = {}
    bad = tunnel.pull(name, remote, inbox, inventory, have=compare, verified=received)
    if bad:
        raise RelayError(f"{len(bad)} result files failed in transit")
    final = {r: v for r, *v in result["items"]}
    if any(final.get(r) != v for r, v in offered.items()):
        raise RelayError("streamed results differ from the final inventory")
    if any(r not in final or stamp[-1] != final[r][2] for r, stamp in received.items()):
        raise RelayError("downloaded results differ from the final inventory")
    if not offered:
        return result, None, {}
    # Only this co-located Hub/Store path can supply local file identities.
    return result, os.path.basename(inbox), dict(existing=cache.current, received=received)


def _fetch(name, key, say, token, placement, partial, stack):
    k = ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)
    if k is None:
        lookup(key)  # Distinguish a missing task from one awaiting placement.
        raise RelayError(f"no record of {key} staged to {M.label(name)}")
    if bool(token) == bool(placement):
        raise RelayError(f"{key}: fetch requires exactly one assignment or orphan identity")
    copy = ST.fetchable(key, k)
    if placement and ST.placement_id(name, key, k) != placement:
        raise RelayError(f"{key}: the orphan result's placement is no longer current")
    check_claim(name, key, token, transfer=True)
    if token and not proto.same_claim(k, token):
        raise RelayError(f"{key}: the staging record belongs to a different claim")
    real = copy.spec()
    mounted = pipeline_mounts(real)
    request = dict(out=real["out"], key=key, added=copy.remote_added,
                   rw_targets=[m["target"] for m in mounted["mounts"] if m["mode"] == "rw"])
    try:
        started = time.monotonic()
        res, prefetch, evidence = list_results(name, request, real, stack)
        say(f"result inventory and prefetch: {time.monotonic() - started:.3f}s")
    except (RuntimeError, ValueError) as e:
        raise RelayError(f"could not list outputs of {key}: {e}") from None
    if not res.get("success") and not partial:
        raise RelayError(f"{key} is not done on {M.label(name)} yet")
    if partial and res.get("success"):
        raise RelayError(f"{key}: now complete, not publishing a partial result")
    proof = proto.result_receipt(token or placement, name, real, res["items"], res["links"], res["mounted_dirs"], partial=partial, success=res.get("success"))
    # cmd_release checks for a running fetch under the same lock. Once accepted here,
    # the assignment cannot change while the store verifies and commits the results.
    full_fetch = not partial and bool(token)
    with taskq.Lock():
        check_claim(name, key, token, transfer=True)
        if not token and (taskq.claim_info(key) or {}).get("token"):
            raise RelayError(f"{key}: results belong to a previous claim")
        if placement and partial and not ST.recoverable(taskq.find_task(key), copy):
            raise RelayError(f"{key}: the hub task is no longer the submission placed on {name}; keeping its copy")
        if not copy.same(key, ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)):
            raise RelayError(f"{key}: the placement changed while listing results")
        if full_fetch:
            store = taskq.ST()
            ST.fetch_receipt(name, key, copy, connection=store.conn() if store.db else None)
    with contextlib.ExitStack() as guard:
        if placement:
            guard.enter_context(target_lock(name))
            current = ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)
            if ST.placement_id(name, key, current) != placement or taskq.claim_info(key) is not None:
                raise RelayError(f"{key}: the orphan placement changed while listing results")
            if not partial:
                ST.orphan_receipt(name, key, placement)
        try:
            r = RM.store_op("publish", dict(frm=name, spec=real, items=res["items"], links=res["links"], prefetch=prefetch,
                                         evidence=evidence,
                                         token=k.get("claim_token"), placement=placement,
                                         mounted_dirs=res["mounted_dirs"], partial=partial, success=res.get("success")),
                            timeout=proto.MOVE_TIMEOUT, say=say)
        except RuntimeError as e:
            raise RelayError(f"could not fetch {key} to the store: {e}") from None
        if (not isinstance(r, dict) or any(type(r.get(k)) is not int or r[k] < 0 for k in ("files", "links"))
                or not isinstance(r.get("deleted"), list)):
            raise RelayError(f"{key}: the Store did not provide a valid completion acknowledgement")
        if r.get("receipt") != proof:
            raise RelayError(f"{key}: the Store did not confirm the exact result inventory and generation; update its bundle before retrying")
        if placement:
            if taskq.claim_info(key) is not None:
                raise RelayError(f"{key}: the task was reassigned before its orphan receipt; retaining the executor copy")
            if not partial:
                ST.orphan_receipt(name, key, placement, proof)
    if partial:
        def mark_sync(st):
            row = ST.keys_of(st, name).get(key)
            if not copy.same(key, row):
                raise RelayError("assignment changed while synchronizing failed task")
            row["synced_failure"] = partial

        with taskq.Lock():
            check_claim(name, key, token, transfer=True)
            if placement and taskq.claim_info(key) is not None:
                raise RelayError(f"{key}: the task was claimed again before its progress receipt; retaining the executor copy")
            store = taskq.ST()
            ST.update_state(mark_sync, "keys", site=name, key=key, connection=store.conn() if store.db else None)
    if full_fetch:
        check_claim(name, key, token, transfer=True)
        ST.fetch_receipt(name, key, copy, confirmed=True)
    outcome("partial" if partial else "published")
    say(f"{key} fetched {r['files']} files and {r['links']} links" + (f", deleted {len(r['deleted'])}" if r.get("deleted") else ""))


# ---------------- drop the remote task ----------------
class Unconfirmed(RuntimeError):
    """An executor edit may have committed. Keep its guard and suspend edits on this site."""


class PathsLeft(Exception):
    """The remote task was dropped but its paths were not: mark it dropped in the record and relay.plan retries next pass."""


def executor_absent(name, key):
    states = RM.op(name, "states", None)
    return isinstance(states, dict) and key not in states


def _edit_copy(name, key, copy, note, edit):
    """Caller holds target_lock. Reopen the whole site's path references inside the queue writer."""
    def apply(st):
        keys = ST.keys_of(st, name)
        row = keys.get(key)
        if not copy.same(key, row):
            raise RelayError(f"{key}: placement on {name} changed; retry next pass")
        lease = taskq.claim_info(key)
        if note is not None:
            if not proto.owns_assignment(lease, name, copy.placement.claim_token):
                raise RelayError(f"{key}: assignment changed during removal")
            if why := taskq.ST().check_keys([key]):
                raise RelayError(why)
        elif (lease or {}).get("assigned") == name or lease is None and not taskq.ST().no_claim(key):
            raise RelayError(f"{key}: cannot retire a claimed copy without returning it")
        if why := taskq.assignment_release_block(key):
            raise RelayError(why)
        if edit(row, lease if note is not None else None):
            del keys[key]
            unhold(st, name, key)
            ST.chill(st, name, ST.inputs_of(row))
        return keys
    store = taskq.ST()
    with taskq.Lock() if store.db else contextlib.nullcontext():
        return ST.update_state(apply, "keys", "in_use", "cold", site=name, connection=store.conn() if store.db else None)


def finish_removal(name, key, copy, note, *, paths_left=False):
    def finish(row, lease):
        if not row.get("dropped"):
            raise RelayError(f"{key}: missing removal confirmation")
        if lease:
            if why := taskq.return_assignment(name, key, lease, note, removed=copy):
                raise RelayError(why)
        return not paths_left
    _edit_copy(name, key, copy, note, finish)


def abandon(name, key, placement, *, note=None, validate=None):
    """An unaccepted send that never queued anything has no results to delete."""
    with target_lock(name, wait=False) as held:
        rec = ST.keys_of(ST.load_state("keys", site=name, key=key), name).get(key)
        copy = ST.record(key, rec)
        if not copy or copy.placement != placement or copy.accepted or copy.dropping:
            raise RelayError(f"{key}: {name} accepted or changed this placement; check it there")
        if not held or not executor_absent(name, key):
            raise RelayError(f"{key}: staging may have queued it on {name}; retry next pass")

        def check(row, lease):
            if validate and (why := validate()):
                raise RelayError(why)
        # Revoke the unaccepted tree under the executor's admission lock before forgetting its proof.
        _edit_copy(name, key, copy, note, check)
        if RM.op(name, "drop", dict(key=key, request=proto.delivery_proof(name, key, placement.claim_token, rec["inventory"]), **admission(name, key, rec))) is not True:
            raise RelayError(f"{key}: unaccepted copy cleanup unconfirmed")

        def retire(row, lease):
            check(row, lease)
            if lease and (why := taskq.return_assignment(name, key, lease, note)):
                raise RelayError(why)
            return True
        _edit_copy(name, key, copy, note, retire)


def drop_remote(name, key, gone=False, *, expected=None, idle=None, added=None, held_stop=None, retry_of=None, synced=None, attempt=None, note=None, validate=None, unchanged=False, keep=None):
    """Remove this executor row, then its private files. Failed cleanup retains the placement. synced: the partial-return
    receipt the placement must hold first."""
    with target_lock(name, wait=False) as held:
        if not held:
            return "the executor's staging lock is busy"
        keys = ST.keys_of(ST.load_state("keys", site=name), name)
        rec = keys.get(key)
        if rec is None or expected is not None and not expected.matches(rec):
            return "the executor placement changed after planning"
        current = ST.record(key, rec)
        if current is None:
            return "the placement record is not in the current format"
        if retry_of is not None and current != retry_of:
            return "the removal changed after planning"
        removal = current.removal
        if removal and removal.dropped and not gone:
            return "the executor lists a previously removed task; check its identity"
        placement = current.placement
        token = placement.claim_token
        retry = removal is not None and removal.dropped is None
        # A lost reply never turns an idle handback into an unconditional removal.
        if retry:
            idle = list(removal.idle) if removal.idle else None
            held_stop = removal.held
            keep, unchanged = removal.keep, removal.unchanged
            attempt = rec.get("drop_attempt")
            synced = rec.get("drop_sync")
        if held_stop is not None and rec.get("synced_failure") != partial_return(None, held_stop):
            return "missing Store acknowledgement for the capacity stop"
        if synced is not None and rec.get("synced_failure") != synced:
            return "missing Store acknowledgement of its progress"
        if attempt is not None and (not isinstance(attempt, (list, tuple)) or len(attempt) != 3 or attempt[0] != name
                                    or not proto.attempt(dict(job=attempt[1], occurred=attempt[2]))):
            return "invalid executor failure condition"
        if idle is not None:
            if held_stop is not None or not isinstance(idle, (list, tuple)) or len(idle) != 2:
                return "invalid idle check"
            added, state = idle
            if state not in proto.RESTING:
                return "cannot confirm the idle executor task"
        original = current.remote_added
        if added is not None and original is not None and not proto.same_stamp(original, added):
            return "the executor task changed after staging"
        if added is None:
            added = original

        send = not gone or retry or idle is not None
        if send and not proto.valid_stamp(added):
            return "cannot confirm the executor task"
        if not send and not executor_absent(name, key):
            return "cannot confirm the executor task is gone"

        def prepare(row, lease):
            if not removal:
                if validate and (why := validate()):
                    raise RelayError(why)
                if row.get("synced_failure") != rec.get("synced_failure") or row.get("fetch_status") != rec.get("fetch_status"):
                    raise RelayError(f"{key}: publication changed after planning")
            if lease:
                kept, context = taskq.failure_decision(name, key, lease, row)
                if not removal:
                    row["drop_context"] = context
                    taskq.ST().claim_put(key, dict(lease, **{proto.KEPT_FAILURE: kept}))
            if removal:
                return
            if send:
                row.update(drop_pending=token, remote_added=added)
                if attempt is not None:
                    row["drop_attempt"] = list(attempt)
                if synced is not None:
                    row["drop_sync"] = synced
                if idle is not None:
                    row["drop_if_idle"] = idle
                    if unchanged:
                        row["drop_if_unchanged"] = unchanged
                    if keep:
                        row["drop_if_keep"] = keep
                if held_stop is not None:
                    row["drop_if_held"] = held_stop
            else:
                row["dropped"] = time.time()

        keys = _edit_copy(name, key, current, note, prepare)
        current = ST.record(key, keys[key])
        if send:
            if held_stop is not None:
                reply = RM.edit(name, "remove-held", key, added=added, stopped=held_stop)
            else:
                guard = dict(idle=idle) if idle is not None else dict(added=added)
                if unchanged:
                    guard["unchanged"] = unchanged
                if keep:
                    guard["keep"] = keep
                if attempt is not None:
                    guard["failure"] = dict(job=attempt[1], occurred=attempt[2])
                reply = RM.edit(name, "remove", key, **guard)
            if reply.status not in ("ok", "absent", "refused"):
                raise Unconfirmed(f"{key}: executor did not confirm removal")
            confirmed = reply.status == "ok" or reply.status == "absent" and (idle is None or retry)

            def acknowledge(row, lease):
                for field in ("drop_pending", "drop_if_idle", "drop_if_held", "drop_if_keep", "drop_if_unchanged", "drop_attempt", "drop_sync"):
                    row.pop(field, None)
                if confirmed:
                    row["dropped"] = time.time()
                else:
                    row.pop("drop_context", None)
                    if not row["accepted"]:
                        row.pop("remote_added", None)
                    if lease:
                        taskq.ST().claim_put(key, {k: v for k, v in lease.items() if k != proto.KEPT_FAILURE})
            keys = _edit_copy(name, key, current, note, acknowledge)
            if not confirmed:
                return f"task not removed, paths left: {reply.message or reply.status}"
            current = ST.record(key, keys[key])
        try:
            row = keys[key]
            witness = dict(added=current.remote_added)
            if not current.accepted and row.get("inventory"):
                witness.update(admission(name, key, row))
            if RM.op(name, "drop", dict(key=key, **witness)) is not True:
                raise RelayError("executor did not confirm cleanup")
        except (RuntimeError, OSError, RelayError) as e:
            finish_removal(name, key, current, note, paths_left=True)
            raise PathsLeft(str(e)[-150:]) from e
        finish_removal(name, key, current, note)

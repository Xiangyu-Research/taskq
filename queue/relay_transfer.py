"""Transfer private workspace copies and versioned shared mounts. Only rw results and logs return."""
import hashlib
import contextlib
import fcntl
import json
import os
import re
import shlex
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import proto  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "sites"))
import common as C  # noqa: E402
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
from frozen import identical  # noqa: E402
from proto import alert, alert_id  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402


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


def saved_definition(key, k, *, worker):
    raw = k.get("frozen")
    if raw:
        if not isinstance(raw, dict) or raw.get("version") != 1:
            raise RelayError(f"{key}: unknown frozen placement version")
        try:
            spec = S.from_sent(raw.get("worker", S.sendable(raw["store"])) if worker else raw["store"])
        except (KeyError, S.SpecError):
            raise RelayError(f"{key}: unusable frozen placement") from None
    else:
        raise RelayError(f"{key}: placement is missing its saved pipeline")
    if spec["key"] != key:
        raise RelayError(f"{key}: recorded placement resolves to a different task")
    return spec


def check_claim(name, key, token):
    """A queued transfer belongs to one hub assignment, even when its successor uses the same machine."""
    if token:
        ci = taskq.claim_info(key) or {}
        if ci.get("token") != token or name and ci.get("assigned") != name:
            raise RelayError(f"{key}: {name} no longer holds this claim")


def accept(name, sent):
    """A reply can only confirm the still-current assignment and placement."""
    def record(st):
        placed = ST.keys_of(st, name)
        for key, (token, staged) in sent.items():
            row = placed.get(key)
            if row and (row.get("claim_token"), row.get("staged")) == (token, staged):
                check_claim(name, key, token)
                row["accepted"] = True

    with taskq.Lock():
        store = taskq.ST()
        ST.update_state(record, "keys", connection=store.conn() if store.db else None)


def unwanted(name, key, say=print):
    """Does the hub queue no longer want this task sent to the executor (stopped, released or claimed elsewhere)? Says why."""
    why = taskq.unwanted(key, name)
    if why:
        say(f"{key} is {why} in the hub queue; not sending it to {M.label(name)}")
    return bool(why)


def stage(name, key, nice=None, add=True, say=print, token=None, env_pins=None):
    """Serialize staging, protect mounted roots from GC and recheck ownership before queueing."""
    real = lookup(key)

    def cancelled():
        check_claim(name, key, token)
        if add and (why := taskq.assignment_block(name, real)):
            say(f"{key}: staging paused before queueing: {why}")
            return True
        return add and unwanted(name, key, say)

    if cancelled():
        return None
    mounted = pipeline_mounts(real)
    if waiting(key, say):
        return None
    ex = meta_op(None, "export", dict(spec=real), 0)
    if ex.get("out") != real["out"]:
        raise RelayError("store did not return a mounted inventory")
    from mounted import check_copy
    try:
        check_copy(ex, mounted["mounts"])
    except (KeyError, ValueError) as e:
        raise RelayError(f"invalid Store inventory: {e}") from None
    private = ST.safe_rel(real["out"])
    shared = [ST.safe_rel(r) for r in ex["shared"]]
    roots = [private, *shared]
    request = dict(out=private, marker=real["done"][0], shared=shared, dirs=ex["dirs"], links=ex["links"],
                   files=[[r, n, mt, digest] for r, n, mt, _, digest, _ in ex["files"]])
    src = {r: (p, ct) for r, _, _, p, _, ct in ex["files"]}
    checked = kept = False
    try:
        with target_lock(name, say, who=key, give_up=cancelled) as held:
            if not held or cancelled() or waiting(key, say):
                return None
            staged = ST.keys_of(ST.load_state("keys"), name)
            if key in staged:
                # A retry or a missing-input repair must keep the original environment pins.
                if not identical(saved_definition(key, staged[key], worker=False), real):
                    raise RelayError(f"{key}: a different frozen definition is still staged on {name}")
                submitted = saved_definition(key, staged[key], worker=True)
            else:
                submitted = remote_spec(real, name, env_pins)
            if any(private in ST.paths_of(k) or k.get("private") in shared for r, k in staged.items() if r != key):
                raise RelayError(f"private copy for {key} overlaps another placement")
            ST.update_state(lambda st: ST.warm(st, name, roots), "cold")
            have = meta_op(name, "have", request, len(src))
            miss = have["missing"]
            checked = True
            say(f"{key}: {len(src)} input files, {len(miss)} not over there yet")
            if miss:
                changed = {"/".join(r.split("/")[:2]) for r in miss} & set(shared)
                users = sorted(r for r, k in staged.items() if r != key and changed & ST.inputs_of(k))
                # A missing shared cache may have put all its users into input.
                # Only this lock holder can repair it and clear an input marker.
                if users and (add or meta_op(name, "states", dict(idle_inputs=[key, *users]), len(users)) is not True):
                    hold(name, key, users, say)
                    return None
                import budget
                if issue := budget.transfer_issue(have, request["files"], real, M.machine(name)["budget"][1]):
                    raise RelayError(f"{key}: {issue} on {M.label(name)} before transfer")
                bad = RM.store_op("push", dict(to=name, files=[[r, src[r][0]] for r in miss], into="data", copy=True,
                                               versions={r: src[r][1] for r in miss if src[r][1] is not None}),
                                  timeout=proto.MOVE_TIMEOUT, say=say)
                if bad:
                    raise RelayError(f"{len(bad)} files were not transferred (will retry): {bad[:3]}")
            if cancelled():  # stopped or released while its data was moving (which can take hours)
                return None
            reply = meta_op(name, "place", request, len(src))
            if left := reply["missing"]:
                raise RelayError(f"{len(left)} input files of {key} are missing after transfer: {left[:3]}")
            if cancelled():
                return None
            frozen = frozen_placement(real, submitted)
            staged_at = time.time()

            def rec(st):
                unhold(st, name, key)
                ST.warm(st, name, roots)
                st.setdefault("keys", {}).setdefault(name, {})[key] = dict(
                    private=private, shared=shared, private_bytes=reply["private_bytes"], inventory=inventory_id(ex),
                    staged=staged_at, claim_token=token, frozen=frozen, accepted=False)
            ST.update_state(rec, "keys", "in_use", "cold")
            kept = True
            RM.store_op("sent", dict(ws=real["ws"], step=real["params"]["step"], to=name,
                                     virtual=mounted["virtual"], token=token, writable=ex["writable"]))
            if cancelled():
                return None
            if add:
                r = RM.rtq(name, f"add --nice {int(nice)} --frozen-stdin", input=json.dumps([submitted]), identify_bundle=True)
                if r is not None and (r[0] == proto.EXIT["spec_refused"] or
                                      r[0] == proto.EXIT["refused"] and r[1].startswith(proto.VERIFY_REFUSED)):
                    refuse(name, key, RM.err_tail(r[1]), say, bundle=r[2])
                    return None
            else:  # restage: clear the missing-input marker so the task can claim again
                r = RM.rtq(name, f"input-ok -- {shlex.quote(key)}")
            if r is None or r[0]:
                label = M.label(name)
                edit = f"add to the {label} queue" if add else f"clear the missing-input marker on {label}"
                raise RuntimeError(f"could not {edit}: {RM.queue_error(r, 300)}")
            if add and not any(line == f"exists, skipped: {key}"
                               or re.fullmatch(r"added:\s+-?\d+\s+" + re.escape(key) + r" \(.*\)", line)
                               for line in r[1].splitlines()):
                raise RelayError(f"{key}: executor did not acknowledge its staged definition")

            accept(name, {key: (token, staged_at)})
            say(r[1] if add else r[1] or "no missing-input marker over there")
            return key
    finally:
        if checked and not kept:
            ST.update_state(lambda st: ST.chill(st, name, roots), "keys", "cold")


def meta_op(name, what, data, n):
    """A staging's file lists, checks and small writes (export on the store when name is None; have, place over there), each
    bounded by proto.META_TIMEOUT and n files → its result; running out of time or failing → RelayError (the staging is retried)."""
    t = min(proto.META_MAX, proto.META_TIMEOUT + proto.META_PER_FILE * n) if n else proto.META_MAX
    try:
        return RM.store_op(what, data, timeout=t) if name is None else RM.op(name, what, data, timeout=t)
    except RM.OldBundle:
        raise
    except RuntimeError as e:
        raise RelayError(f"{what} did not finish within {proto.span(t)} or failed (will retry): {e}") from None


def lock_path(name):
    return os.path.join(ST.DIR, proto.STAGE_LOCK.format(proto.safe(name)))


@contextlib.contextmanager
def target_lock(name, say=print, wait=True, who=None, give_up=None):
    """Input work for one executor (have → push → place → record, and cleanup's gc) runs one at a time across hub processes:
    cleanup never removes a file a staging has just found there. Yields True once held; wait=False yields False at once when
    another holds it. While waiting, give_up() is asked every proto.STAGE_POLL: true → yields False. The holder writes
    who (its task key; None: cleanup), its pid and since into the lock file (lock_holder)."""
    p = lock_path(name)
    f = C.flock(p, False)
    if f is None and wait:
        say(f"another transfer to {M.label(name)} is running, waiting for it")
        asked = time.time()
        while f is None:
            time.sleep(proto.LOCK_WAIT)
            f = C.flock(p, False)
            if f is None and give_up and time.time() - asked >= proto.STAGE_POLL:
                if give_up():
                    break
                asked = time.time()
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


def refused(st, name):
    """Tasks whose spec the executor's queue refused at staging → {key: dict(bundle in use there then, err, since)}."""
    return ((st or {}).get("refused") or {}).get(name) or {}


def keep_refused(st, name, bundle):
    """Forget the executor's refusals made with a bundle other than the one now in use (it reads specs anew)."""
    if bundle and refused(st, name):
        st["refused"][name] = {k: r for k, r in st["refused"][name].items() if r.get("bundle") == bundle}


def refuse(name, key, err, say=print, *, bundle=None):
    """Record a refusal against evidence from the executing bundle, not a later symlink."""
    if not bundle:
        raise RelayError(f"{key}: spec refused by an unknown bundle; retry after reading the executor")
    active = RM.current_bundle(name)
    err = proto.log_line(err)
    if active != bundle:
        say(f"{key}: an earlier bundle refused the spec; do not mark the current bundle as refusing it")
        return

    def record(st):
        st.setdefault("refused", {}).setdefault(name, {})[key] = dict(bundle=bundle, err=err, since=time.time())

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
    why = WS.wait_reasons([key], tasks, WS.blocking_keys(tasks, None, placed)).get(key)
    if why:
        say(f"{key}: {why}; not sending it")
    return bool(why)


def holds(st, name):
    """Tasks whose staging to name waits for others there to finish (in_use) → {key: dict(by, why, since)}."""
    return ((st or {}).get("in_use") or {}).get(name) or {}


def hold(name, key, users, say=print, *, why=None):
    why = why or f"files it needs changed on the store while {', '.join(users[:3])} on {M.label(name)} still reads the old ones; sent once they finish"
    ST.update_state(lambda st: st.setdefault("in_use", {}).setdefault(name, {}).update({key: dict(by=users, why=why, since=time.time())}), "in_use")
    say(f"{key}: {why}")


def unhold(st, name, key):
    """Forget key's hold on name, and holds none of whose tasks is staged there any more."""
    h, keys = holds(st, name), ST.keys_of(st, name)
    for k in [k for k, v in h.items() if k == key or not any(b in keys for b in v.get("by") or [])]:
        h.pop(k)
    if "in_use" in st and not h:
        st["in_use"].pop(name, None)
        if not st["in_use"]:
            st.pop("in_use")


def inventory_id(ex):
    """Bind resends to the exact directories, links, paths and file versions used for staging."""
    members = [[r, n, mt, digest] for r, n, mt, _, digest, _ in ex["files"]]
    body = [ex["out"], ex["shared"], ex["dirs"], sorted(ex["links"]), sorted(members)]
    return hashlib.sha256(json.dumps(body, separators=(",", ":")).encode()).hexdigest()


def resend(name, say=print):
    """Recover lost acknowledgements without adding or editing any executor task."""
    with target_lock(name, wait=False) as held:
        if not held:
            raise RelayError(f"{name}: staging is active; try resending after it finishes")
        return _resend(name, say)


def _resend(name, say):
    keys = ST.keys_of(ST.load_state("keys"), name)
    specs, sent = [], {}
    for key, k in keys.items():
        try:
            if k.get("dropped") or k.get("drop_pending") or not k.get("claim_token") or not ST.placement_id(name, key, k):
                raise RelayError("no verifiable placement")
            check_claim(name, key, k["claim_token"])
            real = saved_definition(key, k, worker=False)
            spec = S.sendable(saved_definition(key, k, worker=True))
            if not k.get("inventory") or inventory_id(RM.store_op("export", dict(spec=real))) != k["inventory"]:
                raise RelayError("no matching inventory; stage it again")
        except (RelayError, RuntimeError, S.SpecError, KeyError) as e:
            say(f"{key} not verified: {e}")
            continue
        specs.append(spec)
        sent[key] = (k["claim_token"], k["staged"])
    if not specs:
        say("no staged tasks to verify")
        return
    r = RM.rtq(name, "add --nice 0 --frozen-stdin --verify-only", input=json.dumps(specs))
    if r is None or (r[0] and (r[0] not in (proto.EXIT["spec_refused"], proto.EXIT["refused"])
                               or not any(line.startswith(proto.VERIFY_REFUSED) for line in r[1].splitlines()))):
        raise RuntimeError(f"could not verify specs on {M.label(name)}: {RM.queue_error(r, 300)}")
    replies = set(r[1].splitlines())
    matched = {k: v for k, v in sent.items() if f"exists, skipped: {k}" in replies}
    if not r[0] and len(matched) != len(sent):
        raise RelayError(f"{name}: executor did not confirm every frozen definition")
    if matched:
        accept(name, matched)
    say(r[1])


# ---------------- fetch (queued in the hub's IO group; data moves between the store and the executor) ----------------
def pipeline_mounts(real):
    if not real.get("ws"):
        raise RelayError("missing mounted workspace")
    try:
        S.check_pipeline(real)
    except S.SpecError as e:
        raise RelayError(str(e)) from None
    return real["params"]["mounted"]


def fetch(name, key, say=print, token=None, *, placement=None, partial=None):
    """Results finished over there → the store data dir (site_ops list on the remote side, pull on the store, verify, place).
    Any failure (not done, cannot list, pull or verify) raises RelayError. Use the frozen placement even after the Hub drops the key.
    Never drop a completed executor copy before confirming its publication."""
    k = ST.keys_of(ST.load_state("keys"), name).get(key)
    if placement and ST.placement_id(name, key, k) != placement:
        raise RelayError(f"{key}: the orphan result's placement is no longer current")
    check_claim(name, key, token)
    if k and not placement and k.get("claim_token") != token:
        raise RelayError(f"{key}: the staging record belongs to a different claim")
    if not k:
        lookup(key)  # Distinguish a missing task from one awaiting placement.
        raise RelayError(f"no record of {key} staged to {M.label(name)}")
    real = saved_definition(key, k, worker=False)
    mounted = pipeline_mounts(real)
    if partial and (placement or not token):
        raise RelayError("partial sync requires an assigned mounted workspace")
    if placement and not k.get("claim_token"):
        raise RelayError("orphan has no original claim token")
    request = dict(out=real["out"], key=key, marker=real["done"][0],
                   rw_targets=[m["target"] for m in mounted["mounts"] if m["mode"] == "rw"])
    try:
        res = RM.op(name, "list", request)
    except RuntimeError as e:
        raise RelayError(f"could not list outputs of {key}: {e}") from None
    if not res["done"] and not partial:
        raise RelayError(f"{key} is not done on {M.label(name)} yet")
    # cmd_release checks for a running fetch under the same lock. Once accepted here,
    # the assignment cannot change while the store verifies and commits the results.
    record = (token, k.get("staged")) if not partial and token and k.get("claim_token") == token else None
    with taskq.Lock():
        check_claim(name, key, token)
        if not token and (taskq.claim_info(key) or {}).get("token"):
            raise RelayError(f"{key}: results belong to a previous claim")
        if record:
            store = taskq.ST()
            ST.fetch_receipt(name, key, *record, connection=store.conn() if store.db else None)
    with contextlib.ExitStack() as guard:
        if placement:
            guard.enter_context(target_lock(name))
            current = ST.keys_of(ST.load_state("keys"), name).get(key)
            if ST.placement_id(name, key, current) != placement or taskq.claim_info(key) is not None:
                raise RelayError(f"{key}: the orphan placement changed while listing results")
            ST.orphan_receipt(name, key, placement)
        try:
            r = RM.store_op("pull", dict(frm=name, spec=real, items=res["items"], links=res["links"],
                                         token=k.get("claim_token"), placement=placement,
                                         mounted_dirs=res["mounted_dirs"], partial=partial),
                            timeout=proto.MOVE_TIMEOUT, say=say)
        except RuntimeError as e:
            raise RelayError(f"could not fetch {key} to the store: {e}") from None
        if (not isinstance(r, dict) or any(type(r.get(k)) is not int or r[k] < 0 for k in ("files", "links"))
                or not isinstance(r.get("deleted"), list)):
            raise RelayError(f"{key}: the Store did not provide a valid completion acknowledgement")
        proof = proto.result_receipt(token or placement, name, real, res["items"], res["links"], res.get("mounted_dirs")) if token or placement else None
        if proof and r.get("receipt") != proof:
            raise RelayError(f"{key}: the Store did not confirm the exact result inventory and generation; update its bundle before retrying")
        if placement:
            if taskq.claim_info(key) is not None:
                raise RelayError(f"{key}: the task was reassigned before its orphan receipt; retaining the executor copy")
            ST.orphan_receipt(name, key, placement, proof)
    if partial:
        check_claim(name, key, token)

        def mark_sync(st):
            row = ST.keys_of(st, name).get(key)
            if not row or row.get("claim_token") != token or row.get("staged") != k.get("staged"):
                raise RelayError("assignment changed while synchronizing failed task")
            row["synced_failure"] = partial

        ST.update_state(mark_sync, "keys")
    if record:
        check_claim(name, key, token)
        ST.fetch_receipt(name, key, *record, confirmed=True)
    say(f"{key} fetched {r['files']} files and {r['links']} links" + (f", deleted {len(r['deleted'])}" if r.get("deleted") else ""))


# ---------------- drop the remote task ----------------
class PathsLeft(Exception):
    """The remote task was dropped but its paths were not: mark it dropped in the record and relay.plan retries next pass."""


def abandon(name, key, token, staged):
    """A cancelled stage ended without queueing its task. Never touch a successor or delete results."""
    with target_lock(name, wait=False) as held:
        if not held or key in RM.op(name, "states", None):
            raise RelayError(f"{key}: staging may have queued it on {name}; retry next pass")

        def retire(st):
            keys = ST.keys_of(st, name)
            rec = keys.get(key)
            if not rec:
                return
            if (rec.get("claim_token"), rec.get("staged")) != (token, staged):
                raise RelayError(f"{key}: placement on {name} changed; retry next pass")
            del keys[key]
            unhold(st, name, key)
            ST.chill(st, name, ST.inputs_of(rec))
        ST.update_state(retire, "keys", "in_use", "cold")


def drop_remote(name, key, gone=False, *, expected=None, idle=None):
    """Drop the remote task (taskq.py remove checks under the lock that nobody claimed it), then remove its outputs, cleanup
    paths and logs that no other task uses; its input paths no other task uses go cold (cleanup removes them when space runs
    low; staging reuses them). For idle handbacks, the executor must recheck its own (added, state) and progress.
    Finally its record goes → error text or None."""
    with target_lock(name, wait=False) as held:
        if not held:
            return "the executor's staging lock is busy"
        return _drop_remote(name, key, gone, expected, idle)


def _drop_remote(name, key, gone, expected, idle):
    supported = ST.keys_of(ST.load_state("keys"), name).get(key) or {}
    token, staged = supported.get("claim_token"), supported.get("staged")
    if expected is not None and (not supported or (token, staged) != expected):
        return "the executor placement changed after planning"
    retry = token and supported.get("drop_pending") == token
    # A lost reply can never turn an idle handback into an unconditional removal.
    retry_idle = retry and "drop_if_idle" in supported
    command = "remove"
    if retry_idle or idle is not None:
        if retry_idle:
            idle = supported["drop_if_idle"]
        if not isinstance(idle, (list, tuple)) or len(idle) != 2:
            return "invalid idle check"
        added, state = idle
        if (not token or not staged or type(added) not in (int, float) or not 0 < added < float("inf")
                or state not in proto.UNCLAIMED):
            return "cannot confirm the idle executor task"
        command += f" --if-idle {added} {state}"

    def update(st, pending):
        row = ST.keys_of(st, name).get(key)
        if row is None or (row.get("claim_token"), row.get("staged")) != (token, staged):
            return
        if pending:
            row["drop_pending"] = token
            if idle is not None:
                row["drop_if_idle"] = idle
        else:
            row.pop("drop_pending", None)
            row.pop("drop_if_idle", None)

    if not gone or retry or idle is not None:
        if token:
            ST.update_state(lambda st: update(st, True), "keys")
        r = RM.rtq(name, f"{command} -- {shlex.quote(key)}")
        # Only a guarded retry can confirm an earlier lost acknowledgement. Never infer it from a usage error.
        absent = r and r[0] == proto.EXIT["gone"] and (idle is None or retry_idle and r[1] == f"idle check: absent {key}")
        if not r or (r[0] != 0 and not absent):
            if r and token:  # definite refusal; a timeout retains the intent for the next pass
                ST.update_state(lambda st: update(st, False), "keys")
            return f"task not removed, paths left: {RM.queue_error(r)}"
    ST.update_state(lambda st: (ST.keys_of(st, name).get(key) or {}).update(dropped=time.time()), "keys")
    keys = ST.keys_of(ST.load_state("keys"), name)
    k = keys.get(key) or {}
    ins = ST.inputs_of(k)
    paths = ST.droppable(keys, key, ST.paths_of(k) - ins)
    try:
        RM.op(name, "drop", dict(paths=paths, logs=proto.safe(key)))
    except (RuntimeError, OSError) as e:
        raise PathsLeft(str(e)[-150:]) from e

    def fin(st):
        ST.keys_of(st, name).pop(key, None)
        ST.chill(st, name, {p for p in ins if not any(C.under(p, x) for x in paths)})
    ST.update_state(fin, "keys", "cold")
    return None

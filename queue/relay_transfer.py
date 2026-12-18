"""Relay: stage data from the store to an executor, fetch finished results back to the store,
and drop a remote task and its results. The hub only coordinates: everything that reads or writes data runs on the
store or the executor (relay_remote.op / store_op, queue/site_ops.py), and data moves directly between them, never through the
hub's disk. Inputs are plain files at the store data dir's relative paths under R/data, shared by path between the tasks
on one executor; a file counts as there when it has the store's size and mtime."""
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
import events  # noqa: E402
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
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
        if taskq.bad_lines():
            raise RelayError(f"{key}: cannot confirm its absence from an incomplete hub queue")
        raise Gone(f"no {key} in the hub queue")
    s = taskq.spec_of(task)
    if s is None:
        raise RelayError(f"{key}: the queued definition cannot be read")
    return s


def remote_spec(real, ex, name=None):
    """Keep the submitted command and pin this placement's managed environments."""
    spec = (ex.get("spec") or S.sendable(
        real if real["params"] == ex["params"] else S.resolve(real["recipe"], ex["params"])))
    if name is None:
        return spec
    pins = M.environment_pins(name, S.envs_of(spec))
    return dict(spec, env_pins=pins) if pins else spec


def frozen_placement(store, worker):
    """Private placement data, not display metadata: preserve exact submitted definitions."""
    plain = S.sendable(store)
    return dict(version=1, store=store, **({"worker": worker} if worker != plain else {}))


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
        spec = S.resolve(k["recipe"], k["params"])
        if list(S.outputs(spec)["outs"]) != list(k.get("outs") or []):
            raise RelayError(f"{key}: cannot reconcile the legacy output layout")
    if spec["key"] != key:
        raise RelayError(f"{key}: recorded placement resolves to a different task")
    return spec


def check_claim(name, key, token):
    """A queued transfer belongs to one hub assignment, even when its successor uses the same machine."""
    if token:
        ci = taskq.claim_info(key) or {}
        if ci.get("token") != token or name and ci.get("worker") != name:
            raise RelayError(f"{key}: {name} no longer holds this claim")


def unwanted(name, key, say=print):
    """Does the hub queue no longer want this task sent to the executor (stopped, released or claimed elsewhere)? Says why."""
    why = taskq.unwanted(key, name)
    if why:
        say(f"{key} is {why} in the hub queue; not sending it to {RM.conf(name)['label']}")
    return bool(why)


def stage(name, key, nice=None, add=True, say=print, token=None):
    """Store data → remote (same relative paths as the store data dir); when add, also add it to the remote queue → key.
    Its input paths leave cold first (cleanup no longer removes them); under target_lock the files not there yet (have) are
    pushed by the store, the texts written and every file checked (place): anything still missing → RelayError (the stage is
    retried; the file lists and checks are bounded by meta_op). A task the hub queue no longer wants there (unwanted) is not sent:
    asked before the transfer, while waiting for the lock, and again once the data is over there, before anything is placed or
    added (→ None: the next pass decides what happens to it). Leaving
    without a record puts its input paths no task uses back into cold, files pushed this time included. A workspace step that waits
    for another workspace (waiting), or whose files would replace ones another unfinished task there reads (in_use, holds), is not
    sent (→ None). A workspace copy's links are made (site_ops ws_links) once their targets are placed."""
    def cancelled():
        check_claim(name, key, token)
        if add and (why := taskq.assignment_block(name)):
            say(f"{key}: staging paused before queueing: {why}")
            return True
        return add and unwanted(name, key, say)

    if cancelled():
        return None
    real = lookup(key)
    ex = meta_op(None, "export", dict(spec=real), 0)
    mounted = real.get("ws") and real["params"].get("mounted")
    if mounted and "mounted_dirs" not in ex:
        raise RelayError("store bundle does not support mounts yet")
    if real.get("ws") and waiting(key, real["ws"], ex, say, explicit=bool(mounted)):
        return None
    lay = layout(ex)
    views, placed, outs, cleanup = lay["views"], lay["placed"], lay["outs"], lay["cleanup"]
    ST.update_state(lambda st: ST.warm(st, name, views + placed), "cold")
    kept = False
    try:
        want = [[rel, size, mtime] for rel, size, mtime, _ in ex["files"]]
        src = {rel: p for rel, _, _, p in ex["files"]}
        with target_lock(name, say, who=key, give_up=cancelled) as held:
            if not held:
                return None
            staged = ST.keys_of(ST.load_state("keys"), name)
            check_overlap(name, key, views + placed + outs, staged)
            readers = output_readers(key, outs, staged)
            if readers:
                label = RM.conf(name)["label"]
                hold(name, key, readers, say, why=f"its output overlaps inputs still reserved by {', '.join(readers[:3])} on {label}")
                return None
            request = dict(files=want, copy=bool(real.get("ws")))
            if mounted:
                request["mounted_dirs"] = ex["mounted_dirs"]
            if add and real.get("ws"):
                out = outs[0]
                members = {p for p in (*src, *ex["texts"], *(x[0] for x in ex.get("links") or ())) if p != out and C.under(p, out)}
                request["workspace_manifest"] = dict(out=out, members=sorted(members))
            miss = meta_op(name, "have", request, len(want))
            if "workspace_manifest" in request:
                if not isinstance(miss, dict) or not miss.get("workspace_checked"):
                    raise RelayError("executor did not confirm the workspace inventory; update its bundle before staging")
                if mounted and not miss.get("mounted"):
                    raise RelayError("executor bundle does not support mounts yet")
                miss = miss["missing"]
            say(f"{key}: {len(want)} input files, {len(miss)} not over there yet")
            users = in_use(name, key, miss, bool(real.get("ws"))) if miss else []
            if users:
                hold(name, key, users, say)
                return None
            if miss:
                bad = RM.store_op("push", dict(to=name, files=[[r, src[r]] for r in miss], into="data", copy=bool(real.get("ws"))),
                                  timeout=proto.MOVE_TIMEOUT, say=say)
                if bad:
                    raise RelayError(f"{len(bad)} files were not transferred (will retry): {bad[:3]}")
            if cancelled():  # stopped or released while its data was moving (which can take hours)
                return None
            reply = meta_op(name, "place", dict(texts=ex["texts"], **request), len(want) + len(ex["texts"]))
            if "workspace_manifest" in request and not reply.get("workspace_checked"):
                raise RelayError("executor did not confirm the workspace inventory; update its bundle before staging")
            left = reply["missing"]
            if left:
                raise RelayError(f"{len(left)} input files of {key} are not over there after the transfer (will retry): {left[:3]}")
            if ex.get("links"):
                left = meta_op(name, "ws_links", dict(out=outs[0], links=[[r, to] for r, to, _ in ex["links"]]), len(ex["links"]))["missing"]
                if left:
                    raise RelayError(f"{len(left)} link targets of {key} are not over there (will retry): {left[:3]}")
            say(f"inputs placed over there ({len(want)} files, views {', '.join(views) or 'none'})")

            if cancelled():
                return None

            submitted = remote_spec(real, ex, name)
            frozen = frozen_placement(real, submitted)
            staged_at = time.time()

            def rec(st):
                unhold(st, name, key)
                ST.warm(st, name, views + placed)
                st.setdefault("keys", {}).setdefault(name, {})[key] = dict(
                    recipe=real["recipe"], params=ex["params"], inputs=real.get("inputs") or [], staged=staged_at, views=views,
                    placed=placed, outs=outs, cleanup=cleanup, files=ST.put_files(src), claim_token=token, frozen=frozen, accepted=False)
            ST.update_state(rec, "keys", "in_use", "cold")
            kept = True
            if real.get("ws"):
                RM.store_op("sent", dict(ws=real["ws"], step=real["params"].get("step"), to=name,
                                         **(dict(virtual=mounted["virtual"], token=token, writable=ex["writable"]) if mounted else {}),
                                         files=[[os.path.relpath(rel, outs[0]), size, mtime] for rel, size, mtime, _ in ex["files"] if C.under(rel, outs[0])],
                                         links=[[os.path.relpath(r, outs[0]), to] for r, to, _ in ex.get("links") or []]))
            if cancelled():
                return None
            if add:
                r = RM.rtq(name, f"add --nice {int(nice)} --spec-stdin", input=json.dumps([submitted]), identify_bundle=True)
                if r is not None and r[0] == proto.EXIT["spec_refused"]:
                    refuse(name, key, RM.err_tail(r[1]), say, bundle=r[2])
                    return None
            else:  # restage: clear the missing-input marker so the task can claim again
                r = RM.rtq(name, f"input-ok -- {shlex.quote(key)}")
            if r is None or r[0]:
                label = RM.conf(name)["label"]
                edit = f"add to the {label} queue" if add else f"clear the missing-input marker on {label}"
                raise RuntimeError(f"could not {edit}: {RM.queue_error(r, 300)}")
            if add and not any(line in (f"spec replaced: {key}", f"exists, skipped: {key}")
                               or re.fullmatch(r"added:\s+-?\d+\s+" + re.escape(key) + r" \(.*\)", line)
                               for line in r[1].splitlines()):
                raise RelayError(f"{key}: executor did not acknowledge its staged definition")

            def accepted(st):
                row = ST.keys_of(st, name).get(key)
                if row and (row.get("claim_token"), row.get("staged")) == (token, staged_at):
                    row["accepted"] = True

            ST.update_state(accepted, "keys")
            say(r[1] if add else r[1] or "no missing-input marker over there")
            return key
    finally:
        if not kept:
            ST.update_state(lambda st: ST.chill(st, name, views + placed), "keys", "cold")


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
        say(f"another transfer to {RM.conf(name)['label']} is running, waiting for it")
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
    L, who = RM.conf(name)["label"], h.get("who")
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
    say(f"the {RM.conf(name)['label']} queue (bundle {bundle}) refused the spec for {key}: {err}; handed back until it switches bundles")


def waiting(key, path, ex, say=print, *, explicit=False):
    """A workspace step about to be sent (ex: its export): record the other workspaces its links point into now (ws.put_linked), then
    → whether it waits for another workspace (ws.wait_reasons; the next pass hands it back, with the reason)."""
    import ws as WS
    external = (t for _, _, t in ex.get("links") or [] if not C.under(t, path))
    if not explicit:
        WS.put_linked(path, sorted({o for o in map(WS.owner, external) if o and o != path}))
    why = WS.wait_reasons([key], taskq.read_tasks(), WS.relay_keys()).get(key)
    if why:
        say(f"{key}: {why}; not sending it")
    return bool(why)


def in_use(name, key, miss, ws):
    """Files about to be (re)placed for key (miss) that another unfinished task on name reads (its views and placed inputs), when a
    workspace step is on either side (a link's target changed while a task there still uses the old one) → those tasks."""
    users = []
    for r, k in ST.keys_of(ST.load_state("keys"), name).items():
        if r == key or not (ws or k.get("recipe") == proto.WS_RECIPE):
            continue
        ins, vs, outs = set(k.get("placed") or []), k.get("views") or [], k.get("outs") or []
        if any((m in ins or any(C.under(m, v) for v in vs)) and not any(C.under(m, o) for o in outs) for m in miss):
            users.append(r)
    if not users:
        return []
    states = RM.op(name, "states", None)
    return sorted(r for r in users if states.get(r) not in (None, "done"))


def holds(st, name):
    """Tasks whose staging to name waits for others there to finish (in_use) → {key: dict(by, why, since)}."""
    return ((st or {}).get("in_use") or {}).get(name) or {}


def hold(name, key, users, say=print, *, why=None):
    why = why or f"files it needs changed on the store while {', '.join(users[:3])} on {RM.conf(name)['label']} still reads the old ones; sent once they finish"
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


def check_overlap(name, key, paths, keys=None):
    """Under target_lock: protect the previous owner's outputs until its transfer record is retired.
    A done marker on the executor does not imply the store has received its results."""
    keys = ST.keys_of(ST.load_state("keys"), name) if keys is None else keys
    hit = []
    for r, k in keys.items():
        if r == key:
            continue
        outs = set(k.get("outs") or [])
        anc = ST.ancestors(outs)
        if any(ST.overlaps(p, outs, anc) for p in paths):
            hit.append(r)
    if hit:
        raise RelayError(f"paths for {key} overlap outputs of {', '.join(hit)} on {RM.conf(name)['label']}, not staging")


def output_readers(key, outputs, staged):
    """Check both ancestry directions before exposing a writer, even when all its inputs are warm."""
    if not outputs:
        return []
    readers = []
    for other, placement in staged.items():
        if other == key:
            continue
        paths = ST.inputs_of(placement)
        ancestors = ST.ancestors(paths)
        if any(ST.overlaps(path, paths, ancestors) for path in outputs):
            readers.append(other)
    return sorted(readers)


def layout(ex):
    """export result → where its inputs sit over there: dict(views, placed (files and texts outside views), outs, cleanup), all
    relative to R/data."""
    views = [ST.safe_rel(v) for v in ex["views"]]
    rels = [f[0] for f in ex["files"]] + list(ex["texts"])
    placed = sorted({ST.safe_rel(r) for r in rels} - {r for r in rels if any(r.startswith(v + "/") for v in views)})
    return dict(views=views, placed=placed, outs=[ST.safe_rel(o) for o in ex["outs"]], cleanup=[ST.safe_rel(c) for c in ex["cleanup"]])


def resend(name, say=print):
    """Replace the specs of tasks staged to this machine in the remote queue (only existing ones, add nothing) with what staging
    would send now: the hub's current recipe and params (same lookup as stage, so taskq set on the hub reaches the executor);
    the params recorded at staging only when the key is gone from the hub. Not replaced: tasks whose input files, views, placed
    paths, outputs or cleanup paths changed since staging (stage them again), and specs that queue refuses (it keeps the old one). The recorded
    params follow what was sent."""
    with target_lock(name, wait=False) as held:
        if not held:
            raise RelayError(f"{name}: staging is active; try resending after it finishes")
        return _resend(name, say)


def _resend(name, say):
    keys = ST.keys_of(ST.load_state("keys"), name)
    specs, sent = [], {}
    for key, k in keys.items():
        try:
            try:
                real = lookup(key)
            except Gone:
                real = saved_definition(key, k, worker=False)
                spec = S.sendable(saved_definition(key, k, worker=True))
                rec, params = k["recipe"], k["params"]
                if not k.get("frozen"):
                    ex = RM.store_op("export", dict(spec=real))
                    if layout(ex) != {f: k.get(f) for f in ("views", "placed", "outs", "cleanup")}:
                        raise RelayError(f"{key}: cannot reconcile the legacy placement")
            else:
                ex = RM.store_op("export", dict(spec=real))
                lay = layout(ex)
                moved = (["files"] if sorted({f[0] for f in ex["files"]}) != ST.files_of(k) else []) + [
                    f for f in ("views", "placed", "outs", "cleanup") if lay[f] != k.get(f)]
                if moved:
                    raise RelayError(f"its inputs or outputs changed since staging ({', '.join(moved)}); stage it again")
                rec, params = real["recipe"], ex["params"]
                spec = remote_spec(real, ex, name)
                if k.get("frozen"):
                    previous = saved_definition(key, k, worker=True).get("env_pins")
                    current = spec.get("env_pins")
                    if previous and previous != current:
                        raise RelayError(f"{key}: the pinned environment changed; re-stage it explicitly")
        except (RelayError, RuntimeError, S.SpecError, KeyError) as e:
            say(f"{key} not updated: {e}")
            continue
        specs.append(spec)
        sent[key] = (k.get("claim_token"), k.get("staged"), dict(recipe=rec, params=params, frozen=frozen_placement(real, spec), accepted=True))
    if not specs:
        say("no staged tasks to update")
        return
    r = RM.rtq(name, "add --nice 0 --spec-stdin --update-only", input=json.dumps(specs))
    if (r is None or r[0] not in (0, proto.EXIT["spec_refused"], proto.EXIT["refused"])
            or r[0] == proto.EXIT["refused"] and not any(line.startswith((proto.REPLACE_REFUSED, "not in queue, not replaced: "))
                                                         for line in r[1].splitlines())):
        raise RuntimeError(f"could not replace specs on {RM.conf(name)['label']}: {RM.queue_error(r, 300)}")
    acknowledged = {ln[len(prefix):] for ln in r[1].splitlines()
                    for prefix in ("spec replaced: ", "exists, skipped: ") if ln.startswith(prefix)}

    def rec_sent(st):
        have = ST.keys_of(st, name)
        for key in acknowledged & sent.keys():
            token, staged, updated = sent[key]
            if key in have and (have[key].get("claim_token"), have[key].get("staged")) == (token, staged):
                have[key].update(updated)
    ST.update_state(rec_sent, "keys")
    say(r[1] or "nothing to replace")


# ---------------- fetch (queued in the hub's IO group; data moves between the store and the executor) ----------------
def fetch(name, key, say=print, token=None, *, placement=None, partial=None):
    """Results finished over there → the store data dir (site_ops list on the remote side, pull on the store, verify, place).
    Any failure (not done, cannot list, pull or verify) raises RelayError. A key gone from the hub queue and the experiment table
    is fetched by the recipe and params it was sent with: finished results are brought back before they are dropped over there."""
    k = ST.keys_of(ST.load_state("keys"), name).get(key)
    if placement and ST.placement_id(name, key, k) != placement:
        raise RelayError(f"{key}: the orphan result's placement is no longer current")
    check_claim(name, key, token)
    if token and k and k.get("claim_token") not in (None, token):
        raise RelayError(f"{key}: the staging record belongs to a different claim")
    try:
        real = lookup(key)
    except Gone:
        if not k:
            raise
        real = saved_definition(key, k, worker=False)
    if not k:
        raise RelayError(f"no record of {key} staged to {RM.conf(name)['label']}")
    o = S.outputs(real)
    mounted = real.get("ws") and real["params"].get("mounted")
    if partial and (not mounted or placement or not token):
        raise RelayError("partial sync requires an assigned mounted workspace")
    if mounted:
        o["rw_targets"] = [m["target"] for m in mounted["mounts"] if m["mode"] == "rw"]
    try:
        res = RM.op(name, "list", dict(o, out=real["out"], outs=k.get("outs") or o["outs"], key=key, inputs=ST.files_of(k)))
    except RuntimeError as e:
        raise RelayError(f"could not list outputs of {key}: {e}") from None
    if mounted and "mounted_dirs" not in res:
        raise RelayError("executor did not report mounted inventory")
    if not res["done"] and not partial:
        raise RelayError(f"{key} is not done on {RM.conf(name)['label']} yet")
    if real.get("ws") and not res.get("workspace"):
        raise RelayError(f"{key}: incomplete workspace listing, wait for {name} to switch to the current bundle")
    if res["bad"]:
        raise RelayError(f"outputs of {key} contain links pointing elsewhere (not into the data dir or this task's inputs): {res['bad'][:3]}")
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
            r = RM.store_op("pull", dict(frm=name, spec=real, items=res["items"], links=res["links"], token=token or placement,
                                         **(dict(mounted_dirs=res["mounted_dirs"], partial=partial) if mounted else {})),
                            timeout=proto.MOVE_TIMEOUT, say=say)
        except RuntimeError as e:
            raise RelayError(f"could not fetch {key} to the store: {e}") from None
        if (not isinstance(r, dict) or any(type(r.get(k)) is not int or r[k] < 0 for k in ("files", "links"))
                or not isinstance(r.get("deleted", []), list) or not isinstance(r.get("conflicts", []), list)
                or any(not isinstance(pair, (tuple, list)) or len(pair) != 2 or not isinstance(pair[1], str)
                       for pair in r.get("conflicts", []))):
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
    if r.get("conflicts"):
        both = [b for _, b in r["conflicts"]]
        msg = (f"{key}: {len(both)} files changed both in the workspace dir and on {RM.conf(name)['label']} since it was sent; the "
               f"workspace's stay, the executor's are beside them: {', '.join(both[:5])}{' ...' if len(both) > 5 else ''}")
        say(msg)
        events.add("relay", msg, key=key, site=name)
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


def drop_remote(name, key, gone=False, *, expected=None):
    """Drop the remote task (taskq.py remove checks under the lock that nobody claimed it), then remove its outputs, cleanup
    paths and logs that no other task uses; its input paths no other task uses go cold (cleanup removes them when space runs
    low; staging reuses them). Finally its record goes → error text or None."""
    with target_lock(name, wait=False) as held:
        if not held:
            return "the executor's staging lock is busy"
        return _drop_remote(name, key, gone, expected)


def _drop_remote(name, key, gone, expected):
    supported = ST.keys_of(ST.load_state("keys"), name).get(key) or {}
    token, staged = supported.get("claim_token"), supported.get("staged")
    if expected is not None and (not supported or (token, staged) != expected):
        return "the executor placement changed after planning"

    def update(st, pending):
        row = ST.keys_of(st, name).get(key)
        if row is None or (row.get("claim_token"), row.get("staged")) != (token, staged):
            return
        if pending:
            row["drop_pending"] = token
        else:
            row.pop("drop_pending", None)

    if not gone or (token and supported.get("drop_pending") == token):
        if token:
            ST.update_state(lambda st: update(st, True), "keys")
        r = RM.rtq(name, f"remove -- {shlex.quote(key)}")
        if not r or r[0] not in (0, proto.EXIT["gone"]):  # gone: the task no longer exists there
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

"""Relay: stage data from the store to an executor, fetch finished results back to the store, archive them to the backup
machine, and drop a remote task and its results. The hub only coordinates: everything that reads or writes data runs on the
store or the executor (relay_remote.op / store_op, queue/site_ops.py), and data moves directly between them, never through the
hub's disk. Remote paths match the store's data dir; data is stored as blobs by sha256 (see relay_remote.py)."""
import contextlib
import fcntl
import json
import os
import shlex
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import proto  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402

PIN_EVERY = 3600  # rewrite the pin this often while staging (remote cleanup only honours pins younger than proto.PIN_TTL)
MOVE_TIMEOUT = 3 * 86400  # max run time for one stage, fetch or archive (the tunnel stops after STALL seconds without progress)


class Gone(RelayError):
    """Neither the experiment table nor the hub queue has this key."""


# ---------------- staging (runs in the hub's wait group) ----------------
def lookup(key):
    s = S.lookup(key)
    if s is None:
        raise Gone(f"no {key} in the hub queue or the experiment table")
    return s if s.get("exp") else S.resolve(s["recipe"], s["params"])


def unwanted(name, key, say=print):
    """Does the hub queue no longer want this task sent to the executor (stopped, released or claimed elsewhere)? Says why."""
    why = taskq.unwanted(key, name)
    if why:
        say(f"{key} is {why} in the hub queue; not sending it to {RM.conf(name)['label']}")
    return bool(why)


def stage(name, key, nice=None, add=True, say=print):
    """Store data → remote (same relative paths as the store data dir); when add, also add it to the remote queue. → key.
    A task the hub queue no longer wants there (unwanted) is not sent: asked before the transfer and again once the data is over
    there, before anything is placed or added (None, as when there is no job slot: the next pass decides what happens to it)."""
    if add and unwanted(name, key, say):
        return None
    real = lookup(key)
    ex = RM.store_op("export", dict(spec=real), timeout=MOVE_TIMEOUT)  # first export of new inputs hashes them all (can be tens of GB)
    links = layout(ex)["links"]
    with pinned(name, key, links.values(), say):  # remote cleanup will not remove these blobs before the view is built
        return _stage(name, key, nice, add, say, real, ex, links)


@contextlib.contextmanager
def pinned(name, key, hashes, say=print):
    """Remote cleanup will not remove these blobs while this runs (R/state/pins/<key>.json); refresh it periodically so it does
    not expire, and clear it on exit."""
    pin = proto.safe(key)
    want = dict(key=pin, hashes=sorted(set(hashes)))
    RM.op(name, "pin", want)
    stop = threading.Event()

    def refresh():
        while not stop.wait(PIN_EVERY):
            try:
                RM.op(name, "pin", want)
            except Exception:  # noqa: BLE001
                pass
    th = threading.Thread(target=refresh, daemon=True)
    th.start()
    try:
        yield
    finally:
        stop.set()
        th.join()
        try:
            RM.op(name, "pin", dict(key=pin, hashes=None))
        except RuntimeError as e:
            say(f"could not clear the pin for {key} ({e}); cleanup stops honouring it after {proto.span(proto.PIN_TTL)}")


_tl = threading.local()  # .held: executors whose target_lock this thread holds


@contextlib.contextmanager
def target_lock(name, say=print):
    """Blob work for one executor (missing → ingest → push → view) runs one at a time across hub processes: two stagings
    sharing files would otherwise both send the same blob and one replaces it under the other's check or view. Nested use in
    one thread does not lock again."""
    held = _tl.__dict__.setdefault("held", set())
    if name in held:
        yield
        return
    os.makedirs(ST.DIR, exist_ok=True)
    with open(os.path.join(ST.DIR, proto.STAGE_LOCK.format(proto.safe(name))), "a") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            say(f"another transfer to {RM.conf(name)['label']} is running, waiting for it")
            fcntl.flock(f, fcntl.LOCK_EX)
        held.add(name)
        try:
            yield
        finally:
            held.discard(name)


def ensure_blobs(name, files, say=print, src=None, what=None, n=None):
    """Files on src (default the store) as {sha256: [path relative to src's data dir or None, bytes, path on src]} → they all
    exist in the remote blobs → {sha256: remote path (R/blobs/<first two>/<sha256>, ~ not expanded)}. First ask what is
    missing; for those, try data dirs already on that machine (relay_remote.same_disk_srcs: by relative path, matching size and
    sha256, hard link on the same disk); the rest is sent by src (site_ops push). Caller pins first so cleanup leaves them alone.
    No CPU job slot → RM.NoSlot; not transferred → RelayError. Holds target_lock."""
    with target_lock(name, say):
        return _ensure_blobs(name, files, say, src, what, n)


def missing_timeout(n):
    """Seconds for site_ops missing over n files (proto.MISSING_TIMEOUT)."""
    return int(proto.MISSING_TIMEOUT[0] + proto.MISSING_TIMEOUT[1] * n)


def _ensure_blobs(name, files, say, src, what, n):
    miss = RM.op(name, "missing", sorted(files), timeout=missing_timeout(len(files)))
    say(f"{what or name}: {len(files) if n is None else n} files, {len(miss)} missing over there")
    if miss:
        got = set(RM.op(name, "ingest", dict(srcs=RM.same_disk_srcs(name), files={h: files[h][:2] for h in miss}),
                        timeout=3 * 3600, job=RM.conf(name).get("transfer_job")))
        miss = [h for h in miss if h not in got]
        say(f"ingested {len(got)} from data already over there, {len(miss)} still missing")
    if miss:
        src = src or M.store()
        bad = RM.op(src, "push", dict(to=name, files={h: files[h][2] for h in miss}), timeout=MOVE_TIMEOUT, say=say)
        if bad:
            raise RelayError(f"{len(bad)} files were not transferred or do not match (will retry)")
    return {h: f"{RM.root(name)}/{proto.blob(h)}" for h in files}


def refused(st, name):
    """Tasks whose spec the executor's queue refused at staging → {key: dict(bundle in use there then, err, since)}."""
    return ((st or {}).get("refused") or {}).get(name) or {}


def keep_refused(st, name, bundle):
    """Forget the executor's refusals made with a bundle other than the one now in use (it reads specs anew)."""
    if refused(st, name):
        st["refused"][name] = {k: r for k, r in st["refused"][name].items() if r.get("bundle") == bundle}


def refuse(name, key, err, say=print):
    """The executor's queue refused key's spec (its bundle cannot read it): record it with the bundle in use there; the relay
    hands the task back and does not send it there again until that executor switches bundles."""
    bid = RM.current_bundle(name)
    ST.update_state(lambda st: (keep_refused(st, name, bid), st.setdefault("refused", {}).setdefault(name, {}).update(
        {key: dict(bundle=bid, err=err, since=time.time())})))
    say(f"the {RM.conf(name)['label']} queue (bundle {bid}) refused the spec for {key}: {err}; handed back until it switches bundles")


def check_overlap(name, key, paths):
    """The paths this task will place overlap (same, parent or child) with outputs of another unfinished task on the same
    machine → RelayError, do not stage."""
    keys = ST.keys_of(ST.load_state(), name)
    hit = []
    for r, k in keys.items():
        if r == key:
            continue
        outs = set(k.get("outs") or [])
        anc = ST.ancestors(outs)
        if any(ST.overlaps(p, outs, anc) for p in paths):
            hit.append(r)
    if not hit:
        return
    states = RM.op(name, "states", None)
    busy = [r for r in hit if states.get(r) not in (None, "done")]
    if busy:
        raise RelayError(f"inputs for {key} overlap outputs of unfinished {', '.join(busy)} on {RM.conf(name)['label']}, not staging")


def layout(ex):
    """export result → where its inputs sit over there: dict(links={relative path: sha256}, views, placed (files outside views),
    outs, cleanup), all relative to R/data."""
    links = {rel: h for rel, h, *_ in ex["files"]}
    views = [ST.safe_rel(v) for v in ex["views"]]
    placed = sorted({ST.safe_rel(r) for r in list(links) + list(ex["texts"])} - {r for r in links if any(r.startswith(v + "/") for v in views)})
    return dict(links=links, views=views, placed=placed, outs=[ST.safe_rel(o) for o in ex["outs"]],
                cleanup=[ST.safe_rel(c) for c in ex["cleanup"]])


def _stage(name, key, nice, add, say, real, ex, links):
    lay = layout(ex)
    views, placed, outs, cleanup = lay["views"], lay["placed"], lay["outs"], lay["cleanup"]
    check_overlap(name, key, views + placed)
    with target_lock(name, say):  # the blobs stay as checked until the view links them
        try:
            ensure_blobs(name, {h: [inner, size, path] for _, h, size, inner, path in ex["files"]}, say, what=key, n=len(links))
        except RM.NoSlot as e:
            say(f"{e}; not staging this time, will retry on the next pass")
            return None
        if add and unwanted(name, key, say):  # stopped or released while its data was moving (which can take hours)
            return None
        now = time.time()
        ST.update_state(lambda st: st.setdefault("views", {}).setdefault(name, {}).update({v: now for v in views}))
        others = [k for r, k in ST.keys_of(ST.load_state(), name).items() if r != key]
        used = set().union(*[ST.paths_of(k) for k in others]) if others else set()
        clean = [v for v in views if not ST.overlaps(v, used, ST.ancestors(used))]  # extra old links in a view go only when no other task uses that view
        n = RM.op(name, "view", dict(views=views, clean=clean, links=links, texts=ex["texts"]))
    say(f"inputs placed over there ({n} files, views {', '.join(views) or 'none'})")

    def rec(st):
        st.setdefault("keys", {}).setdefault(name, {})[key] = dict(
            recipe=real["recipe"], params=ex["params"], inputs=real.get("inputs") or [], staged=time.time(), views=views,
            placed=placed, outs=outs, cleanup=cleanup, linkset=ST.put_links(links))
    ST.update_state(rec)
    if add:
        r = RM.rtq(name, f"add --nice {int(nice)} --spec-stdin", input=json.dumps([S.sendable(S.resolve(real["recipe"], ex["params"]))]))
        if r is not None and r[0] == proto.EXIT["spec_refused"]:
            refuse(name, key, RM.err_tail(r[1]), say)
            return None
        if r is None or r[0]:
            raise RuntimeError(f"could not add to the {RM.conf(name)['label']} queue: {RM.err_tail((r or [0, 'ssh unreachable'])[1])}")
        say(r[1])
    else:  # restage (the remote side reported missing inputs): clear the marker so it can claim again
        r = RM.rtq(name, f"input-ok -- {shlex.quote(key)}")
        if r is None or r[0]:
            raise RuntimeError(f"could not clear the missing-input marker on {RM.conf(name)['label']}: {RM.err_tail((r or [0, 'ssh unreachable'])[1])}")
        say(r[1] or "no missing-input marker over there")
    return key


def resend(name, say=print):
    """Replace the specs of tasks staged to this machine in the remote queue (only existing ones, add nothing) with what staging
    would send now: the hub's current recipe and params (same lookup as stage, so taskq set on the hub reaches the executor);
    the params recorded at staging only when the key is gone from the hub. Not replaced: tasks whose inputs changed since staging
    (the view over there is old; stage them again), and specs that queue refuses (it keeps the old one). The recorded params
    follow what was sent."""
    keys = ST.keys_of(ST.load_state(), name)
    specs, sent = [], {}
    for key, k in keys.items():
        try:
            real = lookup(key)
            ex = RM.store_op("export", dict(spec=real))
        except Gone:
            rec, params = k["recipe"], k["params"]
        except (RelayError, RuntimeError, S.SpecError) as e:
            say(f"{key} not updated: {e}")
            continue
        else:
            lay = layout(ex)
            moved = (["links"] if ST.links_id(lay["links"]) != k.get("linkset") else []) + [f for f in ("views", "placed") if lay[f] != k.get(f)]
            if moved:
                say(f"{key} not updated: its inputs changed since staging ({', '.join(moved)}); stage it again")
                continue
            rec, params = real["recipe"], ex["params"]
        specs.append(S.sendable(S.resolve(rec, params)))
        sent[key] = dict(recipe=rec, params=params)
    if not specs:
        say("no staged tasks to update")
        return
    r = RM.rtq(name, "add --nice 0 --spec-stdin --update-only", input=json.dumps(specs))
    if r is None or r[0] not in (0, proto.EXIT["spec_refused"]):
        raise RuntimeError(f"could not replace specs on {RM.conf(name)['label']}: {RM.err_tail((r or [0, 'ssh unreachable'])[1])}")
    for ln in r[1].splitlines():
        if ln.startswith(proto.REPLACE_REFUSED):
            sent.pop(ln[len(proto.REPLACE_REFUSED):].partition(": ")[0], None)

    def rec_sent(st):
        have = ST.keys_of(st, name)
        for key, v in sent.items():
            if key in have:
                have[key].update(v)
    ST.update_state(rec_sent)
    say(r[1] or "nothing to replace")


# ---------------- fetch and archive (queued in the hub's IO group; data moves between the store and the executor) ----------------
def fetch(name, key, say=print):
    """Results finished over there → the store data dir (site_ops list on the remote side, pull on the store, verify, place).
    Any failure (not done, cannot list, pull or verify) raises RelayError. A key gone from the hub queue and the experiment table
    is fetched by the recipe and params it was sent with: finished results are brought back before they are dropped over there."""
    k = ST.keys_of(ST.load_state(), name).get(key)
    try:
        real = lookup(key)
    except Gone:
        if not k:
            raise
        real = S.resolve(k["recipe"], k["params"])
    if not k:
        raise RelayError(f"no record of {key} staged to {RM.conf(name)['label']}")
    o = S.outputs(real)
    try:
        res = RM.op(name, "list", dict(out=real["out"], done=o["done"], exclude=o["exclude"], extra=o["extra"],
                                       outs=k.get("outs") or o["outs"], key=key, links=ST.links_of(k)))
    except RuntimeError as e:
        raise RelayError(f"could not list outputs of {key}: {e}") from None
    if not res["done"]:
        raise RelayError(f"{key} is not done on {RM.conf(name)['label']} yet")
    if res["bad"]:
        raise RelayError(f"outputs of {key} contain links pointing elsewhere (not into the data dir or this task's inputs): {res['bad'][:3]}")
    try:
        r = RM.store_op("pull", dict(frm=name, spec=real, items=res["items"], links=res["links"]), timeout=MOVE_TIMEOUT, say=say)
    except RuntimeError as e:
        raise RelayError(f"could not fetch {key} to the store: {e}") from None
    say(f"{key} fetched {r['files']} files and {r['links']} links")


def archive(key, say=print):
    """Back up this task's results on the store to the backup machine and verify (site_ops archive → archive_task.sh)."""
    RM.store_op("archive", dict(spec=S.sendable(lookup(key))), timeout=MOVE_TIMEOUT, say=say)
    say(f"{key} archived")


# ---------------- drop the remote task ----------------
class PathsLeft(Exception):
    """The remote task was dropped but its paths were not: mark it dropped in the record and relay.plan retries next pass."""


def drop_remote(name, key, rk, gone=False):
    """Drop the remote task (taskq.py remove checks under the lock that nobody claimed it), then remove paths and logs this
    task occupied that no other task uses, and finally its record → error text or None."""
    if not gone:
        r = RM.rtq(name, f"remove -- {shlex.quote(rk)}")
        if not r or r[0] not in (0, proto.EXIT["gone"]):  # gone: the task was removed last time but paths were left
            return f"task not removed, paths left: {RM.err_tail((r or [0, 'ssh unreachable'])[1], 150)}"
        ST.update_state(lambda st: ((st.get("keys") or {}).get(name, {}).get(key) or {}).update(dropped=time.time()))
    keys = ST.keys_of(ST.load_state(), name)
    paths = ST.droppable(keys, key, ST.paths_of(keys.get(key) or {}))
    try:
        RM.op(name, "drop", dict(paths=paths, logs=proto.safe(rk)))
    except (RuntimeError, OSError) as e:
        if not gone:
            raise PathsLeft(str(e)[-150:]) from e
        raise
    ST.update_state(lambda st: (st.get("keys") or {}).get(name, {}).pop(key, None))
    return None

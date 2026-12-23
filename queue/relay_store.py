"""Relay bookkeeping on the hub (in the hub database, hubstate.relay: paths placed per machine and task, cold inputs, bundles) and cleanup of executor roots.
Inputs a dropped task leaves behind that no other staged task uses go cold (st["cold"][machine] = {path: time}); cleanup
removes cold paths oldest first, only while the machine's free space is below the first item of its budget. Staging a task
whose inputs are cold takes them out of cold and reuses them."""
import hashlib
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
from taskq_api import RelayError  # noqa: E402
import hubstate as HS  # noqa: E402
import proto  # noqa: E402
from relay_flow import FETCH, History, Placement, failed  # noqa: E402

DIR = cfg.state("relay")  # on the hub: bundles and stage locks


# ---------------- bookkeeping ----------------
load_state = HS.relay
update_state = HS.update_relay


def keys_of(st, name):
    """Per-task placement, including its private copy and shared cache roots."""
    return (st.get("keys") or {}).get(name) or {}


def placement_id(site, key, row):
    """Opaque identifier for exactly one placed generation, even after the Hub claim is gone."""
    placement = Placement.of(row or {})
    if not placement.valid():
        return None
    body = json.dumps([site, key, placement.claim_token, placement.staged], separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


def fetch_receipt(name, key, placement: Placement, *, confirmed=False, connection=None):
    """Record the exact placement before touching the Store, or its committed reply."""
    def set_receipt(st):
        row = keys_of(st, name).get(key)
        if not placement.matches(row):
            raise RelayError(f"{key}: placement changed while verifying results")
        row["fetch_status"] = "confirmed" if confirmed else "pending"
    update_state(set_receipt, "keys", site=name, key=key, connection=connection)


def orphan_receipt(name, key, placement, proof=None):
    """An orphan receipt is keyed to its exact placement, independently of job-history retention."""
    def update(st):
        row = keys_of(st, name).get(key)
        if placement_id(name, key, row) != placement:
            raise RelayError(f"{key}: the orphan placement changed before its receipt")
        row["orphan_receipt"] = dict(placement=placement, proof=proof)
    update_state(update, "keys", site=name, key=key)


def publication_pending(task, placement, fetch, *, remote_done=False):
    """A visible Store marker can precede the exact placement's committed receipt."""
    token = task.get("claim_token")
    if not token or fetch and fetch["state"] == "running":
        return True
    receipt = placement.get("fetch_status") if proto.same_claim(placement, token) else None
    return receipt != "confirmed" and (remote_done or receipt == "pending" or failed(fetch))


def remote_done(task, placement, seen):
    """The executor reported this exact placement's copy done: its results must still reach the Store."""
    token = task.get("claim_token")
    return proto.same_claim(placement, token) and proto.same_claim(seen, token) and seen.get("state") == proto.S_DONE


def pending_publications(queue, hub_jobs=None, *, placements=None, sites=None):
    """Check only done assignments, sharing one snapshot of Hub jobs, placement receipts and executor reports per view;
    the same judgement as relay.plan's for each task."""
    tasks = {t["key"]: t for t in queue if t.get("state") == proto.S_DONE and t.get("assigned")}
    if not tasks:
        return set()
    if hub_jobs is None:
        import jobs
        try:
            hub_jobs = jobs.jobs(cfg.state(proto.JOBS), strict=True)
        except (OSError, ValueError, TypeError, KeyError):
            return set(tasks)  # Unknown publication state keeps assigned workspaces blocked.
    history = History(hub_jobs, tasks)
    if placements is None:
        placements = load_state("keys")
    if sites is None:
        sites, _ = HS.view_sites()
    pending = set()
    for key, t in tasks.items():
        try:
            fetch = history.last(FETCH, key, t.get("since") or t.get("added") or 0)
            place = keys_of(placements, t["assigned"]).get(key)
            seen = ((sites.get(t["assigned"]) or {}).get("tasks") or {}).get(key)
            held = publication_pending(t, place, fetch, remote_done=remote_done(t, place, seen))
        except (KeyError, TypeError):
            # Relay diagnoses malformed transfer records. Only this key is uncertain.
            held = True
        if held:
            pending.add(key)
    return pending


def cold_of(st, name):
    """Input paths on name no staged task uses → {path relative to R/data: when it went cold}."""
    return (st.get("cold") or {}).get(name) or {}


def warm(st, name, paths):
    """A reused or reclaimed root leaves the cold list."""
    cold = cold_of(st, name)
    for p in paths:
        cold.pop(p, None)
    if not cold:
        (st.get("cold") or {}).pop(name, None)


def chill(st, name, paths):
    """Only the last user retires a root. Failed retries keep its original age."""
    if not paths:
        return
    unused = droppable(keys_of(st, name), None, paths)
    if unused:
        now = time.time()
        cold = st.setdefault("cold", {}).setdefault(name, {})
        for p in unused:
            cold.setdefault(p, now)


def paths_of(k):
    return inputs_of(k) | ({k["private"]} if k.get("private") else set())


def inputs_of(k):
    return set(k.get("shared") or ())


def safe_rel(rel, *, shared=None):
    if not proto.copy_root(rel, shared=shared):
        raise RelayError(f"bad path: {rel}")
    return rel


def droppable(keys, key, paths, order=None):
    """Every copy occupies one whole root, so equality is the only possible overlap."""
    used = {safe_rel(p) for r, k in keys.items() if r != key for p in paths_of(k)}
    return sorted({safe_rel(p) for p in paths} - used, key=order)


def in_use_by(st, name, key):
    """Block only on users still holding the copy that caused this wait."""
    h = (st.get("in_use") or {}).get(name, {}).get(key) or {}
    keys = keys_of(st, name)
    return [b for b in h.get("by", ()) if b in keys and (keys[b].get("staged") or 0) <= h.get("since", float("inf"))]


def hold_reason(users, label):
    return f"waiting for {', '.join(users[:3])} on {label} to release shared inputs"

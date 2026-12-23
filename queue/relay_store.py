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


PUBLISHED, FETCH_DUE, HOLD = "published", "fetch", "hold"


def publication(task, placement, seen, fetch, now, *, unmatched=False):
    """Where a Hub-done assignment's results stand, judged the same way by relay.plan and every view -> PUBLISHED (the Store has
    them and the executor copy may go), FETCH_DUE (the executor finished exactly this placement, or a fetch is unconfirmed: the
    results still have to reach the Store) or HOLD (still being written there, not confirmed as this placement, or unreadable).
    seen: the executor's lease projection of the key (relay.lease_view), None when it has no copy; unmatched: it has a copy no
    placement accounts for."""
    token = task.get("claim_token")
    if not token or unmatched or fetch and fetch["state"] == "running":
        return HOLD
    if placement is None and seen is not None or placement is not None and not proto.same_claim(placement, token):
        return HOLD
    if seen is not None and (not proto.same_claim(seen, token) or seen.get("control_error")
                             or seen.get("state") in (proto.S_CLAIMED, proto.S_BUSY) or proto.worker_holds(seen, now)):
        return HOLD
    receipt = (placement or {}).get("fetch_status")
    if receipt == "confirmed":
        return PUBLISHED
    if (seen or {}).get("state") == proto.S_DONE or receipt == "pending" or failed(fetch):
        return FETCH_DUE
    return PUBLISHED


def pending_publications(queue, hub_jobs=None, *, placements=None, sites=None):
    """Hub-done assignments whose results are not yet published(), sharing one snapshot of Hub jobs, placement receipts and
    executor reports per view."""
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
    now = time.time()
    pending = set()
    for key, t in tasks.items():
        try:
            fetch = history.last(FETCH, key, t.get("since") or t.get("added") or 0)
            site = sites.get(t["assigned"]) or {}
            held = publication(t, keys_of(placements, t["assigned"]).get(key), (site.get("tasks") or {}).get(key), fetch, now,
                               unmatched=key in (site.get("unmatched") or ())) != PUBLISHED
        except (KeyError, TypeError, AttributeError):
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

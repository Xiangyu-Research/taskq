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
import common as C  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import hubstate as HS  # noqa: E402
import proto  # noqa: E402
from relay_flow import FETCH, History, failed  # noqa: E402

DIR = cfg.state("relay")  # on the hub: bundles and stage locks


# ---------------- bookkeeping ----------------
load_state = HS.relay
update_state = HS.update_relay


def keys_of(st, name):
    """Per-task placement, including its private copy and shared cache roots."""
    return (st.get("keys") or {}).get(name) or {}


def placement_id(site, key, row):
    """Opaque identifier for exactly one placed generation, even after the Hub claim is gone."""
    staged = (row or {}).get("staged")
    if type(staged) not in (int, float) or not 0 < staged < float("inf"):
        return None
    body = json.dumps([site, key, row.get("claim_token"), staged], separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


def fetch_receipt(name, key, token, staged, *, confirmed=False, connection=None):
    """Record the exact placement before touching the Store, or its committed reply."""
    def set_receipt(st):
        row = keys_of(st, name).get(key)
        if row is None or (row.get("claim_token"), row.get("staged")) != (token, staged):
            raise RelayError(f"{key}: placement changed while verifying results")
        row["fetch_status"] = "confirmed" if confirmed else "pending"
    update_state(set_receipt, "keys", connection=connection)


def orphan_receipt(name, key, placement, proof=None):
    """An orphan receipt is keyed to its exact placement, independently of job-history retention."""
    def update(st):
        row = keys_of(st, name).get(key)
        if placement_id(name, key, row) != placement:
            raise RelayError(f"{key}: the orphan placement changed before its receipt")
        row["orphan_receipt"] = dict(placement=placement, proof=proof)
    update_state(update, "keys")


def publication_pending(task, placement, fetch):
    """A visible Store marker can precede the exact placement's committed receipt."""
    token = task.get("claim_token")
    if not token or fetch and fetch["state"] == "running":
        return True
    receipt = placement.get("fetch_status") if placement and placement.get("claim_token") == token else None
    return receipt == "pending" or (receipt != "confirmed" and failed(fetch))


def pending_publications(queue, hub_jobs=None, *, placements=None):
    """Check only done assignments, sharing one snapshot of Hub jobs and placement receipts per view."""
    tasks = {t["key"]: t for t in queue if t.get("state") == proto.S_DONE and t.get("assigned")}
    if not tasks:
        return set()
    if hub_jobs is None:
        import jobs
        hub_jobs = jobs.jobs(cfg.state(proto.JOBS))
    history = History(hub_jobs, tasks)
    if placements is None:
        placements = load_state("keys")
    pending = set()
    for key, t in tasks.items():
        try:
            fetch = history.last(FETCH, key, t.get("since") or t.get("added") or 0)
            held = publication_pending(t, keys_of(placements, t["assigned"]).get(key), fetch)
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
    """Take every cold path overlapping paths (same, parent or child) out of cold (call inside update_state's fn) → those paths."""
    cold = cold_of(st, name)
    paths = set(paths)
    anc = ancestors(paths)
    hit = [p for p in cold if overlaps(p, paths, anc)]
    for p in hit:
        cold.pop(p)
    if not cold:
        (st.get("cold") or {}).pop(name, None)
    return hit


def chill(st, name, paths):
    """Mark the paths in paths that no task on name uses as cold, with the time (call inside update_state's fn) → those paths."""
    cold = droppable(keys_of(st, name), None, paths)
    if cold:
        now = time.time()
        st.setdefault("cold", {}).setdefault(name, {}).update({p: now for p in cold})
    return cold


def paths_of(k):
    return inputs_of(k) | ({k["private"]} if k.get("private") else set())


def inputs_of(k):
    return set(k.get("shared") or ())


def overlaps(p, used, anc):
    """True when p equals, contains or is contained by a path in used. anc: all ancestors of the paths in used."""
    if p in used or p in anc:
        return True
    parts = p.split("/")
    return any("/".join(parts[:i]) in used for i in range(1, len(parts)))


def ancestors(paths):
    return {"/".join(q.split("/")[:i]) for q in paths for i in range(1, len(q.split("/")))}


def droppable(keys, key, paths, order=None):
    """Paths in paths that can be removed when dropping key (None: no task is being dropped): keep ones still used by any
    other task in keys (same, parent or child)."""
    used = set().union(*[paths_of(k) for r, k in keys.items() if r != key])
    anc = ancestors(used)
    return sorted((p for p in paths if not overlaps(p, used, anc)), key=order)


def safe_rel(rel):
    """A path relative to R/data and inside it (common.rel_under), at least two levels (never remove the first level under data)."""
    r = C.rel_under(rel, 2)
    if r is None:
        raise RelayError(f"bad path: {rel}")
    return r

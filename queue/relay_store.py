"""Relay bookkeeping on the hub (in the hub database, hubstate.relay: paths placed per machine and task, input file lists,
cold inputs, bundles) and cleanup of executor roots.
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

DIR = cfg.state("relay")  # on the hub: bundles and stage locks


# ---------------- bookkeeping ----------------
load_state = HS.relay
update_state = HS.update_relay


def keys_of(st, name):
    """key → dict(recipe, params, inputs, staged, views, placed, outs, cleanup, files). inputs: the spec's inputs; views: input
    dirs; placed: input files outside views (relative to R/data); outs: output dirs; files: id of the input file list (files_of)."""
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


def uncertain_results(tasks, jobs, placements):
    """A visible Store marker is not a confirmed result when this placement's fetch is pending."""
    queue = {t["key"]: t for t in tasks}
    latest, running_orphans, held = {}, set(), set()
    for j in jobs or ():
        if j.get("step") != "relay_fetch" or not (key := j.get("key")):
            continue
        t = queue.get(key)
        if t is None:
            if j.get("state") == "running":
                running_orphans.add(key)
            continue
        site = t.get("assigned") or t.get("worker")
        if not site or j.get("placement") or j.get("to") != site or j.get("claim_token") != t.get("claim_token"):
            continue
        if (t.get("since") or t.get("added") or 0) > (j.get("started") or 0):
            continue
        order = (j.get("started") or 0, j.get("id") or 0)
        if key not in latest or order >= latest[key][0]:
            latest[key] = order, j.get("state")
    for key, t in queue.items():
        site = t.get("assigned") or t.get("worker")
        token = t.get("claim_token")
        rec = keys_of(placements, site).get(key) if site else None
        receipt = rec.get("fetch_status") if token and rec and rec.get("claim_token") == token else None
        state = latest.get(key, (None, None))[1]
        if (state == "running" or receipt == "pending" or
                receipt != "confirmed" and key in latest and state != "done"):
            held.add(key)
    return held | running_orphans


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


def put_files(rels):
    """Store the list of a task's input files (relative to R/data; call inside update_state's fn, in the same transaction as the
    record naming it) → its id."""
    rels = sorted(set(rels))
    i = hashlib.sha256(json.dumps(rels, separators=(",", ":")).encode()).hexdigest()[:16]
    HS.put_files(i, rels)
    return i


def files_of(k):
    """A key record's input files (relative to R/data; [] when it has none or the list is gone)."""
    i = (k or {}).get("files")
    return HS.files(i) if i else []


def paths_of(k):
    """Paths a task occupies over there (relative to R/data): views, placed inputs, outputs, cleanup."""
    return set(k.get("views") or []) | set(k.get("placed") or []) | set(k.get("outs") or []) | set(k.get("cleanup") or [])


def inputs_of(k):
    """Input paths a task occupies over there: views and placed inputs."""
    return set(k.get("views") or []) | set(k.get("placed") or [])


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

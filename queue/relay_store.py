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
from relay_flow import FETCH, Copy, History, failed  # noqa: E402

DIR = cfg.state("relay")  # on the hub: bundles and stage locks


# ---------------- bookkeeping ----------------
load_state = HS.relay
update_state = HS.update_relay


def keys_of(st, name):
    """Per-task placement, including its private copy and shared cache roots."""
    return (st.get("keys") or {}).get(name) or {}


def record(key, rec):
    """The placement record under key in the current format (relay_flow.Copy), or None: missing or not current."""
    return Copy.of(key, rec)


def removal_guard(key, row, claim, token):
    """A historical null outside removal only has meaning beside an intact matching placement."""
    if proto.KEPT_FAILURE not in claim:
        return bool(row and ("drop_pending" in row or "dropped" in row))
    copy = record(key, row)
    return (claim[proto.KEPT_FAILURE] is not None or not copy or copy.dropping or not proto.same_claim(row, token)
            or "drop_context" in row)


def placement_id(site, key, row):
    """Opaque identifier for exactly one accepted generation (assignment, staging, executor entry, frozen definition), even
    after the Hub claim is gone."""
    c = record(key, row)
    if c is None or not c.accepted:
        return None
    body = json.dumps([site, key, c.placement.claim_token, c.placement.staged, c.remote_added, c.definition], separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


def recoverable(task, copy):
    """Recovery-only authority for a placement whose Hub claim is gone: the Hub task is unclaimed and is the submission the
    copy was placed for (entered before it was staged; a later submission under the same key is never written over)."""
    return (isinstance(task, dict) and copy is not None and copy.accepted and not task.get("assigned")
            and proto.valid_stamp(task.get("added")) and task["added"] <= copy.placement.staged)


def fetchable(key, row):
    """Results are listed and published only from an accepted copy in the current format that is not being removed."""
    c = record(key, row)
    if c is None or not c.accepted or c.dropping:
        raise RelayError(f"{key}: results are fetched only from an accepted placement in the current format")
    return c


def fetch_receipt(name, key, copy, *, confirmed=False, connection=None):
    """Record the exact generation before touching the Store, or its committed reply."""
    def set_receipt(st):
        row = keys_of(st, name).get(key)
        if not copy.same(key, row) or copy.dropping:
            raise RelayError(f"{key}: placement changed while verifying results")
        row["fetch_status"] = "confirmed" if confirmed else "pending"
    update_state(set_receipt, "keys", site=name, key=key, connection=connection)


def orphan_receipt(name, key, placement, proof=None):
    """An orphan receipt is keyed to its exact placement, independently of job-history retention."""
    def update(st):
        row = keys_of(st, name).get(key)
        if placement_id(name, key, row) != placement or record(key, row).dropping:
            raise RelayError(f"{key}: the orphan placement changed before its receipt")
        row["orphan_receipt"] = dict(placement=placement, proof=proof)
    update_state(update, "keys", site=name, key=key)


SAME, DROPPING, UNCONFIRMED, OTHER, INVALID = "same", "dropping", "unconfirmed", "other", "invalid"


def copy_of(key, rec, row):
    """How the executor row under key relates to its placement: SAME only when the entry time recorded at acceptance
    matches it exactly and the copy may go on, DROPPING for that same row while its removal is recorded (only the removal
    itself, under its original conditions, may touch it), OTHER when the time does not match, UNCONFIRMED while the
    acceptance is still to verify against the frozen definition, INVALID for a placement not in the current format
    (reported, never acted on)."""
    c = record(key, rec)
    if c is None:
        return INVALID
    if not c.accepted and not c.dropping:
        return UNCONFIRMED
    if not proto.same_submission(row, c.remote_added):
        return OTHER
    return DROPPING if c.dropping else SAME


SEEN, ABSENT, CONFLICT, UNKNOWN = "seen", "absent", "conflict", "unknown"


def observed(site, key, since, now):
    """What the last report of one executor proves about one key -> (SEEN, row) a fresh row of the placed submission,
    (ABSENT, None) a fresh, complete report made after since that has no copy, (CONFLICT, None) such a report with a copy no
    placement accounts for, or (UNKNOWN, None) nothing trustworthy: no or unreadable report, no task list, too old, or older
    than since. since: the Hub time of the current assignment or placement. The time is judged first: an expired or earlier
    report is neither a current conflict nor proof of absence."""
    if not isinstance(site, dict) or site.get("unavailable") or not isinstance(site.get("tasks"), dict):
        return UNKNOWN, None
    row = site["tasks"].get(key)
    at = row.get("observed", site.get("time")) if isinstance(row, dict) else site.get("time")
    if not proto.valid_stamp(at) or abs(now - at) >= proto.SITE_FRESH or at < (since or 0):
        return UNKNOWN, None
    if isinstance(row, dict):
        return SEEN, row
    return (CONFLICT if key in (site.get("unmatched") or ()) else ABSENT), None


PUBLISHED, FETCH_DUE, HOLD = "published", "fetch", "hold"


def publication(task, placement, seen, fetch, now):
    """Where a Hub-done assignment's results stand, judged the same way by relay.plan, wait, the views and the workspace guard
    -> PUBLISHED (the Store has them and the executor copy may go), FETCH_DUE (the executor finished exactly this placement,
    or a fetch is unconfirmed: the results still have to reach the Store) or HOLD (still being written there, not confirmed
    as this placement, or a live placement has no trustworthy report). With no placement left (retired) only a fresh report can hold it.
    seen: observed() for the key."""
    token = task.get("claim_token")
    state, row = seen
    if not token or state == CONFLICT or fetch and fetch["state"] == "running":
        return HOLD
    if placement is not None and not proto.same_claim(placement, token):
        return HOLD
    if state == SEEN and (placement is None or not proto.same_claim(row, token) or row.get("control_error")
                          or row.get("state") in (proto.S_CLAIMED, proto.S_BUSY) or proto.worker_holds(row, now)):
        return HOLD
    receipt = (placement or {}).get("fetch_status")
    if receipt == "confirmed":
        return PUBLISHED
    if state == SEEN and row.get("state") == proto.S_DONE or receipt == "pending" or failed(fetch):
        return FETCH_DUE
    if state == UNKNOWN and placement is not None and not placement.get("dropped"):
        return HOLD
    return PUBLISHED


def pending_publications(queue, hub_jobs=..., *, placements=None, sites=None, now=None):
    """Hub-done assignments whose results are not yet published(), sharing one snapshot of Hub jobs, placement receipts and
    executor reports. An assignment to a machine that is not an executor has nothing to observe."""
    tasks = {t["key"]: t for t in queue if t.get("state") == proto.S_DONE and t.get("assigned")}
    if not tasks:
        return set()
    if hub_jobs is None:
        return set(tasks)
    if hub_jobs is ...:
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
    now = time.time() if now is None else now
    mtab = cfg.mtab()
    pending = set()
    for key, t in tasks.items():
        try:
            name = t["assigned"]
            rec = keys_of(placements, name).get(key)
            since = max(t.get("since") or 0, (rec or {}).get("staged") or 0)
            fetch = history.last(FETCH, key)
            seen = observed(sites.get(name), key, since, now) if mtab.is_exec(name) else (ABSENT, None)
            held = publication(t, rec, seen, fetch, now) != PUBLISHED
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

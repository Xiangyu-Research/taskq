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
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
import common as C  # noqa: E402
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import hubstate as HS  # noqa: E402

DIR = cfg.state("relay")  # on the hub: bundles and stage locks


# ---------------- bookkeeping ----------------
def update_state(fn):
    """Change relay's bookkeeping in one transaction (fn edits the dict in place); file lists no key record names are removed."""
    return HS.update_relay(fn)


def load_state():
    return HS.relay()


def keys_of(st, name):
    """key → dict(recipe, params, inputs, staged, views, placed, outs, cleanup, files). inputs: the spec's inputs; views: input
    dirs; placed: input files outside views (relative to R/data); outs: output dirs; files: id of the input file list (files_of)."""
    return (st.get("keys") or {}).get(name) or {}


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


def droppable(keys, key, paths):
    """Paths in paths that can be removed when dropping key (None: no task is being dropped): keep ones still used by any
    other task in keys (same, parent or child)."""
    used = set().union(*[paths_of(k) for r, k in keys.items() if r != key])
    anc = ancestors(used)
    return sorted(p for p in paths if not overlaps(p, used, anc))


def safe_rel(rel):
    """A path relative to R/data and inside it (common.rel_under), at least two levels (never remove the first level under data)."""
    r = C.rel_under(rel, 2)
    if r is None:
        raise RelayError(f"bad path: {rel}")
    return r


# ---------------- cleanup ----------------
def budget(name):
    return M.machine(name).get("budget")


def gc(name, cold, op, free=None):
    """Remove name's cold input paths (oldest first) while its free space is below the first item of its budget (relay_remote.op
    site_ops gc) → dict(freed, removed, free); no budget, nothing cold, or free (bytes, None = unknown) not below it → None."""
    b = budget(name)
    if not b or not cold or free is not None and free >= b[0] * 1e9:
        return None
    return op(name, "gc", dict(soft_gb=b[0], free=free, cold=list(cold)))

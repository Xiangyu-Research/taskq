"""Relay bookkeeping on the hub (in the hub database, hubstate.relay: paths placed per machine and task, views, bundles) and
cleanup of executor roots.
Cleanup below the soft limit removes views the hub queue no longer wants (registered per-task views plus dirs under the fixed
part of recipe inputs written <dir>/{param}, names.view_roots; never half-built ones), then blobs with no symlink pointing at them,
least recently used first (never ones hard-linked elsewhere or pinned by a running stage), until free space is back above the
limit. Only touch things inside the root R, take the view lock when removing views, and compare real paths when R is reached
through a symlink."""
import hashlib
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduler code
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import proto  # noqa: E402
from taskq_api import RelayError  # noqa: E402
import hubstate as HS  # noqa: E402

DIR = cfg.state("relay")  # on the hub: bundles and stage locks


# ---------------- bookkeeping ----------------
def update_state(fn):
    """Change relay's bookkeeping in one transaction (fn edits the dict in place); link sets no key record names are removed."""
    return HS.update_relay(fn)


def load_state():
    return HS.relay()


def keys_of(st, name):
    """key → dict(recipe, params, inputs, staged, views, placed, outs, cleanup, linkset). inputs: the spec's inputs; placed: files
    placed outside views (relative to R/data); outs: output dirs; linkset: id of the input links staged (links_of)."""
    return (st.get("keys") or {}).get(name) or {}


def links_id(links):
    """Input links {relative path: sha256} -> the id of that set (same links, same id: tasks on one dataset share one file)."""
    return hashlib.sha256(json.dumps(links, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def put_links(links):
    """Store a link set (call inside update_state's fn, so the cleanup there sees the record naming it) -> its id."""
    i = links_id(links)
    HS.put_links(i, links)
    return i


def links_of(k):
    """A key record's input links {relative path: sha256} ({} when it has none or the set is gone)."""
    i = (k or {}).get("linkset")
    return HS.links(i) if i else {}


def paths_of(k):
    """Paths a task occupies over there (relative to R/data): views, inputs, outputs, cleanup."""
    return set(views_of(k)) | set(k.get("placed") or []) | set(k.get("outs") or []) | set(k.get("cleanup") or [])


def overlaps(p, used, anc):
    """True when p equals, contains or is contained by a path in used. anc: all ancestors of the paths in used."""
    if p in used or p in anc:
        return True
    parts = p.split("/")
    return any("/".join(parts[:i]) in used for i in range(1, len(parts)))


def ancestors(paths):
    return {"/".join(q.split("/")[:i]) for q in paths for i in range(1, len(q.split("/")))}


def droppable(keys, key, paths):
    """Paths in paths that can be removed when dropping key: keep ones still used by other tasks (same, parent or child)."""
    used = set().union(*[paths_of(k) for r, k in keys.items() if r != key]) if len(keys) > 1 else set()
    anc = ancestors(used)
    return sorted(p for p in paths if not overlaps(p, used, anc))


def views_of(k):
    """A task's view dirs."""
    return list(k.get("views") or [])


def safe_rel(rel):
    """A path relative to R/data: not absolute, no .., at least two levels (never remove the first level under data)."""
    r = os.path.normpath(rel)
    if r.startswith("/") or ".." in r.split("/") or len(r.split("/")) < 2:
        raise RelayError(f"bad path: {rel}")
    return r


# ---------------- cleanup ----------------
def budget(name):
    return M.machine(name).get("budget")


def gc(name, keep_dirs, op, soft_gb=None, free=None, views=(), blob_free=None, orphans=False):
    """Cleanup for machine name → dict(freed, removed_views, removed_blobs, free); no budget → None.
    keep_dirs: views assigned to this machine that are needed or just built (relative to R/data). views: registered views
    (state.json views). op: relay_remote.op. free: remaining bytes (executors with cap pass relay.py's cap-based value; without
    it, look at the disk). blob_free: remaining on the blob disk when blobs are on another disk with blob_cap (computed by
    relay.py from blob_cap): removing blobs looks only at it; removing views looks at whichever side is below the soft limit;
    without it both use free. removed_views also includes registered views that are already gone (drop them from the registry).
    orphans: name is the store, also sweep blobs whose data-dir link went away at least ORPHAN_KEEP ago (whatever the free space)."""
    if soft_gb is None:
        b = budget(name)
        if not b and not orphans:
            return None
        soft_gb = b[0] if b else 0
    sys.path.insert(0, os.path.join(CORE, "sites"))
    import names as N
    return op(name, "gc", dict(soft_gb=soft_gb, keep=sorted(keep_dirs), free=free, views=sorted(views), scan=N.view_roots(), blob_free=blob_free,
                                orphans=proto.ORPHAN_KEEP if orphans else None), **({"timeout": proto.ORPHAN_GC_TIMEOUT} if orphans else {}))

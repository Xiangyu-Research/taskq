"""Drain (taskq drain on the hub, which writes <root>/ROOT["overrides"] here): while this worker (concrete job or logical worker ID) or the whole machine
("*") is drained, claim nothing; "on": stop what is running, release it and exit 0; "soft": exit once nothing is running, except
under an automatic drain (by proto.DRAIN_BY), where the worker's idle rule decides, so a job that starts or goes idle meanwhile waits
for it to clear instead of giving up its place at once. An entry past its until no longer counts, so a drain ends on time even when
the hub cannot reach the machine; a pause's drain has none. When the worker's own entry and the machine's both count, "on" wins."""
import json
import os
import time

import proto


def entry(w, now=None):
    """An absent file means no control. An unreadable one cannot authorize a launch or a stop."""
    root = os.environ.get("TASKQ_ROOT") or os.path.dirname(os.path.abspath(w.qdir))
    try:
        with open(os.path.join(os.path.expanduser(root), proto.ROOT["overrides"])) as f:
            doc = json.load(f)
    except FileNotFoundError:
        return None
    if not isinstance(doc, dict) or doc and not isinstance(doc.get("drain"), dict):
        raise ValueError("invalid executor controls")
    d = doc.get("drain", {})
    now = time.time() if now is None else now
    return proto.strictest_drain([d[k] for k in (w.W, getattr(w, "control_worker_id", None), "*")
                                  if k and k in d and proto.switch_live("drain", d[k], now)])


def why(e):
    return f"drained ({e['why']})" if isinstance(e.get("why"), str) and e["why"] else "drained"


def admit(w):
    try:
        e = entry(w)
    except (OSError, ValueError, RecursionError) as exc:
        return f"cannot read executor controls: {exc}"
    return why(e) if e else None


def tick(w):
    try:
        e = entry(w)
    except (OSError, ValueError, RecursionError):
        return  # Keep current work running until the effective control is known.
    if not e:
        return
    occ = w.occupancy()
    busy = bool(occ.held)
    if e.get("value") == "soft":
        if not busy and not occ.settling and e.get("by") != proto.DRAIN_BY:
            w.shutdown(f"{why(e)}; nothing running, exiting", 0)
    elif busy:
        w.shutdown(f"{why(e)}; stopping training and releasing tasks", 0)
    else:
        w.shutdown(f"{why(e)}; exiting", 0)

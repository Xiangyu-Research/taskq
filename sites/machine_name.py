"""A machine named on the hub's command line -> its key in the machine table. Events, alerts and taskq status print labels, so
commands that take a machine accept either. Hub commands only: not in the bundle."""
import mtab as M


def key(name):
    """name when it is a key; else the one machine whose label is name (case ignored); else name unchanged, so the caller's
    "no such machine" message shows what was typed."""
    if not name or name in M.MACHINES:
        return name
    hits = [n for n, m in M.MACHINES.items() if (m.get("label") or "").casefold() == name.casefold()]
    return hits[0] if len(hits) == 1 else name


def user_key(name):
    """Find a safe CLI target; key:NAME explicitly chooses a configured key."""
    if not name:
        return name
    if name.startswith("key:"):
        explicit = name.removeprefix("key:")
        if explicit not in M.MACHINES:
            raise ValueError(f"no machine key {explicit!r}")
        return explicit
    text = name.casefold()
    labels = {n for n, m in M.MACHINES.items() if (m.get("label") or "").casefold() == text}
    matching_keys = {n for n in M.MACHINES if n.casefold() == text}
    if labels and matching_keys and len(labels | matching_keys) > 1:
        choices = ", ".join("key:" + n for n in sorted(labels | matching_keys))
        raise ValueError(f"{name!r} is both a label and a machine key; choose {choices} explicitly")
    return key(name)


def cross_kind_conflicts():
    return [(n, k, m["label"]) for n, m in M.MACHINES.items() if isinstance(m.get("label"), str)
            for k in M.MACHINES if n != k and k.casefold() == m["label"].casefold()]

"""A machine named on the hub's command line -> its key in the machine table. Events, alerts and taskq status print labels, so
commands that take a machine accept either. Hub commands only: not in the bundle."""
import mtab as M


def _labels(text):
    return {n for n, m in M.MACHINES.items() if isinstance(m.get("label"), str) and m["label"].casefold() == text}


def key(name):
    """Historical events may refer to a key no longer in the machine table."""
    if not name or name in M.MACHINES:
        return name
    hits = _labels(name.casefold())
    return next(iter(hits)) if len(hits) == 1 else name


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
    labels = _labels(text)
    if not labels:
        return name
    matches = labels | {n for n in M.MACHINES if n.casefold() == text}
    if len(matches) > 1:
        choices = ", ".join("key:" + n for n in sorted(matches))
        raise ValueError(f"ambiguous machine {name!r}; choose {choices} explicitly")
    return next(iter(matches))


def cross_kind_conflicts():
    return [(n, k, m["label"]) for n, m in M.MACHINES.items() if isinstance(m.get("label"), str)
            for k in M.MACHINES if n != k and k.casefold() == m["label"].casefold()]

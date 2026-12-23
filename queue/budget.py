"""Task placement budgets. Physical disks share space, each executor owns its input cache."""
from dataclasses import dataclass

import proto
import reasons

GB = 1_000_000_000


def out_gb(sp):
    value = sp.get("out_gb")
    return float(proto.OUT_GB if value is None else value)


def _shortfall(left, keep, inputs, out):
    return dict(code="space", input_gb=inputs / GB, out_gb=out, left_gb=left / GB, keep_gb=keep / GB)


def transfer_issue(have, files, spec, keep):
    """Check the actual missing files against a fresh data-volume reading before starting a push."""
    free = have.get("free")
    if type(free) is not int or free < 0:
        return "executor did not confirm free space on its data disk"
    missing = set(have["missing"])
    inputs = sum(size for path, size, *_ in files if path in missing)
    out = out_gb(spec)
    left = free - inputs - round(out * GB)
    if left < round(keep * GB):
        return reasons.text(_shortfall(left, round(keep * GB), inputs, out))


@dataclass(frozen=True)
class Quote:
    reason: tuple | None = None
    charge: int = 0
    inputs: tuple = ()


class Disk:
    def __init__(self, sites):
        self.available = min(round(s.root[1] * GB) for s in sites) - sum(round(s.reserved * GB) for s in sites)
        self.keep = max(round(s.keep * GB) for s in sites)
        self.busy = any(s.busy for s in sites)
        self.writers = [w for s in sites for w in s.writers]

    def blocked(self, *keys):
        """A copy on this disk whose writes cannot be ruled out (a running input transfer, or an assignment whose copy is not
        proven absent) keeps every other new transfer here waiting; the reason names it and the missing evidence. keys: the
        task's own copy, and the copy it would displace."""
        for w in self.writers:
            if w["key"] not in keys:
                return dict(w)
        return None

    def quote(self, private, shared, ready, out):
        """Reserve against observed free space. A pending return still occupies disk."""
        inputs = tuple(p for p in shared if p not in ready)
        extra = sum(shared[p] for p in inputs)
        own = private + round(out * GB)
        left = self.available - own - extra
        if left < self.keep:
            return Quote(reason=("disk" if self.busy else "noroom", _shortfall(left, self.keep, private + extra, out)))
        return Quote(charge=own + extra, inputs=inputs)

    def reserve(self, quote, ready):
        self.available -= quote.charge
        self.busy = True
        ready.update(quote.inputs)


def disks(sites):
    groups = {}
    for site in sites:
        groups.setdefault(site.root[0], []).append(site)
    return {key: Disk(group) for key, group in groups.items()}

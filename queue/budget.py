"""Task placement budgets. Physical disks share space, each executor owns its input cache."""
from dataclasses import dataclass

import proto

GB = 1_000_000_000


def out_gb(sp):
    value = sp.get("out_gb")
    return float(proto.OUT_GB if value is None else value)


def _shortfall(left, keep, inputs, out):
    return (f"no room (after {inputs / GB:.0f} GB input and {out:.0f} GB output, {left / GB:.0f} GB left, "
            f"need to keep {keep / GB:.0f} GB)")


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
        return _shortfall(left, round(keep * GB), inputs, out)


@dataclass(frozen=True)
class Quote:
    reason: tuple | None = None
    swap: dict | None = None
    charge: int = 0
    inputs: tuple = ()


class Disk:
    def __init__(self, sites):
        self.available = min(round(s.root[1] * GB) for s in sites) - sum(round(s.reserved * GB) for s in sites)
        self.keep = max(round(s.keep * GB) for s in sites)
        self.busy = any(s.busy for s in sites)
        self.staging = any(s.staging_inputs for s in sites)

    def quote(self, private, shared, ready, out, swaps):
        """Try replacements in priority order. Leave both disk and cache unchanged until the task is selected."""
        inputs = tuple(p for p in shared if p not in ready)
        extra = sum(shared[p] for p in inputs)
        own = private + round(out * GB)
        left = self.available - own - extra
        swap = next((s for s in swaps if left + round(s["out"] * GB) >= self.keep), None)
        if swap is None and left < self.keep:
            best = left + max((round(s["out"] * GB) for s in swaps), default=0)
            return Quote(reason=("disk" if self.busy else "noroom", _shortfall(best, self.keep, private + extra, out)))
        # If the drop fails the existing task stays. Only its direct replacement can use
        # that credit. Another task may still need these shared inputs even if this one fails.
        credit = round(swap["out"] * GB) if swap else 0
        return Quote(swap=swap, charge=max(0, own - credit) + extra, inputs=inputs)

    def reserve(self, quote, ready):
        self.available -= quote.charge
        self.busy = True
        ready.update(quote.inputs)


def disks(sites):
    groups = {}
    for site in sites:
        groups.setdefault(site.root[0], []).append(site)
    return {key: Disk(group) for key, group in groups.items()}

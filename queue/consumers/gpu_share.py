"""A second training on one GPU: once ADD_AFTER seconds have passed since the last start, the last 10 records show average GPU utilization below UTIL_MAX and half the memory is free (the pad's share counts as free), claim another."""
import os
import time
from collections import deque

import common as C
import proto


def active(w):
    return w.device == "gpu"


def admit(w):
    n = w.busy()
    if not n:
        return None
    if time.time() - w.changed < w.ADD_AFTER:
        return "just started, waiting a bit"
    util, cnt, used, total = gpu_stats(w.gpucsv, w.nvsel)
    # The pad reports one aggregate across all devices. Only credit it on a single GPU.
    pad = 0 if w.nvsel and "," in w.nvsel[1] else w.pad_now()
    if not (cnt >= 5 and total > 0):
        return "not enough GPU records"
    if util >= w.UTIL_MAX:
        return f"GPU utilization {util}%"
    if total - used + pad < total // 2:
        return f"not enough GPU memory (training uses {used - pad}MiB / {total}MiB)"
    w.say(f"GPU utilization {util}%, training uses {used - pad}MiB / {total}MiB; claiming another")
    return None


def gpu_stats(csv, nvsel=()):
    """→ (average utilization of the last 10 records, count, memory used, total) in MiB."""
    t = os.environ.get(proto.RUN_VARS["test_gpu"])
    if t:
        return tuple(int(x) for x in t.split()[:4])
    memory = C.gpu_memory(nvsel)
    if not memory:
        return 0, 0, 0, 0
    util = {idx: deque(maxlen=10) for idx in memory}
    try:
        with open(csv, "rb") as f:
            # One row per GPU per minute. Bound reads even on a long-lived worker.
            size = f.seek(0, os.SEEK_END)
            if f.seek(max(0, size - 65536)):
                f.readline()
            for ln in f:
                row = [s.strip() for s in ln.decode(errors="replace").split(",")]
                if len(row) == 5 and row[1] in util:
                    value = row[4].rstrip(" %")
                    util[row[1]].append(int(value) if value.isdigit() else None)
    except OSError:
        pass
    # Every allocated card must pass each gate.
    samples = [[n for n in u if n is not None] for u in util.values()]
    average = max(sum(u) // len(u) if u else 0 for u in samples)
    used, total = max(memory.values(), key=lambda m: m[0] / m[1])
    return average, min(map(len, samples)), used, total

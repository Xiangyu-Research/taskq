"""GPU admission uses live memory and the worker's last ten utilization samples per card."""
import os
import time

import common as C
import proto
from consumers import gpu_idle, gpu_pad


def admit(w, *, resident):
    # At most two nvidia-smi calls, bounded by the next renewal.
    timeout = min(2, (w.next_beat - time.monotonic()) / 2) if w.runs else 2
    if timeout <= 0:
        return "heartbeat due"
    activity = {} if resident and w.nvsel and not w.runs and w.idle_since and w.GPU_QUIET else None
    memory = C.gpu_memory(w.nvsel, timeout=timeout, activity=activity)
    w.gpu_gb = C.gpu_gb(min(total for _, total in memory.values())) if memory else None
    if resident and w.nvsel:
        if why := gpu_idle.admit(w, memory, timeout, activity):
            return why
    if not w.runs:  # a detached training still owns its slot and GPU memory
        return None
    now = time.time()
    if now - w.changed < w.ADD_AFTER:
        return "just started, waiting a bit"
    if t := os.environ.get(proto.RUN_VARS["test_gpu"]):
        util, cnt, used, total = map(int, t.split())
    else:
        util, cnt = utilization(w.gpu_samples, memory, w.changed, now)
        used, total = max(memory.values(), key=lambda m: m[0] / m[1], default=(0, 0))
    if cnt < 5 or not total:
        return "not enough GPU records"
    if util >= w.UTIL_MAX:
        return f"GPU utilization {util}%"
    # The pad reports one aggregate across all devices. Only credit it on a single GPU.
    pad = 0 if w.nvsel and "," in w.nvsel[1] else gpu_pad.pad_now(w.pad_base)
    if total - used + pad < total // 2:
        return f"not enough GPU memory (training uses {used - pad}MiB / {total}MiB)"
    w.say(f"GPU utilization {util}%, training uses {used - pad}MiB / {total}MiB; claiming another")
    return None


def utilization(samples, memory, changed, now):
    """Require a fresh reading from every card. Discard samples from before this training started."""
    if not memory or not samples or now - samples[-1][0] > 120 or not memory.keys() <= samples[-1][1].keys():
        return 0, 0
    recent = [values for t, values in samples if t > changed and 0 <= now - t <= 660]
    cards = [[row[k] for row in recent if k in row] for k in memory]
    return max(sum(v) // len(v) if v else 0 for v in cards), min(map(len, cards))

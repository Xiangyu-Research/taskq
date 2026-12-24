"""Resident GPU admission: others hold little memory and leave each selected card idle for GPU_QUIET seconds in a row."""
import os
import time

import common as C


def admit(w, memory, timeout):
    cvd = w.nvsel[1]
    state, why = probe(w.nvsel, memory, timeout, w.GPU_OTHERS_MB)
    now = time.time()
    if state != "free":
        w.gpu_quiet = None
    elif not w.runs:
        state = settle(w, memory, now)
    if state == "free":
        w.gpu_wait = None
        return None
    st, since, said = w.gpu_wait or (None, now, 0)
    if st != state or now - said >= 1800:
        waited = int((now - since) // 60)
        if state == "unknown":
            w.say(f"GPU {cvd} cannot be checked ({why}); not claiming until it can (waited {waited} minutes)")
        elif state == "quiet":
            w.say(f"GPU {cvd} idle; claiming once it has stayed idle for {w.GPU_QUIET // 60} minutes")
        else:
            w.say(f"GPU {cvd} busy, waiting for it (waited {waited} minutes)")
        said = now
    w.gpu_wait = (state, since, said)
    if state == "quiet":
        return "GPU idle, waiting to see that it stays so"
    return "GPU busy" if state == "busy" else f"GPU cannot be checked ({why})"


def settle(w, memory, now):
    """Low memory now: free once every card has also stayed at low utilization for GPU_QUIET seconds."""
    if not w.idle_since:  # our own training just ended, so this is no gap between other people's runs
        w.gpu_quiet = (now - w.GPU_QUIET, now)
        return "free"
    start, after = w.gpu_quiet or (now, now)
    samples = [(t, values) for t, values in w.gpu_samples if t > after]
    if any(v > w.GPU_OTHERS_UTIL for _, values in samples for v in values.values()):
        w.gpu_quiet = None
        return "busy"
    w.gpu_quiet = (start, after)
    fresh = samples and now - samples[-1][0] <= 180 and memory.keys() <= samples[-1][1].keys()
    return "free" if not w.GPU_QUIET or fresh and now - start >= w.GPU_QUIET else "quiet"


def probe(nvsel, memory, timeout=2, limit=1024):
    """One bounded process query for all cards, matched by the UUIDs from this round's memory query."""
    if not memory:
        return "unknown", f"nvidia-smi failed for GPU {nvsel[1]}"
    apps = C.gpu_query(*nvsel, "--query-compute-apps=gpu_uuid,pid,used_memory", "--format=csv,noheader,nounits", timeout=timeout)
    if apps is None:
        return "unknown", "nvidia-smi failed listing GPU processes"
    used = {uuid: m[0] for uuid, m in memory.items()}
    seen = set()
    for row in apps:
        if len(row) != 3:
            return "unknown", "incomplete GPU process record"
        uuid, pid, size = row
        if uuid not in used or not pid.isdecimal() or not size.isdecimal() or (uuid, pid) in seen:
            return "unknown", "invalid GPU process record"
        seen.add((uuid, pid))
        try:
            if os.stat(f"/proc/{pid}").st_uid == os.getuid():
                used[uuid] -= int(size)
        except OSError:
            pass  # cannot be identified: its memory counts as someone else's
    return ("busy", "") if max(used.values()) > limit else ("free", "")

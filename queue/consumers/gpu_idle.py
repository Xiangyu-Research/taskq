"""Resident GPU admission: no other account's processes and at most 500 MiB unaccounted for on each selected card."""
import os
import time

import common as C


def admit(w, memory, timeout):
    cvd = w.nvsel[1]
    state, why = probe(w.nvsel, memory, timeout)
    if state == "free":
        w.gpu_wait = None
        return None
    now = time.time()
    st, since, said = w.gpu_wait or (None, now, 0)
    if st != state or now - said >= 1800:
        waited = int((now - since) // 60)
        if state == "unknown":
            w.say(f"GPU {cvd} cannot be checked ({why}); not claiming until it can (waited {waited} minutes)")
        else:
            w.say(f"GPU {cvd} busy, waiting for it (waited {waited} minutes)")
        said = now
    w.gpu_wait = (state, since, said)
    return "GPU busy" if state == "busy" else f"GPU cannot be checked ({why})"


def probe(nvsel, memory, timeout=2):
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
            if os.stat(f"/proc/{pid}").st_uid != os.getuid():
                return "busy", ""
        except OSError:
            return "busy", ""
        used[uuid] -= int(size)
    return ("busy", "") if max(used.values()) > 500 else ("free", "")

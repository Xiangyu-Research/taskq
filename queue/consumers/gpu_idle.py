"""Resident GPU admission: others hold little memory and leave each selected card idle for GPU_QUIET seconds in a row."""
import os
import time
from itertools import groupby

import cfg
import common as C
import proto


def admit(w, memory, timeout, activity):
    cvd = w.nvsel[1]
    state, why = probe(w.nvsel, memory, timeout, w.GPU_OTHERS_MB)
    now = time.time()
    if state != "free":
        w.gpu_quiet = None
    elif not w.runs:
        state = settle(w, activity, now)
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
        elapsed = int(now - w.gpu_quiet[0])
        return f"GPU idle for {elapsed // 60} of {w.GPU_QUIET // 60} required minutes"
    return "GPU busy" if state == "busy" else f"GPU cannot be checked ({why})"


def history_start(w, activity, now):
    """Walk the machine log backwards through complete idle rounds, including across a month boundary."""
    if not hasattr(time, "CLOCK_BOOTTIME"):
        return now
    boot = now - time.clock_gettime(time.CLOCK_BOOTTIME)
    start = now
    cutoff = now - w.GPU_QUIET
    months = dict.fromkeys(time.strftime(proto.GPU_LOG_FILE, time.localtime(t))
                           for t in (now, cutoff - proto.GPU_SAMPLE_GAP))
    for month in months:
        lines = C.tail_lines(os.path.join(cfg.gpu_log_dir(), month))
        rows = (line.split(",", 5) for line in reversed(lines) if line and not line.startswith("time,"))
        for stamp, group in groupby(rows, key=lambda row: row[0]):
            try:
                at = time.mktime(time.strptime(stamp, "%Y-%m-%d %H:%M:%S"))
                if at < boot or not 0 <= start - at <= proto.GPU_SAMPLE_GAP:
                    return start
                seen = set()
                for _, index, util, used, total, _ in group:
                    if index not in activity:
                        continue
                    # Multiple processes repeat the card totals. Count all historical memory
                    # conservatively since a logged PID cannot establish ownership now.
                    if (int(total) != activity[index][1] or not 0 <= int(util) <= w.GPU_OTHERS_UTIL
                            or not 0 <= int(used) <= w.GPU_OTHERS_MB):
                        return start
                    seen.add(index)
            except (ValueError, OverflowError, OSError):
                return start
            if seen != activity.keys():
                return start
            start = at
            if start <= cutoff:
                return start
    return start


def settle(w, activity, now):
    """Low memory now: free once every card has also stayed at low utilization for GPU_QUIET seconds."""
    if not w.idle_since or not w.GPU_QUIET:  # our own training just ended, or no quiet period
        w.gpu_quiet = (now - w.GPU_QUIET, now)
        return "free"
    start, after = w.gpu_quiet or (now, now)
    if (any(util > w.GPU_OTHERS_UTIL for util, _ in activity.values())
            or any(v > w.GPU_OTHERS_UTIL for t, values in w.gpu_samples if t > after for v in values.values())):
        w.gpu_quiet = None
        return "busy"
    # Seed once. A later live busy or failed probe must never be undone by the log.
    if w.gpu_quiet is None and w.gpu_wait is None:
        start = history_start(w, activity, now)
    elif not 0 <= now - after <= proto.GPU_SAMPLE_GAP:
        start = now
    w.gpu_quiet = (start, now)
    return "free" if now - start >= w.GPU_QUIET else "quiet"


def probe(nvsel, memory, timeout=2, limit=1024, *, releasing=None, pad=0):
    """One bounded query for all cards. For a replacement only the departing session frees memory."""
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
            if os.stat(f"/proc/{pid}").st_uid == os.getuid() and (releasing is None or os.getsid(int(pid)) == releasing):
                used[uuid] -= int(size)
        except OSError:
            pass  # cannot be identified: its memory counts as someone else's
    if releasing is not None:
        return ("busy", "") if any(used[k] - pad > total - total // 2 for k, (_, total) in memory.items()) else ("free", "")
    return ("busy", "") if max(used.values()) > limit else ("free", "")

"""Worker in a Slurm job: the job id is the worker name, slots from this machine's jobs gpu entry, read from the machine table
when the job starts (default 1); memory from the allocation, plus time limit, exit after IDLE_MAX seconds
idle, and stop claiming (then end) once 2 tasks failed shortly after starting within FAIL_WINDOW (one bad node)."""
import os
import re
import subprocess
import time

import common as C


def setup(w):
    e = os.environ
    w.W = e["SLURM_JOB_ID"]
    w.MAX_OWN_FAIL = 2
    w.term_rc, w.term_why = 143, "likely the time limit"
    w.end_text = "not known yet, checking later"
    w.get_end = end_time
    w.said = set()
    w.idle_mark = None
    control = w.table_worker(lambda x: x["kind"] == w.device)
    w.control_worker_id = control.get("id")
    w.slots = int(control.get("slots") or 1)
    # An allocation can be smaller than the batch shell's CPU affinity.
    cpus = min(w.ncpu, int(e.get("SLURM_CPUS_PER_TASK") or w.ncpu), int(e.get("SLURM_CPUS_ON_NODE") or w.ncpu))
    mb = int(e.get("SLURM_MEM_PER_NODE") or 0) or int(e.get("SLURM_MEM_PER_CPU") or 0) * cpus
    if cpus <= 0 or mb < 0:
        raise ValueError("invalid Slurm CPU or memory allocation")
    w.ncpu, w.mem_mb = cpus, C.memory_limit_mb(mb or None)


def end_time(w):
    """Job end time (epoch seconds); unknown → 0, checked again each round."""
    e = os.environ
    ids = [w.W] + ([f"{e['SLURM_ARRAY_JOB_ID']}_{e.get('SLURM_ARRAY_TASK_ID', '')}"] if e.get("SLURM_ARRAY_JOB_ID") else [])
    for i in ids:
        try:
            budget = min(5, getattr(w, "next_beat", float("inf")) - time.monotonic())
            if budget <= 0:
                return 0
            out = subprocess.run(["squeue", "-j", i, "-h", "-o", "%e"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                 text=True, timeout=budget).stdout
        except (OSError, subprocess.SubprocessError):
            continue
        s = (out.split("\n") or [""])[0].strip()
        if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", s):
            continue
        t = time.mktime(time.strptime(s, "%Y-%m-%dT%H:%M:%S"))
        if t > w.t0:
            return int(t)
    return 0


def idle(w, why, now, since, err_since):
    """Nothing running: None when it is time to end, else how long to wait before checking again."""
    if w.idle_mark != since:
        w.idle_mark, w.said = since, set()
    m = lambda s: int(s // 60)  # noqa: E731
    if w.own >= w.MAX_OWN_FAIL:
        w.say("too many failures on this job; ending the job")
    elif w.left() <= w.MIN_LEFT:
        w.say(f"less than {m(w.MIN_LEFT)} minutes left; ending the job")
    elif why == "nothing" and now - since >= w.IDLE_MAX:
        w.say(f"waited {m(now - since)} minutes with no claimable tasks; ending the job and giving the GPU back")
    elif why == "error" and now - err_since >= w.ERR_MAX:
        w.say(f"queue kept failing for {m(now - err_since)} minutes ({w.err}); ending the job and giving the GPU back")
    elif now - since >= w.IDLE_MAX:
        w.say(f"nothing running for {m(now - since)} minutes ({w.blocked if why == 'admit' else why or ''}); ending the job and giving the GPU back (some clusters cancel jobs whose GPU utilization stays low)")
    else:
        msg = {"nothing": f"no claimable tasks; waiting, checking every {w.POLL} seconds, at most {m(w.IDLE_MAX)} minutes",
               "admit": f"not claiming ({w.blocked}); waiting, at most {m(w.IDLE_MAX)} minutes",
               "paused": f"the queue refuses claims (its disk is unreadable or its state is not in this code's format); waiting, at most {m(w.IDLE_MAX)} minutes",
               "wait": f"a task ahead just stopped; waiting for it (at most {m(w.PATIENCE)} minutes after start)"}.get(why)
        if msg and why not in w.said:
            w.say(msg)
            w.said.add(why)
        return w.POLL
    return None

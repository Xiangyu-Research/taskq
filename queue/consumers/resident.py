"""Resident worker (a job on its machine, not in Slurm): WORKER_ID is the name; its machine table worker (read at start) gives how many trainings run at once (slots) and at most how many cores it uses (cpus); a job name per start for the part log.
No claims or errors do not exit at once; it exits 0 only after IDLE_EXIT seconds with nothing running. It keeps claiming after
failures (the hub drains a machine whose tasks keep failing)."""
import os


def active(w):
    return not os.environ.get("SLURM_JOB_ID")


def setup(w):
    e = os.environ
    x = w.table_worker(lambda x: x["id"] == w.W)
    if x.get("cpus") and 0 < int(x["cpus"]) < w.ncpu:
        w.ncpu = int(x["cpus"])
    w.slots = int(x.get("slots") or 1)
    cvd = e.get("CUDA_VISIBLE_DEVICES", "")
    if cvd.isdigit():
        w.nvsel = ["-i", cvd]
    w.tag_each = True
    w.restart_on_change = True
    w.said_idle = None
    w.idle_mark = None


def idle(w, why, now, since, err_since):
    if w.idle_mark != since:
        w.idle_mark, w.said_idle = since, None
    msg = "zomb" if w.zomb else why
    if msg not in ("zomb", "admit") and now - since >= w.IDLE_EXIT:
        w.say(f"nothing running for {int((now - since) // 60)} minutes; exiting (the next pass starts it again when there are tasks ready)")
        return None
    if msg != w.said_idle:
        text = {"zomb": f"unstoppable training still running ({' '.join(r.key for r in w.zomb.values())}); waiting for it to stop (still heartbeating), not exiting yet",
                "nothing": f"no claimable tasks; checking again every {w.IDLE_POLL} seconds",
                "error": f"no claimable tasks; checking again every {w.IDLE_POLL} seconds",
                "paused": "the queue refuses claims (its disk is unreadable or its state is not in this code's format); waiting",
                "wait": f"a task ahead just stopped; waiting for it (at most {w.PATIENCE // 60} minutes after start)"}.get(msg)
        if text:
            w.say(text)
        w.said_idle = msg
    return w.IDLE_POLL

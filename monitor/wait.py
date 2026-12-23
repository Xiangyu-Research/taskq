#!/usr/bin/env python3
"""taskq wait: wait on the hub until tasks reach a state, then exit; reads only, ends by itself.

    taskq wait <key>... [--until running|done|failed|settled] [--timeout 6h] [--every SECONDS]

Each task's word is the one taskq status shows (queue/taskstate.py, as of the last pass for executors). --until (default
settled): running = running, overdue, coming back or done; done; failed = failed or spec unreadable; settled = done, failed, spec
unreadable, stopped or cancelled (a task stopped by a `taskq move` under way has not settled: the move resumes it). Each key follows
the submission first seen: one removed with taskq rm is cancelled, a later one under the same key is not followed. A task that
settles in another word ends its wait early. Prints a line whenever a word changes. Checks every
--every seconds (default 60), doubling up to 10 minutes unless a longer initial interval is explicitly chosen.
--timeout (default 24h): 90s, 30m, 6h, 2d. Exit codes (proto.WAIT_EXIT):
0 every task reached, 1 some settled in another word, 4 a key not known or removed from the queue without results, 5 cannot read, 124 timed out.
"""
import argparse
from contextlib import nullcontext
import json
import signal
import subprocess
import os
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402


class WaitUsage(ValueError):
    """The bounded probe is running on a machine other than the Hub."""


# Keep OS timer conversions in a well-supported range even for long waits.
TIMER_CHUNK = 24 * 3600


def snapshot(keys=None, tracked=None):
    """Read queue, stop ownership and move generation in the same SQLite snapshot. tracked: {key: added} of the submissions
    followed so far; one no longer queued takes only its own recorded end (done or cancelled). A key neither queued nor followed
    is [None, None, how its last submission ended before the wait] (gone)."""
    import events
    import intents as I
    import taskq
    import taskstate as TS
    if taskq.off_hub("wait"):
        raise WaitUsage()
    store = taskq.ST()
    has_db = store.db and store.exists()
    with store.read_snapshot() if has_db else nullcontext():
        status = taskq.display_status(full=set())
        if not TS.queue_readable(status):
            raise OSError("cannot read hub queue")
        q = [row for row in status["tasks"] if keys is None or row["key"] in keys]
        rows = TS.observe(q, datetime.now())
        moves = I.only(store.conn(), resuming=True, hub={row["key"]: row for row in q}) if has_db else {}
        out = {k: [t["word"], t["added"]] for k, t in rows.items()}
        lost = [(k, a) for k, a in (tracked or {}).items() if not P.same_stamp((out.get(k) or [None, None])[1], a)]
        ended = events.ended(store.conn(), lost) if has_db and lost else {}
        for k, a in lost:
            out[k] = [ended.get((k, a)), a]
        for k in (keys or ()) if has_db else ():
            if k not in out and k not in (tracked or {}) and (last := events.last_submission(store.conn(), k)):
                out[k] = [None, None, last["word"]]
        return out, list(moves)


def poll(end, keys, tracked):
    """Bound the whole read, including a blocked filesystem or a subprocess on the store."""
    p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--snapshot", json.dumps(dict(keys=keys, tracked=tracked))],
                         start_new_session=True,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        while True:
            try:
                output, err = p.communicate(timeout=max(0, min(TIMER_CHUNK, end - time.monotonic())))
                break
            except subprocess.TimeoutExpired:
                if time.monotonic() >= end:
                    raise
    except BaseException:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            p.wait(timeout=0.1)
        except subprocess.TimeoutExpired:
            pass
        raise
    if p.returncode == P.WAIT_EXIT["usage"]:
        raise WaitUsage(err.strip())
    if p.returncode:
        raise OSError(err.strip().splitlines()[-1] if err.strip() else "cannot read queue")
    return json.loads(output)


def verdict(want, w, moved=False):
    if w == "stopped" and moved:
        return None
    if w is None:
        return "gone"
    if w in P.WAIT_UNTIL[want]:
        return "reached"
    return "other" if w in P.WAIT_SETTLED else None


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq wait", description=__doc__.split("\n\n")[0])
    ap.add_argument("keys", nargs="+")
    ap.add_argument("--until", choices=list(P.WAIT_UNTIL), default="settled")
    ap.add_argument("--timeout", type=P.seconds, default=P.WAIT_TIMEOUT)
    ap.add_argument("--every", type=P.seconds, default=P.WAIT_POLL[0])
    try:
        a = ap.parse_args(argv)
        if a.every <= 0:
            ap.error("--every must be positive")
        a.keys = list(dict.fromkeys(a.keys))
    except SystemExit as e:
        return P.WAIT_EXIT["usage"] if e.code else 0
    # Start the deadline before the first project/plugin import in the child.
    # Zero means one immediate bounded check, not an unlimited wait.
    end, step, last, out, tracked = time.monotonic() + (a.timeout or P.SITE_STATUS_TIMEOUT), a.every, {}, {}, {}
    while time.monotonic() < end:
        try:
            cur, mv = poll(end, a.keys, tracked)
        except subprocess.TimeoutExpired:
            break
        except (OSError, ValueError) as e:
            if time.monotonic() >= end:
                break
            if str(e):
                print(f"taskq wait: {e}", file=sys.stderr)
            return P.WAIT_EXIT["usage" if isinstance(e, WaitUsage) else "unreadable"]
        if time.monotonic() >= end:
            break
        for k in a.keys:
            if k in out:
                continue
            w, added, *before = cur.get(k) or (None, None)
            if added is not None:
                tracked.setdefault(k, added)
            if w != last.get(k, ""):
                was = f"not in the queue; its last submission ended {P.TASK_WORDS[before[0]]} before this wait" if before and before[0] else "not known"
                print(f"{datetime.now():%H:%M} {k}: {P.TASK_WORDS.get(w, w) if w else was}", flush=True)
                last[k] = w
            v = verdict(a.until, w, k in mv)
            if v:
                out[k] = v
        if len(out) == len(a.keys):
            break
        if not a.timeout:
            break
        wake = min(end, time.monotonic() + step)
        while (remaining := wake - time.monotonic()) > 0:
            time.sleep(min(TIMER_CHUNK, remaining))
        step = min(step * 2, max(P.WAIT_POLL[1], a.every))
    if len(out) < len(a.keys):
        print(f"taskq wait: timed out; still waiting on {', '.join(k for k in a.keys if k not in out)}", file=sys.stderr)
        return P.WAIT_EXIT["timeout"]
    for r in ("gone", "other"):
        if r in out.values():
            return P.WAIT_EXIT[r]
    return P.WAIT_EXIT["reached"]


if __name__ == "__main__":
    if sys.argv[1:2] == ["--snapshot"]:
        try:
            ask = json.loads(sys.argv[2])
            print(json.dumps(snapshot(set(ask["keys"]), ask["tracked"])))
        except WaitUsage:
            sys.exit(P.WAIT_EXIT["usage"])
    else:
        sys.exit(main(sys.argv[1:]))

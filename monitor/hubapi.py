#!/usr/bin/env python3
"""taskq hub get: one document of the hub API as a line of JSON (UTF-8); reads only, on the hub.

    taskq hub get <document> [<parameter>=<value> ...]

The documents and their fields are in proto.py (API_DOCS and the tables it names); taskq hub get index lists them. They hold
what taskq status, taskq status --all and taskq show print, as data: the file service passes them on over HTTP (sync/web.py)
and the web console (sync/ui/) draws its page from them. A document depends only on its name and parameters and is read from
what the hub has on disk, so it is as of the last pass; making one connects to no machine.

A request that cannot be answered prints {version, error: {kind, text}} instead (proto.API_ERROR) and exits with 2
(bad_request: unknown, repeated, missing or malformed parameter) or 4 (not_found: no such document, or nothing under that
parameter), or 5 (failed: queue temporarily unreadable).
"""
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402

CODES = dict(bad_request=P.EXIT["api_bad"], not_found=P.EXIT["api_none"], failed=P.EXIT["api_read"])


class Refused(Exception):
    def __init__(self, kind, text):
        super().__init__(text)
        self.kind, self.text = kind, text


def epoch(v):
    """A time as the core keeps it (datetime, seconds, or 'YYYY-MM-DD HH:MM[:SS]' in this machine's time) -> whole seconds since
    the epoch; None when there is none or it cannot be read."""
    if isinstance(v, datetime):
        return int(v.timestamp())
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return int(v)
    for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return int(time.mktime(time.strptime(v, f)))
        except (TypeError, ValueError):
            pass
    return None


def cut(fields, d):
    return {k: d[k] for k in fields}


def head(now):
    import cfg
    M = cfg.mtab()
    return dict(version=P.API_VERSION, now=epoch(now), hub=M.hub(), labels={n: m.get("label", n) for n, m in M.MACHINES.items()},
                words=[list(x) for x in P.TASK_WORDS.items()])


def rower(d):
    """What summary.read_local read -> a function turning one taskstate.compute row into API_TASK."""
    import taskstate as TS
    queue = list((d["queue"] or {}).get("tasks") or [])
    qt = {t["key"]: t for t in queue}
    rank = TS.ranks(queue)

    def row(t):
        x = qt.get(t["key"]) or {}
        return cut(P.API_TASK, dict(key=t["key"], exp=t["exp"], step=t["step"], phase=t.get("phase"), title=t.get("title"), group=t.get("group"),
                                    word=TS.WORD_NAME[t["word"]], where=t["where"],
                                    frac=None if t["frac"] is None else round(t["frac"], 4), eta=epoch(t["eta"]), since=epoch(t["since"]),
                                    last=epoch(t["last"]), epochs=t["epochs"], total=t["total"], nice=x.get("nice"),
                                    rank=rank.get(t["key"]), note=None if x.get("state") == P.S_CLAIMED else x.get("note") or None))
    return row


def count(c):
    import taskstate as TS
    return {TS.WORD_NAME[w]: n for w, n in c.items() if w in TS.WORD_NAME and n}


# ---------------- documents ----------------
def index(now):
    docs = [cut(P.API_DOC, dict(name=n, needs=list(needs), takes=list(takes), text=text)) for n, (needs, takes, text) in P.API_DOCS.items()]
    return cut(P.API_INDEX, dict(version=P.API_VERSION, documents=docs))


def summary(now, d=None, built=None):
    """d: what summary.read_local read (tests pass their own)."""
    import summary as SU
    d = SU.read_local(now) if d is None else d
    o = built if built is not None else SU.build(d, now)
    row = rower(d)
    machines = [cut(P.API_MACHINE, dict(
        m, read=epoch(m["read"]), count=count(m["count"]),
        jobs=dict(running=m["jobs"][0], queued=m["jobs"][1]) if m["jobs"] is not None else None,
        held=[cut(P.API_HELD, dict(h, since=epoch(h["since"]))) for h in m["held"]],
        running=[row(t) for t in sorted(m["running"], key=lambda t: t["key"])])) for m in o["machines"]]
    steps = [dict(step=s, total=c["total"], count=count(c)) for s, c in sorted(o["steps"].items(), key=lambda x: (-x[1]["total"], x[0]))]
    return cut(P.API_SUMMARY, dict(
        head(now), checked=epoch(o["checked"]), queue_ok=o["queue_ok"],
        attention=[cut(P.API_ATTENTION, dict(id=a["id"], text=a["text"], since=epoch(a.get("since")), more=list(a.get("more") or [])))
                   for a in o["attention"]],
        running=[row(t) for t in o["tasks"].values() if t["word"] in (SU.RUNNING, SU.OVERDUE)],
        machines=machines, steps=steps, soon=[row(t) for t in o["soon"]], window=P.SUMMARY_WINDOW, done=o["done"], failed=o["failed"],
        finish=cut(P.API_FINISH, dict(o["finish"], eta=epoch(o["finish"]["eta"])))))


def tasks(now, d=None, rows=None):
    import summary as SU
    d = SU.read_local(now, history=False) if d is None else d
    row = rower(d)
    if rows is None:
        rows = SU.task_rows(d, now)
    return cut(P.API_TASKS, dict(head(now), checked=epoch(d["checked"]), queue_ok=SU.TS.queue_readable(d["queue"]), tasks=[row(t) for t in rows.values()]))


def task(now, key, d=None):
    import summary as SU
    import show
    d = SU.read_local(now, (key,), history=False) if d is None else d
    queue_ok = SU.TS.queue_readable(d["queue"])
    q = (d["queue"] or {}).get("tasks") or []
    rows = SU.task_rows(d, now)
    o = show.gather(key, q, rows, queue_ok=queue_ok)
    if o is None:
        if not queue_ok:
            raise Refused("failed", "hub queue unavailable; cannot confirm whether this task exists, please retry")
        raise Refused("not_found", f"no task {key}: neither in the hub queue nor in the experiment table")
    t = rows.get(key)
    return cut(P.API_TASK_PAGE, dict(head(now), queue_ok=queue_ok, key=key, task=rower(d)(t) if t else None, why=o, page=show.show(o)))


XFER_LOG = 2 * 10 ** 6  # bytes read from the end of a transfer job's log
LOG_PREVIEW = 16 * 1024  # bound the response even for a single very long line


def read_log(d, jid, limit):
    import jobs
    try:
        with open(jobs.path(d, jid, "log"), "rb") as f:
            size = f.seek(0, 2)
            f.seek(max(0, size - limit))
            return f.read(limit)
    except OSError:
        return b""


def recent_log(data):
    return "\n".join(data[-LOG_PREVIEW:].decode("utf-8", "replace").splitlines()[-50:])


def transfer_log(now, job, d=None):
    import cfg
    import jobs
    if not re.fullmatch(r"[1-9][0-9]{0,18}", job):
        raise Refused("bad_request", "job must be a positive job number")
    d = d or cfg.state(P.JOBS)
    jid = int(job)
    j = jobs.get(d, jid)
    if not j or j.get("step") == P.ENV_BUILD:
        raise Refused("not_found", f"no transfer job {jid}")
    return cut(P.API_TRANSFER_LOG, dict(version=P.API_VERSION, now=epoch(now), id=jid, log=recent_log(read_log(d, jid, LOG_PREVIEW))))


def moving(text):
    """A transfer job's log (proto.XFER_* lines after the time) -> the API_TRANSFER fields read from it."""
    start, moved = (re.compile(r) for r in P.XFER_READ)
    out = dict(moved=None, total=None, speed=None, average=None, last=None, sent=0, batches=0)
    batch, seen, round_base, round_at = None, [], 0, None
    for ln in text.splitlines():
        t, body = epoch(ln[:19]), ln[20:]
        if t is None:
            continue
        if m := start.match(body):
            batch, seen, round_base, round_at = (t, int(float(m["gb"]) * 1e9)), [], 0, None
        elif m := re.fullmatch(r"transfer round \d+ from (\d+) bytes", body):
            round_base, round_at, seen = int(m[1]), t, []
        elif m := moved.match(body):
            seen.append((t, int(float(m["moved"]) * 1e9), int(float(m["total"]) * 1e9)))
        elif body.startswith(P.XFER_DONE):
            exact = re.search(r" \(bytes sent: (\d+)\)$", body)
            out["sent"] += int(exact[1]) if exact else batch[1] if batch else seen[-1][2] if seen else 0
            out["batches"] += 1
            batch, seen, round_base, round_at = None, [], 0, None
    if seen:
        t, b, total = seen[-1]
        began = round_at if round_at is not None else batch[0] if batch else None
        out.update(moved=b, total=total, last=t, average=int(b / (t - began)) if began is not None and t > began else None,
                   speed=int((b - seen[-2][1]) / (t - seen[-2][0])) if len(seen) > 1 and t > seen[-2][0] and b >= seen[-2][1] else None)
        out["sent"] += round_base + b
    elif batch:
        out.update(moved=0, total=batch[1])
        out["sent"] += round_base
    return out


def transfers(now, d=None):
    """d: the hub's jobs dir (tests pass their own)."""
    import cfg
    import jobs
    d = d or cfg.state(P.JOBS)
    rows, backups, history = [], {}, []
    for j in jobs.jobs(d):
        if j.get("step") == P.BACKUP and j.get("to"):
            b = backups.setdefault(j["to"], dict(machine=j["to"], success=None))
            if j["state"] == "done":
                b["success"] = epoch(j.get("ended"))
            b.update(state=j["state"], next=epoch(j["started"] + P.BACKUP_EVERY))
        if j.get("step") == P.ENV_BUILD:
            continue
        job = dict(id=j["id"], name=j["name"], step=j.get("step"), to=j.get("to"), label=j.get("label"), started=epoch(j.get("started")))
        if j["state"] != "running":
            history.append(cut(P.API_TRANSFER_HISTORY, dict(job, state=j["state"], ended=epoch(j["ended"]), rc=j["rc"])))
            continue
        data = read_log(d, j["id"], XFER_LOG)
        text = data.decode("utf-8", "replace")
        last = text.rstrip().splitlines()[-1] if text.strip() else ""
        waiting = None
        channel = j.get("to")
        if m := re.search(r"another tunnel transfer to (\S+) is running", last):
            channel, waiting = m[1], "transfer"
        elif "another transfer to " in last and "waiting for it" in last:
            waiting = "staging"
        elif "backup waiting for task transfers" in last:
            waiting = "foreground"
        elif m := re.search(r"tunnel transfer of .* (?:to|from) ([^: ]+):", text[text.rfind("tunnel transfer of "):]):
            channel = m[1]
        rows.append(cut(P.API_TRANSFER, dict(job, **moving(text), waiting=waiting, channel=channel, log=recent_log(data))))
    history.sort(key=lambda j: (j["ended"] or j["started"] or 0, j["id"]), reverse=True)
    return cut(P.API_TRANSFERS, dict(head(now), transfers=rows, backups=list(backups.values()), history=history))


DOCS = dict(index=index, summary=summary, tasks=tasks, task=task, transfers=transfers, transfer_log=transfer_log)


def get(name, params=None, now=None):
    """-> the document (a dict whose top level is the table API_DOCS names); raises Refused."""
    params = dict(params or {})
    if name not in P.API_DOCS:
        raise Refused("not_found", f"no document {name} (there are: {', '.join(P.API_DOCS)})")
    needs, takes, _ = P.API_DOCS[name]
    for k in params:
        if k not in needs + takes:
            raise Refused("bad_request", f"{name} takes no parameter {k}" + (f" (it takes: {', '.join(needs + takes)})" if needs + takes else ""))
    for k in needs:
        if not params.get(k):
            raise Refused("bad_request", f"{name} needs {k}=<value>")
    import taskq
    try:
        return DOCS[name](now or datetime.now(), **params)
    except (sqlite3.ProgrammingError, sqlite3.IntegrityError):
        raise
    except (taskq.DiskError, OSError, sqlite3.DatabaseError):
        raise Refused("failed", f"hub data for {name} is temporarily unreadable; please retry") from None


def refusal(kind, text):
    return cut(P.API_ERROR, dict(version=P.API_VERSION, error=dict(kind=kind, text=text)))


def dump(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":"), default=str)


def out(o):
    sys.stdout.flush()
    sys.stdout.buffer.write(dump(o).encode() + b"\n")  # UTF-8 whatever this process's locale is
    sys.stdout.buffer.flush()


def usage():
    import views
    return "\n".join(["usage: taskq hub get <document> [<parameter>=<value> ...]", "", __doc__.split("\n\n")[0].split(": ", 1)[1], "", "documents:"]
                     + views.doc_list() + ["", "Fields: queue/proto.py (API_*). A refused request prints {version, error: {kind, text}} and exits with "
                               f"{CODES['bad_request']} (bad_request), {CODES['not_found']} (not_found) or {CODES['failed']} (failed)."])


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(usage(), file=sys.stdout if argv else sys.stderr)
        return 0 if argv else P.EXIT["api_bad"]
    import taskq
    if taskq.off_hub("hub get"):
        return P.EXIT["no_queue"]
    name, params = argv[0], {}
    try:
        for a in argv[1:]:
            k, eq, v = a.partition("=")
            if not eq or not re.fullmatch(P.API_NAME, k):
                raise Refused("bad_request", f"not <parameter>=<value>: {a}")
            if k in params:
                raise Refused("bad_request", f"{k} is given twice")
            params[k] = v
        out(get(name, params))
        return 0
    except Refused as e:
        out(refusal(e.kind, e.text))
        return CODES[e.kind]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

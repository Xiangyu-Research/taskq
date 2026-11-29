#!/usr/bin/env python3
"""taskq hub get: one document of the hub API as a line of JSON (UTF-8); reads only, on the hub.

    taskq hub get <document> [<parameter>=<value> ...]

The documents and their fields are in proto.py (API_DOCS and the tables it names); taskq hub get index lists them. They hold
what taskq status, taskq status --all and taskq why print, as data: the file service passes them on over HTTP (sync/web.py)
and the web console (sync/ui/) draws its page from them. A document depends only on its name and parameters and is read from
what the hub has on disk, so it is as of the last health round; making one connects to no machine.

A request that cannot be answered prints {version, error: {kind, text}} instead (proto.API_ERROR) and exits with 2
(bad_request: unknown, repeated, missing or malformed parameter; not_allowed: an action, run by taskq hub do) or 4 (not_found:
no such document, or nothing under that parameter).
"""
import json
import os
import re
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402

NAME = {text: word for word, text in P.TASK_WORDS.items()}
CODES = dict(bad_request=P.EXIT["api_bad"], not_allowed=P.EXIT["api_bad"], not_found=P.EXIT["api_none"])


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
    queue = [t for t in (d["queue"] or {}).get("tasks") or [] if not P.is_smoke(t["key"])]
    qt = {t["key"]: t for t in queue}
    rank = {t["key"]: i + 1 for i, t in enumerate(t for t in queue if t.get("state") != P.S_DONE)}

    def row(t):
        x = qt.get(t["key"]) or {}
        return cut(P.API_TASK, dict(key=t["key"], exp=t["exp"], step=t["step"], word=NAME[t["word"]], where=t["where"],
                                    frac=None if t["frac"] is None else round(t["frac"], 4), eta=epoch(t["eta"]), since=epoch(t["since"]),
                                    last=epoch(t["last"]), epochs=t["epochs"], total=t["total"], nice=x.get("nice"),
                                    rank=rank.get(t["key"]), note=x.get("note") or None))
    return row


def count(c):
    return {NAME[w]: n for w, n in c.items() if w in NAME and n}


# ---------------- documents ----------------
def index(now):
    docs = [cut(P.API_DOC, dict(name=n, needs=list(needs), takes=list(takes), text=text)) for n, (needs, takes, text) in P.API_DOCS.items()]
    acts = [cut(P.API_ACTION, dict(name=n, needs=list(needs), takes=list(takes), scope=scope, text=text))
            for n, (needs, takes, scope, text) in P.API_ACTIONS.items()]
    return cut(P.API_INDEX, dict(version=P.API_VERSION, documents=docs, actions=acts))


def summary(now, d=None):
    """d: what summary.read_local read (tests pass their own)."""
    import summary as SU
    d = SU.read_local(now) if d is None else d
    o = SU.build(d, now)
    row = rower(d)
    notes = d["notices"] if isinstance(d["notices"], dict) else {n: {} for n in d["notices"]}
    machines = [cut(P.API_MACHINE, dict(
        m, read=epoch(m["read"]), count=count(m["count"]), windows=m["windows"] or None,
        jobs=dict(running=m["jobs"][0], queued=m["jobs"][1]) if m["jobs"] is not None else None,
        held=[cut(P.API_HELD, dict(h, since=epoch(h["since"]))) for h in m["held"]],
        running=[row(t) for t in sorted(m["running"], key=lambda t: t["key"])])) for m in o["machines"]]
    steps = [dict(step=s, total=c["total"], count=count(c)) for s, c in sorted(o["steps"].items(), key=lambda x: (-x[1]["total"], x[0]))]
    return cut(P.API_SUMMARY, dict(
        head(now), checked=epoch(o["checked"]), queue_ok=o["queue_ok"],
        attention=[cut(P.API_ATTENTION, dict(id=a["id"], text=a["text"], since=epoch(a.get("since")), more=list(a.get("more") or [])))
                   for a in o["attention"]],
        notices=[dict(name=n, text=(notes[n] or {}).get("text"), since=epoch((notes[n] or {}).get("since"))) for n in o["notices"]],
        machines=machines, steps=steps, soon=[row(t) for t in o["soon"]], window=P.SUMMARY_WINDOW, done=o["done"], failed=o["failed"]))


def tasks(now, d=None):
    import summary as SU
    import taskstate as TS
    d = SU.read_local(now) if d is None else d
    row = rower(d)
    rows = TS.compute((d["queue"] or {}).get("tasks") or [], d["relay"], d.get("stored", ()), now)
    return cut(P.API_TASKS, dict(head(now), checked=epoch(d["checked"]), queue_ok=d["queue"] is not None, tasks=[row(t) for t in rows.values()]))


def task(now, key, d=None):
    import summary as SU
    import taskstate as TS
    import why
    d = SU.read_local(now, (key,)) if d is None else d
    o = why.gather(key, (d["queue"] or {}).get("tasks"))
    if o is None:
        raise Refused("not_found", f"no task {key}: neither in the hub queue nor in the experiment table")
    t = TS.compute((d["queue"] or {}).get("tasks") or [], d["relay"], d.get("stored", ()), now).get(key)
    return cut(P.API_TASK_PAGE, dict(head(now), key=key, task=rower(d)(t) if t else None, why=o, page=why.show(o)))


def ops(now, since=None):
    import db as D
    import events
    if since is not None and not re.fullmatch(r"\d{1,12}", since):
        raise Refused("bad_request", "since must be whole seconds since the epoch")
    t0 = epoch(now) - P.API_OPS_BACK if since is None else int(since)
    db = D.connect(ro=True)
    rows = events.query(db, since=t0, kind=P.EV_OP) if db is not None else []
    done = {}  # one action wrote one event per key it named, all at one time with the same data
    for r in rows:
        o = done.setdefault((r["t"], r["data"]), dict(t=int(r["t"]), data=json.loads(r["data"] or "null") or {}, keys=[], text=r["msg"]))
        if r["key"]:
            o["keys"].append(r["key"])
    out = [cut(P.API_OP, dict(t=o["t"], by=o["data"].get("by"), action=o["data"].get("cmd"), args=o["data"].get("args"), rc=o["data"].get("rc"),
                              keys=o["keys"], text=o["text"], run=o["data"].get("run"))) for o in list(done.values())[::-1][:P.API_OPS_MOST]]
    return cut(P.API_OPS, dict(version=P.API_VERSION, now=epoch(now), since=t0, ops=out))


DOCS = dict(index=index, summary=summary, tasks=tasks, task=task, ops=ops)


def get(name, params=None, now=None):
    """-> the document (a dict whose top level is the table API_DOCS names); raises Refused."""
    params = dict(params or {})
    if name not in P.API_DOCS:
        if name in P.API_ACTIONS:
            raise Refused("not_allowed", f"{name} is an action: run it (POST; taskq hub do)")
        raise Refused("not_found", f"no document {name} (there are: {', '.join(P.API_DOCS)})")
    needs, takes, _ = P.API_DOCS[name]
    for k in params:
        if k not in needs + takes:
            raise Refused("bad_request", f"{name} takes no parameter {k}" + (f" (it takes: {', '.join(needs + takes)})" if needs + takes else ""))
    for k in needs:
        if not params.get(k):
            raise Refused("bad_request", f"{name} needs {k}=<value>")
    return DOCS[name](now or datetime.now(), **params)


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
                               f"{CODES['bad_request']} (bad_request, not_allowed) or {CODES['not_found']} (not_found)."])


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(usage(), file=sys.stdout if argv else sys.stderr)
        return 0 if argv else P.EXIT["api_bad"]
    import taskq
    if taskq.here() != taskq.queue_host():
        print(f"taskq hub get: runs on the hub ({taskq.queue_host()}); this is {taskq.here()}", file=sys.stderr)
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

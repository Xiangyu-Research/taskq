#!/usr/bin/env python3
"""What taskq status (with --all, <machine> or <words>) and taskq problems print, made from the hub API's documents
(proto.API_SUMMARY, API_TASKS) and nothing else: the hub (monitor/summary.py, monitor/notice.py) and a machine that reads the
hub over the network (sync/hubclient.py) print the same. Times are shown in this machine's time zone; machine labels and
the words for where a task is come from the document.
"""
import os
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto as P  # noqa: E402

ACTIVE = ("running", "overdue")  # TASK_WORDS keys of a task that is running
WAITS = ("waiting", "sending", "held")  # on an executor, not started yet


def when(ts, now):
    """Epoch seconds -> HH:MM on the day of now (epoch seconds), otherwise MM-DD HH:MM."""
    d = datetime.fromtimestamp(ts)
    return d.strftime("%H:%M") if d.date() == datetime.fromtimestamp(now).date() else d.strftime("%m-%d %H:%M")


def ago(sec):
    sec = max(0, int(sec))
    return f"{sec // 60} min" if sec < 2 * 3600 else f"{sec / 3600:.1f} h" if sec < 2 * 86400 else f"{sec / 86400:.1f} days"


def stamp(ts):
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts)) if ts else "(none yet)"


def label(doc, n):
    return (doc.get("labels") or {}).get(n, n) if n else ""


def word(doc, w):
    return dict(doc["words"]).get(w, w)


def attention_lines(doc, ids=False):
    """The "Needs you" section of taskq status and taskq problems; ids=True adds each item's id (for taskq notice ack) and
    since when."""
    out = []
    for a in doc["attention"]:
        out.append(f"  ! {a['text']}")
        if ids:
            more = a.get("more") or []
            out.append(f"      {a['id']}" + (f" and {len(more)} more ({', '.join(more[:3])}{', ...' if len(more) > 3 else ''})" if more else "")
                       + (f" (since {when(a['since'], doc['now'])})" if a.get("since") else ""))
    return ["", "Needs you"] + out if out else []


def task_line(doc, t, where=False):
    """One API_TASK. where=True (listings grouped by state): a machine column instead of the state word."""
    now = doc["now"]
    bits = [] if where else [word(doc, t["word"])]
    if t["frac"]:
        bits.append(f"{100 * t['frac']:.0f}%")
    if t["eta"] and t["word"] == "running":
        bits.append(f"done ~{when(t['eta'], now)}")
    elif t["since"] and t["word"] in ACTIVE and not t["frac"]:
        bits.append(f"for {ago(now - t['since'])}")
    w = f"{label(doc, t['where']):<7}" if where and t["where"] else (" " * 7 if where else "")
    return f"    {w}{t['key']:<58} {'  '.join(bits)}".rstrip()


def machine_head(doc, m):
    """One API_MACHINE on a line."""
    c = m["count"].get
    run = sum(c(w, 0) for w in ACTIVE)
    bits = [f"running {run}"]
    if m["slots"] is not None:
        bits.append(f"free {max(0, m['slots'] - run)}/{m['slots']}")
    if m.get("later"):
        bits.append(f"{m['later']} more slot{'s' if m['later'] > 1 else ''} {m['windows']}")
    if m["jobs"] is not None:
        bits.append(f"jobs {m['jobs']['running']} running, {m['jobs']['queued']} queued")
    wait = sum(c(w, 0) for w in WAITS)
    if wait:
        bits.append(f"waiting {wait}" + (f" ({c('sending')} being sent)" if c("sending") else "") + (f" ({c('held')} held)" if c("held") else ""))
    if c("back"):
        bits.append(f"coming back {c('back')}")
    if m["paused"]:
        bits.append(f"paused: {m['paused']}")
    return f"  {m['label']:<7}" + ", ".join(bits)


def summary(doc):
    """API_SUMMARY -> what taskq status prints."""
    now = doc["now"]
    n = len(doc["attention"])
    head = ("running normally" if n == 0 else f"{n} things need you" if n != 1 else "1 thing needs you") if doc["queue_ok"] else "hub queue unreadable"
    out = [f"taskq  {stamp(now)}   {head}", f"as of the health check at {stamp(doc['checked'])}"]
    out += attention_lines(doc)
    out += ["", "Machines"]
    for m in doc["machines"]:
        out.append(machine_head(doc, m))
        out += [task_line(doc, t) for t in m["running"]]
        out += [f"    held: {h['key']} ({h['why']})" for h in m["held"]]
    hours = doc["window"] // 3600
    if doc["soon"]:
        out += ["", f"Due in the next {hours} hours ({len(doc['soon'])})"]
        out += [f"  {when(t['eta'], now):<12} {label(doc, t['where']):<7} {t['key']}" for t in doc["soon"]]
    out += ["", "Progress (done / all)"]
    for s in doc["steps"]:
        c = s["count"].get
        extra = [f"{c(w)} {word(doc, w)}" for w in (*ACTIVE, "failed", "missing") if c(w)]
        left = sum(c(w, 0) for w in (*WAITS, "not_sent"))
        extra += [f"{left} waiting"] if left else []
        extra += [f"{c('not_queued')} not queued yet"] if c("not_queued") else []
        out.append(f"  {s['step']:<10} {c('done', 0):>4} / {s['total']:<5}" + ("  " + ", ".join(extra) if extra else ""))
    out += ["", f"Last {hours} hours: {doc['done']} done, {doc['failed']} failed"]
    if doc["notices"]:
        out.append(f"Notes ({len(doc['notices'])}): {', '.join(x['name'] for x in doc['notices'])}   (taskq problems)")
    out.append("More: taskq status --all | taskq status <machine> | taskq status <part of a key>")
    return "\n".join(out)


def listing(doc, tasks, title):
    """API_TASKS and some of its tasks -> them grouped by where they are, each group by machine then key."""
    out = [f"taskq  {stamp(doc['now'])}   {title}, as of the health check at {stamp(doc['checked'])}"]
    for w, text in doc["words"]:
        g = sorted((t for t in tasks if t["word"] == w), key=lambda t: (label(doc, t["where"]), t["key"]))
        if g:
            out += ["", f"{text} ({len(g)})"] + [task_line(doc, t, where=True) for t in g]
    return "\n".join(out) if len(out) > 1 else out[0] + "\n\nno such task"


def status(get, every=False, words=()):
    """taskq status. get: document name -> that document. -> (text, exit code: 1 when the hub queue could not be read)."""
    if not every and not words:
        s = get("summary")
        return summary(s), 0 if s["queue_ok"] else 1
    s = get("summary") if not every and len(words) == 1 else None
    m = next((x for x in s["machines"] if words[0] in (x["name"], x["label"])), None) if s else None
    d = get("tasks")
    rc = 0 if d.get("queue_ok", True) else 1
    if every:
        return listing(d, d["tasks"], "every task"), rc
    if m:
        return machine_head(s, m) + "\n" + listing(d, [t for t in d["tasks"] if t["where"] == m["name"]], f"tasks on {m['label']}"), rc
    return listing(d, [t for t in d["tasks"] if all(w in t["key"] for w in words)], "tasks matching " + " ".join(words)), rc


def doc_list():
    """The documents of the hub API (proto.API_DOCS), one line each, as taskq hub get --help lists them."""
    w = max(map(len, P.API_DOCS)) + 2
    return [f"  {n:{w}}{' '.join(f'{k}=<value>' for k in needs)}{' ' if needs else ''}{text}" for n, (needs, takes, text) in P.API_DOCS.items()]


def action_list():
    """The actions of the hub API (proto.API_ACTIONS), one line each with the scope they need, as taskq hub do --help lists them."""
    w = max(map(len, P.API_ACTIONS)) + 2
    return [f"  {n:{w}}{text} [{scope}; {', '.join([*needs, *(f'[{k}]' for k in takes)])}]" for n, (needs, takes, scope, text) in P.API_ACTIONS.items()]


def problems(doc):
    """API_SUMMARY -> the lines of taskq problems: what needs someone, with ids, and the notes."""
    out = [f"as of the health check at {stamp(doc['checked'])}"] + (attention_lines(doc, ids=True) or ["", "Nothing needs you"])
    if doc["notices"]:
        out += ["", f"Notes ({len(doc['notices'])})"] + [f"  {n['name']}: {n['text']}" for n in doc["notices"]]
    return out

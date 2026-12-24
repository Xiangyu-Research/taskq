#!/usr/bin/env python3
"""What taskq status (with --all or <words>) and taskq problems print, made from the hub API's documents
(proto.API_SUMMARY, API_TASKS) and nothing else (monitor/summary.py, monitor/problems.py). Times are shown in this machine's time zone; machine labels and
the words for where a task is come from the document.
"""
import os
import sys
import time
from collections import Counter
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto as P  # noqa: E402
import reasons  # noqa: E402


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


def attention_lines(doc, ids=False, details=None):
    """The "Needs you" section of taskq status and taskq problems; ids=True adds each item's id and since
    when."""
    out = []
    for a in doc["attention"]:
        out.append(f"  ! {a['text']}")
        if ids:
            more = a.get("more") or []
            preview = (f" and {len(more)} more ({', '.join(more[:3])}{', ...' if len(more) > 3 else ''})"
                       if more and details is None else "")
            since = f" (since {when(a['since'], doc['now'])})" if a.get("since") else ""
            out.append(f"      {a['id']}{preview}{since}")
            if details is not None:
                for pid in more:
                    row = details.get(pid) or {}
                    out.append(f"      {pid}" + (f": {row.get('plain') or row.get('msg')}" if row else ""))
            elif len(more) > 3:
                out.append("      taskq problems --all lists the remaining IDs")
    return ["", "Needs you"] + out if out else []


def task_line(doc, t, where=False):
    """One API_TASK. where=True (listings grouped by state): a machine column instead of the state word."""
    now = doc["now"]
    bits = [] if where else [word(doc, t["word"])]
    if name := t.get("stage_title") or t.get("title"):
        bits.append(name)
    if t["frac"] is not None:
        bits.append(f"{100 * t['frac']:.0f}%")
    if t["eta"] and t["word"] == "running":
        source = t.get("eta_source")
        hint = f" ({source})" if source == "history" else ""
        bits.append(("done ~" + when(t["eta"], now) if t["eta"] > now else "past estimate") + hint)
    elif t["since"] and t["word"] in P.ACTIVE_WORDS and t["frac"] is None:
        bits.append(f"for {ago(now - t['since'])}")
    w = f"{label(doc, t['where']):<6} " if where and t["where"] else (" " * 7 if where else "")
    return f"    {w}{t['key']:<58} {'  '.join(bits)}".rstrip()


_STATE = dict(stale="stale", unknown="state unknown", refusing="claims refused", drained="not taking work", partial="partly open",
              unobserved="to confirm")


def machine_head(doc, m):
    """One API_MACHINE on a line, from the hub's state, running count, capacity and each worker's claiming."""
    c = m["count"].get
    state = m.get("state")
    bits = [f"claims refused: {reasons.text(m['refusing'])}" if state == "refusing" and m.get("refusing") else _STATE.get(state)]
    bits.append("running unknown" if m.get("running_count") is None
                else f"running {'≥' if m.get('running_partial') else ''}{m['running_count']}")
    if cap := m.get("capacity"):
        if cap.get("queued") is not None:
            bits.append(f"jobs {cap['running']} running, {cap['queued']} queued")
        elif cap["open"] != cap["slots"]:
            bits.append(f"open {cap['open']}/{cap['slots']}" + (f", free {cap['free']}" if cap["free"] is not None else ""))
        elif cap["free"] is not None:
            bits.append(f"free {cap['free']}/{cap['open']}")
    bits += [f"not claiming: {w['job']} ({w.get('claiming_why')})" for w in m.get("worker_stats") or () if w.get("claiming") is False]
    bits += [f"{word(doc, w)} {c(w)}" for w in ("ready", "sending", "back", "stopping", "unobserved") if c(w)]
    if m["paused"]:
        bits.append(f"{'pause unknown' if m.get('pause') == P.PAUSE_UNKNOWN else m.get('pause') or 'paused'}: {m['paused']}")
    for r in m["drains"]:
        reason = f" ({r['why']})" if r["why"] else ""
        end = f" until {when(r['until'], doc['now'])}" if r["until"] else ""
        bits.append(f"drain {r['target']}{reason}{end}")
    return f"  {m['label']:<6} " + ", ".join(b for b in bits if b)


def summary(doc):
    """API_SUMMARY -> what taskq status prints."""
    now = doc["now"]
    n = len(doc["attention"])
    head = ("running normally" if n == 0 else f"{n} things need you" if n != 1 else "1 thing needs you") if doc["queue_ok"] else "hub queue unreadable"
    out = [f"taskq  {stamp(now)}   {head}", f"as of the pass at {stamp(doc['checked'])}"]
    out += attention_lines(doc)
    out += ["", "Machines"]
    shown = set()
    for m in doc["machines"]:
        out.append(machine_head(doc, m))
        for t in m["running"]:
            if t["key"] not in shown:
                out.append(task_line(doc, t))
                shown.add(t["key"])
        out += [f"    held: {h['key']} ({h['why']})" for h in m["held"]]
    other = []
    for t in doc.get("running") or []:
        if t["key"] not in shown:
            other.append(task_line(doc, t, where=True))
            shown.add(t["key"])
    if other:
        out += ["", "Running outside the listed executors", *other]
    if not doc["queue_ok"]:
        return "\n".join(out)
    hours = doc["window"] // 3600
    if doc["soon"]:
        out += ["", f"Due in the next {hours} hours ({len(doc['soon'])})"]
        out += [f"  {when(t['eta'], now):<12} {label(doc, t['where']):<6}  {t['key']}" for t in doc["soon"]]
    out += ["", "Progress (done / all)"]
    out += progress(doc, lone_steps([(s["step"], s["count"], s["total"]) for s in doc["steps"]]))
    out += ["", f"Last {hours} hours: {doc['done']} done, {doc['failed']} failed", finish_line(doc)]
    out.append("More: taskq status --all | taskq status <parts of a key or label> | taskq site status <machine>")
    return "\n".join(out)


def days(sec):
    if sec < 3600:
        return f"{max(1, round(sec / 60))} min" if sec > 0 else "now"
    return f"{sec / 86400:.0f} days" if sec >= 2 * 86400 else f"{sec / 3600:.0f} hours"


def finish_line(doc):
    """API_SUMMARY's finish -> one line: when every task left is expected done, and what that leaves out."""
    f, now = doc["finish"], doc["now"]
    n, unknown, blocked = f["tasks"], f["unknown"], f["stuck"]
    if f.get("state") == "done":
        return "Finish: nothing left to run"
    counts = [f"{n} covered by the planning model"] if n else []
    if unknown:
        counts.append(f"{unknown} not estimated")
    if blocked:
        counts.append(f"{blocked} blocked")
    estimate = ("no finish time available" if f["eta"] is None or not n else
                f"covered work estimated in {days(f['eta'] - now)} (around {when(f['eta'], now)})")
    history = (f"; observed {f['pace'] / 3600:.0f} running task-hours/day over {days(f['over'])}"
               if f["pace"] else "")
    return f"Finish: {', '.join(counts)}; {estimate}{history}"


def lone_steps(rows):
    """Progress rows -> the same, with the steps of one completed task in one "other steps" row at the end
    (when there are several); rows of workspace dirs (ending in "/") stay."""
    rest, counts, n = [], Counter(), 0
    for row in rows:
        name, count, total = row
        if total == 1 and not name.endswith("/") and count.get("done") == 1:
            n += 1
            counts.update(count)
        else:
            rest.append(row)
    return rest + [(f"other steps ({n})", dict(counts), n)] if n > 1 else rows


def progress(doc, rows):
    """(name, {word: tasks}, all tasks) rows -> the lines of a Progress section: done / all, then what is not done."""
    w = max([10] + [len(n) for n, _, _ in rows])
    out = []
    for name, count, total in rows:
        c = count.get
        extra = [f"{c(x)} {word(doc, x)}" for x in P.TASK_WORDS if x != "done" and c(x)]
        out.append((f"  {name:<{w}} {c('done', 0):>4} / {total:<5}" + ("  " + ", ".join(extra) if extra else "")).rstrip())
    return out


def totals(doc, tasks):
    """API_TASKs -> one line: how many, done, running, failed, then any other word with tasks."""
    c = Counter(t["word"] for t in tasks)
    bits = [f"{c['done']} done", f"{sum(c[x] for x in P.ACTIVE_WORDS)} running", f"{c['failed']} failed"]
    bits += [f"{c[x]} {name}" for x, name in doc["words"] if c[x] and x not in (*P.ACTIVE_WORDS, "done", "failed")]
    return f"{len(tasks)} task{'' if len(tasks) == 1 else 's'}: " + ", ".join(bits)


def groups(doc, tasks):
    """API_TASKs -> the total line, then a Progress row per group when there are several (a workspace step's group: the dir
    holding its workspace; other tasks: their step)."""
    by = {}
    for t in tasks:
        by.setdefault(t.get("group") or t["step"], []).append(t)
    rows = [(n, Counter(t["word"] for t in g), len(g)) for n, g in sorted(by.items())]
    return ["", totals(doc, tasks)] + (progress(doc, rows) if len(rows) > 1 else [])


def listing(doc, tasks, title, counted=False):
    """API_TASKS and some of its tasks -> them grouped by where they are, each group by machine then key. counted=True: first
    their counts (groups)."""
    out = [f"taskq  {stamp(doc['now'])}   {title}, as of the pass at {stamp(doc['checked'])}"]
    seen_queue = doc.get("queue_ok", True)
    if not seen_queue:
        out += ["", "Hub queue unavailable; this list may be incomplete."]
    out += groups(doc, tasks) if counted and tasks else []
    for w, _ in doc["words"]:
        g = sorted((t for t in tasks if t["word"] == w), key=lambda t: (label(doc, t["where"]), t["key"]))
        if g:
            out += ["", f"{word(doc, w)} ({len(g)})"] + [task_line(doc, t, where=True) for t in g]
    if not tasks:
        out += ["", "no such task" if seen_queue else "no matching task in the available records"]
    return "\n".join(out)


def status(get, every=False, words=()):
    """taskq status. get: document name -> that document; words: each in a task's key or title. -> (text, exit code: 1 when the
    hub queue could not be read)."""
    if not every and not words:
        s = get("summary")
        return summary(s), 0 if s["queue_ok"] else 1
    d = get("tasks")
    rc = 0 if d.get("queue_ok", True) else 1
    if every and not words:
        return listing(d, d["tasks"], "every task"), rc
    fields = ("key", "title", "stage_title", "step", "group", "phase")
    terms = [w.lower() for w in words]
    hit = [t for t in d["tasks"] if all(any(w in (t.get(k) or "").lower() for k in fields) for w in terms)]
    return listing(d, hit, "tasks matching " + " ".join(words), counted=True), rc


def doc_list():
    """The documents of the hub API (proto.API_DOCS), one line each, as taskq hub get --help lists them."""
    w = max(map(len, P.API_DOCS)) + 2
    return [f"  {n:{w}}{' '.join(f'{k}=<value>' for k in needs)}{' ' if needs else ''}{text}" for n, (needs, takes, text) in P.API_DOCS.items()]


def problems(doc, details=None):
    """API_SUMMARY -> the lines of taskq problems: what needs someone, with ids."""
    heading = [f"as of the pass at {stamp(doc['checked'])}"]
    available = doc.get("queue_ok", False)
    if not available:
        heading += ["", "Hub queue unavailable; this list may be incomplete."]
    return heading + (attention_lines(doc, ids=True, details=details) or (["", "Nothing needs you"] if available else []))

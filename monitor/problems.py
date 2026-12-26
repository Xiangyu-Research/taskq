#!/usr/bin/env python3
"""Problems: those the passes find and those posted by hand, stored in the hub database (queue/db.py).

    taskq problems [--all] [--json]                         what needs you (the same list as taskq status);
                                                            --all: also info problems and those not reported yet
    taskq problems post <name> [--push] [--at T] [text...]  post a problem by hand, or change it (reads stdin when no text);
                                                            --at: report it from then on; --push: push it to the phone (otherwise only listed)
    taskq problems clear <name>...                          remove posted problems (a missing one is not an error)

A posted problem (posted:<name>) stays until it is cleared; the others disappear once solved. Names use only letters, digits, _ and -.
"""
import argparse
import datetime
import json
import math
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto  # noqa: E402
import cfg  # noqa: E402
import db as D  # noqa: E402

TF = "%Y-%m-%d %H:%M:%S.%f"


def open_db(write=True):
    """Hub database -> connection, or None. write=True creates it when missing."""
    return D.connect(create=write, ro=not write)


# ---------------- problems ----------------
def problems(db):
    """-> ({id: problem dict}, time of the last pass or None)."""
    if db is None:
        return {}, None
    return {pid: json.loads(b) for pid, b in db.execute("SELECT id, body FROM problem")}, D.get_meta(db, "checked")


def save_problems(db, cur, checked):
    """Replace the problem list. A posted problem is written only when it is still as the pass read it: one posted, changed or
    cleared meanwhile stays as it is."""
    like = proto.alert_id("posted", "%")
    with D.tx(db):
        now = {pid: json.loads(b).get("posted") for pid, b in db.execute("SELECT id, body FROM problem WHERE id LIKE ?", (like,))}
        db.execute("DELETE FROM problem WHERE id NOT LIKE ?", (like,))
        db.executemany("INSERT OR REPLACE INTO problem(id, body) VALUES(?, ?)",
                       [(k, json.dumps(v, ensure_ascii=False)) for k, v in cur.items()
                        if proto.alert_type(k) != "posted" or v.get("posted") and now.get(k) == v["posted"]])
        D.set_meta(db, "checked", checked)


def acknowledge(db, cur, messages):
    """Only acknowledge the delivered generation. An edit keeps its text, a clear/repost keeps its own pending delivery."""
    with D.tx(db):
        causes = D.get_meta(db, "notified_causes", {})
        for cause, ids, level in messages:
            receipt = dict(n=len(ids), level=level)
            if proto.alert_type(cause) == "posted":
                receipt["generation"] = cur[ids[0]].get("generation")
            for pid in ids:
                # Only the pass writes automatic problems. Users can replace posted records during network I/O.
                changed = db.execute("""
                    UPDATE problem SET body=json_set(body, '$.notified', json('true'))
                    WHERE id=? AND json_extract(body,'$.generation') IS ?
                """, (pid, cur[pid].get("generation"))).rowcount
                if changed:
                    causes[cause] = receipt
        D.set_meta(db, "notified_causes", causes)


def valid(name):
    return bool(re.fullmatch(proto.POSTED_NAME, name or ""))


def posted_problem(name, text, first, at=None, push=False, stamp=None, notified=False):
    """Problem posted:<name> since first (%Y-%m-%d %H:%M), reported from at (seconds since the epoch; None: at once) -> (id, body).
    stamp: when it was posted (TF; default now), what a pass checks before writing it back (save_problems)."""
    pid = proto.alert_id("posted", name)
    data = dict(name=name, push=True) if push else dict(name=name)
    t0 = time.mktime(time.strptime(first, "%Y-%m-%d %H:%M"))
    after = max(0, math.ceil((at - t0) / 60)) if at else 0
    return pid, dict(msg=text.strip(), level="normal", kind="state", after=after, data=data, first=first, notified=notified,
                     active=time.time() >= t0 + 60 * after, cause=proto.alert_cause(pid, data), push=proto.alert_push(pid, data),
                     members=1, posted=stamp or datetime.datetime.now().strftime(TF))


def post(db, name, text, at=None, push=False):
    """Post problem posted:<name> (at: seconds since the epoch it is reported from) -> its id. Posted again (a script posting
    the same reminder each run): its first time and whether it was pushed are kept, so it is pushed once."""
    pid = proto.alert_id("posted", name)
    with D.tx(db):
        old = db.execute("SELECT body FROM problem WHERE id=?", (pid,)).fetchone()
        old = json.loads(old[0]) if old else {}
        pid, body = posted_problem(name, text, old.get("first") or time.strftime("%Y-%m-%d %H:%M"), at, push,
                                   notified=bool(old.get("notified")))
        # Edits keep their notification generation. A clear followed by a new
        # post, even in the very same minute, starts an independent reminder.
        body["generation"] = old.get("generation") or old.get("posted") or body["posted"]
        db.execute("INSERT OR REPLACE INTO problem(id, body) VALUES(?, ?)", (pid, json.dumps(body, ensure_ascii=False)))
    return pid


def clear(db, name):
    with D.tx(db):
        return db.execute("DELETE FROM problem WHERE id=?", (proto.alert_id("posted", name),)).rowcount > 0


# ---------------- command line ----------------
def grouped(rows):
    """Group (id, record) pairs and choose the same representative for status and delivery."""
    groups = {}
    for pid, row in rows:
        groups.setdefault(row.get("cause") or pid, []).append((pid, row))
    for cause, items in groups.items():
        items.sort(key=lambda item: proto.alert_order(item[0], item[1].get("level"), item[1].get("first")))
        yield cause, items


def problem_rows(probs, everything=False):
    """-> [proto.PROBLEM_FIELDS dict] with plain wording; by default only active ones."""
    sys.path.insert(0, HERE)
    try:
        import plain as PL
    except Exception:  # noqa: BLE001
        PL = None
    rows = []
    for pid, p in sorted(probs.items()):
        if not everything and not (p.get("active") and p.get("level") != "info"):
            continue
        try:
            pl = PL.problem(pid, p) if PL else p.get("msg")
        except Exception:  # noqa: BLE001
            pl = p.get("msg")
        r = dict(p, id=pid, plain=pl, type=proto.alert_type(pid))
        if r.get("cause") is None:  # saved by a pass before causes
            r.update(cause=proto.alert_cause(pid, p.get("data")), push=proto.alert_push(pid, p.get("data")) and p.get("level") != "info",
                     members=1)
        rows.append({k: r.get(k) for k in proto.PROBLEM_FIELDS})
    return rows


def cmd_problems(argv):
    ap = argparse.ArgumentParser(prog="taskq problems", description="Problems found by the last pass and problems posted by hand")
    ap.add_argument("--all", action="store_true", help="also list info problems and those not reported yet (waiting for after or --at)")
    ap.add_argument("--json", action="store_true", help="saved problem records only; taskq hub get summary includes full attention and queue availability")
    a = ap.parse_args(argv)
    if a.json:
        with D.reader() as db:
            probs, checked = problems(db)
            rows = problem_rows(probs, a.all)
        print(json.dumps(dict(version=proto.VERSION, checked=checked, problems=rows), ensure_ascii=False))
        return 0
    sys.path.insert(0, HERE)
    import hubapi  # the same "Needs you" list as taskq status (problems, overdue tasks, executors with no news)
    import views
    from datetime import datetime
    import summary
    now = datetime.now()
    data = summary.read_local(now)
    doc = hubapi.summary(now, data)
    if a.all:
        rows = problem_rows(data["saved_problems"], True)
    out = views.problems(doc, details={r["id"]: r for r in rows} if a.all else None)
    if a.all:
        seen = {i for x in doc["attention"] for i in [x["id"], *x["more"]]}
        rest = [r for r in rows if r["id"] not in seen]
        out += ["", f"Info and not reported yet ({len(rest)})"] + [f"  [{r['level']}] {r['plain'] or r['msg']}\n      {r['id']} (since {r['first']})"
                                                                for r in rest] if rest else []
    print("\n".join(out))
    return 0 if doc.get("queue_ok", False) else 1


def main(argv):
    if argv[:1] not in (["post"], ["clear"]):
        return cmd_problems(argv)
    ap = argparse.ArgumentParser(prog="taskq problems", description="Problems posted by hand (taskq problems lists them)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("post", help="post a problem or change it")
    p.add_argument("name")
    p.add_argument("text", nargs="*", help="text (reads stdin when omitted)")
    p.add_argument("--at", help="report it from then on (YYYY-MM-DD[ HH:MM], or in 2h / 3d)")
    p.add_argument("--push", action="store_true", help="push it to the phone like other problems (otherwise only listed)")
    p = sub.add_parser("clear", help="remove posted problems")
    p.add_argument("names", nargs="+")
    a, rest = ap.parse_known_args(argv)
    if rest and (a.cmd != "post" or any(x.startswith("-") for x in rest)):
        ap.error(f"unrecognized arguments: {' '.join(rest)}")
    if rest:  # post's text after --at (before Python 3.13 argparse stops filling text at the first option)
        a.text += rest
    bad = [n for n in ([a.name] if a.cmd == "post" else a.names) if not valid(n)]
    if bad:
        print(f"Names may use only letters, digits, _ and -: {', '.join(bad)}", file=sys.stderr)
        return 2
    if a.cmd == "post":
        text = " ".join(a.text).strip()
        if not a.text and not sys.stdin.isatty():
            text = sys.stdin.read().strip()
        if not text:
            print("Need text (argument or stdin)", file=sys.stderr)
            return 2
        at = None
        if a.at:
            import events
            try:
                at = events.ahead(a.at)
            except ValueError as e:
                print(e, file=sys.stderr)
                return 2
    if cfg.refuse_in_task(f"problems {a.cmd}", D.path()):
        return proto.EXIT["no_queue"]
    db = D.connect_write()
    if db is None:
        print(f"taskq: cannot write the database at {D.path()} (on a network file system, or created by a newer taskq)", file=sys.stderr)
        return 1
    if a.cmd == "post":
        pid = post(db, a.name, text, at, a.push)
        print(f"Posted {pid}{', reported from ' + time.strftime('%Y-%m-%d %H:%M', time.localtime(at)) if at else ''}"
              f"{', push requested' if a.push else ''}: {text}")
        return 0
    for n in a.names:
        print(f"Cleared {n}" if clear(db, n) else f"No posted problem {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

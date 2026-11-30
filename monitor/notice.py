#!/usr/bin/env python3
"""Problems and notices from the health check, stored in the hub database (queue/db.py).

    taskq problems [--all] [--json]                    what needs you (the same list as taskq status) and due notices;
                                                       --all: also info problems, those not reported yet and notices still waiting for --at
    taskq notice set <name> [--push] [--at T] [text...]  add a notice (reads stdin when no text); --at: start reporting then;
                                                       --push: push it to the phone like other problems (notices are only listed otherwise)
    taskq notice clear <name>...                       remove notices (a missing one is not an error)

The health check reports each due notice as problem notice:<name> until it is cleared. Problems disappear once solved.
Names use only letters, digits, _ and -.
"""
import argparse
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import proto  # noqa: E402
import cfg  # noqa: E402
import db as D  # noqa: E402

TF = "%Y-%m-%d %H:%M:%S"


def open_db(write=True):
    """Hub database -> connection, or None. write=True creates it when missing."""
    return D.connect(create=write, ro=not write)


# ---------------- problems ----------------
def problems(db):
    """-> ({id: problem dict}, time of the last check or None)."""
    if not D.has(db, "problem"):
        return {}, None
    return {pid: json.loads(b) for pid, b in db.execute("SELECT id, body FROM problem")}, D.get_meta(db, "checked")


def save_problems(db, cur, checked):
    """Replace the problem list."""
    with D.tx(db):
        db.execute("DELETE FROM problem")
        db.executemany("INSERT INTO problem(id, body) VALUES(?, ?)", [(k, json.dumps(v, ensure_ascii=False)) for k, v in cur.items()])
        D.set_meta(db, "checked", checked)


# ---------------- notices ----------------
def valid(name):
    return bool(re.fullmatch(proto.NOTICE_NAME, name or ""))


def notices(db, due_only=True, now=None):
    """-> {name: dict(text, since, at, push)} sorted by name; due_only drops those whose --at is not here yet."""
    if not D.has(db, "notice"):
        return {}
    now = now or time.strftime(TF)
    return {name: dict(text=text, since=since, at=at, push=bool(push))
            for name, text, since, at, push in db.execute("SELECT name, text, since, at, push FROM notice ORDER BY name")
            if not (due_only and at and at > now)}


def put(db, name, text, at=None, push=False):
    with D.tx(db):
        db.execute("INSERT INTO notice(name, text, since, at, push) VALUES(?, ?, ?, ?, ?) ON CONFLICT(name) DO UPDATE "
                   "SET text=excluded.text, since=excluded.since, at=excluded.at, push=excluded.push",
                   (name, text.strip(), time.strftime(TF), at, int(push)))


def drop(db, name):
    with D.tx(db):
        return db.execute("DELETE FROM notice WHERE name=?", (name,)).rowcount > 0


# ---------------- command line ----------------
def problem_rows(probs, everything=False):
    """-> [proto.OVERVIEW_PROBLEM dict] with plain wording; by default only active ones."""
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
        if r.get("cause") is None:  # saved by a health check before causes
            r.update(cause=proto.alert_cause(pid, p.get("data")), push=proto.alert_push(pid, p.get("data")) and p.get("level") != "info",
                     members=1)
        rows.append({k: r.get(k) for k in proto.OVERVIEW_PROBLEM})
    return rows


def cmd_problems(argv):
    ap = argparse.ArgumentParser(prog="taskq problems", description="Problems found by the last health check, and notices")
    ap.add_argument("--all", action="store_true", help="also list info problems, those not reported yet (waiting for after) and notices "
                    "still waiting for their --at")
    ap.add_argument("--json", action="store_true", help="one line of JSON (proto.PROBLEMS_TOP; each problem proto.OVERVIEW_PROBLEM, "
                    "each notice proto.NOTICE_FIELDS)")
    a = ap.parse_args(argv)
    db = open_db(write=False)
    probs, checked = problems(db) if db else ({}, None)
    rows = problem_rows(probs, a.all)
    every = notices(db, due_only=not a.all) if db else {}
    if a.json:
        print(json.dumps(dict(version=proto.VERSION, checked=checked, problems=rows,
                              notices=[{k: dict(v, name=n)[k] for k in proto.NOTICE_FIELDS} for n, v in every.items()]), ensure_ascii=False))
        return 0
    sys.path.insert(0, HERE)
    import hubapi  # the same "Needs you" list as taskq status (problems, overdue tasks, executors with no news)
    import views
    from datetime import datetime
    doc = hubapi.summary(datetime.now())
    out = views.problems(doc)
    if a.all:
        seen = {i for x in doc["attention"] for i in [x["id"], *x["more"]]} | {proto.alert_id("notice", n["name"]) for n in doc["notices"]}
        rest = [r for r in rows if r["id"] not in seen]
        out += ["", f"Info and not reported yet ({len(rest)})"] + [f"  [{r['level']}] {r['plain'] or r['msg']}\n      {r['id']} (since {r['first']})"
                                                                for r in rest] if rest else []
        out += ["", f"All notices ({len(every)})"] + [f"  {n} (set {v['since']}{', reported from ' + v['at'] if v['at'] else ''}"
                                                     f"{', pushed' if v['push'] else ''}): {v['text']}" for n, v in every.items()] if every else []
    print("\n".join(out))
    return 0


def main(argv):
    if argv[:1] == ["problems"]:
        return cmd_problems(argv[1:])
    ap = argparse.ArgumentParser(prog="taskq notice", description="Notices reported by the health check (taskq problems --all lists them)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("set", help="add a notice or change it")
    p.add_argument("name")
    p.add_argument("text", nargs="*", help="text (reads stdin when omitted)")
    p.add_argument("--at", help="start reporting then (YYYY-MM-DD[ HH:MM], or in 2h / 3d)")
    p.add_argument("--push", action="store_true", help="push it to the phone like other problems (otherwise only listed)")
    p = sub.add_parser("clear", help="remove notices")
    p.add_argument("names", nargs="+")
    a, rest = ap.parse_known_args(argv)
    if rest and (a.cmd != "set" or any(x.startswith("-") for x in rest)):
        ap.error(f"unrecognized arguments: {' '.join(rest)}")
    if rest:  # set's text after --at (before Python 3.13 argparse stops filling text at the first option)
        a.text += rest
    bad = [n for n in ([a.name] if a.cmd == "set" else a.names) if not valid(n)]
    if bad:
        print(f"Names may use only letters, digits, _ and -: {', '.join(bad)}", file=sys.stderr)
        return 2
    if a.cmd == "set":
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
                at = time.strftime(TF, time.localtime(events.ahead(a.at)))
            except ValueError as e:
                print(e, file=sys.stderr)
                return 2
    if cfg.refuse_in_task(f"notice {a.cmd}", D.path()):
        return 2
    db = open_db()
    if db is None or not D.writable(db):
        print(f"taskq: cannot write the database at {D.path()} (on a network file system, or created by a newer taskq)", file=sys.stderr)
        return 1
    if a.cmd == "set":
        put(db, a.name, text, at, a.push)
        print(f"Set {a.name}{', from ' + at if at else ''}{', pushed' if a.push else ''}: {text}")
        return 0
    for n in a.names:
        print(f"Cleared {n}" if drop(db, n) else f"No such notice: {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

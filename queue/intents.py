"""Operations that take more than one pass, kept in the hub database's intent table and advanced by every pass
(health.py calls run before sending, and again after it for rm): taskq rm of a task in use, move, and the scheduler's own
directed moves (relay.assign: a ready copy withdrawn from one executor and sent only to another that can start it sooner). Each
change of state writes an event (source intent, kind proto.EV_INTENT).

    taskq rm <key>... [-n]                  unclaimed: removed now; in use: stopped now, removed once released
    taskq move <key> --to <executor> [--restart]
    taskq intents [--all] [--json] [--drop ID]
"""
import argparse
from contextlib import nullcontext
import json
import sys
import time

import cfg
import db as D
import events
import proto
import taskq

ACTIVE = "active"


def rows(db=None, everything=False, key=None, kind=None, state=None, keys=None, bad=None):
    """Intent rows in id order; a row whose args cannot be read is skipped and appended to bad."""
    w, a = [], []
    for col, v in (("state", state or (None if everything else ACTIVE)), ("key", key), ("kind", kind)):
        if v is not None:
            w.append(f"{col} = ?")
            a.append(v)
    if keys is not None:
        if not keys:
            return []
        w.append(f"key IN ({', '.join('?' * len(keys))})")
        a.extend(keys)
    out = []
    sql = f"SELECT {', '.join(proto.INTENT_FIELDS)} FROM intent{' WHERE ' + ' AND '.join(w) if w else ''} ORDER BY id"
    with D.reader(db) as conn:
        if conn is None:
            return []
        for r in conn.execute(sql, a):
            d = dict(zip(proto.INTENT_FIELDS, r))
            try:
                d["args"] = json.loads(d["args"] or "{}")
                if not isinstance(d["args"], dict):
                    raise ValueError("args is not an object")
            except ValueError as e:
                if bad is not None:
                    bad.append(dict(id=d["id"], kind=d["kind"], key=d["key"], error=str(e)))
                continue
            out.append(d)
    return out


def malformed(bad):
    """{problem id: text} for intent rows whose args cannot be read."""
    return {proto.alert_id("intent", b["id"]): f"taskq {b['kind']} {b['key']}: intent {b['id']} unreadable ({b['error']}); skipped"
            " (taskq intents --drop)"[:400] for b in bad}


def current(it, hub, *, resuming=False):
    """One active operation still applies to this submission and owns any stop it made."""
    if not proto.same_submission(hub.get(it["key"]), it["args"].get("added")):
        return False
    if resuming or it["kind"] == "rm" or it["args"].get("stop"):
        return _owns_stop(it)
    return True


def _active(db, selected):
    """Retire overtaken intents before accepting another command in the same transaction."""
    active = {}
    for it in rows(db, key=next(iter(selected)) if len(selected) == 1 else None):
        if it["key"] not in selected:
            continue
        if it["kind"] == "direct":
            save(db, it, "dropped", "replaced by a command for this task")
        elif current(it, selected):
            active[it["key"]] = it
        else:
            save(db, it, "dropped", "task or stop changed meanwhile")
    return active


def only(db=None, *, resuming=False, hub=None, bad=None):
    """Active move and directed move intents -> {key: dict(to=executor, restart=bool, direct=bool)} (refill.choose sends those keys
    only there; restart: ignore progress elsewhere; direct: the scheduler's own move)."""
    if not taskq.ST().db:
        return {}
    key = next(iter(hub)) if hub and len(hub) == 1 else None
    moves = [it for it in rows(db, key=key, bad=bad) if it["kind"] in ("move", "direct")]
    if hub is None:
        hub = _hub({it["key"] for it in moves}) if moves else {}
    return {it["key"]: dict(to=it["args"]["to"], restart=bool(it["args"].get("restart")), direct=it["kind"] == "direct")
            for it in moves if current(it, hub, resuming=resuming)}


def direct(task, frm, to, note):
    """Record a directed move after its copy on frm was withdrawn or held: sent only to to from now on. No stop is written; its
    deadline starts once the task is back at the Hub (_step)."""
    db = taskq.ST().conn()
    with D.tx(db):
        if _active(db, {task["key"]: task}):
            return False
        now = time.time()
        args = dict(added=task["added"], site=frm, frm=frm, to=to, left=task.get("claim_token"))
        cur = db.execute("INSERT INTO intent(kind, key, args, state, t, deadline, note, by) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                         ("direct", task["key"], json.dumps(args), ACTIVE, now, None, note, taskq.here()))
        _log(db, dict(id=cur.lastrowid, kind="direct", key=task["key"], args=args, state=ACTIVE, note=note))
    return True


def revoke(key, note):
    """Drop key's active directed move (the scheduler's own; a user's move is never dropped here)."""
    db = taskq.ST().conn()
    with D.tx(db):
        for it in rows(db, key=key, kind="direct"):
            save(db, it, "dropped", note)


def arrivals(hub, db=None, bad=None):
    """Keys whose current assignment came from a directed move (its done intent names that claim); reads only claimed keys."""
    if not taskq.ST().db:
        return set()
    claims = {k: t["claim_token"] for k, t in hub.items() if t.get("claim_token")}
    return {it["key"] for it in rows(db, kind="direct", state="done", keys=sorted(claims), bad=bad)
            if proto.same_submission(hub[it["key"]], it["args"].get("added")) and it["args"].get("claim") == claims[it["key"]]}


def prune(db, now=None):
    """Upkeep pass: delete finished intents older than INTENT_KEEP, except a directed move that still names the current claim
    (arrivals; the newest one per task). Their events stay. -> rows deleted."""
    now = time.time() if now is None else now
    old = [r for r in db.execute("SELECT id, kind, key, state FROM intent WHERE state != ? AND t < ?", (ACTIVE, now - proto.INTENT_KEEP))]
    moved = _hub(sorted({k for _, kind, k, st in old if kind == "direct" and st == "done"}))
    keep = arrivals({k: dict(t, claim_token=_claim(k).get("token")) for k, t in moved.items()}, db)
    newest = dict(db.execute("SELECT key, MAX(id) FROM intent WHERE kind = 'direct' AND state = 'done' GROUP BY key"))
    gone = [i for i, kind, k, st in old if not (kind == "direct" and st == "done" and k in keep and newest.get(k) == i)]
    with D.tx(db):
        db.executemany("DELETE FROM intent WHERE id = ? AND state != ?", [(i, ACTIVE) for i in gone])
    return len(gone)


def _log(db, it, level=None):
    """Record the change in the same transaction as the intent and queue."""
    info = dict(id=it["id"], kind=it["kind"], state=it["state"])
    text = f"{it['kind']} {it['key']}: {it['note']}" + ("" if it["state"] == ACTIVE else f" ({it['state']})")
    events.record(db, [events._row("intent", text, kind=proto.EV_INTENT, key=it["key"], level=level,
                                   site=it["args"].get("to") or it["args"].get("site"), data=info)])


def new(db, kind, task, claim, note, **args):
    """Under the queue transaction. Never take ownership of another user's stop for a move."""
    now, key = time.time(), task["key"]
    args.update(added=task["added"], site=claim.get("assigned"))
    cur = db.execute("INSERT INTO intent(kind, key, args, state, t, deadline, note, by) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                     (kind, key, json.dumps(args), ACTIVE, now, now + proto.INTENT_KEEP, note, taskq.here()))
    it = dict(id=cur.lastrowid, kind=kind, key=key, args=args, state=ACTIVE, note=note)
    previous = taskq.ST().get("stopped", key, strict=True)
    if claim and (kind == "rm" or previous is None):
        if previous is not None:
            args["previous"] = previous
        _stop(it)
        db.execute("UPDATE intent SET args=? WHERE id=?", (json.dumps(args), it["id"]))
    _log(db, it)


def save(db, it, state, note, level=None):
    """Update an active intent under the queue transaction."""
    changed = (state, note) != (it["state"], it["note"])
    it.update(state=state, note=note)
    if db.execute("UPDATE intent SET state=?, note=?, args=? WHERE id=? AND state=?",
                  (state, note, json.dumps(it["args"]), it["id"], ACTIVE)).rowcount and changed:
        _log(db, it, level)


def _hub(keys):
    return {t["key"]: t for t in taskq.read_tasks(keys=keys)}


def _claim(key):
    return taskq.claim_info(key) or {}


def _where(ci):
    return ci.get("assigned") or f"{ci.get('host') or taskq.here()} worker {ci.get('worker')}"


def _stopping(ci):
    s = ci.get("assigned")
    return f"stopped; the hub stops it on {s} at its next pass" if s else f"stopped on {_where(ci)}"


def _stop(it):
    reason = "taskq rm" if it["kind"] == "rm" else f"taskq move to {it['args']['to']}"
    it["args"]["stop"] = taskq.write_stop(it["key"], reason, owner=it["id"])


def _owns_stop(it):
    stamp = it["args"].get("stop")
    return bool(stamp) and taskq.ST().get("stopped", it["key"], strict=True) == stamp


def undo(it):
    """Restore only the exact stop this operation displaced on this task instance."""
    k = it["key"]
    if current(it, _hub([k]), resuming=True):
        if (previous := it["args"].get("previous")) is not None:
            taskq.ST().put("stopped", k, previous)
        else:
            taskq.clear_mark("stopped", k)
        it["args"].pop("stop")
        return True
    return False


def _target(t, to, restart):
    """Can t be sent to executor to? -> None, or why not (printed, exit REFUSED)."""
    import hubstate as HS
    import refill
    M = cfg.mtab()
    if not M.is_exec(to):
        return f"{to} is not an executor (taskq machines names)"
    sp = taskq.spec_of(t)
    if sp is None:
        return f"{t['key']}: its spec cannot be read ({t.get('bad')})"
    try:
        workers, rejected = refill.static_options(sp, capacity={to: refill.capacity(to, HS.site(to))})
        held = () if restart else refill.holders({}, HS.site_records()).get(t["key"], ())
        allowed, _ = refill.targets(dict(t, spec=sp, skipped_by=sorted(taskq.skipped(t["key"]))), workers, rejected,
                                    move=dict(to=to), held=held)
    except Exception as e:  # noqa: BLE001
        return f"{t['key']}: {e}"
    if allowed:
        return None
    if to not in workers:
        return f"{t['key']} cannot go to {to}: {rejected.get(to) or 'not an executor it can run on'}"
    if held and to not in held:
        return f"{t['key']} is half-done on {', '.join(held)}; move would start it over on {to} (add --restart to do that)"
    return f"{t['key']}: {to} released it as unable to run it; taskq retry {t['key']} clears that"


def cmd_rm(a):
    if not a.keys:
        return taskq._err("taskq rm: give task keys", 2)
    hub, me = None, None
    if taskq.ST().db:
        try:
            hub, me = taskq.configured_hub()
        except LookupError as e:
            return taskq._err(f"taskq rm: {e}", taskq.REFUSED)
    if not hub or me != hub:
        if a.dry_run:
            for k in a.keys:
                print(f"would remove {k} from this machine's queue (unless claimed)")
            return 0
        return taskq.main(["rm", *a.keys])
    selected = _hub(a.keys)
    for k in dict.fromkeys(a.keys):
        if k not in selected:
            print(f"not in queue: {k}", file=sys.stderr)
    if not selected:
        return taskq.GONE
    if a.dry_run:
        for k in selected:
            ci = _claim(k)
            print(f"would stop {k} on {_where(ci)}, remove it once released" if ci else f"would remove {k}")
        return 0

    # Select once. Hold the writer only while creating stops, never while checking Store files.
    db, free = taskq.ST().conn(), []
    with D.tx(db):
        current = _hub(selected)
        if any(not proto.same_submission(current.get(k), t.get("added")) for k, t in selected.items()):
            return taskq._err("not removed: task changed during selection", taskq.REFUSED)
        active = _active(db, selected)
        for k, it in active.items():
            if it["kind"] == "move":
                return taskq._err(f"not removed: {k} has a move under way (taskq intents --drop {it['id']} first)", taskq.REFUSED)
        for k, t in selected.items():
            ci = _claim(k)
            if k in active:
                print(f"{k}: already being removed (taskq intents)")
            elif ci:
                new(db, "rm", t, ci, f"stopped on {_where(ci)}; removed once it is released")
                print(f"{k}: {_stopping(ci)}; removed once it is released (taskq intents)")
            else:
                free.append(k)
    return taskq.remove_keys(free, selected=selected, cancel=True) if free else 0


def cmd_move(a):
    t = taskq.find_task(a.key)
    if t is None:
        return taskq._err(f"not in queue: {a.key}", taskq.GONE)
    ci = _claim(a.key)
    if ci.get("assigned") == a.to:
        print(f"{a.key}: already on {a.to}")
        return 0
    bad = _target(t, a.to, a.restart)
    if bad:
        return taskq._err(f"not moved: {bad}", taskq.REFUSED)
    db = taskq.ST().conn()
    with D.tx(db):
        if taskq.find_task(a.key) != t or t.get("added") is None or _claim(a.key) != ci:
            return taskq._err(f"not moved: {a.key} changed during validation", taskq.REFUSED)
        if it := _active(db, {a.key: t}).get(a.key):
            return taskq._err(f"not moved: {a.key} already has a {it['kind']} under way (taskq intents --drop {it['id']} first)", taskq.REFUSED)
        taskq.ST().keep_lines("skips", a.key, lambda ln: taskq.skip_record(ln)[1] != a.to)
        note = f"sent only to {a.to}"
        if ci:
            note = f"{_stopping(ci)}; {note} once released"
        new(db, "move", t, ci, note, to=a.to, restart=a.restart)
    print(f"{a.key}: {note}" + (" (starting over)" if a.restart else ""))
    if not ci and taskq.stopped_info(a.key):
        print(f"  {a.key} is stopped: taskq resume {a.key} to send it")
    return 0


def cmd_list(a):
    if a.drop is not None:
        db = taskq.ST().conn()
        with D.tx(db):
            it = next((r for r in rows(db) if r["id"] == a.drop), None)
            if it is None:
                return taskq._err(f"no active intent {a.drop}", taskq.GONE)
            undo(it)
            save(db, it, "dropped", "dropped (taskq intents --drop)")
        print(f"dropped {it['id']}: {it['kind']} {it['key']}")
        return 0
    rs = rows(everything=a.all)
    if a.json:
        print(json.dumps(dict(version=proto.VERSION, intents=rs), ensure_ascii=False))
        return 0
    if not rs:
        print("no intents under way" if not a.all else "no intents")
        return 0
    for r in rs:
        end = f", until {time.strftime('%m-%d %H:%M', time.localtime(r['deadline']))}" if r["state"] == ACTIVE and r["deadline"] else ""
        print(f"{r['id']:>4} {r['kind']:<5} {r['state']:<7} {time.strftime('%m-%d %H:%M', time.localtime(r['t']))}{end}  {r['key']}\n"
              f"      {r['note']}")
    return 0


# ---------------- each pass ----------------
def _finish_rm(db, it):
    """Read the Store without a writer, then recheck the intent inside the deletion transaction."""
    k = it["key"]

    def ready(hub):
        return (current(it, hub) and taskq.ST().no_claim(k)
                and db.execute("SELECT 1 FROM intent WHERE id=? AND state=?", (it["id"], ACTIVE)).fetchone())

    rc = taskq.remove_keys([k], guard=ready, on_removed=lambda: save(db, it, "done", "released, removed"), cancel=True)
    return rc == 0


def _step(db, it, now, dry):
    """Return a preview, whether the queue changed, and an optional alert."""
    k, a = it["key"], it["args"]

    def finish(state, note, *, edit="", alert=False):
        if dry:
            return (f"would {edit}" if edit else f"{state}: {note}"), False, None
        save(db, it, state, note, level="warn" if alert else None)
        return None, bool(edit), note if alert else None

    with nullcontext() if dry else D.tx(db):
        if not dry:
            fresh = db.execute("SELECT args FROM intent WHERE id=? AND state=?", (it["id"], ACTIVE)).fetchone()
            if not fresh or json.loads(fresh[0]) != a:
                return None, False, None
        if it["kind"] not in ("rm", "move", "direct"):
            raise ValueError(f"unknown intent {it['kind']}")
        if not current(it, _hub([k])):
            return finish("dropped", "task or stop changed meanwhile")
        removing = it["kind"] == "rm"
        ci = _claim(k)
        if it["kind"] == "direct":
            if ci.get("assigned") == a["to"]:
                a["claim"] = ci.get("token")
                return finish("done", f"sent to {a['to']}")
            if ci and ci.get("assigned") != a["frm"] or ci.get("token") not in (None, a.get("left")):
                return finish("dropped", f"taken by {_where(ci)} instead")
            if not ci and it["deadline"] is None:
                if not dry:
                    db.execute("UPDATE intent SET deadline=? WHERE id=? AND state=?", (now + proto.INTENT_KEEP, it["id"], ACTIVE))
                return None, False, None
            if not ci and now > it["deadline"]:
                return finish("expired", f"not taken by {a['to']} within {proto.hours(proto.INTENT_KEEP)} of reaching the Hub;"
                                         " competes for every executor again")
            return None, False, None
        if it["deadline"] and now > it["deadline"]:
            h = f"{(now - it['t']) / 3600:.0f} h"
            if not removing and not ci and taskq.ST().no_claim(k) and taskq.stopped_info(k) is None:
                return finish("expired", f"no room on {a['to']} within {h}; no longer sent only there")
            changed = _owns_stop(it) if dry else undo(it)
            return finish("expired", f"gave up after {h}: {it['note']}", edit=f"resume {k}" if changed else "", alert=True)

        if not removing:
            to = a["to"]
            if ci.get("assigned") == to:
                return finish("done", f"sent to {to}")
            if ci and taskq.stopped_info(k, strict=True) is None:
                if not dry:
                    _stop(it)
                return finish(ACTIVE, f"stopping it on {_where(ci)}; sent only to {to} once released", edit=f"stop {k}")
            if a.get("stop") and taskq.ST().no_claim(k):
                if not dry:
                    undo(it)
                return finish(ACTIVE, f"released; sent only to {to}", edit=f"resume {k}")
            return None, False, None
        if not taskq.ST().no_claim(k):
            return None, False, None
    if dry:
        return f"would remove {k} (released)", False, None
    return None, _finish_rm(db, it), None


def run(dry=False, kinds=None):
    """Advance active operations, then recheck removals after relay releases assignments."""
    if not taskq.ST().db:
        return [], False, {}
    db = None if dry else taskq.ST().conn()
    lines, edited, bad = [], False, []
    now = time.time()
    found = rows(db, bad=bad)
    stuck = malformed(bad)
    for it in found:
        if kinds and it["kind"] not in kinds:
            continue
        try:
            preview, changed, alert = _step(db, it, now, dry)
            edited |= changed
            if preview:
                lines.append(f"{it['kind']} {it['key']}: {preview}")
        except Exception as e:  # noqa: BLE001  one intent's error stays with it
            alert = f"step failed this pass ({type(e).__name__}: {e})"
        if alert:
            stuck[proto.alert_id("intent", it["id"])] = f"taskq {it['kind']} {it['key']}: {alert} (taskq intents --all)"[:400]
    return lines, edited, stuck


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("rm", allow_abbrev=False, help="remove tasks by key; one in use is stopped now and removed once released")
    p.add_argument("keys", nargs="*")
    p.add_argument("-n", "--dry-run", action="store_true", help="only show what would be done")
    p = sub.add_parser("move", allow_abbrev=False, help="send a task to one executor (stops it where it is first)")
    p.add_argument("key")
    p.add_argument("--to", required=True, metavar="EXECUTOR")
    p.add_argument("--restart", action="store_true", help="start over there even though it is half-done elsewhere")
    p = sub.add_parser("intents", help="operations under way", allow_abbrev=False)
    p.add_argument("--all", action="store_true", help="also finished ones")
    p.add_argument("--json", action="store_true")
    p.add_argument("--drop", type=int, metavar="ID", help="give one up (a stop it made is undone)")
    a = ap.parse_args(argv)
    if a.cmd == "move" or (a.cmd == "intents" and a.drop is not None):
        if taskq.off_hub(a.cmd):
            return proto.EXIT["no_queue"]
        if not taskq.ST().db:
            return taskq._err(f"taskq {a.cmd}: requires the Hub database queue", proto.EXIT["no_queue"])
    if a.cmd == "move":
        import machine_name
        try:
            a.to = machine_name.user_key(a.to)
        except ValueError as e:
            ap.error(str(e))
    return dict(rm=cmd_rm, move=cmd_move, intents=cmd_list)[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

"""Operations that take more than one pass, kept in the hub database's intent table and advanced by every pass
(health.py calls run before sending, and again after it for rm): taskq rm of a task in use, and move. Each change of state writes an
event (source intent, kind proto.EV_INTENT).

    taskq rm <key>... [-n]                  unclaimed: removed now; in use: stopped now, removed once released
    taskq rm --exp E [--only PARAM=VALUE...] [-n]
    taskq move <key> --to <executor> [--restart]
    taskq intents [--all] [--json] [--drop ID]
"""
import argparse
import json
import sys
import time

import cfg
import db as D
import events
import proto
import taskq

ACTIVE = "active"


def rows(db=None, everything=False, key=None, kind=None):
    db = db if db is not None else D.connect(ro=True)
    if db is None:
        return []
    w, a = [], []
    for col, v in (("state", None if everything else ACTIVE), ("key", key), ("kind", kind)):
        if v is not None:
            w.append(f"{col} = ?")
            a.append(v)
    out = []
    for r in db.execute(f"SELECT {', '.join(proto.INTENT_FIELDS)} FROM intent{' WHERE ' + ' AND '.join(w) if w else ''} ORDER BY id", a):
        d = dict(zip(proto.INTENT_FIELDS, r))
        d["args"] = json.loads(d["args"] or "{}")
        out.append(d)
    return out


def only(db=None, *, resuming=False):
    """Active move intents -> {key: dict(to=executor, restart=bool)} (refill.choose sends those keys only there; restart: ignore
    progress elsewhere)."""
    moves = rows(db, kind="move")
    hub = _hub({it["key"] for it in moves}) if moves else {}
    return {it["key"]: dict(to=it["args"]["to"], restart=bool(it["args"].get("restart"))) for it in moves
            if _same_task(it, hub) and (not resuming or _owns_stop(it))}


def _log(it, msg, db=None, level=None):
    events.add("intent", f"{it['kind']} {it['key']}: {msg}", db=db, kind=proto.EV_INTENT, key=it["key"], level=level,
               site=it["args"].get("to") or it["args"].get("on") or it["args"].get("site"),
               data=dict(id=it["id"], kind=it["kind"], state=it["state"]))


def _edit_db():
    """Use the queue's transaction for changes involving both an intent and its stop."""
    store = taskq.ST()
    return store.conn() if store.db else D.connect(create=True)


def new(kind, key, args, note, deadline=None, by=None, db=None):
    db = db or _edit_db()
    now = time.time()
    with D.tx(db):
        cur = db.execute("INSERT INTO intent(kind, key, args, state, t, deadline, note, by) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                         (kind, key, json.dumps(args), ACTIVE, now, deadline or now + proto.INTENT_KEEP, note, by or taskq.here()))
    it = dict(id=cur.lastrowid, kind=kind, key=key, args=args, state=ACTIVE, t=now, note=note)
    _log(it, note, db)
    return it


def save(db, it, state=None, note=None, level=None):
    """Write it back (args, and state / note when given); an event when the state or the note changed."""
    changed = (state and state != it["state"]) or (note and note != it.get("note"))
    it.update(state=state or it["state"], note=note or it.get("note"))
    with D.tx(db):
        if not db.execute("UPDATE intent SET state = ?, note = ?, args = ? WHERE id = ? AND state = ?",
                          (it["state"], it["note"], json.dumps(it["args"]), it["id"], ACTIVE)).rowcount:
            return
    if changed:
        _log(it, f"{it['note']}" + ("" if it["state"] == ACTIVE else f" ({it['state']})"), db, level)


# ---------------- hub queue ----------------
def _hub(keys=None):
    return {t["key"]: t for t in taskq.read_tasks(keys=keys)}


def _claim(key):
    return taskq.claim_info(key) or {}


def _where(ci):
    return ci.get("assigned") or (f"{ci.get('host') or taskq.here()} worker {ci.get('worker')}" if ci.get("worker") else "")


def _stopping(ci):
    s = ci.get("assigned")
    return f"stopped; the hub stops it on {s} at its next pass" if s else f"stopped on {_where(ci)}"


def _stop(keys, why):
    """Stop keys in the hub queue (the next pass stops them in the queue of the executor each is assigned to) -> lines."""
    rc, out, err = taskq.run(["stop", "--why", why, "--", *keys])
    return [ln for ln in (out + err).splitlines() if ln.strip()]


def _same_task(it, hub):
    """A recycled key or an older, unbound intent cannot affect a new task."""
    added = it["args"].get("added")
    return added is not None and hub.get(it["key"], {}).get("added") == added


def _owns_stop(it):
    stop = it["args"].get("stop")
    return stop is not None and taskq.ST().get("stopped", it["key"]) == stop


def _target(t, to, restart):
    """Can t be sent to executor to? -> None, or why not (printed, exit REFUSED)."""
    import refill
    M = cfg.mtab()
    if to not in M.MACHINES or not M.is_exec(to):
        return f"{to} is not an executor (taskq machines names)"
    sp = taskq.spec_of(t)
    if sp is None:
        return f"{t['key']}: its spec cannot be read ({t.get('bad')})"
    try:
        opts, limits = refill.destinations(sp)
    except Exception as e:  # noqa: BLE001
        return f"{t['key']}: {e}"
    if to in limits:
        return f"{t['key']} cannot go to {to}: it {refill.long_why(sp, {to: limits[to]})}"
    if to not in opts:
        return f"{t['key']} cannot go to {to} (its place and {refill.kind_of(sp)} workers allow: {', '.join(opts) or 'none'})"
    _, why = refill.eligible(to, sp)
    if why:
        return f"{t['key']} cannot go to {to}: {why}"
    held = [n for n in refill.holders().get(t["key"], ()) if n != to]
    if held and not restart:
        return f"{t['key']} is half-done on {', '.join(held)}; move would start it over on {to} (add --restart to do that)"
    return None


def _clear_skips(key, site):
    with taskq.Lock():
        taskq.ST().keep_lines("skips", key, lambda ln: taskq.skip_record(ln)[1] != site)


# ---------------- commands ----------------
def cmd_rm(a):
    if a.exp:
        if a.keys:
            return taskq._err("taskq rm: give keys or --exp, not both", 2)
        return rm_exp(a)
    if a.only:
        return taskq._err("taskq rm: --only goes with --exp", 2)
    if not a.keys:
        return taskq._err("taskq rm: give keys or --exp", 2)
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
    hub = _hub(a.keys)
    missing = [k for k in a.keys if k not in hub]
    for k in missing:
        print(f"not in queue: {k}", file=sys.stderr)
    found = [k for k in a.keys if k in hub]
    return remove(found, a.dry_run) if found else taskq.GONE


def remove(keys, dry):
    """Remove keys from the hub queue: unclaimed now, those in use stopped now and removed once released (an rm intent)."""
    free, used = [], []
    for k in keys:
        (used if _claim(k) else free).append(k)
    if dry:
        for k in free:
            print(f"would remove {k}")
        for k in used:
            print(f"would stop {k} on {_where(_claim(k))}, remove it once released")
        return 0
    rc = 0
    if free:
        r, out, err = taskq.run(["rm", *free])
        if (out + err).strip():
            print((out + err).strip())
        rc = r
    if used:
        db = _edit_db()
        with D.tx(db):
            hub = _hub(used)
            for k in used:
                if k not in hub:
                    continue
                if rows(db, key=k, kind="rm"):
                    print(f"{k}: already being removed (taskq intents)")
                    continue
                ci = _claim(k)
                args = dict(site=ci.get("assigned"), added=hub[k].get("added"), previous=taskq.ST().get("stopped", k))
                it = new("rm", k, args, f"stopped on {_where(ci)}; removed once it is released", db=db)
                _stop([k], f"taskq rm (intent {it['id']})")
                args["stop"] = taskq.ST().get("stopped", k)
                save(db, it)
                print(f"{k}: {_stopping(ci)}; removed once it is released (taskq intents)")
    return rc


def rm_exp(a):
    if taskq.off_hub("rm --exp"):
        return proto.EXIT["no_queue"]
    import experiments as E
    try:
        want = taskq.only_of(a.only) or {}
    except taskq.S.SpecError as err:
        return taskq._err(f"taskq rm: {err}", 2)
    hub = _hub()
    flow = E.registered_flow(list(hub.values()))
    selected = {k for k, i in flow.instances.items() if i.exp == a.exp and not i.step and E.matches(i.spec["params"], want)}
    derived = {i.id: i.rule for i in flow.instances.values() if i.exp == a.exp and i.step and i.id not in flow.blocked
               and (not want or i.task in selected)}

    def mine(t):
        if t.get("exp") == a.exp:
            return E.matches(t.get("params") or {}, want)
        return (not t.get("exp") and t.get("recipe") == "command" and t["key"] in derived
                and (t.get("params") or {}).get("step") == derived[t["key"]])
    keys = [k for k, t in hub.items() if mine(t)]
    pending = derived.keys() - hub.keys() - flow.external
    if not keys and not pending:
        return taskq._err(f"nothing of {a.exp} in the hub queue", taskq.GONE)
    rc = remove(keys, a.dry_run)
    if not rc and pending:
        if not a.dry_run:
            db = _edit_db()
            with D.tx(db):
                E.deactivate(db, pending)
        for k in sorted(pending):
            print(f"{'would deactivate' if a.dry_run else 'deactivated'} pending step {k}")
    return rc


def cmd_move(a):
    if taskq.off_hub("move"):
        return proto.EXIT["no_queue"]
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
    db = _edit_db()
    with D.tx(db):
        if taskq.find_task(a.key) != t or t.get("added") is None or _claim(a.key) != ci:
            return taskq._err(f"not moved: {a.key} changed during validation", taskq.REFUSED)
        for it in rows(db, key=a.key):
            if it["kind"] in ("move", "rm") and _same_task(it, {a.key: t}):
                return taskq._err(f"not moved: {a.key} already has a {it['kind']} under way (taskq intents --drop {it['id']} first)", taskq.REFUSED)
        _clear_skips(a.key, a.to)
        stopped = bool(ci and not taskq.stopped_info(a.key))
        lines = _stop([a.key], f"taskq move to {a.to}") if stopped else []
        note = (f"stopped on {_where(ci)}; sent only to {a.to} once released" if ci else f"sent only to {a.to}")
        args = dict(to=a.to, restart=a.restart, stopped=stopped, site=ci.get("assigned"), added=t["added"],
                    stop=taskq.ST().get("stopped", a.key) if stopped else None)
        new("move", a.key, args, note, db=db)
    print(f"{a.key}: " + (f"{_stopping(ci)}; sent only to {a.to} once released" if ci else note) + (" (starting over)" if a.restart else ""))
    for ln in lines:
        if not ln.startswith("stopped: "):
            print(f"  {ln}")
    if not ci and taskq.stopped_info(a.key):
        print(f"  {a.key} is stopped: taskq resume {a.key} to send it")
    return 0


def cmd_list(a):
    if a.drop is not None:
        db = _edit_db()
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
        print(proto.JSON_MARK + json.dumps(dict(version=proto.VERSION, intents=rs), ensure_ascii=False))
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
class Round:
    def __init__(self, dry, intents):
        self.dry, self.now, self.lines, self.edits = dry, time.time(), [], 0
        self.hub = _hub({it["key"] for it in intents})

    def act(self, what, fn):
        if self.dry:
            self.lines.append(f"would {what}")
            return None
        self.edits += 1
        return fn()


def _owns_removal(it, hub):
    """Both the original task and our exact stop must remain. Older unbound intents cannot delete anything."""
    k, a = it["key"], it["args"]
    return (k in hub and hub[k].get("added") == a.get("added") and a.get("stop") is not None
            and taskq.ST().get("stopped", k) == a["stop"])


def undo(it, rd=None):
    """Undo only a stop made by this intent. A later stop always wins."""
    a = it["args"]
    k = it["key"]
    if it["kind"] == "rm":
        if not _owns_removal(it, _hub([k])):
            return
    elif not _same_task(it, _hub([k])) or not _owns_stop(it):
        return
    if rd is not None and rd.dry:
        rd.lines.append(f"would resume {k}")
        return
    if a.get("previous") is not None:
        taskq.ST().put("stopped", k, a["previous"])
    else:
        taskq.ST().drop("stopped", k)
    if rd is not None:
        rd.edits += 1


def step_rm(it, rd):
    k = it["key"]
    if k not in rd.hub:
        return "done", "no longer in the hub queue"
    if not _owns_removal(it, rd.hub):
        return "dropped", "task or stop changed meanwhile; not removed"
    if _claim(k):
        return None, None

    def still_ours(hub):
        # cmd_remove holds the queue write transaction here, after reading the store.
        db = _edit_db()
        return (db.execute("SELECT 1 FROM intent WHERE id=? AND state=?", (it["id"], ACTIVE)).fetchone()
                and _owns_removal(it, hub) and taskq.ST().no_claim(k))

    rc = rd.act(f"remove {k} (released)", lambda: taskq.cmd_remove(argparse.Namespace(keys=[k]), guard=still_ours))
    if rc is None:
        return None, None
    if rc == taskq.GONE:
        return "dropped", "task or stop changed meanwhile; not removed"
    return ("done", "released, removed") if rc == 0 else (None, "released, not removed yet")


def step_move(it, rd):
    if rd.dry:
        return _move(it, rd, rd.hub)
    db = _edit_db()
    with D.tx(db):
        if not db.execute("SELECT 1 FROM intent WHERE id=? AND state=?", (it["id"], ACTIVE)).fetchone():
            return None, None
        result = _move(it, rd, _hub([it["key"]]))
        # Persist the exact stop in the same transaction as the marker.
        save(db, it)
        return result


def _move(it, rd, hub):
    k, a = it["key"], it["args"]
    to = a["to"]
    if not _same_task(it, hub):
        return "dropped", "task removed or replaced; not moved"
    ci = _claim(k)
    if ci.get("assigned") == to:
        return "done", f"sent to {to}"
    if ci:
        if taskq.stopped_info(k):
            return None, None
        if a.get("stopped"):
            return "dropped", "resumed meanwhile, before it was released"
        rd.act(f"stop {k} on {_where(ci)}", lambda: _stop([k], f"taskq move to {to}"))
        a["stopped"] = True
        a["stop"] = taskq.ST().get("stopped", k)
        return None, f"stopping it on {_where(ci)}; sent only to {to} once released"
    if a.get("stopped") and _owns_stop(it):
        rd.act(f"resume {k}", lambda: taskq.run(["resume", k]))
        a["stopped"] = False
        a["stop"] = None
        return None, f"released; sent only to {to}"
    return None, None


def _waits_for_room(it):
    """A move whose task is free in the hub queue (released, or never claimed) and stopped by no one: all that is left is queueing for
    room on its target, so its deadline only lifts the pin and is no fault."""
    k = it["key"]
    return it["kind"] == "move" and not it["args"].get("stopped") and not _claim(k) and not taskq.stopped_info(k)


STEPS = dict(rm=step_rm, move=step_move)


def run(dry=False, kinds=None):
    """One pass over the active intents (health.py, before sending and, with kinds=("rm",), after it) -> (lines for taskq plan,
    whether the hub queue changed, problems {id: text})."""
    db = D.connect(ro=True) if dry else _edit_db()
    its = [it for it in rows(db) if not kinds or it["kind"] in kinds] if db is not None else []
    if not its:
        return [], False, {}
    rd, stuck = Round(dry, its), {}
    for it in its:
        n0, quiet = len(rd.lines), False
        try:
            if rd.now > (it["deadline"] or rd.now + 1):
                quiet, h = _waits_for_room(it), f"{(rd.now - it['t']) / 3600:.0f} h"
                if dry:
                    undo(it, rd)
                state, note = "expired", (f"no room on {it['args']['to']} within {h}; no longer sent only there" if quiet
                                          else f"gave up after {h}: {it['note']}")
            else:
                state, note = STEPS[it["kind"]](it, rd)
        except Exception as e:  # noqa: BLE001  one intent's error stays with it
            state, note = None, None
            stuck[proto.alert_id("intent", it["id"])] = f"taskq {it['kind']} {it['key']}: its step failed this pass ({type(e).__name__}: {e})"[:300]
        if dry:
            rd.lines[n0:] = [f"{it['kind']} {it['key']}: {x}" for x in rd.lines[n0:]]
            if state or note:
                rd.lines.append(f"{it['kind']} {it['key']}: {state or 'active'}: {note or it['note']}")
            continue
        alert = state == "failed" or (state == "expired" and not quiet)
        if state or note:
            with D.tx(db):
                if state == "expired":
                    undo(it, rd)
                save(db, it, state, note, level="warn" if alert else None)
        if alert:
            stuck[proto.alert_id("intent", it["id"])] = f"taskq {it['kind']} {it['key']} {state}: {it['note']} (taskq intents --all)"[:400]
    return rd.lines, rd.edits > 0, stuck


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("rm", help="remove tasks, or an experiment's tasks (--exp); one in use is stopped now and removed once released")
    p.add_argument("keys", nargs="*")
    p.add_argument("--exp", help="every task of this experiment in the hub queue")
    p.add_argument("--only", action="append", default=[], metavar="PARAM=VALUE[,VALUE...]", help="with --exp: only these tasks")
    p.add_argument("-n", "--dry-run", action="store_true", help="only show what would be done")
    p = sub.add_parser("move", help="send a task to one executor (stops it where it is first)")
    p.add_argument("key")
    p.add_argument("--to", required=True, metavar="EXECUTOR")
    p.add_argument("--restart", action="store_true", help="start over there even though it is half-done elsewhere")
    p = sub.add_parser("intents", help="operations under way", allow_abbrev=False)
    p.add_argument("--all", action="store_true", help="also finished ones")
    p.add_argument("--json", action="store_true")
    p.add_argument("--drop", type=int, metavar="ID", help="give one up (a stop it made is undone)")
    a = ap.parse_args(argv)
    return dict(rm=cmd_rm, move=cmd_move, intents=cmd_list)[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

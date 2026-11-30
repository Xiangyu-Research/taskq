"""Operations that take more than one health check round, kept in the hub database's intent table and advanced by every round
(health.py calls run before sending, and again after it for rm): taskq rm of a task in use, and move. Each change of state writes an
event (source intent, kind proto.EV_INTENT).

    taskq rm <key>... [-n]                  unclaimed: removed now; in use: stopped now, removed once released
    taskq rm --exp E [--only PARAM=VALUE...] [--hold] [-n]
    taskq move <key> --to <executor> [--restart]
    taskq intents [--all] [--json] [--drop ID]
"""
import argparse
import fnmatch
import json
import sys
import time

import cfg
import db as D
import events
import proto
import taskq
import hubstate as HS

ACTIVE = "active"


def rows(db=None, everything=False, key=None, kind=None):
    db = db if db is not None else D.connect(ro=True)
    if db is None or not D.has(db, "intent"):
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


def only(db=None):
    """Active move intents -> {key: dict(to=executor, restart=bool)} (refill.choose sends those keys only there; restart: ignore
    progress elsewhere)."""
    return {it["key"]: dict(to=it["args"]["to"], restart=bool(it["args"].get("restart"))) for it in rows(db, kind="move")}


def _log(it, msg, db=None, level=None):
    events.add("intent", f"{it['kind']} {it['key']}: {msg}", db=db, kind=proto.EV_INTENT, key=it["key"], level=level,
               site=it["args"].get("to") or it["args"].get("on") or it["args"].get("site"),
               data=dict(id=it["id"], kind=it["kind"], state=it["state"]))


def new(kind, key, args, note, deadline=None, by=None):
    db = D.connect(create=True)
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
        db.execute("UPDATE intent SET state = ?, note = ?, args = ? WHERE id = ?", (it["state"], it["note"], json.dumps(it["args"]), it["id"]))
    if changed:
        _log(it, f"{it['note']}" + ("" if it["state"] == ACTIVE else f" ({it['state']})"), db, level)


# ---------------- hub queue ----------------
def _hub():
    return {t["key"]: t for t in taskq.read_tasks()}


def _claim(key):
    return taskq.claim_info(key) or {}


def _where(ci):
    return ci.get("assigned") or (f"{ci.get('host') or taskq.here()} worker {ci.get('worker')}" if ci.get("worker") else "")


def _stop(keys, why, push=True):
    """Stop keys in the hub queue; push: also in the queue of the executor each is assigned to, right away (the health check would
    on its next round) -> lines."""
    rc, out, err = taskq.run(["stop", "--why", why, "--", *keys])
    lines = [ln for ln in (out + err).splitlines() if ln.strip()]
    by = {}
    for k in keys:
        s = _claim(k).get("assigned")
        if push and s and cfg.mtab().is_exec(s):
            by.setdefault(s, []).append(k)
    if by:
        import relay_remote as RM
        for s, ks in sorted(by.items()):
            lines += RM.push_stop(s, ks, why)
    return lines


def _ours(key, why):
    """Whether key's stop record is the one an intent made (why), so undoing it does not undo a stop someone else made."""
    r = taskq.stopped_info(key)
    return bool(r) and r.endswith(why)


def _holders(key):
    import refill
    M = cfg.mtab()
    views = {n: (d or {}).get("tasks") or {} for n, d in HS.sites().items()}
    return refill.holders(views, lambda n: M.is_exec(n) and not M.paused(n)).get(key) or []


def _target(t, to, restart, verb):
    """Can t be sent to executor to? -> None, or why not (printed, exit REFUSED)."""
    import refill
    M = cfg.mtab()
    if to not in M.MACHINES or not M.is_exec(to):
        return f"{to} is not an executor (taskq machines names)"
    sp = taskq.spec_of(t)
    if sp is None:
        return f"{t['key']}: its spec cannot be read ({t.get('bad')})"
    try:
        opts = refill.places(t.get("recipe"), sp)
    except Exception as e:  # noqa: BLE001
        return f"{t['key']}: {e}"
    if to not in opts:
        return f"{t['key']} cannot go to {to} (its place and {refill.kind_of(sp)} workers allow: {', '.join(opts) or 'none'})"
    held = [n for n in _holders(t["key"]) if n != to]
    if held and not restart:
        return (f"{t['key']} is half-done on {', '.join(held)}; {verb} would start it over on {to} "
                + ("(taskq move --restart does that)" if verb != "move" else "(add --restart to do that)"))
    return None


def _clear_skips(key, site):
    with taskq.Lock():
        taskq.ST().keep_lines("skips", key, lambda ln: ln.split("\t")[1:2] != [site])


def _hub_only(cmd):
    return taskq.off_hub(cmd)


# ---------------- commands ----------------
def cmd_rm(a):
    if a.exp:
        if a.keys:
            print("taskq rm: give keys or --exp, not both", file=sys.stderr)
            return 2
        return rm_exp(a)
    if a.only or a.hold:
        print("taskq rm: --only and --hold go with --exp", file=sys.stderr)
        return 2
    if not a.keys:
        print("taskq rm: give keys or --exp", file=sys.stderr)
        return 2
    if taskq.here() != taskq.queue_host():
        return taskq.main(["rm", *a.keys])
    hub = _hub()
    missing = [k for k in a.keys if k not in hub]
    for k in missing:
        print(f"not in queue: {k}", file=sys.stderr)
    found = [k for k in a.keys if k in hub]
    return remove(found, a.dry_run) if found else taskq.GONE


def remove(keys, dry):
    """Remove keys from the hub queue: unclaimed now, those in use stopped now and removed once released (an rm intent)."""
    free = [k for k in keys if not _claim(k)]
    used = [k for k in keys if _claim(k)]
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
    for k in used:
        if rows(key=k, kind="rm"):
            print(f"{k}: already being removed (taskq intents)")
            continue
        ci = _claim(k)
        lines = _stop([k], "taskq rm")
        new("rm", k, dict(site=ci.get("assigned")), f"stopped on {_where(ci)}; removed once it is released")
        print(f"{k}: stopped on {_where(ci)}; removed once it is released (taskq intents)")
        for ln in lines:
            if not ln.startswith("stopped: "):
                print(f"  {ln}")
    return rc


def rm_exp(a):
    if _hub_only("rm --exp"):
        return 2
    import experiments as E
    e = E.experiment(a.exp)
    want = {}
    for kv in a.only:
        k, _, v = kv.partition("=")
        want[k] = [x for x in v.split(",") if x]
    table = [t for t in E.tasks().values() if t["exp"] == a.exp and all(str(t["each"].get(k)) in vs for k, vs in want.items())]
    pats = [f"*/{E.label(e, t)}" for t in table] if e else []
    if e and not want:
        pats.append(f"*/{a.exp}")
    hub = _hub()

    def mine(t):
        if t.get("exp") == a.exp:
            return all(str((t.get("params") or {}).get(k)) in vs for k, vs in want.items())
        return any(fnmatch.fnmatch(t["key"], p) for p in pats)
    keys = [k for k, t in hub.items() if mine(t)]
    if not keys and not (a.hold and pats):
        print(f"nothing of {a.exp} in the hub queue" + ("" if e else " (and no such experiment in the tables)"), file=sys.stderr)
        return taskq.GONE
    rc = remove(keys, a.dry_run) if keys else 0
    if a.hold:
        import switches
        for p in pats:
            print(f"{'would ' if a.dry_run else ''}hold downstream steps {p}")
            if not a.dry_run:
                switches.put("hold", p, "on", why_=f"taskq rm --exp {a.exp}")
    return rc


def cmd_move(a):
    if _hub_only("move"):
        return 2
    t = _hub().get(a.key)
    if t is None:
        print(f"not in queue: {a.key}", file=sys.stderr)
        return taskq.GONE
    ci = _claim(a.key)
    if ci.get("assigned") == a.to:
        print(f"{a.key}: already on {a.to}")
        return 0
    bad = _target(t, a.to, a.restart, "move")
    if bad:
        print(f"not moved: {bad}", file=sys.stderr)
        return taskq.REFUSED
    for it in rows(key=a.key):
        if it["kind"] in ("move", "rm"):
            print(f"not moved: {a.key} already has a {it['kind']} under way (taskq intents --drop {it['id']} first)", file=sys.stderr)
            return taskq.REFUSED
    _clear_skips(a.key, a.to)
    lines = _stop([a.key], f"taskq move to {a.to}") if ci else []
    note = (f"stopped on {_where(ci)}; sent only to {a.to} once released" if ci else f"sent only to {a.to}")
    new("move", a.key, dict(to=a.to, restart=a.restart, stopped=bool(ci), site=ci.get("assigned")), note)
    print(f"{a.key}: {note}" + (" (starting over)" if a.restart else ""))
    for ln in lines:
        if not ln.startswith("stopped: "):
            print(f"  {ln}")
    if not ci and taskq.stopped_info(a.key):
        print(f"  {a.key} is stopped: taskq resume {a.key} to send it")
    return 0


def cmd_list(a):
    if a.drop is not None:
        db = D.connect(create=True)
        it = next((r for r in rows(db, everything=True) if r["id"] == a.drop), None)
        if it is None or it["state"] != ACTIVE:
            print(f"no active intent {a.drop}", file=sys.stderr)
            return taskq.GONE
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


# ---------------- each round ----------------
class Round:
    def __init__(self, dry):
        self.dry, self.now, self.lines, self.edits = dry, time.time(), [], 0
        self.hub = _hub()

    def act(self, what, fn):
        if self.dry:
            self.lines.append(f"would {what}")
            return None
        self.edits += 1
        return fn()


def undo(it, rd=None):
    """Undo what an intent left behind when it ends without finishing: a stop it made (move)."""
    a = it["args"]
    k = it["key"] if it["kind"] == "move" and a.get("stopped") and _ours(it["key"], f"taskq move to {a['to']}") else None
    if k:
        if rd is not None:
            rd.act(f"resume {k}", lambda: taskq.run(["resume", k]))
        else:
            taskq.run(["resume", k])


def step_rm(it, rd):
    k = it["key"]
    if k not in rd.hub:
        return "done", "no longer in the hub queue"
    if _claim(k):
        if not taskq.stopped_info(k):
            return "dropped", "resumed meanwhile; not removed"
        return None, None
    r = rd.act(f"remove {k} (released)", lambda: taskq.run(["rm", k]))
    if r is None:
        return None, None
    rc, out, err = r
    return ("done", "released, removed") if rc == 0 else (None, f"released, not removed yet: {(err or out).strip()[:200]}")


def step_move(it, rd):
    k, a = it["key"], it["args"]
    to = a["to"]
    if k not in rd.hub:
        return "failed", "no longer in the hub queue"
    ci = _claim(k)
    if ci.get("assigned") == to:
        return "done", f"sent to {to}"
    if ci:
        if taskq.stopped_info(k):
            return None, None
        if a.get("stopped"):
            return "dropped", "resumed meanwhile, before it was released"
        rd.act(f"stop {k} on {_where(ci)}", lambda: _stop([k], f"taskq move to {to}", push=False))
        a["stopped"] = True
        return None, f"stopping it on {_where(ci)}; sent only to {to} once released"
    if a.get("stopped") and _ours(k, f"taskq move to {to}"):
        rd.act(f"resume {k}", lambda: taskq.run(["resume", k]))
        a["stopped"] = False
        return None, f"released; sent only to {to}"
    return None, None


STEPS = dict(rm=step_rm, move=step_move)


def run(dry=False, kinds=None):
    """One pass over the active intents (health.py, before sending and, with kinds=("rm",), after it) -> (lines for taskq plan,
    whether the hub queue changed, problems {id: text})."""
    db = D.connect(ro=dry, create=not dry)
    its = [it for it in rows(db) if not kinds or it["kind"] in kinds] if db is not None else []
    if not its:
        return [], False, {}
    rd, stuck = Round(dry), {}
    for it in its:
        n0 = len(rd.lines)
        try:
            state, note = STEPS[it["kind"]](it, rd)
            if state is None and rd.now > (it["deadline"] or rd.now + 1):
                undo(it, rd)
                state, note = "expired", f"gave up after {(rd.now - it['t']) / 3600:.0f} h: {it['note']}"
            elif state is None and it["deadline"]:
                HS.later(it["deadline"] + 1, f"taskq {it['kind']} {it['key']} gives up")
        except Exception as e:  # noqa: BLE001  one intent's error stays with it
            state, note = None, None
            stuck[proto.alert_id("intent", it["id"])] = f"taskq {it['kind']} {it['key']}: its step failed this round ({type(e).__name__}: {e})"[:300]
        if dry:
            rd.lines[n0:] = [f"{it['kind']} {it['key']}: {x}" for x in rd.lines[n0:]]
            if state or note:
                rd.lines.append(f"{it['kind']} {it['key']}: {state or 'active'}: {note or it['note']}")
            continue
        if state or note:
            save(db, it, state, note, level="warn" if state in ("failed", "expired") else None)
        if state in ("failed", "expired"):
            stuck[proto.alert_id("intent", it["id"])] = f"taskq {it['kind']} {it['key']} {state}: {it['note']} (taskq intents --all)"[:400]
    return rd.lines, rd.edits > 0, stuck


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("rm", help="remove tasks, or an experiment's tasks (--exp); one in use is stopped now and removed once released")
    p.add_argument("keys", nargs="*")
    p.add_argument("--exp", help="every task of this experiment in the hub queue")
    p.add_argument("--only", action="append", default=[], metavar="PARAM=VALUE[,VALUE...]", help="with --exp: only these tasks")
    p.add_argument("--hold", action="store_true", help="with --exp: also hold their downstream steps (taskq hold)")
    p.add_argument("-n", "--dry-run", action="store_true", help="only show what would be done")
    p = sub.add_parser("move", help="send a task to one executor (stops it where it is first)")
    p.add_argument("key")
    p.add_argument("--to", required=True, metavar="EXECUTOR")
    p.add_argument("--restart", action="store_true", help="start over there even though it is half-done elsewhere")
    p = sub.add_parser("intents", help="operations under way")
    p.add_argument("--all", action="store_true", help="also finished ones")
    p.add_argument("--json", action="store_true")
    p.add_argument("--drop", type=int, metavar="ID", help="give one up (a stop it made is undone)")
    a = ap.parse_args(argv)
    return dict(rm=cmd_rm, move=cmd_move, intents=cmd_list)[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

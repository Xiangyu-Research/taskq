"""Day-to-day switches in the hub database (table switch): each holds until it is cleared or expires.

    taskq drain <machine>[/<worker>] [--soft] [--for 4h | --until "YYYY-MM-DD HH:MM"] [--why TEXT] | --clear
    taskq pause <machine> [--for | --until] [--why] | --clear
    taskq queue off [--for | --until] [--why] | taskq queue --clear
    taskq switches [--json]

Names, targets and values: proto.SWITCHES. Every change is one transaction with its event (source "switch"); an expired switch
stops counting at once and the next pass removes it with an event. Reading never raises: no hub database (an executor, a
test without TASKQ_DB) means none is set. Executors get their part (drain) from relay.push_switches. A worker outside its window
(WORKER_FIELDS) is drained by each pass until the window starts (window_drains)."""
import argparse
import getpass
import json
import os
import socket
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import db as D  # noqa: E402
import events  # noqa: E402

COLS = proto.SWITCH_FIELDS
VERB = dict(queue="queue off", drain="drain", pause="pause")
PUSHED = "switches_pushed"  # meta key prefix: what relay.push_switches last wrote on each executor
_cache = [0.0, None]
TTL = 2


def _off():
    return bool((os.environ.get("TASKQ_DIR") or os.environ.get("TASKQ_ROOT")) and not os.environ.get("TASKQ_DB"))


def fresh_rows():
    """Return the current controls; a failed read is not an empty table."""
    if _off():
        return []
    conn = D.connect(ro=True)
    if conn is None:
        return []
    try:
        return [dict(zip(COLS, r)) for r in conn.execute(f"SELECT {','.join(COLS)} FROM switch ORDER BY name, target")]
    finally:
        conn.close()


def all_rows():
    """Stored switches for display; do not cache failed reads."""
    if _off():
        return []
    now = time.time()
    if _cache[1] is not None and now - _cache[0] < TTL:
        return _cache[1]
    try:
        rs = fresh_rows()
    except Exception:  # noqa: BLE001
        return _cache[1] or []
    _cache[:] = [now, rs]
    return rs


def live(r, now=None):
    return not r["until"] or r["until"] > (time.time() if now is None else now)


def rows(now=None):
    """Switches in force now."""
    return [r for r in all_rows() if live(r, now)]


def get(name, target="", now=None):
    return next((r for r in rows(now) if r["name"] == name and r["target"] == target), None)


def when(t):
    return time.strftime("%m-%d %H:%M", time.localtime(t))


def why(r):
    """One line for messages: its reason (or the command that set it), and until when."""
    return (r["why"] or f"taskq {VERB.get(r['name'], r['name'])}") + (f", until {when(r['until'])}" if r["until"] else "")


# ---------------- what callers ask ----------------
def paused(machine, now=None):
    r = get("pause", machine, now)
    return why(r) if r else None


def current_pause(machine):
    """Fresh pause for a remote operation rather than the display cache."""
    if _off():
        return None
    conn = D.connect(ro=True)
    if conn is None:
        return None
    try:
        row = conn.execute(f"SELECT {','.join(COLS)} FROM switch WHERE name='pause' AND target=?", (machine,)).fetchone()
    finally:
        conn.close()
    r = dict(zip(COLS, row)) if row else None
    return why(r) if r and live(r) else None


def drained(machine, worker=None, now=None):
    """The drain switch on machine/worker, else on the whole machine; none → None."""
    return (get("drain", f"{machine}/{worker}", now) if worker else None) or get("drain", machine, now)


def drain_rows(machine, workers=(), now=None):
    """The drain switches that leave none of workers (names) on machine usable: the whole machine's, else one per worker when each
    has one; else []."""
    r = get("drain", machine, now)
    if r or not workers:
        return [r] if r else []
    rs = [get("drain", f"{machine}/{w}", now) for w in workers]
    return rs if all(rs) else []


def machine_drained(machine, workers=(), now=None):
    """The whole machine is drained, or each of its workers (names) is → the first of those switches; else None."""
    return next(iter(drain_rows(machine, workers, now)), None)


def queue_off():
    return get("queue", "")


def assignment_block(db, machine, now=None):
    """Current placement controls without the monitor cache; usable in the assigning transaction."""
    t = time.time() if now is None else now
    result = db.execute(f"""SELECT {','.join(COLS)} FROM switch
        WHERE ((name='queue' AND target='' AND value='off') OR (name='pause' AND target=?))
            AND (until IS NULL OR until=0 OR until>?) ORDER BY name DESC LIMIT 1""", (machine, t)).fetchone()
    if result:
        row = dict(zip(COLS, result))
        label = "hub queue is off" if row["name"] == "queue" else f"{machine} is paused"
        return f"{label} ({why(row)})"
    return None


def site_doc(machine, worker_ids, now=None, *, current=False):
    """What machine's workers read in <root>/ROOT["overrides"]: {"drain": {worker id or "*": {value, until, why, by}}}.
    worker_ids: {worker name: worker id} (mtab.workers)."""
    d = {}
    for r in (fresh_rows() if current else all_rows()):
        if not live(r, now):
            continue
        m, sep, w = r["target"].partition("/")
        if sep and not w:  # an old malformed target must never widen to all workers
            continue
        e = dict(value=r["value"], until=r["until"], why=r["why"], by=r.get("by") or "")
        if r["name"] == "drain" and m == machine and (not w or w in worker_ids):
            d.setdefault("drain", {})[worker_ids[w] if w else "*"] = e
    return d


# ---------------- changes ----------------
def check(name, target, value):
    """→ the value as stored; a bad name, target or value raises ValueError."""
    if name not in proto.SWITCHES:
        raise ValueError(f"no switch {name!r} (switches: {', '.join(proto.SWITCHES)})")
    tdesc, values, _ = proto.SWITCHES[name]
    if value not in values:
        raise ValueError(f"{name}: the value is one of {', '.join(values)}, not {value!r}")
    if not tdesc and target:
        raise ValueError(f"{name} has no target")
    if tdesc and not target:
        raise ValueError(f"{name} needs a target ({tdesc})")
    import cfg
    M = cfg.mtab()
    m, sep, w = target.partition("/")
    if sep and not w:
        raise ValueError("a trailing slash needs a worker name")
    if tdesc.startswith("machine"):
        if m not in M.MACHINES:
            raise ValueError(f"no machine {m!r} (machines: {', '.join(M.MACHINES)})")
        if w and "/" not in tdesc:
            raise ValueError(f"{name} takes a whole machine, not {target!r}")
        if w and w not in [x["name"] for x in M.workers(m)]:
            raise ValueError(f"{m} has no worker {w!r} (workers: {', '.join(x['name'] for x in M.workers(m)) or 'none'})")
    return value


def by():
    """Who this command runs for: TASKQ_BY (the caller, when bin/taskq ran it in the hub's container), else <user>@<host>."""
    return os.environ.get("TASKQ_BY") or f"{getpass.getuser()}@{socket.gethostname().split('.')[0]}"


def put(name, target, value, until=None, why_="", who=None, now=None, *, automatic=False):
    """Set and record a switch; automatic drains never replace a currently effective override."""
    value = check(name, target, value)
    now = time.time() if now is None else now
    if until is not None and until <= now:
        raise ValueError(f"the end time {when(until)} has already passed")
    r = dict(name=name, target=target, value=value, t=now, until=until, why=why_ or "", by=who or by())
    c = D.connect(create=True)
    if c is None:
        raise OSError(f"cannot open the hub database {D.path()}")
    try:
        with D.tx(c):
            if automatic:
                rows = c.execute("SELECT until FROM switch WHERE name=? AND target IN (?,?)",
                                 (name, target, target.partition("/")[0])).fetchall()
                if any(not end or end > now for (end,) in rows):
                    return None
            c.execute(f"INSERT INTO switch({','.join(COLS)}) VALUES({','.join('?' * len(COLS))}) ON CONFLICT(name, target) DO UPDATE SET "
                      + ", ".join(f"{k}=excluded.{k}" for k in COLS[2:]), tuple(r[k] for k in COLS))
            events.record(c, [events._row("switch", f"{name} {target} {value}".replace("  ", " ") + f" ({why(r)}; by {r['by']})",
                                         kind="set", site=target.partition("/")[0] or None, data=r, t=now)])
    finally:
        c.close()
        _cache[1] = None
    return r


def drop(name, target="", reason="cleared", who=None, now=None, *, expected=None):
    """Remove a switch and log it → the removed row, or None when there was none."""
    c = D.connect(create=True)
    if c is None:
        raise OSError(f"cannot open the hub database {D.path()}")
    try:
        with D.tx(c):
            got = c.execute(f"SELECT {','.join(COLS)} FROM switch WHERE name=? AND target=?", (name, target)).fetchone()
            if got is None:
                return None
            r = dict(zip(COLS, got))
            # The cached snapshot used by prune may predate a renewal in another process.
            # BEGIN IMMEDIATE protects this comparison and delete as one operation.
            if expected is not None and (r != expected or live(r, now)):
                return None
            if not c.execute("DELETE FROM switch WHERE name=? AND target=?", (name, target)).rowcount:
                return None
            events.record(c, [events._row("switch", f"{name} {target} {reason}".replace("  ", " ") + f" (was {r['value']}; by {who or by()})",
                                         kind=reason, site=target.partition("/")[0] or None, data=r,
                                         t=time.time() if now is None else now)])
    finally:
        c.close()
        _cache[1] = None
    return r


def prune(now=None):
    """Remove switches whose time is up, each with an event (a pass) → messages."""
    now = time.time() if now is None else now
    out = []
    for r in all_rows():
        if not live(r, now) and drop(r["name"], r["target"], reason="expired", who="scheduling pass", now=now, expected=r):
            out.append(f"switch {r['name']} {r['target']} {r['value']} ended (set until {when(r['until'])})".replace("  ", " "))
    return out


# ---------------- worker windows (WORKER_FIELDS window) ----------------
def minute(s):
    """"HH:MM" → minutes after midnight; anything else → None."""
    h, _, m = s.partition(":") if isinstance(s, str) else ("", "", "")
    ok = len(h) == len(m) == 2 and h.isdigit() and m.isdigit() and int(h) < 24 and int(m) < 60
    return int(h) * 60 + int(m) if ok else None


def window_ok(v):
    return v is None or isinstance(v, (tuple, list)) and len(v) == 2 and None not in map(minute, v) and v[0] != v[1]


def in_window(v, now=None):
    """now (hub local time) is inside window v: from its start up to its end, which may cross midnight; None = always."""
    if v is None:
        return True
    lt = time.localtime(time.time() if now is None else now)
    t, s, e = lt.tm_hour * 60 + lt.tm_min, minute(v[0]), minute(v[1])
    return s <= t < e if s < e else t >= s or t < e


def next_at(hm, now=None):
    """Next exact local HH:MM; skip nonexistent clock times, choose the first future repeated one."""
    from datetime import date, timedelta
    mins = minute(hm)
    if mins is None:
        raise ValueError(f"invalid local time {hm!r}; expected HH:MM")
    now = time.time() if now is None else now
    day = date(*time.localtime(now)[:3])
    hour, minute_ = divmod(mins, 60)
    for offset in range(3):
        d = day + timedelta(days=offset)
        wall = (d.year, d.month, d.day, hour, minute_)
        times = {time.mktime((*wall, 0, 0, 0, flag)) for flag in (-1, 0, 1)}
        exact = [t for t in times if t > now and time.localtime(t)[:5] == wall]
        if exact:
            return min(exact)
    raise ValueError(f"no occurrence of {hm} found in the next three local days")


def window_drains(dry=False, now=None, planned=None):
    """Each pass, before sending: drain ("on", by proto.WINDOW_BY) every worker outside its window until the window next starts,
    unless that worker or its machine is drained already → messages. planned receives the same drains even on a dry run."""
    import cfg
    M = cfg.mtab()
    now = time.time() if now is None else now
    out = []
    drains = planned if planned is not None else {}
    drains.update({r["target"]: r for r in rows(now) if r["name"] == "drain"})
    for name in M.executors():
        for w in M.workers(name):
            v, target = w.get("window"), f"{name}/{w['name']}"
            if not window_ok(v):
                raise ValueError(f"{target}: window must be (\"HH:MM\", \"HH:MM\") with different times, got {v!r}")
            if in_window(v, now) or target in drains or name in drains:
                continue
            until, why_ = next_at(v[0], now), f"outside its window {v[0]}-{v[1]}"
            if not dry and not put("drain", target, "on", until, why_, who=proto.WINDOW_BY, now=now, automatic=True):
                if current := get("drain", name, now) or get("drain", target, now):
                    drains[current["target"]] = current
                continue
            drains[target] = dict(why=why_, until=until)
            out.append(f"{'would drain' if dry else 'drained'} {target} ({why_}) until {when(until)}")
    return out


def pushed(machine):
    c = D.connect(ro=True) if not _off() else None
    try:
        return D.get_meta(c, f"{PUSHED}:{machine}") if c is not None else None
    finally:
        if c is not None:
            c.close()


def mark_pushed(machine, doc):
    c = D.connect(create=True)
    try:
        D.set_meta(c, f"{PUSHED}:{machine}", doc)
    finally:
        c.close()


# ---------------- command line ----------------
def end_time(a, now=None):
    """--for 4h / 30m / 2d, or --until "YYYY-MM-DD HH:MM" / "HH:MM" (the next such time) → epoch seconds or None."""
    now = time.time() if now is None else now
    if a.for_:
        t = events.ahead(a.for_, now)
        if t <= now:
            raise ValueError(f"--for {a.for_}: give a length such as 30m, 4h, 2d")
        return t
    if a.until:
        s = a.until.strip()
        if len(s) <= 5 and ":" in s:
            return next_at(s, now)
        return events.ahead(s, now)
    return None


def timing(p):
    g = p.add_mutually_exclusive_group()
    g.add_argument("--for", dest="for_", metavar="LENGTH", help="for this long (30m, 4h, 2d); then it ends by itself")
    g.add_argument("--until", metavar="TIME", help='until this time ("YYYY-MM-DD HH:MM", or "HH:MM": the next one); then it ends by itself')
    p.add_argument("--why", default="", help="reason, shown wherever the switch is reported")


def show(rs, now=None):
    if not rs:
        return ["no switches set"]
    return [f"{r['name']:8} {r['target'] or '-':22} {r['value']:5} {why(r)}; set {when(r['t'])} by {r['by']}"
            + ("; invalid target (ignored, clear using this exact target)" if r["target"].endswith("/") else "") for r in rs]


CMDS = dict(drain="drain", pause="pause", queue="queue")
TARGET = dict(drain="machine[/worker]", pause="machine")


def parser(cmd):
    if cmd == "switches":
        p = argparse.ArgumentParser(prog="taskq switches", description="switches in force (drain, pause, queue off), "
                                    "with reason, end time and who set them")
        p.add_argument("--json", action="store_true")
        return p
    name = CMDS[cmd]
    p = argparse.ArgumentParser(prog=f"taskq {cmd}", description=proto.SWITCHES[name][2])
    if name == "queue":
        p.add_argument("state", nargs="?", choices=("off",))
    else:
        p.add_argument("target", help=TARGET[name])
    if name == "drain":
        p.add_argument("--soft", action="store_true", help="let running tasks finish; claim nothing new")
    timing(p)
    p.add_argument("--clear", action="store_true", help="remove it")
    return p


def main(argv):
    cmd = argv[0] if argv and argv[0] in (*CMDS, "switches") else None
    if cmd is None:
        print(f"usage: switches.py {{{','.join([*CMDS, 'switches'])}}} ...", file=sys.stderr)
        return 2
    p = parser(cmd)
    a = p.parse_args(argv[1:])
    if cmd == "switches":
        rs = rows()
        if a.json:
            print(proto.JSON_MARK + json.dumps(dict(version=proto.VERSION, switches=rs), ensure_ascii=False))
        else:
            print("\n".join(show(rs)))
        return 0
    name = CMDS[cmd]
    target = getattr(a, "target", "")
    if a.clear and (a.for_ or a.until or a.why or getattr(a, "soft", False) or getattr(a, "state", None)):
        p.error("--clear takes nothing but what to clear")
    if not a.clear and name == "queue" and a.state is None:
        p.error("give off, or --clear")
    try:
        if a.clear:
            r = drop(name, target)
            print(f"{VERB[name]} {target} cleared".replace("  ", " ") if r else f"{VERB[name]} {target}: not set".replace("  ", " "))
            if r and name == "drain":
                print(f"the hub pushes this to {target.partition('/')[0]} at its next pass")
            return 0 if r else 1
        value = "soft" if getattr(a, "soft", False) else proto.SWITCHES[name][1][0]
        r = put(name, target, value, end_time(a), a.why)
        print(show([r])[0])
        if name == "drain":
            print(f"the hub pushes this to {target.partition('/')[0]} at its next pass")
        return 0
    except (ValueError, OSError) as e:
        print(f"{p.prog}: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

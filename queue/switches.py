"""Day-to-day switches in the hub database (table switch): each holds until it is cleared or expires.

    taskq drain <machine>[/<worker>] [--soft] [--for 4h | --until "YYYY-MM-DD HH:MM"] [--why TEXT] | --clear
    taskq pause <machine> [--for | --until] [--why] | --clear    (pausing: winds down; paused: complete, no contact)
    taskq queue off [--for | --until] [--why] | taskq queue --clear
    taskq switches [--json]

Names, targets and values: proto.SWITCHES. Every change is one transaction with its event (source "switch"); an expired switch
stops counting at once and the next pass removes it with an event. Unavailable controls block new work.
Executors get their part (drains, and a pause as a whole-machine hard drain) from relay.push_switches. A worker outside its window
(WORKER_FIELDS) is drained by each pass until the window starts (window_drains)."""
import argparse
import getpass
import json
import os
import secrets
import socket
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import proto  # noqa: E402
import db as D  # noqa: E402
import events  # noqa: E402

COLS = proto.SWITCH_FIELDS
READ = f"SELECT {','.join(COLS)}, (SELECT v FROM meta WHERE k='pause:'||target) FROM switch"


def new_pause(db, target):
    """One opaque request per active pause, independent of the display clock and event retention."""
    request = secrets.token_hex(12)
    D.set_meta(db, "pause:" + target, request)
    return request


def _row(values):
    row = dict(zip(COLS, values))
    if row["name"] == "pause":
        request = json.loads(values[-1] or "null")
        if not isinstance(request, str) or not request:
            raise ValueError(f"{row['target']}: missing pause request")
        row["request"] = request
    return row


def fresh_rows(db=None, *, required=False):
    """One snapshot. A new installation has no switches, an unreadable Hub cannot authorize work."""
    sql = READ + " ORDER BY name, target"
    if db is not None:
        result = [_row(r) for r in db.execute(sql)]
        for row in result:
            if row["name"] == "pause":
                try:
                    proto.switch_live("pause", row, 0)
                    if not row["target"] or not proto.valid_stamp(row["t"]):
                        raise ValueError
                except ValueError:
                    raise ValueError(f"{row['target']}: invalid Hub pause, check the raw switch before contact") from None
        return result
    if not required and (os.environ.get("TASKQ_DIR") or os.environ.get("TASKQ_ROOT")) and not os.environ.get("TASKQ_DB"):
        return []
    with D.reader() as conn:
        if conn is not None:
            return fresh_rows(conn)
        if not required:
            try:
                os.stat(D.path())
            except FileNotFoundError:
                return []
        raise OSError(f"cannot read Hub switches in {D.path()}")


def rows(now=None, *, db=None, required=False):
    """Switches in force now."""
    now = time.time() if now is None else now
    return [r for r in fresh_rows(db, required=required) if proto.switch_live(r["name"], r, now)]


def _active(now=None, db=None):
    return {(r["name"], r["target"]): r for r in rows(now, db=db)}


class Controls:
    """The switches in force at one moment, read once for a whole pass. Drains this pass plans (windows, automatic) join it."""

    def __init__(self, active=(), error=None, now=None):
        self.now = time.time() if now is None else now
        self.active = {(r["name"], r["target"]): r for r in active}
        self.error = error

    @classmethod
    def read(cls, now=None, db=None):
        now = time.time() if now is None else now
        try:
            return cls(rows(now, db=db), now=now)
        except (OSError, sqlite3.Error, ValueError) as e:
            return cls(error=f"cannot confirm Hub switches: {e}", now=now)

    def get(self, name, target=""):
        if self.error:
            raise OSError(self.error)
        return self.active.get((name, target))

    def pause(self, machine):
        """machine's pause: None, or its state, reason, request time and identity."""
        if self.error:
            return dict(state=proto.PAUSE_UNKNOWN, why=self.error, t=None)
        return pause_of(self.active.get(("pause", machine)))

    def pausing(self, machine):
        """machine's pause while it winds down (proto.PAUSE_ON), else None."""
        p = self.pause(machine)
        return p if p and p["state"] == proto.PAUSE_STATE[proto.PAUSE_ON] else None

    def contact(self, machine):
        """Why the hub makes no regular contact with machine now (its pause is complete, or controls are unknown), else None."""
        p = self.pause(machine)
        return p["why"] if p and p["state"] != proto.PAUSE_STATE[proto.PAUSE_ON] else None

    def drains(self):
        if self.error:
            raise OSError(self.error)
        return drains_in(self.active)

    def drain(self, target, row):
        self.active[("drain", target)] = dict(row, name="drain", target=target)


def get(name, target="", now=None):
    return _active(now).get((name, target))


def when(t):
    return time.strftime("%m-%d %H:%M", time.localtime(t))


def verb(name):
    return "queue off" if name == "queue" else name


def why(r):
    """One line for messages: its reason (or the command that set it), and until when."""
    return (r["why"] or f"taskq {verb(r['name'])}") + (f", until {when(r['until'])}" if r["until"] else "")


# ---------------- what callers ask ----------------
def pause_of(r):
    if not r:
        return None
    return dict(state=proto.PAUSE_STATE[r["value"]], why=why(r), t=r["t"], request=r["request"])


def drains_in(active):
    """{target: drain} in force among active ({(name, target): row}), a paused machine's whole-machine hard drain (pause_drain) in
    place of a softer one of its own."""
    out = {target: r for (name, target), r in active.items() if name == "drain"}
    for (name, target), r in active.items():
        if name == "pause":
            out[target] = proto.strictest_drain([pause_drain(r), out.get(target)])
    return out


def pause_drain(r):
    """The hard drain a pause gives its whole machine. It has no end on the executor: only the hub lifts it, after the pause is
    cleared or has expired and the hub reaches the machine again."""
    return dict(value="on", until=None, why=f"paused ({why(r)})", by=proto.PAUSE_BY, t=r["t"])


def pause(machine, now=None):
    """machine's pause as Controls.pause gives it, read now."""
    return Controls.read(now).pause(machine)


def queue_off(db=None):
    return _active(db=db).get(("queue", ""))


def assignment_block(db, machine, spec, fit=None):
    """Recheck queue, pause and applicable drains together in the assigning transaction. fit: the caller's
    refill.eligible(machine, spec), computed once for both checks."""
    active = _active(db=db)
    if r := active.get(("queue", "")):
        return f"hub queue is off ({why(r)})"
    import cfg
    M = cfg.mtab()
    for (n, m), r in sorted(active.items(), key=lambda i: i[0][1] != machine):
        if n == "pause" and (m == machine or m in M.MACHINES and "store" in M.roles(m)):
            return f"{m} is {state(r)} ({why(r)})" + (f"; tasks reach {machine} through it" if m != machine else "")
    if r := active.get(("drain", machine)):
        return f"{machine} is drained ({why(r)})"
    if any(name == "drain" and target.startswith(machine + "/") for name, target in active):
        import refill
        if not isinstance(spec, dict):
            return "cannot determine eligible workers"
        workers, reason = fit or refill.eligible(machine, spec)
        if reason:
            return f"{machine}: {reason}"
        if blocked := refill.blocked(machine, workers, drains_in(active)):
            return f"{machine} is drained ({why(blocked[0])})"
    return None


def site_doc(machine, worker_ids, now=None):
    """What machine's workers read in <root>/ROOT["overrides"]: {"drain": {worker id or "*": {value, until, why, by}}}.
    worker_ids: {worker name: worker id} (mtab.workers)."""
    d = {}
    for r in rows(now, required=True):
        m, sep, w = r["target"].partition("/")
        if sep and not w or m != machine:  # an old malformed target must never widen to all workers
            continue
        if r["name"] == "pause":
            r = pause_drain(r)
        elif r["name"] != "drain" or w and w not in worker_ids:
            continue
        e = dict(value=r["value"], until=r["until"], why=r["why"], by=r.get("by") or "")
        k = worker_ids[w] if w else "*"
        d.setdefault("drain", {})[k] = proto.strictest_drain([e, d.get("drain", {}).get(k)])
    return d


# ---------------- changes ----------------
def check(name, target, value):
    """→ the value as stored; a bad name, target or value raises ValueError."""
    if name not in proto.SWITCHES:
        raise ValueError(f"no switch {name!r} (switches: {', '.join(proto.SWITCHES)})")
    switch = proto.SWITCHES[name]
    scope, values = switch["scope"], switch["values"]
    if value not in values:
        raise ValueError(f"{name}: the value is one of {', '.join(values)}, not {value!r}")
    if not scope and target:
        raise ValueError(f"{name} has no target")
    if scope and not target:
        raise ValueError(f"{name} needs a target ({scope})")
    import cfg
    M = cfg.mtab()
    m, sep, w = target.partition("/")
    if sep and not w:
        raise ValueError("a trailing slash needs a worker name")
    if scope:
        if m not in M.MACHINES:
            raise ValueError(f"no machine {m!r} (machines: {', '.join(M.MACHINES)})")
        if w and scope != "worker":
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
            if name == "pause":
                got = _active(db=c, now=now).get((name, target))
                if got:
                    r.update(value=got["value"], t=got["t"], request=got["request"])
                else:
                    r["request"] = new_pause(c, target)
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
    return r


def settle_pause(db, machine, request, done):
    """Complete only the observed pause in the caller's Hub transaction."""
    if not request or D.get_meta(db, "pause:" + machine) != request:
        return False
    if not db.execute("UPDATE switch SET value=? WHERE name='pause' AND target=? AND value=?",
                      (proto.PAUSE_DONE, machine, proto.PAUSE_ON)).rowcount:
        return False
    events.record(db, [events._row("switch", f"pause {machine} complete: {done}", kind=proto.EV_PAUSED, site=machine,
                                   data=dict(request=request), t=time.time())])
    return True


def drop(name, target="", reason="cleared", who=None, now=None, *, expected=None):
    """Remove a switch and log it → the removed row, or None when there was none."""
    c = D.connect(create=True)
    if c is None:
        raise OSError(f"cannot open the hub database {D.path()}")
    try:
        with D.tx(c):
            if name == "pause":
                fresh_rows(c)
            got = c.execute(READ + " WHERE name=? AND target=?", (name, target)).fetchone()
            if got is None:
                return None
            r = _row(got)
            # The snapshot used by prune may predate a renewal in another process.
            # BEGIN IMMEDIATE protects this comparison and delete as one operation.
            if expected is not None and (r != expected or proto.switch_live(name, r, now)):
                return None
            if not c.execute("DELETE FROM switch WHERE name=? AND target=?", (name, target)).rowcount:
                return None
            if name == "pause":
                c.execute("DELETE FROM meta WHERE k=?", ("pause:" + target,))
            events.record(c, [events._row("switch", f"{name} {target} {reason}".replace("  ", " ") + f" (was {r['value']}; by {who or by()})",
                                         kind=reason, site=target.partition("/")[0] or None, data=r,
                                         t=time.time() if now is None else now)])
    finally:
        c.close()
    return r


def prune(now=None):
    """Remove switches whose time is up, each with an event (a pass) → messages."""
    now = time.time() if now is None else now
    out = []
    for r in fresh_rows():
        if not proto.switch_live(r["name"], r, now) and drop(r["name"], r["target"], reason="expired", who="scheduling pass", now=now, expected=r):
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


def window_drains(dry, now, controls):
    """Each pass, before sending: drain ("on", by proto.WINDOW_BY) every worker outside its window until the window next starts,
    unless that worker or its machine is drained already → messages. controls, the pass's snapshot, receives the drains, also on
    a dry run."""
    import cfg
    M = cfg.mtab()
    out = []
    drains = controls.drains()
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
                    controls.drain(current["target"], current)
                    drains[current["target"]] = current
                continue
            controls.drain(target, dict(value="on", why=why_, until=until, by=proto.WINDOW_BY, t=now))
            drains[target] = controls.active[("drain", target)]
            out.append(f"{'would drain' if dry else 'drained'} {target} ({why_}) until {when(until)}")
    return out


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


def state(r):
    """What a row means now: a pause's proto.PAUSE_STATE, any other switch's value."""
    return proto.PAUSE_STATE[r["value"]] if r["name"] == "pause" else r["value"]


def json_row(r):
    return dict({k: r[k] for k in COLS}, state=state(r))


def show(rs):
    if not rs:
        return ["no switches set"]
    return [f"{r['name']:8} {r['target'] or '-':22} {state(r):7} {why(r)}; set {when(r['t'])} by {r['by']}"
            + ("; invalid target (ignored, clear using this exact target)" if r["target"].endswith("/") else "") for r in rs]


def parser(cmd):
    if cmd == "switches":
        p = argparse.ArgumentParser(allow_abbrev=False, prog="taskq switches", description="switches in force (drain, pause, queue off), "
                                    "with reason, end time and who set them")
        p.add_argument("--json", action="store_true")
        return p
    switch = proto.SWITCHES[cmd]
    p = argparse.ArgumentParser(allow_abbrev=False, prog=f"taskq {cmd}", description=switch["help"])
    if switch["scope"]:
        p.add_argument("target", help="machine[/worker]" if switch["scope"] == "worker" else "machine")
    else:
        p.add_argument("state", nargs="?", choices=switch["values"])
    if "soft" in switch["values"]:
        p.add_argument("--soft", action="store_true", help="let running tasks finish; claim nothing new")
    timing(p)
    p.add_argument("--clear", action="store_true", help="remove it")
    return p


def main(argv):
    cmds = (*proto.SWITCHES, "switches")
    if not argv or argv[0] not in cmds:
        print(f"usage: switches.py {{{','.join(cmds)}}} ...", file=sys.stderr)
        return 2
    cmd = argv[0]
    p = parser(cmd)
    a = p.parse_args(argv[1:])
    if cmd == "switches":
        try:
            rs = rows()
        except (OSError, ValueError, sqlite3.Error) as e:
            print(f"taskq switches: {e}", file=sys.stderr)
            return 2
        if a.json:
            print(json.dumps(dict(version=proto.VERSION, switches=[json_row(r) for r in rs]), ensure_ascii=False))
        else:
            print("\n".join(show(rs)))
        return 0
    target = getattr(a, "target", "")
    if a.clear and (a.for_ or a.until or a.why or getattr(a, "soft", False) or getattr(a, "state", None)):
        p.error("--clear takes nothing but what to clear")
    if not a.clear and cmd == "queue" and a.state is None:
        p.error("give off, or --clear")
    try:
        if target:
            import cfg
            cfg.mtab()
            from machine_name import user_key
            machine, sep, worker = target.partition("/")
            target = user_key(machine) + sep + worker
        if a.clear:
            r = drop(cmd, target)
            print(f"{verb(cmd)} {target} cleared".replace("  ", " ") if r else f"{verb(cmd)} {target}: not set".replace("  ", " "))
            if r and cmd == "drain":
                print(f"the hub pushes this to {target.partition('/')[0]} at its next pass")
            if r and cmd == "pause":
                print(f"the hub contacts {target} again at its next pass and lifts its drain there; returns already started finish")
            return 0 if r else 1
        value = "soft" if getattr(a, "soft", False) else proto.SWITCHES[cmd]["values"][0]
        r = put(cmd, target, value, end_time(a), a.why)
        print(show([r])[0])
        if cmd == "drain":
            print(f"the hub pushes this to {target.partition('/')[0]} at its next pass")
        if cmd == "pause":
            print(f"{target} is paused already: the hub does not contact it" if r["value"] == proto.PAUSE_DONE else
                  f"accepted, not yet paused: nothing new starts on {target}; at its next passes the hub stops its workers and brings"
                  f" each task back to run elsewhere, then stops contacting it (taskq switches shows paused)")
        return 0
    except (ValueError, OSError, sqlite3.Error) as e:
        print(f"{p.prog}: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

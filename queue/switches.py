"""Day-to-day switches in the hub database (table switch): each overrides a policy.py default until it is cleared or expires.

    taskq drain <machine>[/<worker>] [--soft] [--for 4h | --until "YYYY-MM-DD HH:MM"] [--why TEXT] | --clear
    taskq pause <machine> [--for | --until] [--why] | --clear
    taskq hold <step pattern> [--for | --until] [--why] | --clear
    taskq queue off [--for | --until] [--why] | taskq queue --clear
    taskq pad off <executor> [--for | --until] [--why] | --clear
    taskq switches [--json]

Names, targets and values: proto.SWITCHES. Every change is one transaction with its event (source "switch"); an expired switch
stops counting at once and the next pass removes it with an event. Reading never raises: no hub database (an executor, a
test without TASKQ_DB) means the policy.py defaults. Executors get their part (drain, GPU pad) from relay.push_switches."""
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
import hubstate as HS  # noqa: E402

COLS = proto.SWITCH_FIELDS
VERB = dict(queue="queue off", drain="drain", pause="pause", hold="hold", gpu_pad="pad off")
PUSHED = "switches_pushed"  # meta key prefix: what relay.push_switches last wrote on each executor
_cache = [0.0, None]
TTL = 2


def _off():
    return bool((os.environ.get("TASKQ_DIR") or os.environ.get("TASKQ_ROOT")) and not os.environ.get("TASKQ_DB"))


def all_rows():
    """Every stored switch, expired ones too; no hub database → []."""
    if _off():
        return []
    now = time.time()
    if _cache[1] is not None and now - _cache[0] < TTL:
        return _cache[1]
    try:
        c = D.connect(ro=True)
    except Exception:  # noqa: BLE001
        return []
    try:
        rs = [dict(zip(COLS, r)) for r in c.execute(f"SELECT {','.join(COLS)} FROM switch ORDER BY name, target")] \
            if c is not None and D.has(c, "switch") else []
    except Exception:  # noqa: BLE001
        rs = []
    finally:
        if c is not None:
            c.close()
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


def drained(machine, worker=None, now=None):
    """The drain switch on machine/worker, else on the whole machine; none → None."""
    return (get("drain", f"{machine}/{worker}", now) if worker else None) or get("drain", machine, now)


def machine_drained(machine, workers=(), now=None):
    """The whole machine is drained, or each of its workers (names) is → the first of those switches; else None."""
    r = get("drain", machine, now)
    if r or not workers:
        return r
    rs = [get("drain", f"{machine}/{w}", now) for w in workers]
    return rs[0] if all(rs) else None


def holds():
    return [r["target"] for r in rows() if r["name"] == "hold"]


def queue_off():
    return get("queue", "")


def site_doc(machine, worker_ids, now=None):
    """What machine's workers and GPU pad read in <root>/ROOT["overrides"]: {"drain": {worker id or "*": {value, until, why}},
    "gpu_pad": {value, until, why}}. worker_ids: {worker name: worker id} (mtab.workers)."""
    d = {}
    for r in rows(now):
        m, _, w = r["target"].partition("/")
        e = dict(value=r["value"], until=r["until"], why=r["why"])
        if r["name"] == "drain" and m == machine and (not w or w in worker_ids):
            d.setdefault("drain", {})[worker_ids[w] if w else "*"] = e
        elif r["name"] == "gpu_pad" and r["target"] == machine:
            d["gpu_pad"] = e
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
    m, _, w = target.partition("/")
    if tdesc.startswith("machine") or tdesc == "executor":
        if m not in M.MACHINES:
            raise ValueError(f"no machine {m!r} (machines: {', '.join(M.MACHINES)})")
        if tdesc == "executor" and not M.is_exec(m):
            raise ValueError(f"{m} is not an executor")
        if w and "/" not in tdesc:
            raise ValueError(f"{name} takes a whole machine, not {target!r}")
        if w and w not in [x["name"] for x in M.workers(m)]:
            raise ValueError(f"{m} has no worker {w!r} (workers: {', '.join(x['name'] for x in M.workers(m)) or 'none'})")
    return value


def by():
    """Who this command runs for: TASKQ_BY (the hub API's caller, set by taskq hub do), else <user>@<host>."""
    return os.environ.get("TASKQ_BY") or f"{getpass.getuser()}@{socket.gethostname().split('.')[0]}"


def put(name, target, value, until=None, why_="", who=None, now=None):
    """Set a switch (replacing the same name and target) and log it in the same transaction → the stored row."""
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
            c.execute(f"INSERT INTO switch({','.join(COLS)}) VALUES({','.join('?' * len(COLS))}) ON CONFLICT(name, target) DO UPDATE SET "
                      + ", ".join(f"{k}=excluded.{k}" for k in COLS[2:]), tuple(r[k] for k in COLS))
            events.add_many([events._row("switch", f"{name} {target} {value}".replace("  ", " ") + f" ({why(r)}; by {r['by']})",
                                         kind="set", site=target.partition("/")[0] or None, data=r, t=now)], db=c)
    finally:
        c.close()
    _cache[1] = None
    return r


def drop(name, target="", reason="cleared", who=None, now=None):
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
            c.execute("DELETE FROM switch WHERE name=? AND target=?", (name, target))
            events.add_many([events._row("switch", f"{name} {target} {reason}".replace("  ", " ") + f" (was {r['value']}; by {who or by()})",
                                         kind=reason, site=target.partition("/")[0] or None, data=r,
                                         t=time.time() if now is None else now)], db=c)
    finally:
        c.close()
    _cache[1] = None
    return r


def prune(now=None):
    """Remove switches whose time is up, each with an event (a pass); the next end is recorded as a due time → messages."""
    now = time.time() if now is None else now
    out = []
    for r in all_rows():
        if not live(r, now) and drop(r["name"], r["target"], reason="expired", who="scheduling pass", now=now):
            out.append(f"switch {r['name']} {r['target']} {r['value']} ended (set until {when(r['until'])})".replace("  ", " "))
        elif r["until"]:
            HS.later(r["until"], f"switch {r['name']} {r['target']} ends")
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
            h, m = map(int, s.split(":"))
            lt = time.localtime(now)
            t = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, h, m, 0, 0, 0, -1))
            return t + 86400 if t <= now else t
        return events.ahead(s, now)
    return None


def timing(p):
    g = p.add_mutually_exclusive_group()
    g.add_argument("--for", dest="for_", metavar="LENGTH", help="for this long (30m, 4h, 2d); then it ends by itself")
    g.add_argument("--until", metavar="TIME", help='until this time ("YYYY-MM-DD HH:MM", or "HH:MM": the next one); then it ends by itself')
    p.add_argument("--why", default="", help="reason, shown wherever the switch is reported")


def show(rs, now=None):
    if not rs:
        return ["no switches set (policy.py defaults apply)"]
    return [f"{r['name']:8} {r['target'] or '-':22} {r['value']:5} {why(r)}; set {when(r['t'])} by {r['by']}" for r in rs]


def push_now(name):
    """After a drain or GPU pad change: bring that machine's copy up to date now, as the next pass would → lines."""
    try:
        import relay
        msgs, stuck = relay.push_switches(name, None, False, now=True)
        return msgs + list(stuck.values())
    except Exception as e:  # noqa: BLE001
        return [f"could not reach {name} now ({type(e).__name__}: {e}); the next pass does it"]


CMDS = dict(drain="drain", pause="pause", hold="hold", queue="queue", off="gpu_pad")
TARGET = dict(drain="machine[/worker]", pause="machine", hold="step pattern (fnmatch, as in policy.py HOLD)", gpu_pad="executor")


def parser(cmd):
    if cmd == "switches":
        p = argparse.ArgumentParser(prog="taskq switches", description="switches in force (drain, pause, hold, queue off, pad off), "
                                    "with reason, end time and who set them")
        p.add_argument("--json", action="store_true")
        return p
    name = CMDS[cmd]
    p = argparse.ArgumentParser(prog="taskq pad off" if cmd == "off" else f"taskq {cmd}", description=proto.SWITCHES[name][2])
    if name == "queue":
        p.add_argument("state", nargs="?", choices=("off",))
    else:
        p.add_argument("target", help=TARGET[name])
    if name == "drain":
        p.add_argument("--soft", action="store_true", help="let running tasks finish; claim nothing new")
    timing(p)
    p.add_argument("--clear", action="store_true", help="remove it (back to the policy.py default)")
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
            if r and name in ("drain", "gpu_pad"):
                print("\n".join(push_now(target.partition("/")[0])))
            return 0 if r else 1
        value = "soft" if getattr(a, "soft", False) else proto.SWITCHES[name][1][0]
        r = put(name, target, value, end_time(a), a.why)
        print(show([r])[0])
        if name in ("drain", "gpu_pad"):
            print("\n".join(push_now(target.partition("/")[0])))
        return 0
    except (ValueError, OSError) as e:
        print(f"{p.prog}: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

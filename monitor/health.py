#!/usr/bin/env python3
"""One scheduling pass: read every machine (gather() is read-only), act (downstream steps, operations under way, relay), push new
problems to the phone (ntfy) once each and store them in the hub database. taskq hub run (monitor/hubloop.py) starts a pass when
woken and every PASS_EVERY, one at a time.

    taskq internal pass --why WHY [--progress | --housekeep]   one pass, as taskq hub run starts it
    taskq plan                                                 only print what a pass would do now; push nothing, change no file
    taskq hub poke [--wait]                                    ask taskq hub run for a pass now
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from datetime import datetime, timedelta
from functools import cache

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, os.path.join(CORE, "sites"))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
from proto import alert_id  # noqa: E402
import switches  # noqa: E402
from hubloop import mark_live, pending_publication  # noqa: E402
from push import logged, once, push, quiet, recovered  # noqa: E402  (falls back to the defaults when the project file cannot be read)

PR = None
try:  # everything that reads the config dir or plugins: when any of it is broken the pass must still push (load_failed)
    cfg.use_config()
    import mtab as M  # noqa: E402
    import remote as R  # noqa: E402  sites/remote.py
    import problems as PR  # noqa: E402
    NAME = cfg.setting("name")
    import spec  # noqa: E402  queue/spec.py: task specs, collection on each machine
    import relay_remote as RM  # noqa: E402  queue/relay_remote.py: runs site_ops on the store (reads plugins at import)
    import taskq  # noqa: E402  queue/taskq.py: hub queue (on the hub)
    import plain as PL  # noqa: E402  monitor/plain.py: push text in plain words
    import common as C  # noqa: E402  queue/common.py
    import jobs as JB  # noqa: E402  queue/jobs.py
    import executors as EX  # noqa: E402  sites/executors.py
except Exception as _e:
    if __name__ != "__main__":
        raise
    LOAD_ERROR = _e  # as a script, main() parses arguments first (--help pushes nothing) and reports after
else:
    LOAD_ERROR = None


def broken(msg, key, dry=False):
    """The pass cannot do its work (msg): print it and push it once (push.once under key)."""
    print(msg, file=sys.stderr)
    err = None if dry else once(key, msg, datetime.now(), identity=msg)
    if err:
        print(err, file=sys.stderr)


def load_failed(e, dry=False):
    """Loading the config or plugins failed: the whole check (sending, fetching, downstream steps) is stopped."""
    broken("The pass cannot run: loading the config or plugins failed; sending, fetching and downstream "
           f"steps are stopped.\n{type(e).__name__}: {e}", "load_error", dry)


GPU_SUMMARY = r"timeout 20 nvidia-smi --query-gpu=index,uuid,utilization.gpu,memory.used --format=csv,noheader,nounits 2>/dev/null | sed 's/^/GPU|/'"


def gpus_of(lines):
    """The overview needs card totals only. Preserve its empty apps field."""
    cards = []
    for line in lines:
        if line.startswith("GPU|"):
            columns = [x.strip() for x in line[4:].split(",")]
            if len(columns) == 4:
                idx, uuid, util, mem = columns
                cards.append(dict(gpu=idx, uuid=uuid, util=util, mem=mem, apps=[]))
    return cards


def probe_ok(rc, out):
    return rc == 0 and any(line.startswith("BOOT|") for line in out.splitlines())


def probe_failure(rc, output):
    """Fixed diagnostic categories only; never forward remote stderr or commands."""
    if rc == 0:
        return "no health probe response marker"
    detail = output.lower()
    if rc in (proto.EXIT["timeout"], 124) or "timed out" in detail:
        return "health probe timed out"
    if rc == 255 or "connection refused" in detail or "no route" in detail:
        return "health probe connection unavailable"
    return "health probe failed"


def disk_free(probe):
    raw = probe.get("DISK", "").strip()
    try:
        return int(raw)
    except ValueError:
        return None


def jobs_of(probe):
    """The JOBS| line of a probe (the machine's worker jobs as queue/jobs.py dicts) → list, or None when it is not readable."""
    try:
        js = json.loads(probe.pop("JOBS", ""))
    except ValueError:
        return None
    return js if isinstance(js, list) else None


def probe_script(m, observe=False, jobs=None):
    """Scheduling reads disk and log health. The overview asks for cards and resident jobs."""
    lines = [] if observe else [GPU_SUMMARY]
    if jobs:
        lines.append(f'if rows=$({jobs} 2>/dev/null); then echo "JOBS|$rows"; fi')
    if m["disk"]:
        lines.append(f"if available=$(df -B1 --output=avail -- {R.q(m['disk'][0])} 2>/dev/null); then")
        lines.append(r"""  echo "DISK|$(tail -1 <<< "$available" | tr -d ' ')" """.rstrip())
        lines.append("fi")
    if m["gpu_log"] and observe:
        # Match cfg.machine_state on the probed machine. Only that machine can see its old log directory.
        state = f"{m['root'].rstrip('/')}/{proto.ROOT['state']}" if m.get("root") else (cfg.project_conf() or {}).get("state")
        logs = os.path.join(state or proto.STATE_DIR, proto.GPU_LOG_SUB)
        lines.append(f"logs={R.q(logs)}")
        if not state:
            old = os.path.join(proto.LEGACY_DIRS["state"], proto.GPU_LOG_SUB)
            lines.append(f'[ -d "$logs" ] || logs={R.q(old)}')
        fmt = proto.GPU_LOG_FILE
        lines.extend([
            f'gpu_log="$logs/$(date +{fmt})"',
            f'[[ -f "$gpu_log" ]] || gpu_log="$logs/$(date -d yesterday +{fmt})"',
            r"""if [[ -f "$gpu_log" ]] && row=$(tail -1 "$gpu_log" 2>/dev/null) && modified=$(stat -c %Y -- "$gpu_log" 2>/dev/null); then""",
            r"""  echo "GPULOG|${row%%,*}"; echo "GPULOGAGE|$(($(date +%s)-modified))" """.rstrip(),
            r"""elif [[ -d "$logs" && -r "$logs" && ! -e "$gpu_log" ]]; then echo 'GPULOG|'; echo 'GPULOGAGE|missing'; fi""",
        ])
    # The final marker also separates a complete probe from truncated output.
    lines.extend([f'read -r boot < {proto.BOOT_ID} || boot=',
                  f'read -r uptime _ < {proto.UPTIME} || uptime=',
                  'echo "BOOT|$boot|$uptime|$(uptime -s 2>/dev/null)"'])
    return "\n".join(lines) + "\n"


def run_on(name, script, timeout=120):
    """A bash script (stdin) on that machine, the way mtab.via says (common.run_on) -> (exit code, stdout; stderr when it
    failed without output)."""
    rc, out, err = C.run_on(name, "bash -s", timeout, input=script)
    return rc, out if rc == 0 or out else err


def runs_here(name):
    """Commands for that machine run on this one (mtab.via): what a pass without the network (gather(remote=False)) reaches."""
    try:
        return M.via(name)[0] == "here"
    except M.Unreachable:
        return False


# ---------------- collect ----------------
def refresh_queue(s, remote=True):
    hub = M.hub()
    why = s.setdefault("why", {})
    try:
        s.setdefault("taskq", {})[hub] = taskq.local_status() if remote else taskq.display_status()
    except (taskq.DiskError, OSError, sqlite3.DatabaseError) as e:
        s["taskq"][hub] = None
        why["taskq"] = str(e) if isinstance(e, taskq.DiskError) else f"local queue read failed ({type(e).__name__})"
    else:
        why.pop("taskq", None)


def hub_jobs():
    """An unreadable job is not evidence its operation finished."""
    try:
        return JB.jobs(cfg.state(proto.JOBS), strict=True)
    except (OSError, ValueError, TypeError, KeyError):
        return None


def gather(remote=True, *, observe=False):
    """Read-only observations. remote=False only probes this machine. observe adds GPU log timestamps.
    Hub jobs and worker jobs are independent snapshots, including when their machine names coincide."""
    s = dict(now=datetime.now(), ok={}, why={}, probe={}, gpus={}, src={}, taskq={})
    probes = {}
    for name in M.probed():
        if reason := M.paused(name):
            s["ok"][name], s["why"][name] = False, f"paused: {reason}"
        elif remote or runs_here(name):
            jobs = EX.of(name).jobs_cmd(name, "list", "--json") if not observe and M.resident(name) else None
            probes[name] = probe_script(M.machine(name), observe, jobs)
    hub = M.hub()
    s["jobs"] = {hub: hub_jobs() if runs_here(hub) else None}
    s["worker_jobs"] = {}
    # the hub queue is on the hub: collecting job status needs the queued tasks
    refresh_queue(s, remote)
    import taskstate
    queue = s["taskq"][hub]
    # Only run independent shell commands in parallel. Read DB and merge in machine order here.
    with ThreadPoolExecutor() as pool:
        results = pool.map(run_on, probes, probes.values())
    for name, (rc, out) in zip(probes, results):
        s["ok"][name] = probe_ok(rc, out)
        if not s["ok"][name]:
            s["why"][name] = probe_failure(rc, out)
        lines = out.splitlines() if s["ok"][name] else []
        probe = dict(ln.split("|", 1) for ln in lines if "|" in ln and not ln.startswith("GPU|"))
        if not observe and M.resident(name):
            s["worker_jobs"][name] = jobs_of(probe)
            if name != hub:
                s["jobs"][name] = s["worker_jobs"][name]
        if s["ok"][name]:
            s["probe"][name] = probe
            if not observe:
                s["gpus"][name] = gpus_of(lines)
    st = M.store()  # each task's job status on the store (spec.collect, runs there); executor ones are read by relay status
    s["collect"] = {}  # collection failures: {store: reason} (unreachable, bundle unusable, storage stuck; not treated as machine down)
    if taskstate.queue_readable(queue) and (remote or runs_here(st)) and s["ok"].get(st, True):
        try:
            args = dict(specs=spec.task_specs(queue["tasks"]), wait=spec.COLLECT_WAIT)
            report = RM.store_op("collect", args, timeout=2 * spec.COLLECT_WAIT + 120)
            if not isinstance(report, dict) or not isinstance(report.get("tasks"), dict):
                raise RuntimeError("incomplete Store observation")
            s["src"][st] = report
        except RuntimeError as e:
            s["collect"][st] = str(e)[-300:]
    if remote:  # resident agents (sync/agent_box.py): when each last called the hub, whose agents take turns; and whether the file
        # server answers (only taskq hub run starts it): the agents call it, and the web console (sync/web.py) is on it
        sys.path.insert(0, os.path.join(CORE, "sync"))
        import agent_box
        configured = {n for n in M.MACHINES if M.machine(n).get("agent")}
        rows = agent_box.observations(configured)
        s["agents"] = {n: r["seen"] for n, r in rows.items() if not r.get("error")}
        s["agent_turns"] = {n: r["turns"] for n, r in rows.items() if r.get("turns") and n in s["agents"]}
        s["agents_unknown"] = configured - set(s["agents"])
        if configured or M.machine(M.hub()).get("ui_proxy"):
            s["agents_err"] = server_down()
    return s


def server_down():
    """Why the hub's file server does not answer as ours (None: it does). Only reported: taskq hub run starts it again."""
    sys.path.insert(0, os.path.join(CORE, "sync"))
    import tunnel
    try:
        d = tunnel.srv_dir(create=False)
        bind = tunnel.bind()
        who = tunnel.probe(bind, d, tunnel.server_key(d, create=False))
    except FileNotFoundError:
        return "file server not initialized"
    except Exception as e:  # noqa: BLE001
        return str(e)
    return {"ours": None, "none": f"nothing answers on {bind}", "older": f"an older version or a stuck server of ours is on {bind}",
            "other": f"{bind} is taken by a process that is not this account's file server"}[who]


REVIVE_BUDGET = 25
REVIVE_HOST_BUDGET = 8


def revive_agents(s, dry=False):
    """Bounded per-pass bootstrap; never restart by inference from an unavailable callback service."""
    if not cfg.auto("revive") or s.get("agents_err"):
        return {}, {}
    sys.path.insert(0, os.path.join(CORE, "sync"))
    import agent_box
    messages, still = {}, {}
    old = {n: a for n, a in (s.get("agents") or {}).items() if a is not None and a > proto.AGENT_REVIVE and not M.paused(n)}
    cursor = cfg.state("agent-revive.cursor")
    try:
        with open(cursor, encoding="utf-8") as f:
            last = f.read().strip()
    except OSError:
        last = ""
    names = sorted(old, key=lambda n: (n <= last, n))
    expiry = time.monotonic() + REVIVE_BUDGET
    attempted = None
    for name in names:
        remaining = expiry - time.monotonic()
        if remaining <= 0:
            break
        end = min(expiry, time.monotonic() + REVIVE_HOST_BUDGET)
        attempted = name
        a = old[name]
        try:
            # Never boot an uninstalled or newly recovered agent, nor a later-paused machine.
            recent = agent_box.observations([name]).get(name, {}).get("seen") if not dry else a
            if recent is None or recent <= proto.AGENT_REVIVE or M.paused(name):
                continue
            budget = end - time.monotonic()
            if budget <= 0:
                continue
            if why := agent_box.no_bootstrap(name, timeout=budget):
                still[name] = f"not started again automatically: {why}"
                continue
            if dry:
                messages[name] = f"{L(name)} agent has not called for {int(a // 60)} minutes: it will be started again over ssh"
                continue
            budget = end - time.monotonic()
            if budget <= 0 or M.paused(name):
                continue
            at = time.monotonic()
            rc = agent_box.start(name, timeout=budget)
            if rc:
                still[name] = f"starting it again over ssh failed (exit {rc})"
                continue
            seen = agent_box.observations([name]).get(name, {}).get("seen")
            if seen is not None and seen <= time.monotonic() - at + 1:
                messages[name] = f"{L(name)} agent had not called for {int(a // 60)} minutes; started again automatically"
                import events as EV
                EV.add("health", messages[name], kind="revive", site=name)
            else:
                still[name] = "restart requested; waiting for a fresh callback on the next pass"
        except subprocess.TimeoutExpired:
            still[name] = "automatic restart timed out; other machines are still checked"
        except (OSError, RuntimeError):
            still[name] = "automatic restart could not be started; other machines are still checked"
    if attempted and not dry:
        try:
            C.atomic_write(cursor, attempted + "\n")
        except OSError:
            pass  # A missing rotation hint cannot make pending observations look successful.
    return messages, still


def L(name):
    return M.MACHINES[name]["label"]


# ---------------- check ----------------
def problem(msg, level="normal", kind="state", after=0, data=None):
    """One problem: msg is the human description (ledger), data is the structured fact (plain.py words it)."""
    p = dict(msg=msg, level=level, kind=kind, after=after)
    if data:
        p["data"] = data
    return p


def queue_problems(s, out):
    """Report the final observation after edits and preserve unknown versus explicitly paused."""
    import taskstate
    hub = M.hub()
    current = (s.get("taskq") or {}).get(hub)
    unread, disabled = alert_id("taskq", hub), alert_id("tqoff", hub)
    out.pop(unread, None)
    out.pop(disabled, None)
    if hub in (s.get("taskq") or {}) and not taskstate.queue_readable(current):
        detail = (s.get("why") or {}).get("taskq")
        out[unread] = problem(f"{L(hub)} cannot read the hub queue ({taskq.tasks_path()})" + (f": {detail}" if detail else ""))
    elif current and not current.get("enabled"):
        try:
            sw = switches.queue_off()
        except (OSError, sqlite3.Error, ValueError) as e:
            out[unread] = problem(f"{L(hub)} cannot read the hub queue switches ({e})")
            return
        off = (f"taskq queue off: {switches.why(sw)}; taskq queue --clear turns it back on" if sw else
               "its queue switch in the hub database is off")
        out[disabled] = problem(f"The hub queue on {L(hub)} is off ({off}); no tasks are sent to executors", after=60)


def log_age(probe):
    """Use elapsed seconds on the probed host, including explicit absence."""
    if "GPULOG" not in probe:
        return None
    raw = probe.get("GPULOGAGE", "")
    if raw == "missing":
        return float("inf")
    return int(raw) if isinstance(raw, str) and raw.isascii() and raw.isdigit() and len(raw) <= 16 else None


def boot_record(probe):
    """Wall time is display-only. Boot ID identifies the event and uptime determines its age."""
    import uuid
    try:
        identity, age, stamp = probe["BOOT"].split("|")
        identity = str(uuid.UUID(identity))
        age = float(age)
        datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")
    except (KeyError, ValueError, OverflowError):
        return None
    return (identity, age, stamp) if 0 <= age < float("inf") else None


def migrate_boot_keys(problems, old, causes):
    """Transfer a live wall-clock boot notification to the same boot's stable identity once."""
    for pid, row in problems.items():
        data = row.get("data") or {}
        if proto.alert_type(pid) != "boot" or not data.get("boot_id") or pid in old:
            continue
        machine = proto.alert_parts(pid)["machine"]
        at = datetime.strptime(data["time"], "%Y-%m-%d %H:%M:%S")
        for shift in (0, -1, 1):  # uptime -s can round a second either way
            previous = alert_id("boot", machine, at + timedelta(seconds=shift))
            if previous in old and not (old[previous].get("data") or {}).get("boot_id"):
                old[pid] = dict(old.pop(previous), cause=pid)
                if previous in causes:
                    causes[pid] = causes.pop(previous)
                break


def check(s):
    """-> {problem id: dict(msg, level=urgent|normal|info, kind=event|state, after=minutes before reporting, data=structured facts (optional))}."""
    P = {}

    def add(pid, msg, level="normal", kind="state", after=0, data=None):
        P[pid] = problem(msg, level, kind, after, data)

    for name, ok in s["ok"].items():
        if not ok and not M.paused(name):
            reason = (s.get("why") or {}).get(name) or "health probe unavailable"
            add(alert_id("down", name), f"Cannot check {L(name)} ({reason})", after=30, data=dict(reason=reason))
    for name, d in (s.get("src") or {}).items():  # storage stuck, unreadable task files (spec.collect's stuck)
        missing = [k for k in d.get("stuck") or () if k != "@seglogs"]
        errors = d.get("errors") or {}
        if missing:
            add(alert_id("unread", name), f"{L(name)}: files of {len(missing)} tasks are unreadable (its storage is probably stuck), "
                f"not assigning or releasing them yet: {', '.join(missing[:5])}{' ...' if len(missing) > 5 else ''}",
                after=60, data=dict(n=len(missing), keys=missing))
        er = sorted((k, v) for k, v in errors.items() if k != "@seglogs")
        if er:
            add(alert_id("readerr", name), f"{L(name)}: reading status of {len(er)} tasks failed, not assigning or releasing them yet: "
                f"{'; '.join(f'{k} ({v})' for k, v in er[:3])}{' ...' if len(er) > 3 else ''}", after=60, data=dict(n=len(er)))
        if "@seglogs" in (d.get("stuck") or ()) or "@seglogs" in errors:
            add(alert_id("logindex", name), f"{L(name)}: part logs could not be indexed; history may be incomplete "
                "(not evidence that any individual task is unreadable)", after=30)
    for name, a in (s.get("agents") or {}).items():
        if (a is None or a > proto.AGENT_DOWN) and not M.paused(name):
            add(alert_id("agent", name), f"The agent on {L(name)} has not called the hub {'yet' if a is None else f'for {int(a // 60)} minutes'} "
                f"(taskq site agent status {name}; start it again: taskq site agent start {name})", data=dict(seen=a))
    for name, ps in (s.get("agent_turns") or {}).items():
        if not M.paused(name):
            add(alert_id("agent", name), f"Two agents on {L(name)} take turns calling the hub ({ps}): stop one (taskq site agent status {name})")
    if s.get("agents_err"):
        add(alert_id("agent", M.hub()), f"The hub's file server (the agents call it; the hub API and web console are on it) is not answering: "
            f"{s['agents_err']} (taskq hub run starts it again; check taskq hub run --check on the hub)", after=5)
    if s.get("front_err"):
        add(alert_id("web", M.hub()), "The front proxy addresses in the machine table (ui_proxy) could not be handed to the hub's file "
            f"server; the Web console will not serve an unsynchronized project or proxy policy: {s['front_err']}")
    if (s.get("jobs") or {}).get(M.hub(), ()) is None:
        add(alert_id("health", "jobs"), "Cannot read Hub job history. Scheduling waits for a confirmed job list.", after=5)
    # --- hub queue (on the hub) ---
    for name, why in (s.get("collect") or {}).items():
        add(alert_id("collect", name), f"Collecting job status on {L(name)} failed: {why}", after=30)
    queue_problems(s, P)
    # --- disk, GPU log, reboot ---
    for name, pr in s["probe"].items():
        m = M.machine(name)
        disk = disk_free(pr)
        if m["disk"] and disk is not None:
            free, warn, urgent = disk / 1e9, m["disk"][1], m["disk"][2]
            if free < warn:
                add(alert_id("disk", name), f"{L(name)} {m['disk'][0]} has only {free:.0f} GB left", level="urgent" if urgent and free < urgent else "normal",
                    data=dict(path=m["disk"][0], free_gb=free))
        age = log_age(pr)
        if m["gpu_log"] and age is not None and age > 600:
            add(alert_id("gpulog", name), f"GPU usage logging on {L(name)} stopped (last row {pr['GPULOG'] or 'none'})")
        boot = boot_record(pr)
        if boot and boot[1] < 86400:
            identity, _, stamp = boot
            add(alert_id("boot", name, identity), f"{L(name)} rebooted at {stamp[5:16]}" + (proto.REBOOT_RESIDENT if M.resident(name) else ""),
                kind="event", data=dict(time=stamp, boot_id=identity))
    for pid, text in (s.get("loop_alerts") or {}).items():
        add(pid, text, data=dict(push=False))  # Supervisor owns delivery, including retries.
    return P


# ---------------- push and state ----------------
RANK = proto.ALERT_RANK  # problem levels, least to most severe
LEVEL = {v: k for k, v in RANK.items()}


def cause_line(ids, cur):
    """One push line for problems with the same cause: the worst, oldest one's wording, and how many more share it."""
    text = PL.problem(ids[0], cur[ids[0]])
    return text if len(ids) == 1 else f"{text} (+{len(ids) - 1} more with the same cause; taskq problems lists them)"


def plan_notifications(P, now, db, unseen, silent):
    """Two confirmed misses retire a problem. Unreadable sources retain their last evidence.
    Group only confirmed active problems and alert again on escalation or a doubling in size."""
    old = PR.problems(db)[0] if db else {}
    causes = PR.D.get_meta(db, "notified_causes", {}) if db else {}
    migrate_boot_keys(P, old, causes)
    frozen = {pid for pid, o in old.items() if pid not in P and unknown_source(pid, o, unseen)}
    for pid, o in old.items():  # posted by hand (taskq problems post): kept until cleared
        if proto.alert_type(pid) == "posted":
            P.setdefault(pid, {k: o[k] for k in ("msg", "level", "kind", "after", "data", "posted", "generation") if k in o})
    stamp = now.strftime("%Y-%m-%d %H:%M")
    keep = (now - timedelta(seconds=proto.PROBLEM_KEEP)).strftime("%Y-%m-%d %H:%M")
    gone = {k: v for k, v in (PR.D.get_meta(db, "gone_problems", {}) if db else {}).items() if v.get("gone", "") >= keep}
    log, cur = [], {}
    for pid, p in P.items():
        o = old.get(pid) or {}
        p["source"] = source(pid, p)
        requested = (p.get("data") or {}).get("pause_requested")
        if requested is not None and requested != (o.get("data") or {}).get("pause_requested"):
            o = {}
            gone.pop(pid, None)
            causes.pop(proto.alert_cause(pid, p.get("data")), None)
        was = o or gone.get(pid) or {}
        p["first"] = o.get("first", stamp)
        first = datetime.strptime(p["first"], "%Y-%m-%d %H:%M")
        if requested is not None:
            p["first"] = datetime.fromtimestamp(requested).strftime("%Y-%m-%d %H:%M")
            p["active"] = now.timestamp() - requested >= proto.PAUSE_WAIT
        else:
            p["active"] = (now - first).total_seconds() / 60 >= p["after"]
        p["cause"] = proto.alert_cause(pid, p.get("data"))
        p["notified"] = (was.get("notified", False) and was.get("cause", p["cause"]) == p["cause"]
                         and RANK.get(p["level"], 1) <= RANK.get(was.get("level"), 1))
        p["push"] = proto.alert_push(pid, p.get("data")) and p["level"] != "info"
        if pid not in old:
            log.append(f"new problem {pid}: {p['msg']}")
        cur[pid] = p
    for pid, o in old.items():
        if pid in cur:
            continue
        if pid in frozen:
            # Unknown is neither recovery nor fresh corroboration of a delayed alert.
            cur[pid] = dict(o, cause=o.get("cause") or proto.alert_cause(pid, o.get("data")))
            continue
        n = o.get("absent", 0) + 1
        if n < proto.PROBLEM_GONE_PASSES:
            cur[pid] = dict(o, absent=n, cause=o.get("cause") or proto.alert_cause(pid, o.get("data")))
        else:
            log.append(f"gone {pid}")
    eligible = ((k, p) for k, p in cur.items() if p.get("active") and p.get("push"))
    groups = dict(PR.grouped(eligible))
    causes, msgs = {c: v for c, v in causes.items() if c in groups}, []
    for c, listed in sorted(groups.items()):
        ids = [k for k, p in listed if k not in frozen and not p.get("absent")]
        if not ids:
            continue
        for k in ids:
            cur[k]["members"] = len(ids)
        lvl = RANK[cur[ids[0]]["level"]]
        prev = causes.get(c)
        if prev and proto.alert_type(c) == "posted" and prev.get("generation") != cur[ids[0]].get("generation"):
            prev = None
        escalate = prev and (len(ids) >= 2 * prev.get("n", 1) or lvl > RANK.get(prev.get("level"), 1))
        if prev and not escalate:
            for k in ids:
                cur[k]["notified"] = True
        elif (escalate or any(not cur[k]["notified"] for k in ids)) and (not silent or LEVEL[lvl] == "urgent"):
            msgs.append((c, ids, LEVEL[lvl]))
    for p in cur.values():
        p.setdefault("members", 1)
    gone = {**{k: v for k, v in gone.items() if k not in cur},
            **{k: dict(v, gone=stamp) for k, v in old.items() if k not in cur and proto.alert_type(k) != "posted"}}
    return cur, causes, gone, msgs, log, stamp


def update(P, now, db, dry=False, unseen=(), can_write=None, notify_clock=None):
    """Persist the observation before contacting ntfy. No database lock spans a network request."""
    if not dry:
        if can_write is None:
            can_write = db is not None and PR.D.writable(db)
        if not can_write:
            error = once("db-unwritable", "Cannot write the Hub database. Scheduling is paused until it is writable.", now, urgent=True)
            if error:
                print(error, file=sys.stderr)
            return [], error is None
        recovered("db-unwritable")
    silent = quiet(notify_clock() if notify_clock is not None else now)
    with PR.D.tx(db) if not dry else nullcontext():
        cur, causes, gone, msgs, log, stamp = plan_notifications(P, now, db, unseen, silent)
        if not dry:
            PR.save_problems(db, cur, stamp)
            PR.D.set_meta(db, "gone_problems", gone)
            PR.D.set_meta(db, "notified_causes", causes)
    keys = [k for _, ids, _ in msgs for k in ids]
    sent_ok = True
    if not dry and msgs:
        urgent = any(level == "urgent" for _, _, level in msgs)
        priority = "high" if urgent else "default"
        texts = [cause_line(ids, cur) for _, ids, _ in msgs]
        text = texts[0] if len(texts) == 1 else "\n".join("- " + t for t in texts)
        title = (f"{NAME}: urgent" if urgent else f"{NAME}: needs attention") + (f" ({len(texts)} items)" if len(texts) > 1 else "")
        try:
            push(text, title=title, priority=priority, tags="rotating_light" if urgent else "warning")
        except Exception as e:  # noqa: BLE001  unconfirmed, retry while still active
            sent_ok = False
            log.append(f"push failed: {e}")
        else:
            for k in keys:
                cur[k]["notified"] = True
            try:
                PR.acknowledge(db, cur, msgs)
            except Exception as e:  # noqa: BLE001
                log.append(f"push sent but delivery confirmation could not be saved: {e}")
            try:
                logged(keys, text, title, priority, db=db)
            except Exception as e:  # noqa: BLE001
                log.append(f"push sent but local logging failed: {e}")
    if not dry:
        import events
        events.lines("health", log, db=db)
    return [cur[k] for k in keys], sent_ok


def record_view(s, db, *, active_only=False):
    """Project the verified queue once for both history and the Web snapshot."""
    import events
    import overview
    import summary
    import taskstate
    hub = M.hub()
    queue = (s.get("taskq") or {}).get(hub)
    if not taskstate.queue_readable(queue):
        return
    publish = M.machine(hub).get("ui_proxy")
    tasks = queue["tasks"]
    if active_only:
        active = [t for t in tasks if t.get("assigned") and t.get("state") == proto.S_CLAIMED]
        if not publish:
            tasks = active
    data = summary.observations(queue, (s.get("jobs") or {}).get(hub), sites=s.get("site_views"))
    rows = taskstate.observe(tasks, s["now"], data["relay"], data["hub_jobs"])
    # Progress passes never collect Store copies. Do not rewrite unrelated history.
    records = ((overview.progress_record(rows[t["key"]], task=t) for t in active) if active_only
               else overview.progress_rows(s, rows, data["relay"]))
    events.snapshot(db, records)
    try:
        import telemetry
        telemetry.record(db, time.time(), data["relay"], data["hub_jobs"], cfg.state(proto.JOBS))
    except Exception as e:  # dashboard history must not interrupt scheduling
        print(f"resource history not recorded: {e}", file=sys.stderr)
    if publish:
        web_snapshot(data, s["now"], rows)


def source(pid, row):
    """Read a stored producer, deriving it once for problems from older Hubs."""
    if row.get("source"):
        return tuple(row["source"])
    kind, parts = proto.alert_type(pid), proto.alert_parts(pid)
    site = parts.get("machine") or (row.get("data") or {}).get("machine")
    if kind == "site" and parts.get("sub") == "down":
        return "contact", site
    if kind in ("site", "relayfetch", "relaystage", "relayadd", "relaytask", "feed", "topup", "tqblocked", "tqroom"):
        return "relay", site
    if kind == "ws":
        return "advance", None
    return kind, site


def unknown_source(pid, row, unknown):
    step, site = source(pid, row)
    return (step, None) in unknown or (step, site) in unknown


def coverage(s):
    """Failed reads leave only the affected observations unknown. Disabled checks retire normally."""
    import taskstate
    unknown = set(s.get("unknown", ()))
    hub, store = M.hub(), M.store()
    if getattr(s.get("controls"), "error", None):
        # Fail-closed contact controls are not confirmation that a site opted out.
        unknown.update((kind, None) for kind in ("down", "disk", "gpulog", "boot", "agent", "unread", "readerr",
                                                "logindex", "collect", "relay", "contact"))
    for name in s.get("ok", {}):
        if name not in M.MACHINES or M.paused(name):
            continue
        m, probe = M.machine(name), s.get("probe", {}).get(name, {})
        if m["disk"] and disk_free(probe) is None:
            unknown.add(("disk", name))
        if m["gpu_log"] and log_age(probe) is None:
            unknown.add(("gpulog", name))
        if not boot_record(probe):
            unknown.add(("boot", name))
    for name in s.get("agents_unknown", ()):
        if not M.paused(name):
            unknown.add(("agent", name))
    if not M.paused(store) and store not in s.get("src", {}):
        unknown.update((kind, store) for kind in ("unread", "readerr", "logindex", "collect"))
    if hub in s.get("taskq", {}) and not taskstate.queue_readable(s["taskq"][hub]):
        unknown.add(("tqoff", hub))
    if s.get("jobs", {}).get(hub, ()) is None:
        unknown.update((step, None) for step in ("advance", "relay", "contact", "intent", "backup"))
    if s.get("decision", {}).get("reason") or ("relay", None) in unknown:
        unknown.update({("relay", None), ("contact", None)})
    unknown.update(("relay", n) for n in s.get("unread", ()) if not M.paused(n))
    return unknown


def from_step(v):
    """A stuck report from relay / advance: message (str), or dict(msg, data[, level]) -> problem."""
    if isinstance(v, dict):
        return problem(v["msg"], level=v.get("level", "normal"), data=v.get("data"), after=v.get("after", 0))  # level="info": only waiting, recorded but not pushed
    return problem(v)


def slowest(steps, n=3):
    """The n slowest parts of a pass (pass_steps: {part: seconds}; feed includes the relay parts listed after it) as text."""
    skip = {"feed"} if any(k.startswith("relay ") for k in steps) else set()
    top = sorted(((v, k) for k, v in steps.items() if k not in skip and isinstance(v, (int, float))), reverse=True)[:n]
    return "; slowest parts: " + ", ".join(f"{k} {v / 60:.0f} min" if v >= 90 else f"{k} {v:.0f} s" for v, k in top) if top else ""


def pass_lock():
    """Take the pass lock (common.pass_lock_path, held throughout one pass; self migrate takes it too) -> the open file;
    None when another pass holds it (say so)."""
    f = C.flock(C.pass_lock_path(), wait=False)
    if f is None:
        with open(C.pass_lock_path()) as g:
            pid, t0 = (g.read().split() + ["?", ""])[:2]
        age = int(time.time()) - int(t0) if t0.isdigit() else 0
        print(f"another pass (pid {pid}) has been running for {age // 60} min; not starting one", file=sys.stderr)
        return None
    f.seek(0)
    f.truncate()
    f.write(f"{os.getpid()} {int(time.time())}\n")
    f.flush()
    return f


def main(argv=None):
    ap = argparse.ArgumentParser(description="One scheduling pass: read every machine, act, push new problems "
                                 "(taskq hub run starts these; taskq plan is the dry run)")
    ap.add_argument("--why", default="by hand", help="what made this pass (logged)")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--progress", nargs="*", metavar="SITE", help="read active assignments on these sites (default all), without scheduling or notifications")
    g.add_argument("--housekeep", action="store_true", help="daily upkeep: compact the hub database, prune old bundles")
    g.add_argument("-n", "--dry-run", action="store_true", help="what a pass would do now (taskq plan): problems, downstream steps, tasks to send; "
                   "push nothing, change no file")
    ap.add_argument("--result-fd", type=int, help=argparse.SUPPRESS)
    ap.add_argument("--round", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)
    a.sites, a.progress = a.progress or None, a.progress is not None
    if a.dry_run:
        os.environ["TASKQ_DRY"] = "1"
    a.phase, a.reason, a.running, a.observed = "preflight", None, None, None
    start = time.monotonic()
    rc = execute(a)
    if a.result_fd is not None and not a.dry_run:
        result = dict(id=a.round, complete=not (rc or a.reason or a.progress or a.housekeep),
                      reason=a.reason or (f"{a.phase} exited {rc}" if rc else None), running=a.running,
                      observed=a.observed, seconds=round(time.monotonic() - start, 3))
        if getattr(a, "decision_at", None) is not None:
            result["observation_age"] = max(0, time.monotonic() - a.decision_at)
        with os.fdopen(a.result_fd, "w") as f:
            json.dump(result, f)
    return rc


def execute(a):
    if LOAD_ERROR is not None:
        if a.progress:
            print(f"Observation pass could not load its configuration: {type(LOAD_ERROR).__name__}: {LOAD_ERROR}", file=sys.stderr)
        else:
            load_failed(LOAD_ERROR, dry=a.dry_run)
        return 1
    try:
        lock = nullcontext() if a.dry_run else pass_lock()
        if lock is None:
            return proto.EXIT["pass_busy"]
        with lock:
            if not a.dry_run and pending_publication():
                a.reason = "Hub publication not verified"
                return proto.EXIT["pass_busy"]
            return one_pass(a)
    except Exception as e:  # noqa: BLE001  a crash must not end scheduling silently: push it (once per distinct error)
        import traceback
        traceback.print_exc()
        if a.progress:
            print(f"Observation pass failed: {type(e).__name__}: {e}", file=sys.stderr)
        elif a.housekeep:
            broken(f"Hub maintenance failed: {type(e).__name__}: {e}"[:600], "housekeep_crash")
        else:
            effect = (" some work may have completed; check task and transfer state before retrying."
                      if a.phase == "actions" else " no task dispatch or transfer was started.")
            broken(f"A scheduling pass crashed;{effect} {type(e).__name__}: {e}"[:600], "crash_error", a.dry_run)
        return 1


def web_snapshot(data, now, rows):
    """Publish both views of one pass together. The gateway can still build on demand if this fails."""
    try:
        import hubapi
        import tunnel
        import web
        policy = web.desired_web_policy()
        repo = None if cfg.standalone() else os.path.realpath(cfg.project_dir())
        if not policy or policy[0] != repo:
            return
        web.publish(tunnel.srv_dir(), policy, *hubapi.snapshot(data, now, rows), run_path=os.path.abspath(cfg.hub_run_path()))
    except Exception as e:  # noqa: BLE001
        print(f"web snapshot not recorded: {type(e).__name__}: {e}", file=sys.stderr)


def web_front():
    """Hand the hub's ui_proxy (the front proxies that sign people in) to the file service on this machine: its web side
    (sync/web.py) takes people from those addresses only, and is off without any. -> what went wrong, or None."""
    sys.path.insert(0, os.path.join(CORE, "sync"))
    try:
        import tunnel
        import web
        scope = mark_live()
        if scope is None:
            return "could not publish the active Web policy"
        web.record(tunnel.srv_dir(), scope["web_proxies"], epoch=scope["web_epoch"])
    except Exception as e:  # noqa: BLE001
        return f"{type(e).__name__}: {e}"[:300]
    return None


def format_refused(dry, observe=False):
    """The hub state is not in this code's on-disk format (common.format_problem; a new hub, with no database yet, is stamped)
    or its database is in an older schema (db.behind)
    -> True after saying so: a pass does nothing until taskq self migrate has run (pushed once per message, outside quiet
    hours); taskq plan only notes it and goes on."""
    fresh = not os.path.exists(PR.D.path())
    why = None if dry and fresh else C.format_problem(fresh=fresh) or PR.D.behind()  # a plan on a new hub: its first pass stamps it
    if not why:
        if not dry and not observe:
            recovered("format_refused")
        return False
    if dry:
        print(f"note: {why}; this plan reads state in another format", file=sys.stderr)
        return False
    if observe:
        print(f"Observation pass cannot read incompatible state: {why}", file=sys.stderr)
    else:
        broken(f"Scheduling stopped: {why}. Nothing is checked, sent or fetched until then.", "format_refused")
    return True


def running(s):
    """Claimed task count, or None when it cannot be observed."""
    import taskstate
    q = (s.get("taskq") or {}).get(taskq.queue_host())
    return sum(t.get("state") == proto.S_CLAIMED for t in q["tasks"]) if taskstate.queue_readable(q) else None


def loop_alerts():
    """Mirror supervisor alerts into problem history. The supervisor owns delivery."""
    try:
        return (cfg.hub_run_state().get("loop") or {}).get("alerts") or {}
    except AttributeError:
        return {}


def housekeep(db):
    """The daily upkeep pass: compact the hub database, delete finished intents, prune old bundles on the hub -> messages."""
    import events
    import relay
    out = []
    try:
        n = PR.D.compact(db)
        if n:
            out.append(f"compacted {PR.D.path()}: {n / 1e6:.0f} MB of free pages given back")
    except Exception as e:  # noqa: BLE001  locked by a reader right now: next time
        out.append(f"database not compacted: {e}")
    try:
        import intents
        n = intents.prune(db)
        if n:
            out.append(f"deleted {n} finished intents")
    except Exception as e:  # noqa: BLE001
        out.append(f"finished intents not pruned: {e}")
    try:
        relay.prune_bundles(relay.wanted_bundle()[0])
    except Exception as e:  # noqa: BLE001
        out.append(f"failed to clean up old bundles on the hub: {e}")
    events.lines("health", out, db=db)
    return out


def current_view(snapshot, **observations):
    """Read claims and jobs together after edits. Only reuse Store facts for the same task generation."""
    hub = M.hub()
    queue = taskq.local_status((), snapshot=snapshot)
    queue["store_at"] = snapshot.get("at")
    jobs = hub_jobs()
    if jobs is None:
        print("Hub jobs unavailable, keeping the last confirmed view", file=sys.stderr)
        return None
    return dict(observations, now=datetime.now(), taskq={hub: queue}, jobs={hub: jobs})


def progress(a, db):
    """Only refresh active assignments. Scheduling owns Store collection and machine probes."""
    import relay
    saved = PR.D.get_meta(db, "store_status")
    if not saved:
        return 0  # scheduling has not collected a readable Store yet
    s = current_view(saved)
    if s is None:
        return 0
    read = relay.observe(s, names=a.sites)
    a.running, a.observed = running(s), time.time()
    record_view(s, db, active_only=True)
    print(f"read {', '.join(map(M.label, read)) or 'no executor'}")
    for name, error in s.get("status_errors", {}).items():
        print(f"{name}: {error}", file=sys.stderr)
    return 0


@contextmanager
def pass_step(stuck, unknown, name, kind="error"):
    """One failed action, including a broken import, must not prevent the other actions or alerts."""
    try:
        yield
    except Exception as e:  # noqa: BLE001
        unknown.add((name if kind == "error" else kind, None))
        stuck[alert_id(name, kind)] = f"{name} {kind}: {type(e).__name__}: {e}"[:300]


def one_pass(a):
    if format_refused(a.dry_run, observe=a.progress):
        return 1
    try:
        db = PR.open_db(write=not a.dry_run)
    except (sqlite3.Error, OSError) as error:
        if a.dry_run:
            raise
        print(f"cannot open Hub database: {error}", file=sys.stderr)
        db = None
    with closing(db) if db is not None else nullcontext():
        if a.dry_run:
            return schedule(a, db)
        if db is None or not PR.D.writable(db):
            if not a.progress:
                update({}, datetime.now(), db, can_write=False)
                if not a.housekeep:
                    import relay
                    lines, errors = relay.enforce_drains()
                    for line in [*lines, *errors.values()]:
                        print(line, file=sys.stderr)
            return 1
        if PR.D.get_meta(db, proto.REPATH_PENDING):
            print("taskq hub pass: a workspace migration is incomplete; finish the recorded taskq self repath --apply before scheduling",
                  file=sys.stderr)
            return proto.EXIT["refused"]
        if a.progress:
            return progress(a, db)
        C.changed("load_error", None)
        if a.housekeep:
            print("\n".join(housekeep(db)) or "nothing to do")
            recovered("housekeep_crash")
            return 0
        return schedule(a, db)


def schedule(a, db):
    import events
    can_write = not a.dry_run
    t0 = time.monotonic()
    steps, lap0 = {}, t0

    def lap(name):
        nonlocal lap0
        t = time.monotonic()
        steps[name] = round(t - lap0, 1)
        lap0 = t
    if can_write:
        try:
            events.flush(db)
        except Exception as e:  # noqa: BLE001
            print(f"event spool not imported into the database: {e}", file=sys.stderr)
        try:
            switches.prune()
        except Exception as e:  # noqa: BLE001
            print(f"expired switches not removed: {e}", file=sys.stderr)
    lap("open")
    front_err = web_front() if not a.dry_run else None
    stuck, unknown = {}, set()
    wanted = None
    if not a.dry_run:  # the store's bundle before anything runs in it
        with pass_step(stuck, unknown, "relay", "code"):
            import relay
            wanted = cache(relay.wanted_bundle)
            relay.update_code(stuck, wanted=wanted)
    lap("code")
    s = gather(observe=True)
    s["wanted"], s["unknown"] = wanted, unknown
    s["loop_alerts"] = loop_alerts()
    if front_err:
        s["front_err"] = front_err
    lap("gather")
    P = check(s)
    messages, after, intent_lines = [], [], []
    a.phase = "actions"
    with pass_step(stuck, unknown, "revive"):
        revived, still = revive_agents(s, dry=a.dry_run)
        messages.extend(revived.values())
        if not a.dry_run:
            for name in revived:
                P.pop(alert_id("agent", name), None)
        for name, why in still.items():
            pid = alert_id("agent", name)
            if pid in P:
                P[pid]["msg"] += f"; {why}"
    lap("revive")
    if (s.get("jobs") or {}).get(M.hub()) is None:
        a.reason = "Hub jobs unavailable"
        with pass_step(stuck, unknown, "relay"):
            import relay
            lines, errors = relay.enforce_drains(dry=a.dry_run)
            messages.extend(lines)
            stuck.update(errors)
    else:
        done = []
        with pass_step(stuck, unknown, "advance"):  # queue downstream steps first so this pass can send them
            import advance
            done, st = advance.run(s, dry=a.dry_run, say=after)
            stuck.update(st)
        if done and not a.dry_run:
            with pass_step(stuck, unknown, "advance-refresh"):
                refresh_queue(s)
        lap("advance")
        with pass_step(stuck, unknown, "intent"):
            import intents
            intent_lines, edited, st = intents.run(dry=a.dry_run)
            stuck.update(st)
            if edited:
                refresh_queue(s)
        lap("intents")
        queue_problems(s, P)
        relay_t = {}
        with pass_step(stuck, unknown, "relay"):
            import relay
            ev, st = relay.run_all(s, dry=a.dry_run, times=relay_t)
            messages.extend(ev)
            stuck.update(st)
        lap("feed")
        with pass_step(stuck, unknown, "backup"):
            import backup
            ev, st = backup.run_due(s, dry=a.dry_run)
            messages.extend(ev)
            stuck.update(st)
        lap("backup")
        with pass_step(stuck, unknown, "intent"):
            import intents
            stuck.update(intents.run(dry=a.dry_run, kinds=("rm",))[2])
        steps.update({f"relay {k}": v for k, v in relay_t.items()})
    for pid, v in stuck.items():
        P[pid] = from_step(v)
        if where := s.get("sources", {}).get(pid):
            P[pid]["source"] = where
    took = PR.D.get_meta(db, "pass_took") if db is not None else None
    if isinstance(took, (int, float)) and took > proto.PASS_SLOW:
        P[alert_id("health", "slow")] = problem(f"the last pass took {took / 60:.0f} min; events waited behind it"
                                                + slowest(PR.D.get_meta(db, "pass_steps") or {}), data=dict(took=took))
    if ("relay", None) in unknown:
        a.reason = "relay step failed"
    elif s.get("decision"):
        a.reason = s["decision"]["reason"]
        a.observed = s["decision"].get("observed")
        a.decision_at = s["decision"].get("at")
    elif not getattr(a, "reason", None):
        a.reason = "no scheduling decision"
    update(P, s["now"], db, dry=a.dry_run, unseen=coverage(s), can_write=can_write, notify_clock=datetime.now)
    lap("push")
    if can_write:
        import taskstate
        view = None
        saved = None
        try:
            queue = (s.get("taskq") or {}).get(M.hub())
            if taskstate.queue_readable(queue):
                saved = taskq.store_status(queue, s["now"].timestamp())
                view = current_view(saved, **s)
                if view:
                    a.running = running(view)
                    record_view(view, db)
        except Exception as e:  # noqa: BLE001
            print(f"progress snapshot not recorded: {type(e).__name__}: {e}", file=sys.stderr)
        try:
            with PR.D.tx(db):
                if saved is not None:
                    PR.D.set_meta(db, "store_status", saved)
                PR.D.set_meta(db, "pass_took", round(time.monotonic() - t0))
                PR.D.set_meta(db, "pass_steps", steps)
            recovered("crash_error")
        except Exception as e:  # noqa: BLE001  locked by a reader right now: next pass
            print(f"pass time not recorded: {e}", file=sys.stderr)
    if a.dry_run:
        probs = []
        for pid, p in sorted(P.items()):
            wait = f" / reported after {p['after']} min" if p["after"] else ""
            probs.append(f"[{p['level']}/{p['kind']}{wait}] {pid}\n    {p['msg']}")
        parts = [(f"problems ({len(probs)})", probs or ["none"]), ("downstream steps (advance, workspaces)", after or ["nothing to queue"]),
                 ("operations under way (taskq intents)", intent_lines or ["nothing to do"]),
                 ("send tasks, top up workers (relay), backups", messages or ["nothing"])]
        print("\n\n".join(f"== {t}\n" + "\n".join(lines) for t, lines in parts))
    return 0


if __name__ == "__main__":
    sys.exit(main())

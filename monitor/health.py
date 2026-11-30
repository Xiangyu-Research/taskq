#!/usr/bin/env python3
"""One scheduling pass: read every machine (gather() is read-only), act (downstream steps, operations under way, relay), push new
problems to the phone (ntfy) once each and store them in the hub database. taskq hub run (monitor/hubloop.py) starts a pass whenever
something changed, one at a time.

    taskq internal pass --why WHY [--full | --progress | --housekeep]   one pass, as taskq hub run starts it
    taskq plan                                                          only print what a pass would do now; push nothing, change no file
    taskq hub poke [--full] [--wait]                                    ask taskq hub run for a pass now
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, os.path.join(CORE, "queue"))
sys.path.insert(0, os.path.join(CORE, "sites"))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import proto  # noqa: E402
from proto import alert_id  # noqa: E402
import switches  # noqa: E402
import hubstate as HS  # noqa: E402
from push import push, quiet, quiet_end  # noqa: E402  (falls back to the defaults when policy.py cannot be read)

NT = None
try:  # everything that reads the config dir, the experiment table or plugins: when any of it is broken the pass must still push (load_failed)
    REPO = cfg.REPO  # root of the user's repo
    cfg.use_config()
    import mtab as M  # noqa: E402
    import policy  # noqa: E402
    import remote as R  # noqa: E402  sites/remote.py (reads policy.py at import)
    import notice as NT  # noqa: E402
    OUT = getattr(policy, "OUTPUTS", {})
    HDIR = os.path.expanduser(OUT.get("health") or cfg.state("health", expand=False))
    NAME = OUT.get("name", "taskq")
    import spec  # noqa: E402  queue/spec.py: task specs, collection on each machine
    import relay_remote as RM  # noqa: E402  queue/relay_remote.py: runs site_ops on the store (reads plugins at import)
    import taskq  # noqa: E402  queue/taskq.py: hub queue (on the hub)
    import plain as PL  # noqa: E402  monitor/plain.py: push text in plain words
    import common as C  # noqa: E402  queue/common.py
except Exception as _e:
    if __name__ != "__main__":
        raise
    LOAD_ERROR = _e  # as a script, main() parses arguments first (--help pushes nothing) and reports after
else:
    LOAD_ERROR = None


def broken(msg, key, dry=False):
    """The pass cannot do its work (msg): print it; push it once (the same msg is not pushed again: hub database meta key;
    in quiet hours wait until they end). Without a usable database (the config itself is broken) it is pushed by every pass."""
    print(msg, file=sys.stderr)
    if dry or quiet(datetime.now()):
        return
    try:
        db = NT.open_db() if NT is not None else None
        w = db is not None and NT.D.writable(db)
    except Exception:  # noqa: BLE001
        db, w = None, False
    if w and NT.D.get_meta(db, key) == msg:
        return
    try:
        push(msg, priority="high", tags="warning")
    except Exception as e:  # noqa: BLE001  not recorded: tried again next pass
        print(f"push failed: {e}", file=sys.stderr)
        return
    if w:
        with NT.D.tx(db):
            NT.D.set_meta(db, key, msg)


def load_failed(e, dry=False):
    """Loading the config, experiment table or plugins failed: the whole check (sending, fetching, downstream steps) is stopped."""
    broken("Health check cannot run: loading the config, experiment table or plugins failed; sending, fetching and downstream "
           f"steps are stopped.\n{type(e).__name__}: {e}", "load_error", dry)


def stopped(t):
    """Stopped by hand (pueue kill, or SIGTERM giving exit code 143): only logged, not pushed."""
    return t.get("result") == "Killed" or t.get("code") == 143


GPU_PROBE = r"""timeout 20 nvidia-smi --query-gpu=index,uuid,utilization.gpu,memory.used --format=csv,noheader,nounits 2>/dev/null | sed 's/^/GPU|/'
timeout 20 nvidia-smi --query-compute-apps=gpu_uuid,pid,used_memory --format=csv,noheader,nounits 2>/dev/null | while IFS=, read u p m; do
  echo "APP|$u|$p|$m|$(ps -o args= -p $p 2>/dev/null | cut -c1-400)"; done"""


def gpus_of(lines):
    """GPU|, APP| lines from the probe -> [dict(gpu=index, uuid, util, mem, apps=[dict(pid, mem, args)])]."""
    gpus = {}
    for ln in lines:
        p = [x.strip() for x in ln.split("|", 4)]
        if p[0] == "GPU" and len(p) >= 2 and p[1].count(",") >= 3:
            idx, uuid, util, mem = [x.strip() for x in p[1].split(",")][:4]
            gpus[uuid] = dict(gpu=idx, uuid=uuid, util=util, mem=mem, apps=[])
        elif p[0] == "APP" and len(p) >= 5 and p[1] in gpus:
            gpus[p[1]]["apps"].append(dict(pid=p[2], mem=p[3], args=p[4]))
    return list(gpus.values())


def probe_ok(rc, out):
    return rc == 0 and "BOOT|" in out


def own_state(m, *parts):
    """A path in machine m's own state dir as m sees it (cfg.machine_state over there: its root's state/, else the state
    dir), shell-quoted with a leading ~ left for m to expand."""
    base = f"{m['root'].rstrip('/')}/{proto.ROOT['state']}" if m.get("root") else cfg.state_home().rstrip("/")
    return R.q("/".join([base, *parts]))


def probe_script(m, observe=False):
    """What to check on a machine with a pueue group (per machine-table fields), one "item|value" per line. observe: also its GPUs
    and its GPU usage log (observations: a progress pass and taskq overview read them, a scheduling pass does not)."""
    logs = cfg.outputs("logs")
    boot = R.q(os.path.join(logs, proto.BOOT_LOG + ".log")) if logs else own_state(m, proto.LOGS, proto.BOOT_LOG + ".log")
    lines = [f'echo "BOOT|$(uptime -s)|$(tail -1 {boot} 2>/dev/null)"'] + ([GPU_PROBE] if observe else [])
    if m["disk"]:
        lines.append(f'echo "DISK|$(df -B1 --output=avail {m["disk"][0]} | tail -1 | tr -d \' \')"')
    if m["gpu_log"] and observe:
        lines.append(f'echo "GPULOG|$(tail -1 {own_state(m, proto.GPU_LOG_SUB)}/$(date +{proto.GPU_LOG_FILE}) 2>/dev/null | cut -d, -f1)"')
    return "\n".join(lines) + "\n"


def sh(cmd, inp=None, timeout=120):
    """Run a command (list) locally -> (exit code, stdout; stderr when it failed without output)."""
    rc, out, err = C.run(cmd, timeout=timeout, input=inp)
    return rc, out if rc == 0 or out else err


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
def gather(remote=True, observe=False):
    """State of the machines (read-only). remote=False: only this machine (no network). observe: also GPUs and GPU usage logs
    (probe_script)."""
    s = dict(now=datetime.now(), ok={}, why={}, probe={}, gpus={}, src={}, taskq={})
    hosts = M.pueue_hosts()
    here = [n for n in hosts if (remote or runs_here(n)) and not M.paused(n)]
    for n in hosts:
        if M.paused(n):
            s["ok"][n], s["why"][n] = False, f"paused: {M.paused(n)}"
    if here:  # qs without machine names asks all: only ask this pass's machines
        rc, out = sh([os.path.join(CORE, "queue", "qs"), "--json"] + here, timeout=180)
        s["pueue"] = json.loads(out) if rc == 0 else {n: {"error": out} for n in here}
    else:
        s["pueue"] = {}
    s["records"] = C.sync_records(s["pueue"], C.load_records())  # task records (queue/common.py), written back in main()
    # the hub queue is on the hub: collecting job status needs the queued tasks
    hub = M.hub()
    try:
        s["taskq"][hub] = taskq.local_status()
    except taskq.DiskError as e:  # store unreachable or its bundle unusable: send nothing this pass (relay still swaps the bundle)
        s["taskq"][hub], s["why"]["taskq"] = None, str(e)
    queue = list((s["taskq"][hub] or {}).get("tasks", []))
    for name in here:
        m = M.machine(name)
        rc, out = run_on(name, probe_script(m, observe))
        ok = probe_ok(rc, out)
        if ok:
            lines = out.splitlines()
            s["probe"][name] = dict(ln.split("|", 1) for ln in lines if "|" in ln and not ln.startswith(("GPU|", "APP|")))
            s["gpus"][name] = gpus_of(lines)
            if "GPULOG" in s["probe"][name]:
                s.setdefault("gpulog", {})[name] = dict(last=s["probe"][name]["GPULOG"], at=int(s["now"].timestamp()))
        s["ok"][name] = ok
    specs = spec.task_specs(queue)
    st = M.store()  # each task's job status on the store (spec.collect, runs there); executor ones are read by relay status
    s["collect"] = {}  # collection failures: {store: reason} (unreachable, bundle unusable, storage stuck; not treated as machine down)
    if (remote or runs_here(st)) and s["ok"].get(st, True):
        try:
            s["src"][st] = RM.store_op("collect", dict(specs=specs, wait=spec.COLLECT_WAIT), timeout=2 * spec.COLLECT_WAIT + 120)
        except RuntimeError as e:
            s["collect"][st] = str(e)[-300:]
    db = NT.open_db(write=False)
    s["notices"] = {n: dict(text=v["text"], push=v["push"]) for n, v in NT.notices(db).items()} if db else {}
    for v in NT.notices(db, due_only=False).values() if db else ():
        if v["at"] and v["at"] > time.strftime(NT.TF):
            HS.later(time.mktime(time.strptime(v["at"], NT.TF)), "a notice is due")
    if remote:  # resident agents (sync/agent_box.py): when each last called the hub; and whether the file server answers (only taskq
        # hub run starts it): the agents call it, and the hub API for people and devices (sync/web.py) is on it
        sys.path.insert(0, os.path.join(CORE, "sync"))
        import agent_box
        import devices
        s["agents"] = agent_box.ages()
        try:
            keys = devices.Registry(agent_box.server(start=False)[0]).names()
        except Exception:  # noqa: BLE001  no private server dir: the probe below says why
            keys = []
        if s["agents"] or M.machine(M.hub()).get("ui_proxy") or keys:
            s["agents_err"] = server_down()
    if remote and M.whoami() == st and M.machine(st).get("quick") and any(M.machine(n).get("quick_tunnel") for n in M.MACHINES):
        sys.path.insert(0, os.path.join(CORE, "sync"))
        import tunnel
        try:
            tunnel.quick_url(M.machine(st)["quick"], wait=0)
        except RuntimeError as e:
            s["quick_err"] = str(e)
    return s


def server_down():
    """Why the hub's file server does not answer as ours (None: it does). Only reported: taskq hub run starts it again."""
    sys.path.insert(0, os.path.join(CORE, "sync"))
    import tunnel
    try:
        d = tunnel.srv_dir()
        bind = os.environ.get("TUNNEL_BIND") or tunnel.here()["transfer"][1]
        who = tunnel.probe(bind, d, tunnel.server_key(d))
    except Exception as e:  # noqa: BLE001
        return str(e)
    return {"ours": None, "none": f"nothing answers on {bind}", "older": f"an older version or a stuck server of ours is on {bind}",
            "other": f"{bind} is taken by a process that is not this account's file server"}[who]


def pueue_seen(s, dry=False):
    """Machines where pueued answered this pass: record time and running groups (proto.PUEUE_SEEN). -> records (including older ones)."""
    p = os.path.join(HDIR, proto.PUEUE_SEEN)
    try:
        seen = json.load(open(p))
    except (OSError, ValueError):
        seen = {}
    t = int(s["now"].timestamp())
    for name, d in (s.get("pueue") or {}).items():
        if isinstance(d, dict) and "error" not in d:
            seen[name] = dict(t=t, running=sorted(g for g, st in (d.get("groups") or {}).items() if st == "Running"))
    if not dry:
        C.write_json(p, seen)
    return seen


def revive_agents(s, dry=False):
    """Agents that stopped calling (policy.py AUTO["revive"]): start them again the way taskq site agent start does (real ssh),
    only when that ssh can be opened safely (agent_box.no_bootstrap). Agents that never called (not installed) are left alone.
    -> (events, {machine: why it still fails})."""
    if not policy.AUTO.get("revive"):
        return [], {}
    sys.path.insert(0, os.path.join(CORE, "sync"))
    import agent_box
    events, still = [], {}
    for name, a in (s.get("agents") or {}).items():
        if a is None or a <= proto.AGENT_REVIVE or M.paused(name):
            continue
        why = agent_box.no_bootstrap(name)
        if why:
            still[name] = f"not started again automatically: {why}"
            continue
        if dry:
            events.append(f"{L(name)} agent has not called for {int(a // 60)} minutes: it will be started again over ssh")
            continue
        t0 = time.time()
        rc = agent_box.start(name)
        back = False
        for _ in range(60 if rc == 0 else 0):
            b = agent_box.ages().get(name)
            if b is not None and b < time.time() - t0 + 1:
                back = True
                break
            time.sleep(1)
        if back:
            events.append(f"{L(name)} agent had not called for {int(a // 60)} minutes; started again automatically")
            import events as EV
            EV.add("health", events[-1], kind="revive", site=name)
        else:
            still[name] = f"starting it again over ssh failed (exit {rc})" if rc else "started again over ssh but it has not called within 60s"
    return events, still


def revive(s, seen, dry=False):
    """pueued not responding and the machine reachable (policy.py AUTO["revive"]): run on_boot.sh --since (last time it was seen)
    --resume (the groups open then) there, which starts pueued, puts back interrupted tasks and reopens those groups. on_boot.sh
    uses that machine's scheduling code (mtab.core: the bundle, or a clone of the repo). The hub's own daemon is left to taskq
    hub run, which starts it again.
    -> (events, {machine: why it still fails}). A recovered machine is not reported as pueued this pass."""
    if not policy.AUTO.get("revive"):
        return [], {}
    events, still = [], {}
    for name in M.pueue_hosts():
        d = (s.get("pueue") or {}).get(name)
        if name == M.hub() or M.paused(name) or not s["ok"].get(name) or not (isinstance(d, dict) and "error" in d):
            continue
        m, last, core = M.machine(name), seen.get(name) or {}, M.core(name)
        if core is None:
            still[name] = "cannot tell where the scheduling code on that machine is (machine table has neither root nor repo), cannot recover automatically"
            continue
        since = int(last["t"]) - 60 if last.get("t") else int(s["now"].timestamp())  # no record: just start it, put no task back
        args = ["--since", str(since)] + (["--resume", ",".join(last["running"])] if last.get("running") else [])
        script = " ".join(["bash", core + "/queue/on_boot.sh"] + args
                          + (["--gpu-log"] if m.get("gpu_log") else []))
        if dry:
            events.append(f"{L(name)} pueued is not responding: it will be recovered automatically ({script})")
            continue
        rc, out = run_on(name, script, timeout=180)
        rc2, out2 = sh([os.path.join(CORE, "queue", "qs"), "--json", name], timeout=90)
        try:
            back = rc2 == 0 and "error" not in json.loads(out2).get(name, {"error": 1})
        except ValueError:
            back = False
        tail = " ".join(ln.split(" ", 2)[-1] for ln in out.strip().splitlines()[-3:])
        if back:
            events.append(f"{L(name)} pueued was not responding; recovered automatically: {tail or 'started pueued'}")
            import events as EV
            EV.add("health", events[-1], kind="revive", site=name)
        else:
            still[name] = f"automatic recovery failed (exit {rc}): {(out or out2).strip()[-200:]}"
    return events, still


def L(name):
    return M.MACHINES[name]["label"]


# ---------------- check ----------------
def problem(msg, level="normal", kind="state", after=0, data=None):
    """One problem: msg is the human description (ledger), data is the structured fact (plain.py words it)."""
    p = dict(msg=msg, level=level, kind=kind, after=after)
    if data:
        p["data"] = data
    return p


def check(s):
    """-> {problem id: dict(msg, level=urgent|normal|info, kind=event|state, after=minutes before reporting, data=structured facts (optional))}."""
    now, P = s["now"], {}
    L = lambda n: M.MACHINES[n]["label"]  # noqa: E731

    def add(pid, msg, level="normal", kind="state", after=0, data=None):
        P[pid] = problem(msg, level, kind, after, data)

    for name, ok in s["ok"].items():
        if not ok and not M.paused(name):
            add(alert_id("down", name), f"{L(name)} unreachable ({(s.get('why') or {}).get(name) or 'ssh ' + str(M.MACHINES[name]['ssh'])})",
                after=30)
    for name, d in (s.get("src") or {}).items():  # storage stuck, unreadable task files (spec.collect's stuck)
        if d.get("stuck"):
            add(alert_id("unread", name), f"{L(name)}: files of {len(d['stuck'])} tasks are unreadable (its storage is probably stuck), "
                f"not assigning or releasing them yet: {', '.join(d['stuck'][:5])}{' ...' if len(d['stuck']) > 5 else ''}",
                after=60, data=dict(n=len(d["stuck"]), keys=d["stuck"]))
        if d.get("errors"):
            er = sorted(d["errors"].items())
            add(alert_id("readerr", name), f"{L(name)}: reading status of {len(er)} tasks failed, not assigning or releasing them yet: "
                f"{'; '.join(f'{k} ({v})' for k, v in er[:3])}{' ...' if len(er) > 3 else ''}", after=60, data=dict(n=len(er)))
    for name, a in (s.get("agents") or {}).items():
        if (a is None or a > proto.AGENT_DOWN) and not M.paused(name):
            add(alert_id("agent", name), f"The agent on {L(name)} has not called the hub {'yet' if a is None else f'for {int(a // 60)} minutes'} "
                f"(taskq site agent status {name}; start it again: taskq site agent start {name})", data=dict(seen=a))
    if s.get("agents_err"):
        add(alert_id("agent", M.hub()), f"The hub's file server (the agents call it; the hub API and web console are on it) is not answering: "
            f"{s['agents_err']} (taskq hub run starts it again; check taskq hub run --check on the hub)", after=5)
    if s.get("quick_err"):
        add(alert_id("quick", M.store()), f"{L(M.store())}: transfers for {', '.join(L(n) for n in M.MACHINES if M.machine(n).get('quick_tunnel'))} "
            f"go over its temporary tunnel, which is not ready: {s['quick_err']}", after=30)
    if s.get("front_err"):
        add(alert_id("web", M.hub()), "The front proxy addresses in the machine table (ui_proxy) could not be handed to the hub's file "
            f"server, so the hub API and web console still answer to the ones it had: {s['front_err']}")
    # --- hub queue (on the hub) ---
    hub = M.hub()
    ctq = s.get("taskq", {}).get(hub)
    for name, why in (s.get("collect") or {}).items():
        add(alert_id("collect", name), f"Collecting job status on {L(name)} failed: {why}", after=30)
    if hub in s.get("taskq", {}) and ctq is None:
        add(alert_id("taskq", hub), f"{L(hub)} cannot read the hub queue ({taskq.tasks_path()}){(': ' + s['why']['taskq']) if s.get('why', {}).get('taskq') else ''}")
    elif ctq and not ctq.get("enabled"):
        sw = switches.queue_off()
        off = (f"taskq queue off: {switches.why(sw)}; taskq queue --clear turns it back on" if sw else
               "its queue switch in the hub database is off")
        add(alert_id("tqoff", hub), f"The hub queue on {L(hub)} is off ({off}); no tasks are sent to executors", after=60)
    # --- pueue ---
    for name in M.pueue_hosts():
        if not s["ok"].get(name):
            continue
        d = s["pueue"].get(name) or {"error": "no result"}
        if "error" in d:
            hub = name == M.hub()
            add(alert_id("pueued", name), f"pueue on {L(name)} is not responding: {d['error'][:120]}"
                + (" (taskq hub run starts it again; check taskq hub run --check on the hub)" if hub else ""), after=5 if hub else 0)
            continue
        own = set(M.groups(name))  # groups the machine table gives this machine; others belong to someone else's work on a shared pueue
        d = dict(d, tasks=[t for t in d["tasks"] if t["group"] in own])
        ident = {t["id"]: C.identify(name, t, s.get("records") or []) for t in d["tasks"]}
        newer = {}
        for i, r in ident.items():
            if r:
                newer[r["step"], r["key"]] = max(i, newer.get((r["step"], r["key"]), i))
        for t in d["tasks"]:
            r = ident[t["id"]]
            tname = t["label"] or f"#{t['id']}"
            st = t["status"]
            step = (r or {}).get("step") or tname.split(":", 1)[0]
            if st in proto.PUEUE_LIVE or st == "Success" or step in proto.RELAY_OWNED:
                continue
            if stopped(t) and tname.startswith(proto.WORKER_LABEL):  # worker stopped at hours end or to yield a card; worker errors are reported by relay as site:<machine>:worker
                continue
            end = C.local_time(t["end"])
            if end and now - end > timedelta(hours=24):
                continue
            if r and newer[r["step"], r["key"]] > t["id"]:  # the same step and key queued again later (re-queued after a failure): only the newest counts
                continue
            add(alert_id("pueue", name, t["id"], str(t["end"])), f"{L(name)} task {t['id']} {tname} {st}",
                level="info" if stopped(t) else "normal", kind="event", data=dict(label=tname, status=st, step=step))

    # --- disk, GPU log, reboot ---
    for name, pr in s["probe"].items():
        m = M.machine(name)
        if m["disk"] and pr.get("DISK", "").strip().isdigit():
            free, warn, urgent = int(pr["DISK"]) / 1e9, m["disk"][1], m["disk"][2]
            if free < warn:
                add(alert_id("disk", name), f"{L(name)} {m['disk'][0]} has only {free:.0f} GB left", level="urgent" if urgent and free < urgent else "normal",
                    data=dict(path=m["disk"][0], free_gb=free))
        g = (s.get("gpulog") or {}).get(name)
        if m["gpu_log"] and g:
            try:
                age = datetime.fromtimestamp(g["at"]) - datetime.strptime(g["last"], "%Y-%m-%d %H:%M:%S")
            except (ValueError, TypeError):
                age = None
            if age is None or age > timedelta(minutes=10):
                add(alert_id("gpulog", name), f"GPU usage logging on {L(name)} stopped (last row {g['last'] or 'none'})")
        boot, _, line = pr.get("BOOT", "").partition("|")
        try:
            t = datetime.strptime(boot, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
        if now - t < timedelta(hours=24):
            add(alert_id("boot", name, boot), f"{L(name)} rebooted at {t:%m-%d %H:%M}: {line[20:] or 'no boot record (on_boot.sh did not run?)'}",
                kind="event", data=dict(time=boot))
    for name, v in (s.get("notices") or {}).items():
        add(alert_id("notice", name), v["text"], data=dict(name=name, push=True) if v["push"] else dict(name=name))
    for pid, text in (s.get("loop_alerts") or {}).items():
        add(pid, text)
    return P


# ---------------- push and state ----------------
RANK = {"info": 0, "normal": 1, "urgent": 2}  # problem levels, least to most severe
LEVEL = {v: k for k, v in RANK.items()}


def cause_line(ids, cur):
    """One push line for problems with the same cause: the worst, oldest one's wording, and how many more share it."""
    ids = sorted(ids, key=lambda k: (-RANK.get(cur[k]["level"], 1), cur[k]["first"], k))
    text = PL.problem(ids[0], cur[ids[0]])
    return text if len(ids) == 1 else f"{text} (+{len(ids) - 1} more with the same cause; taskq problems lists them)"


def update(P, now, db, dry=False):
    """Compare with the last state and push what became active, one line per cause (proto.ALERT_RULES; plain.py wording; one
    message per pass). A cause already pushed is pushed again only when its active problems double or get worse; a pass
    without any of them ends it (a state problem back within PROBLEM_KEEP is still not pushed again). In quiet hours only urgent
    ones are pushed; the rest go with a pass when they end. Both waits are recorded as due times (hubstate.later)."""
    old = NT.problems(db)[0] if db else {}
    stamp = now.strftime("%Y-%m-%d %H:%M")
    keep = (now - timedelta(seconds=proto.PROBLEM_KEEP)).strftime("%Y-%m-%d %H:%M")
    gone = {k: v for k, v in (NT.D.get_meta(db, "gone_problems", {}) if db else {}).items() if v.get("gone", "") >= keep}
    causes = NT.D.get_meta(db, "notified_causes", {}) if db else {}
    log, cur, groups = [], {}, {}
    for pid, p in P.items():
        o = old.get(pid) or gone.get(pid) or {}  # a state problem gone for a while (flapping) keeps when it started and whether it was pushed
        p["first"] = o.get("first", stamp)
        p["notified"] = o.get("notified", False) and RANK.get(p["level"], 1) <= RANK.get(o.get("level"), 1)  # worse than when pushed: push again
        first = datetime.strptime(p["first"], "%Y-%m-%d %H:%M")
        p["active"] = (now - first).total_seconds() / 60 >= p["after"]
        if not p["active"]:
            HS.later((first + timedelta(minutes=p["after"])).timestamp(), f"problem {pid}")
        p["cause"] = proto.alert_cause(pid, p.get("data"))
        p["push"] = proto.alert_push(pid, p.get("data")) and p["level"] != "info"
        if p["active"] and p["push"]:
            groups.setdefault(p["cause"], []).append(pid)
        if pid not in old:
            log.append(f"new problem {pid}: {p['msg']}")
        cur[pid] = p
    for pid, p in cur.items():
        p["members"] = len(groups.get(p["cause"], ())) or 1
    for pid in old:
        if pid not in cur:
            log.append(f"gone {pid}")
    causes, msgs = {c: v for c, v in causes.items() if c in groups}, []
    for c, ids in sorted(groups.items()):
        fresh = [k for k in ids if not cur[k]["notified"]]
        if not fresh:
            continue
        if quiet(now) and not any(cur[k]["level"] == "urgent" for k in fresh):
            HS.later(quiet_end(now).timestamp(), "quiet hours end")
            continue
        lvl = max(RANK.get(cur[k]["level"], 1) for k in ids)
        prev = causes.get(c)
        if prev is None or len(ids) >= 2 * prev.get("n", 1) or lvl > RANK.get(prev.get("level"), 1):
            msgs.append((c, ids, lvl))
        else:
            for k in fresh:
                cur[k]["notified"] = True  # covered by this cause's earlier push
    sent_ok = True
    if not dry:
        try:
            if msgs:
                urgent = any(lvl == RANK["urgent"] for _, _, lvl in msgs)
                texts = [cause_line(ids, cur) for _, ids, _ in msgs]
                push(texts[0] if len(texts) == 1 else "\n".join("- " + t for t in texts),
                     title=(f"{NAME}: urgent" if urgent else f"{NAME}: needs attention") + (f" ({len(texts)} items)" if len(texts) > 1 else ""),
                     priority="high" if urgent else "default", tags="rotating_light" if urgent else "warning")
                for c, ids, lvl in msgs:
                    for k in ids:
                        cur[k]["notified"] = True
                    causes[c] = dict(n=len(ids), level=LEVEL[lvl])
        except Exception as e:  # noqa: BLE001  push failed: try again next pass
            sent_ok = False
            log.append(f"push failed: {e}")
        if db is not None and NT.D.writable(db):
            NT.save_problems(db, cur, stamp)
            gone = {**{k: v for k, v in gone.items() if k not in cur},
                    **{k: dict(v, gone=stamp) for k, v in old.items() if k not in cur and v.get("kind") == "state"}}
            with NT.D.tx(db):
                NT.D.set_meta(db, "gone_problems", gone)
                NT.D.set_meta(db, "notified_causes", causes)
        import events
        events.lines("health", log, db=db)
    return [cur[k] for _, ids, _ in msgs for k in ids], sent_ok


def progress_snapshot(s, db):
    """Each task's hub queue state, progress, machine and word (taskstate.py, as taskq status shows it) -> the progress table
    (only what changed). Machine: where taskstate puts it, else where its best copy is; progress likewise."""
    import events
    import overview
    tasks = [dict(key=t["key"], state=(t["queue"] or {}).get("state"), progress=t["progress"], site=t["where"] or (t["copy"] or {}).get("source"),
                  data=dict(epochs=(t["copy"] or {}).get("epochs"), total=t["total"], word=t["word"])) for t in overview.build(s)["tasks"]]
    return events.snapshot(db, tasks)


def from_step(v):
    """A stuck report from feed (relay) / advance: message (str), or dict(msg, data[, level]) -> problem."""
    if isinstance(v, dict):
        return problem(v["msg"], level=v.get("level", "normal"), data=v.get("data"), after=v.get("after", 0))  # level="info": only waiting, recorded but not pushed
    return problem(v)


def slowest(steps, n=3):
    """The n slowest parts of a pass (pass_steps: {part: seconds}; feed includes the relay parts listed after it) as text."""
    skip = {"feed"} if any(k.startswith("relay ") for k in steps) else set()
    top = sorted(((v, k) for k, v in steps.items() if k not in skip and isinstance(v, (int, float))), reverse=True)[:n]
    return "; slowest parts: " + ", ".join(f"{k} {v / 60:.0f} min" if v >= 90 else f"{k} {v:.0f} s" for v, k in top) if top else ""


def pass_lock():
    """Take the pass lock (flock on <health dir>/pass.lock, held until this process exits; self migrate takes it too) -> the
    open file; None when another pass holds it (say so)."""
    import fcntl
    os.makedirs(HDIR, exist_ok=True)
    f = open(os.path.join(HDIR, proto.PASS + ".lock"), "a+")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.seek(0)
        pid, t0 = (f.read().split() + ["?", ""])[:2]
        f.close()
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
    g.add_argument("--full", action="store_true", help="reconcile: the same pass, logged as a full one (start of taskq hub run, taskq hub poke --full)")
    g.add_argument("--progress", action="store_true", help="observe only: progress and ETA rows, GPU use, changes not acted on; act on nothing, push nothing")
    g.add_argument("--housekeep", action="store_true", help="daily upkeep: compact the hub database, prune old bundles, queue the store's orphan sweep")
    g.add_argument("-n", "--dry-run", action="store_true", help="what a pass would do now (taskq plan): problems, downstream steps, tasks to send; "
                   "push nothing, change no file")
    a = ap.parse_args(argv)
    if a.dry_run:
        os.environ["TASKQ_DRY"] = "1"
    if LOAD_ERROR is not None:
        load_failed(LOAD_ERROR, dry=a.dry_run)
        return 1
    try:
        return one_pass(a)
    except Exception as e:  # noqa: BLE001  a crash must not end scheduling silently: push it (once per distinct error)
        import traceback
        traceback.print_exc()
        broken(f"A scheduling pass crashed, so nothing was checked, sent or fetched: {type(e).__name__}: {e}"[:600], "crash_error", a.dry_run)
        return 1


def web_front():
    """Hand the hub's ui_proxy (the front proxies that sign people in) to the file service on this machine: its web side
    (sync/web.py) takes people from those addresses only, and is off without any. -> what went wrong, or None."""
    sys.path.insert(0, os.path.join(CORE, "sync"))
    try:
        import tunnel
        import web
        v = M.machine(M.hub()).get("ui_proxy") or ()
        web.record(tunnel.srv_dir(), [v] if isinstance(v, str) else v)
    except Exception as e:  # noqa: BLE001
        return f"{type(e).__name__}: {e}"[:300]
    return None


def mark_live():
    """Record this pass's project as the hub's live one (proto.LIVE): the file service's documents and runs use it."""
    import project
    root = os.environ.get("TASKQ_REPO")
    if not root or not os.path.isfile(os.path.join(root, project.NAME)):
        return
    path = os.path.expanduser(proto.LIVE)
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + ".tmp", "w") as f:
            json.dump(dict(repo=os.path.realpath(root), origin=project.origin(root), t=int(time.time())), f)
        os.replace(path + ".tmp", path)
    except OSError as e:
        print(f"{path} not written: {e}", file=sys.stderr)


def format_refused(dry):
    """The hub state is not in this code's on-disk format (common.format_problem; a new hub, with no database yet, is stamped)
    -> True after saying so: a pass does nothing until taskq self migrate has run (pushed once per message, outside quiet
    hours); taskq plan only notes it and goes on."""
    fresh = not os.path.exists(NT.D.path())
    why = None if dry and fresh else C.format_problem(fresh=fresh)  # a plan on a new hub: its first pass stamps it
    if not why:
        return False
    if dry:
        print(f"note: {why}; this plan reads state in another format", file=sys.stderr)
        return False
    msg = f"Scheduling stopped: {why}. Nothing is checked, sent or fetched until then."
    print(msg, file=sys.stderr)
    if not quiet(datetime.now()) and C.changed("format_refused", msg):
        try:
            push(msg, priority="high", tags="warning")
        except Exception as e:  # noqa: BLE001  not pushed: try again next pass
            print(f"push failed: {e}", file=sys.stderr)
            C.changed("format_refused", None)
    return True


def running(s):
    """How many tasks of the hub queue run somewhere (claimed): the hub loop's progress timer runs while there are any."""
    return sum(t.get("state") == proto.S_CLAIMED for t in ((s.get("taskq") or {}).get(taskq.queue_host()) or {}).get("tasks", []))


def loop_alerts():
    """What the hub loop noticed but only a pass reports (hub-run.json loop.alerts): {problem id: text}."""
    try:
        with open(cfg.state(proto.HUB_RUN + ".json")) as f:
            return (json.load(f).get("loop") or {}).get("alerts") or {}
    except (OSError, ValueError, AttributeError):
        return {}


def housekeep(db):
    """The daily upkeep pass: compact the hub database, prune old bundles on the hub, queue the store's orphan sweep as a hub IO
    job (taskq internal sweep; a pass never waits for it) -> messages."""
    import events
    import relay
    import refill
    import shlex
    out = []
    try:
        n = NT.D.compact(db)
        if n:
            out.append(f"compacted {NT.D.path()}: {n / 1e6:.0f} MB of free pages given back")
    except Exception as e:  # noqa: BLE001  locked by a reader right now: next time
        out.append(f"database not compacted: {e}")
    try:
        relay.prune_bundles(relay.wanted_bundle()[0])
    except Exception as e:  # noqa: BLE001
        out.append(f"failed to clean up old bundles on the hub: {e}")
    if M.store() in M.executors():
        lab = relay.label("relay_sweep", M.store())
        cmd = f"python3 {shlex.quote(cfg.local('queue', 'relay.py'))} sweep"
        try:
            tid = refill.add(M.hub(), lab, "relay_sweep", M.store(), f"{proto.IO_GROUP} -p --label {shlex.quote(lab)} -- " + shlex.quote(cmd),
                             to=M.store(), group=proto.IO_GROUP)
            out.append(f"queued the store's orphan sweep ({M.hub()} task {tid})")
        except Exception as e:  # noqa: BLE001
            out.append(f"could not queue the store's orphan sweep: {e}")
    events.lines("health", out, db=db)
    return out


def progress(a, db):
    """The progress pass (observation only, while tasks run): progress and ETA rows, GPU use and GPU usage logs, executors that
    run tasks read again; a change found there that no pass acted on wakes the hub (relay.observe). Acts on nothing, pushes nothing."""
    import relay
    s = gather(observe=True)
    msgs = relay.observe(s)
    if db is not None and NT.D.writable(db):
        progress_snapshot(s, db)
        with NT.D.tx(db):
            NT.D.set_meta(db, "gpulog", s.get("gpulog") or {})
    print("\n".join(msgs) or "no change missed")
    return 0


def one_pass(a):
    t0 = time.time()
    steps, lap0 = {}, [t0]

    def lap(name):
        t = time.time()
        steps[name] = round(t - lap0[0], 1)
        lap0[0] = t
    HS.new_pass()
    lock = None if a.dry_run else pass_lock()  # held until this returns: passes never overlap (taskq hub run, self migrate)
    if not a.dry_run and lock is None:
        return proto.EXIT["pass_busy"]
    if format_refused(a.dry_run):  # before anything opens the database (a real pass's first open migrates its schema)
        return 1
    import events
    db = NT.open_db(write=not a.dry_run)
    if not a.dry_run and db is not None and NT.D.writable(db):
        NT.D.set_meta(db, "load_error", None)
        try:
            events.flush(db)
        except Exception as e:  # noqa: BLE001
            print(f"event spool not imported into the database: {e}", file=sys.stderr)
        try:
            switches.prune()
        except Exception as e:  # noqa: BLE001
            print(f"expired switches not removed: {e}", file=sys.stderr)
    if a.housekeep:
        print("\n".join(housekeep(db)) or "nothing to do")
        return 0
    if a.progress:
        return progress(a, db)
    lap("open")
    code_stuck = {}
    if not a.dry_run:  # the store's bundle before anything runs in it (feed.update_code)
        try:
            import feed
            code_stuck = feed.update_code()
        except Exception as e:  # noqa: BLE001
            code_stuck = {"feed:error": f"queue/feed.py failed: {type(e).__name__}: {e}"[:300]}
    lap("code")
    s = gather()
    s["gpulog"] = NT.D.get_meta(db, "gpulog", {}) if db is not None else {}  # as the last progress pass saw them
    s["loop_alerts"] = loop_alerts()
    if not a.dry_run:
        s["records"] = C.update_records(lambda recs: C.sync_records(s["pueue"], recs))
        s["front_err"] = web_front()
    lap("gather")
    P = check(s)
    try:
        revived, still = revive(s, pueue_seen(s, dry=a.dry_run), dry=a.dry_run)
    except Exception as e:  # noqa: BLE001
        revived, still = [], {}
        P[alert_id("revive", "error")] = problem(f"automatic pueued recovery failed: {type(e).__name__}: {e}"[:300])
    for line in revived:
        name = next((n for n in M.pueue_hosts() if line.startswith(L(n) + " ")), None)
        if name and "recovered automatically" in line:
            P.pop(alert_id("pueued", name), None)
    for name, why in still.items():
        pid = alert_id("pueued", name)
        if pid in P:
            P[pid] = dict(P[pid], msg=f"{P[pid]['msg']}; {why}")
    try:
        back, still_a = revive_agents(s, dry=a.dry_run)
    except Exception as e:  # noqa: BLE001
        back, still_a = [], {}
        P[alert_id("revive", "error")] = problem(f"automatic agent restart failed: {type(e).__name__}: {e}"[:300])
    revived = list(revived) + back
    for line in back:
        name = next((n for n in (s.get("agents") or {}) if line.startswith(L(n) + " ")), None)
        if name and "started again automatically" in line:
            P.pop(alert_id("agent", name), None)
    for name, why in still_a.items():
        pid = alert_id("agent", name)
        if pid in P:
            P[pid] = dict(P[pid], msg=f"{P[pid]['msg']}; {why}")
    lap("revive")
    # An error in these steps (including an import error) must not stop the pass itself (alerts and the ledger depend on it):
    # report it and carry on.
    events, stuck, after = list(revived), {}, []
    try:  # queue downstream steps first, so what this pass queues is sent in it
        import advance  # queue/advance.py: queue the next step per experiment table
        done, stuck2 = advance.run(s, dry=a.dry_run, say=after)
        done = done + advance.sync(dry=a.dry_run, say=after)
        if done and not a.dry_run:
            try:
                s["taskq"][M.hub()] = taskq.local_status()
            except taskq.DiskError as e:
                s["taskq"][M.hub()], s["why"]["taskq"] = None, str(e)
    except Exception as e:  # noqa: BLE001
        done, stuck2 = [], {"advance:error": f"queue/advance.py failed: {type(e).__name__}: {e}"[:300]}
    lap("advance")
    intent_lines = []
    try:
        import intents  # queue/intents.py: taskq rm / move / now / after under way
        intent_lines, edited, st = intents.run(s, dry=a.dry_run)
        stuck2.update(st)
        if edited:
            s["taskq"][M.hub()] = taskq.local_status()
    except Exception as e:  # noqa: BLE001
        stuck2[alert_id("intent", "error")] = f"queue/intents.py failed: {type(e).__name__}: {e}"[:300]
    lap("intents")
    relay_t = {}
    try:
        import feed  # queue/feed.py: the only way tasks are sent, hands over to relay.py
        ev, st = feed.run_all(s, dry=a.dry_run, times=relay_t)
        events.extend(ev)
        stuck.update(st)
    except Exception as e:  # noqa: BLE001
        stuck["feed:error"] = f"queue/feed.py failed: {type(e).__name__}: {e}"[:300]
    lap("feed")
    try:
        stuck2.update(intents.run(s, dry=a.dry_run, kinds=("rm",))[2])
    except Exception as e:  # noqa: BLE001
        stuck2[alert_id("intent", "error")] = f"queue/intents.py failed: {type(e).__name__}: {e}"[:300]
    steps.update({f"relay {k}": v for k, v in relay_t.items()})
    for pid, v in {**code_stuck, **stuck, **stuck2}.items():
        P[pid] = from_step(v)
    took = NT.D.get_meta(db, "pass_took") if db is not None else None
    if isinstance(took, (int, float)) and took > proto.PASS_SLOW:
        P[alert_id("health", "slow")] = problem(f"the last pass took {took / 60:.0f} min; events waited behind it"
                                                + slowest(NT.D.get_meta(db, "pass_steps") or {}), data=dict(took=took))
    if not a.dry_run and (db is None or not NT.D.writable(db)):
        P[alert_id("db", M.hub())] = problem(f"cannot write the hub database {NT.D.path()} (on a network disk, or created by a newer "
                                             "taskq): every pass will push these problems again", level="urgent")
    update(P, s["now"], db, dry=a.dry_run)
    lap("push")
    if not a.dry_run and db is not None and NT.D.writable(db):
        try:
            progress_snapshot(s, db)
        except Exception as e:  # noqa: BLE001
            print(f"progress snapshot not recorded: {type(e).__name__}: {e}", file=sys.stderr)
        try:
            with NT.D.tx(db):
                NT.D.set_meta(db, "pass_took", round(time.time() - t0))
                NT.D.set_meta(db, "pass_steps", steps)
                NT.D.set_meta(db, "pass_due", HS.due())
                NT.D.set_meta(db, "pass_running", running(s))
                NT.D.set_meta(db, "crash_error", None)
        except Exception as e:  # noqa: BLE001  locked by a reader right now: next pass
            print(f"pass time not recorded: {e}", file=sys.stderr)
    if not a.dry_run:
        mark_live()
    if a.dry_run:
        probs = []
        for pid, p in sorted(P.items()):
            wait = f" / reported after {p['after']} min" if p["after"] else ""
            probs.append(f"[{p['level']}/{p['kind']}{wait}] {pid}\n    {p['msg']}")
        due = HS.due()
        parts = [(f"problems ({len(probs)})", probs or ["none"]), ("downstream steps (advance)", after or ["nothing to queue"]),
                 ("operations under way (taskq intents)", intent_lines or ["nothing to do"]),
                 ("send tasks, top up workers (feed -> relay)", events or ["nothing"]),
                 ("next pass due", [f"{datetime.fromtimestamp(due[0]):%m-%d %H:%M}: {due[1]}" if due else "only when something changes"])]
        print("\n\n".join(f"== {t}\n" + "\n".join(lines) for t, lines in parts))
    return 0


if __name__ == "__main__":
    sys.exit(main())

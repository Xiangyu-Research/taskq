"""Plain wording for phone pushes: task key or hub job label -> experiment name; health problem -> what happened and what it affects.
Used by health.py (problem pushes) and overview.py; the detailed descriptions stay in health.py's problem list.
"""
import os
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg  # noqa: E402
import proto  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import experiments as E  # noqa: E402

# Display names of core steps; experiment-table steps use their label, else their name
STEPS = {"train": "training", "archive": "archive", "relay_fetch": "fetch results", "relay_stage": "stage data", "relay_archive": "archive",
         proto.ENV_BUILD: "build env"}
QUIET = ["train", "archive"]  # core intermediate steps: not listed in progress reports (table steps set quiet)
PLAN_TITLES = None  # plugin function: () -> {analysis id: title}
cfg.extend(globals(), "labels")
_tasks = _plan = _steps = _model = None


def table_steps():
    """Steps in the experiment table (per task, per experiment, final) -> {name: definition}."""
    global _steps
    if _steps is None:
        exps, final = E.load()
        _steps = {}
        for st in [x for e in exps for x in e["after"] + e["group_after"]] + final:
            _steps.setdefault(st["name"], st)
    return _steps


def _table_step(step):
    try:
        return table_steps().get(step) or {}
    except Exception:  # noqa: BLE001
        return {}


def step_name(step):
    """Step name -> display name (core STEPS, else the table step's label, else the name itself)."""
    return STEPS.get(step) or _table_step(step).get("label") or step


def quiet(step):
    return step in QUIET or bool(_table_step(step).get("quiet"))


def known_step(step):
    try:
        return step in STEPS or step in table_steps()
    except Exception:  # noqa: BLE001
        return step in STEPS


def final_step(step):
    try:
        return any(st["name"] == step for st in E.load()[1])
    except Exception:  # noqa: BLE001
        return False


def usual_model():
    """Most common model in the experiment table (left out of experiment names); None when the table is unreadable or has no model."""
    global _model
    if _model is None:
        try:
            n = Counter(e["model"] for e in E.load()[0] if e.get("model"))
        except Exception:  # noqa: BLE001
            n = Counter()
        _model = [n.most_common(1)[0][0] if n else None]
    return _model[0]


def exp_name(e):
    m = e.get("model")
    return f"{e['exp']} {e['label']}" + (f" {m}" if m and m != usual_model() else "")


def key_name(key):
    """Task key -> experiment name + short name (e.g. "exp1 s0"); keys not in the experiment table are returned as is."""
    global _tasks
    try:
        if _tasks is None:
            _tasks = E.tasks()
        t = _tasks[key]
        return " ".join(x for x in (exp_name(E.experiment(t["exp"])), E.short(t)) if x)
    except Exception:  # noqa: BLE001
        return key


def plan_items():
    """Analysis id -> title (plugin labels.py PLAN_TITLES; no plugin -> {})."""
    return dict(PLAN_TITLES() or {}) if PLAN_TITLES else {}


def plan_of(who):
    """The part after the label is <id> or <id>_... and the id has a title -> "id title"; otherwise None."""
    global _plan
    if _plan is None:
        _plan = plan_items()
    k = who if who in _plan else max((k for k in _plan if who.startswith(k + "_")), key=len, default=None)
    return f"{k} {_plan[k]}" if k else None


def label(lab):
    """Hub job label (<step>:<task name>) -> (experiment name, what was done, task short name (E.short, e.g. "f1") or None); intermediate step -> None.
    A final step of the experiment table (no second half) -> ("All experiments", step, None); an analysis with a title
    -> ("Analysis", "id title", None); other one-off tasks -> ("Other", label, None)."""
    step, _, who = lab.partition(":")
    if not who:
        return ("All experiments", step_name(step), None) if final_step(step) else ("Other", lab, None)
    if quiet(step):
        return None
    if not known_step(step):
        what = plan_of(who)
        return ("Analysis", what, None) if what else ("Other", lab, None)
    e, t = E.parse_label(who)
    if not e:
        return ("Other", lab, None)
    return exp_name(e), step_name(step), (E.short(t) or None) if t else None


def _who(key):
    if "/" in key:
        return key_name(key)
    e = E.experiment(key)
    return exp_name(e) if e else ("all experiments" if key == "all" else key)


def problem(pid, p):
    """Health problem id -> push wording (what happened + effect). Structured facts (counts, progress, ...) come from p["data"]
    (set by health.py and relay.py); when data is missing or unmatched, fall back to p["msg"]."""
    msg, part, d = p["msg"], pid.split(":"), p.get("data") or {}
    kind = part[0]
    try:
        if kind == "down":
            return f"Cannot read the status of {M.label(part[1])}: the network is down or its storage is stuck, so it is unknown whether its jobs are still running"
        if kind == "unread" and "n" in d:
            return f"{d['n']} tasks on {M.label(part[1])} have unreadable files (its storage is probably stuck); they are not sent out for now, the rest continue"
        if kind == "tqblocked":
            key = d.get("key") or pid[len("tqblocked:"):]
            return f"{key_name(key)}: every executor it can go to was tried and could not run it (skipped), so it will not start on its own"
        if kind == "tqroom":
            key = d.get("key") or pid[len("tqroom:"):]
            return f"{key_name(key)}: no executor it can go to has enough disk space, so it will not start until space is freed"
        if kind == "taskq":
            return f"Cannot read the task queue on {M.label(part[1])}, so its jobs are unknown"
        if kind == "collect":
            return f"Collecting job status on {M.label(part[1])} failed; results are unknown this pass and no task is released"
        if kind == "disk":
            what = f"{M.label(part[1])} {d['path']} has only {d['free_gb']:.0f} GB left"
            return f"{what}; if the disk fills, jobs and archiving fail"
        if kind == "gpulog":
            return f"GPU usage logging on {M.label(part[1])} stopped (does not affect jobs)"
        if kind == "boot":
            return (f"{M.label(part[1])} rebooted at {(d.get('time') or pid.split(':', 2)[2])[5:16]}"
                    + (proto.REBOOT_RESIDENT if part[1] in M.MACHINES and M.resident(part[1]) else ""))
        if kind == "advance" and part[1] == "error":
            return "The automatic scheduler failed: finished tasks will not queue their downstream steps"
        if kind == "site":  # executor (relay.py): site:<machine>:<sub>[:<key>]
            site, sub, key = M.label(part[1]), part[2], ":".join(part[3:])
            if sub == "down":
                return f"Cannot read {site}, so it is unknown whether the jobs assigned to it are still running"
            if sub == "env":
                return (f"Envs on {site} are not ready ({', '.join(f'{k}: {v}' for k, v in (d.get('envs') or {}).items())}), so tasks using "
                        f"them are not sent there; build them with taskq site env {part[1]}")
            if sub == "worker" and key:
                return f"The {key.upper()} worker on {site} failed and stopped; no one runs {key.upper()} tasks there, check the log and restart it"
            if sub == "worker":
                return f"A worker on {site} failed and stopped; its GPUs will idle, check the log and restart it"
            if sub == "drained":
                return f"{site} was drained automatically after several different tasks failed there; check it, then taskq drain {part[1]} --clear"
            if sub == "stagelock" and "hours" in d:
                return f"One transfer to {site} has held its staging lock for {d['hours']} h. Other input transfers wait. See Transfers for channel activity."
            if sub == "jobs" and "why" in d:
                return f"Worker jobs on {site} keep being cancelled before they start (the last one {d['why']})"
            if sub == "cut" and d.get("limit"):
                return (f"{key_name(key)} was stopped: its run on {site} cannot finish within the job time limit and has no checkpoint, so it "
                        f"would restart from zero; make it fit, then taskq resume {key}")
            if sub == "cut" and "n" in d:
                return (f"{key_name(key)} was stopped after its runs on {site} were cut {d['n']} times by their worker job ending; "
                        f"find out why, then taskq resume {key}")
            if sub == "fail" and d.get("state") == proto.S_FAILED:
                return (f"{key_name(key)} failed on {site}" + (f" ({d['why'][:120]})" if d.get("why") else "")
                        + (f" after {d['retries']} automatic retries" if d.get("retries") else "") + "; fix the cause, then retry or move it")
            if sub == "fail" and "progress" in d:
                return f"No training started for {key_name(key)} on {site}"
            if sub == "orphan" and "unknown" in d:
                if d["unknown"]:
                    return f"There is an unrecognized task in the {site} queue"
                return f"{site} is running {key_name(key)}, but the hub queue has not assigned it there; it may be training twice"
        if kind == "relayadd":
            what = dict(relay_stage="stage data", relay_fetch="fetch", relay_archive="archive").get(d.get("step"), "next step")
            return f"Could not queue the {what} for {key_name(d.get('key', ''))} on {M.label(M.hub())}; {M.label(part[1])} will wait, the next pass retries"
        if kind == "topup":
            return f"Submitting more jobs to {M.label(part[1])} failed; its queue will slowly drain"
        if kind == "advance":
            return f"{_who(':'.join(part[2:]))} {step_name(part[1])} failed and stopped; this result will be delayed"
    except Exception:  # noqa: BLE001
        pass
    return msg

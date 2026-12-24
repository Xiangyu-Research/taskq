"""Plain wording for phone pushes: task key or hub job label -> experiment name; health problem -> what happened and what it affects.
Used by health.py (problem pushes) and overview.py; the detailed descriptions stay in health.py's problem list.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of the scheduling code
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg  # noqa: E402
import proto  # noqa: E402
from relay_flow import FETCH, STAGE  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402

# Display names of core steps; experiment-table steps use their label, else their name
STEPS = {"train": "training", FETCH.step: "fetch results", STAGE.step: "stage data",
         proto.ENV_BUILD: "build env"}
QUIET = ["train"]  # core intermediate steps: not listed in progress reports (table steps set quiet)
PLAN_TITLES = cfg.plan_titles()
_plan = None


def step_name(step):
    return STEPS.get(step, step)


def key_name(key):
    return plan_of(key) or key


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
    step, sep, who = lab.partition(":")
    if sep and step in QUIET:
        return None
    if sep and step in STEPS:
        return key_name(who), step_name(step), None
    if sep and (title := plan_of(who)):
        return "Analysis", title, None
    return "Other", lab, None


def problem(pid, p):
    """Health problem id -> push wording (what happened + effect). Structured facts (counts, progress, ...) come from p["data"]
    (set by health.py and relay.py); when data is missing or unmatched, fall back to p["msg"]."""
    msg, part, d = p["msg"], pid.split(":"), p.get("data") or {}
    kind = part[0]
    try:
        if kind == "down":
            return f"Cannot read the status of {M.label(part[1])} ({d.get('reason') or 'health probe unavailable'}). Job status is unknown"
        if kind == "unread" and "n" in d:
            return f"{d['n']} tasks on {M.label(part[1])} have unreadable files (its storage is probably stuck); they are not sent out for now, the rest continue"
        if kind == "tqblocked":
            key = d.get("key") or pid[len("tqblocked:"):]
            return f"{key_name(key)}: every eligible executor skipped it"
        if kind == "tqroom":
            key = d.get("key") or pid[len("tqroom:"):]
            return f"{key_name(key)}: no eligible executor has enough disk space"
        if kind == "taskq":
            return f"Cannot read the task queue on {M.label(part[1])}, so its jobs are unknown"
        if kind == "collect":
            return f"Collecting job status on {M.label(part[1])} failed; results are unknown this pass and no task is released"
        if kind == "disk":
            what = f"{M.label(part[1])} {d['path']} has only {d['free_gb']:.0f} GB left"
            return f"{what}; if the disk fills, jobs and backups fail"
        if kind == "gpulog":
            return f"GPU usage logging on {M.label(part[1])} stopped (does not affect jobs)"
        if kind == "advance" and part[1] == "error":
            return "The automatic scheduler failed: finished tasks will not queue their downstream steps"
        if kind == "site":  # executor (relay.py): site:<machine>:<sub>[:<key>]
            site, sub, key = M.label(part[1]), part[2], ":".join(part[3:])
            if sub == "down":
                reason = d.get("reason") or "status unavailable"
                return f"Cannot read {site} ({reason}). Progress of assigned tasks is unknown"
            if sub == "env":
                if {proto.ENV_STATE["invalid"], proto.ENV_STATE["unobserved"]}.intersection((d.get("envs") or {}).values()):
                    return p["msg"]
                return (f"Envs on {site} are not ready ({', '.join(f'{k}: {v}' for k, v in (d.get('envs') or {}).items())}), so tasks using "
                        f"them are not sent there; build them with taskq site env {part[1]} --build")
            if sub == "worker" and key:
                return f"The {key.upper()} worker on {site} failed and stopped; no one runs {key.upper()} tasks there, check the log and restart it"
            if sub == "worker":
                return f"A worker on {site} failed and stopped; its GPUs will idle, check the log and restart it"
            if sub == "stopping":
                return (f"Worker {key} on {site} cannot confirm that a stopped task's training has exited (likely stuck in I/O); it keeps "
                        f"the slot and the claim until it does. To give up, kill that worker with SIGKILL; its claims then expire and run again")
            if sub == "held":
                return (f"Worker {key} on {site} stays on its old code and claims nothing new: the new code fails its checks there. It "
                        f"finishes its running tasks and then ends; check the new bundle (taskq problems, its worker log) before more workers start on it")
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
            what = {STAGE.step: "stage data", FETCH.step: "fetch"}.get(d.get("step"), "next step")
            return f"Could not queue the {what} for {key_name(d.get('key', ''))} on {M.label(M.hub())}; {M.label(part[1])} will wait, the next pass retries"
        if kind == "topup":
            return f"Submitting more jobs to {M.label(part[1])} failed; its queue will slowly drain"
        if kind == "advance":
            return f"{key_name(':'.join(part[2:]))} {step_name(part[1])} failed and stopped; this result will be delayed"
    except Exception:  # noqa: BLE001
        pass
    return msg

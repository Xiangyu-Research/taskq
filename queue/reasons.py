"""Render placement facts as English only at CLI, log and alert boundaries."""

_MESSAGES = {
    "no_spec": "the task specification is unavailable",
    "no_executors": "no executors configured",
    "targets": "configured targets could not be resolved",
    "unknown_site": "no such executor",
    "no_device": "the task names no device (gpu or cpu)",
    "no_worker": "no {device} worker",
    "managed_base": "env {env} needs a managed base {base}",
    "env_absent": "env {env} not configured",
    "env_not_ready": "env {env} not ready",
    "env_failed": "env {env} failed to build here: {state}",
    "env_state": "env {env}: {state}",
    "base_not_ready": "env {env} needs base {base} ready here",
    "env_start": "env {env} not built here yet, building it (taskq jobs)",
    "env_building": "env {env} being built here (taskq jobs)",
    "drained": "matching {device} workers drained ({detail})",
    "refused": "its queue refused this spec with the bundle {bundle} ({detail}); waits for its next bundle",
    "claims_refused": "its queue refuses claims (on-disk format not this code's: taskq self migrate there)",
    "unreadable_rows": "its queue has {rows} unreadable rows",
    "full": "full: {occupied}/{limit} {device} ready slots taken",
    "staging": "waiting for the input transfer of {key} to {site} on this disk before reserving more space",
    "displacing": "displacing {key} on {site}: its {device} ready slot is used once that less urgent copy is withdrawn",
    "unconfirmed": "waiting until {key} on {site} is known not to be writing to this disk (missing: {missing})",
    "space": "no room (after {input_gb:.0f} GB input and {out_gb:.0f} GB output, {left_gb:.0f} GB left, need to keep {keep_gb:.0f} GB)",
    "moved": "moved to {site}, which cannot take it",
    "no_match": "no executor has {device} workers",
    "skipped": "skipped",
    "inventory": "cannot inventory workspace: {detail}",
    "unavailable": "unavailable this pass (unreachable or off)",
    "error": "{detail}",
    "copy": "waiting for the previous copy to be fetched or removed",
    "store_unknown": "cannot verify results on the store",
    "store_done": "its results are already complete on the store",
    "planned": "planned for {site}",
    "not_taken": "the last pass chose {site}, but it has not started there; the next pass decides again",
    "wait_site": "its copy waits for {site} to accept work again ({detail}); the hub continues it by itself",
    "stale_plan": "no current assignment decision (the last one was made at {at})",
    "direct_idle": "moves from {frm} to {site}: {site} can start it sooner (a free {device} worker there)",
    "direct_first": "moves from {frm} to {site}: {site} can start it sooner (nothing more urgent waits there)",
    "workspace": "waiting for {owner} to release the workspace {path}",
    "mount": "waiting for {owner} to release mount {path}",
    "held": "held: {detail}",
    "failed_step": "waiting for {path}, whose step {step} failed ({done}/{total} steps done; taskq show {key})",
    "waiting": "waiting for {path} ({done}/{total} steps done)",
    "unqueued": "waiting for {path} ({done}/{total} steps done; none of its steps is in the hub queue)",
    "publishing": "waiting for {path} ({done}/{total} steps done; pending publication or removal of the last executor copy)",
}

_EVIDENCE = dict(hub_jobs="the hub's transfer job list", record="its hub copy record",
                 acceptance="the executor accepting the copy", entry_time="a matching executor entry time",
                 removal="confirmation that its removal finished",
                 rows="every executor queue row readable")


def text(reason):
    if not reason:
        return ""
    code = reason["code"]
    if code == "limits":
        units = {"mem": "MB memory", "gpu_mem": "GB GPU memory"}
        return "; ".join(f"{worker}: {resource} needs {need} {units[resource]}, {'not proven' if have is None else f'only {have}'}"
                         for worker, limits in reason["workers"].items() for resource, need, have in limits)
    if code in ("env_start", "env_building"):
        return _MESSAGES[code].format(env=", ".join(reason["envs"]))
    if code == "dependencies":
        return "; ".join(map(text, reason["items"]))
    if code == "sites":
        return site_text(reason["by_site"])
    if code == "progress":
        return f"progress on {', '.join(reason['sites'])} conflicts with allowed destinations"
    if code == "full" and "limit" not in reason:
        return "full"
    if code == "staging" and "key" not in reason:
        return "waiting for pending input transfers on this disk before reserving more space"
    if code == "unconfirmed":
        return _MESSAGES[code].format_map(dict(reason, missing=_EVIDENCE.get(reason["evidence"], reason["evidence"])))
    if code == "stale_plan":
        import time
        if type(reason.get("at")) not in (int, float):
            return "no current assignment decision"
        return _MESSAGES[code].format(at=time.strftime("%m-%d %H:%M", time.localtime(reason["at"])))
    if code == "wait_site":
        return _MESSAGES[code].format(site=reason["site"], detail=text(reason.get("reason")) or "not accepting work")
    if code == "full_all":
        return full_all(reason)
    if code == "all_skipped":
        return f"every executor it can go to ({', '.join(reason['sites'])}) released and skipped it"
    return _MESSAGES[code].format_map(reason)


def full_all(reason):
    sites = reason["sites"]
    counts = {(used, limit) for _, used, limit in sites}
    if len(counts) == 1:
        used, limit = counts.pop()
        where = f"{'the only executor' if len(sites) == 1 else f'all {len(sites)} executors'} it can go to {'is' if len(sites) == 1 else 'are'} at {used}/{limit}"
    else:
        where = "its executors are full (" + ", ".join(f"{n} {used}/{limit}" for n, used, limit in sites) + ")"
    return f"waiting for a {reason['device']} ready slot: {where}; it is assigned once a copy there is claimed"


def site_text(rows):
    return "; ".join(f"{site}: {text(reason)}" for site, reason in rows)


def summary(decision):
    return text(decision.get("why")) or site_text(decision["by_site"])

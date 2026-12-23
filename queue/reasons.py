"""Render placement facts as English only at CLI, log and alert boundaries."""

_MESSAGES = {
    "no_spec": "the task specification is unavailable",
    "no_executors": "no executors configured",
    "targets": "configured targets could not be resolved",
    "unknown_site": "no such executor",
    "place": "excluded by place",
    "no_worker": "no {device} worker",
    "time": "needs about {hours:g} h plus worker startup time, longer than one job may run on {site} ({limit:g} h)",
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
    "full": "full",
    "staging": "waiting for pending input transfers on this disk before reserving more space",
    "space": "no room (after {input_gb:.0f} GB input and {out_gb:.0f} GB output, {left_gb:.0f} GB left, need to keep {keep_gb:.0f} GB)",
    "moved": "moved to {site}, which cannot take it",
    "no_match": "no executor can take it (its place and {device} workers do not intersect)",
    "skipped": "skipped",
    "inventory": "cannot inventory workspace: {detail}",
    "unavailable": "unavailable this pass (unreachable or off)",
    "error": "{detail}",
    "copy": "waiting for the previous copy to be fetched or removed",
    "store_unknown": "cannot verify results on the store",
    "store_progress": "previous progress on the store",
    "planned": "planned for {site}",
    "workspace": "waiting for {owner} to release the workspace {path}",
    "mount": "waiting for {owner} to release mount {path}",
    "held": "held: {detail}",
    "failed_step": "waiting for {path}, whose step {step} failed ({done}/{total} steps done; taskq show {key})",
    "waiting": "waiting for {path} ({done}/{total} steps done)",
    "unqueued": "waiting for {path} ({done}/{total} steps done; none of its steps is in the hub queue)",
    "publishing": "waiting for {path} ({done}/{total} steps done; pending publication or removal of the last executor copy)",
}


def text(reason):
    if not reason:
        return ""
    code = reason["code"]
    if code == "limits":
        units = {"cpus": "CPUs", "mem": "MB memory", "gpu_mem": "GB GPU memory"}
        return "; ".join(f"{worker}: {resource} needs {need} {units[resource]}, only {have}"
                         for worker, limits in reason["workers"].items() for resource, need, have in limits)
    if code in ("env_start", "env_building"):
        return _MESSAGES[code].format(env=", ".join(reason["envs"]))
    if code == "dependencies":
        return "; ".join(map(text, reason["items"]))
    if code == "sites":
        return site_text(reason["by_site"])
    if code == "progress":
        return f"progress on {', '.join(reason['sites'])} conflicts with allowed destinations"
    if code == "all_skipped":
        return f"every executor it can go to ({', '.join(reason['sites'])}) released and skipped it"
    return _MESSAGES[code].format_map(reason)


def site_text(rows):
    return "; ".join(f"{site}: {text(reason)}" for site, reason in rows)


def summary(decision):
    return text(decision.get("why")) or site_text(decision["by_site"])

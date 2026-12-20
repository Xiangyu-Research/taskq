"""Observed task durations and cumulative completions. No executor probes."""
from calendar import monthrange
from collections import defaultdict
from datetime import timedelta
import os
import re
import statistics

import cfg
import events
import spec

M = cfg.mtab()


def gpu_share(site, device=None, worker=None):
    """GPU allocation per task slot. Older observations may only identify the executor."""
    if device == "cpu":
        return 0
    if not M.is_exec(site):
        return None
    workers = M.workers(site, device)
    matched = [w for w in workers if worker and w["id"] == worker]
    shares = set()
    for w in matched or workers:
        if w["kind"] != "gpu":
            shares.add(0)
        elif M.resident(site):
            shares.add(len(str(w["gpu"]).split(",")) / w["slots"])
        else:
            gres = M.machine(site)["jobs"]["gpu"].get("gres", "gpu:1")
            cards = re.search(r"(?:^|,)gpu(?::[^,:]+)?:(\d+)(?:,|$)", str(gres))
            shares.add((int(cards[1]) if cards else 1) / w["slots"])
    return shares.pop() if len(shares) == 1 else None


def family(sp, step):
    """Use the frozen step or the workspace leaf, independent of dashboard grouping and queue size."""
    p = sp.get("params") or {}
    if p.get("ws"):
        leaf = os.path.basename(p["ws"].rstrip("/"))
        stage = p.get("name") or re.sub(r"\d+", "#", leaf)
        return spec.kind_of(sp), str(p.get("step")), stage, tuple(spec.envs_of(sp)), variant(p.get("label"))
    return spec.kind_of(sp), "", step, (), ""


def variant(label):
    parts = (label or "").split("/")
    return parts[-2] if len(parts) >= 3 and parts[-1].isdecimal() else ""


def legacy_group(label):
    """Old queues used a path as the key. Migrated workspaces can retain it as their label."""
    parts = (label or "").split("/")
    if len(parts) < 2 or not parts[0] or "@" in label:
        return None
    # Repeated numbered jobs can differ in both the project number and the last component.
    stem = re.split(r"\d", parts[0], 1)[0] if parts[-1].isdecimal() else parts[0]
    return (stem, len(parts), parts[-1].isdecimal()) if stem else None


def completed_runs(runs):
    """Combine active intervals across interruptions, excluding waiting time and failed attempts."""
    elapsed = defaultdict(float)
    cut = set()
    for r in runs:
        key = (r["key"], r.get("added"))
        if r.get("failed"):
            elapsed.pop(key, None)
            cut.discard(key)
            continue
        if r["end"] is None:
            continue
        if r["cut"]:
            cut.add(key)
        elapsed[key] += max(0, r["end"] - r["start"])
        if r["done"]:
            duration = elapsed.pop(key)
            if key not in cut and duration:
                yield r, duration
            cut.discard(key)


def timings(tasks, queue, runs):
    """Return stable scheduling groups and typical seconds by group and by executor."""
    specs = {r["key"]: r.get("spec") or {} for r in queue}
    groups = {k: family(specs.get(k, {}), t["step"]) for k, t in tasks.items()}
    samples, broad, old = defaultdict(list), defaultdict(list), defaultdict(list)
    aliases = defaultdict(set)
    for k, group in groups.items():
        p = specs.get(k, {}).get("params") or {}
        if p.get("n") in (1, "1") and (alias := legacy_group(p.get("label"))):
            aliases[group].add(alias)
    kinds = {n: M.kinds(n) for n in M.executors()}
    for r, duration in completed_runs(runs):
        k, site = r["key"], r.get("site")
        sample = (site, duration)
        if k in tasks:
            if tasks[k].get("added") != r.get("added"):
                continue
            group = groups[k]
        elif r.get("family"):
            device, token, stage, env, model = r["family"]
            group = device, token, stage, tuple(env), model
        else:
            if len(kinds.get(site, ())) == 1 and (alias := legacy_group(k)):
                old[kinds[site][0], alias, ""].append(sample)
                if variant(k):
                    old[kinds[site][0], alias, variant(k)].append(sample)
            continue
        samples[group].append(sample)
        broad[group[:3]].append(sample)

    typical, speeds = {}, {}
    for group in set(groups.values()):
        pool = samples[group]
        alias = next(iter(aliases[group])) if len(aliases[group]) == 1 else None
        if len(pool) < 3 and alias:
            pool = pool + old[group[0], alias, group[-1]]
        if len(pool) < 3:
            pool = broad[group[:3]] + old[group[0], alias, ""]
        if not pool:
            continue
        typical[group] = statistics.median(v for _, v in pool)
        by_site = defaultdict(list)
        for site, seconds in pool:
            by_site[site].append(seconds)
        for site, durations in by_site.items():
            if len(durations) >= 3:
                speeds[group, site] = statistics.median(durations)
    return groups, typical, speeds


def periods(now):
    """Rolling windows including the opening balance. Clamp month ends independently."""
    def months_ago(offset):
        year, month = divmod(now.year * 12 + now.month - 1 - offset, 12)
        return now.replace(year=year, month=month + 1, day=min(now.day, monthrange(year, month + 1)[1]))

    def steps(count, delta):
        return [now - i * delta for i in range(count, -1, -1)]

    return dict(hour=steps(60, timedelta(minutes=1)), day=steps(24, timedelta(hours=1)),
                week=steps(7, timedelta(days=1)), month=steps((now - months_ago(1)).days, timedelta(days=1)),
                year=[months_ago(i) for i in range(12, -1, -1)])


def cumulative(db, now):
    """Credit each submission once on completion, including its earlier active intervals across resumes."""
    done, _ = events.outcomes(db, 0)
    completed = {}
    for c in done:
        if c["t"] <= now.timestamp():
            completed.setdefault((c["key"], c["added"]), c["t"])
    seconds = defaultdict(float)
    rates = {n: gpu_share(n) for n in M.executors()}
    missing = set()
    runs, _ = events.runs(db, 0)
    for r in runs:
        key = r["key"], r["added"]
        if key not in completed or r["end"] is None or r["end"] > completed[key]:
            continue
        rate = r.get("gpu_share")
        if rate is None:
            rate = rates.get(r["site"])
        if rate is None or r["cut"]:
            missing.add(key)
        seconds[key] += (r["end"] - r["start"]) * (rate or 0)

    series = periods(now)
    points = {}
    ordered = iter(sorted((t, seconds.get(k, 0)) for k, t in completed.items()))
    item = next(ordered, None)
    count, gpu = 0, 0.0
    for t in sorted({d for dates in series.values() for d in dates}):
        while item and item[0] <= t.timestamp():
            count += 1
            gpu += item[1]
            item = next(ordered, None)
        points[t] = [int(t.timestamp()), count, round(gpu)]
    return {name: [points[t] for t in dates] for name, dates in series.items()}, len(missing | (completed.keys() - seconds.keys()))

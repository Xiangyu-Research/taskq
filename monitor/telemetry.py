"""Bounded minute and hour aggregates for the dashboard, collected on the Hub."""
from bisect import bisect_left
from collections import defaultdict
import json
import math

import cfg
import db as D
import jobs
import proto as P
import switches
from relay_flow import FETCH

M = cfg.mtab()
CURSOR = "telemetry:cursor"
MINUTE, HOUR = "telemetry:m:", "telemetry:h:"


def mean(pairs):
    total = weight = 0
    for value, n in pairs:
        if type(value) in (int, float) and math.isfinite(value) and value >= 0 and type(n) in (int, float) and n > 0:
            total += min(value, 100) * n
            weight += n
    return round(total / weight, 2) if weight else None


def worker_opening(name, controls, at, *, windows=True):
    """{worker name: when it takes new work again as far as pauses and drains go: at when none holds it, the latest end of
    those on it or its executor, None when one has no end}; windows=False leaves out a window's own drain."""
    out = {}
    for w in M.workers(name):
        rows = [r for r in controls if r["name"] in ("pause", "drain") and r["target"] in (name, f"{name}/{w['name']}")
                and (windows or r.get("by") != P.WINDOW_BY)]
        out[w["name"]] = None if any(not r.get("until") for r in rows) else max((r["until"] for r in rows), default=at)
    return out


def enabled_workers(name, controls, at, *, windows=True):
    """Workers accepting new work, including between window changes and the next pass; windows=False: apart from their working
    hours (a window's own drain included), which the caller accounts for itself."""
    opening = worker_opening(name, controls, at, windows=windows)
    return [w for w in M.workers(name) if opening[w["name"]] is not None and opening[w["name"]] <= at
            and (not windows or switches.in_window(w.get("window"), at))]


def worker_reports(site):
    """Use the executor's observation time to check the age of each worker sample."""
    at = site.get("time")
    reports = {}
    usage = site.get("worker_usage")
    if not isinstance(usage, (list, tuple)):
        return reports
    for r in usage:
        if not isinstance(r, dict) or not isinstance(r.get("worker"), (str, int)):
            continue
        sampled = r.get("sampled")
        if type(sampled) in (int, float) and type(at) in (int, float) and sampled < at - P.WORKER_USAGE_FRESH:
            continue
        reports[str(r["worker"])] = r
    return reports


def resident_cards(name, reports, devices, inventory):
    """Keep all physical cards for details, identifying the ones in current capacity.
    A single-card worker reports that card directly. Never spread a multi-card total over separate devices.
    """
    direct = {str(w["gpu"]): reports[w["id"]] for w in M.workers(name, "gpu")
              if w["id"] in reports and "," not in str(w["gpu"])}
    cards = {}
    for i, g in enumerate(inventory):
        if isinstance(g, dict):
            cards[str(g.get("index", i))] = dict(g, index=g.get("index", i))
    for index, r in direct.items():
        g = cards.get(index, dict(index=index))
        values = {k: r["gpu_" + k] for k in ("util", "used", "total") if r.get("gpu_" + k) is not None}
        if values:
            cards[index] = dict(g, **values)
    return [dict(g, enabled=index in devices) for index, g in cards.items()]


def gpu_summary(samples):
    """Use paired memory readings. Never count a missing component as zero."""
    memory = [(s.get("used"), s.get("total")) for s in samples
              if all(type(s.get(k)) in (int, float) and s[k] >= 0 for k in ("used", "total"))]
    return dict(util=mean((s.get("util"), s.get("weight", 1)) for s in samples if s.get("active", True)),
                used=sum(u for u, _ in memory) if memory else None, total=sum(t for _, t in memory) if memory else None)


def usage(name, site, enabled):
    """One set of readings for the machine table, details and historical samples."""
    reports = worker_reports(site)
    tasks = site.get("tasks")
    if isinstance(tasks, dict):
        busy = {str(t["worker"]) for t in tasks.values() if isinstance(t, dict) and t.get("worker")
                and (t.get("state") in (P.S_CLAIMED, P.S_BUSY) or t.get("worker_held"))}
    else:
        busy = {key for key, report in reports.items() if report.get("tasks")}
    if M.resident(name):
        r = site.get("resources") if isinstance(site.get("resources"), dict) else {}
        inventory = r.get("gpus") if isinstance(r.get("gpus"), list) else []
        devices = {card: w["id"] for w in enabled if w["kind"] == "gpu" for card in str(w["gpu"]).split(",")}
        cards = resident_cards(name, reports, devices, inventory)
        # Count each busy device once, even when several tasks share its worker.
        figures = gpu_summary([dict(g, active=devices[str(g["index"])] in busy) for g in cards if g["enabled"]])
        return mean([(r.get("cpu"), 1)]), figures, cards
    jobs = site.get("job_usage") if isinstance(site.get("job_usage"), dict) else {}
    active = {str(j[0]) for j in site["squeue"] if j[2] == "RUNNING"} if site.get("squeue") is not None else reports.keys()
    cpu, gpu = [], []
    for job in active:
        w = reports.get(job, {})
        sample = w if w.get("cpu") is not None or not isinstance(jobs.get(job), dict) else jobs[job]
        cpu.append((sample.get("cpu"), sample.get("cpus") or 1))
        gpu.append(dict(active=job in busy, util=w.get("gpu_util"), used=w.get("gpu_used"), total=w.get("gpu_total"),
                        weight=len(str(w.get("gpus") or "").split(","))))
    return mean(cpu), gpu_summary(gpu), None


def traffic(job, sample, seen):
    """Return the unrecorded suffix of a job's cumulative transfer counters."""
    host = M.backup_host()
    bins = sample.get("traffic_bins") or []
    # An older job only has a final byte counter. Use its last observed time and direction.
    prior = (sample.get("sent") or 0) - sum(b[3] for b in bins)
    if prior > 0 and sample.get("last"):
        receiving = sample.get("receiving")
        bins = [[sample["last"], sample.get("channel") or job.get("to"),
                 job.get("step") == FETCH.step if receiving is None else receiving, prior], *bins]
    for at, channel, receiving, size in bins:
        new = size - min(seen, size)
        seen -= size - new
        if new and channel and channel != host:
            source, dest = (channel, host) if receiving else (host, channel)
            yield at, source, dest, new


def bucket_key(prefix, at):
    width = 60 if prefix == MINUTE else 3600
    return prefix + f"{int(at // width) * width:012d}"


def record(db, now, sites, hub_jobs, directory):
    """One writer. Save the counters and their cursors together, including short jobs between passes."""
    previous = D.get_meta(db, CURSOR, {})
    cursor = dict(sites=dict(previous.get("sites", {})), jobs={}, since=previous.get("since", now))
    updates = defaultdict(list)
    controls = switches.rows(now, db=db)
    for name, site in sites.items():
        at = site["time"]
        if not M.is_exec(name) or at <= cursor["sites"].get(name, 0) or abs(now - at) >= P.SITE_FRESH:
            continue
        enabled = enabled_workers(name, controls, at) if M.resident(name) else []
        cpu, figures, _ = usage(name, site, enabled)
        gpu = figures["util"]
        if cpu is not None or gpu is not None:
            updates[at].append(("usage", name, cpu, gpu))
        cursor["sites"][name] = at
    for j in hub_jobs or ():
        if j.get("step") == P.ENV_BUILD or not j.get("started") or not j.get("id"):
            continue
        identity = f'{j["id"]}:{j["started"]}'
        seen, ended = previous.get("jobs", {}).get(identity, (0, False))
        if not ended:
            sample = jobs.read_json(jobs.path(directory, j["id"], "xfer"))
            if isinstance(sample, dict) and sample.get("started") == j["started"] and (sample.get("sent") or 0) > seen:
                for at, source, dest, size in traffic(j, sample, seen):
                    updates[at].append(("traffic", source, dest, size))
                seen = sample["sent"]
            ended = j.get("state") != "running"
        cursor["jobs"][identity] = [seen, ended]
    if hub_jobs is None:
        cursor["jobs"] = previous.get("jobs", {})
    if cursor == previous:
        return
    with D.tx(db):
        for prefix, keep in ((MINUTE, 26 * 3600), (HOUR, 368 * 86400)):
            buckets = {}
            for at, records in updates.items():
                if not now - keep <= at <= now + 60:
                    continue
                key = bucket_key(prefix, at)
                if key not in buckets:
                    buckets[key] = D.get_meta(db, key, {"usage": {}, "traffic": {}})
                b = buckets[key]
                for kind, name, first, second in records:
                    if kind == "traffic":
                        dest, size = first, second
                        routes = b["traffic"].setdefault(name, {})
                        routes[dest] = routes.get(dest, 0) + size
                    else:
                        totals = b["usage"].setdefault(name, [0, 0, 0, 0])
                        for i, v in ((0, first), (2, second)):
                            if v is not None:
                                totals[i] += v
                                totals[i+1] += 1
            for key, b in buckets.items():
                D.set_meta(db, key, b)
            db.execute("DELETE FROM meta WHERE k>=? AND k<?", (prefix, bucket_key(prefix, now - keep)))
        D.set_meta(db, CURSOR, cursor)


def aggregate(rows, boundaries):
    """Per-bin values and sample-weighted means. A reading at a boundary ends that bin."""
    length = len(boundaries) - 1
    machines = {n: [[0, 0, 0, 0] for _ in range(length)] for n in M.executors()}
    routes = defaultdict(lambda: [0] * length)
    for at, bucket in rows:
        i = bisect_left(boundaries, at) - 1
        if not 0 <= i < length:
            continue
        for name, values in bucket["usage"].items():
            if name in machines:
                for j, v in enumerate(values):
                    machines[name][i][j] += v
        for source, targets in bucket["traffic"].items():
            for dest, size in targets.items():
                routes[source, dest][i] += size

    def metric(values, i):
        def average(total, n):
            return round(total / n, 2) if n else None
        return dict(values=[average(v[i], v[i+1]) for v in values],
                    mean=average(sum(v[i] for v in values), sum(v[i+1] for v in values)))

    return dict(machines=[dict(name=n, cpu=metric(values, 0), gpu=metric(values, 2)) for n, values in machines.items()],
                routes=[dict(source=s, destination=d, bytes=v) for (s, d), v in sorted(routes.items())])


def history(db, series):
    def read(prefix):
        return [(int(k[len(prefix):]), json.loads(v)) for k, v in
                db.execute("SELECT k,v FROM meta WHERE k GLOB ?", (prefix + "[0-9]*",))]
    minutes, hours = read(MINUTE), read(HOUR)
    since = D.get_meta(db, CURSOR, {}).get("since")
    return {key: aggregate(minutes if key in ("hour", "day") else hours, [p[0] for p in rows])
            for key, rows in series.items()}, int(since) if since else None

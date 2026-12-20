"""Bounded minute and hour aggregates for the dashboard, collected on the Hub."""
from bisect import bisect_left
from collections import defaultdict
import json
import math

import cfg
import db as D
import jobs
import proto as P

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


def utilization(name, site):
    """Resident host or allocated Slurm workers. Missing metrics never contribute zeroes."""
    if M.resident(name):
        r = site.get("resources") or {}
        return mean([(r.get("cpu"), 1)]), mean((g.get("util"), 1) for g in r.get("gpus") or [])
    reports = {str(w["worker"]): w for w in site.get("worker_usage") or [] if isinstance(w, dict) and w.get("worker")}
    usage = site.get("job_usage") or {}
    active = {str(j[0]) for j in site["squeue"] if j[2] == "RUNNING"} if site.get("squeue") is not None else reports.keys()
    cpu, gpu = [], []
    for job in active:
        w = reports.get(job, {})
        sample = w if w.get("cpu") is not None else usage.get(job, {})
        cpu.append((sample.get("cpu"), sample.get("cpus") or 1))
        gpu.append((w.get("gpu_util"), len(str(w.get("gpus") or "").split(","))))
    return mean(cpu), mean(gpu)


def traffic(job, sample, seen):
    """Return the unrecorded suffix of a job's cumulative transfer counters."""
    host = M.backup_host()
    bins = sample.get("traffic_bins") or []
    # An older job only has a final byte counter. Use its last observed time and direction.
    prior = (sample.get("sent") or 0) - sum(b[3] for b in bins)
    if prior > 0 and sample.get("last"):
        receiving = sample.get("receiving")
        bins = [[sample["last"], sample.get("channel") or job.get("to"),
                 job.get("step") == "relay_fetch" if receiving is None else receiving, prior], *bins]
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
    for name, site in sites.items():
        at = site["time"]
        if not M.is_exec(name) or at <= cursor["sites"].get(name, 0) or abs(now - at) >= P.SITE_FRESH:
            continue
        cpu, gpu = utilization(name, site)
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

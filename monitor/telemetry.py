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

M = cfg.mtab()
CURSOR = P.TRAFFIC_CURSOR
MINUTE, HOUR = "telemetry:m:", "telemetry:h:"


def weighted(pairs):
    total = weight = 0
    for value, n in pairs:
        if type(value) in (int, float) and math.isfinite(value) and value >= 0 and type(n) in (int, float) and 0 < n < math.inf:
            total += min(value, 100) * n
            weight += n
    return total, weight


def mean(pairs):
    total, weight = weighted(pairs)
    return round(total / weight, 2) if weight else None


def enabled_workers(name, controls, at, *, windows=True):
    """Workers accepting new work, including between window changes and the next pass; windows=False: apart from their working
    hours (a window's own drain included), which the caller accounts for itself."""
    import refill
    snapshot = switches.Controls(controls, now=at)
    opening = refill.openings(name, snapshot.drains(), at, windows=windows)
    return [w for w in M.workers(name) if opening[w["name"]] is not None and opening[w["name"]] <= at
            and (not windows or switches.in_window(snapshot.hours(f"{name}/{w['name']}", w.get("window")).at(at), at))]


def worker_reports(site):
    """The reports fresh at the executor's observation time (proto.WORKER_USAGE_FRESH): a report without a sample time, or an
    observation without one, proves nothing."""
    at = site.get("time")
    reports = {}
    usage = site.get("worker_usage")
    if not isinstance(usage, (list, tuple)):
        return reports
    for r in usage:
        if not isinstance(r, dict) or not isinstance(r.get("worker"), (str, int)):
            continue
        sampled = r.get("sampled")
        if type(sampled) not in (int, float) or type(at) not in (int, float) or sampled < at - P.WORKER_USAGE_FRESH:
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


def readings(name, site, enabled):
    """One set of readings for the machine table, details and historical samples."""
    reports = worker_reports(site)
    tasks = site.get("tasks")
    if isinstance(tasks, dict):
        import refill
        busy = set(refill.held_slots(tasks.values()))
    else:
        busy = {key for key, report in reports.items() if report.get("tasks")}
    if M.resident(name):
        r = site.get("resources") if isinstance(site.get("resources"), dict) else {}
        inventory = r.get("gpus") if isinstance(r.get("gpus"), list) else []
        devices = {card: w["id"] for w in enabled if w["kind"] == "gpu" for card in str(w["gpu"]).split(",")}
        cards = resident_cards(name, reports, devices, inventory)
        # Count each busy device once, even when several tasks share its worker.
        gpu = [dict(g, active=devices[str(g["index"])] in busy) for g in cards if g["enabled"]]
        return [(r.get("cpu"), r.get("cpus") or 1)], gpu, cards
    jobs = site.get("job_usage") if isinstance(site.get("job_usage"), dict) else {}
    active = {str(j[0]) for j in site["squeue"] if j[2] == "RUNNING"} if site.get("squeue") is not None else reports.keys()
    cpu, gpu = [], []
    for job in active:
        w = reports.get(job, {})
        sample = w if w.get("cpu") is not None or not isinstance(jobs.get(job), dict) else jobs[job]
        cpu.append((sample.get("cpu"), sample.get("cpus") or 1))
        gpu.append(dict(active=job in busy, util=w.get("gpu_util"), used=w.get("gpu_used"), total=w.get("gpu_total"),
                        weight=len(str(w.get("gpus") or "").split(","))))
    return cpu, gpu, None


def usage(name, site, enabled):
    cpu, gpu, cards = readings(name, site, enabled)
    return mean(cpu), gpu_summary(gpu), cards


def traffic(job, sample, seen):
    """Read an exact suffix. A missing or truncated prefix leaves the cursor open."""
    if (sample.get("model") != P.XFER_MODEL or sample.get("started") != job.get("started")
            or not jobs.covered(sample) or type(seen) is not int or not 0 <= seen <= sample["sent"]):
        return
    host = M.backup_host()
    bins = sample["traffic_bins"]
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
    transfers = jobs.by_attempt(j for j in hub_jobs or ()
                                if j.get("step") != P.ENV_BUILD and j.get("started") and j.get("id"))
    samples = {identity: (j, jobs.sample_for(directory, j)) for identity, j in transfers.items()}
    with D.tx(db):
        _record(db, now, sites, hub_jobs, samples)


def _record(db, now, sites, hub_jobs, samples):
    previous = D.get_meta(db, CURSOR, {})
    cursor = dict(sites=dict(previous.get("sites", {})), jobs={}, since=previous.get("since", now))
    updates = defaultdict(list)
    controls = switches.rows(now, db=db)
    for name, site in sites.items():
        at = site["time"]
        if not M.is_exec(name) or at <= cursor["sites"].get(name, 0) or abs(now - at) >= P.SITE_FRESH:
            continue
        enabled = enabled_workers(name, controls, at) if M.resident(name) else []
        cpu, gpu, _ = readings(name, site, enabled)
        # Preserve per-machine busy GPU history. The overview includes every
        # enabled card with a reading, even at 0%, and weights CPUs by cores.
        cores = weighted(cpu)
        cards = weighted((g.get("util"), g.get("weight", 1)) for g in gpu)
        if cores[1] or cards[1]:
            updates[at].append(("usage", name, mean(cpu), gpu_summary(gpu)["util"]))
            updates[at].append(("devices", name, cores, cards))
        cursor["sites"][name] = at
    missing = {}
    for identity, (j, sample) in samples.items():
        seen, ended = previous.get("jobs", {}).get(identity, (0, False))
        if not ended or not sample or sample["sent"] != seen:
            ended = False
            if (jobs.covered(sample) and type(seen) is int and 0 <= seen <= sample["sent"]
                    and all(b[0] <= now+60 for b in sample["traffic_bins"])):
                for at, source, dest, size in traffic(j, sample, seen):
                    updates[at].append(("traffic", source, dest, size))
                seen = sample["sent"]
                ended = type(j.get("rc")) is int
            elif j.get("state") != "running" or seen:
                missing[identity] = "cannot verify transfer counters or complete bins"
        cursor["jobs"][identity] = [seen, ended]
    if hub_jobs is None:
        cursor["jobs"] = previous.get("jobs", {})
        missing = previous.get("unknown", {})
    if missing:
        cursor["unknown"] = missing
    if cursor == previous:
        return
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
                elif kind == "devices":
                    totals = b.setdefault("devices", {}).setdefault(name, [0, 0, 0, 0])
                    for i, v in enumerate(first + second):
                        totals[i] += v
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
    devices = [[0, 0, 0, 0] for _ in range(length)]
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
                # Older buckets only have machine observations.
                for j, v in enumerate(bucket.get("devices", {}).get(name, values)):
                    devices[i][j] += v
        for source, targets in bucket["traffic"].items():
            for dest, size in targets.items():
                routes[source, dest][i] += size

    def metric(values, i):
        def average(total, n):
            return round(total / n, 2) if n else None
        return dict(values=[average(v[i], v[i+1]) for v in values],
                    mean=average(sum(v[i] for v in values), sum(v[i+1] for v in values)))

    return dict(utilization=dict(cpu=metric(devices, 0), gpu=metric(devices, 2)),
                machines=[dict(name=n, cpu=metric(values, 0), gpu=metric(values, 2)) for n, values in machines.items()],
                routes=[dict(source=s, destination=d, bytes=v) for (s, d), v in sorted(routes.items())])


def history(db, series):
    def read(prefix):
        return [(int(k[len(prefix):]), json.loads(v)) for k, v in
                db.execute("SELECT k,v FROM meta WHERE k GLOB ?", (prefix + "[0-9]*",))]
    minutes, hours = read(MINUTE), read(HOUR)
    since = D.get_meta(db, CURSOR, {}).get("since")
    return {key: aggregate(minutes if key in ("hour", "day") else hours, [p[0] for p in rows])
            for key, rows in series.items()}, int(since) if since else None

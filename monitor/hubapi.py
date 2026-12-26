#!/usr/bin/env python3
"""taskq hub get: one document of the hub API as a line of JSON (UTF-8); reads only, on the hub.

    taskq hub get <document> [<parameter>=<value> ...]

The documents and their fields are in proto.py (API_DOCS and the tables it names); taskq hub get index lists them. They hold
what taskq status, taskq status --all and taskq show print, as data: the file service passes them on over HTTP (sync/web.py)
and the web console (sync/ui/) draws its page from them. A document depends only on its name and parameters and is read from
what the hub has on disk, so it is as of the last pass; making one connects to no machine.

A request that cannot be answered prints {version, error: {kind, text}} instead (proto.API_ERROR) and exits with 2
(bad_request: unknown, repeated, missing or malformed parameter) or 4 (not_found: no such document, or nothing under that
parameter), or 5 (failed: queue temporarily unreadable).
"""
from collections import Counter
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "sites"))
sys.path.insert(0, HERE)
import db as D  # noqa: E402
import proto as P  # noqa: E402
from relay_flow import FETCH  # noqa: E402

CODES = dict(bad_request=P.EXIT["api_bad"], not_found=P.EXIT["api_none"], failed=P.EXIT["api_read"])


class Refused(Exception):
    def __init__(self, kind, text):
        super().__init__(text)
        self.kind, self.text = kind, text


def epoch(v):
    """A time as the core keeps it (datetime, seconds, or 'YYYY-MM-DD HH:MM[:SS]' in this machine's time) -> whole seconds since
    the epoch; None when there is none or it cannot be read."""
    if isinstance(v, datetime):
        return int(v.timestamp())
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return int(v)
    for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return int(time.mktime(time.strptime(v, f)))
        except (TypeError, ValueError):
            pass
    return None


def cut(fields, d):
    return {k: d[k] for k in fields}


def head(now):
    import cfg
    M = cfg.mtab()
    return dict(version=P.API_VERSION, now=epoch(now), hub=M.hub(), labels={n: m.get("label", n) for n, m in M.MACHINES.items()},
                words=[list(x) for x in P.TASK_WORDS.items()], states=states())


def states():
    return cut(P.API_STATES, dict(mains=[[m, text, list(words)] for m, (text, words) in P.TASK_MAINS.items()],
                                  blocked=list(P.TASK_BLOCKED), controls=[list(x) for x in P.TASK_CONTROLS.items()],
                                  causes=[list(x) for x in P.TASK_CAUSES.items()]))


def task_times(db, tasks):
    """Batch when each current ended submission (done, failed, missing, stopped, bad) got its word, and its last executor.
    The word decides, not the Hub state: an executor's failure shows while the Hub still holds the claim."""
    import cfg
    import events
    import taskstate as TS
    ended = (TS.DONE, TS.FAILED, TS.MISSING, TS.STOPPED, TS.BAD)
    picked = [(k, t["added"], t["word"]) for k, t in tasks.items() if t["word"] in ended and t["added"] is not None]
    if not db or not picked:
        return {}
    results = {}
    word = events.WORD
    # Bind REAL values directly. A decimal JSON conversion can round an instance timestamp.
    for i in range(0, len(picked), 300):
        batch = picked[i:i+300]
        marks = ",".join(["(?,?,?)"] * len(batch))
        rows = db.execute(f"""
            WITH selected(key,added,word) AS (VALUES {marks})
            SELECT s.key,
                (SELECT MIN(t) FROM progress WHERE key=s.key AND added=s.added AND {events.SAMPLE} AND {word}=s.word AND t>(
                     SELECT MAX(t) FROM progress WHERE key=s.key AND added=s.added AND {events.SAMPLE}
                        AND {word} IS NOT s.word AND {word} IS NOT '{TS.UNOBSERVED}')),
                (SELECT site FROM progress WHERE key=s.key AND added=s.added AND {events.SAMPLE} AND site!=? AND state=?
                     ORDER BY t DESC LIMIT 1)
            FROM selected s""",
            [v for item in batch for v in item] + [cfg.mtab().hub(), P.S_CLAIMED])
        results.update((k, (t, site)) for k, t, site in rows)
    return results


def task_history(rows):
    """What rower needs from the database for these rows."""
    import events
    import task_detail
    if not rows:
        return {}, {}, {}
    with D.reader() as db:
        found = task_detail.plans(db)
        return task_times(db, rows), events.runtimes(db), task_detail.stages(found, task_detail.lineage(found)[1])


def task_titles():
    """A missing or invalid optional display file must not hide the queue."""
    import cfg
    try:
        with open(os.path.join(cfg.config_dir(), P.TASK_TITLES), encoding="utf-8") as f:
            entries = json.load(f)
    except (OSError, ValueError):
        return {}
    if not isinstance(entries, dict):
        return {}
    return {(key, item["added"]): item["title"].strip() for key, item in entries.items()
            if isinstance(item, dict) and type(item.get("added")) in (float, int) and isinstance(item.get("title"), str)}


def stage_name(titles, task):
    import task_detail
    return titles.get((task["key"], task.get("added"))) or task_detail.stage_title(task.get("spec") or task)


def rower(d, times, ran, stages):
    """What summary.read_local read, with these tasks' events.runtimes and task_detail.stages -> a function turning one
    taskstate.compute row into API_TASK."""
    import ws
    titles = task_titles()
    qt = {t["key"]: t for t in (d["queue"] or {}).get("tasks") or []}

    def row(t):
        x = qt.get(t["key"]) or {}
        exp = t["exp"]
        finished, last_site = times.get(t["key"], (None, None))
        added = t["added"]
        name = stage_name(titles, x) if x else None
        w = ws.of_task(x)
        chain, stage, count, version = stages.get(t["key"], (None,) * 4)
        if w and (not chain or version != (x.get("spec") or {}).get("plan_id")):
            chain, stage, count = w["ws"], w["step"], w["n"]
        seconds, at = ran.get(t["key"], (None, None))
        if at is not None and t["word"] not in P.ACTIVE_WORDS:
            at = None
        return cut(P.API_TASK, dict(key=t["key"], exp=exp, step=t["step"],
                                    finished=epoch(finished), added=added, last_site=last_site,
                                    eta_source=t.get("eta_source") or ("progress" if t["eta"] else None),
                                    stage_title=name, phase=t.get("phase"), title=t.get("title"), group=t.get("group"),
                                    word=t["word"], where=t["where"],
                                    frac=None if t["frac"] is None else round(t["frac"], 4), eta=epoch(t["eta"]), since=epoch(t["since"]),
                                    last=epoch(t["last"]), epochs=t["epochs"], total=t["total"], nice=x.get("nice"),
                                    rank=t["rank"], note=None if t["state"] == P.S_CLAIMED else x.get("note") or None,
                                    cause=t.get("cause"), observed=epoch(t.get("observed")),
                                    main=t.get("main"), control=t.get("control"), transfer=t.get("transfer"), ran=None if seconds is None else round(seconds),
                                    ran_since=epoch(at), left=t.get("left") and round(t["left"]), chain=chain, stage=stage, stages=count))
    return row


# ---------------- documents ----------------
def index(now):
    docs = [cut(P.API_DOC, dict(name=n, needs=list(needs), takes=list(takes), text=text)) for n, (needs, takes, text) in P.API_DOCS.items()]
    return cut(P.API_INDEX, dict(version=P.API_VERSION, documents=docs))


def worker_stats(name, snapshot, now):
    """API_WORKER_STATS rows: each Slurm job of this account, or each resident worker that reported or holds tasks, with its
    worker's usage report, else what the executor read about the job (job_usage) and its GPU log; None when nothing was read."""
    import cfg
    import refill
    import telemetry
    reports = telemetry.worker_reports(snapshot)
    jobs = snapshot.get("job_usage") if isinstance(snapshot.get("job_usage"), dict) else {}
    squeue = snapshot.get("squeue")
    held = {}
    tasks = snapshot.get("tasks")
    for key, v in tasks.items() if isinstance(tasks, dict) else ():
        if job := refill.holder(v):
            held.setdefault(job, []).append(key)
    t = now.timestamp()
    read = snapshot["time"] if type(snapshot.get("time")) in (int, float) else t

    def usage(job, gpu=None):
        r = reports.get(job) or {}
        u = jobs.get(job) if isinstance(jobs.get(job), dict) else {}
        ends, left = r.get("ends"), u.get("left")
        if type(ends) not in (int, float):
            ends = read + left if type(left) in (int, float) else None
        mine = sorted(held.get(job, ())) or [k for k in r.get("tasks") or () if isinstance(k, str)]
        idle = "cleaning" if r.get("cleaning") else "idle" if r.get("idle_since") else "busy" if mine else "unknown"
        return dict(gpu=r.get("gpus") or gpu, tasks=mine, claiming=r.get("claiming"), claiming_why=r.get("claiming_why"), idle_state=idle,
                    left=max(0, int(ends - t)) if ends is not None else None,
                    **{k: r.get(k) for k in ("gpu_util", "gpu_used", "gpu_total", "sampled", "refused", "idle_since", "cleaning", "gate", "scanned", "held_since")},
                    **{k: r.get(k) if r.get(k) is not None else u.get(k) for k in ("cpu", "cpus", "mem_used", "mem_limit")})

    if squeue is None:
        rows = []
        configured = {w["id"]: w.get("gpu") for w in cfg.mtab().workers(name)} if cfg.mtab().resident(name) else {}
        for job in sorted(reports.keys() | (configured.keys() & held.keys())):
            rows.append(dict(usage(job, configured.get(job)), job=job, state="RUNNING", node=(reports.get(job) or {}).get("host"),
                             elapsed=None, reason=None, start_eta=None))
        return [cut(P.API_WORKER_STATS, x) for x in rows] or None
    import slurm_eta
    starts = slurm_eta.latest(name, t) if any(j[2] == "PENDING" for j in squeue) else {}
    rows = []
    for j in squeue:
        job, state = str(j[0]), j[2]
        running = state == "RUNNING"
        elapsed = slurm_eta.dur(j[3]) if running else None
        start = starts.get(job) if not running else None
        rows.append(dict(usage(job), job=job, state=state, node=j[5] if running else None,
                         elapsed=None if elapsed is None else elapsed + max(0, int(t - read)),
                         reason=j[5] if state == "PENDING" else None, start_eta=start if type(start) in (int, float) else None))
    return [cut(P.API_WORKER_STATS, x) for x in rows]


def machine_info(name, snapshot, stale, *, detail=False, now=None):
    import cfg
    M = cfg.mtab()
    env = (M.machine(name).get("envs") or {})
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    states = snapshot.get("environments")
    states = states if isinstance(states, dict) else {}
    environments = []
    for k in sorted(env.keys() | states.keys()):
        observation = states[k] if isinstance(states.get(k), dict) else {}
        variant = observation.get("variant")
        if k in env and not M.is_spec(env[k]):
            state, variant = P.ENV_STATE["not_spec"], None
        elif stale or not isinstance(variant, str) or observation.get("state") not in P.ENV_STATE.values():
            state = P.ENV_STATE["unobserved"]
        else:
            state = observation["state"]
        environments.append(dict(name=k, state=state, variant=variant if isinstance(variant, str) else None))
    if not detail:
        return dict(environments=environments, workers=None, worker_jobs=None, bundle=None, squeue=None, resources=None,
                    worker_stats=None)
    workers = [{k: w.get(k) for k in ("id", "kind", "slots", "cpus", "gpu")} for w in M.workers(name)]
    return dict(workers=workers, environments=environments, worker_jobs=snapshot.get("worker_jobs"), bundle=snapshot.get("bundle"),
                worker_stats=worker_stats(name, snapshot, now or datetime.now()))


def summary(now, d=None, *, machine=None):
    """d: what summary.read_local read (tests pass their own)."""
    import summary as SU
    d = SU.read_local(now) if d is None else d
    return summary_doc(now, d, SU.build(d, now), machine=machine)


def summary_doc(now, d, o, *, row=None, machine=None):
    import cfg
    if machine is not None and not any(m["name"] == machine for m in o["machines"]):
        raise Refused("not_found", "unknown executor")
    latest = sorted(o["completed"], key=o["completed"].get, reverse=True)[:5]
    if row is None:
        row = rower(d, *task_history({k: o["tasks"][k] for k in latest}))
    machines = []
    for m in o["machines"]:
        info = machine_info(m["name"], d["relay"].get(m["name"]), m["stale"], detail=m["name"] == machine, now=now)
        machines.append(cut(P.API_MACHINE, dict(
            m, **info, read=epoch(m["read"]),
            jobs=dict(running=m["jobs"][0], queued=m["jobs"][1]) if m["jobs"] is not None else None,
            held=[cut(P.API_HELD, dict(h, since=epoch(h["since"]),
                                      stage_title=row(o["tasks"][h["key"]])["stage_title"] if h["key"] in o["tasks"] else None))
                  for h in m["held"]],
            running=[row(t) for t in sorted(m["running"], key=lambda t: t["key"])])))
    steps = [dict(step=s, total=sum(c.values()), count=c) for s, c in o["steps"].items()]
    steps.sort(key=lambda x: (-x["total"], x["step"]))
    current, window = now.timestamp(), P.SUMMARY_WINDOW
    bins = [0] * 12
    width = window / len(bins)
    boundaries = [c["t"] + window for c in d.get("failed") or ()]
    if o["controls_until"]:
        boundaries.append(o["controls_until"])
    boundaries.extend(m["read"] + P.SITE_FRESH for m in machines if m["read"])
    for t in o["completed"].values():
        bucket = int((current - t) // width)
        bins[-1 - bucket] += 1
        boundaries.append(t + (bucket + 1) * width)
    for t in o["tasks"].values():
        if t["eta"]:
            due = t["eta"]
            boundaries.extend((due - window, due, due + P.SUMMARY_OVERDUE))
    expires = min((t for t in boundaries if t > current), default=None)
    # Keep the finish time tied to the transition counted in this window.
    recent = [dict(row(o["tasks"][k]), finished=epoch(o["completed"][k])) for k in latest]
    return cut(P.API_SUMMARY, dict(
        head(now), checked=epoch(o["checked"]), schedule=cfg.schedule_status(), queue_ok=o["queue_ok"],
        attention=[cut(P.API_ATTENTION, dict(id=a["id"], text=a["text"], since=epoch(a.get("since")), more=list(a.get("more") or [])))
                   for a in o["attention"]],
        running=[row(t) for t in o["tasks"].values() if t["word"] in P.ACTIVE_WORDS],
        mains=dict(Counter(t.get("main") or "unobserved" for t in o["tasks"].values())),
        machines=machines, steps=steps, soon=[row(t) for t in o["soon"]], window=P.SUMMARY_WINDOW, done=o["done"], failed=o["failed"],
        recent=recent, completions=bins, expires=expires, finish=cut(P.API_FINISH, dict(o["finish"], eta=epoch(o["finish"]["eta"])))))


def tasks(now, d=None, rows=None):
    import summary as SU
    d = SU.read_local(now, history=False) if d is None else d
    if rows is None:
        rows = SU.display_rows(d, now)
    row = rower(d, *task_history(rows))
    return cut(P.API_TASKS, dict(head(now), checked=epoch(d["checked"]), queue_ok=SU.TS.queue_readable(d["queue"]), tasks=[row(t) for t in rows.values()]))


def snapshot(data, now, rows):
    """Build both Web documents from the same projected and formatted tasks."""
    import summary as SU
    data = SU.with_history(data, now)
    overview = SU.build(data, now, tasks=rows)
    listing = tasks(now, data, overview["tasks"])
    index = {t["key"]: t for t in listing["tasks"]}
    return summary_doc(now, data, overview, row=lambda t: index[t["key"]]), listing


def task(now, key, d=None, *, detail=None):
    import cfg
    import events
    import summary as SU
    import show
    import task_detail
    from relay_flow import task_transfer_job
    if detail not in (None, "1"):
        raise Refused("bad_request", "use detail=1 to include diagnostics")
    d = SU.read_local(now, (key,), history=False) if d is None else d
    queue_ok = SU.TS.queue_readable(d["queue"])
    queue = {t["key"]: t for t in (d["queue"] or {}).get("tasks") or []}
    current = queue.get(key, {})
    related = [] if detail else None
    transfer = execution = None
    # Only an assigned task can be transferring; unassigned ones without detail need no job directory at all.
    if current and (detail or current.get("assigned")):
        directory = cfg.state(P.JOBS)
        try:
            records = list(displayed_jobs(directory))
        except Refused:
            related = None
            d = dict(d, jobs_unavailable=True)
        else:
            d = dict(d, hub_jobs=[j for j, _ in records])
            moving = SU.TS.transfer_jobs([current], d["hub_jobs"]).get(key)
            for j, ref in records:
                if not task_transfer_job(j, key) or current.get("added") is None or j["started"] < current["added"]:
                    continue
                if detail:
                    related.append(job_row(j, ref))
                if j is moving:
                    transfer = transfer_row(directory, j, ref)
    rows = SU.display_rows(d, now)
    with D.reader() as db:
        if db is not None:
            db.execute("BEGIN")
        found = task_detail.plans(db)
        plan = task_detail.pipeline(found, key, bool(detail))
        near = {k: rows[k] for k in (key, *(n["key"] for n in plan[0])) if k in rows}
        row = rower(d, task_times(db, near), events.runtimes(db, list(near)), task_detail.stages(found, task_detail.lineage(found)[1]))
        selected = row(rows[key]) if key in rows else None
        if selected:
            for job in related or ():
                if job["key"] == key:
                    job["stage_title"] = selected["stage_title"]
            if transfer:
                transfer["stage_title"] = selected["stage_title"]
        pipeline, node = task_detail.detail(db, key, queue, plan, lambda k: row(rows[k]) if k in rows else None, full=bool(detail))
        if detail:
            execution = task_detail.execution(current, node, d, now)
            execution["changes"] = task_detail.progress(db, key, current.get("added"))
        gone = events.last_submission(db, key) if db is not None and queue_ok and key not in queue else None
    o = show.gather(key, queue.values(), rows, detail=bool(detail))
    if not o and gone:
        o = show.gone(key, gone)
    if not o and pipeline:
        word = next(n["word"] for n in pipeline["nodes"] if n["key"] == key)
        o = dict(key=key, word=word if queue_ok else "unknown", text="No queue record", queued=False)
    if o is None:
        if not queue_ok:
            raise Refused("failed", "hub queue unavailable; cannot confirm whether this task exists, please retry")
        raise Refused("not_found", f"no task {key}: neither in the hub queue nor in a submitted pipeline")
    return cut(P.API_TASK_PAGE, dict(head(now), queue_ok=queue_ok, key=key, task=selected, why=o,
                                     transfer=transfer, pipeline=pipeline, jobs=related, execution=execution))


LOG_PREVIEW = 16 * 1024  # bound the response even for a single very long line


def read_log(d, jid, limit, *, starting=False):
    import jobs
    try:
        with open(jobs.path(d, jid, "log"), "rb") as f:
            size = f.seek(0, 2)
            f.seek(max(0, size - limit))
            return f.read(limit)
    except FileNotFoundError:
        if starting:
            return b""
        raise Refused("not_found", "this job log is no longer available") from None
    except OSError:
        raise Refused("failed", "could not read the job log; retry shortly") from None


def displayed_job(d, jid):
    import jobs
    try:
        return jobs.record(d, jid)
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        raise Refused("failed", "could not read the Hub job record; retry shortly") from None


def displayed_jobs(d):
    """An unavailable scan is never the same as an initialized empty queue."""
    import jobs
    try:
        ids = jobs.ids(d, strict=True)
    except FileNotFoundError:
        return
    except (OSError, ValueError):
        raise Refused("failed", "could not list the Hub jobs; retry shortly") from None
    for jid in ids:
        job, ref = displayed_job(d, jid)
        if job is not None:
            yield job, ref


def recent_log(data):
    if len(data) > LOG_PREVIEW:
        # Never show a fragment of a line whose credential marker may be outside the preview.
        data = data[-LOG_PREVIEW-1:].partition(b"\n")[2]
    lines = data.decode("utf-8", "replace").splitlines()
    return "\n".join([P.log_line(ln) for ln in lines if not ln.startswith("@@taskq-transfer-clock ")][-50:])


def transfer_sample(d, job):
    import jobs
    sample = jobs.read_json(jobs.path(d, job["id"], "xfer"))
    if (not isinstance(sample, dict) or sample.get("started") != job["started"]
            or sample.get("model") != P.XFER_MODEL and sample.get("phase") not in P.XFER_PHASES):
        return {}
    return sample


def _legacy_progress(sample):
    """A model 1 snapshot keeps only its reliable counts: no totals a later stream or a growing scan could have changed."""
    at, phase = sample.get("last"), sample.get("phase")
    out = dict(model=1, wait=None, files=None, bytes=None, body=None, outcome=None, lanes=_lanes(sample),
               **{k: sample.get(k) for k in ("sent", "confirmed", "active_seconds", "average")})
    if phase == "waiting" and sample.get("waiting"):
        out["wait"] = dict(why="transfer" if sample["waiting"] == "foreground" else sample["waiting"], at=at)
    if sample.get("verify_total") is not None and sample.get("verified") is not None:
        out["files"] = dict(op="verify", n=sample["verified"], total=sample["verify_total"])
    elif sample.get("checked") is not None:
        out["files"] = dict(op="check", n=sample["checked"])
    elif sample.get("scanned") is not None:
        out["files"] = dict(op="scan", n=sample["scanned"])
    if out["files"]:
        out["files"].update(at=at, rate=sample.get("check_speed"))
        out["files"].update((k, sample[k]) for k in ("scanned", "reused", "found") if sample.get(k) is not None)
    if sample.get("stream_started") is not None and type(sample.get("moved")) is int:
        closed = phase in ("finished", "failed")
        out["bytes"] = dict(round=sample.get("round") or 0, moved=sample["moved"], traffic=sample.get("traffic"),
                            confirmed=sample.get("confirmed") or 0, speed=sample.get("speed") if phase == "copying" else None,
                            at=sample.get("copied") or at, closed=closed, bad=phase == "failed")
        if sample.get("total") is not None and sample.get("reused") is None:
            out["bytes"]["total"] = sample["total"]
    return out


def _lanes(sample):
    """How many directions carried traffic: with one, confirmed bytes are the job's delivered bytes; with more, only a total."""
    return len({(b[1], b[2]) for b in sample.get("traffic_bins") or () if isinstance(b, list) and len(b) == 4})


def progress(sample):
    """The one reading of a snapshot, old or new, that pages and tasks show."""
    if not sample:
        return None
    return _reading_state(_legacy_progress(sample) if sample.get("model") != P.XFER_MODEL else _progress(sample))


def _reading_state(view):
    """state: waiting or reported; exempt: why no body was needed (XFER_BODIES), only when no body bytes were sent or sized."""
    body = view.get("body")
    exempt = body if body in P.XFER_BODIES and not (view.get("sent") or 0) > 0 and not ((view.get("bytes") or {}).get("total") or 0) > 0 else None
    return dict(view, state="waiting" if view.get("wait") else "reported", exempt=exempt)


def _progress(sample):
    files, reading, wait = sample.get("files"), sample.get("bytes"), sample.get("wait")
    out = dict(model=P.XFER_MODEL, wait=wait and dict(why=wait["why"], at=wait["at"]), body=sample.get("body"),
               outcome=sample.get("outcome"), lanes=_lanes(sample),
               **{k: sample.get(k) for k in ("sent", "confirmed", "active_seconds", "average")})
    out["files"] = {k: v for k, v in files.items() if k not in ("marks", "channel", "batch")} if files else None
    out["bytes"] = {k: v for k, v in reading.items() if k not in ("stream", "channel", "receiving")} if reading else None
    return out


def route(sample, j):
    """The direction shown with a reading: the selected byte stream's own, else the awaited channel's, else the job's."""
    if sample.get("model") == P.XFER_MODEL:
        for part in (sample.get("bytes"), sample.get("wait"), sample.get("files")):
            if part and part.get("channel"):
                receiving = part.get("receiving")
                return part["channel"], j.get("step") == FETCH.step if receiving is None else receiving
    channel, receiving = sample.get("channel") or j.get("to"), sample.get("receiving")
    return channel, j.get("step") == FETCH.step if receiving is None else receiving


_WIRE = ("traffic", "receiving", "channel", "stream_started")


def _projected(sample, view):
    """Older pages read these fields. They are derived from the progress reading and never feed back into it."""
    if not sample:
        return {}
    if view["model"] != P.XFER_MODEL:
        fields = {k: sample.get(k) for k in P.XFER_FIELDS if k not in _WIRE}
        fields.update((k, sample.get(k)) for k in ("check_speed", *P.XFER_COUNTS))
        return fields
    files, reading, wait = view["files"] or {}, view["bytes"] or {}, view["wait"]
    count = P.XFER_OPS.get(files.get("op"))
    if wait:
        phase = "waiting"
    elif files and (not reading or files["at"] >= reading["at"]) and (not reading or reading["closed"]):
        phase = dict(scanned="scanning", verified="finalizing").get(count, "checking")
    elif reading:
        phase = ("failed" if reading["bad"] else "finished") if reading["closed"] else "copying"
    else:
        phase = "preparing"
    fields = dict(phase=phase, round=reading.get("round"), waiting=wait and wait["why"], moved=reading.get("moved"),
                  total=reading.get("total"), speed=reading.get("speed"), average=view["average"],
                  active_seconds=view["active_seconds"], last=sample.get("last"), check_speed=files.get("rate"))
    fields.update(dict.fromkeys(P.XFER_COUNTS))
    fields.update((k, files[k]) for k in ("scanned", "reused", "found") if k in files)
    if count:
        fields[count] = files["n"]
        if count in P.XFER_TOTALS:
            fields[P.XFER_TOTALS[count]] = files.get("total")
    return fields


def name_records(records):
    """Attach titles only to records from the current submission. Use unrounded timestamps."""
    import taskq
    keys = {r["key"] for r, _ in records if r.get("key")}
    if keys:
        try:
            tasks = {t["key"]: t for t in taskq.read_tasks(keys=keys)}
        except (OSError, ValueError, sqlite3.Error, taskq.IncompleteQueue):
            return
        titles = task_titles()
        for j, at in records:
            t = tasks.get(j.get("key"))
            if t and t.get("added") is not None and t["added"] <= at:
                j["stage_title"] = stage_name(titles, t)


def named_jobs(records):
    records = list(records)
    name_records([(j, j["started"]) for j, _ in records if j.get("step") in P.TASK_TRANSFER_STEPS])
    return records


def transfers(now, d=None):
    """d: the hub's jobs dir (tests pass their own)."""
    import cfg
    import backup
    d = d or cfg.state(P.JOBS)
    machines = cfg.mtab()
    enabled = set(backup.targets(machines))
    rows, backups = [], {}
    for j, ref in displayed_jobs(d):
        if j.get("step") == P.BACKUP and j.get("to") in enabled and j["state"] != "lost":
            b = backups.setdefault(j["to"], dict(machine=j["to"], success=None))
            if j["state"] == "done":
                b["success"] = epoch(j.get("ended"))
            b.update(state=j["state"], next=epoch(j["started"] + P.BACKUP_EVERY))
        if j.get("step") != P.ENV_BUILD and j["state"] == "running":
            rows.append((j, ref))
    rows = [transfer_row(d, j, ref) for j, ref in named_jobs(rows)]
    return cut(P.API_TRANSFERS, dict(head(now), transfers=rows, backups=list(backups.values())))


def ended(now, d=None):
    """d: the hub's jobs dir (tests pass their own)."""
    import cfg
    d = d or cfg.state(P.JOBS)
    rows = [(j, ref) for j, ref in displayed_jobs(d) if j.get("step") != P.ENV_BUILD and j["state"] != "running"]
    rows.sort(key=lambda x: (-(epoch(x[0].get("ended")) or 0), -x[0]["id"]))
    rows = [dict(transfer_row(d, j, ref), state=j["state"], ended=epoch(j.get("ended")), rc=j.get("rc"))
            for j, ref in named_jobs(rows[:P.XFER_ENDED])]
    return cut(P.API_ENDED, dict(head(now), ended=[cut(P.API_ENDED_TRANSFER, r) for r in rows]))


def transfer_row(d, j, ref):
    import cfg
    host = cfg.mtab().backup_host()
    sample = transfer_sample(d, j)
    view = progress(sample)
    channel, receiving = route(sample, j)
    source, destination = (channel, host) if receiving else (host, channel)
    fields = dict.fromkeys(k for k in (*P.XFER_FIELDS, "check_speed", *P.XFER_COUNTS) if k not in _WIRE)
    fields.update(_projected(sample, view))
    fields["last"] = epoch(fields["last"])
    fields.update((k, sample.get(k)) for k in ("sent", "confirmed"))
    return cut(P.API_TRANSFER, dict(job_row(j, ref), **fields, progress=view,
                                         clocked=bool(sample), channel=channel,
                                         source=source, destination=destination))


def job_row(j, ref):
    return dict(id=j["id"], record=ref, name=j["name"], step=j.get("step"), to=j.get("to"),
                key=j.get("key") if j.get("step") in P.TASK_TRANSFER_STEPS else None,
                stage_title=j.get("stage_title"), envs=j.get("envs") or [], label=j.get("label"), state=j["state"],
                started=epoch(j.get("started")), ended=epoch(j.get("ended")), rc=j.get("rc"))


def jobs_page(now, d=None):
    import cfg
    import jobs
    import taskq
    records = named_jobs(displayed_jobs(d or cfg.state(P.JOBS)))
    active = {j["id"] for j in jobs.current([j for j, _ in records], claim=taskq.claim_info)}
    rows = [dict(job_row(j, ref), current=j["id"] in active) for j, ref in records]
    rows.sort(key=lambda x: (x["state"] != "running", -x["started"], -x["id"]))
    return cut(P.API_JOBS, dict(head(now), jobs=rows))


def job_page(now, job, record, d=None):
    import cfg
    if not re.fullmatch(r"[1-9][0-9]{0,18}", job) or not re.fullmatch(r"[0-9a-f]{24}", record):
        raise Refused("bad_request", "invalid job number or record identifier")
    d, jid = d or cfg.state(P.JOBS), int(job)
    j, ref = displayed_job(d, jid)
    if not j or record != ref:
        raise Refused("not_found", "This job is no longer retained. Refresh the jobs list.")
    try:
        data = read_log(d, jid, LOG_PREVIEW + 1, starting=j["state"] == "running")
        import jobs
        log = "\n".join(jobs.redact(j, line) for line in recent_log(data).split("\n"))
    except Refused as exc:
        if exc.kind != "not_found":
            raise
        log = None
    if displayed_job(d, jid)[1] != ref:
        raise Refused("not_found", "Job record changed. Refresh the jobs list.")
    named_jobs([(j, ref)])
    return cut(P.API_JOB_PAGE, dict(head(now), job=job_row(j, ref), log=log))


def activity(now, source=None, site=None, key=None, chain=None, cursor=None):
    import cfg
    import events
    import intents
    import problems
    import switches
    if chain not in (None, "1") or chain and not key:
        raise Refused("bad_request", "use chain=1 with a key")
    before = None
    if cursor is not None:
        try:
            at, number = cursor.split(":")
            before = float(at), int(number)
            if not (0 <= before[0] < 1e11 and 0 < before[1] < 2**63):
                raise ValueError
        except ValueError:
            raise Refused("bad_request", "invalid event cursor") from None
    with D.reader() as db:
        if db is None:
            raise Refused("failed", "Scheduler history is unavailable")
        db.execute("BEGIN")
        issues, ops, controls, automatic, checked = [], [], [], None, None
        if not any((source, site, key, cursor)):
            probs, checked = problems.problems(db)
            issues = [dict(id=r["id"], level=r["level"], text=r["plain"] or r["msg"], since=epoch(r["first"]),
                           active=r["active"]) for r in problems.problem_rows(probs, everything=True)]
            ops = [cut(("id", "key", "kind", "t", "note", "by", "deadline"), r) for r in intents.rows(db)]
            controls, automatic = switches.rows(db=db), cfg.auto("advance")
        keys = [key]
        if chain:
            import task_detail
            keys = [n["key"] for n in task_detail.pipeline(task_detail.plans(db), key, True)[0] if n["own"]] or keys
        recent = {}
        for k in keys:
            task_row = db.execute("SELECT added FROM task WHERE key=?", (k,)).fetchone() if k else None
            if task_row or k == key:
                recent.update((r["id"], r) for r in events.query(db, source=source, site=site, key=k, limit=11, before=before,
                                                                 since=task_row[0] if task_row else None))
        recent = sorted(recent.values(), key=lambda r: (r["t"], r["id"]))[-11:]
        more = None
        if len(recent) > 10:
            recent = recent[-10:]
            more = f"{recent[0]['t']}:{recent[0]['id']}"
        log = events.timeline(reversed(recent))
        name_records([(e, r["t"]) for e, r in zip(log, reversed(recent))] + [(i, i["t"]) for i in ops])
        sources = [r[0] for r in db.execute("SELECT DISTINCT source FROM log ORDER BY source")]
        return cut(P.API_ACTIVITY, dict(head(now), checked=epoch(checked), switches=controls, intents=ops,
                                        problems=issues, events=log, sources=sources, automatic=automatic, next=more))


def history(now):
    import events
    import telemetry
    import workload
    with D.reader() as db:
        if db is None:
            raise Refused("failed", "Scheduler history is unavailable")
        series, incomplete = workload.cumulative(db, now)
        samples, since = telemetry.history(db, series)
        cancelled, counts = events.cancellations(db, P.HISTORY_CANCELLED, {w: rows[0][0] for w, rows in series.items()})
    return cut(P.API_HISTORY, dict(head(now), series=series, incomplete=incomplete, samples=samples, since=since,
                                   cancelled=[cut(P.API_CANCELLED, dict(c, at=c["t"])) for c in cancelled],
                                   cancelled_counts=counts))


DOCS = dict(index=index, history=history, summary=summary, tasks=tasks, task=task, transfers=transfers, ended=ended,
            jobs=jobs_page, job=job_page, activity=activity)


def get(name, params=None, now=None):
    """-> the document (a dict whose top level is the table API_DOCS names); raises Refused."""
    params = dict(params or {})
    if name not in P.API_DOCS:
        raise Refused("not_found", f"no document {name} (there are: {', '.join(P.API_DOCS)})")
    needs, takes, _ = P.API_DOCS[name]
    for k in params:
        if k not in needs + takes:
            raise Refused("bad_request", f"{name} takes no parameter {k}" + (f" (it takes: {', '.join(needs + takes)})" if needs + takes else ""))
    for k in needs:
        if not params.get(k):
            raise Refused("bad_request", f"{name} needs {k}=<value>")
    import taskq
    try:
        return DOCS[name](now or datetime.now(), **params)
    except (sqlite3.ProgrammingError, sqlite3.IntegrityError):
        raise
    except (taskq.DiskError, OSError, sqlite3.DatabaseError):
        raise Refused("failed", f"hub data for {name} is temporarily unreadable; please retry") from None


def refusal(kind, text):
    return cut(P.API_ERROR, dict(version=P.API_VERSION, error=dict(kind=kind, text=text)))


def dump(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":"), default=str)


def out(o):
    sys.stdout.flush()
    sys.stdout.buffer.write(dump(o).encode() + b"\n")  # UTF-8 whatever this process's locale is
    sys.stdout.buffer.flush()


def usage():
    import views
    return "\n".join(["usage: taskq hub get <document> [<parameter>=<value> ...]", "", __doc__.split("\n\n")[0].split(": ", 1)[1], "", "documents:"]
                     + views.doc_list() + ["", "Fields: queue/proto.py (API_*). A refused request prints {version, error: {kind, text}} and exits with "
                               f"{CODES['bad_request']} (bad_request), {CODES['not_found']} (not_found) or {CODES['failed']} (failed)."])


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(usage(), file=sys.stdout if argv else sys.stderr)
        return 0 if argv else P.EXIT["api_bad"]
    import taskq
    if taskq.off_hub("hub get"):
        return P.EXIT["no_queue"]
    try:
        pairs = []
        for arg in argv[1:]:
            name, sep, value = arg.partition("=")
            if not sep:
                raise Refused("bad_request", f"not <parameter>=<value>: {arg}")
            pairs.append((name, value))
        try:
            params = P.api_parameters(pairs)
        except ValueError as exc:
            raise Refused("bad_request", str(exc)) from None
        out(get(argv[0], params))
        return 0
    except Refused as e:
        out(refusal(e.kind, e.text))
        return CODES[e.kind]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

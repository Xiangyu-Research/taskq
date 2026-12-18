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
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
sys.path.insert(0, HERE)
import proto as P  # noqa: E402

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
                words=[list(x) for x in P.TASK_WORDS.items()])


def task_times(keys):
    """Indexed lookups only for finished keys. A first observation of done has no known finish time."""
    import cfg
    import problems
    db = problems.open_db(write=False)
    if db is None:
        return {}, {}
    try:
        done, sites = {}, {}
        # Find the beginning of the last stretch of done observations, not the time
        # that a later progress sample changed. Both lookups use progress(key,t).
        sql = """
            SELECT k.value, (
                SELECT MIN(p.t) FROM progress p WHERE p.key=k.value AND p.state=? AND p.t>(
                    SELECT MAX(b.t) FROM progress b WHERE b.key=k.value AND b.state IS NOT ?)
            ), x.t, x.site
            FROM json_each(?) k LEFT JOIN progress x ON x.rowid=(
                SELECT rowid FROM progress WHERE key=k.value AND site!=? AND state=? ORDER BY t DESC LIMIT 1
            )"""
        for k, t, at, site in db.execute(sql, (P.S_DONE, P.S_DONE, json.dumps(keys), cfg.mtab().hub(), P.S_CLAIMED)):
            if t:
                done[k] = t
            if at:
                sites[k] = at, site
        return done, sites
    finally:
        db.close()


def rower(d, times=None):
    """What summary.read_local read -> a function turning one taskstate.compute row into API_TASK."""
    import experiments
    import taskstate as TS
    from workflows import labels
    queue = list((d["queue"] or {}).get("tasks") or [])
    titles, steps = labels()
    nodes = (d.get("plan") or experiments.saved_plan() or {}).get("nodes", {})
    qt = {t["key"]: t for t in queue}
    rank = TS.ranks(queue)
    done, sites = times if times is not None else ({c["key"]: c["t"] for c in d.get("changes", ()) if c["state"] == P.S_DONE}, {})

    def row(t):
        x = qt.get(t["key"]) or {}
        exp = t["exp"] or nodes.get(t["key"], {}).get("exp")
        finished, last_site = None, None
        added = x.get("added")
        if t["word"] == TS.DONE:
            end = done.get(t["key"])
            if end and end >= (added or 0):
                finished = epoch(end)
            at, site = sites.get(t["key"], (0, None))
            if added and at >= added:
                last_site = site
        return cut(P.API_TASK, dict(key=t["key"], exp=exp, step=t["step"],
                                    finished=finished, added=epoch(added), last_site=last_site,
                                    experiment_title=titles.get(exp), stage_title=steps.get((exp, t["step"])), phase=t.get("phase"), title=t.get("title"), group=t.get("group"),
                                    word=TS.WORD_NAME[t["word"]], where=t["where"],
                                    frac=None if t["frac"] is None else round(t["frac"], 4), eta=epoch(t["eta"]), since=epoch(t["since"]),
                                    last=epoch(t["last"]), epochs=t["epochs"], total=t["total"], nice=x.get("nice"),
                                    rank=rank.get(t["key"]), note=None if x.get("state") == P.S_CLAIMED else x.get("note") or None))
    return row


def count(c):
    import taskstate as TS
    return {TS.WORD_NAME[w]: n for w, n in c.items() if w in TS.WORD_NAME and n}


# ---------------- documents ----------------
def index(now):
    docs = [cut(P.API_DOC, dict(name=n, needs=list(needs), takes=list(takes), text=text)) for n, (needs, takes, text) in P.API_DOCS.items()]
    return cut(P.API_INDEX, dict(version=P.API_VERSION, documents=docs))


def machine_info(name, snapshot):
    import cfg
    M = cfg.mtab()
    env = (M.machine(name).get("envs") or {})
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    states = snapshot.get("environments")
    states = states if isinstance(states, dict) else {}
    environments = []
    for k in sorted(env.keys() | states.keys()):
        external = k in env and not M.is_spec(env[k])
        state = P.ENV_STATE["not_spec"] if external else states.get(k)
        variant = env[k][1] if not external and isinstance(env.get(k), (list, tuple)) and len(env[k]) > 1 else None
        environments.append(dict(name=k, state=state, variant=variant))
    workers = [{k: w.get(k) for k in ("id", "kind", "slots", "cpus", "gpu")} for w in M.workers(name)]
    return dict(workers=workers, environments=environments, worker_jobs=snapshot.get("worker_jobs"), bundle=snapshot.get("bundle"))


def summary(now, d=None, built=None):
    """d: what summary.read_local read (tests pass their own)."""
    import summary as SU
    d = SU.read_local(now) if d is None else d
    o = built if built is not None else SU.build(d, now)
    row = rower(d)
    machines = [cut(P.API_MACHINE, dict(
        m, **machine_info(m["name"], d["relay"].get(m["name"]) or {}), read=epoch(m["read"]), count=count(m["count"]),
        jobs=dict(running=m["jobs"][0], queued=m["jobs"][1]) if m["jobs"] is not None else None,
        held=[cut(P.API_HELD, dict(h, since=epoch(h["since"]))) for h in m["held"]],
        running=[row(t) for t in sorted(m["running"], key=lambda t: t["key"])])) for m in o["machines"]]
    steps = [dict(step=s, total=c["total"], count=count(c)) for s, c in sorted(o["steps"].items(), key=lambda x: (-x[1]["total"], x[0]))]
    completions = [c for c in d.get("changes", ()) if c["state"] == P.S_DONE]
    bins = [0] * 12
    for c in completions:
        age = (now.timestamp() - c["t"]) / P.SUMMARY_WINDOW
        bins[max(0, min(11, int((1-age)*12)))] += 1
    recent = []
    for k in dict.fromkeys(c["key"] for c in reversed(completions)):
        if k in o["tasks"] and (item := row(o["tasks"][k]))["finished"]:
            recent.append(item)
            if len(recent) == 5:
                break
    return cut(P.API_SUMMARY, dict(
        head(now), checked=epoch(o["checked"]), queue_ok=o["queue_ok"],
        attention=[cut(P.API_ATTENTION, dict(id=a["id"], text=a["text"], since=epoch(a.get("since")), more=list(a.get("more") or [])))
                   for a in o["attention"]],
        running=[row(t) for t in o["tasks"].values() if t["word"] in (SU.RUNNING, SU.OVERDUE)],
        machines=machines, steps=steps, soon=[row(t) for t in o["soon"]], window=P.SUMMARY_WINDOW, done=o["done"], failed=o["failed"],
        recent=recent, completions=bins, finish=cut(P.API_FINISH, dict(o["finish"], eta=epoch(o["finish"]["eta"])))))


def tasks(now, d=None, rows=None):
    import summary as SU
    d = SU.read_local(now, history=False) if d is None else d
    if rows is None:
        rows = SU.task_rows(d, now)
    row = rower(d, task_times([k for k, t in rows.items() if t["word"] == SU.TS.DONE]))
    return cut(P.API_TASKS, dict(head(now), checked=epoch(d["checked"]), queue_ok=SU.TS.queue_readable(d["queue"]), tasks=[row(t) for t in rows.values()]))


def catalog(d, rows):
    import experiments
    import problems
    import workflows
    db = problems.open_db(write=False)
    try:
        return workflows.Catalog(d.get("plan") or experiments.saved_plan() or {}, db,
                                 (d["queue"] or {}).get("tasks") or [], rows, d.get("stored", ()))
    finally:
        if db is not None:
            db.close()


def workflows(now, d=None):
    import summary as SU
    d = SU.read_local(now, history=False) if d is None else d
    row = rower(d)
    c = catalog(d, {k: row(t) for k, t in SU.task_rows(d, now).items()})
    return cut(P.API_WORKFLOWS, dict(head(now), checked=epoch(d["checked"]), queue_ok=SU.TS.queue_readable(d["queue"]),
                                     workflows=[c.summary(group) for group in c.groups]))


def task(now, key, d=None):
    import cfg
    import problems
    import summary as SU
    import show
    import workflows as WF
    from relay_flow import task_transfer_job
    d = SU.read_local(now, (key,), history=False) if d is None else d
    queue_ok = SU.TS.queue_readable(d["queue"])
    q = (d["queue"] or {}).get("tasks") or []
    rows = SU.task_rows(d, now)
    row = rower(d, task_times([key]))
    c = catalog(d, {k: row(t) for k, t in rows.items()})
    db = problems.open_db(write=False)
    try:
        workflow = c.detail(key, db)
        changes = WF.progress(db, key, c.queue.get(key, {}).get("added"))
    finally:
        if db is not None:
            db.close()
    o = show.gather(key, q, rows, queue_ok=queue_ok)
    if not o and workflow:
        o = dict(key=key, word=c.word(key), text="No queue record", queued=False)
    if o is None:
        if not queue_ok:
            raise Refused("failed", "hub queue unavailable; cannot confirm whether this task exists, please retry")
        raise Refused("not_found", f"no task {key}: neither in the hub queue nor in the experiment table")
    t = rows.get(key)
    try:
        since = c.queue.get(key, {}).get("added") or 0
        related = [job_row(j, ref) for j, ref in displayed_jobs(cfg.state(P.JOBS))
                   if task_transfer_job(j, key) and j["started"] >= since] if t else []
    except Refused:
        related = None
    return cut(P.API_TASK_PAGE, dict(head(now), queue_ok=queue_ok, key=key, task=row(t) if t else None, why=o,
                                     page=show.show(o) if t else o["text"], workflow=workflow, jobs=related,
                                     execution=dict(WF.execution(c.queue.get(key, {}), c.nodes.get(key, {}), d, now), changes=changes)))


XFER_LOG = 2 * 10 ** 6  # bytes read from the end of a transfer job's log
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
        raise Refused("not_found", "this transfer log is no longer available") from None
    except OSError:
        raise Refused("failed", "could not read the transfer log; retry shortly") from None


def displayed_job(d, jid):
    """Read one published record and bind it to an opaque job generation."""
    import hashlib
    import jobs
    path = jobs.path(d, jid, "meta")

    def fingerprint(st):
        return st.st_dev, st.st_ino, st.st_ctime_ns, st.st_size

    try:
        before = fingerprint(os.stat(path))
        j = jobs.get(d, jid, strict=True)
        after = fingerprint(os.stat(path))
    except FileNotFoundError:
        return None, None         # completed pruning can legitimately remove a job
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        raise Refused("failed", "could not read the Hub job record; retry shortly") from None
    if before != after or j is None:
        raise Refused("failed", "the Hub job record changed while reading; retry shortly")
    kind = j.get("name")
    began = j.get("started")
    if not isinstance(kind, str) or not (type(began) in (int, float) and 0 <= began < 100_000_000_000):
        raise Refused("failed", "the Hub job record is incomplete; retry shortly")
    source = json.dumps([os.path.realpath(d), jid, kind, began, *after], separators=(",", ":")).encode()
    return j, hashlib.sha256(source).hexdigest()[:24]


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
    lines = data[-LOG_PREVIEW:].decode("utf-8", "replace").splitlines()
    return "\n".join([P.log_line(ln) for ln in lines if not ln.startswith(P.XFER_CLOCK)][-50:])


def transfer_log(now, job, d=None, *, record=None):
    import cfg
    if not re.fullmatch(r"[1-9][0-9]{0,18}", job):
        raise Refused("bad_request", "job must be a positive job number")
    if record is not None and not re.fullmatch(r"[0-9a-f]{24}", record):
        raise Refused("bad_request", "record must be a valid transfer record identifier")
    d = d or cfg.state(P.JOBS)
    jid = int(job)
    j, ref = displayed_job(d, jid)
    if not j or j.get("step") == P.ENV_BUILD or record is not None and record != ref:
        raise Refused("not_found", f"no current transfer record for job {jid}")
    data = read_log(d, jid, LOG_PREVIEW, starting=j["state"] == "running")
    if displayed_job(d, jid)[1] != ref:
        raise Refused("not_found", f"the transfer for job {jid} changed; refresh history")
    return cut(P.API_TRANSFER_LOG, dict(version=P.API_VERSION, now=epoch(now), id=jid, record=ref, log=recent_log(data)))


def moving(text):
    """A transfer job's log (proto.XFER_* lines after the time) -> the API_TRANSFER fields read from it."""
    import hashlib
    start, moved = (re.compile(r) for r in P.XFER_READ)
    clock = re.compile(re.escape(P.XFER_CLOCK) + r"(\d{1,11}(?:\.\d{1,6})?) ([0-9a-f]{20})")
    out = dict(moved=None, total=None, speed=None, average=None, last=None, sent=0, batches=0, clocked=False)
    batch, seen, round_base, round_at, stamp = None, [], 0, None, None
    for ln in text.splitlines():
        if tag := clock.fullmatch(ln):
            stamp = float(tag[1]), tag[2]
            continue
        clocked = stamp is not None and hashlib.sha256(ln.encode("utf-8","replace")).hexdigest()[:20] == stamp[1]
        t, body = (stamp[0] if clocked else epoch(ln[:19])), ln[20:]
        stamp = None
        if t is None:
            continue
        if m := start.match(body):
            batch, seen, round_base, round_at = (t, int(float(m["gb"]) * 1e9), clocked), [], 0, None
        elif m := re.fullmatch(r"transfer round \d+ from (\d+) bytes", body):
            round_base, round_at, seen = int(m[1]), (t,clocked), []
        elif m := moved.match(body):
            seen.append((t, int(float(m["moved"]) * 1e9), int(float(m["total"]) * 1e9), clocked))
        elif body.startswith(P.XFER_DONE):
            exact = re.search(r" \(bytes sent: (\d+)\)$", body)
            out["sent"] += int(exact[1]) if exact else batch[1] if batch else seen[-1][2] if seen else 0
            out["batches"] += 1
            batch, seen, round_base, round_at = None, [], 0, None
    if seen:
        t, b, total, precise = seen[-1]
        began = round_at if round_at is not None else (batch[0],batch[2]) if batch else None
        previous = seen[-2] if len(seen) > 1 else None
        out.update(moved=b, total=total, last=epoch(t), clocked=precise,
                   average=int(b / (t - began[0])) if began and precise == began[1] and t > began[0] else None,
                   speed=(int((b - previous[1]) / (t - previous[0]))
                          if previous and precise == previous[3] and t > previous[0] and b >= previous[1] else None))
        out["sent"] += round_base + b
    elif batch:
        out.update(moved=0, total=batch[1])
        out["sent"] += round_base
    out["batch_started"] = epoch(batch[0]) if batch and batch[2] else None
    return out


def transfers(now, d=None):
    """d: the hub's jobs dir (tests pass their own)."""
    import cfg
    import backup
    d = d or cfg.state(P.JOBS)
    machines = cfg.mtab()
    enabled = set(backup.targets(machines))
    store = machines.store()
    host = machines.MACHINES[store].get("backup_host") or store
    rows, backups, history = [], {}, []
    for j, ref in displayed_jobs(d):
        if j.get("step") == P.BACKUP and j.get("to") in enabled and j["state"] != "lost":
            b = backups.setdefault(j["to"], dict(machine=j["to"], success=None))
            if j["state"] == "done":
                b["success"] = epoch(j.get("ended"))
            b.update(state=j["state"], next=epoch(j["started"] + P.BACKUP_EVERY))
        if j.get("step") == P.ENV_BUILD:
            continue
        job = dict(id=j["id"], name=j["name"], step=j.get("step"), to=j.get("to"), label=j.get("label"), started=epoch(j.get("started")), record=ref)
        if j["state"] != "running":
            history.append(cut(P.API_TRANSFER_HISTORY, dict(job, state=j["state"], ended=epoch(j["ended"]), rc=j["rc"])))
            continue
        data = read_log(d, j["id"], XFER_LOG, starting=True)
        text = data.decode("utf-8", "replace")
        last = text.rstrip().splitlines()[-1] if text.strip() else ""
        waiting = None
        channel = j.get("to")
        receiving = job["step"] == "relay_fetch"
        if m := re.search(r"another tunnel transfer to (\S+) is running", last):
            channel, waiting = m[1], "transfer"
        elif "another transfer to " in last and "waiting for it" in last:
            waiting = "staging"
        elif "backup waiting for task transfers" in last:
            waiting = "foreground"
        elif m := re.search(r"tunnel transfer of .*? GB (to|from) ([^: ]+):", text[text.rfind("tunnel transfer of "):]):
            receiving, channel = m[1] == "from", m[2]
        source, destination = (channel, host) if receiving else (host, channel)
        key = j.get("key") if job["step"] in ("relay_stage", "relay_fetch") else None
        rows.append(cut(P.API_TRANSFER, dict(job, **moving(text), waiting=waiting, channel=channel, log=recent_log(data),
                                             key=key, source=source, destination=destination)))
    history.sort(key=lambda j: (j["ended"] or j["started"] or 0, j["id"]), reverse=True)
    return cut(P.API_TRANSFERS, dict(head(now), transfers=rows, backups=list(backups.values()), history=history))


def job_row(j, ref):
    return dict(id=j["id"], record=ref, name=j["name"], step=j.get("step"), to=j.get("to"),
                key=j.get("key") if j.get("step") in P.TASK_TRANSFER_STEPS else None,
                envs=j.get("envs") or [], label=j.get("label"), state=j["state"],
                started=epoch(j.get("started")), ended=epoch(j.get("ended")), rc=j.get("rc"))


def jobs_page(now, d=None):
    import cfg
    import hubstate
    sites, errors = hubstate.view_sites()
    executors = []
    for name in cfg.mtab().executors():
        s = sites.get(name) or {}
        t = epoch(s.get("time"))
        executors.append(dict(name=name, scheduler=cfg.mtab().machine(name).get("scheduler"), read=t, stale=not t or epoch(now) - t >= P.SITE_FRESH or name in errors,
                              workers=s.get("worker_jobs"), slurm=s.get("squeue")))
    rows = [job_row(j, ref) for j, ref in displayed_jobs(d or cfg.state(P.JOBS))]
    rows.sort(key=lambda x: (x["state"] != "running", -x["started"], -x["id"]))
    return cut(P.API_JOBS, dict(head(now), jobs=rows, executors=executors))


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
        if len(data) > LOG_PREVIEW:
            data = data.partition(b"\n")[2]
        log = recent_log(data)
    except Refused as exc:
        if exc.kind != "not_found":
            raise
        log = None
    if displayed_job(d, jid)[1] != ref:
        raise Refused("not_found", "Job record changed. Refresh the jobs list.")
    return cut(P.API_JOB_PAGE, dict(head(now), job=job_row(j, ref), log=log))


def activity(now, source=None, site=None, key=None):
    import cfg
    import events
    import intents
    import problems
    import switches
    db = problems.open_db(write=False)
    if db is None:
        raise Refused("failed", "Scheduler history is unavailable")
    try:
        probs, checked = problems.problems(db)
        issues = [dict(id=r["id"], level=r["level"], text=r["plain"] or r["msg"], since=epoch(r["first"]),
                       active=r["active"]) for r in problems.problem_rows(probs, everything=True)]
        recent = events.query(db, source=source, site=site, key=key, limit=150)
        log = [dict(at=epoch(r["t"]), source=r["source"], site=r["site"], key=r["key"], kind=r["kind"],
                    level=r["level"], message="\n".join(map(P.log_line, r["msg"].splitlines()))[:1500]) for r in reversed(recent)]
        sources = [r[0] for r in db.execute("SELECT DISTINCT source FROM log ORDER BY source")]
        ops = [cut(("id","key","kind","t","note","by","deadline"), r) for r in intents.rows(db)]
        return cut(P.API_ACTIVITY, dict(head(now), checked=epoch(checked), switches=switches.rows(), intents=ops,
                                        problems=issues, events=log, sources=sources, automatic=cfg.auto("advance")))
    finally:
        db.close()


DOCS = dict(index=index, summary=summary, tasks=tasks, task=task, transfers=transfers, transfer_log=transfer_log,
            workflows=workflows, jobs=jobs_page, job=job_page, activity=activity)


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
    name, params = argv[0], {}
    try:
        for a in argv[1:]:
            k, eq, v = a.partition("=")
            if not eq or not re.fullmatch(P.API_NAME, k):
                raise Refused("bad_request", f"not <parameter>=<value>: {a}")
            if k in params:
                raise Refused("bad_request", f"{k} is given twice")
            params[k] = v
        out(get(name, params))
        return 0
    except Refused as e:
        out(refusal(e.kind, e.text))
        return CODES[e.kind]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

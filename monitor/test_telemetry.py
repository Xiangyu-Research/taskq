"""Overview time series and resource accounting on an isolated hub."""
import json
import os
import sys
from datetime import datetime, timedelta
from unittest.mock import patch

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "queue", "testdata")]
import fixture  # noqa: E402
D = fixture.use_hub()
import hubapi  # noqa: E402
import jobs  # noqa: E402
import overview  # noqa: E402
import proto as P  # noqa: E402
import telemetry as T  # noqa: E402
import workload as W  # noqa: E402

ok = fixture.ok
now = datetime(2028, 3, 31, 12)
at = int(now.timestamp())
db = D.connect(create=True)
directory = fixture.tmpdir()


def sample(key, offset, word, share=None, added=1):
    details = dict(word=word)
    if share is not None:
        details.update(gpu_share=share)
    state = "done" if word == "done" else "claimed"
    db.execute("INSERT INTO progress(key,added,t,state,site,data) VALUES(?,?,?,?,?,?)",
               (key, added, at+offset, state, "site-res", json.dumps(details)))
    db.commit()


sample("baseline", -4000, "pending")
sample("baseline", -3600, "done")
sample("resumed", -3400, "ready")
sample("resumed", -3200, "running", 0.5)
sample("resumed", -3100, "overdue")
sample("resumed", -3000, "stopped")
sample("resumed", -900, "running", 1)
sample("resumed", -800, "back")
sample("resumed", -700, "done")
sample("resumed", -500, "pending")
sample("resumed", -400, "done")
sample("resumed", -300, "ready", added=2)
sample("resumed", -130, "running", 0, added=2)
sample("resumed", -60, "done", added=2)
sample("old", -50, "done")
sample("open", -80, "running", 1)
sample("future", -10, "ready")
sample("future", 2, "done")
doc = hubapi.history(now)
series = doc["series"]
ok("windows have an opening balance and minute/hour/day/month boundaries, including leap month ends",
   tuple(doc) == P.API_HISTORY and [len(series[k]) for k in ("hour","day","week","month","year")] == [61,25,8,32,13]
   and series["year"][-2][0] == (now-timedelta(days=31)).timestamp())
ok("completion at the boundary is already in the opening balance; per-submission deduplication and distinct resubmissions",
   series["hour"][0][1:] == [1,0] and series["hour"][-2][1:] == [3,200]
   and all(rows[-1][1:] == [3,200] for rows in series.values()) and doc["incomplete"] == 1, series["hour"][-2:])
ok("GPU time uses the given worker, distinguishes CPUs and does not guess a mixed worker's type",
   W.gpu_share("site-res", worker="site-res-gpu0") == 1 and W.gpu_share("site-res", "cpu") == 0
   and W.gpu_share("site-res") is None and W.gpu_share("site-slurm") == 1)
row = dict(key="k", added=1, state="claimed", where="site-slurm", word="running", step="sim", frac=0, epochs=0, total=100)
with patch.dict(W.M.MACHINES["site-slurm"]["jobs"]["gpu"], slots=2):
    record = overview.progress_record(row, task={"spec":{"device":"gpu"}})
ok("persist the share used at run time even if the slot configuration later changes", record["data"]["gpu_share"] == .5)

ok("broken optional diagnostics cannot hide capacity or the task list",
   T.usage("site-res", dict(resources="bad", worker_usage=1), [])[1]["util"] is None)
cards = [dict(index=0, util=100, used=4000, total=6000), dict(index=1, util=20, used=3000, total=7000)]
sample_site = dict(time=at, resources=dict(gpus=cards), tasks={"a": dict(state="claimed", worker="site-res-gpu1")},
                   worker_usage=[dict(worker="site-res-gpu1", sampled=at-P.WORKER_USAGE_FRESH-1, gpu_util=60)])
only_one = T.enabled_workers("site-res", [dict(name="drain",target="site-res/gpu0")], at)
ok("ignore stale worker metrics and exclude closed cards from both instantaneous and historical readings",
   T.usage("site-res", sample_site, only_one)[1] == dict(util=20, used=3000, total=7000))
opened = T.enabled_workers("site-res", [], at)
ok("idle devices do not dilute utilization", T.usage("site-res", sample_site, opened)[1]["util"] == 20)
sample_site["tasks"]["b"] = dict(state="claimed", worker="site-res-gpu0")
sample_site["tasks"]["c"] = dict(state="claimed", worker="site-res-gpu0")
ok("average by busy GPU, not by task", T.usage("site-res", sample_site, opened)[1]["util"] == 60)
ok("no running task gives no GPU utilization", T.usage("site-res", dict(sample_site, tasks={}), opened)[1]["util"] is None)
with patch.dict(T.M.MACHINES["site-res"]["workers"][1], window=("21:00","09:00")):
    ok("a worker outside its window is excluded even before the drain is recorded",
       T.enabled_workers("site-res", [], at) == only_one and len(T.enabled_workers("site-res", [], at+12*3600)) == 3)
    extra = dict(name="window-override", target="site-res/gpu0", value="always", until=at+60)
    ok("temporary hours affect only the selected card in telemetry",
       len(T.enabled_workers("site-res", [extra], at)) == 3 and T.enabled_workers("site-res", [extra], at+60) == only_one)
sample_site["tasks"] = {"x": dict(state="claimed", worker="a")}
sample_site["squeue"] = [["a", "", "RUNNING"], ["b", "", "PENDING"]]
sample_site["worker_usage"] = [dict(worker=job, gpu_util=util, gpu_used=100, gpu_total=1000, sampled=at)
                               for job, util in (("a", 0), ("b", 40), ("c", 50))]
ok("only running allocations supply cluster metrics, even with reports from previous jobs",
   T.usage("site-slurm", sample_site, [])[1] == dict(util=0, used=100, total=1000))
ok("GPU memory requires a matched numerator and denominator",
   T.gpu_summary([dict(used=400),dict(total=900)]) == dict(util=None, used=None, total=None))

live = dict(id=42, attempt="a"*24, started=at-1000, state="running", step="relay_fetch", to="site-slurm")
filename = jobs.path(directory, 42, "xfer")


def send(ago, start, n, receiving):
    with patch.dict(os.environ, TASKQ_XFER=json.dumps([filename, live["started"]])), patch.object(jobs.time, "time", return_value=at-ago):
        jobs.transfer_update(dict(phase="copying", channel="site-slurm", last=at-ago, stream_started=at-start,
                                  traffic=n, moved=n, receiving=receiving, round=0))


def read(n):
    sample_tasks = {i:dict(worker=f"site-res-gpu{i}",state="claimed") for i in range(2)}
    return {"site-res":dict(time=at-n,tasks=sample_tasks,resources=dict(cpu=20 if n else 0,gpus=[dict(util=40),dict(util=60)])),
            "site-slurm":dict(time=at-n,worker_usage=[dict(worker="a",tasks=["x"],cpu=100,cpus=1,gpu_util=40,sampled=at-n),
                                                    dict(worker="b",cpu=0,cpus=3,gpu_util=None,sampled=at-n)])}


send(180, 200, 120, True)
send(180, 200, 120, True)
T.record(db, at-180, read(180), [live], directory)
send(180, 200, 130, True)
send(60, 200, 150, True)
send(60, 70, 1000, False)
write = T.D.set_meta
def interrupt(conn, key, value):
    if key == T.CURSOR:
        raise OSError("interrupted cursor")
    write(conn, key, value)
with patch.object(T.D, "set_meta", interrupt):
    try:
        T.record(db, at-60, read(180), [live], directory)
    except OSError:
        pass
    else:
        raise AssertionError("expected interruption after bucket writes")
assert list(T.D.get_meta(db, T.CURSOR)["jobs"].values()) == [[120, False]]
T.record(db, at-60, read(180), [dict(live,state="lost")], directory)
T.record(db, at, read(0), None, directory)
doc = hubapi.history(now)
samples = doc["samples"]["hour"]
res, slurm = samples["machines"][:2]
ok("a repeated site snapshot counts once, zero is a reading and gaps stay empty",
   res["cpu"]["mean"] == 10 and res["gpu"]["mean"] == 50 and res["cpu"]["values"][-3:] == [None,None,0])
ok("cluster utilization is weighted by allocated CPU count and ignores missing GPU metrics",
   slurm["cpu"]["mean"] == 25 and slurm["gpu"]["mean"] == 40)
routes = {(r["source"], r["destination"]):r["bytes"] for r in samples["routes"]}
ok("traffic counts increments across snapshots once per stream and keeps the two directions after job removal",
   routes["site-slurm","hub"][-4:] == [130,0,20,0] and sum(routes["hub","site-slurm"]) == 1000 and
   all(sum(sum(r["bytes"]) for r in s["routes"]) == 1150 for s in doc["samples"].values()), routes)
ok("a total alone cannot establish a transfer time or direction", not list(T.traffic(live, dict(sent=200,last=at), 10)))
snap = jobs.read_json(filename)
identity = live["attempt"]
finished = dict(live, state="failed", rc=1)
for bad in (dict(snap, traffic_bins=snap["traffic_bins"][1:]), dict(snap, sent=None),
            dict(snap, model=3), dict(started=live["started"], phase="scanning", sent=1)):
    jobs.write_json(filename, bad)
    T.record(db, at, {}, [finished], directory)
    cursor = T.D.get_meta(db, T.CURSOR)
    assert identity in cursor["unknown"] and not cursor["jobs"][identity][1]
jobs.write_json(filename, snap)
T.record(db, at, {}, [finished, finished], directory)
T.record(db, at, {}, [finished], directory)
assert sum(sum(r["bytes"]) for r in hubapi.history(now)["samples"]["hour"]["routes"]) == 1150
assert T.D.get_meta(db, T.CURSOR)["jobs"][identity] == [1150, True]
ok("truncated bins and invalid samples never close a cursor", True)
# Two enabled resident GPUs (one idle), one Slurm GPU and different CPU core counts.
sites = read(-60)
sites["site-res"]["resources"].update(cpus=8, gpus=[dict(util=0), dict(util=80), dict(util=99)])
sites["site-res"]["tasks"] = {}
T.record(db, at+60, sites, [], directory)
sites = read(-120)
with patch.object(T, "enabled_workers", return_value=[]):
    T.record(db, at+120, sites, [], directory)
fleet = hubapi.history(now+timedelta(minutes=2))["samples"]["hour"]["utilization"]
ok("overview averages enabled cards, including 0%, and excludes a machine with no open GPU",
   fleet["gpu"]["values"][-3:] == [46.67, 40, 40], fleet)
ok("overview weights CPUs by cores and retains a CPU-only machine",
   fleet["cpu"]["values"][-2:] == [21.67, 24], fleet)
old = T.aggregate([(60, dict(usage={"site-res":[0,1,0,0], "site-slurm":[50,1,80,1]}, traffic={}))], [0,60,120])
ok("old machine readings keep missing devices and missing intervals distinct from idle ones",
   old["utilization"]["gpu"]["values"] == [80, None] and old["utilization"]["cpu"]["values"] == [25, None])
T.record(db, at+2*86400, read(-2*86400), [], directory)
ok("minute history expires independently of hour history",
   D.get_meta(db,T.bucket_key(T.MINUTE,at)) is None and D.get_meta(db,T.bucket_key(T.HOUR,at)) is not None)
db.close()
fixture.finish()

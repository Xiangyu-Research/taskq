#!/usr/bin/env python3
"""health.probe_script / probe_ok / jobs_of: run the probe script with bash on this machine (no network): boot time, disk, GPU log,
worker jobs, truncated output, ssh failure."""
import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "queue", "testdata"))
import fixture  # noqa: E402
T = fixture.tmpdir(prefix="probe_")
os.environ.update(HOME=T, TASKQ_STATE=os.path.join(T, "state"))
HERE = os.path.dirname(os.path.abspath(__file__))

fixture.use()
sys.path.insert(0, HERE)
import health  # noqa: E402


def run(script):
    r = subprocess.run(["bash", "-s"], input=script, capture_output=True, text=True, timeout=30)
    return r, dict(ln.split("|", 1) for ln in r.stdout.splitlines() if "|" in ln)


health.GPU_PROBE = "true"
r, lines = run(health.probe_script(dict(disk=[T, 50, 10], gpu_log=True), observe=True))
assert health.probe_ok(r.returncode, r.stdout), (r.returncode, r.stdout)
assert lines["DISK"].strip().isdigit() and "GPULOG" not in lines and "GPULOGAGE" not in lines and "JOBS" not in lines, r.stdout
up = subprocess.run(["uptime", "-s"], capture_output=True, text=True).stdout.strip()
assert lines["BOOT"] == up, (lines["BOOT"], up)
print("PASS:real run: reachable, boot time (uptime -s only), disk free, no reading for an absent GPU log directory; no JOBS line without a jobs command")
import time  # noqa: E402
st = os.path.join(T, "mroot", "state")
os.makedirs(os.path.join(st, "gpu_usage"))
r, lines = run(health.probe_script(dict(disk=None, gpu_log=True, root="~/mroot"), observe=True))
assert lines["GPULOG"] == "" and lines["GPULOGAGE"] == "missing", r.stdout
with open(os.path.join(st, "gpu_usage", time.strftime("gpu_%Y-%m.csv")), "w") as f:
    f.write("time,gpu\n2026-01-02 03:04:05,0\n")
script = health.probe_script(dict(disk=None, gpu_log=True, root="~/mroot"), observe=True)
assert "~/mroot/state/" in script and "'~" not in script, script
r, lines = run(script)
assert lines["GPULOG"] == "2026-01-02 03:04:05" and int(lines["GPULOGAGE"]) >= 0, r.stdout
script = health.probe_script(dict(disk=None, gpu_log=True, root=None), observe=True)
for base, stamp in [(".local/state/taskq", "old"), (".taskq/state", "new")]:
    logs = os.path.join(T, base, "gpu_usage")
    os.makedirs(logs)
    with open(os.path.join(logs, time.strftime("gpu_%Y-%m.csv")), "w") as f:
        f.write(f"{stamp},0\n")
    r, lines = run(script)
    assert lines["GPULOG"] == stamp, r.stdout
print("PASS:GPU records read from the machine's own state dir (its root's state/, else the state dir)")
import jobs as JB  # noqa: E402
jd = os.path.join(T, "jobs")
jid = JB.start(jd, "gpu1", "true")
t0 = time.time()
while JB.get(jd, jid)["state"] == "running" and time.time() - t0 < 10:
    time.sleep(0.05)
lister = f"{sys.executable} {os.path.join(health.CORE, 'queue', 'jobs.py')} list {jd} --json"
r, lines = run(health.probe_script(dict(disk=None, gpu_log=False), jobs=lister))
got = health.jobs_of(lines)
assert health.probe_ok(r.returncode, r.stdout) and [(j["id"], j["name"], j["state"]) for j in got] == [(jid, "gpu1", "done")] \
    and "JOBS" not in lines, r.stdout
r, lines = run(health.probe_script(dict(disk=None, gpu_log=False), jobs="false"))
assert health.probe_ok(r.returncode, r.stdout) and health.jobs_of(lines) is None, r.stdout
print("PASS:worker jobs: the jobs command's JSON comes back on the JOBS line (jobs_of reads it); a failing command reads as unknown (None)")
assert not health.probe_ok(0, "") and not health.probe_ok(255, r.stdout) and not health.probe_ok(0, "DISK|1\n")
print("PASS:truncated output (no BOOT line) or ssh FAIL: counts as unreachable")
print("All passed")

#!/usr/bin/env python3
"""The commands in the example project's README work: run on a copy of example/ in its own git repo (origin/main is its HEAD,
so taskq add's preflight reads this tree, not upstream), in a temp HOME, no other machines.  python3 queue/test_example.py"""
import json
import os
import shutil
import subprocess
import sys
import tempfile

CORE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HOME = tempfile.mkdtemp(prefix="tq_example_")
ENV = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "HOME": HOME}
EXAMPLE = os.path.join(HOME, "example")
shutil.copytree(os.path.join(CORE, "example"), EXAMPLE)
GIT = dict(ENV, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
for c in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "example"], ["update-ref", "refs/remotes/origin/main", "HEAD"]):
    subprocess.run(["git", *c], cwd=EXAMPLE, env=GIT, check=True, capture_output=True)
fails = 0


def ok(what, cond):
    global fails
    print(("PASS:" if cond else "FAIL:") + what)
    fails += 0 if cond else 1


def tq(*args):
    r = subprocess.run([sys.executable, os.path.join(CORE, "bin", "taskq"), "--project", EXAMPLE, *args], cwd=CORE, env=ENV,
                       capture_output=True, text=True, timeout=300)
    if r.returncode:
        print(f"  taskq {' '.join(args)} → {r.returncode}\n{r.stdout}{r.stderr}")
    return r


def queued():
    r = tq("status", "--json")
    return sorted(t["key"] for t in json.loads(r.stdout.split(" ", 1)[1])["tasks"]) if r.returncode == 0 else None


try:
    os.makedirs(os.path.join(HOME, "taskq-example", "data"))
    r = tq("check", "--quick")
    ok("check --quick: no problems", r.returncode == 0 and "no problems" in r.stdout)
    r = tq("exp", "tasks")
    ok("exp tasks: two experiments expand to 5 tasks", r.returncode == 0 and len(r.stdout.split("\n")) - 1 == 5)
    r = tq("add", "--exp", "small")
    ok("add --exp small: 2 added", r.returncode == 0 and r.stdout.count("added:") == 2)
    ok("the queue lives in the example's own state dir", os.path.isfile(os.path.join(HOME, ".local", "state", "taskq-example", "taskq.db")))
    ok("status --json: the 2 tasks in the hub queue", queued() == ["count/small/0", "count/small/1"])
    r = tq("status")
    ok("status (the hub's summary): machines and progress per step", r.returncode == 0 and "Machines" in r.stdout and "Progress (done / all)" in r.stdout)
    r = tq("show", "count/small/0", "--spec")
    ok("show: the command is filled from the recipe", r.returncode == 0 and "bash bin/count.sh 100 {data}/results/small/seed_0" in r.stdout)
    r = tq("plan")
    ok("plan: executors unreachable, no bundle on the store yet (cannot check results), nothing changes",
       r.returncode == 0 and "unreachable" in r.stdout and "cannot check results" in r.stdout and "not queueing this pass" in r.stdout
       and all(f"== {x}" in r.stdout for x in ("problems (", "downstream steps", "send tasks")))
    r = tq("rm", "count/small/0", "count/small/1")
    ok("rm: removed", r.returncode == 0 and queued() == [])
    data = os.path.join(HOME, "taskq-example", "data", "results", "x")
    r = subprocess.run(["bash", "bin/count.sh", "25", data], cwd=EXAMPLE, capture_output=True, text=True)
    ok("count.sh: writes DONE and progress when finished", r.returncode == 0 and os.path.isfile(os.path.join(data, "DONE"))
       and open(os.path.join(data, "PROGRESS.json")).read().strip() == '{"done": 25, "total": 25}')
finally:
    shutil.rmtree(HOME, ignore_errors=True)
print("\nall pass" if not fails else f"\n{fails} failed")
sys.exit(1 if fails else 0)

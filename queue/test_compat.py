#!/usr/bin/env python3
"""Pinned worker interfaces, bidirectional bundle and same-database rollback tests."""
import io
import json
import os
import sqlite3
import subprocess
import sys
import tarfile

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
BIN = os.path.join(CORE, "bin", "taskq")
from testdata import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, HERE)
import proto  # noqa: E402

BASELINE = "12e27a1cba7d46fa2f82ca719df0a5daf5afead1"

# ---------------- pinned: written here on purpose, not read from proto.py ----------------
VERSION = 2
MARK = "@@JSON "
STATUS_TOP = ("version", "enabled", "tasks", "recent_failures", "paused", "recent_skips")
STATUS_TASK = ("order", "nice", "key", "exp", "recipe", "params", "spec", "added", "state", "note", "worker", "host", "since",
               "assigned", "input_since", "beat", "log_age", "task_log_age", "out_age", "failures", "skipped_by", "progress", "stall")
COLLECT_IN = ("key", "out", "done", "log", "progress", "info", "metrics")  # spec fields the hub sends to collect
COLLECT_TOP = ("version", "tasks", "seglogs")  # always there; "stuck" and "errors" only when there are some
COLLECT_TASK = ("runs", "final", "metrics", "debug")
SEGLOG = ("name", "first", "trained")
WORKER_RC = dict(next_ok=0, nothing=10, wait=11, paused=12, lost=13, refused=3)  # taskq worker next; beat --strict (lost); a lease edit without its token (refused)
MISSING_NOT_OURS = 1  # taskq worker missing on a claim that is not ours
LAUNCHER = "scripts/taskq/queue/worker_start.sh"  # queued Slurm jobs start <root>/code/current/<this>
HANDOFF_V = 1  # the handoff an old consumer gives the new one on a bundle switch

T = fixture.tmpdir(prefix="test_compat_")
PROJ = os.path.join(T, "proj")
fixture.write(os.path.join(PROJ, ".taskq.toml"), f'config = "{fixture.CONFIG}"\nplugins = ["{fixture.PLUGINS}"]\n')
MACHINE = "site-slurm"  # the queue is this executor's own queue (R/queue); the name exists in the old test config too
RUN_TASK = fixture.write(os.path.join(T, "run_task_stub.sh"), "#!/bin/bash\nexit 0\n")

# A worker without its main loop: the given core's consume.Worker, its queue methods called step by step. argv: queue dir of that
# core, the taskq.py its tq / claim call, steps (JSON). Prints one line "@@RESULT <JSON>": one result per step.
DRIVER = r'''
import json, os, sys
qdir, taskq_py, steps = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
sys.path.insert(0, qdir)
import consume as C
C.TASKQ, C.RUN_TASK = taskq_py, os.environ["COMPAT_RUN_TASK"]
w = C.Worker.__new__(C.Worker)
w.t0 = w.changed = int(C.time.time())
w.data, w.get_end, w.pad_base = os.environ["TASKQ_DATA"], None, None
w.W, w.device, w.envs = os.environ["COMPAT_WORKER"], "cpu", "base,alt"
w.task_cpus, w.mem_mb, w.slots, w.gpu_gb, w.tag_each, w.PATIENCE = 2, 4096, 2, 8.0, True, 0
if os.environ.get("COMPAT_UNKNOWN"):
    w.mem_mb = w.gpu_gb = None
w.mem_alloc, limit = None, w.mem_mb
C.C.memory_limit_mb = lambda allocated=None: limit
w.tok, w.later, w.excl, w.fail_at, w.runs = {}, {}, [], [], {}
w.idle_since, w.own, w.FAIL_RETRY, w.EARLY_FAIL, w.FAIL_WINDOW, w.MAX_OWN_FAIL = 0, 0, 1800, 600, 3600, 2
def lease(r):
    w.tok[r.key] = r.token
    return [r.key, r.token]

res = []
for st in steps:
    m, a = st[0], st[1:]
    if m == "claim":
        rc, out, err = w.claim(a[0])
        if rc == 0:
            w.start(out)
            r = list(w.runs.values())[-1]
            res.append([rc, *lease(r)])
        else:
            res.append([rc, out or "", err[-300:]])
    elif m == "tq":
        res.append(w.tq(*a, quiet=True, token=w.tok[a[1]]))
    elif m == "fail":
        res.append(w.fail(a[0], a[1], 99999, C.Run(None, a[0], token=w.tok[a[0]])))
    elif m == "token":
        w.tok[a[0]] = a[1]
        res.append(None)
    elif m == "exclude":
        w.exclude(a[0])
        res.append(None)
    elif m == "handoff":
        res.append(json.dumps(w.handoff()))
    elif m == "adopt":
        w.take(C.decode_handoff(a[0]))  # codec test; test_cutover runs real exec and checks parent
        res.append([lease(r) for r in w.runs.values()])
for r in w.runs.values():
    if getattr(r, "proc", None):
        r.proc.wait()
print("@@RESULT " + json.dumps(res))
'''
DRIVER_PY = fixture.write(os.path.join(T, "driver.py"), DRIVER)


ok = fixture.ok


def env_for(core, q, data, **kw):
    """Environment for running core's scripts on queue q with data dir data, core's own test config."""
    td = os.path.join(core, "queue", "testdata")
    e = dict(os.environ, TASKQ_CONFIG=os.path.join(td, "config"), TASKQ_PLUGINS=os.path.join(td, "plugins"), TASKQ_DIR=q,
             TASKQ_DATA=data, TASKQ_MACHINE=MACHINE, COMPAT_RUN_TASK=RUN_TASK,
             PYTHONDONTWRITEBYTECODE="1")
    e.update(kw)
    return e


def run(argv, env, stdin=None, cwd=None):
    return fixture.run(*argv, env=env, input=stdin, timeout=300, cwd=cwd or T)


def marked(out):
    """The @@JSON lines of out -> [object]."""
    return [json.loads(ln[len(MARK):]) for ln in out.splitlines() if ln.startswith(MARK)]


def new_queue(name):
    q, data = os.path.join(T, name, "q"), os.path.join(T, name, "data")
    os.makedirs(data)
    fixture.write(os.path.join(q, "tasks.jsonl"))  # this is what executor setup leaves
    return q, data


def add(core, q, data, *keys, extra=()):
    """Add command tasks (device cpu, env base) using each bundle's own executor receive command."""
    env = env_for(core, q, data)
    for k in keys:
        r = run([os.path.join(core, "queue", "testdata", "sample.py"), "spec", f"key={k}", "cmd=true", "env=base",
                 f"out=out/{k}", "done=ok.txt", "device=cpu", *extra], env)
        assert r.returncode == 0, (core, r.stderr[-500:])
        cmd = ([os.path.join(HERE, "testdata", "sample.py"), "seed"] if core == CORE else
               [os.path.join(core, "queue", "taskq.py"), "add", "--nice", "0", "--frozen-stdin"])
        a = run(cmd, env, stdin=r.stdout)
        assert a.returncode == 0, (core, a.stdout[-300:], a.stderr[-500:])


def status(core, q, data, **kw):
    """core's taskq.py status --json -> (whole object, {key: task})."""
    r = run([os.path.join(core, "queue", "taskq.py"), "status", "--json"], env_for(core, q, data, **kw))
    js = marked(r.stdout)
    assert r.returncode == 0 and len(js) == 1, (core, r.returncode, r.stdout[-300:], r.stderr[-500:])
    return js[0], {t["key"]: t for t in js[0]["tasks"]}


def drive(core, taskq_core, q, data, worker, steps, **kw):
    """core's consume.Worker runs steps, its queue calls going to taskq_core's taskq.py -> one result per step."""
    r = run([DRIVER_PY, os.path.join(core, "queue"), os.path.join(taskq_core, "queue", "taskq.py"), json.dumps(steps)],
            env_for(core, q, data, COMPAT_WORKER=worker, **kw))
    res = [json.loads(ln[len("@@RESULT "):]) for ln in r.stdout.splitlines() if ln.startswith("@@RESULT ")]
    assert r.returncode == 0 and len(res) == 1, (core, r.returncode, r.stdout[-1500:], r.stderr[-1500:])
    return res[0]


def missing(old, new, path=""):
    """Dict keys in old that new lacks, at any depth (lists compared item by item) -> ["/tasks[0]/beat", ...]."""
    out = []
    if isinstance(old, dict) and isinstance(new, dict):
        for k, v in old.items():
            out += [f"{path}/{k}"] if k not in new else missing(v, new[k], f"{path}/{k}")
    elif isinstance(old, list) and isinstance(new, list):
        for i, (a, b) in enumerate(zip(old, new)):
            out += missing(a, b, f"{path}[{i}]")
    return out


# ================= pinned =================
ok("pinned exit codes and versions are proto's (status/collect version, @@JSON, worker next/beat, handoff)",
   (proto.VERSION, proto.JSON_MARK, proto.HANDOFF, proto.FORMAT, proto.XFER_MODEL) == (VERSION, MARK, HANDOFF_V, 10, 2)
   and {k: proto.EXIT[k] for k in WORKER_RC} == WORKER_RC)
ok(f"the launcher path inside a bundle is {LAUNCHER}", f"{proto.BUNDLE_CORE}/queue/worker_start.sh" == LAUNCHER
   and os.path.isfile(os.path.join(CORE, "queue", "worker_start.sh")))

# taskq worker next / beat / release / missing: every argument form a worker sends, through bin/taskq, on the current taskq.py
QP, DP = new_queue("pinned")
KEYS = [f"pin/{c}" for c in "abcdefgh"]
add(CORE, QP, DP, *KEYS)
ENVP = env_for(CORE, QP, DP)


def worker(*args, credential=None, **kw):
    return run([BIN, "worker", *args], dict(ENVP, **kw), stdin=credential and credential + "\n", cwd=PROJ)


def claimed(r):
    if r.returncode == 0:
        got = json.loads(r.stdout)
        return got["key"], got["token"]


r = worker("next", "--worker", "pw", "--log-tag", "pw-1", "--envs", "base,alt", "--device", "cpu", "--mem-mb", "2048",
           "--gpu-mem", "8.0", "--free-slots", "1", "--patience-until", "0", "--exclude", "pin/x", "pin/a")
c = claimed(r)
ok("worker next with every option a worker passes: exit 0, a claim with its token; --exclude honoured",
   c is not None and c[0] == "pin/b" and c[1].strip() != "")
tb = c[1] if c else ""
r = worker("next", "--worker", "pw", "--envs", "base", "--device", "cpu", "--exclude")
c = claimed(r)
ok("worker next with an empty --exclude: claims the next task", c is not None and c[0] == "pin/a")
ta = c[1] if c else ""
r = worker("next", "--worker", "pw", "--envs", "nothing-here")
ok(f"worker next with no task for these envs: exit {WORKER_RC['nothing']}, prints nothing",
   r.returncode == WORKER_RC["nothing"] and r.stdout == "")
rcs = [worker("beat", "--worker", "pw", "--token", "-", "--strict", "--", "pin/b", credential=tb).returncode,
       worker("beat", "--worker", "pw", "--token", "-", "pin/b", "--strict", credential=tb).returncode,
       worker("beat", "--worker", "pw", "--token", "-", "pin/b", credential=tb).returncode]
rcs.append(run([BIN, "worker", "beat", "--worker", "pw", "--token", "-", "--strict", "--", "pin/b"], ENVP, stdin=tb + "\n", cwd=PROJ).returncode)
ok("worker beat: --strict before or after the key, or left out, or the token on stdin (--token -): exit 0", rcs == [0, 0, 0, 0])
r = worker("beat", "--worker", "other", "--token", "-", "--strict", "--", "pin/b", credential=tb)
ok(f"worker beat --strict on a claim that is not ours: exit {WORKER_RC['lost']}, prints the key",
   r.returncode == WORKER_RC["lost"] and r.stdout.split() == ["pin/b"])
before = status(CORE, QP, DP)[1]["pin/b"]
rcs = [worker(op, "--worker", "pw", *token, *extra, "--", "pin/b").returncode
       for token in ([], ["--token", ""]) for op, extra in (("beat", ["--strict"]), ("release", ["--failed", "x"]), ("release", ["--skip", "x"]),
                                                            ("missing", ["--why", "x"]))]
ok(f"worker beat / release / missing without a token or with an empty one: refused (exit {WORKER_RC['refused']}) with no side effect",
   set(rcs) == {WORKER_RC["refused"]} and status(CORE, QP, DP)[1]["pin/b"] == before, rcs)
for extra, line in [(["--token", tb], ""), (["--token="+tb], ""), (["--token"], ""), (["--token", "-"], ""),
                    (["--token", "-"], "\n"), (["--token", "-"], tb), (["--token", "-", "--bad", tb], tb+"\n"),
                    (["--token", "-", "--token", tb], ""), (["--token", "-", "--lock-wait", tb], tb+"\n")]:
    bad = run([BIN, "worker", "release", "--worker", "pw", "pin/b", *extra], ENVP, stdin=line, cwd=PROJ)
    assert bad.returncode and tb not in bad.stderr + bad.stdout
assert worker("next", "--worker", "pw", "--envs", "base", "--cpus", "8").returncode
ok("bad lease arguments, malformed stdin and retired CPU flag have no effect", status(CORE, QP, DP)[1]["pin/b"] == before)
r = worker("release", "--worker", "pw", "--token", "-", "--lock-wait", "5", "--", "pin/a", credential=ta)
_, st = status(CORE, QP, DP)
ok("worker release --lock-wait: exit 0, the claim is gone", r.returncode == 0 and st["pin/a"]["worker"] is None)


HEAVY = ["res={\"mem\": \"200G\"}"]
QH, DH = new_queue("heavy")
add(CORE, QH, DH, "hv/a", extra=HEAVY)
known = drive(CORE, CORE, QH, DH, "hk", [["claim", "hk-1"]])
unknown = drive(CORE, CORE, QH, DH, "hu", [["claim", "hu-1"]], COMPAT_UNKNOWN="1")
ok("a worker with known memory refuses a task needing more; one that cannot read its memory refuses it too, as unproven", known[0][0] == WORKER_RC["nothing"] and unknown[0][0] == WORKER_RC["nothing"] and '"unproven": 1' in unknown[0][2],
   (known, unknown))


def claim_one():
    c = claimed(worker("next", "--worker", "pw", "--envs", "base", "--device", "cpu", "--exclude", "pin/a", "pin/b"))
    assert c, "worker next claimed nothing"
    return c


k1, t1 = claim_one()
r = worker("release", "--worker", "pw", "--token", "-", "--failed", "exit 1 after 3 s", "--", k1, credential=t1)
_, st = status(CORE, QP, DP)
ok("worker release --failed: exit 0, one failure recorded, claim gone", r.returncode == 0 and st[k1]["failures"] == 1
   and st[k1]["worker"] is None)
k2, t2 = claim_one()
r = worker("release", "--worker", "pw", "--token", "-", "--skip", "needs more memory", k2, credential=t2)
_, st = status(CORE, QP, DP)
ok("worker release --skip (key before the option): exit 0, skipped by this worker", r.returncode == 0 and st[k2]["skipped_by"] == ["pw"])
k3, t3 = claim_one()
r0 = worker("missing", "--worker", "other", "--token", "-", "--why", "x", "--", k3, credential=t3)
r = worker("missing", "--worker", "pw", "--token", "-", "--why", "job pw checked before start", "--", k3, credential=t3)
_, st = status(CORE, QP, DP)
ok(f"worker missing: not our claim -> exit {MISSING_NOT_OURS}; ours -> exit 0, inputs recorded missing, claim gone",
   r0.returncode == MISSING_NOT_OURS and r.returncode == 0 and st[k3]["input_since"] is not None and st[k3]["worker"] is None)
for _ in range(2):
    k, t = claim_one()
    worker("release", "--worker", "pw", "--token", "-", "--failed", "boom", "--", k, credential=t)
r = worker("next", "--worker", "pw", "--envs", "base", "--device", "cpu", TASKQ_DATA=os.path.join(T, "nosuch"))
top, _ = status(CORE, QP, DP)
ok(f"worker next when the data dir cannot be read: exit {WORKER_RC['paused']} (paused); failures alone pause nothing",
   r.returncode == WORKER_RC["paused"] and top["paused"] is False and top["recent_failures"] == 3)

# taskq status --json / taskq spec collect --json: pinned fields present
r = run([BIN, "status", "--json"], ENVP, cwd=PROJ)
js = marked(r.stdout)
s = js[0] if len(js) == 1 else {}
ok(f"taskq status --json: exit 0, one @@JSON line, version {VERSION}, every pinned top-level field",
   r.returncode == 0 and len(js) == 1 and s.get("version") == VERSION and all(x in s for x in STATUS_TOP))
gone = sorted({x for t in s.get("tasks", []) for x in STATUS_TASK if x not in t})
ok(f"taskq status --json: every task has every pinned field, missing: {gone}", s.get("tasks") and not gone)

os.makedirs(os.path.join(DP, "out", "pin", "a"))
with open(os.path.join(DP, "out", "pin", "a", "train.log"), "w") as f:
    f.write("epoch 1\n")
open(os.path.join(DP, "out", "pin", "a", "ok.txt"), "w").close()
os.makedirs(os.path.join(DP, proto.TASK_LOGS))
with open(os.path.join(DP, proto.TASK_LOGS, "pin__a__pw_part1.log"), "w") as f:
    f.write("2026-01-01 00:00:00 start\n")
SPECS = [dict(key="pin/a", out="out/pin/a", done=["ok.txt"], log="*.log", progress=None, info=None, metrics={}),
         dict(key="pin/bad", out=5, done=["ok.txt"], log="*.log", progress=None, info=None, metrics={})]
ok("the collect input holds only the pinned spec fields", all(tuple(x) == COLLECT_IN for x in SPECS))
CIN = json.dumps(dict(specs=SPECS, root=DP))
r = run([BIN, "spec", "collect", "--json"], ENVP, stdin=CIN, cwd=PROJ)
js = marked(r.stdout)
c = js[0] if len(js) == 1 else {}
ta_ = (c.get("tasks") or {}).get("pin/a") or {}
ok(f"taskq spec collect --json: exit 0, one @@JSON line, version {VERSION}, pinned top-level fields, a task with every pinned field",
   r.returncode == 0 and len(js) == 1 and c.get("version") == VERSION and all(x in c for x in COLLECT_TOP)
   and all(x in ta_ for x in COLLECT_TASK) and ta_.get("final") is True)
ok("taskq spec collect --json: each part log with the pinned fields; a spec that cannot be read is in errors",
   c.get("seglogs") and all(x in sl for sl in c["seglogs"] for x in SEGLOG) and "pin/bad" in (c.get("errors") or {}))


# ================= old core =================
def have(commit):
    return subprocess.run(["git", "-C", CORE, "cat-file", "-e", f"{commit}^{{commit}}"], capture_output=True).returncode == 0


def unpack(commit):
    d = os.path.join(T, commit)
    os.makedirs(d)
    tar = subprocess.run(["git", "-C", CORE, "archive", "--format=tar", commit, "queue", "sites", "sync", "monitor", "bin"],
                         capture_output=True, check=True).stdout
    with tarfile.open(fileobj=io.BytesIO(tar)) as tf:
        tf.extractall(d, **({"filter": "data"} if hasattr(tarfile, "data_filter") else {}))
    return d


def old_core_tests(OLDC):
    # the old proto's tables are kept (field names add-only, worker exit codes and handoff version unchanged)
    fields = ("EXIT", "JSON_MARK", "HANDOFF", "BUNDLE_CORE", "VERSION", "STATUS_TOP", "STATUS_FIELDS", "TASK_FIELDS",
              "COLLECT_FIELDS", "COLLECT_TOP", "COLLECT_TASK", "SEGLOG_FIELDS", "HANDOFF_TOP", "HANDOFF_TASK")
    r = run(["-c", "import json, proto, sys; print(json.dumps({k:getattr(proto,k) for k in sys.argv[1:]}))", *fields],
            dict(os.environ), cwd=os.path.join(OLDC, "queue"))
    op = json.loads(r.stdout)
    ov = op["VERSION"]
    lost_ = {t: sorted(set(op[t]) - set(getattr(proto, t))) for t in ("STATUS_TOP", "STATUS_FIELDS", "TASK_FIELDS", "COLLECT_FIELDS",
                                                                     "COLLECT_TOP", "COLLECT_TASK", "SEGLOG_FIELDS", "HANDOFF_TOP",
                                                                     "HANDOFF_TASK") if t in op}
    lost_ = {t: v for t, v in lost_.items() if v}
    ok(f"old proto's status, collect and handoff field tables are in the current proto.py, missing: {lost_}",
       not lost_)
    ok("old proto: same worker exit codes, @@JSON mark and bundle core path; its version is not newer",
       {k: op["EXIT"][k] for k in WORKER_RC} == WORKER_RC and (op["JSON_MARK"], op["HANDOFF"], op["BUNDLE_CORE"])
       == (MARK, HANDOFF_V, proto.BUNDLE_CORE) and ov == VERSION)

    # --- the old worker's queue calls (arguments and exit codes) against the current taskq.py; the claims are the current
    # next's, as next's reply is read only by the worker of the same bundle
    q, d = new_queue("old_worker")
    add(CORE, q, d, "ow/a", "ow/b", "ow/c", "ow/d")

    def take_as(name, **kw):
        c = claimed(run([BIN, "worker", "next", "--worker", name, "--envs", "base", "--device", "cpu"], env_for(CORE, q, d, **kw), cwd=PROJ))
        assert c, "worker next claimed nothing"
        return c

    a1 = take_as("ow")
    res = drive(OLDC, CORE, q, d, "ow", [["token", *a1], ["tq", "beat", "ow/a", "--strict"], ["tq", "release", "ow/a", "--lock-wait", "5"]])
    ok("old worker -> current taskq.py: beats (0) and releases (0) in its own argument order", a1[0] == "ow/a" and res[1:] == [0, 0])
    a2 = take_as("ow")
    res = drive(OLDC, CORE, q, d, "ow", [["token", *a2], ["fail", "ow/a", "exit 1"]])
    b1 = take_as("ow")
    res += drive(OLDC, CORE, q, d, "ow", [["token", *b1], ["tq", "missing", "ow/b", "--why", "job ow checked before start"]])
    c1 = take_as("ow")
    _, st = status(CORE, q, d)
    ok("old worker -> current taskq.py: --failed recorded, missing inputs recorded",
       a2[0] == "ow/a" and st["ow/a"]["failures"] == 1 and b1[0] == "ow/b" and res[3] == 0 and st["ow/b"]["input_since"] is not None
       and c1[0] == "ow/c" and st["ow/c"]["worker"] == "ow" and st["ow/c"]["state"] == "claimed")
    r = run([BIN, "worker", "next", "--worker", "nw", "--envs", "base", "--device", "cpu", "--exclude", "ow/a", "ow/b",
             "ow/d"], env_for(CORE, q, d, TASKQ_STALE_BEAT="0"), cwd=PROJ)
    res = drive(OLDC, CORE, q, d, "ow", [["token", *c1], ["tq", "beat", "ow/c", "--strict"]] +
                [["exclude", k] for k in ("ow/a", "ow/b", "ow/c", "ow/d")] + [["claim", "ow-5"]])
    ok(f"old worker -> current taskq.py: its claim taken over after expiry -> beat --strict {WORKER_RC['lost']}; "
       f"nothing left to claim -> {WORKER_RC['nothing']}",
       claimed(r) and claimed(r)[0] == "ow/c" and res[1] == WORKER_RC["lost"] and res[-1][0] == WORKER_RC["nothing"])

    q, d = new_queue("old_heavy")
    add(CORE, q, d, "oh/a", extra=HEAVY)
    old = drive(OLDC, CORE, q, d, "oh", [["claim", "oh-1"]])
    ok("unknown worker limits: the old worker's stated limits still refuse a larger task on the current taskq.py",
       old[0][0] == WORKER_RC["nothing"], old)

    # --- the old worker with its own taskq.py on a queue the current taskq.py writes and reads
    q, d = new_queue("old_bundle")
    add(CORE, q, d, "ob/a", "ob/b", "ob/c", "ob/d")
    res = drive(OLDC, OLDC, q, d, "ob", [["claim", "ob-1"], ["tq", "beat", "ob/a", "--strict"]])
    _, st = status(CORE, q, d)
    r = run([BIN, "worker", "next", "--worker", "nw", "--envs", "base", "--device", "cpu", "--exclude", "ob/b", "ob/c",
             "ob/d"], env_for(CORE, q, d), cwd=PROJ)
    ok("old taskq.py claims a task the current taskq.py added; the current status --json shows its claim, the current next leaves it",
       res[0][:2] == [0, "ob/a"] and res[1] == 0 and st["ob/a"]["state"] == "claimed" and st["ob/a"]["worker"] == "ob"
       and st["ob/a"]["beat"] and r.returncode == WORKER_RC["nothing"])
    res = drive(OLDC, OLDC, q, d, "ob", [["token", "ob/a", res[0][2]], ["tq", "release", "ob/a"], ["claim", "ob-2"], ["fail", "ob/a", "exit 1"],
                                         ["claim", "ob-3"], ["tq", "missing", "ob/b", "--why", "inputs"]])
    top, st = status(CORE, q, d)
    ok("old taskq.py release / --failed / missing: the current status --json reads its records; the executor timestamp counts as recent",
       res[1] == 0 and res[2][:2] == [0, "ob/a"] and res[4][:2] == [0, "ob/b"] and res[5] == 0 and st["ob/a"]["worker"] is None
       and st["ob/a"]["failures"] == 1 and top["recent_failures"] == 1 and st["ob/b"]["input_since"] is not None)
    res = drive(OLDC, OLDC, q, d, "ob", [["claim", "ob-4"]])
    old_top, _ = status(OLDC, q, d)
    top, _ = status(CORE, q, d)
    gone = missing(old_top, top)
    ok(f"status --json, old vs current on the same queue (claimed, released, failed, missing inputs): no field lost, missing: {gone}", res[0][0] == 0 and old_top["version"] == top["version"] == VERSION and not gone)

    # --- tasks the old taskq.py added, claimed and released by the current worker
    q, d = new_queue("old_tasks")
    add(OLDC, q, d, "ot/a", "ot/b")
    res = drive(CORE, CORE, q, d, "nw", [["claim", "nw-1"], ["tq", "beat", "ot/a", "--strict"], ["fail", "ot/a", "exit 1"],
                                         ["claim", "nw-2"], ["tq", "release", "ot/b"]])
    top, st = status(CORE, q, d)
    gone = sorted({x for t in top["tasks"] for x in STATUS_TASK if x not in t})
    ok(f"tasks added by the old taskq.py: the current worker claims, beats, fails and releases them; status --json complete, missing: {gone}",
       res[0][:2] == [0, "ot/a"] and res[1] == 0 and res[3][:2] == [0, "ot/b"] and res[4] == 0 and st["ot/a"]["failures"] == 1
       and st["ot/b"]["worker"] is None and not gone)

    # --- collect --json, old vs current on the same input
    collect_tests(OLDC)


def handoff_tests(sender, receiver, direction):
    q, d = new_queue(direction)
    add(sender, q, d, "ho/a")
    idle, launch, handoff = drive(sender, sender, q, d, "hw", [["handoff"], ["claim", "hw-switch"], ["handoff"]])
    empty, adopted, beat, release = drive(receiver, receiver, q, d, "hw", [["adopt", idle], ["adopt", handoff],
                                              ["tq", "beat", "ho/a", "--strict"], ["tq", "release", "ho/a"]])
    ok(f"{direction}: idle and occupied handoff preserve lease ownership",
       empty == [] and launch[:2] == [0, "ho/a"] and adopted == [["ho/a", launch[2]]] and launch[2]
       and beat == release == 0 and status(sender, q, d)[1]["ho/a"]["worker"] is None)


def collect_tests(OLDC):
    env_o, env_n = env_for(OLDC, QP, DP), env_for(CORE, QP, DP)
    ro = run([os.path.join(OLDC, "queue", "spec.py"), "collect", "--json"], env_o, stdin=CIN)
    rn = run([os.path.join(CORE, "queue", "spec.py"), "collect", "--json"], env_n, stdin=CIN)
    jo, jn = marked(ro.stdout), marked(rn.stdout)
    gone = missing(jo[0], jn[0]) if len(jo) == len(jn) == 1 else ["(no @@JSON line)"]
    ok(f"collect --json, old vs current on the same input (finished task, part log, unreadable spec): no field lost, missing: {gone}", ro.returncode == rn.returncode == 0 and not gone and jo[0]["version"] == jn[0]["version"] == VERSION
       and "errors" in jo[0] and jo[0]["seglogs"])
    hub_reads_old_collect(jo[0], jn[0])


def hub_reads_old_collect(old, new):
    """The hub reads an executor's collect tasks through relay.site_view; during a bundle switch they come from the old version."""
    from unittest import mock
    import relay
    import relay_store as RS
    rows = {k: dict(state="free", key=k) for k in new["tasks"]}
    views = []
    for line in (old, new):
        with mock.patch.object(RS, "keys_of", return_value={k: {} for k in rows}), mock.patch.object(RS, "copy_of", return_value=RS.SAME):
            views.append(relay.site_view("site-slurm", dict(tasks=line["tasks"]), {}, rt=rows))
    ok("both executor collect responses give the same completed task",
       views[0] == views[1] and views[0]["pin/a"]["final"] is True, views)


def offline(previous):
    """Only the archive sees schema 9. No machine or production configuration is involved."""
    import db
    path = os.path.join(T, "restore.db")
    code = """
import db, migrate, sqlite3, sys
from testdata import fixture
c = sqlite3.connect(sys.argv[1], isolation_level=None)
db.migrate(c)
fixture.schema14(c)
c.executescript('''
ALTER TABLE stored ADD COLUMN t REAL NOT NULL;
ALTER TABLE mark ADD COLUMN t REAL NOT NULL;
CREATE TABLE line(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, t REAL NOT NULL);
CREATE TABLE notice(name TEXT PRIMARY KEY, text TEXT NOT NULL, since TEXT NOT NULL, at TEXT, push INTEGER NOT NULL DEFAULT 0);
INSERT INTO switch VALUES('drain','site-res','on',1,NULL,'test','');
PRAGMA user_version=9;''')
migrate.upgrade_db(c, print)
"""
    r = run(["-c", code, path], dict(os.environ), cwd=os.path.join(previous, "queue"))
    assert not r.returncode, r.stderr
    with db.connect(p=path, ro=True) as c:
        ok("offline 9 to 17 preserves drain, current reader accepts restored copy",
           db.user_version(c) == 17 and c.execute("SELECT name,value FROM switch").fetchall() == [("drain", "on")])


def compare_snapshot(previous, q, d, kw):
    script = """
import json, sys
sys.path[:0] = sys.argv[1:]
import datetime, db, events, proto, relay_flow, telemetry, workload
jobs = [dict(id=i, state='failed', step=relay_flow.STAGE.step, key='mixed/active', to='site-slurm', claim_token='fixture') for i in range(1, 4)]
sample = dict(model=2, sent=12, traffic_bins=[[110,'site-slurm',False,5],[120,'site-slurm',True,7]])
with db.reader() as c:
    retry = events.retry_log({"historic": "site-slurm"}, now=150, added={"historic": 99})
    assert retry["historic"]["asked"] == [dict(machine="site-slurm", job="job1", occurred=105.25)], retry
    totals, missing = workload.cumulative(c, datetime.datetime.fromtimestamp(100000))
    assert not missing and any(p[1:] == [1, 40] for series in totals.values() for p in series), (missing, list(totals.values())[0][-1])
    rows = {t: c.execute('SELECT * FROM '+t).fetchall() for t in ('task','claim','placed','mark','switch','log')}
    print(json.dumps([rows, totals, retry, events.outcomes(c, 0),
                      list(telemetry.traffic(jobs[0], sample, 3)), [j['id'] for j in jobs if j['id'] in relay_flow.retry_records(jobs)]]))
"""
    with sqlite3.connect(kw["TASKQ_DB"]) as c:
        for at, word in [(99, "sending"), (100, "running"), (140, "done")]:
            c.execute("INSERT INTO progress(key,added,t,state,site,data) VALUES('historic',99,?,?,?,?)",
                      (at, word, MACHINE, json.dumps(dict(word=word, gpu_share=1))))
        for at, kind in [(106, proto.EV_FAILED), (107, proto.EV_RETRY_CLEAR)]:
            data = dict(added=99, failure=dict(machine=MACHINE, job="job1", occurred=105.25))
            c.execute("INSERT INTO log(t,source,kind,key,site,msg,data) VALUES(?,?,?,?,?,?,?)",
                      (at, "taskq" if kind == proto.EV_RETRY_CLEAR else "relay", kind, "historic", MACHINE, kind, json.dumps(data)))
        c.execute("INSERT INTO switch VALUES('drain','site-res','soft',1,NULL,'test','')")
        c.execute("INSERT INTO placed VALUES(?,?,?)", (MACHINE, "historic", json.dumps(dict(
            frozen=dict(version=1, store=dict(key="historic")), accepted=True, staged=100, remote_added=100,
            claim_token="history", fetch_status="confirmed", synced_failure="failed-101"))))
    result = []
    for core in (previous, CORE):
        r = run(["-c", script, *(os.path.join(core, subdir) for subdir in ("queue", "monitor", "sites"))], env_for(core, q, d, **kw))
        assert not r.returncode, r.stderr
        result.append(json.loads(r.stdout))
    ok("same snapshot: queue, placements, receipts, controls, history, GPU seconds, bytes and retry order",
       result[0] == result[1] and result[0][-1] == [1, 2, 3] and sum(b[-1] for b in result[0][-2]) == 9)


def mixed_hub(previous):
    q, d = new_queue("hub_upgrade")
    db = os.path.join(T, "hub.sqlite")
    kw = dict(TASKQ_MACHINE="hub", TASKQ_QSTORE="db", TASKQ_DB=db)
    seed = """
import sys
sys.path.insert(0, sys.argv[1])
from testdata import sample
import taskq
sample.enqueue("mixed/active", nice=7)
sample.enqueue("mixed/pending", nice=8)
assert taskq.take("site-slurm", "mixed/active", "fixture")[0] == 0
"""
    r = run(["-c", seed, os.path.join(previous, "queue")], env_for(previous, q, d, **kw))
    assert not r.returncode, r.stderr
    compare_snapshot(previous, q, d, kw)
    before = status(previous, q, d, **kw)[1]
    ok("same schema, claims, priorities and frozen tasks before and after upgrade",
       before == status(CORE, q, d, **kw)[1] and before["mixed/active"]["assigned"] == MACHINE)
    for core, key, operation in ((CORE, "mixed/active", "release"), (CORE, "mixed/pending", "take"),
                                 (previous, "mixed/pending", "release")):
        args = [os.path.join(core, "queue", "taskq.py"), operation, "--worker", MACHINE, "--token", "-", key]
        if operation == "take":
            args = ["-c", "import sys; sys.path.insert(0, sys.argv[1]); from testdata import fixture; "
                    "sys.exit(fixture.take(sys.argv[2], sys.argv[3], sys.stdin.readline().strip())[0])", os.path.join(core, "queue"), MACHINE, key]
        r = run(args, env_for(core, q, d, **kw), stdin="fixture\n")
        assert not r.returncode, (operation, r.stderr)
    ok("rollback releases candidate assignment on the same database",
       all(t["state"] == "free" for t in status(previous, q, d, **kw)[1].values()))

    events = r"""import sys
sys.path.insert(0, sys.argv[1])
import db, events
if sys.argv[2] == "spool":
    row = events._row("fixture", "old held event", key="mixed/active", uid="upgrade-fixture")
    with open(events.spool_path(), "w") as spool:
        spool.write((events.json.dumps(row) + "\n") * 2)
else:
    with db.connect() as conn:
        print(events.flush(conn))
"""
    for core, command, result in [(previous, "spool", ""), (CORE, "replay", "2"), (CORE, "replay", "0")]:
        r = run(["-c", events, os.path.join(core, "queue"), command], env_for(core, q, d, **kw))
        assert r.returncode == 0 and r.stdout.strip() == result, (r.stdout, r.stderr)
    with sqlite3.connect(db) as conn:
        rows = conn.execute("SELECT key,msg FROM log WHERE uid='upgrade-fixture'").fetchall()
        integrity = conn.execute("PRAGMA integrity_check").fetchone()
    ok("old SQLite event spool replays once after upgrade; Hub database passes integrity check",
       rows == [("mixed/active", "old held event")] and integrity == ("ok",), (rows, integrity))


if have(BASELINE):
    previous = unpack(BASELINE)
    old_core_tests(previous)
    handoff_tests(previous, CORE, "upgrade")
    handoff_tests(CORE, previous, "rollback")
    offline(previous)
    mixed_hub(previous)
elif os.environ.get("TQTEST_REQUIRE_OLD_CORE") == "1":
    raise SystemExit(f"required compatibility baseline {BASELINE} is missing")
else:
    print(f"SKIP: missing baseline {BASELINE}")

fixture.finish()

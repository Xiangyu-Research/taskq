#!/usr/bin/env python3
"""Cutover rehearsal without a drain: the production core (PROD) runs the hub, a separate Store and a resident executor (test_e2e.py's
store layout, its worker with two slots) until a real worker runs a task mid-flight; then the hub stops, this core migrates the
production-made hub database, deploys its bundle through the pass and schedules on.

    python3 sites/test_cutover.py (CUTOVER_KEEP=1 keeps the temp dir)"""
import argparse
import json
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
PROD = "11127aa6"

if subprocess.run(["git", "-C", CORE, "cat-file", "-e", PROD + "^{commit}"], capture_output=True).returncode:
    print(f"SKIP: production commit {PROD} is not in this clone's history")
    sys.exit(0)

KEEP = bool(os.environ.get("CUTOVER_KEEP"))
W = tempfile.mkdtemp(prefix="cutover_")
OLDC = os.path.join(W, "prod")
os.makedirs(OLDC)
FAILS = []

PHASE_A = r'''import json, os, sys
OLDC, OUT = sys.argv[1], sys.argv[2]
sys.path.insert(0, os.path.join(OLDC, "sites"))
import test_e2e as E
E.SITE["workers"] = [dict(gpu="1", slots=2)]
E.M.MACHINES[E.NAME]["workers"] = E.SITE["workers"]
with open(os.path.join(E.CONF, "machines.py"), "w") as f:
    f.write(f'"""Machine table for the cutover test."""\nMACHINES = {E.MACHINES!r}\n')
bid = E.setup_common()
E.step_deploy(bid)
CTL = os.path.join(E.T, "ctl")
os.makedirs(CTL)
E.wb(os.path.join(E.SD, "cut", "code", "train.py"), open(sys.argv[3]).read())
import pipeline, ws
plain = pipeline.execution_spec
pipeline.execution_spec = lambda *a: dict(plain(*a), place=None, hours=None, resume=None, resumable=False)
def prog(name):
    try:
        return int(open(os.path.join(CTL, f"progress_{name}")).read())
    except (OSError, ValueError):
        return 0
root = os.path.join(E.SD, "cut", "a")
E.wb(os.path.join(root, "pipeline.toml"),
     '[[mounts]]\nsource="../code"\ntarget="code"\nmode="ro"\n[[mounts]]\nsource="../out_a"\ntarget="out_a"\nmode="rw"\n'
     f'[[step]]\ncommand="python3 code/train.py out_a {CTL}"\nenv="toy"\n[step.resources]\ngpu=true\n')
os.makedirs(os.path.join(E.SD, "cut", "out_a"))
assert pipeline.execute(pipeline.parse([root])) == 0
key = ws.key_of(root, 1)
E.wait(lambda: prog("out_a") >= 3, 180, "task a runs on the production worker", every=1, act=lambda: E.check(adv=True))
rt = {t["key"]: t for t in E.relay.remote_status(E.NAME)["taskq"]["tasks"]}
jobs = E.worker_jobs(E.SITE["root"])
E.step("production: a real worker claimed the task and runs it, writing progress",
       rt.get(key, {}).get("state") in ("claimed", "running") and len(jobs) == 1, (rt, jobs))
json.dump(dict(env=dict(os.environ), T=E.T, SD=E.SD, CTL=CTL, key=key, bid=bid, name=E.NAME, root=E.SITE["root"],
               worker=rt[key].get("worker"), job=jobs[0], hub=E.HUB), open(OUT, "w"))
sys.stdout.flush()
os._exit(0)
'''

TRAIN = r'''import json, os, sys, time
out, ctl = sys.argv[1], sys.argv[2]
me = os.path.basename(out)
os.makedirs(out, exist_ok=True)
open(os.path.join(ctl, f"pid_{me}"), "w").write(str(os.getpid()))
r = 0
while r < 600 and not os.path.exists(os.path.join(ctl, f"finish_{me}")):
    r += 1
    json.dump({"done": r, "total": 600}, open(f"{out}/PROGRESS.json", "w"))
    open(f"{out}/train.log", "a").write(f"round {r}\n")
    open(os.path.join(ctl, f"progress_{me}.tmp"), "w").write(str(r))
    os.replace(os.path.join(ctl, f"progress_{me}.tmp"), os.path.join(ctl, f"progress_{me}"))
    time.sleep(0.5)
json.dump(dict(rounds=r, pid=os.getpid()), open(f"{out}/result.json", "w"))
'''


def ok(what, cond, detail=""):
    print(("PASS: " if cond else "FAIL: ") + what + ("" if cond else f" ({detail})"), flush=True)
    if not cond:
        FAILS.append(what)
    return cond


def finish(code):
    if not KEEP:
        shutil.rmtree(W, ignore_errors=True)
    else:
        print(f"kept {W}")
    sys.exit(code)


tar = subprocess.run(["git", "-C", CORE, "archive", PROD], capture_output=True, check=True).stdout
subprocess.run(["tar", "-x", "-C", OLDC], input=tar, check=True)
g = ["git", "-C", OLDC, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
subprocess.run(["git", "-C", OLDC, "init", "-q"], check=True)
subprocess.run(g + ["add", "-A"], check=True)
subprocess.run(g + ["commit", "-qm", "prod"], check=True)
subprocess.run(g + ["update-ref", "refs/remotes/origin/main", "HEAD"], check=True)
open(os.path.join(W, "phase_a.py"), "w").write(PHASE_A)
open(os.path.join(W, "train.py"), "w").write(TRAIN)
for d in ("db", "demo", "e2e"):
    os.makedirs(os.path.join(W, d))
STATE = os.path.join(W, "state.json")
envA = dict(os.environ, E2E_LAYOUT="store", E2E_KEEP="1", E2E_TMP=os.path.join(W, "e2e"), TASKQ_DB=os.path.join(W, "db", "taskq.db"),
            DEMO_DATA_DIR=os.path.join(W, "demo"), TASKQ_REPO=OLDC, TASKQ_BEAT="3", TASKQ_ADD_AFTER="0", WORKER_TEST_GPU="10 10 1000 81920")
a = subprocess.run([sys.executable, os.path.join(W, "phase_a.py"), OLDC, STATE, os.path.join(W, "train.py")], env=envA, cwd=OLDC,
                   capture_output=True, text=True, timeout=600)
print(a.stdout[-4000:].rstrip())
if a.returncode or not os.path.exists(STATE):
    ok("phase A (production hub and worker) ran", False, a.stderr[-3000:])
    finish(1)
st = json.load(open(STATE))
T, SD, CTL, KA, NAME, ROOT = st["T"], st["SD"], st["CTL"], st["key"], st["name"], st["root"]
PIDS = set()

env = {k: v.replace(OLDC, CORE) for k, v in st["env"].items()}
env.pop("GIT_INDEX_FILE", None)
env["TASKQ_REPO"] = CORE
env["TASKQ_FORMAT_ANY"] = "0"
os.environ.clear()
os.environ.update(env)
for d in ("queue/testdata", "queue", "sync", "monitor", "sites"):
    sys.path.insert(0, os.path.join(CORE, d))
import proto  # noqa: E402
import cfg  # noqa: E402
cfg.use_config()
import mtab as M  # noqa: E402
import common as C  # noqa: E402
import spec as S  # noqa: E402
import taskq  # noqa: E402
import relay  # noqa: E402
import relay_remote as RM  # noqa: E402
import relay_store as ST  # noqa: E402
import relay_transfer as RT  # noqa: E402
import relay_bundle as RB  # noqa: E402
import jobs as J  # noqa: E402
import db as D  # noqa: E402

HUB = M.hub()
LOG = []
START = J.start


def hub_start(d, name, cmd, cwd=None, env=None, **meta):
    if os.path.realpath(d) != os.path.realpath(cfg.state(proto.JOBS)):
        return START(d, name, cmd, cwd=cwd, env=env, **meta)
    token = meta.get("claim_token")
    if meta["step"] == "relay_stage":
        parser = argparse.ArgumentParser()
        relay.STAGE.arguments(parser)
        args = shlex.split(cmd)
        x = parser.parse_args(args[args.index("stage") + 1:])
        RT.stage(x.name, x.key, nice=x.nice, say=LOG.append, token=token, env_pins=x.env_pins, verify=x.verify_only, idle=x.repair)
    elif meta["step"] == "relay_fetch":
        RT.fetch(meta["to"], meta["key"], say=LOG.append, token=token,
                 partial=meta.get("placement") if "--partial " in cmd else None,
                 placement=meta.get("placement") if "--placement " in cmd else None)
    else:
        raise AssertionError(f"unexpected hub job {name}")
    LOG.append(f"hub job {name}")
    return len(LOG)


J.start = hub_start
STUCK = {}


def run_pass():
    import advance
    import intents
    stuck = {}
    msgs = relay.switches.prune() + relay.update_code(stuck)
    s = dict(taskq={}, jobs={HUB: J.jobs(cfg.state(proto.JOBS))}, ok={HUB: True}, why={}, src={}, collect={})
    s["taskq"][HUB] = q = taskq.local_status()
    try:
        s["src"][M.store()] = RM.store_op("collect", dict(specs=S.task_specs(q["tasks"]), wait=5), timeout=120)
    except RuntimeError as e:
        s["collect"][M.store()] = str(e)[-300:]
    did, x = advance.run(s)
    msgs += [f"advance: {m}" for m in did]
    stuck.update(x)
    s["taskq"][HUB] = taskq.local_status()
    lines, edited, x = intents.run()
    msgs += lines
    stuck.update(x)
    if edited:
        s["taskq"][HUB] = taskq.local_status()
    more, x = relay.run_all(s, False)
    msgs += more
    stuck.update(x)
    stuck.update(intents.run(kinds=("rm",))[2])
    LOG.extend(msgs)
    STUCK.update(stuck)
    return msgs, stuck


def wait(cond, timeout, what, act=run_pass):
    t0 = time.time()
    while time.time() - t0 < timeout:
        act()
        if cond():
            return True
        time.sleep(1)
    return ok(f"in time: {what}", False, f"{timeout}s")


def prog(name):
    try:
        return int(open(os.path.join(CTL, f"progress_{name}")).read())
    except (OSError, ValueError):
        return 0


def rtasks():
    rs = relay.remote_status(NAME)
    return {t["key"]: t for t in (rs or {}).get("taskq", {}).get("tasks", [])}


def ro_db(sql, args=()):
    c = sqlite3.connect(f"file:{D.path()}?mode=ro", uri=True)
    try:
        return c.execute(sql, args).fetchall()
    finally:
        c.close()


def alive(pid):
    try:
        os.kill(pid, 0)
        return not open(f"/proc/{pid}/stat").read().split(") ")[1].startswith("Z")
    except (ProcessLookupError, FileNotFoundError):
        return False


def live_jobs():
    return [j for j in J.jobs(os.path.join(ROOT, proto.ROOT["jobs"])) if j["state"] == "running"]


def worker_log():
    p = os.path.join(ROOT, proto.ROOT["jobs"], f"{st['job']['id']}.log")
    try:
        return open(p, errors="replace").read()
    except OSError:
        return ""


try:
    WPID = int(st["job"]["pid"])
    PIDS.add(WPID)
    TPID = int(open(os.path.join(CTL, "pid_out_a")).read())
    C.write_format(proto.FORMAT)
    claims0 = ro_db("SELECT * FROM claim")
    ver0 = ro_db("PRAGMA user_version")[0][0]
    print(f"seen: hub db schema {ver0}, claims {claims0}, worker pid {WPID}, training pid {TPID}, progress {prog('out_a')}")
    ok("before the cutover the task holds one hub claim and runs on the production bundle",
       len(claims0) == 1 and claims0[0][0] == KA and alive(TPID), claims0)

    placed0 = ro_db("SELECT body FROM placed WHERE key=?", (KA,))
    fz = json.loads(placed0[0][0])["frozen"] if placed0 else {}
    nulls = dict(place=None, hours=None, resume=None, resumable=False)
    fw = fz.get("worker", {k: v for k, v in fz.get("store", {}).items() if k not in ("archive", "place", "plan_id", "names", "exp")})
    ok("the production placement carries the live hub's null retired fields (store: place, hours, resume, resumable; worker: no place)",
       all(fz.get("store", {}).get(k, 0) == v for k, v in nulls.items()) and "place" not in fw
       and all(fw.get(k, 0) == v for k, v in nulls.items() if k != "place"), fz)
    r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "self", "migrate", "--apply"], capture_output=True, text=True, timeout=300)
    print("seen: self migrate --apply:", (r.stdout + r.stderr).strip()[-1500:])
    claims1 = ro_db("SELECT * FROM claim")
    ver1 = ro_db("PRAGMA user_version")[0][0]
    ok(f"self migrate --apply succeeds on the production-made hub database (schema {ver0} -> {ver1})", r.returncode == 0 and ver1 == D.VERSION,
       r.returncode)
    ok("the running task's claim is preserved by the migration", claims1 == claims0, (claims0, claims1))
    ok("the task kept running during the migration", alive(TPID), TPID)
    ok("the placement's frozen definition is unchanged by the migration", ro_db("SELECT body FROM placed WHERE key=?", (KA,)) == placed0)

    idx = os.path.join(W, "index")
    shutil.copy(os.path.join(CORE, subprocess.run(["git", "-C", CORE, "rev-parse", "--git-path", "index"], capture_output=True,
                                                  text=True).stdout.strip()), idx)
    genv = dict(os.environ, GIT_INDEX_FILE=idx)
    subprocess.run(["git", "-C", CORE, "add", "-N", "--", "queue", "sites", "sync", "monitor", "bin"], env=genv, check=True, capture_output=True)
    os.environ["GIT_INDEX_FILE"] = idx
    try:
        NBID, _ = RB.build(None)
    finally:
        os.environ.pop("GIT_INDEX_FILE")
    relay.BUNDLE_REF = subprocess.run(["git", "-C", cfg.REPO, "rev-parse", "origin/main"], capture_output=True, text=True).stdout.strip()
    bkey = relay.bundle_key(subprocess.run(["git", "-C", cfg.CORE, "rev-parse", RB.CORE_REF], capture_output=True, text=True).stdout.strip(),
                            RB.config_files(relay.BUNDLE_REF))
    ST.update_state(lambda s: s.setdefault("bundle_for", {}).update({bkey: NBID}))
    p0 = prog("out_a")
    msgs, stuck = run_pass()
    print("seen: first pass on the new code:", msgs[-12:], sorted(stuck))
    cur = os.path.basename(os.path.realpath(os.path.join(ROOT, proto.ROOT["current"])))
    ok(f"the pass's bundle step moves the executor to the new bundle {NBID} (from {st['bid']}) with the task still running",
       cur == NBID and NBID != st["bid"] and alive(TPID), cur)
    ok("the first pass on the new code reports no format problem", not any("format" in k for k in stuck)
       and not any("format" in m for m in msgs), (sorted(stuck), msgs[-5:]))

    wait(lambda: "switching to new code" in worker_log() and f"taking over {KA}" in worker_log(), 90,
         "the production worker switches to the new bundle")
    log = worker_log()
    sw = log[log.find("switching to new code"):]
    print("seen: worker log at the switch:", [ln for ln in log.splitlines() if "switch" in ln or "taking over" in ln or "code " in ln][-6:])
    ok("the busy production worker with a free slot hands the running task to the new bundle in flight (same pid, exec'd into the new consume.py)",
       "running handed to the new code" in sw and alive(WPID) and f"code {NBID}" in sw, sw[:600])
    ok("the new consume.py adopts the handoff ('taking over' the task) and the training process is the same", f"taking over {KA}" in sw
       and alive(TPID) and int(open(os.path.join(CTL, "pid_out_a")).read()) == TPID, sw[:600])

    beats = []
    for _ in range(4):
        run_pass()
        beats.append((rtasks().get(KA) or {}).get("beat"))
        time.sleep(3)
    claims2 = ro_db("SELECT * FROM claim WHERE key=?", (KA,))
    print(f"seen: beats after the switch {beats}, claim rows {claims2}, progress {p0} -> {prog('out_a')}")
    ok("heartbeats keep working after the switch (the executor's beat advances)", None not in beats and len(set(beats)) >= 2, beats)
    ok("the running task keeps exactly one hub claim", len(claims2) == 1 and claims2[0] == claims0[0], claims2)
    ok("progress keeps advancing on the same training process", prog("out_a") > p0 and alive(TPID), (p0, prog("out_a")))
    bad = [ln for ln in worker_log().splitlines() if "lease-unconfirmed" in ln or "refused" in ln or "!!" in ln or "stall" in ln.lower()]
    ok("no lease-unconfirmed, refusal or stall in the worker log", not bad, bad[-5:])

    import pipeline
    import ws
    rootb = os.path.join(SD, "cut", "b")
    os.makedirs(rootb)
    open(os.path.join(rootb, "pipeline.toml"), "w").write(
        '[[mounts]]\nsource="../code"\ntarget="code"\nmode="ro"\n[[mounts]]\nsource="../out_b"\ntarget="out_b"\nmode="rw"\n'
        f'[[step]]\ncommand="python3 code/train.py out_b {CTL}"\nenv="toy"\n[step.resources]\ngpu=true\n')
    os.makedirs(os.path.join(SD, "cut", "out_b"))
    assert pipeline.execute(pipeline.parse([rootb])) == 0
    KB = ws.key_of(rootb, 1)
    wait(lambda: prog("out_b") >= 2, 120, "task b, queued after the switch, starts")
    rb = rtasks().get(KB) or {}
    print(f"seen: task b on the executor: state {rb.get('state')}, worker {rb.get('worker')}; task a worker {st['worker']}")
    blog = worker_log()
    ok("the new consume.py, in the same worker, claims the next queued task (its next reply is the one-line JSON the new code reads)",
       rb.get("state") in ("claimed", "running") and rb.get("worker") == st["worker"] and f"{KB}" in blog[blog.find('taking over'):], (rb, blog[-600:]))
    ok("only one worker job ran on the executor", len(J.jobs(os.path.join(ROOT, proto.ROOT["jobs"]))) == 1, live_jobs())

    p1 = prog("out_b")
    wait(lambda: prog("out_b") > p1 + 2 and prog("out_a") > p1, 60, "both tasks train side by side on the new worker")
    for n in ("out_a", "out_b"):
        open(os.path.join(CTL, f"finish_{n}"), "w").close()

    def done():
        h = {t["key"]: t for t in taskq.local_status()["tasks"]}
        return all(h.get(k, {}).get("state") == "done" for k in (KA, KB)) and not ST.keys_of(ST.load_state(), NAME)
    wait(done, 240, "both tasks finish and are fetched")
    h = {t["key"]: t for t in taskq.local_status()["tasks"]}
    print(f"seen: hub states a={h.get(KA, {}).get('state')} b={h.get(KB, {}).get('state')}")
    ok("the in-flight task finishes and its completion is accepted by the new site_ops (no reservation refusal)",
       h.get(KA, {}).get("state") == "done" and not any("reservation" in m for m in LOG), [m for m in LOG if "reservation" in m][-3:])
    for n in ("a", "b"):
        res = os.path.join(SD, "cut", f"out_{n}", "result.json")
        tl = os.path.join(SD, "cut", f"out_{n}", "train.log")
        ok(f"task {n}'s outputs are fetched to the Store", os.path.isfile(res) and os.path.isfile(tl), os.listdir(os.path.dirname(res)))
    plogs = [p for p in (os.path.join(dp, f) for dp, _, fs in os.walk(os.path.join(SD, proto.TASK_LOGS)) for f in fs)]
    print(f"seen: part logs on the Store: {[os.path.relpath(p, SD) for p in plogs]}")
    ok("part logs of both tasks are fetched to the Store", len(plogs) >= 2, plogs)
    for k in (KA, KB):
        c = dict(ro_db("SELECT kind, count(*) FROM log WHERE key=? AND kind IS NOT NULL GROUP BY kind", (k,)))
        print(f"seen: log kinds for {k}: {c}")
        ok(f"{k}: one submission, one release, no failure", c.get("submitted") == 1 and c.get("returned") == 1
           and set(c) == {"submitted", "returned"}, c)
    wait(lambda: not rtasks() and not live_jobs(), 60, "the worker exits idle")
    left = rtasks()
    ok("nothing is left on the executor (no tasks, no worker job, no hub records)", not left and not ST.keys_of(ST.load_state(), NAME)
       and not live_jobs(), (left, live_jobs()))
    fmt = [k for k in STUCK if "format" in k]
    ok("no pass reported a format problem", not fmt, fmt)
    r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "plan"], capture_output=True, text=True, timeout=300)
    print("seen: taskq plan:", (r.stdout + r.stderr).strip()[-800:])
    probs = [ln for ln in r.stdout.splitlines() if ln.startswith("[") and "/event] boot:" not in ln]
    ok("taskq plan is clean (no problems but a test machine's recent boot, no format complaint, nothing to do)",
       r.returncode == 0 and "== problems (" in r.stdout and not probs and "format" not in (r.stdout + r.stderr).lower(), (r.returncode, probs))
    print("SKIP: fake Slurm executor not included (a queued job starting on the new launcher is covered by test_e2e.py's bundle switch)")
except Exception as e:  # noqa: BLE001
    import traceback
    traceback.print_exc()
    ok("the rehearsal ran to the end", False, repr(e))
finally:
    for j in J.jobs(os.path.join(ROOT, proto.ROOT["jobs"])) if os.path.isdir(os.path.join(ROOT, proto.ROOT["jobs"])) else []:
        PIDS.add(int(j["pid"]))
    for f in os.listdir(CTL):
        if f.startswith("pid_"):
            PIDS.add(int(open(os.path.join(CTL, f)).read()))
    for p in PIDS:
        if alive(p):
            try:
                os.kill(p, 9)
            except OSError:
                pass
print("all passed" if not FAILS else f"failed: {FAILS}")
finish(1 if FAILS else 0)

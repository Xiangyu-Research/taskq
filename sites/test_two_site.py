#!/usr/bin/env python3
"""Two-site pause test: the hub, a separate Store and two resident executors (site-res with two GPUs, site-two with one) from
test_e2e.py's twosite layout; real hub database, file queues, workers, training processes and passes.

    python3 sites/test_two_site.py (E2E_KEEP=1 keeps the temp dir)"""
import json
import os
import shlex
import signal
import subprocess
import sys
import time
from unittest.mock import patch

os.environ["E2E_FREE_GB"] = "1000"
os.environ["E2E_LAYOUT"] = "twosite"
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_e2e as E  # noqa: E402

M, C, relay, taskq, proto, SW = E.M, E.C, E.relay, E.taskq, E.proto, E.relay.switches
LAB, TWO, SD, T = E.NAME, "site-two", E.SD, E.T
CTL = os.path.join(T, "ctl")
os.makedirs(CTL)
TRAIN = r'''import glob, json, os, signal, sys, time
out, rounds, every, ctl = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]), sys.argv[4]
os.makedirs(out, exist_ok=True)
ck = sorted(glob.glob(f"{out}/ckpt_*.json"))
start = json.load(open(ck[-1]))["round"] if ck else 0
stop = []
signal.signal(signal.SIGTERM, lambda *a: stop.append(time.time()))
me = os.path.basename(out)
if me in ("out_H", "out_L") and os.path.exists(os.path.join(ctl, "finish_out_F")):
    with open(os.path.join(ctl, "starts_after_F"), "a") as starts:
        starts.write(me + "\n")
open(os.path.join(ctl, f"pid_{me}_{os.getpid()}"), "w").write(os.environ.get("TASKQ_MACHINE", ""))
r = start
while r < rounds and not os.path.exists(os.path.join(ctl, f"finish_{me}")):
    if stop:
        try:
            linger = float(open(os.path.join(ctl, f"linger_{me}")).read())
        except OSError:
            linger = 0
        if time.time() - stop[0] >= linger:
            open(os.path.join(ctl, f"last_{me}_{os.getpid()}"), "w").write(str(r))
            sys.exit(143)
    if os.path.exists(os.path.join(ctl, f"fail_{me}")):
        sys.exit(3)
    r += 1
    json.dump(dict(round=r, pid=os.getpid()), open(f"{out}/ckpt.tmp", "w"))
    os.replace(f"{out}/ckpt.tmp", f"{out}/ckpt_{r:04d}.json")
    json.dump({"done": r, "total": rounds}, open(f"{out}/PROGRESS.json", "w"))
    open(f"{out}/train.log", "a").write(f"round {r}\n")
    time.sleep(every)
open(os.path.join(ctl, f"last_{me}_{os.getpid()}"), "w").write(str(r))
json.dump(dict(start=start, rounds=r), open(f"{out}/result.json", "w"))
'''


def ok(what, cond, detail=""):
    E.step(what, cond, detail)


def submit(name, nice, rounds, every=0.25):
    import pipeline
    root = os.path.join(SD, "two", name)
    E.wb(os.path.join(root, "pipeline.toml"),
         '[[mounts]]\nsource="../code"\ntarget="code"\nmode="ro"\n'
         f'[[mounts]]\nsource="../out_{name}"\ntarget="out_{name}"\nmode="rw"\n'
         f'[[step]]\ncommand="python3 code/train.py out_{name} {rounds} {every} {CTL}"\nenv="toy"\n[step.resources]\ngpu=true\n')
    os.makedirs(os.path.join(SD, "two", f"out_{name}"), exist_ok=True)
    assert pipeline.execute(pipeline.parse(["--nice", str(nice), root])) == 0
    return E.ws.key_of(root, 1)


def snapshot():
    s = E.snapshot()
    return s


def run_pass(adv=True):
    """One scheduling pass as the hub runs it → (messages, problems)."""
    stuck = {}
    msgs = SW.prune() + relay.update_code(stuck)
    s = snapshot()
    if adv and s["taskq"][E.HUB] is not None:
        import advance
        did, st = advance.run(s)
        msgs += [f"advance: {x}" for x in did]
        stuck.update(st)
        s["taskq"][E.HUB] = taskq.local_status()
        import intents
        lines, edited, st = intents.run()
        msgs += lines
        stuck.update(st)
        if edited:
            s["taskq"][E.HUB] = taskq.local_status()
    more, st = relay.run_all(s, False)
    msgs += more
    stuck.update(st)
    if adv and s["taskq"][E.HUB] is not None:
        stuck.update(intents.run(kinds=("rm",))[2])
    E.LOG.extend(msgs)
    return msgs, stuck


def hub(key):
    return E.hub_tasks().get(key) or {}


def rtasks(name):
    rs = relay.remote_status(name)
    return {t["key"]: t for t in (rs or {}).get("taskq", {}).get("tasks", [])}


def out_progress(name, key):
    k = E.keys(name).get(key)
    if not k:
        return 0
    d = os.path.join(M.MACHINES[name]["root"], "data", k["private"])
    best = 0
    for dp, _, fs in os.walk(d):
        if "PROGRESS.json" in fs:
            try:
                best = max(best, json.load(open(os.path.join(dp, "PROGRESS.json")))["done"])
            except (OSError, ValueError, KeyError):
                pass
    return best


def wait_pass(cond, timeout, what, every=1.0):
    E.wait(cond, timeout, what, every=every, act=run_pass)


def site_tq(name, *args, input=None):
    """The executor's own queue command, run there as a worker runs it → (exit code, stdout, stderr)."""
    root = M.MACHINES[name]["root"]
    cmd = f"cd {root} && TASKQ_MACHINE={name} TASKQ_ROOT={root} python3 {proto.ROOT['current']}/{E.cfg.bundle_rel('queue')}/taskq.py " \
        + " ".join(shlex.quote(a) for a in args)
    return C.run_on(name, cmd, 60, input=input)


def counts(key):
    import db
    c = db.connect()
    try:
        return dict(c.execute("SELECT kind, count(*) FROM log WHERE key=? AND kind IS NOT NULL GROUP BY kind", (key,)).fetchall())
    finally:
        c.close()


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return not open(f"/proc/{pid}/stat").read().split(") ")[1].startswith("Z")


def writers(name):
    """Training processes of task out_<name> → [(pid, machine)] from their own records in CTL, alive ones only."""
    out = []
    for f in os.listdir(CTL):
        if f.startswith(f"pid_{name}_") and alive(int(f.rsplit("_", 1)[1])):
            out.append((int(f.rsplit("_", 1)[1]), open(os.path.join(CTL, f)).read()))
    return out


def wrapper_of(pid):
    """The run_task.sh process above training pid."""
    while pid > 1:
        if "run_task.sh" in open(f"/proc/{pid}/cmdline").read():
            return pid
        pid = int(open(f"/proc/{pid}/stat").read().split(") ")[1].split()[1])
    return None


def store_rounds(name):
    d = os.path.join(SD, "two", f"out_{name}")
    return sorted(int(f[5:9]) for f in os.listdir(d) if f.startswith("ckpt_")) if os.path.isdir(d) else []


def done_marker(name):
    return os.path.join(SD, "two", name, E.ws.done_rel(1))


def say(cmd):
    rc, out, err = E.fixture.capture(SW.main, cmd, exit_code=True)
    return rc, out + err


def scenario_pause(H, L, F):
    """1-2: one pause, late claims around the first control delivery, a wrapper that dies before its training."""

    lease = hub(H)
    rc, msg = say(["pause", LAB])
    ok("pause: the receipt says accepted, not yet paused", rc == 0 and "accepted, not yet paused" in msg, msg)
    rc, out, err = site_tq(LAB, "next", "--worker", "late-1", "--envs", "sys,toy")
    got = E.S.read_claim(out) if rc == 0 else None
    ok("a local claim before the pause reaches the executor still succeeds there (the hub write is not yet in force)",
       got and got[0] == L, (rc, out, err))
    open(os.path.join(CTL, "linger_out_H"), "w").write("6")
    msgs, stuck = run_pass()
    rc2, out2, err2 = site_tq(LAB, "launch-check", L, input=json.dumps(dict(worker="late-1", token=got[1])))
    ok("after the control arrived, that late claim may not start (launch-check refuses it)", rc2 == taskq.REFUSED, (rc2, out2, err2))
    assert site_tq(LAB, "release", "--worker", "late-1", "--token", "-", L, input=got[1] + "\n")[0] == 0
    rc3, out3, err3 = site_tq(LAB, "next", "--worker", "late-2", "--envs", "sys,toy")
    ok("a claim after the control arrived gets nothing", rc3 == taskq.PAUSED and not out3 and "drained" in err3, (rc3, out3, err3))
    ok("nothing new is sent to the pausing executor", not any(LAB in m and ("sent" in m or "assigned" in m) for m in msgs), msgs)
    w = writers("out_H")
    ok("H's training is still writing after the stop (it lingers on TERM)", len(w) == 1 and w[0][1] == LAB, w)
    pid = w[0][0]
    wrap = wrapper_of(pid)
    if wrap:
        os.kill(wrap, signal.SIGKILL)
    seen = []
    while alive(pid):
        run_pass()
        h = hub(H)
        seen.append((h.get("assigned"), H in rtasks(TWO), store_rounds("H"), len(writers("out_H")),
                     os.path.exists(done_marker("H"))))
    ok("while H's old training still writes: H stays the lab's (no release), not on site-two, nothing fetched to the Store,"
       " no second writer, no completion marker", seen and all(a == LAB and not two and not r and n <= 1 and not d
                                                              for a, two, r, n, d in seen), seen)
    last = max(int(open(os.path.join(CTL, f)).read()) for f in os.listdir(CTL) if f.startswith(f"last_out_H_{pid}"))
    wait_pass(lambda: hub(H).get("assigned") != LAB and hub(L).get("assigned") != LAB, 120, "H and L leave the lab")
    ok("the Store has H's checkpoints up to the last round the old writer wrote", store_rounds("H")[-1:] == [last],
       (store_rounds("H")[-3:], last))
    held = [x for x in E.LOG if x.startswith(f"held {H} ")]
    ok("the hold message says the task is being handed back, the release says it was", held and all("being handed back" in x for x in held)
       and any(x.startswith(f"res released {H}") for x in E.LOG), held)
    ok("nothing of H or L is left on the lab", H not in E.keys(LAB) and L not in E.keys(LAB) and H not in rtasks(LAB), E.keys(LAB))
    ok("H's lab Hub claim was replaced", hub(H).get("claim_token") != lease["claim_token"], hub(H))
    return last


CONTACT, DOWN = [], set()
_argv_on = C.argv_on


def argv_on(name, cmd, timeout=300):
    CONTACT.append(name)
    if name in DOWN:
        raise LookupError(f"{name} unreachable (test)")
    return _argv_on(name, cmd, timeout)


C.argv_on = argv_on


def block_fetch(key):
    original = E.J.start

    def start(d, name, cmd, cwd=None, env=None, **meta):
        if meta.get("step") == "relay_fetch" and meta.get("key") == key:
            E.LOG.append(f"stuck fetch {key}")
            return None
        return original(d, name, cmd, cwd=cwd, env=env, **meta)
    return patch.object(E.J, "start", start)


def contacts(**kw):
    del CONTACT[:]
    out = run_pass(**kw)
    return set(CONTACT), out


def overrides(name):
    try:
        return json.load(open(os.path.join(M.MACHINES[name]["root"], proto.ROOT["overrides"]))).get("drain", {})
    except FileNotFoundError:
        return {}


def wid(name, worker):
    return {w["name"]: w["id"] for w in M.workers(name)}[worker]


def pause_msg(stuck):
    return (stuck.get(proto.alert_id("site", LAB, "pausing")) or {}).get("msg", "")


def scenario_ten():
    """3 and part of 4: ten tasks, one fetch stuck; the rest go elsewhere at once; contact stops only after the last."""
    rc, msg = say(["pause", LAB, "--clear"])
    seen, _ = contacts()
    ok("pause --clear: the hub contacts the executor again and lifts the pause's drain; the GPU's own soft drain stays",
       rc == 0 and LAB in seen and "*" not in overrides(LAB) and overrides(LAB).get(wid(LAB, "gpu1"), {}).get("value") == "soft"
       and E.fixture.worker_drain(LAB, "gpu1")["value"] == "soft", (msg, overrides(LAB)))
    assert SW.main(["drain", TWO]) == 0
    M.MACHINES[LAB]["ready"] = 10
    R = submit("R", 5, 4000)
    wait_pass(lambda: out_progress(LAB, R) >= 2, 120, "R runs on the lab")
    ks = [submit(f"K{i}", 20, 3) for i in range(9)]
    wait_pass(lambda: all(k in rtasks(LAB) for k in ks), 120, "nine more wait on the lab")
    E.central(["stop", "--why", "test", ks[8]])
    run_pass()
    with block_fetch(R):
        t0 = SW.main(["pause", LAB]) == 0 and SW.pause(LAB)["t"]
        rc, msg = say(["pause", LAB])
        ok("a second pause request while pausing is the same request", rc == 0 and SW.pause(LAB)["t"] == t0, msg)
        SW.drop("drain", TWO)
        wait_pass(lambda: all(hub(k).get("assigned") != LAB for k in ks), 120, "nine leave the lab while R's fetch is stuck")
        msgs, stuck = run_pass()
        ok("R's fetch is stuck: R stays the lab's, the pause is not complete, its progress names nine of ten recovered",
           hub(R).get("assigned") == LAB and SW.pause(LAB)["state"] == "pausing" and "recovered 9/10" in pause_msg(stuck), pause_msg(stuck))
        wait_pass(lambda: sum(hub(k)["state"] == "done" for k in ks[:8]) >= 1, 120, "a recovered task finishes elsewhere")
        ok("the recovered tasks run elsewhere at once; the stopped one stays stopped", hub(ks[8])["state"] == "stopped"
           and not hub(ks[8]).get("assigned") and all(hub(k).get("assigned") in (None, TWO) for k in ks[:8]), [hub(k)["state"] for k in ks])
        import events
        for k in ks:
            events.add("relay", f"released {k}", key=k, site=LAB, kind=proto.EV_RETURNED)
        msgs, stuck = run_pass()
        ok("replayed release records count once", "recovered 9/10" in pause_msg(stuck), pause_msg(stuck))
        DOWN.add(LAB)
        msgs, stuck = run_pass()
        DOWN.discard(LAB)
        ok("the lab unreachable while pausing: still pausing, R still the lab's, nothing sent there",
           SW.pause(LAB)["state"] == "pausing" and hub(R).get("assigned") == LAB, (SW.pause(LAB), pause_msg(stuck)))
        DOWN.add("store")
        run_pass()
        DOWN.discard("store")
        ok("the Store unreachable while pausing: R is not released without its progress at the Store",
           hub(R).get("assigned") == LAB and SW.pause(LAB)["state"] == "pausing", hub(R))
    n0 = len(log_rows(R))
    r = subprocess.run([sys.executable, os.path.join(E.CORE, "monitor", "health.py"), "--why", "hub restart (test)"],
                       capture_output=True, text=True, timeout=300)
    new = log_rows(R)[n0:]
    ok("a pass in a new hub process (no state carried over from this one) runs and takes up R's fetch", r.returncode == 0
       and any("syncing incomplete" in m for m in new), (r.returncode, new, r.stdout[-1500:], r.stderr[-1500:]))
    wait_pass(lambda: SW.pause(LAB)["state"] == "paused", 120, "the pause completes once R is back")
    ok("R's progress reached the Store before its release", store_rounds("R") and hub(R).get("assigned") != LAB, store_rounds("R")[-1:])
    seen, _ = contacts()
    seen2, _ = contacts()
    ok("once paused, normal passes do not contact the lab", LAB not in seen | seen2, seen | seen2)
    rc, msg = say(["pause", LAB, "--clear"])
    seen, _ = contacts()
    ok("after --clear the GPU's soft drain is still there", LAB in seen and "*" not in overrides(LAB)
       and overrides(LAB).get(wid(LAB, "gpu1"), {}).get("value") == "soft", overrides(LAB))
    open(os.path.join(CTL, "finish_out_R"), "w").close()
    wait_pass(lambda: all(hub(k)["state"] == "done" for k in [R, *ks[:8]]), 240, "all recovered tasks done")
    M.MACHINES[LAB]["ready"] = 2
    E.central(["rm", ks[8]])


def log_rows(key):
    import db
    c = db.connect()
    try:
        return [m for (m,) in c.execute("SELECT msg FROM log WHERE key=? ORDER BY rowid", (key,))]
    finally:
        c.close()


FAULTS, FIRED = {}, []
_edits = E.RM._edits


def edits(name, action, requests):
    out = _edits(name, action, requests)
    if name == LAB and FAULTS.get(action):
        FAULTS[action] -= 1
        FIRED.append((action, list(requests)))
        return dict.fromkeys(requests, E.RM.Edit("unknown", "connection lost (test)"))
    return out


E.RM._edits = edits
_push = relay.push_switches


def push_switches(name, rs, dry, now=False, run=None, at=None):
    real = run or (lambda c, i=None: C.run_on(name, c, timeout=300, input=i))

    def run_(c, i=None):
        mode = FAULTS.pop("write", None) if name == LAB and "overrides" in c else None
        if mode:
            FIRED.append(("write", mode))
        if mode == "fail":
            return 1, "", "No space left on device (test)"
        res = real(c, i)
        return (255, "", "connection lost (test)") if mode == "lost" else res
    return _push(name, rs, dry, now, run_, at=at)


relay.push_switches = push_switches
_prepare = relay.prepare


def prepare(s, name, dry, wanted=None):
    c = _prepare(s, name, dry, wanted)
    if name == LAB and FAULTS.pop("stale", None):
        FIRED.append(("stale", c["observed"]))
        c["observed"] -= proto.SITE_FRESH + 60
    return c


relay.prepare = prepare


def tq(*args):
    rc, out, err = taskq.run(list(args))
    return rc, out + err


def scenario_faults():
    """4: lost receipts, a failed control write, rm, move, a same-name submission and a bundle switch during one pause."""
    assert SW.main(["drain", TWO]) == 0
    M.MACHINES[LAB]["ready"] = 4
    P = submit("P", 4, 4000)
    wait_pass(lambda: out_progress(LAB, P) >= 2, 120, "P runs on the lab")
    Q = [submit(f"Q{i}", 30, 3) for i in range(3)]
    wait_pass(lambda: all(k in rtasks(LAB) for k in Q), 60, "three more wait on the lab")
    kept = {}

    def rp():
        n = len(FIRED)
        out = run_pass()
        for a, ks in FIRED[n:]:
            if a in ("hold", "remove"):
                kept[a, ks[0]] = (hub(ks[0]).get("assigned"), counts(ks[0]).get(proto.EV_RETURNED, 0))
        return out
    FAULTS.update(write="fail", remove=1, hold=1)
    assert SW.main(["pause", LAB]) == 0
    rc, out = tq("rm", Q[1])
    E.LOG.append(f"rm during pause: {rc} {out}")
    ok("rm of a task the pausing lab still claims is refused, naming stop first", rc and "stop it first" in out
       and hub(Q[1]).get("assigned") == LAB, out)
    rc, out = tq("stop", "--why", "test", Q[1])
    ok("stop of that task is accepted", rc == 0, out)
    import intents
    rc, o, e = E.fixture.capture(intents.main, ["move", Q[2], "--to", TWO], exit_code=True)
    out = o + e
    ok("move of a task on the pausing lab is accepted", rc == 0, out)
    with block_fetch(P):
        msgs, stuck = rp()
        ok("a failed control write: reported, the lab has no pause drain yet, the pause is still pausing",
           ("write", "fail") in FIRED and proto.alert_id("site", LAB, "switches") in stuck and "*" not in overrides(LAB)
           and SW.pause(LAB)["state"] == "pausing", (FIRED, list(stuck), overrides(LAB)))
        FAULTS["write"] = "lost"
        msgs, stuck = rp()
        ok("a control sent whose receipt is lost: the drain is there; the next pass sees it and does not write again",
           ("write", "lost") in FIRED and "*" in overrides(LAB), (FIRED, overrides(LAB)))
        msgs, _ = rp()
        ok("…no second write", not any("pushed switches" in m for m in msgs), msgs)
        FAULTS["stale"] = 1
        before = {k: hub(k).get("claim_token") for k in (P, *Q)}
        msgs, stuck = rp()
        ok("a lab report older than the freshness limit: the pass takes no action there (no hold, release or drop) and keeps every claim",
           FIRED[-1][0] == "stale" and hub(P).get("assigned") == LAB and {k: hub(k).get("claim_token") for k in (P, *Q)} == before
           and not any(m.startswith(("held ", "res released", "dropped ")) for m in msgs), (msgs, stuck.keys()))
        m2, _ = rp()
        ok("…and the next pass, with a fresh report, takes P up again", any(P in m for m in m2), m2)
        with open(os.path.join(E.CONF, "machines.py"), "a") as f:
            f.write("\n# bundle switch during a pause\n")
        assert SW.pause(LAB)["state"] == "pausing" and hub(P).get("assigned") == LAB
        nbid = E.register_bundle(E.RB.build(None)[0])
    seen = []
    for _ in range(40):
        rp()
        seen.append({k: hub(k).get("assigned") for k in (P, *Q)})
        if SW.pause(LAB)["state"] == "paused":
            break
        time.sleep(0.5)
    ok("the pause completes through lost hold and removal receipts, a manual rm and a move and a bundle switch",
       SW.pause(LAB)["state"] == "paused" and not FAULTS.get("hold") and not FAULTS.get("remove"), (FAULTS, FIRED, seen[-3:]))
    ok("right after each lost receipt the Hub still holds the lab's claim (no release on an unconfirmed edit)",
       len(kept) == 2 and all(v[0] == LAB for v in kept.values()), kept)
    ok("a later pass confirmed each and released it once", all(counts(k).get(proto.EV_RETURNED, 0) == r0 + 1 or hub(k).get("state") is None
                                                               for (a, k), (_, r0) in kept.items()), {k: counts(k) for _, k in kept})
    ok("P's progress reached the Store; nothing of these is left on the lab",
       store_rounds("P") and not set(E.keys(LAB)) & {P, *Q} and not set(rtasks(LAB)) & {P, *Q}, (E.keys(LAB), store_rounds("P")[-1:]))
    cur = os.path.basename(os.path.realpath(os.path.join(M.MACHINES[LAB]["root"], proto.ROOT["current"])))
    ok("the lab switched to the new bundle during the pause", f"res switched to code {nbid}" in E.LOG and cur == nbid, (cur, nbid))
    with open(os.path.join(E.CONF, "machines.py"), "a") as f:
        f.write("\n# bundle switch after a pause\n")
    E.register_bundle(E.RB.build(None)[0])
    contacted, _ = contacts()
    ok("a new bundle never reopens contact with a paused site", LAB not in contacted, contacted)
    for k in (P, Q[0]):
        c = counts(k)
        ok(f"{k}: one submission, one release, no failure", c.get(proto.EV_SUBMITTED) == 1 and c.get(proto.EV_RETURNED) == 1
           and not c.get(proto.EV_FAILED), c)
    import pipeline
    before = {k: v for k, v in E.hub_tasks().items() if "/Q0@" in k}
    rc, o, e = E.fixture.capture(lambda: pipeline.execute(pipeline.parse(["--nice", "30", os.path.join(SD, "two", "Q0")])), exit_code=True)
    after = {k: v for k, v in E.hub_tasks().items() if "/Q0@" in k}
    run_pass()
    ok("a same-name submission during the pause is refused as already queued; the queued one is unchanged and stays off the lab",
       rc and "already queued" in o + e and after == before and not set(E.keys(LAB)) & set(after), (rc, o + e, after))
    rc, out = tq("rm", Q[1])
    ok("once the pause released it the stopped task stays stopped and rm removes it", rc == 0 and not hub(Q[1]), (rc, out, hub(Q[1])))
    assert SW.main(["pause", LAB, "--clear"]) == 0
    SW.drop("drain", TWO)
    open(os.path.join(CTL, "finish_out_P"), "w").close()
    wait_pass(lambda: all(hub(k).get("state") == "done" for k in (P, Q[0], Q[2])), 120, "all done after the pause")
    ok("the moved task ran on site-two", counts(Q[2]).get(proto.EV_RETURNED) and hub(Q[2])["state"] == "done", hub(Q[2]))
    M.MACHINES[LAB]["ready"] = 2


def scenario_window():
    """Resume keeps a GPU's time-window drain (and its end)."""
    if SW.get("drain", f"{LAB}/gpu0"):
        assert SW.main(["drain", f"{LAB}/gpu0", "--clear"]) == 0
    lt = time.localtime(time.time() + 7200)
    M.MACHINES[LAB]["workers"][0]["window"] = (f"{lt.tm_hour:02d}:00", f"{(lt.tm_hour + 1) % 24:02d}:00")
    run_pass()
    w0 = E.fixture.worker_drain(LAB, "gpu0")
    ok("outside its window the GPU is drained until the window opens", w0 and w0["value"] == "on" and w0["until"] and w0.get("by") == proto.WINDOW_BY, w0)
    assert SW.main(["pause", LAB]) == 0
    wait_pass(lambda: SW.pause(LAB)["state"] == "paused", 60, "pause with nothing running")
    assert SW.main(["pause", LAB, "--clear"]) == 0
    contacts()
    w1, d = E.fixture.worker_drain(LAB, "gpu0"), overrides(LAB).get(wid(LAB, "gpu0"), {})
    ok("after the pause is cleared the window drain and its end are unchanged, also on the lab",
       w1 and w1["until"] == w0["until"] and w1.get("by") == proto.WINDOW_BY and d.get("until") == w0["until"] and "*" not in overrides(LAB), (w0, w1, d))
    del M.MACHINES[LAB]["workers"][0]["window"]


def scenario_gpu():
    """5: one GPU drained, a soft drain, a pause stacked on it."""
    assert SW.main(["drain", f"{LAB}/gpu1", "--clear"]) == 0
    assert SW.main(["drain", TWO]) == 0
    A = submit("A", 3, 4000, every=0.2)
    wait_pass(lambda: writers("out_A"), 60, "A runs on the lab")
    first = writers("out_A")[0][0]
    assert SW.main(["drain", f"{LAB}/gpu0"]) == 0
    wait_pass(lambda: writers("out_A") and writers("out_A")[0][0] != first, 120, "A moves to the lab's other GPU")
    ok("drain lab/gpu0: A goes on on gpu1 of the same lab from its local copy, no Store round trip, Hub claim unchanged",
       writers("out_A")[0][1] == LAB and hub(A).get("assigned") == LAB and not store_rounds("A")
       and not any("syncing incomplete" in x and A in x for x in E.LOG), writers("out_A"))
    pid = writers("out_A")[0][0]
    assert SW.main(["drain", f"{LAB}/gpu1", "--soft"]) == 0
    p0 = out_progress(LAB, A)
    for _ in range(3):
        run_pass()
        time.sleep(0.5)
    ok("a soft drain does not interrupt the running training", writers("out_A") == [(pid, LAB)] and out_progress(LAB, A) > p0,
       (writers("out_A"), p0, out_progress(LAB, A)))
    SW.drop("drain", TWO)
    assert SW.main(["pause", LAB]) == 0
    wait_pass(lambda: SW.pause(LAB)["state"] == "paused", 180, "a pause on top of the soft drain completes")
    ok("the pause stopped A and brought its progress to the Store", not [w for w in writers("out_A") if w[1] == LAB]
       and store_rounds("A") and hub(A).get("assigned") != LAB, store_rounds("A")[-1:])
    assert SW.main(["pause", LAB, "--clear"]) == 0
    seen, _ = contacts()
    d = overrides(LAB)
    ok("clearing the pause keeps both GPU drains", "*" not in d and d.get(wid(LAB, "gpu0"), {}).get("value") == "on"
       and d.get(wid(LAB, "gpu1"), {}).get("value") == "soft", d)
    SW.put("pause", LAB, proto.PAUSE_ON, until=time.time() + 3, why_="test expiry")
    contacts()
    ok("a pause with a deadline sends its drain", "*" in overrides(LAB), overrides(LAB))
    time.sleep(3.5)
    seen, (msgs, _) = contacts()
    d = overrides(LAB)
    ok("the pause expires by itself: the pass says so, contacts the lab again and removes only the pause's drain",
       SW.pause(LAB) is None and any("ended" in m for m in msgs) and LAB in seen and "*" not in d
       and d.get(wid(LAB, "gpu0"), {}).get("value") == "on", (msgs, d))
    open(os.path.join(CTL, "finish_out_A"), "w").close()
    wait_pass(lambda: hub(A)["state"] == "done", 180, "A done elsewhere")
    res = json.load(open(os.path.join(SD, "two", "out_A", "result.json")))
    ok("A resumed elsewhere from its progress", res["start"] > 0, res)


def scenario_recover():
    """A failed copy and a copy stopped and released before the pause: the pause brings both checkpoints to the Store and keeps
    their states; an explicit retry and a resume later continue elsewhere from them."""
    for w in ("gpu0", "gpu1"):
        if SW.get("drain", f"{LAB}/{w}"):
            assert SW.main(["drain", f"{LAB}/{w}", "--clear"]) == 0
    assert SW.main(["drain", TWO]) == 0
    X, Y = submit("X", 4, 4000), submit("Y", 4, 4000)
    wait_pass(lambda: out_progress(LAB, X) >= 3 and out_progress(LAB, Y) >= 3, 120, "X and Y write checkpoints on the lab")
    E.central(["stop", "--why", "test", Y])
    wait_pass(lambda: not hub(Y).get("assigned") and rtasks(LAB).get(Y, {}).get("state") == "stopped", 60, "Y stopped and released")
    open(os.path.join(CTL, "fail_out_X"), "w").close()
    E.wait(lambda: rtasks(LAB).get(X, {}).get("state") == "failed", 60, "X fails on the lab")
    assert SW.main(["pause", LAB]) == 0
    wait_pass(lambda: SW.pause(LAB)["state"] == "paused", 180, "the pause completes with a failed and a released stopped copy")
    ok("the pause returned the failed copy's checkpoints and kept it failed, without a retry", store_rounds("X")
       and hub(X)["state"] == "failed" and not hub(X).get("assigned") and X not in rtasks(LAB) and not counts(X).get(proto.EV_RETRY),
       (store_rounds("X")[-1:], hub(X), counts(X)))
    ok("the pause recovered the checkpoints of the copy stopped and released before it; it stays stopped", store_rounds("Y")
       and hub(Y)["state"] == "stopped" and not hub(Y).get("assigned") and Y not in rtasks(LAB), (store_rounds("Y")[-1:], hub(Y)))
    SW.drop("drain", TWO)
    run_pass()
    run_pass()
    ok("with another executor open the failed task still waits for an explicit retry", hub(X)["state"] == "failed", hub(X))
    os.remove(os.path.join(CTL, "fail_out_X"))
    E.central(["retry", X])
    E.central(["resume", Y])
    for n in ("X", "Y"):
        open(os.path.join(CTL, f"finish_out_{n}"), "w").close()
    wait_pass(lambda: hub(X)["state"] == "done" and hub(Y)["state"] == "done", 240, "X and Y done elsewhere")
    for n in ("X", "Y"):
        res = json.load(open(os.path.join(SD, "two", f"out_{n}", "result.json")))
        ok(f"{n} continued on site-two from the checkpoint the pause returned", res["start"] > 0, res)
    assert SW.main(["pause", LAB, "--clear"]) == 0


def main():
    bid = E.setup_common()
    E.wb(os.path.join(SD, "two", "code", "train.py"), TRAIN)
    E.step_deploy(bid)
    assert SW.main(["drain", f"{LAB}/gpu1", "--soft"]) == 0
    F = submit("F", 0, 100000)
    import intents
    assert intents.main(["move", F, "--to", TWO]) == 0
    wait_pass(lambda: writers("out_F"), 60, "F runs on site-two")
    assert SW.main(["drain", TWO, "--soft"]) == 0
    H = submit("H", 1, 60)
    wait_pass(lambda: out_progress(LAB, H) >= 3, 120, "H writes checkpoints on lab")
    L = submit("L", 50, 8)
    wait_pass(lambda: L in rtasks(LAB), 60, "L waits on the lab")
    ok("before the pause: H runs on the lab, L waits there, F holds site-two",
       rtasks(LAB)[H]["state"] == "claimed" and rtasks(LAB)[L]["state"] == "free" and writers("out_F"), rtasks(LAB))
    SW.drop("drain", TWO)
    last = scenario_pause(H, L, F)
    wait_pass(lambda: H in rtasks(TWO) and L in rtasks(TWO), 120, "H and L queued on site-two behind F")
    ok("site-two's GPU is still busy with F, so neither has started there", not writers("out_H") and not writers("out_L"))
    open(os.path.join(CTL, "finish_out_F"), "w").close()
    # A resumed H can finish between two Hub observations. Read the actual
    # launch order after F frees site-two's only GPU, even if both are gone.
    wait_pass(lambda: hub(H)["state"] == "done", 180, "H done on site-two", every=0.3)
    wait_pass(lambda: hub(L)["state"] == "done", 120, "L done")
    with open(os.path.join(CTL, "starts_after_F")) as f:
        starts = f.read().splitlines()
    ok("on site-two H started before L", starts == ["out_H", "out_L"], starts)
    res = json.load(open(os.path.join(SD, "two", "out_H", "result.json")))
    ok("site-two resumed H from the round the lab's writer reached", res == dict(start=last, rounds=60), (res, last))
    ok("L never started before the pause, so it came back without a fetch",
       not any("syncing incomplete" in x and L in x for x in E.LOG), [x for x in E.LOG if L in x])
    for k in (H, L):
        c = counts(k)
        ok(f"{k}: submitted once, no failure, retry or cancel; one release per executor it was on",
           c.get(proto.EV_SUBMITTED) == 1 and not c.get(proto.EV_FAILED) and not c.get(proto.EV_RETRY)
           and c.get(proto.EV_RETURNED) in ((2,) if k == H else (1, 2)), c)
    ok("H's downstream marker exists once it is done", os.path.exists(done_marker("H")))
    wait_pass(lambda: SW.pause(LAB)["state"] == "paused", 60, "the first pause completes")
    scenario_ten()
    scenario_faults()
    scenario_gpu()
    scenario_window()
    scenario_recover()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc(file=sys.stdout)
        print("--- latest check messages ---\n" + "\n".join(E.LOG[-40:]))
        E.FAILS.append(str(e))
    finally:
        E.cleanup()
    print("all passed" if not E.FAILS else f"{len(E.FAILS)} failures")
    sys.exit(1 if E.FAILS else 0)

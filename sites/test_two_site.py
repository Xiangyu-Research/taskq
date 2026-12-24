#!/usr/bin/env python3
"""Two-site pause test: the hub, a separate Store and two resident executors (site-res with two GPUs, site-two with one) from
test_e2e.py's twosite layout; real hub database, file queues, workers, training processes and passes.

    python3 sites/test_two_site.py (E2E_KEEP=1 keeps the temp dir)"""
import json
import os
import shlex
import signal
import sys
import time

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
    more, st = relay.run_all(s, False)
    msgs += more
    stuck.update(st)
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
    assert site_tq(LAB, "release", "--worker", "late-1", "--token", got[1], L)[0] == 0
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
STUCK = set()
_start = E.J.start


def start(d, name, cmd, cwd=None, env=None, **meta):
    if meta.get("step") == "relay_fetch" and meta.get("key") in STUCK:
        E.LOG.append(f"stuck fetch {meta['key']}")
        return None
    return _start(d, name, cmd, cwd=cwd, env=env, **meta)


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
       and SW.drained(LAB, "gpu1")["value"] == "soft", (msg, overrides(LAB)))
    assert SW.main(["drain", TWO]) == 0
    M.MACHINES[LAB]["ready"] = 10
    R = submit("R", 5, 4000)
    wait_pass(lambda: out_progress(LAB, R) >= 2, 120, "R runs on the lab")
    ks = [submit(f"K{i}", 20, 3) for i in range(9)]
    wait_pass(lambda: all(k in rtasks(LAB) for k in ks), 120, "nine more wait on the lab")
    E.central(["stop", "--why", "test", ks[8]])
    run_pass()
    STUCK.add(R)
    E.J.start = start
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
    STUCK.discard(R)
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
    first = {}

    def h_first():
        for k, n in ((H, "out_H"), (L, "out_L")):
            if writers(n) and k not in first:
                first[k] = time.time()
        return hub(H)["state"] == "done"
    wait_pass(h_first, 180, "H done on site-two", every=0.3)
    wait_pass(lambda: hub(L)["state"] == "done", 120, "L done")
    ok("on site-two H started before L", H in first and first[H] < first.get(L, float("inf")), first)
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
    scenario_gpu()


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

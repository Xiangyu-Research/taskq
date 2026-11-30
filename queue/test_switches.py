#!/usr/bin/env python3
"""Day-to-day switches (queue/switches.py) and what reads them:
  1. no hub database: no switches; set / clear / expiry each write one event; bad names, values, machines
     and workers are refused; prune removes what has ended;
  2. readers: holds, pause (mtab.paused), queue off (qstore.DbStore.enabled, expiry honoured);
  3. drain: site_doc per worker id, relay.topup starts nothing on a drained machine, refill.resident_plan skips a drained worker,
     relay.push_switches writes the executor's copy once, stops running hard-drained resident workers, puts the GPU pad switch
     into the same copy; consumers/drain.py and gpu_pad.py read that copy (admit, tick, expiry);
  4. the command line: drain / pause / hold / queue / pad off, each with --clear (no executor contacted: the next pass pushes), and switches.
    python3 queue/test_switches.py"""
import io
import json
import os
import sys
import time
import types
from contextlib import redirect_stderr, redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402
fixture.use()
T = fixture.tmpdir(prefix="tqswitch")
os.environ["HOME"] = os.path.join(T, "home")
os.makedirs(os.environ["HOME"])
os.environ.update(TASKQ_MACHINE="hub", TASKQ_DB=os.path.join(T, "taskq.db"))
for k in ("TASKQ_DIR", "TASKQ_ROOT", "TASKQ_QSTORE"):
    os.environ.pop(k, None)
sys.path.insert(0, HERE)
import proto  # noqa: E402
import db as D  # noqa: E402
import switches as SW  # noqa: E402
import cfg  # noqa: E402
M = cfg.mtab()

fails = 0


def ok(name, cond, extra=""):
    global fails
    print(("PASS:" if cond else "FAIL:") + name + ("" if cond else f" ({extra})"))
    fails += 0 if cond else 1


def evs():
    c = D.connect()
    try:
        return [dict(kind=k, msg=m, site=s) for k, m, s in c.execute("SELECT kind, msg, site FROM log WHERE source='switch' ORDER BY id")]
    finally:
        c.close()


def cli(*a):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = SW.main(list(a))
    return rc, out.getvalue() + err.getvalue()


# 1. no database, then set / clear / expiry
ok("no database: no switches", SW.rows() == [] and SW.drained("site-res") is None)
SW._cache[1] = None
D.connect(create=True).close()
now = time.time()
r = SW.put("drain", "site-res", "soft", why_="testing")
ok("set: stored and read back", SW.drained("site-res")["value"] == "soft" and SW.get("drain", "site-res")["why"] == "testing")
e = evs()
ok("set: one event", len(e) == 1 and e[0]["kind"] == "set" and "drain site-res soft" in e[0]["msg"], e)
SW.put("drain", "site-res", "on")
ok("set again: replaced, not added", len([x for x in SW.rows() if x["name"] == "drain"]) == 1 and SW.drained("site-res")["value"] == "on")
ok("clear: removed with an event", SW.drop("drain", "site-res") and SW.get("drain", "site-res") is None and evs()[-1]["kind"] == "cleared")
ok("clear what is not set: None, no event", SW.drop("drain", "site-res") is None and len(evs()) == 3)
for bad, args in (("unknown name", ("nope", "", "on")), ("bad value", ("drain", "site-res", "maybe")),
                  ("unknown machine", ("drain", "nowhere", "on")), ("unknown worker", ("drain", "site-res/gpu9", "on")),
                  ("worker on a machine-only switch", ("pause", "site-res/gpu0", "on")), ("not an executor", ("gpu_pad", "hub", "off")),
                  ("a kind that is config, not a switch", ("ready", "site-res", "2")),
                  ("target on the queue switch", ("queue", "hub", "off")), ("no target", ("drain", "", "on"))):
    try:
        SW.put(*args)
        ok(f"refused: {bad}", False, "accepted")
    except ValueError:
        ok(f"refused: {bad}", True)
try:
    SW.put("pause", "site-slurm", "on", until=now - 5)
    ok("refused: an end time in the past", False, "accepted")
except ValueError:
    ok("refused: an end time in the past", True)
SW.put("pause", "site-slurm", "on", until=now + 60, why_="maintenance")
ok("pause: mtab.paused says why and until", "maintenance" in (M.paused("site-slurm") or "") and "until" in M.paused("site-slurm"))
ok("ended switch: not in force", SW.get("pause", "site-slurm", now + 120) is None)
msgs = SW.prune(now + 120)
ok("prune: removes what ended, with an event", len(msgs) == 1 and evs()[-1]["kind"] == "expired" and SW.all_rows() == [],
   (msgs, SW.all_rows()))

# 2. other readers
SW.put("hold", "lprob/*", "on")
ok("hold: listed", SW.holds() == ["lprob/*"])
SW.drop("hold", "lprob/*")
import qstore  # noqa: E402
st = qstore.DbStore()
ok("queue: on by default", st.enabled())
SW.put("queue", "", "off", until=time.time() + 1, why_="pausing for a move")
ok("queue off: DbStore.enabled is False", not st.enabled() and "pausing for a move" in SW.why(SW.queue_off()))
time.sleep(1.2)
ok("queue off ended: on again before any prune", st.enabled() and SW.queue_off() is None)
SW.prune()

# 3. drain
ws = {w["name"]: w for w in M.workers("site-res")}
g0 = ws["gpu0"]
SW.put("drain", "site-res/gpu0", "on", why_="someone needs the card")
doc = SW.site_doc("site-res", {n: w["id"] for n, w in ws.items()})
ok("site_doc: keyed by worker id", list(doc.get("drain", {})) == [g0["id"]] and doc["drain"][g0["id"]]["value"] == "on", doc)
ok("one worker drained: machine not drained", SW.machine_drained("site-res", list(ws)) is None)
import refill  # noqa: E402
rs = dict(jobs=[], taskq=dict(tasks=[dict(key="k1", state=proto.S_FREE, spec=dict(kind="gpu"), kind="gpu")]))
orig_unclaimed = refill.unclaimed
refill.unclaimed = lambda tq, kind: True
try:
    subs, why, _ = refill.resident_plan("site-res", rs)
finally:
    refill.unclaimed = orig_unclaimed
ok("resident_plan: a drained worker is not started", g0["id"] not in [w["id"] for w in subs] and "drained" in why, (subs, why))
import relay  # noqa: E402
SW.put("drain", "site-res", "soft")
subs, why, _ = relay.topup("site-res", rs)
ok("topup: a drained machine starts nothing", subs == [] and why.startswith("drained"), why)
SW.drop("drain", "site-res")

sent = []


def run(c, i=None):
    sent.append((c, i))
    return 0, "", ""


wj = dict(id=7, name=g0["id"], state="running", rc=None)
rs = dict(jobs=[wj])
msgs, stuck = relay.push_switches("site-res", rs, dry=True)
ok("push dry: says what, sends nothing", msgs and "would push" in msgs[0] and not sent, msgs)
msgs, stuck = relay.push_switches("site-res", rs, dry=False, run=run)
wrote = [x for x in sent if x[1] is not None]
kills = [x for x in sent if " stop " in x[0]]
ok("push: writes the executor's copy", len(wrote) == 1 and json.loads(wrote[0][1]) == doc and proto.ROOT["overrides"] in wrote[0][0], sent)
ok("push: stops the running drained worker's job", len(kills) == 1 and "jobs.py stop " in kills[0][0]
   and kills[0][0].endswith(f"/{proto.ROOT['jobs']} {g0['id']}"), sent)
ok("push: no GPU pad entry without its switch", "gpu_pad" not in json.loads(wrote[0][1]))
sent.clear()
msgs, stuck = relay.push_switches("site-res", dict(jobs=[dict(wj, state="stopped", rc=0)]), dry=False, run=run)
ok("push again, nothing changed and the worker stopped: nothing sent", sent == [] and msgs == [], sent)
SW.put("gpu_pad", "site-slurm", "off", until=time.time() + 3600, why_="cluster quiet")
ok("site_doc: the GPU pad switch only in its own machine's copy", "gpu_pad" not in SW.site_doc("site-slurm2", {})
   and SW.site_doc("site-slurm", {})["gpu_pad"]["why"] == "cluster quiet")
msgs, stuck = relay.push_switches("site-slurm", dict(), dry=False, run=run)
pad_doc = json.loads(sent[0][1]) if sent and sent[0][1] else {}
ok("gpu_pad off: written into that machine's copy, with its end and reason", len(sent) == 1 and proto.ROOT["overrides"] in sent[0][0]
   and pad_doc.get("gpu_pad", {}).get("value") == "off" and pad_doc["gpu_pad"]["until"] and msgs and "pushed switches" in msgs[0], (sent, msgs))
sent.clear()
SW.drop("gpu_pad", "site-slurm")
relay.push_switches("site-slurm", dict(), dry=False, run=run)
ok("gpu_pad back on: the copy no longer has it", [json.loads(i) for _, i in sent if i is not None] == [{}], sent)
sent.clear()
relay.push_switches("site-slurm", dict(), dry=False, run=run)
ok("gpu_pad: nothing changed, nothing sent", sent == [], sent)


def fail(c, i=None):
    return 1, "", "Permission denied"


SW.put("drain", "site-slurm", "on")
msgs, stuck = relay.push_switches("site-slurm", dict(), dry=False, run=fail)
ok("push fails: one alert, not marked as pushed", list(stuck) == [proto.alert_id("site", "site-slurm", "switches")]
   and SW.pushed("site-slurm").get("doc") == {}, (stuck, SW.pushed("site-slurm")))
SW.drop("drain", "site-slurm")

root = os.path.join(T, "root")
os.makedirs(os.path.join(root, "state"))
os.environ["TASKQ_ROOT"] = root
import importlib.util  # noqa: E402
spec_ = importlib.util.spec_from_file_location("drain_plugin", os.path.join(HERE, "consumers", "drain.py"))
DP = importlib.util.module_from_spec(spec_)
spec_.loader.exec_module(DP)
calls = []
w = types.SimpleNamespace(W=g0["id"], qdir=os.path.join(root, "queue"), runs={}, zomb={}, shutdown=lambda m, rc: calls.append((m, rc)))
ok("plugin: no file → claims", DP.admit(w) is None)
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(doc, f)
ok("plugin: drained → no claim, says why", "someone needs the card" in (DP.admit(w) or ""))
w.runs = {1: object()}
DP.tick(w)
ok("plugin on: running → stop, release, exit 0", calls and calls[-1][1] == 0 and "releasing" in calls[-1][0], calls)
calls.clear()
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump({"drain": {"*": dict(value="soft", until=None, why="")}}, f)
DP.tick(w)
ok("plugin soft: running → keeps going", calls == [] and DP.admit(w) == "drained")
w.runs = {}
DP.tick(w)
ok("plugin soft: idle → exit 0", calls and calls[-1][1] == 0)
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump({"drain": {"*": dict(value="on", until=time.time() - 1, why="")}}, f)
ok("plugin: ended entry no longer counts", DP.admit(w) is None)
w2 = types.SimpleNamespace(W="other-worker", qdir=w.qdir)
with open(os.path.join(root, proto.ROOT["overrides"]), "w") as f:
    json.dump(doc, f)
ok("plugin: another worker's entry does not count", DP.admit(w2) is None)
import gpu_pad as G  # noqa: E402
ov = os.path.join(root, proto.ROOT["overrides"])
ok("gpu_pad: reads the root's copy", G.default_switch() == ov)
ok("gpu_pad: no entry → on", G.pad_off(ov) is None)
with open(ov, "w") as f:
    json.dump(pad_doc, f)
ok("gpu_pad: the hub's entry → off, with its reason", (G.pad_off(ov) or {}).get("why") == "cluster quiet")
ok("gpu_pad: ended entry no longer counts", G.pad_off(ov, now=pad_doc["gpu_pad"]["until"] + 1) is None)
with open(ov, "w") as f:
    f.write("not json")
ok("gpu_pad: unreadable copy → on", G.pad_off(ov) is None)
os.environ.pop("TASKQ_ROOT")
SW.drop("drain", "site-res/gpu0")

# 4. command line (an executor is never contacted: the hub's next pass pushes the change)
pushed = []
relay.push_switches = lambda name, rs, dry, now=False, run=None: (pushed.append(name) or [f"pushed {name}"], {})
rc, out = cli("drain", "site-res/gpu1", "--for", "2h", "--why", "card swap")
r = SW.get("drain", "site-res/gpu1")
ok("drain: set with an end about 2h away, left to the next pass", rc == 0 and r and abs(r["until"] - time.time() - 7200) < 60 and not pushed
   and "the hub pushes this to site-res at its next pass" in out, out)
rc, out = cli("switches", "--json")
j = json.loads(out.split(proto.JSON_MARK, 1)[1])
ok("switches --json: the switch, with the fields", rc == 0 and [x["target"] for x in j["switches"]] == ["site-res/gpu1"]
   and set(j) == set(proto.SWITCH_TOP) and set(j["switches"][0]) == set(proto.SWITCH_FIELDS), out)
rc, out = cli("switches")
ok("switches: one line per switch, with its reason", rc == 0 and "site-res/gpu1" in out and "card swap" in out, out)
rc, out = cli("drain", "site-res/gpu1", "--clear")
ok("drain --clear: removed, left to the next pass", rc == 0 and SW.get("drain", "site-res/gpu1") is None and not pushed
   and "the hub pushes this to site-res at its next pass" in out, out)
rc, out = cli("drain", "site-res/gpu1", "--clear")
ok("drain --clear what is not drained: exit 1", rc == 1, out)
try:
    with redirect_stderr(io.StringIO()):
        SW.main(["drain", "site-res", "--clear", "--for", "2h"])
    ok("--clear with --for: refused", False, "accepted")
except SystemExit as e:
    ok("--clear with --for: refused", e.code == 2)
rc, out = cli("drain", "nowhere")
ok("drain an unknown machine: exit 2 with the machines", rc == 2 and "site-res" in out, out)
rc, out = cli("pause", "site-slurm2", "--until", "23:59")
ok("pause --until HH:MM: in force, ends within a day", rc == 0 and 0 < SW.get("pause", "site-slurm2")["until"] - time.time() <= 86400, out)
rc, out = cli("pause", "site-slurm2", "--clear")
ok("pause --clear", rc == 0 and SW.get("pause", "site-slurm2") is None, out)
rc, out = cli("queue", "off", "--why", "moving disks")
ok("queue off", rc == 0 and not qstore.DbStore().enabled(), out)
rc, out = cli("queue", "--clear")
ok("queue --clear", rc == 0 and qstore.DbStore().enabled(), out)
try:
    with redirect_stderr(io.StringIO()):
        SW.main(["queue"])
    ok("queue with neither off nor --clear: refused", False, "accepted")
except SystemExit as e:
    ok("queue with neither off nor --clear: refused", e.code == 2)
rc, out = cli("hold", "lprob/*", "--for", "30m", "--why", "checking")
ok("hold: listed for advance", rc == 0 and SW.holds() == ["lprob/*"], out)
rc, out = cli("hold", "lprob/*", "--clear")
ok("hold --clear", rc == 0 and SW.holds() == [], out)
rc, out = cli("off", "site-slurm", "--why", "cluster quiet")
ok("pad off: set, left to the next pass", rc == 0 and SW.get("gpu_pad", "site-slurm") and not pushed
   and "the hub pushes this to site-slurm at its next pass" in out, out)
rc, out = cli("off", "hub")
ok("pad off on a machine that is not an executor: exit 2", rc == 2 and "not an executor" in out, out)
rc, out = cli("off", "site-slurm", "--clear")
ok("pad off --clear: removed, left to the next pass", rc == 0 and not SW.get("gpu_pad", "site-slurm") and not pushed, out)
ok("every change wrote one event", all(x["msg"] for x in evs()) and len([x for x in evs() if x["kind"] == "set"]) >= 10)

print(f"\n{'all passed' if not fails else f'{fails} failed'}")
sys.exit(1 if fails else 0)

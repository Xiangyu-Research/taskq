#!/usr/bin/env python3
"""Tests for queue/migrate.py (taskq self migrate) and the on-disk format stamp: the testdata machine table, the hub state dir,
each machine's root and the store data dir all in temp dirs, stamped with this code's format.
  1. the format stamp helpers (common.format_*);
  2. STEPS are numbered one per format from MIN_FORMAT + 1 to proto.FORMAT; pending;
  3-7 run the framework with a fake step (FAKE_SRC: to format proto.FORMAT + 1, it appends one line to a marker file in each
     place), installed in the hub process and in the new bundle's migrate.py, since every real step is deleted once all places
     are past it:
  3. the default (and --list) only lists: not one byte changes anywhere (no bundle pushed, no lock, no database written);
  4. Stops (a root cannot be read, a root newer than this code, a root older than MIN_FORMAT, a hub step that cannot be done,
     a scheduling pass running): exit 1, disk unchanged;
  5. --apply: snapshot of the hub database and stamp; each root switched to the new bundle (claimed tasks left), the
     root step applied once, stamped; the hub step applied once, the hub stamped last;
  6. running --apply again: nothing to do, nothing on disk changes; a root left behind is migrated alone;
  7. snapshots: only the newest proto.SNAPSHOT_KEEP stay; this code itself (no fake step) finds nothing to do; a hub database
     older than this code is listed and migrated, a newer one stops --apply;
  8. the stamp binds this code: workers claim nothing, passes and relay steps refuse; new roots are stamped.
The root half really runs migrate.py root from the new bundle through relay_remote.op: the bundle is hand-built (this core at
proto.BUNDLE_CORE, .taskq.toml points to the test config and plugins); the hub (the store, ssh=None) runs locally, other
machines via fake ssh locally (a marker file makes one unreachable). The hub half runs migrate.main in a process started by
this file with --run (fake step) or --run-real (the process points each machine's root, conda and the store data dir at
temp dirs).
    python3 queue/test_migrate.py
"""
import json
import os
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(HERE, "testdata"))
import fixture  # noqa: E402

DRIVER = sys.argv[1:2] in (["--run"], ["--run-real"])
if DRIVER:  # child process started by this file: environment (HOME, TASKQ_DB, RELAY_SSH, TQM_T) set by the parent
    fixture.use()
    T = os.environ["TQM_T"]
else:
    fixture.use()
    T = fixture.tmpdir(prefix="tqm")
    os.environ["TQM_T"] = T
    os.environ["HOME"] = os.path.join(T, "home")
    os.makedirs(os.environ["HOME"])
HOME = os.environ["HOME"]
os.environ.pop("TASKQ_AGENT_HOME", None)
STATE = os.path.join(HOME, ".local", "state", "taskq")  # testdata .taskq.toml state
os.environ["TASKQ_DB"] = os.path.join(STATE, "taskq.db")
os.environ.pop("TASKQ_STATE", None)
sys.path.insert(0, HERE)
import cfg  # noqa: E402
cfg.use_config()
sys.path.insert(0, os.path.join(CORE, "sites"))
import mtab as M  # noqa: E402
import proto  # noqa: E402

CONDA = os.path.join(T, "conda")
DATA = os.path.join(T, "data")
ROOTS = {"hub": os.path.join(HOME, "demo_root"), "site-res": os.path.join(T, "roots", "res"),
         "site-slurm": os.path.join(T, "roots", "slurm"), "site-slurm2": os.path.join(T, "roots", "slurm2")}
EXECS = ("site-res", "site-slurm", "site-slurm2")
FAKE_SSH = os.path.join(T, "fake_ssh")
NEWB = "newbundle0000001"  # the bundle self migrate pushes (relay.wanted_bundle / deploy replaced in the driver process)
NEWB_REAL = "realbundle000001"  # the same with this code's own migrate.py (--run-real)
os.environ["TASKQ_SWITCH_HOLD"] = "0"
F = proto.FORMAT  # this code's format: every place starts there
FAKE = F + 1      # the fake step's
# A step to format proto.FORMAT + 1, run inside migrate's module namespace: on the hub and in each root it appends one JSON
# line (what the framework handed it) to a marker file; a hub state dir holding fake_stop makes the hub step impossible.
FAKE_SRC = '''
def _fake_mark(p, rec, say, dry):
    say(f"fake step: append to {p}")
    if not dry:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "a") as f:
            f.write(json.dumps(rec) + "\\n")


def _fake_hub(ctx, say, dry):
    if os.path.exists(os.path.join(ctx["home"], "fake_stop")):
        raise Stop("the fake hub step cannot be done")
    _fake_mark(os.path.join(ctx["home"], "fake_step"), dict(home=ctx["home"]), say, dry)


def _fake_root(ctx, say, dry):
    _fake_mark(os.path.join(ctx["root"], proto.ROOT["state"], "fake_step"),
               dict(queue=ctx["queue"], busy=sorted(ctx["busy"]), data=ctx["data"]), say, dry)


MIN_FORMAT = proto.FORMAT
proto.FORMAT += 1
STEPS = [Step(proto.FORMAT, "fake step (test_migrate.py)", hub=_fake_hub, root=_fake_root)]
'''
MAIN = '\nif __name__ == "__main__":'


def install_fake(mod):
    exec(FAKE_SRC, mod.__dict__)


def write(p, text):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        f.write(text)
    return p


def read(p):
    with open(p, encoding="utf-8") as f:
        return f.read()


def jl(rows):
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)


def make_bundle(root, bid, fake=False):
    """Hand-built bundle <root>/code/<bid>: this core at proto.BUNDLE_CORE, .taskq.toml points to the test config and plugins.
    fake: the core's entries linked one by one, except queue/migrate.py: a copy with FAKE_SRC before its main."""
    b = os.path.join(root, proto.ROOT["code"], bid)
    if os.path.isdir(b):
        return b
    bc = os.path.join(b, proto.BUNDLE_CORE)
    if not fake:
        os.makedirs(os.path.dirname(bc))
        os.symlink(CORE, bc)
    else:
        os.makedirs(os.path.join(bc, "queue"))
        for f in os.listdir(CORE):
            if f not in ("queue", ".git", "__pycache__"):
                os.symlink(os.path.join(CORE, f), os.path.join(bc, f))
        for f in os.listdir(HERE):
            if f not in ("migrate.py", "__pycache__"):
                os.symlink(os.path.join(HERE, f), os.path.join(bc, "queue", f))
        src = read(os.path.join(HERE, "migrate.py"))
        assert src.count(MAIN) == 1
        write(os.path.join(bc, "queue", "migrate.py"), src.replace(MAIN, "\n" + FAKE_SRC + MAIN))
    with open(os.path.join(b, ".taskq.toml"), "w", encoding="utf-8") as f:
        f.write(f"config = {json.dumps(fixture.CONFIG)}\nplugins = {json.dumps([fixture.PLUGINS])}\n")
    return b


def fake_deploy(name, bid, path, claims=None, switch=True):
    r = os.path.expanduser(M.MACHINES[name]["root"])
    make_bundle(r, bid, fake=bid == NEWB)
    with open(os.path.join(r, proto.ROOT["machine"]), "w") as f:
        f.write(name + "\n")


def patch():
    """In-process: each machine's conda points at a temp dir (python3 is the one running the tests); roots other than the hub and the store data dir point at temp dirs."""
    for n, m in M.MACHINES.items():
        m["conda"] = (CONDA, m["conda"][1])
        if n != "hub":
            m["root"] = ROOTS[n]
    M.MACHINES["hub"]["data"] = DATA


patch()
if DRIVER:
    import migrate  # noqa: E402
    import relay  # noqa: E402
    relay.wanted_bundle = (lambda: (NEWB_REAL if sys.argv[1] == "--run-real" else NEWB, None))
    relay.deploy = fake_deploy
    if sys.argv[1] == "--run":
        install_fake(migrate)
    sys.exit(migrate.main(sys.argv[2:]))

os.environ["RELAY_SSH"] = FAKE_SSH
import common as C  # noqa: E402
import migrate as MG  # noqa: E402
import db as DB  # noqa: E402

fails = 0


def ok(what, cond):
    global fails
    print(("PASS:" if cond else "FAIL:") + what, flush=True)
    fails += 0 if cond else 1


# ---------------- environment: conda, fake ssh, each machine's bundle ----------------
os.makedirs(os.path.join(CONDA, "bin"))
os.symlink(sys.executable, os.path.join(CONDA, "bin", "python3"))
with open(FAKE_SSH, "w") as f:  # skip -o options; -O check (persistent connection) counts as reachable; a host with a marker file is unreachable; drop the host name, run locally, without hub-only variables
    f.write("#!/bin/bash\nwhile [[ $1 == -o ]]; do shift 2; done\n[[ $1 == -O ]] && exit 0\n"
            f'[[ -e {T}/unreachable_$1 ]] && {{ echo "ssh: connect to host $1 port 22: Connection refused" >&2; exit 255; }}\nh=$1; shift\n'
            "cd / && exec env " + " ".join(f"-u {v}" for v in proto.HUB_ONLY_ENV) + f' HOME={T}/home_$h bash -c "$*"\n')
os.chmod(FAKE_SSH, 0o755)  # each host its own home dir
for n, m in M.MACHINES.items():
    if m.get("ssh"):
        os.makedirs(os.path.join(T, "home_" + m["ssh"]), exist_ok=True)
for r in ROOTS.values():
    make_bundle(r, "oldbundle")
    os.symlink("oldbundle", os.path.join(r, proto.ROOT["current"]))
    os.makedirs(os.path.join(r, proto.ROOT["state"]))


# the format stamp helpers (the check on: TASKQ_FORMAT_ANY=0)
os.environ["TASKQ_FORMAT_ANY"] = "0"
FP = os.path.join(T, "fmt", proto.FORMAT_FILE)
why = C.format_problem(FP)
ok(f"format stamp: none -> format 0, the check says run taskq self migrate ({why})",
   C.format_on_disk(FP) == 0 and "no stamp" in why and "taskq self migrate" in why and not os.path.exists(FP))
ok("format stamp: fresh (nothing from an older taskq) -> stamped with this code's format, fine",
   C.format_problem(FP, fresh=True) is None and read(FP) == f"{proto.FORMAT}\n")
write(FP, f"{proto.FORMAT + 1}\n")
why = C.format_problem(FP, fresh=True)
ok(f"format stamp: newer than the code -> says update taskq; fresh never overwrites a stamp ({why})",
   "newer than this taskq" in why and read(FP) == f"{proto.FORMAT + 1}\n")
write(FP, "x\n")
ok("format stamp: unreadable -> None, the check says so", C.format_on_disk(FP) is None and "cannot read" in C.format_problem(FP))
os.environ["TASKQ_FORMAT_ANY"] = "1"
ok("format stamp: TASKQ_FORMAT_ANY=1 (tests) turns the check off", C.format_problem(FP) is None)
os.environ["TASKQ_FORMAT_ANY"] = "0"
os.environ["TASKQ_ROOT"] = "/r/x"
ok("format stamp: in a root it is <root>/state/format (proto.ROOT format)", C.format_path() == "/r/x/" + proto.ROOT["format"])
del os.environ["TASKQ_ROOT"]
ok("format stamp: on the hub it is <state dir>/format", C.format_path() == os.path.join(STATE, proto.FORMAT_FILE))
os.environ["TASKQ_FORMAT_ANY"] = "1"


# ---------------- 2. the steps ----------------
ok(f"STEPS: one per format from MIN_FORMAT + 1 to proto.FORMAT ({[s.to for s in MG.STEPS]}), each with something to do",
   [s.to for s in MG.STEPS] == list(range(MG.MIN_FORMAT + 1, proto.FORMAT + 1)) and all(s.hub or s.root for s in MG.STEPS))
ok("pending: nothing for a place in this code's format", MG.pending(proto.FORMAT) == [])
for bad, word in ((proto.FORMAT + 1, "newer"), (MG.MIN_FORMAT - 1, "older taskq"), (None, "cannot read")):
    try:
        MG.pending(bad)
        ok(f"pending({bad}) stops", False)
    except MG.Stop as e:
        ok(f"pending({bad}) stops: {e}", word in str(e))
KEEP_STEPS = (MG.STEPS, MG.MIN_FORMAT, proto.FORMAT)
install_fake(MG)
ok("pending with a step: the steps after the stamp, up to proto.FORMAT",
   [s.to for s in MG.pending(F)] == [FAKE] and MG.pending(FAKE) == [] and proto.FORMAT == FAKE)
MG.STEPS, MG.MIN_FORMAT, proto.FORMAT = KEEP_STEPS

# ---------------- disk state in this code's format ----------------
sf = proto.safe
Q = proto.QUEUE
R1, R2, R3 = ROOTS["site-res"], ROOTS["site-slurm"], ROOTS["site-slurm2"]
Q1, Q2 = os.path.join(R1, proto.ROOT["queue"]), os.path.join(R2, proto.ROOT["queue"])
A, BUSY = "infer/t0_f0", "D101_alpha/V_save/1"
# executors: an unclaimed task and a claimed one (its worker keeps it)
write(os.path.join(Q1, Q["tasks"]), jl([dict(order=1, nice=0, key=A, exp=None, recipe="command", params=dict(cmd="a"), added=0),
                                        dict(order=2, nice=0, key=BUSY, exp=None, recipe="command", params=dict(cmd="c"), added=0)]))
BUSY_CLAIM = write(os.path.join(Q1, Q["claims"], sf(BUSY), proto.CLAIM_INFO), json.dumps(dict(worker="1234", token="tk")))
write(os.path.join(Q2, Q["tasks"]), "")
# hub database (only the snapshot reads it)
os.makedirs(STATE, exist_ok=True)
con = sqlite3.connect(os.environ["TASKQ_DB"])
con.executescript(DB.SCHEMA)
con.execute("INSERT INTO meta(k, v) VALUES('mark', '\"before\"')")
con.execute(f"PRAGMA user_version={DB.UPGRADE[0]}")
con.commit()
con.close()
ROOT_STAMP = {n: os.path.join(r, proto.ROOT["format"]) for n, r in ROOTS.items()}
HUB_STAMP = os.path.join(STATE, proto.FORMAT_FILE)
for p in [HUB_STAMP, *ROOT_STAMP.values()]:
    write(p, f"{F}\n")
HUB_MARK = os.path.join(STATE, "fake_step")
ROOT_MARK = {n: os.path.join(r, proto.ROOT["state"], "fake_step") for n, r in ROOTS.items()}
LABEL = {n: M.MACHINES[n]["label"] for n in ROOTS}


def tree():
    """Everything under the temp dir (no symlink following, skip __pycache__): path -> kind and content."""
    out = {}
    for dp, dns, fns in os.walk(T):
        dns[:] = [d for d in dns if d != "__pycache__"]
        for n in dns + fns:
            p = os.path.join(dp, n)
            if os.path.islink(p):
                out[p] = ("link", os.readlink(p))
            elif os.path.isdir(p):
                out[p] = ("dir",)
            else:
                with open(p, "rb") as f:
                    out[p] = ("file", f.read())
    return out


def diff(a, b):
    return sorted(p for p in set(a) | set(b) if a.get(p) != b.get(p))


def taskq_cli(*args):
    r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "self", "migrate", *args], capture_output=True, text=True, timeout=300)
    return r.returncode, r.stdout + r.stderr


def run(*args, real=False):
    r = subprocess.run([sys.executable, os.path.abspath(__file__), "--run-real" if real else "--run", *args],
                       capture_output=True, text=True, timeout=900)
    return r.returncode, r.stdout, r.stderr


def stamp(p):
    return C.format_on_disk(p)


def marks(p):
    """The marker file's records, one per time the fake step ran there; None when it never ran."""
    return [json.loads(x) for x in read(p).splitlines()] if os.path.exists(p) else None


# ---------------- 3. listing changes nothing ----------------
rc, out = taskq_cli("--help")
ok("bin/taskq self migrate --help", rc == 0 and "--apply" in out and "--list" in out)
t0 = tree()
rc, out, err = run()
d = diff(t0, tree())
ok(f"default (list): exit code 0, not one byte changes anywhere: no bundle pushed, no lock, no database ({d[:5]} {err.strip()[-300:]})",
   rc == 0 and d == [] and not os.path.exists(os.path.join(R1, proto.ROOT["code"], NEWB)))
ok(f"lists: this code's format, the hub in format {F} with the step and what its hub part would change ({out[:1500]})",
   f"this taskq: on-disk format {FAKE} (migrates from format {F} on)" in out and f"hub {STATE}: format {F}\n" in out
   and f"step {FAKE}: fake step" in out and f"fake step: append to {HUB_MARK}" in out)
ok("lists: each root's format and the step it needs; says nothing changed",
   all(f"{LABEL[n]}: format {F}\n" in out for n in ROOTS) and "its root part, after switching to the new bundle" in out
   and "listed only, nothing changed" in out)
rc, out2, err = run("--list")
ok("--list: the same listing", rc == 0 and out2 == out and diff(t0, tree()) == [])
rc, out2 = taskq_cli("--list", "--apply")
ok("--list and --apply together: usage error", rc == 2)

# ---------------- 4. Stops: nothing changes ----------------
unreach = write(os.path.join(T, "unreachable_fake-site-slurm2"), "")
t1 = tree()
rc, out, err = run()
ok(f"a root that cannot be read: the listing says so and that it cannot apply yet ({out.strip()[-300:]})",
   rc == 0 and "Slurm2: cannot read its root" in out and "cannot apply yet" in out)
rc, out, err = run("--apply")
d = diff(t1, tree())
ok(f"--apply with a root that cannot be read: exit 1, no traceback, says which, nothing changed ({d[:5]} {err.strip()[-300:]})",
   rc == 1 and "Traceback" not in err and "Slurm2" in err and "nothing changed" in err and d == [])
os.remove(unreach)
write(ROOT_STAMP["site-slurm2"], f"{FAKE + 1}\n")
t1 = tree()
rc, out, err = run("--apply")
d = diff(t1, tree())
ok(f"--apply with a root newer than this code: exit 1, says update taskq, nothing changed ({d[:5]} {err.strip()[-200:]})",
   rc == 1 and "newer than this taskq" in err and d == [])
os.remove(ROOT_STAMP["site-slurm2"])
t1 = tree()
rc, out, err = run("--apply")
d = diff(t1, tree())
ok(f"--apply with a root older than MIN_FORMAT (no stamp: format 0): exit 1, says use an older taskq, nothing changed ({d[:5]} {err.strip()[-200:]})",
   rc == 1 and f"from format {F} on" in err and "older taskq" in err and d == [])
write(ROOT_STAMP["site-slurm2"], f"{F}\n")
STOP = write(os.path.join(STATE, "fake_stop"), "")
t1 = tree()
rc, out, err = run("--apply")
d = diff(t1, tree())
ok(f"--apply when a hub step cannot be done: exit 1 before anything changes, roots untouched ({d[:5]} {err.strip()[-200:]})",
   rc == 1 and f"hub step {FAKE}: the fake hub step cannot be done" in err and d == [])
os.remove(STOP)
LOCK = MG.pass_lock()  # a pass holds its lock
t1 = tree()
rc, out, err = run("--apply")
d = diff(t1, tree())
LOCK.close()
ok(f"--apply while a pass runs: exit 1, says so, nothing changed ({d[:5]} {err.strip()[-200:]})",
   rc == 1 and "a scheduling pass is running" in err and d == [])
LOCKFILE = LOCK.name
t0[os.path.dirname(LOCKFILE)], t0[LOCKFILE] = ("dir",), ("file", b"")
ok(f"after the Stop cases: disk is back to how it was (but for the pass lock file) {diff(t0, tree())[:5]}", diff(t0, tree()) == [])

# ---------------- 5. --apply ----------------
rc, out, err = run("--apply")
ok(f"--apply: exit code 0 ({(err or out).strip()[-800:]})", rc == 0 and "migration complete" in out)
ok("every place stamped with the step's format: the hub and every root",
   stamp(HUB_STAMP) == FAKE and all(stamp(p) == FAKE for p in ROOT_STAMP.values()) and read(HUB_STAMP) == f"{FAKE}\n")
SNAPS = os.path.join(STATE, proto.SNAPSHOTS)
snaps = sorted(os.listdir(SNAPS)) if os.path.isdir(SNAPS) else []
snap_ok = False
if len(snaps) == 1:
    sd = os.path.join(SNAPS, snaps[0])
    sc = sqlite3.connect(os.path.join(sd, proto.DB))
    snap_ok = (snaps[0].endswith(f"-format{F}") and sc.execute("PRAGMA user_version").fetchone()[0] == DB.UPGRADE[0]
               and sc.execute("SELECT v FROM meta WHERE k='mark'").fetchone() == ('"before"',)
               and read(os.path.join(sd, proto.FORMAT_FILE)) == f"{F}\n")
    sc.close()
ok(f"a snapshot before applying: the hub database and the stamp as they were ({snaps})", snap_ok)
_c = sqlite3.connect(os.environ["TASKQ_DB"])
ok("the hub database: brought to this code's schema, its rows kept; the step did not touch it",
   _c.execute("PRAGMA user_version").fetchone()[0] == DB.VERSION
   and _c.execute("SELECT v FROM meta WHERE k='mark'").fetchone() == ('"before"',))
_c.close()
ok(f"the hub step ran once, in the hub state dir ({marks(HUB_MARK)})", marks(HUB_MARK) == [dict(home=STATE)])
ok("executors switched to the new bundle, the machine name recorded, no held tasks left",
   all(os.readlink(os.path.join(ROOTS[n], proto.ROOT["current"])) == NEWB
       and read(os.path.join(ROOTS[n], proto.ROOT["machine"])) == n + "\n"
       and not os.path.exists(os.path.join(ROOTS[n], proto.ROOT["queue"], Q["held"])) for n in EXECS))
RM1 = marks(ROOT_MARK["site-res"])
ok(f"the root step ran once in each executor, with its queue dir, its claimed tasks and its data dir ({RM1})",
   RM1 == [dict(queue=Q1, busy=[sf(BUSY)], data=[os.path.join(R1, proto.ROOT["data"])])]
   and all(marks(ROOT_MARK[n]) == [dict(queue=os.path.join(ROOTS[n], proto.ROOT["queue"]), busy=[],
                                        data=[os.path.join(ROOTS[n], proto.ROOT["data"])])] for n in ("site-slurm", "site-slurm2")))
ok("a claimed task: claim and queue entry left as they are, listed; the unclaimed one back in the queue",
   read(BUSY_CLAIM) == json.dumps(dict(worker="1234", token="tk")) and BUSY in read(os.path.join(Q1, Q["tasks"]))
   and A in read(os.path.join(Q1, Q["tasks"])) and "1 claimed task(s) keep running" in out)
ok(f"the store root (not an executor): not switched here (relay does it), the step ran once with the store's data dir, stamped "
   f"({marks(ROOT_MARK['hub'])})",
   os.readlink(os.path.join(ROOTS["hub"], proto.ROOT["current"])) == "oldbundle" and stamp(ROOT_STAMP["hub"]) == FAKE
   and marks(ROOT_MARK["hub"]) == [dict(queue=None, busy=[], data=[os.path.join(ROOTS["hub"], proto.ROOT["data"]), DATA])])
ok(f"each root reports its format change ({out[out.find('== '):][:400]})",
   all(f"== {LABEL[n]}: format {F} -> {FAKE}" in out for n in ROOTS) and f"hub: format {FAKE}" in out)

# ---------------- 6. run again; a root left behind ----------------
t2 = tree()
rc, out, err = run("--apply")
d = diff(t2, tree())
ok(f"--apply again: exit code 0, nothing to do, nothing on disk changes (no snapshot either) ({d[:5]} {(err or '').strip()[-300:]})",
   rc == 0 and "nothing to do" in out and d == [])
write(ROOT_STAMP["site-slurm2"], f"{F}\n")  # say it was unreachable at the cutover and came back behind
rc, out, err = run()
ok("listing: only that root still needs the step", rc == 0 and f"Slurm2: format {F}\n" in out and f"hub {STATE}: format {FAKE}, nothing to do" in out
   and f"{LABEL['site-res']}: format {FAKE}, nothing to do" in out)
t3 = tree()
rc, out, err = run("--apply")
d = diff(t3, tree())
ok(f"--apply: only that root migrated (and a new snapshot), nothing else changes ({d})",
   rc == 0 and stamp(ROOT_STAMP["site-slurm2"]) == FAKE and len(marks(ROOT_MARK["site-slurm2"])) == 2
   and all(p in (ROOT_STAMP["site-slurm2"], ROOT_MARK["site-slurm2"]) or p.startswith(SNAPS) for p in d) and len(os.listdir(SNAPS)) == 2)

# ---------------- 7. snapshots kept; this code itself has nothing to do ----------------
made = []
for _ in range(proto.SNAPSHOT_KEEP + 1):  # the ones above carry the higher label format<FAKE>, likely from the same second
    made.append(os.path.basename(MG.snapshot(STATE, proto.FORMAT, lambda _: None)))
    time.sleep(0.01)
left = sorted(os.listdir(SNAPS))
ok(f"snapshots: only the newest {proto.SNAPSHOT_KEEP} stay, by time not by label, no half-written one ({left})",
   left == sorted(made[-proto.SNAPSHOT_KEEP:]) and not any(x.endswith(proto.TMP) for x in left))
for p in [HUB_STAMP, *ROOT_STAMP.values()]:
    write(p, f"{F}\n")
t4 = tree()
rc, out, err = run(real=True)
ok(f"this code (no fake step), every place in its format: the listing says nothing to do everywhere ({out.strip()[-500:]} {err.strip()[-300:]})",
   rc == 0 and f"hub {STATE}: format {F}, nothing to do" in out and all(f"{LABEL[n]}: format {F}, nothing to do" in out for n in ROOTS)
   and "step " not in out)
rc, out, err = run("--apply", real=True)
d = diff(t4, tree())
ok(f"... and --apply: exit 0, nothing to do, nothing on disk changes ({d[:5]} {out.strip()[-200:]} {err.strip()[-300:]})",
   rc == 0 and f"everything is in format {F} already; nothing to do" in out and d == [])
D = DB
DBP = os.environ["TASKQ_DB"]
os.replace(DBP, DBP + ".keep")
c = sqlite3.connect(DBP, isolation_level=None)
c.executescript(D.SCHEMA)
c.execute(f"PRAGMA user_version={D.UPGRADE[0]}")
c.close()
dbv = lambda: sqlite3.connect(DBP).execute("PRAGMA user_version").fetchone()[0]  # noqa: E731
rc, out, err = run(real=True)
ok(f"a hub database older than this code: listed with the schema --apply brings it to, left as it is ({out.strip()[-300:]})",
   rc == 0 and f"hub database {DBP}: schema {D.UPGRADE[0]}, --apply brings it to schema {D.VERSION}" in out and dbv() == D.UPGRADE[0])
rc, out, err = run("--apply", real=True)
ok(f"... --apply migrates it, alone ({out.strip()[-300:]} {err.strip()[-300:]})",
   rc == 0 and f"hub database {DBP}: schema {D.VERSION}" in out and dbv() == D.VERSION)
c = sqlite3.connect(DBP, isolation_level=None)
c.execute("CREATE TABLE record(seq INTEGER PRIMARY KEY, body TEXT NOT NULL)")
c.execute("PRAGMA user_version=8")
c.close()
rc, out, err = run("--apply", real=True)
ok(f"... a schema-8 one with a record table: --apply brings it to schema {D.VERSION} without that table ({out.strip()[-300:]} {err.strip()[-300:]})",
   rc == 0 and dbv() == D.VERSION and not sqlite3.connect(DBP).execute("SELECT 1 FROM sqlite_master WHERE name='record'").fetchone())
sqlite3.connect(DBP, isolation_level=None).execute(f"PRAGMA user_version={D.VERSION + 1}")
n = len(os.listdir(SNAPS))
rc, out, err = run("--apply", real=True)
ok(f"... one newer than this code: --apply refuses, no snapshot, its schema left ({out.strip()[-300:]} {err.strip()[-300:]})",
   rc == 1 and "newer than this code's" in out + err and len(os.listdir(SNAPS)) == n and dbv() == D.VERSION + 1)
for x in ("-wal", "-shm"):
    if os.path.exists(DBP + x):
        os.remove(DBP + x)
os.replace(DBP + ".keep", DBP)

# ---------------- 7b. steps 4 (release 2), 5 (no pueue), 6 (no watch) and 7 (plain input files) on state left by format 3 ----------------
SM, SM2 = "_smoke/site-res/k1-1-a", "_smoke/site-slurm/k1-2-b"
c = sqlite3.connect(DBP, isolation_level=None)
tasks = [(SM, dict(key=SM, machines=["site-res"])), ("infer/a", dict(key="infer/a", relay="path", cmd="x")),
         ("infer/b", dict(key="infer/b", relay="toy_check", cmd="x")), ("D1/V/0", dict(ds="D1", machines=["site-slurm"])),
         ("D2/V/0", dict(ds="D2", step="train", machines=["site-slurm"])), ("D3/V/0", dict(ds="D3"))]
for i, (k, p) in enumerate(tasks):
    c.execute("INSERT INTO task(key, ord, nice, exp, recipe, params, spec, added) VALUES(?, ?, 0, NULL, 'toy', ?, NULL, 0)", (k, i, json.dumps(p)))
c.execute("INSERT INTO claim(name, info, t) VALUES(?, '{}', 0)", (sf(SM),))
c.execute("INSERT INTO claim(name, info, t) VALUES(?, '{}', 0)", (sf("D3/V/0"),))
for kind, name, body in (("released", sf(SM), "x"), ("stopped", sf("D1/V/0"), "making room for D9 (taskq now)"),
                         ("stopped", sf("D3/V/0"), "by hand")):
    c.execute("INSERT INTO mark(kind, name, body, t) VALUES(?, ?, ?, 0)", (kind, name, body))
for kind, name, body in (("skips", sf("D1/V/0"), "2026-11-20 21:37:07\tsite-res\tfailed on Pueue"),
                         ("skips", sf("D3/V/0"), "2026-11-20 21:37:07\tsite-res\tno env alt"),
                         ("failures", sf("D3/V/0"), "2026-11-20 21:37:07\tsite-res\tfailed")):
    c.execute("INSERT INTO line(kind, name, body, t) VALUES(?, ?, ?, 0)", (kind, name, body))
c.execute("INSERT INTO placed(site, key, body) VALUES('site-res', ?, ?)", (SM, json.dumps(dict(recipe="toy", params=dict(key=SM)))))
c.execute("INSERT INTO placed(site, key, body) VALUES('site-res', 'infer/b', ?)",
          (json.dumps(dict(recipe="toy", params=dict(key="infer/b", relay="toy_check"), staged=1, views=["ds7/v"], linkset="ls7")),))
c.execute("INSERT INTO linkset(id, links) VALUES('ls7', ?)", (json.dumps({"ds7/v/in.npy": "ab" * 32}),))
c.execute("INSERT INTO relay(name, body) VALUES('views', ?)", (json.dumps({"site-res": {"ds7/v": 5, "ds7/old": 6}}),))
for k in ("queue_store", "tick_took", "switches_pushed:site-res", "checked", "pass_due", "pass_running"):
    c.execute("INSERT INTO meta(k, v) VALUES(?, '1') ON CONFLICT(k) DO NOTHING", (k,))
for name in ("orphans_at", "held", "last_ok"):
    c.execute("INSERT INTO relay(name, body) VALUES(?, '{}')", (name,))
for kind in ("now", "after", "move"):
    c.execute("INSERT INTO intent(kind, key, args, state, t) VALUES(?, 'D1/V/0', '{}', 'done', 0)", (kind,))
c.close()
OLD_HUB = ["logs/feed.log", "health/tick.lock", "last/advance.json", "relay/stage_toff.lock"]
OLD_HUB5 = ["health/pueue_seen.json", "pueue-add"]
KEPT_HUB = [f"{proto.JOBS}/1.log", "relay/" + proto.STAGE_LOCK.format("site-res")]
OLD_HUB6 = ["watch.json", f"{proto.WAKE}/full.1a2b", f"{proto.WAKE}/missed.site-res.3c4d"]
KEPT_HUB += [f"{proto.WAKE}/cmd.add.5e6f", "agent-hub.log"]
for f in OLD_HUB + ["health/pueue_seen.json", "pueue-add/20261128-180618-1.sh"] + OLD_HUB6 + KEPT_HUB:
    write(os.path.join(STATE, f), "")
AGENT_DIRS = [STATE] + [os.path.join(T, "home_" + M.MACHINES[n]["ssh"], ".local", "state", "taskq") for n in EXECS if M.MACHINES[n].get("ssh")]
for d in AGENT_DIRS:
    for f in ("agent-x.watch.json", "agent-x.log"):
        write(os.path.join(d, f), "x")
for f in ("ENABLED", "gpu_pad_DISABLED", "failures/x", Q["released"] + "/" + sf(SM)):
    write(os.path.join(Q1, f), "x")
write(os.path.join(R1, proto.ROOT["data"], "smoke", "site-res-k1", "out"), "x")
BLOB7 = write(os.path.join(os.path.realpath(R1), MG.OLD_BLOBS, "ab", "ab" * 32), "input")
write(BLOB7 + MG.OLD_BLOB_STAT, "5 1")
IN7 = os.path.join(R1, proto.ROOT["data"], "ds7", "v", "in.npy")
os.makedirs(os.path.dirname(IN7))
os.symlink(BLOB7, IN7)
tp1 = os.path.join(Q1, Q["tasks"])
write(tp1, read(tp1) + jl([dict(order=9, nice=-1000, key=SM, exp=None, recipe="command", params=dict(cmd="s"), added=0)]))
for p in [HUB_STAMP, *ROOT_STAMP.values()]:
    write(p, f"{MG.MIN_FORMAT}\n")
t5 = tree()
rc, out, err = run(real=True)
ok(f"step 4 listed: what the hub part changes, nothing changed ({diff(t5, tree())[:5]} {out[out.find('step 4'):][:900]} {err.strip()[-300:]})",
   rc == 0 and diff(t5, tree()) == [] and "step 4: release 2" in out and "1 smoke task(s) removed" in out
   and "params of 4 task(s) rewritten" in out and "1 skip line(s)" in out and "1 failure line(s)" in out
   and "2 now/after intent(s), 1 stop(s) made by taskq now" in out and "queue_store, switches_pushed:site-res, tick_took" in out
   and "orphans_at" in out and "held" in out and all(f in out for f in OLD_HUB))
ok(f"step 5 listed: the hub's record of seen pueue tasks and its pueue-add scripts ({out[out.find('step 5'):][:300]})",
   "step 5: " in out and all(f in out[out.find("step 5"):] for f in OLD_HUB5))
ok(f"step 6 listed: the hub's watch.json, old wake files and meta pass_due ({out[out.find('step 6'):][:300]})",
   "step 6: " in out and all(f in out[out.find("step 6"):] for f in OLD_HUB6 + ["pass_due"]))
ok(f"step 7 listed: what the hub part changes ({out[out.find('step 7'):][:400]})",
   "step 7: " in out and "1 input link sets would be rewritten" in out and "1 views no key record uses would be moved to cold" in out)
rc, out, err = run("--apply", real=True)
ok(f"steps 4 to 7 --apply: exit 0, every place in format {F} ({(err or out).strip()[-600:]})",
   rc == 0 and stamp(HUB_STAMP) == F and all(stamp(p) == F for p in ROOT_STAMP.values()))
c = sqlite3.connect(DBP)
P = dict((k, json.loads(p)) for k, p in c.execute("SELECT key, params FROM task WHERE key IN (?, ?, ?, ?, ?, ?)", [k for k, _ in tasks]))
ok(f"hub: the smoke task gone with its claim, marks and placement record; the others kept ({sorted(P)})",
   SM not in P and len(P) == 5 and c.execute("SELECT name FROM claim").fetchall() == [(sf("D3/V/0"),)]
   and not c.execute("SELECT 1 FROM mark WHERE name=?", (sf(SM),)).fetchone()
   and c.execute("SELECT key FROM placed").fetchall() == [("infer/b",)])
ok(f"hub: params relay -> verify (path dropped), machines -> place without a step, dropped on a step task ({P})",
   P["infer/a"] == dict(key="infer/a", cmd="x") and P["infer/b"] == dict(key="infer/b", verify="toy_check", cmd="x")
   and P["D1/V/0"] == dict(ds="D1", place=["site-slurm"]) and P["D2/V/0"] == dict(ds="D2", step="train") and P["D3/V/0"] == dict(ds="D3")
   and json.loads(c.execute("SELECT body FROM placed").fetchone()[0])["params"] == dict(key="infer/b", verify="toy_check"))
ok("hub: 'failed on' skip lines and failure lines gone, other skips kept; taskq now's stop and now/after intents gone, others kept",
   c.execute("SELECT kind, body FROM line").fetchall() == [("skips", "2026-11-20 21:37:07\tsite-res\tno env alt")]
   and c.execute("SELECT kind, name FROM mark WHERE kind='stopped'").fetchall() == [("stopped", sf("D3/V/0"))]
   and [k for (k,) in c.execute("SELECT kind FROM intent")] == ["move"])
ok("hub: retired meta and relay rows gone, the others kept",
   {"queue_store", "tick_took", "switches_pushed:site-res", "pass_due"}.isdisjoint(k for (k,) in c.execute("SELECT k FROM meta"))
   and c.execute("SELECT 1 FROM meta WHERE k='checked'").fetchone() and c.execute("SELECT 1 FROM meta WHERE k='pass_running'").fetchone()
   and sorted(n for (n,) in c.execute("SELECT name FROM relay")) == ["cold", "last_ok"])
ok("hub: step 7's link set a path list, the record names files, the unused view cold",
   c.execute("SELECT links FROM linkset").fetchall() == [('["ds7/v/in.npy"]',)]
   and json.loads(c.execute("SELECT body FROM placed").fetchone()[0])["files"] == "ls7"
   and c.execute("SELECT body FROM relay WHERE name='cold'").fetchone() == ('{"site-res":{"ds7/old":6}}',))
c.close()
ok("hub state dir: retired logs, locks, the pueue record and the pueue-add scripts, watch.json and old wake files gone (an emptied dir too), a stage lock of a machine in the table and live files kept",
   not any(os.path.lexists(os.path.join(STATE, f)) for f in OLD_HUB + OLD_HUB5 + OLD_HUB6) and not os.path.isdir(os.path.join(STATE, "last"))
   and all(os.path.exists(os.path.join(STATE, f)) for f in KEPT_HUB))
ok(f"executor: switch files, failures/, the smoke task and its records, the data dir's smoke/ gone; other tasks and claims kept ({out[out.find('== '):][:500]})",
   not any(os.path.lexists(os.path.join(Q1, f)) for f in ("ENABLED", "gpu_pad_DISABLED", "failures", Q["released"] + "/" + sf(SM)))
   and SM not in read(tp1) and A in read(tp1) and BUSY in read(tp1) and os.path.exists(BUSY_CLAIM)
   and not os.path.exists(os.path.join(R1, proto.ROOT["data"], "smoke"))
   and os.readlink(os.path.join(R1, proto.ROOT["current"])) == NEWB_REAL)
ok(f"each root's machine: the agents' watch files gone, their logs kept ({AGENT_DIRS})",
   all(not os.path.exists(os.path.join(d, "agent-x.watch.json")) and os.path.exists(os.path.join(d, "agent-x.log")) for d in AGENT_DIRS))
t6 = tree()
rc, out, err = run("--apply", real=True)
ok("executor: the data symlink into the blobs is a hard link of the blob, its record gone",
   not os.path.islink(IN7) and os.path.samefile(IN7, BLOB7) and not os.path.exists(BLOB7 + MG.OLD_BLOB_STAT))
ok(f"steps 4 to 7 --apply again: nothing to do, nothing changes ({diff(t6, tree())[:5]} {out.strip()[-200:]})",
   rc == 0 and "nothing to do" in out and diff(t6, tree()) == [])

# ---------------- 7c. step 7 alone: data symlinks into the blobs become real files; unused blobs, records, pins, sha256 cache go ----------------
import errno  # noqa: E402
import shutil  # noqa: E402
import tempfile  # noqa: E402
OB = MG.OLD_BLOBS
MT = 1_600_000_000_000_000_000
BODY = dict(a=b"shared" * 1000, b=b"once" * 10, c=b"unused" * 100, d=b"store")
CONV = {"ds/a/x.npy": "a", "ds/b/x.npy": "a", "ds/c/y.npy": "b"}


def wb(p, data):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb") as f:
        f.write(data)
    return p


def blob7(R, c):
    return os.path.join(R, OB, (c * 64)[:2], c * 64)


def mk_root7(r, blobs_at=None):
    """A root in format 6: blob a used by two data paths, b by one (relative link), c by none, d a hard link of a data file;
    records, a temp file, pins, the view lock and the sha256 cache; data symlinks into the blobs, one dangling into them, two
    elsewhere; a half-built view's marker, and one in a dir too shallow to be a view."""
    os.makedirs(r)
    R = os.path.realpath(r)
    if blobs_at:
        os.makedirs(blobs_at)
        os.symlink(blobs_at, os.path.join(R, OB))
    D, S = os.path.join(R, proto.ROOT["data"]), os.path.join(R, proto.ROOT["state"])
    for c, body in BODY.items():
        p = wb(blob7(R, c), body)
        wb(p + MG.OLD_BLOB_STAT, f"{len(body)} 1".encode())
        os.utime(p, ns=(MT, MT + ord(c)))
    if not blobs_at:
        os.makedirs(os.path.join(D, "store"))
        os.link(blob7(R, "d"), os.path.join(D, "store", "f.bin"))
    wb(blob7(R, "a") + ".123" + proto.TMP, b"half")
    wb(os.path.join(S, MG.OLD_PINS, "k.json"), b"{}")
    for x in ("", "-wal"):
        wb(os.path.join(S, MG.OLD_HASHES + x), b"db")
    wb(os.path.join(S, MG.OLD_VIEW_LOCK), b"")
    wb(os.path.join(D, "ds", "real.txt"), b"real")
    wb(os.path.join(D, "ds", "b", MG.OLD_INCOMPLETE), b"")
    wb(os.path.join(D, "ds", MG.OLD_INCOMPLETE), b"")
    elsewhere = wb(os.path.join(os.path.dirname(R), os.path.basename(R) + "_elsewhere.txt"), b"x")
    for rel, t in (("ds/a/x.npy", blob7(R, "a")), ("ds/b/x.npy", blob7(R, "a")),
                   ("ds/c/y.npy", os.path.relpath(blob7(R, "b"), os.path.join(D, "ds", "c"))), ("ds/d/z.npy", blob7(R, "e")),
                   ("ds/e/o.txt", elsewhere), ("ds/f/l.txt", os.path.join(D, "ds", "real.txt"))):
        os.makedirs(os.path.dirname(os.path.join(D, rel)), exist_ok=True)
        os.symlink(t, os.path.join(D, rel))
    return R


def tree7(*tops):
    """Everything under tops (no symlink following): path -> kind, content or target, link count, mtime."""
    out = {}
    for top in tops:
        for dp, dns, fns in os.walk(top):
            for n in dns + fns:
                p = os.path.join(dp, n)
                x = os.lstat(p)
                if os.path.islink(p):
                    out[p] = ("link", os.readlink(p))
                elif os.path.isdir(p):
                    out[p] = ("dir",)
                else:
                    with open(p, "rb") as f:
                        out[p] = ("file", f.read(), x.st_nlink, x.st_mtime_ns)
    return out


def root7(R, dry=False):
    lines = []
    MG.root7(dict(root=R, queue=None, busy=set(), data=[os.path.join(R, proto.ROOT["data"])]), lines.append, dry)
    return "\n".join(lines)


def converted(R):
    """Each converted path: a regular file with its blob's content and mtime; same inode as the blob -> True, a copy -> False."""
    D, out = os.path.join(R, proto.ROOT["data"]), {}
    for rel, c in CONV.items():
        p = os.path.join(D, rel)
        x = os.lstat(p)
        if os.path.islink(p) or not os.path.isfile(p) or open(p, "rb").read() != BODY[c] or x.st_mtime_ns != MT + ord(c):
            return None
        b = blob7(R, c)
        out[rel] = os.path.exists(b) and os.path.samefile(p, b)
    return out


def left7(R):
    """The links left alone, the blob dir itself and the files it keeps; what went."""
    D, S = os.path.join(R, proto.ROOT["data"]), os.path.join(R, proto.ROOT["state"])
    return (all(os.path.islink(os.path.join(D, r)) for r in ("ds/d/z.npy", "ds/e/o.txt", "ds/f/l.txt"))
            and os.path.isdir(os.path.join(R, OB)) and not os.path.lexists(os.path.join(S, MG.OLD_PINS))
            and not any(os.path.lexists(os.path.join(S, MG.OLD_HASHES + x)) for x in ("", "-wal"))
            and not os.path.lexists(os.path.join(S, MG.OLD_VIEW_LOCK)) and not os.path.lexists(os.path.join(D, "ds/b", MG.OLD_INCOMPLETE))
            and os.path.isfile(os.path.join(D, "ds", MG.OLD_INCOMPLETE))
            and not [f for dp, _, fs in os.walk(os.path.join(R, OB)) for f in fs if "." in f]
            and not [f for dp, _, fs in os.walk(D) for f in fs if f.endswith(MG.TMP7)])


S7 = os.path.join(T, "step7")
R7 = mk_root7(os.path.join(S7, "dry"))
t7 = tree7(S7)
out = root7(R7, dry=True)
ok(f"step 7 dry: nothing changes ({diff(t7, tree7(S7))[:5]})", diff(t7, tree7(S7)) == [])
ok(f"step 7 dry: counts the links to convert, the view markers, the blobs, records and temp files that would go (not the blobs "
   f"the links keep), the state files ({out})",
   "data: 3 symlinks into blobs/ would be replaced by a hard link of their blob; 2 symlinks elsewhere left" in out
   and "1 dangling symlinks into blobs/ left: ds/d/z.npy -> " in out
   and "data: 1 half-built view markers (.incomplete) would be removed" in out
   and "state: would be removed: state/pins, state/view.lock, state/hashes.db, state/hashes.db-wal" in out
   and "blobs: 1 blob files no data path uses would be removed (600 B), 4 records (.st) and 1 temp files would be removed" in out
   and f"blobs: 3 files (6.0 kB) would stay: hard links of data files; remove {R7}/blobs by hand" in out)

R7 = mk_root7(os.path.join(S7, "full"))
D7 = os.path.join(R7, proto.ROOT["data"])
reader = open(os.path.join(D7, "ds/a/x.npy"), "rb")
head = reader.read(100)
out = root7(R7)
rest = reader.read()
same_inode = os.fstat(reader.fileno()).st_ino == os.stat(os.path.join(D7, "ds/a/x.npy")).st_ino
reader.close()
cv = converted(R7)
ok(f"step 7: each data symlink into the blobs is now a hard link of its blob, content and mtime as before ({cv})",
   cv == {r: True for r in CONV} and os.stat(blob7(R7, "a")).st_nlink == 3 and os.stat(blob7(R7, "b")).st_nlink == 2)
ok("step 7: a reader that opened a path before reads on to the end, the same file", head + rest == BODY["a"] and same_inode)
ok(f"step 7: the unused blob, every record and temp file, pins, the view lock, the view marker and the sha256 cache gone; the "
   f"dangling link and links elsewhere, the blob dir, the blobs data paths use, the data file's hard link and the marker outside "
   f"a view left ({out})",
   not os.path.exists(blob7(R7, "c")) and os.stat(blob7(R7, "d")).st_nlink == 2 and left7(R7)
   and "data: 3 symlinks into blobs/ replaced by a hard link of their blob; 2 symlinks elsewhere left" in out
   and "data: 1 half-built view markers (.incomplete) removed" in out
   and "blobs: 1 blob files no data path uses removed (600 B), 4 records (.st) and 1 temp files removed" in out
   and f"blobs: 3 files (6.0 kB) stay: hard links of data files; remove {R7}/blobs by hand once the trainings started before "
       "the cutover have ended" in out)
t7 = tree7(R7)
out = root7(R7)
ok(f"step 7 again: nothing changes, nothing to do ({diff(t7, tree7(R7))[:5]} {out})",
   diff(t7, tree7(R7)) == [] and "data: 0 symlinks" in out and "0 half-built view markers" in out and "removed: nothing" in out and "0 blob files" in out
   and "0 records" in out)

R7 = mk_root7(os.path.join(S7, "halfway"))
D7 = os.path.join(R7, proto.ROOT["data"])
os.link(blob7(R7, "b"), os.path.join(D7, "ds/c/y.npy") + MG.TMP7)  # stopped between the hard link and the rename
real_to_file, calls = MG.to_file7, []


def stopped_after_one(*a):
    if calls:
        raise KeyboardInterrupt
    calls.append(a[0])
    return real_to_file(*a)


MG.to_file7 = stopped_after_one
try:
    root7(R7)
    stopped = False
except KeyboardInterrupt:
    stopped = True
finally:
    MG.to_file7 = real_to_file
links_left = [r for r in CONV if os.path.islink(os.path.join(D7, r))]
ok(f"step 7 stopped after one link: that one converted, the rest still links, nothing removed from the blobs ({links_left})",
   stopped and len(links_left) == 2 and all(os.path.exists(blob7(R7, c)) for c in BODY)
   and os.path.exists(blob7(R7, "c") + MG.OLD_BLOB_STAT) and os.path.isdir(os.path.join(R7, proto.ROOT["state"], MG.OLD_PINS)))
out = root7(R7)
cv = converted(R7)
ok(f"... run again: it finishes, as a run never stopped would, no temp files left ({cv} {out})",
   cv == {r: True for r in CONV} and not os.path.exists(blob7(R7, "c")) and left7(R7) and "data: 2 symlinks" in out)
t7 = tree7(R7)
root7(R7)
ok("... and once more: nothing changes", diff(t7, tree7(R7)) == [])

R7 = mk_root7(os.path.join(S7, "budget"))
keep_s, MG.SWEEP7_S = MG.SWEEP7_S, 0
try:
    out = root7(R7)
finally:
    MG.SWEEP7_S = keep_s
ok(f"step 7 with no time left for the blobs: links converted, pins and cache gone, the sweep stops and says so ({out})",
   converted(R7) == {r: True for r in CONV} and os.path.exists(blob7(R7, "c"))
   and not os.path.lexists(os.path.join(R7, proto.ROOT["state"], MG.OLD_PINS)) and f"stopped after 0 s, the rest goes with {R7}/blobs" in out
   and "stay:" not in out)
out = root7(R7)
ok(f"... run again: the sweep finishes ({out})", not os.path.exists(blob7(R7, "c")) and left7(R7) and "1 blob files" in out)

R7 = mk_root7(os.path.join(S7, "nolink"))
real_link = os.link


def no_link(*a, **k):
    raise OSError(errno.EXDEV, "Invalid cross-device link")


os.link = no_link
try:
    out = root7(R7)
finally:
    os.link = real_link
cv = converted(R7)
ok(f"step 7 where hard links are refused: copies (content, mtime and mode kept), then the blobs no data path uses go ({cv} {out})",
   cv == {r: False for r in CONV} and not any(os.path.exists(blob7(R7, c)) for c in "abc") and left7(R7)
   and "data: 0 symlinks into blobs/ replaced by a hard link of their blob, 3 by a copy (12.0 kB, another filesystem)" in out)

SHM = "/dev/shm"
if os.path.isdir(SHM) and os.access(SHM, os.W_OK) and os.stat(SHM).st_dev != os.stat(S7).st_dev:
    shm = tempfile.mkdtemp(prefix="tqm7", dir=SHM)
    try:
        R7 = mk_root7(os.path.join(S7, "otherfs"), blobs_at=os.path.join(shm, "blobs"))
        t7 = tree7(S7, shm)
        out = root7(R7, dry=True)
        ok(f"step 7 dry with the blob dir a link to another filesystem: says the links would be copies and how much ({out})",
           diff(t7, tree7(S7, shm)) == [] and "3 by a copy (12.0 kB, another filesystem)" in out
           and "4 blob files no data path uses would be removed" in out)
        out = root7(R7)
        cv = converted(R7)
        ok(f"... and for real: copies on the data side, the blobs there removed, the blob dir link left ({cv} {out})",
           cv == {r: False for r in CONV} and os.path.islink(os.path.join(R7, OB)) and left7(R7)
           and not [f for _, _, fs in os.walk(shm) for f in fs])
    finally:
        shutil.rmtree(shm, ignore_errors=True)
else:
    print("SKIP: step 7 with blobs on another filesystem (no writable /dev/shm on another device)")

# ---------------- 7d. step 7 on the hub: link sets -> path lists, linkset -> files, the view registry -> cold ----------------
HDB = os.path.join(T, "hub7.db")
c = sqlite3.connect(HDB, isolation_level=None)
c.executescript(DB.SCHEMA)
c.execute(f"PRAGMA user_version={DB.VERSION}")
c.execute("INSERT INTO linkset(id, links) VALUES('ls1', ?)", (json.dumps({"ds/b/x.npy": "a" * 64, "ds/a/x.npy": "a" * 64}),))
c.execute("INSERT INTO linkset(id, links) VALUES('ls2', ?)", (json.dumps({"ds/c/y.npy": "b" * 64}),))
recs = [("site-res", "k1", dict(recipe="toy", views=["ds/a"], placed=["ds/shared/f.txt"], linkset="ls1", outs=["out/k1"], cleanup=[])),
        ("site-res", "k2", dict(recipe="toy", views=["ds/b"], linkset="ls1", outs=[], cleanup=["tmp/k2"])),
        ("site-slurm", "k3", dict(recipe="toy", views=["ds/c"], linkset="ls2", staged=1))]
for site, key, b in recs:
    c.execute("INSERT INTO placed(site, key, body) VALUES(?, ?, ?)", (site, key, json.dumps(b, separators=(",", ":"))))
VIEWS = {"site-res": {"ds/a": 100, "ds/a/sub": 101, "ds": 102, "ds/old": 103, "out/k1": 104, "tmp/k2/x": 105},
         "site-slurm": {"ds/c": 106, "ds/x": 107}, "site-gone": {"ds/y": 108}}
c.execute("INSERT INTO relay(name, body) VALUES('views', ?)", (json.dumps(VIEWS),))
c.execute("INSERT INTO relay(name, body) VALUES('last_ok', '{\"site-res\":1}')")
c.close()


def hub_rows():
    con = sqlite3.connect(HDB)
    try:
        return {t: sorted(con.execute(f"SELECT * FROM {t}").fetchall()) for t in ("linkset", "placed", "relay")}
    finally:
        con.close()


def hub7(dry=False):
    lines, keep_db = [], os.environ["TASKQ_DB"]
    os.environ["TASKQ_DB"] = HDB
    try:
        MG.hub7(dict(home=STATE), lines.append, dry)
    finally:
        os.environ["TASKQ_DB"] = keep_db
    return "\n".join(lines)


h0 = hub_rows()
out = hub7(dry=True)
ok(f"hub step 7 dry: nothing changes; counts the link sets, records and views ({out})",
   hub_rows() == h0 and "2 input link sets would be rewritten to their sorted paths, 3 key records would have linkset renamed to files" in out
   and "view registry would be removed: 3 views no key record uses would be moved to cold (time kept), 6 still used by a key record dropped" in out)
out = hub7()
h1 = hub_rows()
body = {(s, k): b for s, k, b in h1["placed"]}
ok(f"hub step 7: link sets are their sorted paths, ids kept ({h1['linkset']})",
   h1["linkset"] == [("ls1", '["ds/a/x.npy","ds/b/x.npy"]'), ("ls2", '["ds/c/y.npy"]')])
ok(f"hub step 7: key records name files (same id, same place among the fields), nothing else changed ({body})",
   body[("site-res", "k1")] == json.dumps(dict(recipe="toy", views=["ds/a"], placed=["ds/shared/f.txt"], files="ls1", outs=["out/k1"],
                                               cleanup=[]), separators=(",", ":"))
   and json.loads(body[("site-slurm", "k3")]) == dict(recipe="toy", views=["ds/c"], files="ls2", staged=1))
rows = dict((n, json.loads(b)) for n, b in h1["relay"])
ok(f"hub step 7: views no record of that machine uses (same, parent or child) are cold with their time, the registry gone ({rows})",
   rows == {"last_ok": {"site-res": 1}, "cold": {"site-res": {"ds/old": 103}, "site-slurm": {"ds/x": 107}, "site-gone": {"ds/y": 108}}})
out = hub7()
ok(f"hub step 7 again: nothing changes ({out})", hub_rows() == h1 and "0 input link sets" in out and "0 key records" in out
   and "view registry already gone" in out)

# ---------------- 8. the stamp binds this code: workers claim nothing, passes and relay steps refuse; new roots stamped ----------------
ENVX = {k: v for k, v in os.environ.items() if k not in ("TASKQ_DIR", "TASKQ_STATE", "TASKQ_DATA", "TASKQ_ROOT", "TASKQ_MACHINE")}
ENVX["TASKQ_FORMAT_ANY"] = "0"
WR = os.path.join(T, "wroot")  # an executor root as a worker of this code sees it
os.makedirs(os.path.join(WR, proto.ROOT["data"], proto.TASK_LOGS))
os.makedirs(os.path.join(WR, proto.ROOT["state"]))
write(os.path.join(WR, proto.ROOT["queue"], Q["tasks"]),
      jl([dict(order=1, nice=0, key="D9/V/0", exp=None, recipe="toy", params=dict(ds="D9", variant="V", frag="0"))]))


def worker_next():
    r = subprocess.run([sys.executable, os.path.join(HERE, "taskq.py"), "next", "--worker", "w1", "--envs", "base,alt,alt2"],
                       env=dict(ENVX, TASKQ_ROOT=WR, TASKQ_MACHINE="site-res"), capture_output=True, text=True, timeout=120)
    return r.returncode, r.stdout + r.stderr


rc, o = worker_next()
ok(f"worker next of this code on a root without a stamp: exit 12 (paused, an exit code it already has), says run taskq self "
   f"migrate, claims nothing ({rc} {o.strip()[-200:]})",
   rc == proto.EXIT["paused"] and "taskq self migrate" in o and not os.path.exists(os.path.join(WR, proto.ROOT["queue"], Q["claims"], sf("D9/V/0"))))
write(os.path.join(WR, proto.ROOT["format"]), f"{proto.FORMAT + 1}\n")
rc, o = worker_next()
ok(f"... on a root in a newer format: also paused, says update taskq ({o.strip()[-120:]})", rc == proto.EXIT["paused"] and "newer" in o)
write(os.path.join(WR, proto.ROOT["format"]), f"{proto.FORMAT}\n")
rc, o = worker_next()
ok(f"... stamped with this code's format: claims ({rc} {o.strip()[-200:]})", rc == 0 and o.startswith("D9/V/0\n"))

OH = os.path.join(T, "oldhub")  # a hub state dir from before stamps, with its database
OHDB = os.path.join(OH, proto.DB)
os.makedirs(OH)
con = sqlite3.connect(OHDB)
con.executescript(DB.SCHEMA)
con.execute(f"PRAGMA user_version={DB.UPGRADE[0]}")
con.commit()
con.close()
with open(OHDB, "rb") as f:
    OHDB_BYTES = f.read()
r = subprocess.run([os.path.join(CORE, "bin", "taskq"), "internal", "pass", "--why", "test"], env=dict(ENVX, TASKQ_STATE=OH, TASKQ_DB=OHDB),
                   capture_output=True, text=True, timeout=300)
with open(OHDB, "rb") as f:
    same = f.read() == OHDB_BYTES
ok(f"a pass on a hub without a stamp: exit 1, says run taskq self migrate, the database untouched (its schema not migrated), "
   f"no queue made, no stamp written ({r.returncode} {r.stderr.strip()[-300:]})",
   r.returncode == 1 and "Scheduling stopped" in r.stderr and "taskq self migrate" in r.stderr and same
   and not os.path.exists(os.path.join(OH, "taskq")) and not os.path.exists(os.path.join(OH, proto.FORMAT_FILE)))
r = subprocess.run([sys.executable, os.path.join(HERE, "relay.py"), "stage", "site-res", "D9/V/0", "--nice", "0"],
                   env=dict(ENVX, TASKQ_STATE=OH, TASKQ_DB=OHDB), capture_output=True, text=True, timeout=300)
ok(f"relay stage (a step a pass queues) on that hub: exit 1, not run ({r.returncode} {r.stderr.strip()[-200:]})",
   r.returncode == 1 and "not run" in r.stderr and "taskq self migrate" in r.stderr)

import relay as RLY  # noqa: E402
BSRC = os.path.dirname(write(os.path.join(T, "bsrc", "x.txt"), "x"))
FRESH = os.path.join(T, "roots", "fresh")
saved = M.MACHINES["site-res"]["root"]
M.MACHINES["site-res"]["root"] = FRESH
try:
    RLY.deploy("site-res", "bfresh", BSRC)
    first = C.format_on_disk(os.path.join(FRESH, proto.ROOT["format"]))
    os.remove(os.path.join(FRESH, proto.ROOT["format"]))
    RLY.deploy("site-res", "bfresh2", BSRC)
    again = os.path.exists(os.path.join(FRESH, proto.ROOT["format"]))
finally:
    M.MACHINES["site-res"]["root"] = saved
ok(f"relay deploy making a new root stamps it with this code's format; an existing root is left to self migrate ({first} {again})",
   first == proto.FORMAT and not again)

print("all passed" if not fails else f"{fails} failures")
sys.exit(1 if fails else 0)

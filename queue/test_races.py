#!/usr/bin/env python3
"""Concurrency and half-failed cases: lock takeover, cleanup racing a staging, and lock wait timeouts.
Run: python3 queue/test_races.py [lock|lock_noowner|gc_stage|db_race] (all without arguments,
each reported separately).
Everything is in temp dirs: HOME, TASKQ_STATE and TASKQ_DIR point there, with fixture config and test_relay's fake ssh; no network."""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
from testdata import fixture  # noqa: E402
TMP = fixture.tmpdir(prefix="test_review_conc_")
os.environ["HOME"] = os.path.join(TMP, "home")
os.makedirs(os.environ["HOME"])
os.environ["TASKQ_DIR"] = os.path.join(TMP, "tq")
os.environ["TASKQ_LOCK_WAIT"] = "0.05"  # lock retry interval
sys.path.insert(0, HERE)
import test_relay as TR  # noqa: E402  (fixture.use(), temp TASKQ_STATE, fake ssh; runs module setup only, not the tests)
import taskq  # noqa: E402

assert taskq.TQ == os.environ["TASKQ_DIR"], taskq.TQ


def test_lock():
    """Two lock waiters both see the same dead lock as expired: A takes it and gets a new lock, then B takes A's new lock as old
    and takes it again -> both hold the lock. tmpfs (/tmp) does not reuse inode numbers, ext4 hands a just-deleted one to a new
    dir right away: both are exercised."""
    _lock_race(taskq.TQ)
    if os.path.isdir("/var/tmp"):
        disk = fixture.tmpdir(prefix="test_races_", dir="/var/tmp")
        try:
            _lock_race(disk)
        finally:
            shutil.rmtree(disk, ignore_errors=True)


def _lock_race(base):
    os.makedirs(base, exist_ok=True)
    d = os.path.join(base, "lock")
    p = subprocess.Popen(["true"])
    p.wait()
    os.mkdir(d)
    with open(os.path.join(d, "owner"), "w") as f:  # the lock holder was SIGKILLed: local pid already gone
        f.write(f"{socket.gethostname()}\t{p.pid}\tdeadbeef0000\n")
    old = time.time() - 200
    os.utime(d, (old, old))
    A, B = taskq.Lock(tries=4), taskq.Lock(tries=4)
    A.d = B.d = d
    orig = taskq.Lock._holder
    state = dict(done=False)

    def hook(self):
        r = orig(self)
        if self is B and not state["done"]:  # after B decides the owner is dead but before its rename, A takes the old lock and gets a new one
            state["done"] = True
            A.__enter__()
        return r

    taskq.Lock._holder = hook
    try:
        both = False
        try:
            B.__enter__()
            both = True
        except SystemExit:
            pass
        a_owner_now = open(os.path.join(d, "owner")).read() if os.path.exists(os.path.join(d, "owner")) else None
        assert not both, (f"{base}: B got the lock while A held it (A={A.me!r}, B={B.me!r}, the lock now records {a_owner_now!r}): "
                          "B renamed A's freshly created lock as if it were an expired old one")
    finally:
        taskq.Lock._holder = orig
        shutil.rmtree(d, ignore_errors=True)


def test_registration_serializes_stale_recycling():
    import threading
    from unittest.mock import patch

    base = fixture.tmpdir()
    a, b = taskq.Lock(tries=4), taskq.Lock(tries=1)
    a.d = b.d = os.path.join(base, "lock")
    ready, finish = threading.Event(), threading.Event()
    result = []

    def delayed_registration(path, *args, **kwargs):
        if path == os.path.join(a.d, "owner") and args and args[0] == "w":
            ready.set()
            assert finish.wait(5)
        return open(path, *args, **kwargs)

    def first():
        try:
            with a:
                result.append(a.mine())
        except BaseException as e:
            result.append(e)

    with patch.object(taskq, "open", delayed_registration, create=True):
        thread = threading.Thread(target=first)
        thread.start()
        try:
            assert ready.wait(5)
            previous = time.time() - 1000
            os.utime(a.d, (previous, previous))
            try:
                with b:
                    raise AssertionError("second worker recycled a lock being registered")
            except SystemExit:
                assert os.path.isdir(a.d) and not os.path.exists(os.path.join(a.d, "owner"))
        finally:
            finish.set()
            thread.join(5)
    assert result == [True] and not os.path.exists(a.d), result


def test_zero_lock_budget_is_one_immediate_attempt():
    from unittest.mock import patch
    base = fixture.tmpdir()
    a, b = taskq.Lock(tries=3), taskq.Lock(tries=1, timeout=0)
    a.d = b.d = os.path.join(base, "lock")
    with a.registration(), patch.object(taskq.time, "sleep") as sleep:
        try:
            with b:
                raise AssertionError("contending lock acquired")
        except SystemExit:
            assert not sleep.called


def test_lock_noowner():
    """Lock taken but owner not written (disk full etc.): on exit delete only the dir we created; do not delete one that was
    taken over and recreated by someone else."""
    _lock_noowner(taskq.TQ)
    if os.path.isdir("/var/tmp"):
        disk = fixture.tmpdir(prefix="test_races_", dir="/var/tmp")
        try:
            _lock_noowner(disk)
        finally:
            shutil.rmtree(disk, ignore_errors=True)


def _lock_noowner(base):
    os.makedirs(base, exist_ok=True)
    d = os.path.join(base, "lock")
    real_open = open

    def bad(p, *a, **k):
        if str(p).endswith(os.sep + "owner") and "w" in (a[0] if a else k.get("mode", "r")):
            raise OSError("cannot write")
        return real_open(p, *a, **k)
    try:
        for taken in (False, True):
            A = taskq.Lock(tries=4)
            A.d = d
            taskq.open = bad
            try:
                A.__enter__()
            finally:
                del taskq.open
            assert A.me is None and os.path.isdir(d), A.me
            if taken:  # A hung, lock expired: B took it over (renamed and removed), just mkdir'd a new lock, owner not written yet
                os.rmdir(d)
                os.mkdir(d)
            A.__exit__(None, None, None)
            if not taken:
                assert not os.path.exists(d), f"{base}: a lock without owner was not removed on exit"
            else:
                assert os.path.isdir(d), f"{base}: A's owner was unwritten and exit removed B's fresh lock"
                os.rmdir(d)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_gc_stage():
    """Cleanup cannot collect a root while staging is preparing or registering it."""
    active, old = [TR.record(k)["shared"][0] for k in ("race", "old")]
    name, held, go = "site-res", os.path.join(TMP, "held"), os.path.join(TMP, "go")
    code = (f"import os,sys,time\nsys.path.insert(0,{HERE!r})\nimport relay_transfer as RT\n"
            f"with RT.target_lock({name!r}):\n    open({held!r},'w').close()\n"
            f"    while not os.path.exists({go!r}):\n        time.sleep(0.02)\n")
    p = subprocess.Popen([sys.executable, "-c", code], env=os.environ.copy())
    ST, RT, relay = TR.ST, TR.RT, TR.relay
    calls = []
    try:
        for _ in range(500):
            if os.path.exists(held) or p.poll() is not None:
                break
            time.sleep(0.02)
        assert os.path.exists(held), "the staging process did not take the lock"
        ST.update_state(lambda st: st.setdefault("cold", {}).update({name: {active: 1.0, old: 2.0, "unknown/root": 0}}))
        with TR.patched(relay.RM, op=lambda n, what, data=None, **kw: calls.append((n, what, data)) or dict(freed=0, removed=data["cold"], free=0)):
            with RT.target_lock(name, wait=False) as mine:
                assert mine is False, "the lock is held by the staging process"
            assert relay.cleanup(name, dict(free=0)) == ([], False) and not calls, calls
            ST.update_state(lambda st: (ST.warm(st, name, [active]), st.setdefault("keys", {}).setdefault(name, {}).update(
                {"k/race": TR.record("race")})))
            open(go, "w").close()
            p.wait(timeout=30)
            ST.update_state(lambda st: st["cold"][name].update({active: 0.5}))
            msgs, freed = relay.cleanup(name, dict(free=0))
            assert [c[2]["cold"] for c in calls] == [[old]] and freed, (calls, msgs)
            assert ST.cold_of(ST.load_state(), name) == {active: 0.5, "unknown/root": 0}, ST.load_state().get("cold")
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
        ST.update_state(lambda st: ((st.get("keys") or {}).get(name, {}).pop("k/race", None), (st.get("cold") or {}).pop(name, None)))


def test_db_race():
    """The hub queue in the hub database (TASKQ_QSTORE=db): eight processes assign the same task at once -> exactly one wins;
    take racing rm -> the task ends up either assigned or gone, never removed with a claim left; a write transaction held
    elsewhere makes an edit wait for it instead of failing."""
    import sqlite3
    dbp, data = os.path.join(TMP, "race.db"), os.path.join(TMP, "race_data")
    os.makedirs(data, exist_ok=True)
    env = dict(os.environ, TASKQ_QSTORE="db", TASKQ_DB=dbp, TASKQ_DATA=data, TASKQ_MACHINE="hub")

    def tq(*a):
        if a[0] == "take":
            with tempfile.TemporaryFile("w+") as pipe:
                pipe.write(os.urandom(12).hex() + "\n")
                pipe.seek(0)
                return subprocess.Popen([sys.executable, os.path.join(HERE, "taskq.py"), *a, "--token", "-"], env=env,
                                        stdin=pipe, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        return subprocess.Popen([sys.executable, os.path.join(HERE, "taskq.py"), *a], env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True)

    def done(p):
        out, err = p.communicate(timeout=120)
        return p.returncode, out + err

    def rows(sql):
        c = sqlite3.connect(dbp)
        try:
            return c.execute(sql).fetchall()
        finally:
            c.close()
    subprocess.run([sys.executable, "-c", "from testdata.sample import enqueue; enqueue('w/0'); enqueue('w/1')"],
                   cwd=HERE, env=env, check=True)
    k0, k1 = sorted(r[0] for r in rows("SELECT key FROM task"))
    res = [done(p) for p in [tq("take", "--worker", f"w{i}", k0) for i in range(8)]]
    won = [i for i, (rc, _) in enumerate(res) if rc == 0]
    claims = rows("SELECT info FROM claim")
    assert len(won) == 1 and len(claims) == 1 and json.loads(claims[0][0])["assigned"] == f"w{won[0]}", (won, claims, res)
    take, rm = tq("take", "--worker", "wx", k1), tq("rm", k1)
    done(take), done(rm)
    task = rows(f"SELECT 1 FROM task WHERE key='{k1}'")
    claim = rows(f"SELECT 1 FROM claim WHERE key='{k1}'")
    assert bool(task) == bool(claim), f"take racing rm left task={task} claim={claim}"
    c = sqlite3.connect(dbp, isolation_level=None)
    c.execute("BEGIN IMMEDIATE")
    p = tq("stop", "--why", "race", k0)
    time.sleep(1.5)
    waited = p.poll() is None
    c.execute("COMMIT")
    c.close()
    rc, out = done(p)
    assert waited and rc == 0 and rows(f"SELECT body FROM mark WHERE kind='stopped' AND key='{k0}'"), (waited, rc, out)


TESTS = dict(zero_timeout=test_zero_lock_budget_is_one_immediate_attempt, registration=test_registration_serializes_stale_recycling, lock=test_lock, lock_noowner=test_lock_noowner, gc_stage=test_gc_stage, db_race=test_db_race)

if __name__ == "__main__":
    names = sys.argv[1:] or list(TESTS)
    bad = 0
    for n in names:
        try:
            TESTS[n]()
            print(f"PASS:{n}")
        except AssertionError as e:
            bad += 1
            print(f"FAIL:{n}：{e}")
        except Exception:  # noqa: BLE001
            bad += 1
            print(f"failed: {n}")
            traceback.print_exc()
    shutil.rmtree(TMP, ignore_errors=True)
    shutil.rmtree(TR.T, ignore_errors=True)
    shutil.rmtree(TR.STATE_DIR, ignore_errors=True)
    sys.exit(1 if bad else 0)
